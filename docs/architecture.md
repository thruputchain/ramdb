# ramdb Architecture

This document describes the architecture, lock hierarchy, durability and failure contract, MVCC visibility and garbage collection invariants, allocator guidance, and `unsafe` boundaries of `ramdb`.

## System Overview

`ramdb` is a RAM-resident hash key-value store designed for workloads with:
- High-throughput batched point writes (millions of puts/sec across worker threads).
- Strict durable commit boundaries (`sync()` = one `fdatasync`).
- Concurrent committed reads and consistent multi-key snapshots (`ReadView`).
- Fast, stall-free online full snapshots and predictable crash recovery.

```text
  Coordinator (&mut Database)
     │
     ├─ Epoch<'_> ──► N × Writer<'_> (Send, !Sync)
     │                    │
     │                    ├─ 1. Lock WriteHead[hash & mask], encode record
     │                    │     (seal & CRC32C chunk on producer at write_ahead, 256 KiB cap, or 4 MiB max)
     │                    ├─ 2. Lock Shard[hash & mask].write()
     │                    ├─ 3. Drop WriteHead (lock handoff)
     │                    └─ 4. Apply MVCC mutation + inline piggyback GC
     │
     └─ sync() ──► drain dirty WriteHeads ──► ramdb-wal (writev + fdatasync)
                       │
                       └─ advance VersionTracker.committed_lsn (atomic publish)

  Readers (Clone + Send + Sync)
     ├─ Reader::get*  ──► Shard.read(), read version < committed_lsn
     └─ ReadView      ──► pins exact view_lsn in VersionTracker
                          └─ used by both application readers and ramdb-snap
```

## Lock Hierarchy

To prevent deadlocks, locks are always acquired in the following strict partial orders:

1. **Write path (handoff, never held simultaneously in reverse):**
   `WriteHead[h]` → `Shard[s].write()` (then `WriteHead[h]` is dropped before mutating the shard) → `SegmentPool.state` (leaf lock, never held across OS `mmap`/`madvise`/`munmap` syscalls).
2. **WAL queue:**
   `WriteHead[h]` → `wal::Shared.queue_mu` (and `wal::Shared.free_bufs` when sealing a chunk). `sync()` drains all `WriteHead`s after all `Writer`s have ended (enforced statically by consuming `Epoch<'_>`), then acquires `queue_mu`.
3. **MVCC GC:**
   `gc_sweep_mu` → `VersionTracker.mu` (to snapshot watermark) → `Shard[s].write()` (one shard at a time).
4. **File cleanup & retention:**
   `cleanup_mu` → `retention` (`RetentionState`).
   - `set_min_retained_lsn` takes `retention` alone when raising the floor (monotonic hot path), and acquires `cleanup_mu` before `retention` when lowering the floor so lowering never races an in-flight cleanup.
5. **Callback rule:** `get_with`, `get_tagged_with`, `for_each`, and `for_each_tagged` invoke user callbacks while holding a shard read lock; callbacks must not re-enter the database.
6. **Fail-stop lock poisoning:** `ramdb` intentionally uses standard lock poisoning (`.lock().unwrap()` / `.write().unwrap()`) rather than silently recovering poisoned locks. If a thread panics while holding a mutex or shard write lock (for example while mutating a shard, write head, or version tracker), subsequent calls fail-stop via poison panic instead of risking partial or divergent in-memory state being committed to the WAL. (In Rust `std::sync::RwLock`, panics while holding a read lock — such as inside a `get_with`/`for_each` callback — unwind without poisoning the lock; `SnapshotFinishGuard` also recovers `SnapshotResultSlot::result` on panic so `SnapshotHandle::wait()` never hangs.) Callers that need recovery after a worker panic must restart/reopen the `Database` from its durable WAL and snapshots.

## Durability & Failure Contract (`src/lib.rs`, `src/wal.rs`, `src/recovery.rs`)

- **LSN numbering & visibility:** Exclusive committed LSN starts at `0` on an empty database and increments by `1` on each successful `sync()`. `Database::get*`/`for_each` observe uncommitted writes (read-your-own-writes), `Reader::get*` observes strictly committed state without a global lock, and `ReadView` pins an exact committed LSN for multi-key atomic reads and scans.
- **Same-key concurrent writers:** If two concurrent `Writer` handles mutate the same key inside one `Epoch`, the winning value is nondeterministic (though in-memory state and WAL replay always agree). Deterministic state machines should partition keys across writers or serialize conflicting keys before applying.
- **`Epoch` drop semantics (poison-on-dirty-drop):** Dropping (or leaking via `mem::forget`) an `Epoch` without calling `sync()` or `sync_and_snapshot()` does not roll back in-memory mutations. If at least one mutation entered the epoch, the `Database` is permanently poisoned (`Error::Poisoned`) so partial batches can never commit under a later LSN. Committed `Reader` and `ReadView` handles never observe the dropped epoch (read-your-own-writes `Database::get*`/`for_each` still reflect in-memory state until the handle drops). Drop and reopen the `Database` to recover cleanly to the last committed LSN. Dropping an untouched `Epoch` (zero applied mutations) is harmless.
- **WAL write/sync errors & Linux page-cache limit:** A WAL write or sync error poisons `WalWriter` (preserving the original OS errno / `ErrorKind`, which also takes precedence over `Error::Poisoned`), returns `Error::Io`, and does not advance in-process `committed_lsn`. When `sync_file` fails during a commit, `ramdb-wal` issues a best-effort `ftruncate` back to the last durably synced commit offset before poisoning so a writable filesystem invalidates the unacked commit frame in the page cache; on writable open, `load_wal_file` also syncs the final retained WAL file (even when all surviving commits are snapshot-covered) so any prior unsynced truncation is durable before a replacement WAL is created. This is defense-in-depth, not a cure for storage faults: on Linux, failed writeback marks the affected page-cache pages clean while per-fd error reporting (`errseq_t`) allows a freshly opened fd's re-`fsync` to return `0`. If `ftruncate` fails (for example `EROFS`) or the host crashes before the next open syncs it, a restart can still accept that commit — treat storage `EIO` as a host/disk fault rather than blindly auto-restarting, and always reopen and inspect `current_lsn` before retrying.
- **WAL rollover errors:** Rollover runs asynchronously *after* the preceding commit is durable and `commit_cv` wakes `sync()`, so that `sync()` succeeds and advances `committed_lsn`, while `sync()` (and any subsequent writes/snapshots once `poisoned` is published) fail with `Error::Io`.
- **Snapshot failures & overlap:** `sync_and_snapshot()` always commits the epoch first; if another snapshot is already running, it returns `Ok((end_lsn, handle))` where `handle.wait()` yields `Err(Error::Busy)`. Failed snapshots remove temp files, unpin their `ReadView`, clear `snapshot_running`, and preserve prior WAL/snapshot coverage.
- **Recovery, verification & rollback:** See [docs/storage-format.md](storage-format.md#recovery-and-torn-tail-rules) for the exact torn-tail rules, strict `Database::verify`, read-only post-crash `Database::verify_recoverable`, `Database::open_at_lsn`, and two-phase `Database::open_truncate`. Read-write `Database::open` surfaces any truncated torn tail via `DbStats::torn_tail_bytes_truncated` / `torn_tail_reason` and a best-effort `stderr` diagnostic.
- **Exclusive directory lock:** `Database::open` holds a non-blocking `flock` on `LOCK`. Surviving `Reader` and `ReadView` handles hold only in-memory references and never delay WAL shutdown or `LOCK` release when `Database` drops.
- **macOS sync mode:** `Config::full_fsync` defaults to `true` (`fcntl(F_FULLFSYNC)`) on macOS for power-loss durability. Set `full_fsync: false` for plain `fsync(2)` when benchmarking. Ignored on Linux (`fdatasync(2)`).
- **Empty keys:** Rejected on write and during recovery (`Error::InvalidArgument` / `Error::Corruption`).

## In-Memory Table (`src/map.rs`, `src/arena.rs`)

- **Single-hash routing:** Each key is hashed once with keyed SipHash-2-4 (random 128-bit OS entropy key generated on open). Low bits select the shard; middle bits index the open-addressed table; top 7 bits form a 1-byte `ctrl` fingerprint (`0x80..=0xFF`, 64 tags per cache line; `0x00` = empty, `0x01` = deleted slot).
- **Compact 32-byte `Option<Entry>` slots:** Each `Entry` uses a `NonZeroU32` segment handle niche so `Option<Entry>` stays 32 bytes (two entries per cache line). Payloads (`<= 32 KiB`) live in shard-owned 64 KiB `Segment`s with a 12-byte self-describing header (`owner`, `key_len`, `val_len`). Rare larger items (`> 32 KiB`, up to the 4 MiB recovery limit) use dedicated fallback allocations.
- **Zero-alloc same-size overwrites:** Same-size overwrites copy directly in place inside the segment with zero allocation and zero cleaner traffic.
- **No global atomic contention on writes:** Per-shard `live_len` and `retained` mirrors live on each `ShardSlot` (mirroring `ShardTable::retained_count`) and are stored relaxed under the shard write lock.
- **Per-shard version slab and inline history:** Each shard stores `OldVersion` nodes in a flat indexed slab (`Vec<OldVersion>` + `u32` free list) rather than individually boxed nodes. Historical values up to 32 bytes live inline inside `OldVersion` with zero arena/heap allocation; larger historical values (`33B..=32 KiB`) live in the same shard-owned 64 KiB segments so both live items and MVCC history bypass `glibc` `malloc`.
- **Flat slab drop:** Because `OldVersion` chains are indexed into a flat `Vec<OldVersion>`, dropping an arbitrarily long version chain on a small thread stack never recurses.
- **Bimodal cost-benefit segment cleaning (`fresh_head` vs `survivor_head`):** Variable-size writes bump-allocate from `fresh_head`. When a closed segment reaches `live_bytes == 0` (or `survivor_head` empties), it returns to the shared `SegmentPool` immediately with zero copying. Otherwise, incremental cost-benefit cleaning (`((dead_bytes * age_weight) / (live_bytes + 4096))`) rescues live records from fragmented closed segments (`< 50%` live on foreground rollover, `< 65%` live during background GC) into `survivor_head`, separating long-lived cold survivors from short-lived fresh writes and returning empty 64 KiB segments to the pool under the shard write lock (safe without EBR or hazard pointers because readers only borrow under `ShardSlot.lock.read()`).

### Shared `mmap` Segment Pool & Allocator Behavior (`src/arena.rs`)

`ramdb` does not set a `#[global_allocator]` and stays strictly `libc`-only so host applications retain full control over their allocator and dependency tree.

All KV payloads and `> 32B` MVCC history up to 32 KiB are served from a shared `SegmentPool` (`src/arena.rs`) carved from 4 MiB anonymous `mmap` chunks (`64 × 64 KiB` segments per chunk, keeping VMA counts well below Linux's `vm.max_map_count`):
- **Demand-paged small-DB RSS:** On Linux, 4 MiB chunks set `MADV_NOHUGEPAGE` so small shards fault only the 4 KiB pages they write rather than triggering 2 MiB Transparent Huge Page amplification.
- **Fungible OS reclamation:** Up to 128 segments (8 MiB) stay warm for zero-syscall reuse. Excess returned segments release physical pages outside the pool mutex (`MADV_DONTNEED` on Linux, `MADV_FREE` on macOS), and fully cold 4 MiB chunks unmap in O(1) time via `u64` bitmasks (`cold_chunks`).
- **No external allocator required:** Bypassing `glibc` `malloc` for KV payloads and history avoids both `glibc` `mmap_lock` contention and multi-cycle size-class arena bloat (RSS stays bounded across mixed `16B <-> 1 KiB <-> 16 KiB` size-class shifts without linking `jemalloc`). Applications may still configure `jemalloc` or `mimalloc` for their own host allocations if desired.

## MVCC Visibility and Garbage Collection (`src/version.rs`, `src/map.rs`)

### Version Invariants
- Every committed mutation in epoch `E` is stamped with `lsn = E` (`0`-based). After `sync()` completes, `committed_lsn` advances atomically to `E + 1` (exclusive upper bound).
- An entry's head version and `prev` chain are strictly descending in `lsn` (`prev.lsn < self.lsn`).
- A reader observing exclusive `view_lsn` returns the newest version with `version.lsn < view_lsn`.
- Therefore:
  - `Database::get*` reads the head version directly (read-your-own-writes, including uncommitted `lsn == committed_lsn`).
  - `Reader::get*` loads `committed_lsn` (`Acquire`) under the shard read lock and returns the newest version with `version.lsn < committed_lsn` — uncommitted writes in the active epoch are never visible.
  - `ReadView` pins `view_lsn` in `VersionTracker` for its lifetime, isolating multi-key reads and scans from concurrent epochs and subsequent `sync()` calls.

### GC Safety Proof
Let `gc_committed` be `committed_lsn` and `active_views` be the sorted list of all currently pinned `ReadView` LSNs captured atomically under `VersionTracker.mu`:
- A version `v` with successor `newer` (where `v.lsn < newer.lsn`) is dead iff:
  1. `newer.lsn < gc_committed` (so no future `Reader` or `ReadView` can ever observe `v`), **and**
  2. No `lsn` in `active_views` lies in the half-open interval `(v.lsn, newer.lsn]` (because any view with `view_lsn > newer.lsn` sees `newer`, and any view with `view_lsn <= v.lsn` skips both `newer` and `v`).
- A head removal tombstone (`entry.is_removed()`, `entry.lsn < gc_committed`, `entry.prev == NO_OLD_VERSION`) is erased from the hash table once no active view needs any older version.
- **Fast inline path:** `VersionTracker` maintains `fast_gc_safe_lsn = min(committed_lsn, oldest_active_view_lsn)`. When `entry.lsn < fast_gc_safe_lsn`, no active or future reader can see `entry.prev`, allowing writers to reuse `entry.prev` in place and piggyback-prune committed dirty entries in the same shard.
- **Non-oldest pin reclamation:** When a middle `ReadView` drops (or all views drop), `VersionTracker` wakes `ramdb-bg`, which acquires `gc_sweep_mu` and sweeps only shards set in the `dirty_shards` bitset using the exact interval check above.

## Unified Snapshots (`src/snapshot.rs`)

Snapshotting requires no write hooks, no writer mutex, and no drain barrier:
1. `sync_and_snapshot()` commits `end_lsn`, advances `committed_lsn`, and pins a `ReadView` at `end_lsn` while `&mut self` prevents newer epochs from committing in between.
2. `ramdb-snap` iterates shards `0..lock_shards`. For each shard, it acquires the shard read lock only long enough to copy visible records into a staging buffer, then drops the read lock before CRC32C or disk I/O.
3. Once all shards are staged, `ramdb-snap` drops the `ReadView` *before* calling `sync_file` / `rename` / `sync_dir`, allowing retained old versions to be reclaimed while the disk flush completes.
4. On any snapshot I/O error, the temp file is removed, the `ReadView` is dropped, `snapshot_running` resets to `false`, and `max_snapshot_end_lsn` is unchanged so prior WAL coverage stays intact.

## Zero-2PC Multi-Shard Rollback (`min_retained_lsn`)

For multi-shard or multi-host deployments executing a deterministic block log (where committing 0-based block `height` advances exclusive `current_lsn` to `H = height + 1`):
- Each shard commits block `H - 1` (reaching exclusive LSN `H`) with a single local `sync()` (no distributed prepare/commit round-trip).
- The coordinator advances `Database::set_min_retained_lsn(Some(H))` on every shard only *after* all shards confirm exclusive LSN `H`.
- Post-snapshot and background cleanup are bounded by `min(max_snapshot_end_lsn, min_retained_lsn)`. A shard that snapshots at LSN `H` while a peer shard crashes at LSN `H - 1` keeps the snapshot/WAL chain needed to recover LSN `H - 1`.
- On restart, once all shards report height skew `<= 1` block, ahead shards call `Database::open_truncate(dir, common_lsn, cfg)` and replay from the block log.

## Dependency Footprint & `unsafe` Audit

```text
$ cargo tree -p ramdb
ramdb v0.1.0
└── libc v0.2.191
```

Hashing (SipHash-2-4), hardware-accelerated CRC32C (ARMv8 / x86_64 SSE4.2 with pure-safe fallback), framing, and threading use `std` only. All `unsafe` code in the `ramdb` library crate is isolated to three leaf modules:

| Module | Scope | Justification |
| --- | --- | --- |
| `src/os.rs` | Unix/OS syscalls (`fdatasync`, `fsync`, `fcntl(F_FULLFSYNC)`, `flock`, `writev`, `arc4random_buf`/`getrandom`) | Direct libc FFI wrappers over valid borrowed descriptors/buffers with checked return values (except `void` `arc4random_buf` and best-effort `flock(LOCK_UN)` on drop). |
| `src/crc32c.rs` | ARMv8 (`__crc32c*`) and x86_64 SSE4.2 (`_mm_crc32_*`) intrinsics plus aligned `*const u64` loads | Guarded by runtime feature detection (`is_aarch64_feature_detected!` / `is_x86_feature_detected!`) with alignment and length bounds checks; pure-safe fallback otherwise. |
| `src/arena.rs` | Anonymous `mmap` / `munmap` / `madvise` (`MADV_NOHUGEPAGE`, `MADV_DONTNEED`/`MADV_FREE`) and exclusive `Segment` slice views | Isolated 64 KiB segment pool carved from 4 MiB chunks; chunks stay pinned while any `Segment` is checked out and `madvise` runs only on exclusively owned slots. |
| All other modules (`lib.rs`, `map.rs`, `version.rs`, `wal.rs`, `snapshot.rs`, `recovery.rs`, `format.rs`, `siphash.rs`, `error.rs`) | **0 lines of `unsafe`** | 100% safe Rust. |
