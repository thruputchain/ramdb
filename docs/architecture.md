# RamDB Architecture

This document describes the architecture, lock hierarchy, durability and failure contract, segment pool & memory layout, MVCC visibility and garbage collection invariants, online snapshots, opt-in live batch APIs, and `unsafe` boundaries of RamDB (`ramdb`). See [docs/religion.md](religion.md) for the systems beliefs and tradeoffs behind these choices, [docs/storage-format.md](storage-format.md) for the on-disk format, and [docs/testing.md](testing.md) for fault and crash verification.

## System Overview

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
     ├─ apply_parallel / apply_partitions ──► ParallelWriter<'_> (scoped batch apply into active epoch)
     │
     └─ sync() ──► drain dirty WriteHeads ──► ramdb-wal (writev + sync_file)
                       │
                       └─ advance VersionTracker.committed_lsn (atomic publish)

  Readers (Clone + Send + Sync)
     ├─ Reader::get*        ──► Shard.read(), read version < committed_lsn
     ├─ ReadView            ──► pins exact view_lsn in VersionTracker (also used by ramdb-snap)
     └─ live::LatestReader  ──► Shard.read(), reads latest head including uncommitted writes
```

**Threads per open `Database`:** two persistent background threads (`ramdb-wal` for WAL I/O and rollover, `ramdb-bg` for MVCC GC and background segment cleaning), a third (`ramdb-wal-wb`) on Linux when `Config::wal_writeback_bytes` is not 0, plus an on-demand `ramdb-snap` thread during `sync_and_snapshot()` and scoped `ramdb-apply` worker threads during `apply_partitions()` when `workers > 1`.

## Lock Hierarchy

To prevent deadlocks, locks are always acquired in the following strict partial orders:

1. **Write path (handoff, never held simultaneously in reverse):**
   `WriteHead[h]` → `Shard[s].write()` (then `WriteHead[h]` is dropped before mutating the shard) → `SegmentPool.state` (leaf lock, never held across OS `mmap`/`madvise`/`munmap` syscalls).
2. **WAL queue:**
   `WriteHead[h]` → `wal::Shared.queue_mu` (and `wal::Shared.free_bufs` when sealing a chunk). `sync()` drains all `WriteHead`s after all `Writer`s have ended (enforced statically by consuming `Epoch<'_>`), then acquires `queue_mu`. `wal::WritebackShared.mu` (the writeback handoff) is a leaf: never held with `queue_mu`, across a syscall, or across a join.
3. **MVCC GC:**
   `gc_sweep_mu` spans the sweep. Inside it, `VersionTracker.mu` is acquired and released to capture `(gc_committed, active_views)` *before* taking any shard lock; then `Shard[s].write()` is acquired one shard at a time → `SegmentPool.state` (leaf lock during segment cleaning/drop).
4. **File cleanup & retention:**
   `cleanup_mu` → `retention` (`RetentionState`).
   - `set_min_retained_lsn` takes `retention` alone when raising the floor (monotonic hot path), and acquires `cleanup_mu` before `retention` when lowering the floor so lowering never races an in-flight cleanup.
5. **Background wakeup (`bg_wakeup`):**
   Leaf lock — never nests over shard locks, `gc_sweep_mu`, `cleanup_mu`, or `VersionTracker.mu`. `VersionTracker` always releases `VersionTracker.mu` before invoking its wakeup callback to lock `bg_wakeup` and notify `ramdb-bg`.
6. **Callback rule:** `get_with`, `get_tagged_with`, `for_each`, `for_each_tagged`, `ReadView::scan_partition_tagged`, and `live::LatestReader::scan_partition_tagged` invoke user callbacks while holding a shard read lock. Callbacks must not re-enter the same database, even through a read-only handle (`Reader`, `ReadView`, `Database`, `LatestReader`), because a nested read deadlocks once a writer queues on the same shard.
7. **Fail-stop lock poisoning:** `ramdb` intentionally uses standard lock poisoning (`.lock().unwrap()` / `.write().unwrap()`) rather than silently recovering poisoned locks. If a thread panics while holding a mutex or shard write lock (for example while mutating a shard, write head, or version tracker), subsequent calls fail-stop via poison panic instead of risking partial or divergent in-memory state being committed to the WAL. (In Rust `std::sync::RwLock`, panics while holding a read lock — such as inside a `get_with`/`for_each` callback — unwind without poisoning the lock; `SnapshotFinishGuard` also recovers `SnapshotResultSlot::result` on panic so `SnapshotHandle::wait()` never hangs.) A shard mutation that returns an error or unwinds after a successful WAL append poisons the epoch, including on direct writes. A caller that catches the panic cannot commit the unapplied record. Reopen the `Database` from its durable WAL and snapshots after a worker panic.

## Durability & Failure Contract (`crates/ramdb/src/lib.rs`, `wal.rs`, `recovery.rs`)

- **LSN numbering & visibility:** Exclusive committed LSN starts at `0` on an empty database and increments by `1` on each successful `sync()`. `Database::get*`/`for_each` observe uncommitted writes (read-your-own-writes), `Reader::get*` observes strictly committed state without a global lock, and `ReadView` pins an exact committed LSN for multi-key atomic reads and scans.
- **Same-key concurrent writers:** If two concurrent `Writer` handles mutate the same key inside one `Epoch`, the winning value is nondeterministic (though in-memory state and WAL replay always agree). Deterministic state machines should partition keys across writers or serialize conflicting keys before applying.
- **`Epoch` drop & batch-apply failure semantics (poison-on-dirty-drop):** Dropping (or leaking via `mem::forget`) an `Epoch` without calling `sync()` or `sync_and_snapshot()` does not roll back in-memory mutations. If at least one mutation entered the epoch, the `Database` is permanently poisoned (`Error::Poisoned`) so partial batches can never commit under a later LSN. Likewise, if a `Database::apply_parallel` or `Database::apply_partitions` callback returns `Err` or unwinds after applying at least one mutation, the `Database` is poisoned. Committed `Reader` and `ReadView` handles never observe the dropped epoch (read-your-own-writes `Database::get*`/`for_each` and `live::LatestReader` still read live in-memory state regardless of poison). Drop and reopen the `Database` to recover cleanly to the last committed LSN. Dropping an untouched `Epoch` (zero applied mutations) is harmless.
- **WAL write/sync errors & Linux page-cache limit:** A WAL write or sync error poisons `WalWriter` (preserving the original OS errno / `ErrorKind`, which also takes precedence over `Error::Poisoned`), returns `Error::Io`, and does not advance in-process `committed_lsn`. When `sync_file` fails during a commit, `ramdb-wal` issues a best-effort `ftruncate` back to the last durably synced commit offset before poisoning so a writable filesystem invalidates the unacked commit frame in the page cache; on writable open, `load_wal_file` also syncs the final retained WAL file (even when all surviving commits are snapshot-covered) so any prior unsynced truncation is durable before a replacement WAL is created. This is defense-in-depth, not a cure for storage faults: on Linux, failed writeback marks the affected page-cache pages clean while per-fd error reporting (`errseq_t`) allows a freshly opened fd's re-`fsync` to return `0`. If `ftruncate` fails (for example `EROFS`) or the host crashes before the next open syncs it, a restart can still accept that commit — treat storage `EIO` as a host/disk fault rather than blindly auto-restarting, and always reopen and inspect `current_lsn` before retrying.
- **Early WAL writeback (Linux):** After the WAL thread writes chunks ahead of `sync()`, it posts the whole pages to the `ramdb-wal-wb` thread once `Config::wal_writeback_bytes` (default 0, off; no thread) are pending. That thread calls `sync_file_range(SYNC_FILE_RANGE_WRITE)`, which can block while the device queue is full, so it runs off the commit path. The handoff is one slot: a new range extends a pending one, and a commit's `fdatasync` drops the pending range because its pages are then durable. The call only starts the device transfer. It does not make data durable and never uses the `WAIT` flags, because those consume the `errseq_t` error that the commit's `fdatasync` must report. Opening the database makes one call on the `LOCK` file before recovery and fails if it does (for example a sandbox that denies it). After that, a failed call is counted (`DbStats::wal_writeback_errors`) and skipped: it only loses the head start, because the commit's `fdatasync` writes the same pages and reports any writeback error the filesystem recorded. The writeback thread never poisons `WalWriter` and never fails a commit.
- **WAL rollover errors:** Rollover runs asynchronously *after* the preceding commit is durable and `commit_cv` wakes `sync()`, so that `sync()` succeeds and advances `committed_lsn`, while the next `sync()` (and any subsequent writes/snapshots once `poisoned` is published) fails with `Error::Io`.
- **Snapshot failures & overlap:** `sync_and_snapshot()` always commits the epoch first; if another snapshot is already running, it returns `Ok((end_lsn, handle))` where `handle.wait()` yields `Err(Error::Busy)`. `SnapshotHandle` is `#[must_use]`. Failed snapshots remove temp files, unpin their `ReadView`, clear `snapshot_running`, preserve prior WAL/snapshot coverage, record `DbStats::snapshot_failures` and `DbStats::last_snapshot_error` (cleared on the next successful snapshot), and back off `snapshot_recommended()` exponentially in WAL bytes written since the failure (`1x wal_file_threshold` up to the normal snapshot threshold).
- **Recovery, verification & rollback:** See [docs/storage-format.md](storage-format.md#recovery-and-torn-tail-rules) for the exact torn-tail rules, strict `Database::verify`, read-only post-crash `Database::verify_recoverable`, `Database::open_at_lsn`, and two-phase `Database::open_truncate`. Read-write `Database::open` surfaces any truncated torn tail via `DbStats::torn_tail_bytes_truncated` / `torn_tail_reason` and a best-effort `stderr` diagnostic.
- **Exclusive directory lock:** `Database::open` holds a non-blocking `flock` on `LOCK`. Surviving `Reader` and `ReadView` handles hold only in-memory references and never delay WAL shutdown or `LOCK` release when `Database` drops.
- **macOS sync mode:** `Config::full_fsync` defaults to `true` (`fcntl(F_FULLFSYNC)`) on macOS for power-loss durability. Set `full_fsync: false` for plain `fsync(2)` when benchmarking. Ignored on Linux (`fdatasync(2)`).
- **Empty keys:** Rejected on write and during recovery (`Error::InvalidArgument` / `Error::Corruption`).

## In-Memory Table (`crates/ramdb/src/map.rs`, `arena.rs`)

- **Single-hash routing:** Each key is hashed once with keyed SipHash-2-4 (random 128-bit OS entropy key generated on open). Low bits select the shard; middle bits index the open-addressed table; top 7 bits form a 1-byte `ctrl` fingerprint (`0x80..=0xFF`, 64 tags per cache line; `0x00` = empty, `0x01` = deleted slot).
- **Compact 32-byte `Option<Entry>` slots:** Each `Entry` uses a `NonZeroU32` segment handle niche so `Option<Entry>` stays 32 bytes (two entries per cache line). Aligned records up to 32 KiB (12-byte self-describing header `owner`/`key_len`/`val_len` + key + value, max `32,756 B` live `key + value`) live in shard-owned 64 KiB `Segment`s. Larger records (`> 32 KiB`, up to the 4 MiB format limit) use dedicated fallback allocations.
- **In-place same-size overwrites:** Same-size overwrites update the head record in place inside the segment (and reuse dead `OldVersion` slots and buffers in place when unpinned).
- **No global atomic contention on writes:** Per-shard `live_len` and `retained` mirrors live on each `ShardSlot` (mirroring `ShardTable::retained_count`) and are stored relaxed under the shard write lock.
- **Per-shard version slab and inline history:** Each shard stores `OldVersion` nodes in a flat system-heap slab (`Vec<OldVersion>` + `u32` free list, trimmed back on idle GC) rather than individually boxed nodes. Historical values up to 32 bytes live inline inside `OldVersion` with zero extra allocation; larger historical records (`33 B` up to the 32 KiB aligned record limit) live in the same `mmap`-backed 64 KiB `SegmentPool` segments so payload bytes bypass the system allocator.
- **Flat slab drop:** Because `OldVersion` chains are indexed into a flat `Vec<OldVersion>`, dropping an arbitrarily long version chain on a small thread stack never recurses.
- **Bimodal cost-benefit segment cleaning (`fresh_head` vs `survivor_head`):** Variable-size writes bump-allocate from `fresh_head`. When a closed segment reaches `live_bytes == 0` (or `survivor_head` empties), it returns to the shared `SegmentPool` immediately with zero copying. Otherwise, incremental cost-benefit cleaning (`(dead_bytes * age_weight * 1024) / (live_bytes + 4096)`) rescues live records from fragmented closed segments (`< 50%` live on foreground rollover, `< 65%` live during background GC) into `survivor_head`, separating long-lived cold survivors from short-lived fresh writes and returning empty 64 KiB segments to the pool under the shard write lock (safe without EBR or hazard pointers because readers only borrow under `ShardSlot.lock.read()`).

### Shared `mmap` Segment Pool & Memory Behavior (`crates/ramdb/src/arena.rs`)

`ramdb` does not set a `#[global_allocator]` and stays strictly `libc`-only so host applications retain full control over their allocator and dependency tree.

All KV records and `> 32 B` MVCC history up to 32 KiB aligned record size are served from a shared `SegmentPool` (`crates/ramdb/src/arena.rs`) carved from 4 MiB anonymous `mmap` chunks (`64 × 64 KiB` segments per chunk, keeping VMA counts well below Linux's `vm.max_map_count`):
- **Demand-paged small-DB RSS and per-shard floor:** On Linux, 4 MiB chunks set `MADV_NOHUGEPAGE` so small shards fault only the 4 KiB pages they write rather than triggering 2 MiB Transparent Huge Page amplification. However, once a shard receives writes, it leases at least one 64 KiB `fresh_head` segment (and up to a second 64 KiB `survivor_head` after cleaning), creating a post-churn allocation floor of roughly `lock_shards × 64..=128 KiB` regardless of live dataset size. `Config::default()` sets `lock_shards = (cores * 16).next_power_of_two().clamp(256, 1024)` (~16–64 MiB single-head floor); small embedded databases can set a lower power of 2 (e.g. `64`), while large high-core workloads can raise it to `2048` or `4096`.
- **Fungible OS reclamation:** Up to 128 segments (8 MiB) stay warm for zero-syscall reuse. Excess returned segments release physical pages outside the pool mutex (`MADV_DONTNEED` on Linux, `MADV_FREE` on macOS), and fully cold 4 MiB chunks above `MIN_RETAINED_CHUNKS` unmap in O(1) time via `u64` bitmasks (`cold_chunks`).
- **No external allocator required:** Bypassing `glibc` `malloc` for KV records and history avoids both `glibc` `mmap_lock` contention and multi-cycle size-class arena bloat (RSS stays bounded across mixed `16 B <-> 1 KiB <-> 16 KiB` size-class shifts without linking `jemalloc`). Applications may still configure `jemalloc` or `mimalloc` for their own host allocations if desired.

### Capacity, Recovery Time & Snapshot-Pin Sizing

Plan memory and disk around these structural formulas (assuming default `snapshot_recommended()` threshold `max(512 MiB, previous snapshot size)` and single-snapshot retention):

- **In-memory per-key overhead:** ~50–90 B per live key (32 B `Option<Entry>` + 1 B `ctrl` at ~7/8 max load + 12 B segment record header + 4 B alignment + closed-segment fragmentation), plus the post-churn `lock_shards × 64..=128 KiB` segment floor. Inspect live breakdowns at runtime with `Database::memory_stats()`.
- **Snapshot pin duration & memory spike:** `write_snapshot_from_view` pins a `ReadView` across the shard scan (`≈ snapshot_bytes / snapshot_write_bandwidth`) and drops it *before* final flush, `sync_file`, `rename`, and `sync_dir`. Under overwrite-heavy workloads, retained `OldVersion` history during the pin can add up to ~+1× live state on top of staging buffers.
- **Peak disk usage:** `old snapshot + new snapshot.tmp + retained WAL + concurrent growth`. When snapshotting on recommendation and live state exceeds the 512 MiB floor, peak disk reaches roughly **~3× snapshot size** before post-snapshot cleanup removes the old snapshot and superseded WALs; for smaller databases or delayed/failing snapshots, add the full uncovered WAL size.
- **Disk write amplification:** Roughly **~2×** steady-state bytes written (1× WAL append + ~1× full snapshot rewrite once uncovered WAL reaches the snapshot threshold).
- **Recovery time (RTO):** Startup reads one full snapshot plus all uncovered WAL written since that snapshot (up to `max(512 MiB, previous snapshot size)` when the caller snapshots on `snapshot_recommended()`, or larger if snapshots are delayed, skipped, or backing off after failures). Measured at ~0.95 GB/s warm on Apple Silicon; cold NVMe recovery scales with sequential read bandwidth and CPU CRC/insert throughput.

## Opt-In Live & Parallel Batch APIs (`crates/ramdb/src/live.rs`, `lib.rs`)

For host engines (such as block executors with their own thread pool) that need uncommitted read visibility or parallel batch application without spawning new threads per batch:
- **`live::LatestReader` (`Database::latest_reader`):** Lightweight handle (`Clone + Send + Sync`) that reads the latest head version under `ShardSlot.lock.read()` without any global mutex, including uncommitted writes in the active epoch, and supports partition-level scans (`scan_partition_tagged`). Because it reads raw in-memory state, it does not check `Database` poison status; the coordinator owns epoch/poison lifecycles.
- **`Database::apply_parallel` & `Database::apply_partitions` (`live::ParallelWriter`):** Apply a batch of mutations into the active epoch using either a caller-owned thread pool (`apply_parallel`, passing a `Send + Sync` `ParallelWriter` scoped to the closure) or `ramdb`-scoped worker threads (`apply_partitions`). Callers using `apply_parallel` must join all worker threads before the closure returns; if the closure returns `Err` or unwinds after applying a mutation, the `Database` is poisoned.

## MVCC Visibility and Garbage Collection (`crates/ramdb/src/version.rs`, `map.rs`)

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

## Unified Snapshots (`crates/ramdb/src/snapshot.rs`)

Snapshotting requires no write hooks, no writer mutex, and no drain barrier:
1. `sync_and_snapshot()` commits `end_lsn`, advances `committed_lsn`, and pins a `ReadView` at `end_lsn` while `&mut self` prevents newer epochs from committing in between.
2. `ramdb-snap` iterates shards `0..lock_shards`. For each shard, it acquires the shard read lock only long enough to copy visible records into a staging buffer, then drops the read lock before CRC32C or disk I/O.
3. Once all shards are staged, `ramdb-snap` drops the `ReadView` *before* calling `sync_file` / `rename` / `sync_dir`, allowing retained old versions to be reclaimed while the disk flush completes.
4. On any snapshot I/O error, the temp file is removed, the `ReadView` is dropped, `snapshot_running` resets to `false`, and `max_snapshot_end_lsn` is unchanged so prior WAL coverage stays intact.

## Zero-2PC Multi-Shard Rollback (`min_retained_lsn`)

`ramdb` provides the single-database retention and rollback primitives (`Config::min_retained_lsn`, `Database::set_min_retained_lsn`, and `Database::open_truncate`) that allow multi-shard clusters with an external deterministic block log to commit without distributed two-phase commit:
- Each shard commits block `H - 1` (reaching exclusive LSN `H`) with a single local `sync()`, and only advances `set_min_retained_lsn(Some(H))` once every shard confirms `H`.
- Post-snapshot and background cleanup are bounded by `min(max_snapshot_end_lsn, min_retained_lsn)`, preserving the history needed to roll an ahead shard back via `open_truncate(dir, common_lsn, cfg)` after a partial crash.
- See [`crates/ramdb-shard/README.md`](../crates/ramdb-shard/README.md#protocol--safety-invariants) for the full multi-process `ramdb-shard` fencing, recovery, and offline resharding protocol.

## Dependency Footprint & `unsafe` Audit

```text
$ cargo tree -p ramdb
ramdb v0.1.0
└── libc v0.2.191
```

Hashing (SipHash-2-4), hardware-accelerated CRC32C (ARMv8 / x86_64 SSE4.2 with pure-safe fallback), framing, and threading use `std` only. The sibling workspace crates [`ramdb-shard`](../crates/ramdb-shard/README.md) (`ramdb` + `libc`) and [`ramdb-tx`](../crates/ramdb-tx/README.md) (`ramdb` + `ramdb-shard`, `#![forbid(unsafe_code)]`) share the same `libc`-only dependency boundary. All `unsafe` code in the `ramdb` library crate is isolated to three leaf modules:

| Module | Scope | Justification |
| --- | --- | --- |
| `crates/ramdb/src/os.rs` | Unix/OS syscalls (`fdatasync`, `fsync`, `fcntl(F_FULLFSYNC)`, `sync_file_range`, `flock`, `writev`, `arc4random_buf`/`getrandom`) | Direct libc FFI wrappers over valid borrowed descriptors/buffers with checked return values (except `void` `arc4random_buf` and best-effort `flock(LOCK_UN)` on drop). |
| `crates/ramdb/src/crc32c.rs` | ARMv8 (`__crc32c*`) and x86_64 SSE4.2 (`_mm_crc32_*`) intrinsics plus aligned `*const u64` loads | Guarded by runtime feature detection (`is_aarch64_feature_detected!` / `is_x86_feature_detected!`) with alignment and length bounds checks; pure-safe fallback otherwise. |
| `crates/ramdb/src/arena.rs` | Anonymous `mmap` / `munmap` / `madvise` (`MADV_NOHUGEPAGE`, `MADV_DONTNEED`/`MADV_FREE`) and exclusive `Segment` slice views | Isolated 64 KiB segment pool carved from 4 MiB chunks; chunks stay pinned while any `Segment` is checked out and `madvise` runs only on exclusively owned slots. |
| All other modules (`lib.rs`, `live.rs`, `map.rs`, `version.rs`, `wal.rs`, `snapshot.rs`, `recovery.rs`, `format.rs`, `siphash.rs`, `error.rs`) | **0 lines of `unsafe`** | 100% safe Rust. |
