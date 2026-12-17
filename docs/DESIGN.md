# ramdb Design and Concurrency

This document describes the architecture, lock hierarchy, MVCC visibility and garbage collection invariants, and `unsafe` boundaries of `ramdb`.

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
     │                    │     (seal & CRC32C chunk on producer if >= write_ahead)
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
   `WriteHead[h]` → `Shard[s].write()` (then `WriteHead[h]` is dropped before mutating the shard).
2. **WAL queue:**
   `WriteHead[h]` → `WalShared.queue_mu` (when sealing a chunk). `sync()` drains all `WriteHead`s after all `Writer`s have ended (enforced statically by consuming `Epoch<'_>`), then acquires `queue_mu`.
3. **MVCC GC:**
   `gc_sweep_mu` → `VersionTracker.mu` (to snapshot watermark) → `Shard[s].write()` (one shard at a time).
4. **File cleanup & retention:**
   `cleanup_mu` → `retention` (`RetentionState`).
   - `set_min_retained_lsn` takes `retention` alone when raising the floor (monotonic hot path), and acquires `cleanup_mu` before `retention` when lowering the floor so lowering never races an in-flight cleanup.
5. **Callback rule:** `get_with` and `for_each` invoke user callbacks while holding a shard read lock; callbacks must not re-enter the database.
6. **Fail-stop lock poisoning:** `ramdb` intentionally uses standard lock poisoning (`.lock().unwrap()`) rather than silently recovering poisoned locks. If a thread panics while mutating a shard, write head, or version tracker (or inside a `get_with`/`for_each` callback), subsequent calls fail-stop via poison panic instead of risking partial or divergent in-memory state being committed to the WAL. Callers that need recovery after a worker panic must restart/reopen the `Database` from its durable WAL and snapshots.

## WAL `fdatasync` Failure & Linux Page-Cache Limit

When `sync_file` fails during a commit, `ramdb-wal` issues a best-effort `ftruncate` back to the last durably synced commit offset before poisoning the writer so a writable filesystem invalidates the unacked commit frame in the page cache. On writable open, `load_wal_file` also syncs the final retained WAL file (even when all surviving commits are snapshot-covered) so any prior unsynced truncation is durable before a replacement WAL file is created.

This is best-effort defense-in-depth, not a cure for storage faults: on Linux, failed writeback marks the affected page-cache pages clean while per-fd error reporting (`errseq_t`) allows a freshly opened fd's re-`fsync` to return `0`. If `ftruncate` fails (for example `EROFS`) or the process dies beforehand, a restart without a reboot can still read the unacked commit from cache and accept it. Treat storage `EIO` as a host-level fault at the supervisor/ops layer rather than blindly auto-restarting.

## In-Memory Table (`src/map.rs`)

- **Single-hash routing:** Each key is hashed once with keyed SipHash-2-4 (random 128-bit OS entropy key generated on open). Low bits select the shard; middle bits index the open-addressed table; top 7 bits form a 1-byte `ctrl` fingerprint (`0x80..=0xFF`, 64 tags per cache line; `0x00` = empty, `0x01` = deleted slot).
- **Single contiguous allocation:** Each live `Entry` stores `key || value` in one `Box<[u8]>`. Same-size overwrites copy in place with zero heap allocations.
- **No global atomic contention on writes:** Per-shard `live_len` and `retained_count` mirrors live on each `ShardSlot` and are stored relaxed under the shard write lock.
- **Per-shard version recycling:** Inline piggyback GC recycles dead `Box<OldVersion>` nodes (preserving their `Vec<u8>` value buffers up to 4 KiB, capped at 16 nodes/shard) into a shard-local free list, avoiding cross-thread allocator contention on multi-socket servers.
- **Iterative chain drop:** `OldVersion` implements iterative `Drop` via `prev.take()` so dropping an arbitrarily long version chain on a small thread stack never overflows.

### Why Safe `ShardTable` Instead of an Unsafe Moving Slab?

The original C++ `ramdb` uses an `mmap`-backed moving slab allocator with a parallel background compactor. Benchmarking our 100% safe `ShardTable` on both Apple M4 Max and Linux AMD EPYC 9554 (64c/128t) showed:
- Lower RSS than C++ `ramdb` under `qualify` and `churn` without pre-reserving >1 GiB virtual arenas.
- Linear read scaling to ~300M spread reads/sec at 64 threads with flat hot-key performance (~22M/sec).
- With `jemalloc`, 64-worker `grow` / `replace` hits 3.1 ms per 64k batch (7.5M ops/sec including ext4 `fdatasync`).
- Zero slab fragmentation stalls and 100% snapshot completion under mixed-size `churn`.

For applications that later need per-instance arenas or enforced `heap_bytes` caps, Rust 1.100's `std::alloc::Allocator` offers a safe path without writing a custom moving slab.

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
- A head removal tombstone (`entry.removed == true`, `entry.lsn < gc_committed`, `entry.prev.is_none()`) is erased from the hash table once no active view needs any older version.
- **Fast inline path:** `VersionTracker` maintains `fast_gc_safe_lsn = min(committed_lsn, oldest_active_view_lsn)`. When `entry.lsn < fast_gc_safe_lsn`, no active or future reader can see `entry.prev`, allowing writers to reuse `entry.prev` in place and piggyback-prune committed dirty entries in the same shard.
- **Non-oldest pin reclamation:** When a middle `ReadView` drops (or all views drop), `VersionTracker` wakes `ramdb-bg`, which acquires `gc_sweep_mu` and sweeps only shards set in the `dirty_shards` bitset using the exact interval check above.

## Unified Snapshots (`src/snapshot.rs`)

Snapshotting requires no write hooks, no writer mutex, and no drain barrier:
1. `sync_and_snapshot()` commits `end_lsn`, advances `committed_lsn`, and pins a `ReadView` at `end_lsn` while `&mut self` prevents newer epochs from committing in between.
2. `ramdb-snap` iterates shards `0..lock_shards`. For each shard, it acquires the shard read lock only long enough to copy visible records into a staging buffer, then drops the read lock before CRC32C or disk I/O.
3. Once all shards are staged, `ramdb-snap` drops the `ReadView` *before* calling `sync_file` / `rename` / `sync_dir`, allowing retained old versions to be reclaimed while the disk flush completes.
4. On any snapshot I/O error, the temp file is removed, the `ReadView` is dropped, `snapshot_running` resets to `false`, and `max_snapshot_end_lsn` is unchanged so prior WAL coverage stays intact.

## Zero-2PC Multi-Shard Rollback (`min_retained_lsn`)

For multi-shard or multi-host deployments executing a deterministic block log (`LSN == height + 1`):
- Each shard commits block `H` with a single local `sync()` (no distributed prepare/commit round-trip).
- The coordinator advances `Database::set_min_retained_lsn(Some(H))` on every shard only *after* all shards confirm `H`.
- Post-snapshot and background cleanup are bounded by `min(max_snapshot_end_lsn, min_retained_lsn)`. A shard that snapshots at `H` while a peer shard crashes at `H - 1` keeps the snapshot/WAL chain needed to recover `H - 1`.
- On restart, once all shards report height skew `<= 1` block, ahead shards call `Database::open_truncate(dir, common_lsn, cfg)` and replay from the block log.

## `unsafe` Audit

All `unsafe` code in the `ramdb` library crate is isolated to two leaf modules:

| Module | Scope | Justification |
| --- | --- | --- |
| `src/os.rs` | POSIX syscalls (`fdatasync`, `fsync`, `fcntl(F_FULLFSYNC)`, `flock`, `writev`, `arc4random_buf`/`getrandom`) | Direct libc FFI wrappers with checked return values and valid borrowed descriptors/buffers. |
| `src/crc32c.rs` | ARMv8 (`__crc32c*`) and x86_64 SSE4.2 (`_mm_crc32_*`) intrinsics | Guarded by runtime feature detection (`is_aarch64_feature_detected!` / `is_x86_feature_detected!`) with alignment and length bounds checks; pure-safe fallback otherwise. |
| All other modules (`lib.rs`, `map.rs`, `version.rs`, `wal.rs`, `snapshot.rs`, `recovery.rs`, `format.rs`, `siphash.rs`, `error.rs`) | **0 lines of `unsafe`** | 100% safe Rust. |
