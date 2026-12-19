# Working with RamDB

If you're building an application, start with [Using RamDB](#using-ramdb).
If you're changing or reviewing the engine, start with
[Contributing to RamDB](#contributing-to-ramdb).

## Using RamDB

Choose RamDB (`ramdb`) for point lookups, updates, deletes and full scans when the live
state fits in RAM. Budget extra memory for old versions pinned by `ReadView` and
for snapshot staging. There are no ordered range scans or secondary indexes.
See the [quick start](README.md#quick-start) and the public API in [crates/ramdb/src/lib.rs](crates/ramdb/src/lib.rs).

### Pick an example

| If you need to… | Start here |
| --- | --- |
| Publish a shipment and read consistent stock counts | [inventory.rs](crates/ramdb/examples/inventory.rs) |
| Reserve stock under contention | [transactions.rs](crates/ramdb-tx/examples/transactions.rs) |
| Apply disjoint updates in one tick | [game_server.rs](crates/ramdb/examples/game_server.rs) |
| Apply transfers and audit balances while writes continue | [ledger.rs](crates/ramdb/examples/ledger.rs) |
| Batch independent client writes and acknowledge them after commit | [group_commit.rs](crates/ramdb/examples/group_commit.rs) |
| Coordinate several embedded databases in one process | [sharded.rs](crates/ramdb/examples/sharded.rs) |
| Read a stock report across two TCP shards | [shard_client.rs](crates/ramdb-shard/examples/shard_client.rs) |
| Run strictly serializable key-value transactions (local or sharded) | [ramdb-tx](crates/ramdb-tx/README.md) |

Run `cargo run -p ramdb --example inventory` from the repository root.
See [the examples guide](examples/README.md) for all commands.

### Read consistent state and commit a batch

- `Database::get` sees pending writes. Use `Reader::get` for the latest committed
  value. Two calls can straddle a commit. For a balance check, call
  `reader.snapshot()` once and read both accounts through that `ReadView`.
  Drop the view promptly so the engine can reclaim old versions.
- Keep `get_with` and `for_each` callbacks short. They run under a shard read
  lock. Don't call back into the same database from them — including read-only
  calls through another handle (`Reader`, `ReadView`, `LatestReader`, `Database`)
  — because a nested read deadlocks once a writer queues on the same shard.
- One coordinator owns the database and calls `begin_epoch()`. Give each worker
  a `Writer`. If order matters, send all mutations for a key to the same worker
  in input order. Concurrent writes to the same key have no deterministic winner.
- Validate the batch before applying it. Join the workers and check their results
  before calling `epoch.sync()`. Acknowledge the batch only after sync succeeds.
  The returned log sequence number (LSN) is the exclusive upper bound of
  committed epochs. Committing epoch 0 returns LSN 1.
- If a worker fails, don't sync the partial batch. Dropping an untouched epoch
  is safe. Dropping a dirty epoch poisons the database. Drop and reopen the
  database before writing again. Get fresh readers with `db.reader()` because
  surviving readers still see the old map.
- A `ReadView` lives in memory. For a full snapshot on disk, check
  `db.snapshot_recommended()` before `db.begin_epoch()`, which borrows the
  database. If a snapshot is due, use `epoch.sync_and_snapshot()` in place of `epoch.sync()`.
  A successful return gives you the committed LSN and a handle. If
  `handle.wait()` returns `Busy` or an I/O error, the epoch still committed.
  Don't replay the batch because the snapshot failed.

### Embedding with live reads

Host engines (such as block executors with their own thread pool) can embed
RamDB directly with `Database::put_tagged`, `Database::apply_parallel`,
`Database::sync`, and `live::LatestReader`:

- **`LatestReader` reads raw in-memory state** (including uncommitted writes in
  the active epoch) and does **not** check database poison status. When
  `apply_parallel`, `put_tagged`, or `sync` fails, check `db.is_poisoned()`: if
  poisoned, stop serving `LatestReader` reads immediately, drop the `Database`
  and all reader handles, and reopen from disk.
- **Join every worker thread before `apply_parallel`'s closure returns.** Late
  mutations after the closure exits violate WAL-vs-map ordering. If the closure
  returns `Err` or unwinds after applying a mutation, the database is poisoned.
- **Keep the `#[must_use]` `SnapshotHandle`** returned by
  `sync_and_snapshot()` and reap `handle.wait()` on a subsequent tick (or check
  `DbStats::snapshot_failures` and `last_snapshot_error`). Failed snapshots do
  not poison the database, and `snapshot_recommended()` backs off exponentially
  in WAL bytes after a failure.
- **Inspect `db.memory_stats()`** for arena live/used/checked-out/mapped bytes,
  `large_items_bytes`, table capacity/bytes, `retained_version_bytes`, and
  `cleaner_bytes_relocated`.
- **On `sync()` `Error::Io`, treat the commit outcome as uncertain.** Resolve
  the storage fault, reopen, and compare `db.stats().current_lsn` with the
  expected LSN before replaying.

### Recover or inspect a database

Stop writers before inspecting the files. Preserve a copy if corruption is
suspected. See the [recovery rules](docs/storage-format.md#recovery-and-torn-tail-rules).

- Use `Database::verify` for strict integrity checks. Use
  `Database::verify_recoverable` to inspect the recoverable LSN, tail length and
  reason. Both are read-only. Compare the LSN with any durable record of
  acknowledged writes before proceeding.
- Writable `Database::open` can truncate the tail of the write-ahead log (WAL),
  even if the damaged commit was acknowledged. Check
  `DbStats::torn_tail_bytes_truncated` and `torn_tail_reason`.
- A sync I/O error leaves the outcome uncertain. Resolve the storage fault,
  reopen and compare `db.stats().current_lsn` with the LSN you expected from
  `sync()`. Don't retry a batch that recovery already applied.
- Use `open_at_lsn` for a read-only historical view. `open_truncate` discards
  later commits. Use it only for an intentional rollback.
- With `ramdb-shard`, persist each deterministic block in an external log
  before `commit_block`. After an uncertain commit, discard the coordinator,
  call `connect_and_recover`, skip the first `confirmed_lsn()` blocks in the log
  and replay the rest before serving reads. The application
  owns the log, replay and replication. See the [shard protocol](crates/ramdb-shard/README.md#protocol--safety-invariants).

## Contributing to RamDB

Trace the public operation through its callers and tests before editing.
Identify the invariant the change must preserve. For a bug fix, add a
regression test that reproduces the failure.

| Area | Where to look | What to preserve |
| --- | --- | --- |
| Epochs, live APIs & readers | `crates/ramdb/src/lib.rs`, `live.rs`, `version.rs`, `map.rs` | Publish only durable commits to `Reader`/`ReadView`. A view at LSN N sees versions with LSN < N. Retain every version a pinned view can see. |
| Memory arena & cleaner | `crates/ramdb/src/arena.rs`, `map.rs` | Keep `map.rs` 100% safe Rust and `Option<Entry>` at 32 bytes. Never hold `SegmentPool.state` across `mmap`/`madvise`/`munmap`. Keep RSS bounded under mixed-size churn. |
| Write path | `crates/ramdb/src/wal.rs`, `map.rs` | Preserve same-key order across WAL append, map mutation and replay. Keep the write-head to shard lock order. |
| Snapshots and cleanup | `crates/ramdb/src/lib.rs`, `snapshot.rs`, `recovery.rs` | Release shard locks before disk I/O. Wait for [directory sync after rename](docs/storage-format.md#online-full-snapshot-sync_and_snapshot) and respect `min_retained_lsn` before reclaiming history. |
| Storage format | `crates/ramdb/src/format.rs`, `recovery.rs`, `os.rs` | Check compatibility with existing files. Keep verification read-only and distinguish interior corruption from a torn final tail. |
| Distributed shards | `crates/ramdb-shard/src/` | Preserve partition routing, coordinator fencing and rollback to the last common LSN after a partial commit. |
| Transactions | `crates/ramdb-tx/src/` | Preserve strict serializability, fail-closed `Tx` poisoning on error, and zero-`unsafe` / `libc`-only footprint. |

### Code and comments

- Prefer self-documenting code over comments that can drift from the implementation.
- Comment non-obvious invariants, lock ordering, atomic memory ordering, wire/on-disk layouts, and `SAFETY:` preconditions. Avoid line-by-line narration, redundant formulas, and commit-history commentary.
- Keep `ramdb` core, `ramdb-shard`, and `ramdb-tx` strictly `libc`-only with `crates/ramdb/src/map.rs` and `crates/ramdb-tx/src/` 100% safe Rust.
- **Binary placement:** Published crates (`ramdb`, `ramdb-shard`, `ramdb-tx`) ship their library plus only binaries users run in production (currently `shardd` in `ramdb-shard`). Crash oracles, benchmarks, and probes live in `ramdb-tools` (`publish = false`).

### Invariant rules for core changes

- **Identity before tolerance:** Check `magic`, `version`, and `commit.lsn == expected_file_lsn` before entering torn-tail tolerance branches. Never treat a valid salted `Commit` for a later LSN as a torn tail of the current epoch.
- **Barrier before destructive disk ops:** Never assume prior directory state or an earlier interrupted unlink was synced. Sync the directory before multi-step unlinks on a freshly opened database, keep directory creation durable across crash-and-reopen, and advance `oldest_recoverable_lsn` conservatively if stat or `read_dir` fails after unlinks may have run.
- **Validate at the single internal owner before mutating:** Enforce config caps, `end_lsn < u64::MAX`, LSN exhaustion, and callback re-entry guards before taking locks, draining write heads, or mutating shard state. Every failure after a WAL append (including panic unwind) must poison the epoch.
- **Keep sibling paths symmetric:** Reuse one `EINTR`-safe read helper across recovery paths, keep same-epoch dirty-shard marking consistent across `put` and `remove`, and check exact reachable integer ranges for partial multi-byte prefixes.
- **Prove guards fail on mutants:** When adding a durability, sync, corruption, or negative-trace guard, verify that removing the production guard fails the regression test. For negative trace tests, ensure `TraceGuard` observes pre-existing directory inodes, not only newly created files.

Read [religion.md](docs/religion.md) for core systems beliefs and engineering
invariants, [architecture.md](docs/architecture.md) for the lock order,
visibility rules and failure semantics, and
[storage-format.md](docs/storage-format.md) before changing file layout or
recovery. Keep the map safe Rust. Explain any new unsafe operation or
dependency and check its effect on supported targets.

### Validate the change

Run the focused tests first. Use [testing.md](docs/testing.md) for the full
commands and CI matrix. Give crash tests and benchmarks fresh, disposable
directories. Never point them at an application database.

| Change | Focused checks |
| --- | --- |
| Map, readers or GC | `cargo test -p ramdb --test integration` for pinned views, concurrent reads and same-key replay. Run `churn` for memory or throughput changes. |
| WAL, recovery or snapshots | Run the library fault tests, `integration`, `io_faults` and the release `crash_test`. Check reopen, historical reads and rollback across cleanup. |
| Shard protocol or retention | `cargo test -p ramdb-shard`, `cargo build --release -p ramdb-shard --bin shardd`, and `cargo run --release -p ramdb-tools --bin cluster_crash_test -- <NEW_DIR> 16`. Check fencing, partial commits, replay and resharding. |
| Public API | Run `cargo test --doc --workspace` and the affected examples. Update rustdoc and the relevant guides. |
| Hot path | Compare before and after with the same workload, build, allocator, storage and sync settings. Follow [benchmarks.md](docs/benchmarks.md). |

For code changes, run the workspace tests in debug and release, formatting,
Clippy and rustdoc as described in [testing.md](docs/testing.md). Report what
you ran and any gaps. A process kill tests restart recovery. Power loss and
device write failures need separate evidence.
