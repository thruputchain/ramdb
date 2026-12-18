# ramdb-shard

Zero-2PC multi-process / multi-host sharded state layer built on [RamDB](https://github.com/thruputchain/ramdb) (`ramdb` + `libc` only, zero extra dependencies).

`ramdb-shard` scales deterministic RAM-resident state horizontally across machines when dataset size exceeds one host's memory, without distributed two-phase commit (`2PC`) or per-shard Raft. Each shard owns an independent `ramdb::Database` (WAL, snapshot stream, and lock domain), and the coordinator aligns shard heights on crash recovery by rolling ahead shards back to `min(shard_lsns)` and replaying from an external deterministic block log.

> **Network trust boundary:** `shardd` speaks an unauthenticated binary TCP protocol (zero external TLS dependencies). Deploy `shardd` only on a **trusted private cluster network** (or behind an authenticating tunnel such as WireGuard or an mTLS proxy).

## Components

- **`shardd` (`ShardServer`, `init_shard`):** standalone TCP daemon wrapping one `ramdb` shard, with durable fencing (`SHARD_META`), exclusive locking (`SHARD_LOCK`), parallel intra-shard apply, and a bounded `ReadView` ring for consistent cross-shard `GetAt`.
- **`Coordinator` (`ClusterConfig`):** client library that connects to all `N` shards, fences stale coordinators (with an optional pre-truncate recovery check via `connect_and_recover_with_check`), aligns shard heights on startup, fans out per-block `ApplyBlock` in parallel (1 RTT + 1 local `fdatasync` per shard), and serves consistent cross-shard `get_multi_at`.
- **`ShardReadPool`:** concurrent, thread-safe cross-shard read pool (`new` / `new_fenced`) that pipelines multi-shard `GetAt` / `GetAtFenced` requests across pooled `Probe`-verified connections, transparently reconnects after idle timeouts, and bisects oversized responses above `MAX_FRAME_BYTES`.
- **`reshard_offline` (`ReshardReport`):** offline `M -> N` scale-out resharding built on `ramdb::SnapshotWriter`, with full read-only verification before publishing the new topology generation.

## Running `shardd`

Initialize each shard directory explicitly before starting `shardd serve`:

```bash
# Build binaries
cargo build --release -p ramdb-shard --bins

# Initialize a 2-shard cluster (cluster_id=1, topology_gen=1, SipHash seeds k0/k1)
target/release/shardd init /var/lib/ramdb/shard-0 1 0 2 1 111 222
target/release/shardd init /var/lib/ramdb/shard-1 1 1 2 1 111 222

# Start shard daemons (prints `READY <addr>` once bound and listening)
target/release/shardd serve /var/lib/ramdb/shard-0 127.0.0.1:7100
target/release/shardd serve /var/lib/ramdb/shard-1 127.0.0.1:7101
```

CLI syntax:

- `shardd init DIR CLUSTER_ID SHARD_ID NUM_SHARDS TOPOLOGY_GEN SEED_K0 SEED_K1 [PREFIX_LEN] [--no-full-fsync]`
- `shardd serve DIR BIND_ADDR [WAL_THRESHOLD_BYTES] [RING_CAPACITY] [--no-full-fsync]`

Defaults: `PREFIX_LEN = 0` (full-key hash), `WAL_THRESHOLD_BYTES = 128 MiB`, `RING_CAPACITY = 8` pinned `ReadView`s, and `full_fsync = true` (`F_FULLFSYNC` on macOS; pass `--no-full-fsync` only for macOS benchmarking). If a shard hits a fatal storage or WAL error, `ShardServer` enters an `Unavailable` fail-stop state and `shardd` exits with status `1` for supervisor restart.

## Protocol & Safety Invariants

- **Deterministic partitioning (`PartitionConfig`):** Keyed SipHash-2-4 over the full key (`prefix_len == 0`) or a fixed account prefix (`prefix_len > 0`), with modulo computed in `u64` for identical cross-architecture routing.
- **Independent intra-shard worker bucketing:** For batches of 512 or more ops (smaller batches apply inline), `ApplyBlock` distributes mutations across local `ramdb::Writer` threads by hashing the full key with the `PartitionConfig` SipHash seeds and mixing all 64 bits through a SplitMix64 finalizer before taking `mixed % workers`. This decorrelates worker assignment from shard routing across all `num_shards` / worker-count combinations while preserving deterministic arrival order for multiple operations on the same key.
- **Durable shard identity & fencing (`SHARD_META` + `SHARD_LOCK`):**
  - Explicit initialization (`init_shard`) is separate from opening (`ShardServer::start`), which verifies that `db/` exists and (via `lstat` in `ramdb::recovery::list_db_files`) contains canonical regular WAL or snapshot files rather than symlinks. An empty, wiped, or symlink-only `db/` fails loudly with `NotFound` instead of bootstrapping at LSN 0 and rolling back healthy shards. Interrupted `init_shard` on an empty LSN-0 directory is safely recoverable on retry.
  - `ShardServer` canonicalizes `shard_root` once and holds an exclusive `flock` (`SHARD_LOCK`) for its full lifetime, including across `Truncate` drop/reopen windows.
  - `Hello` checks `(cluster_id, shard_id, num_shards, topology_gen, partition)`, requires strictly monotonic `coordinator_epoch` (bounded by `MAX_EPOCH_JUMP` and rejecting `u64::MAX` to prevent epoch-overflow bricking), atomically persists the new `coordinator_epoch` to `SHARD_META` before acknowledging, and binds write authority (`session_id` + `coordinator_id`) to the winning TCP session. `SHARD_META.last_writer_id` is updated durably only before a session's first history-changing operation (`ApplyBlock` or `Truncate`), never by `Probe` or `Hello` alone. `ProbeOk` and `HelloOk` (`ShardStatus`) include `SHARD_META` (including `last_writer_id`) and each shard's configured `max_item_bytes` so coordinators and `ramdb-tx` can verify write ceilings, heights, and last-writer continuity before fencing or logging.
  - `ShardServer` enforces a connection cap (`DEFAULT_MAX_CONNECTIONS = 256`), `SO_KEEPALIVE`, separate socket read and write timeouts (`DEFAULT_IDLE_READ_TIMEOUT = 60s` for idle non-writer reaping and mid-frame stalls while quiet active writer sessions stay open between frames; `DEFAULT_WRITE_TIMEOUT = 60s` for response writes, configurable independently via `ShardServer::start_with_timeouts`), per-frame op/key count caps (`MAX_APPLY_OPS`, `MAX_GET_AT_KEYS`), and early rejection of oversized `ApplyBlock` frames on non-writer sessions.
- **Zero-2PC block commit (1 RTT + 1 local `fdatasync` per shard):**
  - The caller persists each deterministic block to its consensus/block log before calling `Coordinator::commit_block`.
  - Only one block is in flight at a time, so `ApplyBlock { expected_lsn: H, ... }` implies all shards already confirmed `H`. Each shard installs `db.set_min_retained_lsn(Some(H))` before mutating or snapshotting, guaranteeing local snapshots never reclaim history needed to roll back an incomplete block `H`.
  - All operations in `ApplyBlock` are validated (size + routing ownership) before `db.begin_epoch()`. Any synchronous WAL or storage error (`Hello`, `ApplyBlock`, `Truncate`) fail-stops the shard (`Unavailable`), and `shardd` exits with status `1` for supervisor restart. Asynchronous background snapshot failures log to `stderr` and populate `ShardServer::last_snapshot_error()` without fail-stopping.
- **Crash recovery (`Coordinator::connect_and_recover`):**
  - Connects to all `N` configured shards (all must respond), probes topology and max epoch, fences all shards with `max_epoch + 1`, checks `max_lsn - common_lsn <= 1` and `oldest_recoverable_lsn <= common_lsn`, and truncates any 1-block-ahead shard to `common_lsn` via `Database::open_truncate`.
  - Restarting shards always open `ramdb` with `min_retained_lsn = Some(0)` so background cleanup never deletes history before the coordinator fences and aligns heights.
- **Consistent cross-shard reads (`GetAt` / `GetAtFenced`):**
  - Each `ShardServer` keeps a bounded ring of pinned `ramdb::ReadView`s.
  - `Coordinator::get_multi_at(lsn, keys)` rejects `lsn > confirmed_lsn` so readers never observe unconfirmed ahead-shard writes. `ShardReadPool::new_fenced` uses `GetAtFenced` so a fenced coordinator cannot serve stale reads after another coordinator takes over. `Truncate` drains all active `GetAt` readers before dropping and truncating `Database`.
  - Transport errors poison `ShardConn` (`BrokenPipe` on reuse) so delayed replies after a timeout can never corrupt subsequent reads.
- **Offline scale-out resharding (`reshard_offline`):**
  - Acquires `SHARD_LOCK` on all `M` quiesced source shards, verifies canonical regular WAL/snapshot files inside each source `db/` and symlink-preserving non-overlap across sources and targets (allowing `manifest_dir` as a parent directory of targets, never inside any source or target shard), streams every `(key, tag, value)` via `Database::open_at_lsn` + `for_each_tagged`, and creates `N` targets at `target_lsn` with `topology_gen + 1` (via `ramdb::SnapshotWriter::put_tagged` for `target_lsn >= 1`, or `Database::open` for empty genesis `target_lsn == 0`).
  - Reopens and verifies every target (`verify_with_config` + `open_at_lsn` exact item count and XOR-of-SipHash `(key, tag, value)` content digest) *before* publishing `SHARD_META` and linking `GENERATION_MANIFEST` atomically without overwrite (rolling back `SHARD_META` if manifest linking fails).
  - **Digest compatibility.** Tag zero keeps the original key/value digest. Nonzero tags are appended after the length-prefixed value so the optional byte cannot alias a length field.
  - **Tagged-record compatibility.** Older resharders that copy only `(key, value)` reset nonzero tags to zero. Use a resharder with `for_each_tagged`, `SnapshotWriter::put_tagged` and `PartitionConfig::record_digest_tagged` for tagged data. The live `shardd` TCP wire protocol (`proto.rs`) remains untagged (`tag = 0`).

## Sizing & Custom Multi-Shard Coordinators

`ramdb` has low per-instance overhead (two background threads per open `Database`: `ramdb-wal` and `ramdb-bg`). When running many independent shards in one process (see [`sharded.rs`](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb/examples/sharded.rs)) or tuning custom `ShardServer` instances:

- **Scale per-shard tables and write heads down:** lower `Config::lock_shards` (for example `64` or `128`) and `Config::write_heads` (for example `2` or `4`) so shard tables and write-head buffers scale cleanly with shard count (`shardd` defaults to `lock_shards: 64` and `write_heads: 4`).
- **Commit and recover in parallel:** each shard owns an independent WAL, snapshot stream, and lock domain, so block commits and crash recovery parallelize across threads or hosts.
- **Zero-2PC `min_retained_lsn` contract:** follow the single-DB retention contract in [`docs/architecture.md`](https://github.com/thruputchain/ramdb/blob/main/docs/architecture.md#zero-2pc-multi-shard-rollback-min_retained_lsn) and [Protocol & Safety Invariants](#protocol--safety-invariants) above (see also [`docs/storage-format.md`](https://github.com/thruputchain/ramdb/blob/main/docs/storage-format.md) for the underlying WAL/snapshot format).

## Binaries, Tests & Benchmarks

See [`docs/benchmarks.md`](https://github.com/thruputchain/ramdb/blob/main/docs/benchmarks.md) for Linux EPYC 9554 `shard_bench` and offline resharding measurements.

```bash
# Integration tests (fencing, wiped-db rejection, worker distribution, partial-commit
# snapshot rollback, ring eviction, read timeout poisoning, concurrent GetAt + Truncate,
# and offline reshard)
cargo test -p ramdb-shard

# Build shardd, cluster_crash_test, and shard_bench
cargo build --release -p ramdb-shard --bins

# Multi-process SIGKILL crash test + concurrent GetAt audit + 4 -> 8 offline reshard
cargo run --release -p ramdb-shard --bin cluster_crash_test -- /tmp/ramdb-cluster-crash 16

# Multi-process throughput, latency, and offline reshard benchmark
cargo run --release -p ramdb-shard --bin shard_bench -- /tmp/ramdb-shard-bench 4 200000 20000 30 128 8
```
