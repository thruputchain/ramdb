# ramdb-shard

Split a [RamDB](https://github.com/thruputchain/ramdb) database across processes or hosts when the live data outgrows one machine.
Each shard stores part of the key space. One coordinator sends each batch (a *block*) to all shards and confirms it when every shard has committed.

## Try a stock report across two shards

Run this from the repository root. The [client](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-shard/examples/shard_client.rs) starts two temporary TCP servers on loopback. One stores bolts and the other stores nuts.

```sh
cargo run -p ramdb-shard --example shard_client
```

The client applies two blocks and calls `get_multi_at` to read both counts at the same log sequence number (LSN).

```text
Replayed 2 of 2 blocks. At LSN 2: 15 bolts and 28 nuts.
```

In your own Rust project (Rust 1.96 or later on Unix), run `cargo add ramdb-shard`.
You can copy [the full example](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-shard/examples/shard_client.rs) into `src/main.rs` and run it with `cargo run`.

## What your application owns

- **The log.** Validate each block with `Coordinator::validate_block` (empty keys, cluster-wide `Coordinator::max_item_bytes()`, and per-shard frame limits) *before* persisting it to your durable log and calling `commit_block`, so an invalid block can never enter replay. The example uses two fixed blocks that it can always reconstruct. A service needs its own durable log.
- **The writer.** Use one coordinator at a time. `connect_and_recover` takes over as writer, fences the previous coordinator and rolls any ahead shard back to the last common LSN. For read-only access, use `ShardReadPool` at a confirmed LSN. For shard status, use `ramdb_shard::proto::write_request` to send `Request::Probe` over TCP and `read_response` to read the reply.
- **Replay.** After recovery, skip the first `confirmed_lsn()` blocks in your log and apply the rest before serving reads. At LSN 10, the next block is block 11, stored at `log[10]`. The client uses `connect_and_recover_with_check` to reject shards ahead of its log after fencing the previous writer but before rollback.
- **Local rejection vs. uncertain commit.** `commit_block` pre-validates the whole block before sending any frames; an `ErrorKind::InvalidInput` pre-validation failure leaves all shards untouched and keeps the coordinator untainted. On any other `commit_block` failure (transport error, timeout, or partial apply), drop the coordinator, reconnect, and replay from the log — a shard may have committed even if its reply never arrived.

> **Network trust boundary:** `shardd` speaks an unauthenticated binary TCP protocol (zero external TLS dependencies). Deploy `shardd` only on a **trusted private cluster network** (or behind an authenticating tunnel such as WireGuard or an mTLS proxy).

## Running `shardd`

To try separate processes, build the daemon once with `cargo build -p ramdb-shard --bin shardd`.
Open three terminals at the repository root. Use fresh directories and unused ports.
**Only point the example at these disposable shards.** Connecting replaces any active writer and can roll back a shard.

In terminal 1, start shard 0.

```sh
dir=$(mktemp -d)
target/debug/shardd init "$dir/shard-0" 424242 0 2 1 111 222
target/debug/shardd serve "$dir/shard-0" 127.0.0.1:7100
```

In terminal 2, start shard 1.

```sh
dir=$(mktemp -d)
target/debug/shardd init "$dir/shard-1" 424242 1 2 1 111 222
target/debug/shardd serve "$dir/shard-1" 127.0.0.1:7101
```

Wait for both servers to print `READY`. In terminal 3, pass the addresses in shard ID order.

```sh
cargo run -p ramdb-shard --example shard_client -- 127.0.0.1:7100 127.0.0.1:7101
```

Run the client again. It should replay zero blocks and report the same counts at LSN 2.
Press Ctrl-C in each server terminal, then remove the temporary directory created there (`$dir`).

CLI syntax:

- `shardd init DIR CLUSTER_ID SHARD_ID NUM_SHARDS TOPOLOGY_GEN SEED_K0 SEED_K1 [PREFIX_LEN] [--no-full-fsync]`
- `shardd serve DIR BIND_ADDR [WAL_THRESHOLD_BYTES] [RING_CAPACITY] [--no-full-fsync]`

Defaults: `PREFIX_LEN = 0` (full-key hash), `WAL_THRESHOLD_BYTES = 128 MiB`, `RING_CAPACITY = 8` pinned `ReadView`s, and `full_fsync = true` (`F_FULLFSYNC` on macOS; pass `--no-full-fsync` only for macOS benchmarking). If a shard hits a fatal storage or WAL error, `ShardServer` enters an `Unavailable` fail-stop state and `shardd` exits with status `1` for supervisor restart.

## Components

- **`shardd` (`ShardServer`, `init_shard`):** standalone TCP daemon wrapping one `ramdb` shard, with durable fencing (`SHARD_META`), exclusive locking (`SHARD_LOCK`), parallel intra-shard apply, and a bounded `ReadView` ring for consistent cross-shard `GetAt`.
- **`Coordinator` (`ClusterConfig`):** client library that connects to all `N` shards, fences stale coordinators (with an optional pre-truncate recovery check via `connect_and_recover_with_check`), aligns shard heights on startup, fans out per-block `ApplyBlock` in parallel (1 RTT + 1 local `fdatasync` per shard), and serves consistent cross-shard `get_multi_at`.
- **`ShardReadPool`:** concurrent, thread-safe cross-shard read pool (`new` / `new_fenced`) that pipelines multi-shard `GetAt` / `GetAtFenced` requests across pooled `Probe`-verified connections, transparently reconnects after idle timeouts, and bisects oversized responses above `MAX_FRAME_BYTES`.
- **`reshard_offline` (`ReshardReport`):** offline `M -> N` scale-out resharding built on `ramdb::SnapshotWriter`, with full read-only verification before publishing the new topology generation.

## Protocol & Safety Invariants

The protocol avoids distributed two-phase commit (2PC) by allowing one block in flight and relying on deterministic replay. The coordinator epoch identifies the current writer. The LSN tracks committed blocks.

- **Deterministic partitioning (`PartitionConfig`):** Keyed SipHash-2-4 over the full key (`prefix_len == 0`) or a fixed account prefix (`prefix_len > 0`), with modulo computed in `u64` for identical cross-architecture routing.
- **Independent intra-shard worker bucketing:** For batches of 512 or more ops (smaller batches apply inline), `ApplyBlock` distributes mutations across local `ramdb::Writer` threads by hashing the full key with the `PartitionConfig` SipHash seeds and mixing all 64 bits through a SplitMix64 finalizer before taking `mixed % workers`. This decorrelates worker assignment from shard routing across all `num_shards` / worker-count combinations while preserving deterministic arrival order for multiple operations on the same key.
- **Durable shard identity & fencing (`SHARD_META` + `SHARD_LOCK`):**
  - Initialization and offline resharding sync the parent of the deepest existing directory before creating descendants, even on retry. That parent must be readable and support directory sync. For example, creating a reshard target at `/data/new/shard-0` with `/data/new` already present requires syncing `/data`.
  - Explicit initialization (`init_shard`) is separate from opening (`ShardServer::start`), which verifies that `db/` exists and (via `lstat` in `ramdb::recovery::list_db_files`) contains canonical regular WAL or snapshot files rather than symlinks. An empty, wiped, or symlink-only `db/` fails loudly with `NotFound` instead of bootstrapping at LSN 0 and rolling back healthy shards. Interrupted `init_shard` on an empty LSN-0 directory is safely recoverable on retry.
  - `ShardServer` canonicalizes `shard_root` once and holds an exclusive `flock` (`SHARD_LOCK`) for its full lifetime, including across `Truncate` drop/reopen windows.
  - `Hello` and `ShardStatus` (`ProbeOk` / `HelloOk`) carry a leading `WIRE_PROTOCOL_VERSION` byte (an incompatible wire break from `0.2.0`); mismatched versions are rejected before `SHARD_META` is mutated. `Hello` checks `(cluster_id, shard_id, num_shards, topology_gen, partition)`, requires strictly monotonic `coordinator_epoch` (bounded by `MAX_EPOCH_JUMP` and rejecting `u64::MAX` to prevent epoch-overflow bricking), atomically persists the new `coordinator_epoch` to `SHARD_META` before acknowledging, and binds write authority (`session_id` + `coordinator_id`) to the winning TCP session. `SHARD_META.last_writer_id` is updated durably only before a session's first history-changing operation (`ApplyBlock` or `Truncate`), never by `Probe` or `Hello` alone. `ProbeOk` and `HelloOk` (`ShardStatus`) include `SHARD_META` (including `last_writer_id`) and each shard's configured `max_item_bytes` so coordinators and `ramdb-tx` can compute the cluster-wide `min(max_item_bytes)` ceiling (`Coordinator::max_item_bytes()`), verify heights, and check last-writer continuity before fencing or logging.
  - `ShardServer` enforces a connection cap (`DEFAULT_MAX_CONNECTIONS = 256`, excess connections are closed without sending an `Err` frame), `SO_KEEPALIVE`, separate socket read and write timeouts (`DEFAULT_IDLE_READ_TIMEOUT = 60s` for idle non-writer reaping and read stalls while quiet active writer sessions stay open between frames; `DEFAULT_WRITE_TIMEOUT = 60s` for response writes, configurable independently via `ShardServer::start_with_timeouts`), per-frame op/key count caps (`MAX_APPLY_OPS`, `MAX_GET_AT_KEYS`), and early rejection of oversized `ApplyBlock` frames on non-writer sessions. Note that socket read timeouts measure inactivity per `read()` call rather than whole-frame deadlines, so a slow mid-frame trickle can keep a connection open; and while `handle_get_at` drops its pinned `ReadView` before writing to the socket, a stalled/non-reading client can pin up to `MAX_FRAME_BYTES` (~64 MiB) of encoded response buffer per connection until the write timeout fires. Keep `shardd` on a trusted private network.
- **Zero-2PC block commit (1 RTT + 1 local `fdatasync` per shard):**
  - Validate each deterministic block with `Coordinator::validate_block` (empty keys, cluster-wide `Coordinator::max_item_bytes()`, and per-shard frame limits) before persisting it to your consensus/block log and calling `Coordinator::commit_block`. `commit_block` runs the same pre-validation locally before tainting the coordinator or fanning out to shards.
  - Only one block is in flight at a time, so `ApplyBlock { expected_lsn: H, ... }` implies all shards already confirmed `H`. Each shard installs `db.set_min_retained_lsn(Some(H))` before mutating or snapshotting, guaranteeing local snapshots never reclaim history needed to roll back an incomplete block `H`.
  - All operations in `ApplyBlock` are validated (size + routing ownership) before `db.begin_epoch()`. Any synchronous WAL or storage error (`Hello`, `ApplyBlock`, `Truncate`) fail-stops the shard (`Unavailable`), and `shardd` exits with status `1` for supervisor restart. Asynchronous background snapshot failures log to `stderr` and populate `ShardServer::last_snapshot_error()` without fail-stopping.
- **Crash recovery (`Coordinator::connect_and_recover`):**
  - Probes all `N` shards to verify topology and find the lowest and highest coordinator epochs. If `max_epoch + 1` is reserved, overflows or exceeds the lowest epoch by more than `MAX_EPOCH_JUMP`, recovery stops before sending `Hello`. Once the gap reaches the jump limit, retries leave shard epochs unchanged.
  - Fences all shards with `max_epoch + 1`, checks `max_lsn - common_lsn <= 1` and `oldest_recoverable_lsn <= common_lsn`, and truncates any 1-block-ahead shard to `common_lsn` via `Database::open_truncate`.
  - Restarting shards always open `ramdb` with `min_retained_lsn = Some(0)` so background cleanup never deletes history before the coordinator fences and aligns heights.
- **Consistent cross-shard reads (`GetAt` / `GetAtFenced`):**
  - Each `ShardServer` keeps a bounded ring of pinned `ramdb::ReadView`s.
  - `Coordinator::get_multi_at(lsn, keys)` rejects `lsn > confirmed_lsn` so readers never observe unconfirmed ahead-shard writes. `ShardReadPool::new_fenced` checks the epoch only on the shards a read contacts. During a partial takeover, shards that have yet to accept the new epoch can still serve reads at the previous epoch. Use `with_confirmed_lsn` to bound reads to confirmed heights. `Truncate` drains all active `GetAt` readers before dropping and truncating `Database`.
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

# Build shardd (required beside cluster_crash_test and shard_bench in target/release/)
cargo build --release -p ramdb-shard --bin shardd

# Multi-process SIGKILL crash test + concurrent GetAt audit + 4 -> 8 offline reshard
cargo run --release -p ramdb-tools --bin cluster_crash_test -- /tmp/ramdb-cluster-crash 16

# Multi-process throughput, latency, and offline reshard benchmark
cargo run --release -p ramdb-tools --bin shard_bench -- /tmp/ramdb-shard-bench 4 200000 20000 30 128 8
```
