# ramdb-shard

Zero-2PC multi-process / multi-host sharded state layer built on `ramdb` (`ramdb` + `libc` only, zero extra dependencies).

Designed for scaling deterministic RAM-resident state horizontally across machines when dataset size exceeds one host's memory, without distributed two-phase commit (`2PC`) or per-shard Raft.

> **Network trust boundary:** `shardd` speaks an unauthenticated binary TCP protocol (zero external TLS dependencies). Deploy `shardd` only on a **trusted private cluster network** (or behind an authenticating tunnel such as WireGuard or an mTLS proxy).

## Protocol & Safety Invariants

- **Deterministic partitioning (`PartitionConfig`):** Keyed SipHash-2-4 over the full key (`prefix_len == 0`) or a fixed account prefix (`prefix_len > 0`), with modulo computed in `u64` for identical cross-architecture routing.
- **Durable shard identity & fencing (`SHARD_META` + `SHARD_LOCK`):**
  - Explicit initialization (`init_shard`) is separate from opening (`ShardServer::start`), so a wiped or uninitialized directory fails loudly instead of bootstrapping empty state. Interrupted `init_shard` on an empty LSN-0 directory is safely recoverable on retry.
  - `ShardServer` canonicalizes `shard_root` once and holds an exclusive `flock` (`SHARD_LOCK`) for its full lifetime, including across `Truncate` drop/reopen windows.
  - `Hello` checks `(cluster_id, shard_id, num_shards, topology_gen, partition)`, requires strictly monotonic `coordinator_epoch` (bounded by `MAX_EPOCH_JUMP` and rejecting `u64::MAX` to prevent epoch-overflow bricking), atomically persists the new epoch to `SHARD_META` before acknowledging, and binds write authority to the winning TCP session.
  - `ShardServer` enforces a connection cap (`DEFAULT_MAX_CONNECTIONS = 256`), `SO_KEEPALIVE`, idle read timeouts for non-writer peers, per-frame op/key count caps (`MAX_APPLY_OPS`, `MAX_GET_AT_KEYS`), and early rejection of oversized `ApplyBlock` frames on non-writer sessions.
- **Zero-2PC block commit (1 RTT + 1 local `fdatasync` per shard):**
  - The caller persists each deterministic block to its consensus/block log before calling `Coordinator::commit_block`.
  - Only one block is in flight at a time, so `ApplyBlock { expected_lsn: H, ... }` implies all shards already confirmed `H`. Each shard installs `db.set_min_retained_lsn(Some(H))` before mutating or snapshotting, guaranteeing local snapshots never reclaim history needed to roll back an incomplete block `H`.
  - All operations in `ApplyBlock` are validated (size + routing ownership) before `db.begin_epoch()`. Any WAL or storage error fail-stops the shard (`Unavailable`), and `shardd` exits non-zero for supervisor restart.
- **Crash recovery (`Coordinator::connect_and_recover`):**
  - Connects to all `N` configured shards (all must respond), probes topology and max epoch, fences all shards with `max_epoch + 1`, checks `max_lsn - common_lsn <= 1` and `oldest_recoverable_lsn <= common_lsn`, and truncates any 1-block-ahead shard to `common_lsn` via `Database::open_truncate`.
  - Restarting shards always open `ramdb` with `min_retained_lsn = Some(0)` so background cleanup never deletes history before the coordinator fences and aligns heights.
- **Consistent cross-shard reads (`GetAt`):**
  - Each `ShardServer` keeps a bounded ring of pinned `ramdb::ReadView`s.
  - `Coordinator::get_multi_at(lsn, keys)` rejects `lsn > confirmed_lsn` so readers never observe unconfirmed ahead-shard writes. `Truncate` drains all active `GetAt` readers before dropping and truncating `Database`.
  - Transport errors poison `ShardConn` (`BrokenPipe` on reuse) so delayed replies after a timeout can never corrupt subsequent reads.
- **Offline scale-out resharding (`reshard_offline`):**
  - Acquires `SHARD_LOCK` on all `M` quiesced source shards, validates symlink-preserving non-overlap across sources, targets, and `manifest_dir`, streams every key via `Database::open_at_lsn`, and writes `N` target snapshots at `target_lsn` via `ramdb::SnapshotWriter` with `topology_gen + 1`.
  - Reopens and verifies every target (`verify_with_config` + `open_at_lsn` exact item count and XOR-of-SipHash content digest) *before* publishing `SHARD_META` and linking `GENERATION_MANIFEST` atomically without overwrite (rolling back `SHARD_META` if manifest linking fails).

## Binaries & Tests

```bash
# Integration tests (fencing, partial-commit snapshot rollback, ring eviction,
# read timeout poisoning, concurrent GetAt + Truncate draining, offline reshard)
cargo test -p ramdb-shard

# Build shardd, cluster_crash_test, and shard_bench
cargo build --release -p ramdb-shard --bins

# Multi-process SIGKILL crash test + concurrent GetAt audit + 4 -> 8 offline reshard
cargo run --release -p ramdb-shard --bin cluster_crash_test -- /tmp/ramdb-cluster-crash 16

# Multi-process throughput, latency, and offline reshard benchmark
cargo run --release -p ramdb-shard --bin shard_bench -- /tmp/ramdb-shard-bench 4 200000 20000 30 128 8
```
