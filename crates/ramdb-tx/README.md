# ramdb-tx

Deuteronomy-style strictly serializable transaction layer built on [RamDB](https://github.com/thruputchain/ramdb) (`ramdb`) and [`ramdb-shard`](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-shard/README.md).

`ramdb-tx` separates transaction concurrency control (TC) from the underlying RAM-resident record store (DC), stays 100% safe Rust (`#![forbid(unsafe_code)]`), and adds zero third-party dependencies beyond the workspace's `libc`-only core.

## Two Deployment Modes, One API

- **Fused in-process (`TxEngine::open_local`):** Embeds a local `ramdb::Database` directly and reuses `ramdb`'s WAL as the sole commit log (one `fdatasync` per group-commit batch) and `ReadView` snapshots.
- **Disaggregated sharded (`TxEngine::open_sharded`):** Runs across a `ramdb-shard` cluster with zero two-phase commit (`2PC`), backed by a local durable TC redo log (`TcLog`) and a fenced cross-shard `ShardReadPool`:
  - **Synchronous shard-fenced mode (`max_inflight_epochs = 0`, default):** Every group-commit batch persists to `TcLog`, ships synchronously to all shards via `Coordinator::commit_block`, and serves non-write-set reads via `GetAtFenced`.
  - **Opt-in pipelined async mode (`max_inflight_epochs > 0`, e.g. `DEFAULT_MAX_INFLIGHT_EPOCHS = 64`):** Commits acknowledge once durable in `TcLog`, in-flight epochs `(dc_base, read_ts]` are served from an atomically pinned short-horizon MVCC overlay (`TcOverlay`), and a background `ramdb-tx-ship` thread ships epochs to all shards in LSN order with bounded backpressure.

## Quick Start

```rust
use ramdb::Config;
use ramdb_tx::{TxConfig, TxEngine};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("ramdb-tx-quick-{}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let engine = TxEngine::open_local(&dir, Config::default(), TxConfig::default())?;

    engine.transact(|tx| {
        tx.put(b"alice", &100u64.to_le_bytes())?;
        tx.put(b"bob", &100u64.to_le_bytes())
    })?;

    // The engine can retry this closure. Keep external side effects outside it.
    engine.transact(|tx| {
        let a = u64::from_le_bytes(tx.get(b"alice")?.unwrap().try_into().unwrap());
        let b = u64::from_le_bytes(tx.get(b"bob")?.unwrap().try_into().unwrap());
        tx.put(b"alice", &(a - 25).to_le_bytes())?;
        tx.put(b"bob", &(b + 25).to_le_bytes())
    })?;

    // Read both balances from one snapshot. Read-only commits skip validation and disk sync.
    let mut ro = engine.begin()?;
    let vals = ro.get_many(&[b"alice", b"bob"])?;
    ro.commit()?;
    assert_eq!(vals[0].as_deref(), Some(75u64.to_le_bytes().as_slice()));
    assert_eq!(vals[1].as_deref(), Some(125u64.to_le_bytes().as_slice()));
    drop(engine);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
```

For a concurrent example, run `cargo run -p ramdb-tx --example transactions` from the repository root.
[Two customers try to reserve the last box](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-tx/examples/transactions.rs).
One succeeds and the other retries on a fresh snapshot.

## Concurrency & Durability Contract

- **Strict serializability (OCC + flat-combining group commit):**
  - Every `Tx` reads from a consistent snapshot (`read_lsn`) and records read dependencies (including `None` negative reads) plus buffered writes.
  - Read-only transactions commit at `read_lsn` without conflict validation or a disk sync. Local reads take short-lived read locks.
  - Concurrent read-write commits batch through a single-batch baton-passing group-commit queue (`max_queued_commits`, `max_batch_txns`). The active leader validates each transaction in serial order against a monotonic direct-mapped `ConflictTable`, stamps validated writes with `target_lsn`, coalesces overlapping writes in serial order so blind writes remain deterministic under parallel apply, and hands leadership to the next waiting follower before waking callers.
  - Multiple non-conflicting transactions committed in the same batch share the returned exclusive batch LSN.
- **`Tx` lifecycle and errors:**
  - Dropping a `Tx` without calling `commit()` aborts it cleanly with zero side effects (unlike raw `ramdb::Epoch`).
  - Any method on `Tx` returning `Err` poisons that `Tx` (`TxError::TxPoisoned`) so partial work cannot commit.
  - `TxEngine::transact` automatically retries retryable errors (`TxError::Conflict`, `TxError::SnapshotExpired`, `TxError::Overloaded`) with backoff up to `TxConfig::max_retries`.
  - **OCC starvation under contention:** Large read-write transactions that read many hot keys can exhaust `TxConfig::max_retries` under heavy write contention because OCC validates read sets at commit time. Use read-only transactions (which commit with zero validation and never conflict) for audits and multi-key scans.
  - Terminal errors: `TxError::LimitExceeded` (item or per-shard frame limit), `TxError::ReadIo` (transient sharded read I/O), `TxError::CommitUnknown` (uncertain sync failure after durability may have been reached; fail-stops the engine), and `TxError::EnginePoisoned` (engine fail-stopped; drop and reopen to recover).
- **Disaggregated TC redo log (`TcLog`) & crash recovery:**
  - `tc_wal_dir` holds an exclusive `TC_LOCK`, atomic topology/GC metadata (`TC_META`), and CRC32C-framed `.tlog` segments.
  - `TxEngine::open_sharded` uses `Coordinator::connect_and_recover_with_hooks` to verify `ShardedTxConfig::max_item_bytes <= min(shard max_item_bytes)`, probed shard heights (`probe_max_lsn <= tc_wal_lsn`, `probe_common_lsn + 1 >= tc_gc_base`), and last-writer continuity (`shard.last_writer_id` is `None` or `Some(TC_META.tc_id)`) on read-only `Probe` *before* sending `Hello`, then fences all shards with `tc_id` and re-verifies exact post-`Hello` bounds and `last_writer_id` *before* any ahead shard is truncated and before any deferred TC-log mutation is applied to disk.
  - **Safe operator actions on a `ramdb-tx` cluster:** Read-only `Probe`, `ShardReadPool` reads, and a read-only `Coordinator::connect_and_recover` (when all shards are already aligned so no `Truncate` or `ApplyBlock` executes) do not modify `SHARD_META.last_writer_id` and do not lock out the TC; a misconfigured fresh TC also fails on `Probe` without fencing the live TC. Any foreign `ApplyBlock` or `Truncate` (including an operator `Coordinator::connect_and_recover` that rolls back an ahead shard) stamps `last_writer_id` and intentionally causes the original TC's reopen to fail closed rather than silently dropping or replaying conflicting history.
  - Any epochs durable in `TcLog` beyond `common_shard_lsn` replay deterministically to all shards before new transactions are accepted.
  - `TcLog` garbage collection only reclaims closed segments up to `dc_confirmed_lsn` (never past unshipped epochs).
  - **No online resharding:** A `ramdb-tx` cluster cannot be resharded today because `TC_META` binds `topology_gen` and `num_shards` to the `TcLog` history.
- **Operational requirements for pipelined async mode (`max_inflight_epochs > 0`):**
  - Enforce single-TC exclusivity above `TcLog` (single-host `TC_LOCK`, an external lease, or a replicated TC log). Because async commits acknowledge on local `TcLog` sync and hot keys hit `TcOverlay` without contacting shards, a second TC using a *different* `tc_wal_dir` will not fence the old TC until the background shipper observes `ErrorCode::Fenced`.
  - Configure shard servers with `ring_capacity > max_inflight_epochs` so readers pinned at `dc_base` do not hit `TxError::SnapshotExpired` while the shipper drains.
  - **Lowering `max_item_bytes`:** Drain or sync-ship all in-flight async epochs (`dc_confirmed_lsn == current_lsn`) before lowering any shard's `ramdb::Config::max_item_bytes`. Lowering a shard limit while larger async epochs remain unshipped in `TcLog` blocks recovery until the shard limit is restored.
  - Inspect `TxStats::current_lsn` and `TxStats::dc_confirmed_lsn` (sampled atomically) to monitor shipper lag.

## Tests & Benchmarks

See [`docs/benchmarks.md`](https://github.com/thruputchain/ramdb/blob/main/docs/benchmarks.md) for Linux EPYC 9554 and macOS M4 Max `tx_bench` results.

```bash
# Unit, local serializability, and sharded integration tests (debug and release)
cargo test -p ramdb-tx
cargo test --release -p ramdb-tx

# Fused local benchmark
cargo run --release -p ramdb-tx --bin tx_bench -- --mode local --threads 32 --secs 5

# Disaggregated 4-shard benchmark (sync vs pipelined async)
cargo run --release -p ramdb-tx --bin tx_bench -- --mode sharded --shards 4 --async-epochs 0 --threads 32 --secs 5
cargo run --release -p ramdb-tx --bin tx_bench -- --mode sharded --shards 4 --async-epochs 64 --threads 32 --secs 5
```
