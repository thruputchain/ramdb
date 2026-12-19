# ramdb-tx

Two customers try to reserve the last box of bolts. Both see it on the shelf.
With `ramdb-tx`, only one reservation commits. The other transaction retries
and sees that the box is taken.

## Quick Start

Use Rust 1.96 or later on Unix. Add both crates because the local engine uses `ramdb::Config`.

```sh
cargo add ramdb ramdb-tx
```

`transact` can run the closure more than once. Send a confirmation only after it returns `Ok(true)`.

```rust
use ramdb::Config;
use ramdb_tx::{TxConfig, TxEngine};

fn reserve(engine: &TxEngine, customer: &[u8]) -> ramdb_tx::Result<bool> {
    engine.transact(|tx| {
        if tx.get(b"last-box:owner")?.is_some() {
            return Ok(false);
        }
        tx.put(b"last-box:owner", customer)?;
        Ok(true)
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("ramdb-tx-quick-{}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let engine = TxEngine::open_local(&dir, Config::default(), TxConfig::default())?;

    assert!(reserve(&engine, b"alice")?);
    assert!(!reserve(&engine, b"bob")?);

    drop(engine);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
```

Here Alice goes first. To [race both customers](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-tx/examples/transactions.rs)
from the same starting stock count, run this from the repository root.

```sh
cargo run -p ramdb-tx --example transactions
```

## Two Deployment Modes, One API

`ramdb-tx` provides strictly serializable transactions over [RamDB](https://github.com/thruputchain/ramdb).
Following Deuteronomy, it separates the transaction component (TC), which detects
conflicts and orders commits, from the data component (DC), which stores records.
The transaction layer uses safe Rust and adds no third-party dependencies.

- **Fused in-process (`TxEngine::open_local`):** Embeds a local `ramdb::Database` directly and reuses `ramdb`'s WAL as the sole commit log (one `fdatasync` per group-commit batch) and `ReadView` snapshots.
- **Disaggregated sharded (`TxEngine::open_sharded`):** Runs across a [`ramdb-shard`](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-shard/README.md) cluster with zero two-phase commit (`2PC`), backed by a local durable TC redo log (`TcLog`) and a fenced cross-shard `ShardReadPool`:
  - **Synchronous shard-fenced mode (`max_inflight_epochs = 0`, default):** Every group-commit batch persists to `TcLog`, ships synchronously to all shards via `Coordinator::commit_block`, and serves non-write-set reads via `GetAtFenced`.
  - **Opt-in pipelined async mode (`max_inflight_epochs > 0`, e.g. `DEFAULT_MAX_INFLIGHT_EPOCHS = 64`):** Commits acknowledge once durable in `TcLog`, in-flight epochs `(dc_base, read_ts]` are served from an atomically pinned short-horizon MVCC overlay (`TcOverlay`), and a background `ramdb-tx-ship` thread ships epochs to all shards in LSN order with bounded backpressure.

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
  - To open `tc_wal_dir`, the parent of the deepest existing directory on that path must be readable and support directory sync. The coordinator syncs that parent even on reopen, before it takes `TC_LOCK` or contacts shards. If you provision the path, make any symlinks and ancestors above the deepest existing directory durable. The coordinator syncs the resolved directory path.
  - `tc_wal_dir` holds an exclusive `TC_LOCK`, atomic topology/GC metadata (`TC_META`), and CRC32C-framed `.tlog` segments.
  - `TxEngine::open_sharded` uses `Coordinator::connect_and_recover_with_hooks` to verify `ShardedTxConfig::max_item_bytes <= min(shard max_item_bytes)`, probed shard heights (`probe_max_lsn <= tc_wal_lsn`, `probe_common_lsn + 1 >= tc_gc_base`), and last-writer continuity (`shard.last_writer_id` is `None` or `Some(TC_META.tc_id)`) on read-only `Probe` *before* sending `Hello`, then fences all shards with `tc_id` and re-verifies exact post-`Hello` bounds and `last_writer_id` *before* any ahead shard is truncated and before any deferred TC-log mutation is applied to disk.
  - **Inspect a running cluster.** Use [`Request::Probe`](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-shard/README.md#what-your-application-owns) for shard status. Use `ShardReadPool` for reads at a confirmed shard LSN. Calling `Coordinator::connect_and_recover` takes over as writer and fences the live TC at the shards even when every shard is at the same LSN.
  - **Writer identity.** A takeover alone leaves `last_writer_id` unchanged, so the original TC can reopen. A foreign `ApplyBlock` or `Truncate` changes it and blocks that reopen. This includes a rollback during recovery. A fresh TC whose empty log trails the shards fails its initial `Probe` checks before fencing.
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
cargo run --release -p ramdb-tools --bin tx_bench -- --mode local --threads 32 --secs 5

# Disaggregated 4-shard benchmark (sync vs pipelined async)
cargo run --release -p ramdb-tools --bin tx_bench -- --mode sharded --shards 4 --async-epochs 0 --threads 32 --secs 5
cargo run --release -p ramdb-tools --bin tx_bench -- --mode sharded --shards 4 --async-epochs 64 --threads 32 --secs 5
```
