# RamDB (`ramdb`)

**RamDB is a toolkit for building database applications in Rust.** Your application groups related changes into a batch. Worker threads apply them in parallel to an embedded, in-memory key-value store. One call to `sync()` commits the entire batch to disk and makes it visible to readers.

RamDB grew out of [Stellar Project Thruput](https://www.thruput.network/), a blockchain execution engine designed to scale payments to billions of people. In [Stellar’s benchmark](https://stellar.org/blog/foundation-news/introducing-stellar-project-thruput), one validator running on eight machines executed **7 million payments per second** between just 100 hot accounts.

Adam Belay and [Ryan Stutsman](https://rstutsman.github.io/) wrote the [original C++ store](https://github.com/thruputchain/hogd/tree/main/hogd/ramdb) that Thruput uses for account balances and smart contract state. Ryan and the Thruput team are building the standalone Rust version.

Thruput uses RamDB to batch state updates by block. An inventory service could batch stock updates by shipment, or a game server could batch world updates by tick.

[Examples](https://github.com/thruputchain/ramdb/blob/main/examples/README.md) · [Benchmarks](https://github.com/thruputchain/ramdb/blob/main/docs/benchmarks.md) · [Crash testing](https://github.com/thruputchain/ramdb/blob/main/docs/testing.md)

## Quick Start

RamDB runs on Unix and requires Rust 1.96 or later. We test on Linux (x86-64 and ARM64) and macOS (ARM64).

```sh
cargo add ramdb
```

A shipment updates two stock counts. `sync()` makes both changes durable and publishes them together.

```rust
use ramdb::{Config, Database};

fn main() -> ramdb::Result<()> {
    let dir = std::env::temp_dir().join(format!("ramdb-quick-{}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let mut db = Database::open(&dir, Config::default())?;
    let reader = db.reader();

    let shipment = db.begin_epoch();
    shipment.put(b"bolts", b"15")?;
    shipment.put(b"nuts", b"28")?;
    assert_eq!(reader.get(b"bolts"), None);
    let lsn = shipment.sync()?;

    let report = reader.snapshot();
    assert_eq!(report.lsn(), lsn);
    assert_eq!(report.get(b"bolts").unwrap(), b"15");
    assert_eq!(report.get(b"nuts").unwrap(), b"28");

    drop(db);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
```

- **Epochs and transactions.** Use an epoch when one coordinator decides what to write. If two customers race to reserve the last box, use [`ramdb-tx`](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-tx/README.md) to detect conflicts and retry.
- **Log sequence number (LSN).** A new database starts at LSN 0. The first `sync()` commits epoch 0 and returns LSN 1. A view at LSN N sees epochs below N.
- **Snapshots.** `reader.snapshot()` pins a committed view in memory. Drop it when the report is done so RamDB can reclaim old versions. `epoch.sync_and_snapshot()` commits the batch and starts a full snapshot on disk for faster recovery.

See [inventory](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb/examples/inventory.rs) for a report that spans a commit and [game server](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb/examples/game_server.rs) for parallel writes in one tick.

## Inspect a running database

Use `db.reader()` to inspect committed records while the application writes.
For a consistent scan, call `reader.snapshot()` once and use
`view.scan_partition_tagged(i, callback)` for each `i` in
`0..view.scan_partition_count()`. Order within a partition can change.
Keep callbacks short and release the view promptly.

`reader.stats()` samples runtime counters. It returns `None` after the
database closes. Item counts can include pending writes. On demand,
`reader.storage_stats()` lists WAL and snapshot files, shard counts and
arena usage. Arena counters exclude the hash index and separate large allocations.

Enable `Config::collect_sync_stats` to keep timings for the last 128 syncs.
`reader.recent_syncs()` returns published samples in commit order.
Reopening clears the samples.

## Companion Crates & Documentation

- [Repository overview & benchmarks](https://github.com/thruputchain/ramdb)
- [The RamDB Religion](https://github.com/thruputchain/ramdb/blob/main/docs/religion.md)
- [Architecture, lock order, MVCC/GC & failure contract](https://github.com/thruputchain/ramdb/blob/main/docs/architecture.md)
- [On-disk format (v2) & torn-tail rules](https://github.com/thruputchain/ramdb/blob/main/docs/storage-format.md)
- [`ramdb-shard`](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-shard/README.md): zero-2PC multi-process / multi-host sharded layer
- [`ramdb-tx`](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-tx/README.md): Deuteronomy-style strictly serializable transaction layer

## License

Apache-2.0. See [LICENSE](https://github.com/thruputchain/ramdb/blob/main/LICENSE).
