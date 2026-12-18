# RamDB (`ramdb`)

**RamDB is a toolkit for building database applications in Rust.** Your application groups related changes into a batch. Worker threads apply them in parallel to an embedded, in-memory key-value store. One call to `sync()` commits the entire batch to disk and makes it visible to readers.

RamDB grew out of [Stellar Project Thruput](https://www.thruput.network/), a blockchain execution engine designed to scale payments to billions of people. In [Stellar’s benchmark](https://stellar.org/blog/foundation-news/introducing-stellar-project-thruput), one validator running on eight machines executed **7 million payments per second** between just 100 hot accounts.

Adam Belay and [Ryan Stutsman](https://rstutsman.github.io/) wrote the [original C++ store](https://github.com/thruputchain/hogd/tree/main/hogd/ramdb) that Thruput uses for account balances and smart contract state. Ryan and the Thruput team are building the standalone Rust version.

Thruput uses RamDB to batch state updates by block. An inventory service could batch stock updates by shipment, or a game server could batch world updates by tick.

[Examples](https://github.com/thruputchain/ramdb/blob/main/examples/README.md) · [Benchmarks](https://github.com/thruputchain/ramdb/blob/main/docs/benchmarks.md) · [Crash testing](https://github.com/thruputchain/ramdb/blob/main/docs/testing.md)

## Quick Start

```rust
use std::thread;
use ramdb::{Config, Database};

fn main() -> ramdb::Result<()> {
    let dir = std::env::temp_dir().join(format!("ramdb-quick-{}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let mut db = Database::open(&dir, Config::default())?;
    let reader = db.reader();

    // Write in parallel across worker threads inside one scoped epoch.
    let epoch = db.begin_epoch();
    thread::scope(|s| {
        for shard in 0..4u64 {
            let mut writer = epoch.writer();
            s.spawn(move || {
                for i in 0..1000u64 {
                    let k = (shard * 1000 + i).to_le_bytes();
                    writer.put(&k, b"value").unwrap();
                }
            });
        }
    });

    // Uncommitted writes are invisible to `reader` until `sync()` completes.
    assert_eq!(reader.get(&0u64.to_le_bytes()), None);

    let (lsn, snap) = epoch.sync_and_snapshot()?;
    assert_eq!(lsn, 1);

    // Pin a view of the committed batch.
    let view = reader.snapshot();
    assert_eq!(view.lsn(), 1);
    assert_eq!(view.get(&0u64.to_le_bytes()).as_deref(), Some(b"value".as_slice()));

    let stats = snap.wait()?;
    println!("snapshot @ LSN {}: {} items ({} bytes)", stats.end_lsn, stats.items, stats.bytes_written);
    drop(db);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
```

## Companion Crates & Documentation

- [Repository overview & benchmarks](https://github.com/thruputchain/ramdb)
- [The RamDB Religion](https://github.com/thruputchain/ramdb/blob/main/docs/religion.md)
- [Architecture, lock order, MVCC/GC & failure contract](https://github.com/thruputchain/ramdb/blob/main/docs/architecture.md)
- [On-disk format (v1) & torn-tail rules](https://github.com/thruputchain/ramdb/blob/main/docs/storage-format.md)
- [`ramdb-shard`](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-shard/README.md): zero-2PC multi-process / multi-host sharded layer
- [`ramdb-tx`](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-tx/README.md): Deuteronomy-style strictly serializable transaction layer

## License

Apache-2.0. See [LICENSE](https://github.com/thruputchain/ramdb/blob/main/LICENSE).
