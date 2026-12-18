# RamDB (`ramdb`)

Embedded, persistent, RAM-resident hash key-value store in Rust with batched durable WAL writes, consistent committed-version reads, and online full snapshots.

**Think of RamDB as a sharded `HashMap` committed in durable epochs, with MVCC snapshots and crash recovery.** It is embedded like SQLite or `redb`, RAM-resident like Redis, `libc`-only (zero transitive dependencies, 100% safe map/MVCC/WAL/recovery backend), and built for millions of batched durable writes per second without LSM compaction stalls.

## Quick Start

```rust
use std::thread;
use ramdb::{Config, Database};

fn main() -> ramdb::Result<()> {
    let mut db = Database::open("/tmp/my-ramdb", Config::default())?;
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

    // Pin a consistent multi-key view while later epochs proceed.
    let view = reader.snapshot();
    assert_eq!(view.lsn(), 1);
    assert_eq!(view.get(&0u64.to_le_bytes()).as_deref(), Some(b"value".as_slice()));

    let stats = snap.wait()?;
    println!("snapshot @ LSN {}: {} items ({} bytes)", stats.end_lsn, stats.items, stats.bytes_written);
    Ok(())
}
```

> **Note on `Epoch` drop semantics & memory:** Dropping a dirty `Epoch` without calling `sync()` or `sync_and_snapshot()` does not roll back in-memory mutations — it poisons the `Database` (`Error::Poisoned`) so partial batches can never commit under a later LSN (reopen to recover cleanly; dropping an untouched `Epoch` is harmless). KV records and `> 32 B` MVCC history up to 32 KiB live in a built-in `mmap`-backed 64 KiB segment pool with bimodal cleaning, so no external allocator is required.

## Companion Crates & Documentation

- [Repository overview & benchmarks](https://github.com/thruputchain/ramdb)
- [The RamDB Religion](https://github.com/thruputchain/ramdb/blob/main/docs/religion.md)
- [Architecture, lock order, MVCC/GC & failure contract](https://github.com/thruputchain/ramdb/blob/main/docs/architecture.md)
- [On-disk format (v1) & torn-tail rules](https://github.com/thruputchain/ramdb/blob/main/docs/storage-format.md)
- [`ramdb-shard`](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-shard/README.md): zero-2PC multi-process / multi-host sharded layer
- [`ramdb-tx`](https://github.com/thruputchain/ramdb/blob/main/crates/ramdb-tx/README.md): Deuteronomy-style strictly serializable transaction layer

## License

Apache-2.0. See [LICENSE](https://github.com/thruputchain/ramdb/blob/main/LICENSE).
