# RamDB

**RamDB is a toolkit for building database applications in Rust.** Your application groups related changes into a batch. Worker threads apply them in parallel to an embedded, in-memory key-value store. One call to `sync()` commits the entire batch to disk and makes it visible to readers.

RamDB grew out of [Stellar Project Thruput](https://www.thruput.network/), a blockchain execution engine designed to scale payments to billions of people. In [Stellar’s benchmark](https://stellar.org/blog/foundation-news/introducing-stellar-project-thruput), one validator running on eight machines executed **7 million payments per second** between just 100 hot accounts.

Adam Belay and [Ryan Stutsman](https://rstutsman.github.io/) wrote the [original C++ store](https://github.com/thruputchain/hogd/tree/main/hogd/ramdb) that Thruput uses for account balances and smart contract state. Ryan and the Thruput team are building the standalone Rust version.

Thruput uses RamDB to batch state updates by block. An inventory service could batch stock updates by shipment, or a game server could batch world updates by tick.

[Quick start](#quick-start) · [Examples](examples/README.md) · [Benchmarks](docs/benchmarks.md) · [Crash testing](docs/testing.md) · [Architecture](docs/architecture.md)

## What It's For

Use RamDB when your live data fits in RAM, you look up records by key, and you can group writes into batches called *epochs*. One coordinator controls each epoch. A `ReadView` pins a committed snapshot while later batches run.

Start with the embedded [`ramdb`](crates/ramdb/) crate. It handles the write-ahead log, crash recovery, and online snapshots. Its only external dependency is `libc`.

| What you want to build | Where to start |
| --- | --- |
| A stock report that stays consistent during a shipment | [Inventory example](crates/ramdb/examples/inventory.rs) |
| A reservation service that prevents overselling | [Transactions example](crates/ramdb-tx/examples/transactions.rs) |
| A game server that updates teams in parallel each tick | [Game server example](crates/ramdb/examples/game_server.rs) |
| A server that batches individual client writes and acknowledges them after commit | [Group commit example](crates/ramdb/examples/group_commit.rs) |
| A ledger that can audit balances while transfers continue | [Ledger example](crates/ramdb/examples/ledger.rs) |
| A service that partitions data across several databases in one process | [Sharding example](crates/ramdb/examples/sharded.rs) |
| A store that splits state across hosts and replays batches from your own log | [`ramdb-shard`](crates/ramdb-shard/README.md) |
| An application that needs strictly serializable transactions, locally or across shards | [`ramdb-tx`](crates/ramdb-tx/README.md) |

RamDB supports point lookups, overwrites, deletes, and full scans. Choose another store if you need ordered range scans, secondary indexes, or SQL. See [tradeoffs and alternatives](#tradeoffs-and-alternatives).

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

## Tradeoffs and Alternatives

| Compared to… | How RamDB differs |
| --- | --- |
| **`HashMap` / `DashMap`** | Adds crash durability (batched WAL + `fdatasync`), atomic multi-key `ReadView`s, and online snapshots that drop shard locks before disk I/O. If you only need a volatile in-memory map without durability or consistent snapshots, use a plain map directly. |
| **Redis** | Embedded in-process (no server/network hop), multi-threaded writes and reads, strict per-epoch durability, and consistent multi-key snapshots while writing — single-node, with no built-in replication. |
| **RocksDB (LSM)** | Trades larger-than-RAM datasets and ordered range scans for RAM-resident latency, no compaction stalls or LSM write amplification, and zero C++ toolchain (`libc`-only). |
| **`redb` / LMDB / SQLite (B-tree)** | Trades disk-backed datasets and range/SQL queries for parallel multi-threaded writes inside an epoch and append-only WAL commits instead of copy-on-write B-tree page amplification. |

**Tradeoffs & non-goals:**

- **Dataset fits in RAM, hash-indexed only:** no ordered range/prefix scans, secondary indexes, or empty keys.
- **No built-in replication or SQL:** core `ramdb` is a single-node epoch-batched engine; compose it with consensus, [`ramdb-shard`](crates/ramdb-shard/README.md) for zero-2PC sharding, or [`ramdb-tx`](crates/ramdb-tx/README.md) for strictly serializable key-value transactions.
- **Recovery and full snapshots scale with live state size:** startup streams the latest snapshot plus WALs into RAM, and long-lived `ReadView`s retain overwritten versions until dropped.

## Origin & Lineage

Adam Belay (MIT) and [Ryan Stutsman](https://rstutsman.github.io/) (University of Utah) developed the [original C++ engine](https://github.com/thruputchain/hogd/commit/b8f80820a83ec34a7ff2f7fe87abc6a4b09f9f72) from 2024 through 2026 with contributions from [Geoff Ramseyer](https://www.scs.stanford.edu/~geoff/) (Stanford), [Jack Humphries](https://cs.stanford.edu/~jhumphri/) (Stanford), and the rest of the Thruput team.

RamDB puts more than a decade of Stutsman’s research to work in Thruput’s storage engine. He co-authored the RAMCloud papers on in-memory storage and crash recovery at Stanford and the Rocksteady, Splinter, and SolarDB papers at Utah.

RamDB combines RAMCloud’s in-memory storage model with Silo’s epoch-based group commit. In Thruput, workers apply a block’s updates in parallel and commit them with a single sync.

[Mark Mayo](https://www.vmunix.com/) built [`ramdb-tx`](crates/ramdb-tx/README.md) around Deuteronomy’s idea of separating transaction management from record storage. The same transaction API works with a single embedded database or across a cluster of shards.

### Parallel execution

1. G. Ramseyer and D. Mazières. [Groundhog: Linearly-Scalable Smart Contracting via Commutative Transaction Semantics](https://arxiv.org/abs/2404.03201). *arXiv:2404.03201*, 2024.
2. G. Ramseyer et al. [Thruput Manifesto](https://www.thruput.network/whitepapers/thruput-manifesto.pdf). *Stellar Development Foundation*, 2026.

### Storage and transaction processing

1. J. Ousterhout et al. [The RAMCloud Storage System](https://pages.cs.wisc.edu/~remzi/Classes/739/Papers/ramcloud.pdf). *ACM Transactions on Computer Systems* 33(3), 2015.
2. D. Ongaro et al. [Fast Crash Recovery in RAMCloud](https://www.scs.stanford.edu/~rumble/papers/ramcloud_sosp2011.pdf). *SOSP*, 2011.
3. S. M. Rumble, A. Kejriwal, and J. Ousterhout. [Log-structured Memory for DRAM-based Storage](https://www.usenix.org/conference/fast14/technical-sessions/presentation/rumble). *FAST*, 2014.
4. S. Tu et al. [Speedy Transactions in Multicore In-Memory Databases](https://www.read.seas.harvard.edu/~kohler/pubs/tu13speedy.pdf). *SOSP*, 2013.
5. J. J. Levandoski et al. [Deuteronomy: Transaction Support for Cloud Data](https://www.microsoft.com/en-us/research/publication/deuteronomy-transaction-support-for-cloud-data/). *CIDR*, 2011.
6. C. Kulkarni et al. [Rocksteady: Fast Migration for Low-Latency In-Memory Storage](https://www.flux.utah.edu/paper/kulkarni-sosp17/paper.pdf). *SOSP*, 2017.
7. C. Kulkarni et al. [Splinter: Bare-Metal Extensions for Multi-Tenant Low-Latency Storage](https://www.usenix.org/conference/osdi18/presentation/kulkarni). *OSDI*, 2018.
8. T. Zhu et al. [SolarDB: Toward a Shared-Everything Database on Distributed Log-Structured Storage](https://users.cs.utah.edu/~lifeifei/papers/solardb-tos19.pdf). *ACM Transactions on Storage* 15(2), 2019.

## Documentation & Workspace Map

| Path | Contents |
| --- | --- |
| [examples/README.md](examples/README.md) | Runnable examples for `ramdb` and `ramdb-tx` |
| [docs/religion.md](docs/religion.md) | Systems beliefs, engineering contract (invariants & boundaries), and open architectural directions |
| [docs/architecture.md](docs/architecture.md) | Architecture, lock hierarchy, durability & failure contract, segment pool & memory layout, MVCC/GC proof, online snapshots, `ramdb::live`, and `unsafe` audit |
| [docs/storage-format.md](docs/storage-format.md) | Versioned v1 binary format specification, CRC32C framing, and torn-tail / `verify` / `verify_recoverable` / `open_truncate` rules |
| [docs/benchmarks.md](docs/benchmarks.md) | Full Linux EPYC 9554 and macOS M4 Max benchmark suites (`ramdb`, `ramdb-shard`, `ramdb-tx`) and aged-churn measurements |
| [docs/testing.md](docs/testing.md) | CI matrix, deterministic I/O fault injection, parser/recovery fuzzers, `SIGKILL` crash oracles, and full dev commands |
| [crates/ramdb/](crates/ramdb/) | Core storage engine, integration tests, and I/O fault tests |
| [crates/ramdb-shard/README.md](crates/ramdb-shard/README.md) | `ramdb-shard` multi-process / multi-host zero-2PC sharding protocol, `shardd` CLI, `ShardReadPool`, sizing guide, and offline resharding |
| [crates/ramdb-tx/README.md](crates/ramdb-tx/README.md) | `ramdb-tx` Deuteronomy-style strictly serializable OCC transaction layer (`open_local` fused and `open_sharded` disaggregated with opt-in async redo shipping) |
| [crates/ramdb-tools/](crates/ramdb-tools/) | Internal benchmark (`qualify`, `churn`, `hotread`, `storage_probe`) and `SIGKILL` crash-oracle (`crash_test`) binaries |

```bash
cargo test --workspace
cargo run -p ramdb --example inventory
cargo run -p ramdb-tx --example transactions
```

See [docs/testing.md](docs/testing.md) for lints, rustdoc, crash tests, and release checks.

## Performance at a Glance

Measured on Linux (AMD EPYC 9554, 64c/128t, `/dev/md0` ext4 `fdatasync`, default `glibc` — no external allocator). Write numbers are **batched durable throughput** (one `fdatasync` per epoch/block). Full Linux and macOS tables, `jemalloc` reference rows, and reproduce commands live in [docs/benchmarks.md](docs/benchmarks.md).

| Workload | Result | Context |
| --- | --- | --- |
| **Batched durable writes** | **7.04M grow / 6.58M replace ops/s** | 64 workers, default `glibc`, 65,536 × 128 B ops/epoch (`3.25–3.39 ms` put + `6.06–6.56 ms` `sync()`, `424 MB` RSS) |
| **Concurrent committed reads** | **223.9M reads/s** | 64 reader threads, 262k spread keys (L3-warm, `Reader::get_into`, no global mutex) |
| **Sharded cluster (`ramdb-shard`)** | **2.74M durable ops/s** | 8 `shardd` processes, default `glibc`, steady replace over TCP loopback, 50k × 128 B ops/block (`p50 = 18.0 ms`; `2.43M/s` on 4 shards; `GetAt` `5.16M reads/s`) |
| **Serializable tx (`ramdb-tx`)** | **3.97M ro / 3.58k rw tx/s** | 4-key `ro` (32t local, `p50 = 7 µs`; 4-shard `665k tx/s`) and durable `rw-disjoint` transfers (`3,364 tx/s` 32t local; `3,579 tx/s` 64t 4-shard async64 on shared `/dev/md0` NVMe) |
| **Offline resharding (`4 → 8`)** | **0.95M items/s** | 1M × 128 B items in **1.05 s** including full read-only CRC + XOR-digest verification |

## License

Apache-2.0. See [LICENSE](LICENSE).
