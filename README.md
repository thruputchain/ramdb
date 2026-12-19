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
| A stock report across two servers | [Shard client example](crates/ramdb-shard/examples/shard_client.rs) · [`ramdb-shard`](crates/ramdb-shard/README.md) |
| An application that needs strictly serializable transactions, locally or across shards | [`ramdb-tx`](crates/ramdb-tx/README.md) |

RamDB supports point lookups, overwrites, deletes, and full scans. Choose another store if you need ordered range scans, secondary indexes, or SQL. See [tradeoffs and alternatives](#tradeoffs-and-alternatives).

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

- **Epochs and transactions.** Use an epoch when one coordinator decides what to write. If two customers race to reserve the last box, use [`ramdb-tx`](crates/ramdb-tx/README.md) to detect conflicts and retry.
- **Log sequence number (LSN).** A new database starts at LSN 0. The first `sync()` commits epoch 0 and returns LSN 1. A view at LSN N sees epochs below N.
- **Snapshots.** `reader.snapshot()` pins a committed view in memory. Drop it when the report is done so RamDB can reclaim old versions. `epoch.sync_and_snapshot()` commits the batch and starts a full snapshot on disk for faster recovery.

See [inventory](crates/ramdb/examples/inventory.rs) for a report that spans a commit and [game server](crates/ramdb/examples/game_server.rs) for parallel writes in one tick.

## Tradeoffs and Alternatives

| Compared to… | How RamDB differs |
| --- | --- |
| **`HashMap` / `DashMap`** | Adds crash durability (batched WAL + `fdatasync`), atomic multi-key `ReadView`s, and online snapshots that drop shard locks before disk I/O. If you only need a volatile in-memory map without durability or consistent snapshots, use a plain map directly. |
| **Redis** | Embedded in-process (no server/network hop), multi-threaded writes and reads, strict per-epoch durability, and consistent multi-key snapshots while writing — single-node, with no built-in replication. |
| **RocksDB (LSM)** | Trades larger-than-RAM datasets and ordered range scans for RAM-resident latency, no LSM compaction or multi-level LSM write amplification (using bounded incremental in-memory segment cleaning and ~2× disk writes from WAL + full snapshots), and zero C++ toolchain (`libc`-only). |
| **`redb` / LMDB / SQLite (B-tree)** | Trades disk-backed datasets and range/SQL queries for parallel multi-threaded writes inside an epoch and append-only WAL commits instead of copy-on-write B-tree page amplification. |

**Tradeoffs & non-goals:**

- **Dataset fits in RAM, hash-indexed only:** no ordered range/prefix scans, secondary indexes, or empty keys. Budget ~50–90 B/key of index/header overhead, a post-churn segment floor of `lock_shards × 64..=128 KiB` (default `lock_shards` is `(cores * 16).next_power_of_two().clamp(256, 1024)` → ~16–64 MiB single-head floor), and up to +1× live memory for overwritten versions pinned while a full snapshot scans.
- **No built-in replication or SQL:** core `ramdb` is a single-node epoch-batched engine; compose it with consensus, [`ramdb-shard`](crates/ramdb-shard/README.md) for zero-2PC sharding, or [`ramdb-tx`](crates/ramdb-tx/README.md) for strictly serializable key-value transactions. Under default single-snapshot retention (`min_retained_lsn = None`), the newest snapshot is a local single point of failure once older WALs are reclaimed; use external replication/backups or `min_retained_lsn` for redundancy.
- **Disk and recovery scale with live state size and uncovered WAL:** steady-state disk writes are ~2× (WAL + full snapshot), peak disk during a snapshot is `old snapshot + new snapshot + uncovered WAL` (~3× snapshot size once live state exceeds the 512 MiB `snapshot_recommended()` floor), and recovery streams one snapshot plus all uncovered WAL since that snapshot into RAM (~0.95 GB/s warm; up to `max(512 MiB, previous snapshot size)` when snapshotting on recommendation, or more if snapshots are delayed or failing). See [docs/architecture.md](docs/architecture.md#capacity-recovery-time--snapshot-pin-sizing) for formulas.
- **Embedding with live reads:** host engines with their own thread pool can use `Database::put_tagged`, `Database::apply_parallel`, `Database::sync`, and `live::LatestReader`. Check `Database::is_poisoned()` and fail-stop live reads immediately on poison, keep the `#[must_use]` `SnapshotHandle` (and monitor `DbStats::snapshot_failures` / `last_snapshot_error` and `Database::memory_stats()`), and treat `sync()` `Error::Io` as an uncertain commit until reopen. See [AGENTS.md](AGENTS.md#embedding-with-live-reads).

## Documentation & Workspace Map

| Path | Contents |
| --- | --- |
| [examples/README.md](examples/README.md) | Runnable examples for all three crates |
| [docs/religion.md](docs/religion.md) | Systems beliefs, engineering contract (invariants & boundaries), and open architectural directions |
| [docs/architecture.md](docs/architecture.md) | Architecture, lock hierarchy, durability & failure contract, segment pool & memory layout, MVCC/GC proof, online snapshots, `ramdb::live`, and `unsafe` audit |
| [docs/storage-format.md](docs/storage-format.md) | Versioned v2 binary format specification, salted CRC32C framing, and torn-tail / `verify` / `verify_recoverable` / `open_truncate` rules |
| [docs/benchmarks.md](docs/benchmarks.md) | Full Linux EPYC 9554 and macOS M4 Max benchmark suites (`ramdb`, `ramdb-shard`, `ramdb-tx`) and aged-churn measurements |
| [docs/testing.md](docs/testing.md) | CI matrix, deterministic I/O fault injection, parser/recovery fuzzers, `SIGKILL` crash oracles, and full dev commands |
| [crates/ramdb/](crates/ramdb/) | Core storage engine, integration tests, and I/O fault tests |
| [crates/ramdb-shard/README.md](crates/ramdb-shard/README.md) | `ramdb-shard` multi-process / multi-host zero-2PC sharding protocol, `shardd` CLI, `ShardReadPool`, sizing guide, and offline resharding |
| [crates/ramdb-tx/README.md](crates/ramdb-tx/README.md) | `ramdb-tx` Deuteronomy-style strictly serializable OCC transaction layer (`open_local` fused and `open_sharded` disaggregated with opt-in async redo shipping) |
| [crates/ramdb-tools/](crates/ramdb-tools/) | Internal benchmark (`qualify`, `churn`, `hotread`, `shard_bench`, `tx_bench`, `storage_probe`) and `SIGKILL` crash-oracle (`crash_test`, `cluster_crash_test`, `tc_crash_test`) binaries (`publish = false`) |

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

## License

Apache-2.0. See [LICENSE](LICENSE).
