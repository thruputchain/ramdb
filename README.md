# RamDB

Embedded, persistent, RAM-resident hash key-value store in Rust with batched durable WAL writes, consistent committed-version reads, and online full snapshots.

**Think of RamDB as a sharded `HashMap` committed in durable epochs, with MVCC snapshots and crash recovery.** It is embedded like SQLite or `redb`, RAM-resident like Redis, `libc`-only (zero transitive dependencies, 100% safe map/MVCC/WAL/recovery backend), and built for millions of batched durable writes per second without LSM compaction stalls.

## What It's For

RamDB is built around a four-part workload contract:

- **Live state fits in RAM:** on one host, or partitioned across hosts with [`ramdb-shard`](crates/ramdb-shard/README.md).
- **Key-value hash access:** point lookups, overwrites, deletes, and full scans (no ordered range scans).
- **Single-coordinator batched epochs:** one coordinator opens an `Epoch`, worker threads apply mutations in parallel, and `sync()` commits the batch with one `fdatasync`.
- **Concurrent committed reads:** `Reader` and pinned multi-key `ReadView`s read consistent committed state without blocking commits.

Typical workloads:

- **Deterministic state machines and consensus / blockchain execution:** apply a block of mutations in parallel, commit with one `fdatasync`, serve concurrent committed reads to RPC/indexers, and roll back cleanly on reorgs or partial shard crashes via `open_truncate`.
- **Ledgers, clearing, and accounting engines:** millions of batched durable balance updates per second, with `ReadView` providing atomic multi-key reads while new batches commit ([`ledger.rs`](crates/ramdb/examples/ledger.rs)).
- **Order books, matching engines, and risk / position state:** sub-microsecond in-memory lookups with batched WAL durability and fast snapshot recovery on restart.
- **Custom stateful servers, sharded daemons, and serializable KV transactions:** use core `ramdb` with a custom group-commit loop ([`group_commit.rs`](crates/ramdb/examples/group_commit.rs)), scale horizontally with [`ramdb-shard`](crates/ramdb-shard/README.md), or use [`ramdb-tx`](crates/ramdb-tx/README.md) for strictly serializable OCC transactions (fused in-process or disaggregated across shards with zero 2PC).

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

Pick RocksDB, SQLite, `redb`, or Postgres if your working set exceeds RAM or you need ordered range queries or multi-statement SQL transactions.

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

> **Note on `Epoch` drop semantics & memory:** Dropping a dirty `Epoch` without calling `sync()` or `sync_and_snapshot()` does not roll back in-memory mutations — it poisons the `Database` (`Error::Poisoned`) so partial batches can never commit under a later LSN (reopen to recover cleanly; dropping an untouched `Epoch` is harmless). KV records and `> 32 B` MVCC history up to 32 KiB live in a built-in `mmap`-backed 64 KiB segment pool with bimodal cleaning, so no external allocator is required. See [docs/religion.md](docs/religion.md) for the design principles and [docs/architecture.md](docs/architecture.md) for the full durability, failure, and memory architecture (including `ramdb::live` parallel-batch APIs).

## Origin & Lineage

RamDB builds on the RAM-resident persistent storage engine originally created in C++ by the [Thruput (`hogd`)](https://github.com/thruputchain/hogd) team — initially co-authored by [Adam Belay](https://www.eecs.mit.edu/people/adam-belay/) (MIT) and [Ryan Stutsman](https://rstutsman.github.io/) (University of Utah), with major contributions from Stutsman, [Geoffrey Ramseyer](https://www.scs.stanford.edu/~geoff/), and the broader Thruput engineering team.

Its design draws on a decade of systems and database research:

- **RAMCloud** (Stanford — SOSP '11, FAST '14, ACM TOCS 2015, [DOI 10.1145/2806887](https://doi.org/10.1145/2806887)): DRAM-resident live state, SSD solely as a recovery log, partitioned hash table, and streaming snapshot + log recovery.
- **Deuteronomy** (Microsoft Research — CIDR '15, VLDB '16): separating storage and indexing from transaction management while supporting multi-version reads.
- **Rocksteady, Splinter, and SolarDB** (University of Utah — SOSP '17, OSDI '18, USENIX ATC '18 / ACM TOS '19): low-latency multi-core in-memory key-value stores, fast state migration, and log-structured storage designs.
- **Epoch-based group commit and zero-2PC sharding:** batched parallel epochs (*Silo*, SOSP '13) and log-truncation rollback (`open_truncate` + `min_retained_lsn`) so partitioned clusters with an external block log recover without two-phase commit.

## Documentation & Workspace Map

| Path | Contents |
| --- | --- |
| [docs/religion.md](docs/religion.md) | Systems beliefs, engineering contract (invariants & boundaries), and open architectural directions |
| [docs/architecture.md](docs/architecture.md) | Architecture, lock hierarchy, durability & failure contract, segment pool & memory layout, MVCC/GC proof, online snapshots, `ramdb::live`, and `unsafe` audit |
| [docs/storage-format.md](docs/storage-format.md) | Versioned v1 binary format specification, CRC32C framing, and torn-tail / `verify` / `verify_recoverable` / `open_truncate` rules |
| [docs/benchmarks.md](docs/benchmarks.md) | Full Linux EPYC 9554 and macOS M4 Max benchmark suites (`ramdb`, `ramdb-shard`, `ramdb-tx`) and aged-churn measurements |
| [docs/testing.md](docs/testing.md) | CI matrix, deterministic I/O fault injection, parser/recovery fuzzers, `SIGKILL` crash oracles, and full dev commands |
| [crates/ramdb/](crates/ramdb/) | Core `ramdb` storage engine library, integration & I/O fault tests, and runnable examples ([`ledger.rs`](crates/ramdb/examples/ledger.rs), [`sharded.rs`](crates/ramdb/examples/sharded.rs), [`group_commit.rs`](crates/ramdb/examples/group_commit.rs)) |
| [crates/ramdb-shard/README.md](crates/ramdb-shard/README.md) | `ramdb-shard` multi-process / multi-host zero-2PC sharding protocol, `shardd` CLI, `ShardReadPool`, sizing guide, and offline resharding |
| [crates/ramdb-tx/README.md](crates/ramdb-tx/README.md) | `ramdb-tx` Deuteronomy-style strictly serializable OCC transaction layer (`open_local` fused and `open_sharded` disaggregated with opt-in async redo shipping) |
| [crates/ramdb-tools/](crates/ramdb-tools/) | Internal benchmark (`qualify`, `churn`, `hotread`) and `SIGKILL` crash-oracle (`crash_test`) binaries |

```bash
cargo test --workspace
cargo run -p ramdb --example ledger
cargo run -p ramdb --example sharded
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
