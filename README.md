# ramdb

Embedded, persistent, RAM-resident hash key-value store in Rust with batched durable WAL writes, consistent committed-version reads, and online full snapshots.

**Think of `ramdb` as a sharded `HashMap` committed in durable epochs, with MVCC snapshots and crash recovery**. It's embedded like SQLite or `redb`, RAM-resident like Redis, and built for millions of batched durable writes per second without LSM compaction stalls.

## What It's For

`ramdb` is built around a specific four-part workload contract:

- **Live state fits in RAM**:on one host, or partitioned across hosts with `ramdb-shard`.
- **Key-value hash access**: point lookups, overwrites, deletes, and full scans (no ordered range scans).
- **Single-coordinator batched epochs**: one coordinator opens an `Epoch`, worker threads apply mutations in parallel, and `sync()` commits the batch with one `fdatasync`.
- **Concurrent committed reads**: `Reader` and pinned multi-key `ReadView`s read consistent committed state without blocking commits.

Typical workloads that fit this model:

- **Deterministic state machines and consensus / blockchain execution:** apply a block of mutations in parallel, commit with one `fdatasync`, serve concurrent committed reads to RPC/indexers, and roll back cleanly on reorgs or partial shard crashes via `open_truncate`.
- **Ledgers, clearing, and accounting engines:** millions of batched durable balance updates per second, with `ReadView` providing atomic multi-key reads (for example, balance conservation) while new batches commit ([`examples/ledger.rs`](examples/ledger.rs)).
- **Order books, matching engines, and risk / position state:** sub-microsecond in-memory lookups with batched WAL durability and fast snapshot recovery on restart.
- **Custom stateful servers and sharded daemons:** pair `ramdb` with a thin group-commit loop ([`examples/group_commit.rs`](examples/group_commit.rs)) or the included `ramdb-shard` layer ([`sharded/`](sharded/)) to build a horizontally sharded key-value service using rollback-and-replay against an external deterministic block log instead of two-phase commit.

| Compared to… | How `ramdb` differs |
| --- | --- |
| **`HashMap` / `DashMap`** | Adds crash durability (batched WAL + `fdatasync`), atomic multi-key `ReadView`s, and online snapshots that drop shard locks before disk I/O. |
| **Redis** | Embedded in-process (no server/network hop), multi-threaded writes and reads, strict per-epoch durability, and consistent multi-key snapshots while writing — single-node, with no built-in replication. |
| **RocksDB (LSM)** | Trades larger-than-RAM datasets and ordered range scans for RAM-resident latency, no multi-level compaction stalls or LSM write amplification, and zero C++ toolchain (`libc`-only). |
| **`redb` / LMDB / SQLite (B-tree)** | Trades disk-backed datasets and range/SQL queries for parallel multi-threaded writes inside an epoch and append-only WAL commits instead of copy-on-write B-tree page amplification. |

**Tradeoffs to know up front:**

- **No built-in replication or HA:** `ramdb` is a single-node storage engine; durability across machines comes from an external consensus/block log or backup layer.
- **Recovery scales with live state size:** startup reads the latest snapshot and replays subsequent WAL files back into RAM.
- **Full snapshots rewrite live state:** snapshots drop shard locks before CRC and disk I/O, so writes continue, but snapshot time and I/O bandwidth scale with live dataset size.
- **Long-lived `ReadView`s retain old versions:** overwritten keys keep prior versions in memory until the pinning view drops.

**When to use something else:** pick RocksDB, SQLite, `redb`, or Postgres if your working set does not fit in RAM, you need ordered range/prefix scans or secondary indexes, or you want interactive multi-statement SQL/ACID transactions out of the box.

## Quick Start

```rust
use std::thread;
use ramdb::{Config, Database};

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
```

> **Important — `Epoch` drop semantics (no automatic rollback):** `Epoch` is `#[must_use]` and does **not** roll back writes if dropped without calling `sync()` or `sync_and_snapshot()`. Mutations already applied via `Writer::put` / `remove` remain visible to `Database::get*`, invisible to `Reader` and `ReadView`, and buffered in memory and the WAL to be committed by the next `sync()`. Callers that need all-or-nothing rollback on mid-block failure must stage and validate mutations before opening an `Epoch`.

## Performance at a Glance

All numbers below are measured on Linux (AMD EPYC 9554, 64c/128t, `/dev/md0` ext4 `fdatasync`, `jemalloc`). Write throughput is **batched durable throughput** (one `fdatasync` per epoch/block; single-commit latency is bounded by the storage `fdatasync` floor). Full Linux and macOS tables, allocator comparisons, and reproduce commands live in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

| Workload | Result | Context |
| --- | --- | --- |
| **Batched durable writes** | **7.55M puts/s** | 64 workers, 65,536 × 128B ops/epoch (`3.14 ms` put + `5.54 ms` `fdatasync`, ~115 epochs/s) |
| **Concurrent committed reads** | **295–307M reads/s** | 64 reader threads, 262k spread keys (L3-warm, `Reader::get*`, no global mutex) |
| **Sharded cluster (`ramdb-shard`)** | **2.12M durable ops/s** | 8 `shardd` processes, single-host TCP loopback, 50k × 128B ops/block (`p50 = 23.9 ms`; 1.80M/s on 4 shards) |
| **Offline resharding (`4 → 8`)** | **1.07M items/s** | 1M × 128B items in **0.93 s** including full read-only CRC + XOR-digest verification |

## Highlights

- **Minimal dependencies:** the `ramdb` library crate depends only on `libc` (zero transitive dependencies). Hashing (SipHash-2-4), hardware-accelerated CRC32C (ARMv8 / x86_64 SSE4.2 with software fallback), framing, and threading use `std` only.
- **100% safe map backend:** per-shard open-addressed hash table with 1-byte fingerprint metadata (`ctrl`), single contiguous `key || value` allocation per entry, and descending-LSN MVCC version chains. `unsafe` is limited to POSIX I/O/locking wrappers (`src/os.rs`) and CPU CRC32C intrinsics (`src/crc32c.rs`).
- **Single-coordinator epochs with parallel workers:** `Epoch<'_>` (`#[must_use]`) borrows `&mut Database` and spawns per-worker `Writer` handles (`Send`, `!Sync`). Consuming the epoch with `sync()` or `sync_and_snapshot()` statically guarantees all worker writes finish before WAL heads drain. Dropping an `Epoch` without syncing does **not** roll back its writes (they remain pending for the next `sync()`). If two concurrent `Writer`s mutate the **same key** inside one epoch, the winning value is nondeterministic (though in-memory state and WAL replay always agree); deterministic state machines should partition keys across writers or serialize conflicting keys before applying.
- **Consistent committed reads:** `Reader` serves concurrent single-key reads without a global mutex at the latest durable LSN. `ReadView` pins an exact committed LSN for multi-key atomic reads and scans, isolated from ongoing epochs and subsequent `sync()` calls.
- **Unified online snapshots:** `sync_and_snapshot()` pins a `ReadView` at the new committed LSN, stages each shard under a short read lock (dropping the lock before CRC or disk I/O), releases the view before `fdatasync` + atomic `rename` + `sync_dir`, and cleans up obsolete WAL and snapshot files only after the new snapshot is durable.

## Origin & Lineage

`ramdb` builds on the RAM-resident persistent storage engine originally created in C++ by the [Thruput (`hogd`)](https://github.com/thruputchain/hogd) team — initially co-authored by [Adam Belay](https://www.eecs.mit.edu/people/adam-belay/) (MIT) and [Ryan Stutsman](https://rstutsman.github.io/) (University of Utah), with major contributions from Stutsman, [Geoffrey Ramseyer](https://www.scs.stanford.edu/~geoff/), and the broader Thruput engineering team.

Its design draws on a decade of systems and database research across several influential storage systems:

- **RAMCloud** (Stanford — *Fast Crash Recovery in RAMCloud*, SOSP '11; *Log-structured Memory for DRAM-based Storage*, Rumble et al., FAST '14; *The RAMCloud Storage System*, ACM TOCS 2015, [DOI 10.1145/2806887](https://doi.org/10.1145/2806887)): keeping all live state in DRAM, using SSD solely as a recovery log, locating items via a partitioned hash table, and recovering by streaming snapshots and logs back into memory.
- **Deuteronomy** (Microsoft Research — *High Performance Transactions in Deuteronomy*, CIDR '15; *Multi-version Range Concurrency Control in Deuteronomy*, VLDB '16): cleanly separating storage and indexing from transaction management so the storage engine stays transaction-agnostic while supporting multi-version reads.
- **Rocksteady, Splinter, and SolarDB** (University of Utah — SOSP '17, OSDI '18, USENIX ATC '18 / ACM TOS '19): low-latency multi-core in-memory key-value stores, fast state migration, and log-structured storage designs that eliminate software serialization bottlenecks on fast hardware.
- **Epoch-based group commit and zero-2PC sharding:** batching parallel mutations into single-sync epochs (following *Silo*, Tu et al., SOSP '13) and using log truncation rollback (`open_truncate` + `min_retained_lsn`) so partitioned clusters with an external block log can recover without two-phase commit.

[Thruput](https://github.com/thruputchain/hogd) needed a deterministic state engine capable of sustaining millions of durable point updates per second and hundreds of millions of concurrent reads per second without LSM-tree compaction stalls or Merkle-trie write amplification. Extracting that core into a standalone Rust crate makes the same storage primitive available to any application that needs it.

## Documentation

- [docs/DESIGN.md](docs/DESIGN.md) — architecture, lock hierarchy, MVCC visibility and GC proof, unified snapshot lifecycle, zero-2PC sharded rollback, and `unsafe` audit.
- [docs/FORMAT.md](docs/FORMAT.md) — versioned v1 on-disk binary format specification, CRC32C framing, and torn-tail vs corruption recovery rules.
- [docs/BENCHMARKS.md](docs/BENCHMARKS.md) — full Linux EPYC 9554 and macOS M4 Max benchmark suites, glibc vs. `jemalloc` comparisons, and sharded cluster measurements.

## Architecture

### In-Memory Store (`src/map.rs`, `src/version.rs`)
- Keys are hashed once with keyed SipHash-2-4 (per-open random OS entropy key). Low bits select the shard `RwLock`; middle bits index the open-addressed table; top 7 bits form a 1-byte `ctrl` fingerprint.
- Each entry stores its latest version inline (`Box<[u8]>` holding `key || value`) and a descending-LSN chain of `OldVersion` nodes (`prev.lsn < self.lsn`).
- Same-epoch overwrites update in place with zero version growth. Cross-epoch overwrites reuse dead `OldVersion` buffers inline when `entry.lsn < fast_gc_safe_lsn`, and per-shard free lists recycle `OldVersion` nodes and value buffers to avoid allocator churn on multi-socket servers.
- Background GC (`ramdb-bg`) sweeps only shards marked in the `dirty_shards` bitset when active `ReadView`s unpin.

### Write-Ahead Log (`src/wal.rs`, `src/format.rs`)
- Cache-padded sharded write heads collect encoded records in parallel. Producers compute hardware CRC32C when sealing chunks (at `wal_write_ahead_bytes` or during `sync()`).
- A dedicated WAL writer thread batches chunks via `writev`, writes a `Commit` frame containing `(lsn, chunk_count, chunks_crc)`, calls `fdatasync` (or `fsync` / `F_FULLFSYNC` on macOS), and rolls over to `{synced_lsn}.log` when `wal_file_threshold` is reached.
- Versioned v1 binary format:
  - 24-byte checksummed `FileHeader` (`RAMDB\0\x01\0`, file kind, `begin_lsn`, header CRC32C).
  - 16-byte checksummed `FrameHeader` (frame kind, `payload_len`, `payload_crc`, header CRC32C) so length bitflips fail immediately before allocation.
  - 8-byte packed record header (`kind`, reserved 1-byte `tag`, `u16 key_len`, `u32 val_len`).

### Durability & Recovery Contract (`src/recovery.rs`)
- **LSN numbering:** exclusive committed LSN starts at `0` on an empty database and increments by `1` on each successful `sync()`.
- **Visibility:**
  - `Database::get*` / `for_each`: read-your-own-writes (includes uncommitted mutations in the current epoch).
  - `Reader::get*`: strictly committed state per call (no global lock).
  - `ReadView::get*` / `for_each`: strictly committed multi-key state frozen at `view.lsn()`.
- **Crash recovery:** `Database::open` loads the highest valid snapshot `<= target_lsn`, replays subsequent WAL files in strict contiguous LSN order, truncates torn uncommitted tails on the final WAL file back to the last valid commit boundary (only when no valid `Commit` frame appears later in that file), removes leftover `__*.snap.tmp` files, and fsyncs the recovered tail before accepting new writes. Non-final WAL corruption, snapshot corruption, interior corruption, or missing middle WAL files return `Error::Corruption`. `Database::verify(dir)` stays strict and rejects any non-zero trailing garbage or bad CRC.
- **Time travel & rollback:**
  - `Database::open_at_lsn(dir, lsn, cfg)` returns a `ReadOnlyDatabase` at `lsn` without mutating files.
  - `Database::open_truncate(dir, lsn, cfg)` recovers to `lsn` and durably discards all later commits using a validate-before-delete two-phase pass (stopping truncation scans immediately at `lsn - 1` so torn tails above `lsn` never block rollback).
  - `Database::verify(dir)` validates every snapshot and WAL file on disk without mutating them (against the hard format record ceiling `MAX_CHUNK_BYTES`).
- **I/O failure semantics:**
  - A WAL write or sync error poisons the writer (preserving the OS errno / `ErrorKind`), returns `Error::Io`, and does not advance in-process `committed_lsn` (so in-process `Reader` and `ReadView` handles never observe that epoch's writes). As with any buffered POSIX WAL, if the commit frame reached the kernel page cache or disk before an `fdatasync` error, recovery after restart without a reboot may still read and accept that commit (uncertain commit outcome; callers must reopen and inspect `current_lsn` before retrying).
  - A WAL rollover error occurs *after* the preceding commit has already been synced durably: that `sync()` succeeds and advances `committed_lsn`, while all subsequent writes, syncs, and snapshots fail with `Error::Io`.
  - Failed snapshots clean up temp files, unpin their `ReadView`, clear `snapshot_in_progress`, and preserve prior WAL/snapshot coverage. `sync_and_snapshot()` always commits the epoch first and reports `Error::Busy` via the returned `SnapshotHandle` if another snapshot is already running.
  - **Fail-stop on panics:** `ramdb` does not swallow poisoned locks; a panic while holding an internal shard, write-head, or tracker lock fail-stops subsequent calls so partially applied in-memory state can never be committed. Recover by restarting/reopening the `Database` from durable WAL/snapshots.
- **Exclusive lock:** `Database::open` holds a non-blocking `flock` on `LOCK`. Surviving `Reader` and `ReadView` handles hold only in-memory references and never delay WAL shutdown or `LOCK` release when `Database` drops.
- **macOS sync mode:** `Config::full_fsync` defaults to `true` (`fcntl(F_FULLFSYNC)`) on macOS for power-loss durability. Set `full_fsync: false` for plain `fsync(2)` when benchmarking. Ignored on Linux (`fdatasync(2)`).

## Sharded Multi-Instance / Multi-Host Usage (`ramdb-shard`)

`ramdb` has low per-instance overhead (two background threads per open `Database`: `ramdb-wal` and `ramdb-bg`). This workspace includes [`sharded/`](sharded/) (`ramdb-shard`, depending only on `ramdb` and `libc`), a multi-process / multi-host zero-2PC sharded state layer with:

- `shardd` TCP shard daemon (`SHARD_META` durable fencing, `SHARD_LOCK`, bounded `ReadView` ring for consistent cross-shard `GetAt`, and fail-stop error handling).
- `Coordinator` parallel `ApplyBlock` (1 RTT + 1 local `fdatasync` per shard, no 2PC) and crash height alignment (`min_lsn` + `Database::open_truncate` + `min_retained_lsn`, refusing height skew `> 1`).
- `reshard_offline` offline `M -> N` scale-out resharding built on `ramdb::SnapshotWriter`, with full read-only `verify_with_config` + item-count + XOR-digest verification before publishing `SHARD_META` and `GENERATION_MANIFEST`.

See [`sharded/README.md`](sharded/README.md) and the in-process illustration [`examples/sharded.rs`](examples/sharded.rs). When running many independent shards in one process or across multiple hosts:

- Lower per-shard `lock_shards` (for example `64` or `128`) and `write_heads` (for example `2` or `4`) so shard tables and write-head buffers scale cleanly with shard count.
- Commit and recover shards in parallel across threads or machines — each shard owns an independent WAL, snapshot stream, and lock domain.
- **Zero-2PC cross-shard recovery:** Set `Config::min_retained_lsn` and advance `Database::set_min_retained_lsn(Some(H))` only *after* all shards confirm block `H`. This lets each shard snapshot and clean up independently without deleting the history needed to roll ahead shards back to `min(shard_lsns)` via `Database::open_truncate` after a partial crash (assuming all expected shards are present, writers are quiesced, height skew is bounded to `<= 1` block so missing storage never truncates healthy shards, and replay uses a common deterministic block stream).

## Allocator Recommendation

`ramdb` does not set a `#[global_allocator]` and stays strictly `libc`-only so host applications retain full control over their allocator and dependency tree.

On multi-core Linux systems, glibc `malloc` becomes the primary bottleneck on high-concurrency `grow`, `replace`, and `churn` workloads (see [docs/BENCHMARKS.md](docs/BENCHMARKS.md)). Production binaries should configure `jemalloc` (e.g. `tikv-jemallocator` or `LD_PRELOAD=libjemalloc.so.2`) or `mimalloc`:

```rust
// In your application binary (not a library crate):
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
```

On high-core-count Linux hosts (64–128 threads), tuning `MALLOC_CONF` (for example `narenas:32,dirty_decay_ms:500,muzzy_decay_ms:0`) keeps peak RSS lower while preserving full jemalloc write throughput.

For pre-1.100 MSRV compatibility, `ramdb` allocates through `Global` today. Parameterizing `Database<A: Allocator = Global>` on Rust 1.100's stabilized `std::alloc::Allocator` (for per-instance/per-shard arenas or enforced `heap_bytes` limits) is a clean future option once target toolchains require 1.100+.

## Non-Goals

- **Not range-ordered:** hash-indexed only (no prefix or ordered range scans).
- **Dataset fits in RAM:** all live keys and values live in memory.
- **No built-in replication or HA:** single-node storage engine (pair with consensus, an external block log, or a backup archiver for multi-machine durability).
- **No built-in interactive transaction manager:** writes are batch-oriented (`Epoch` + `sync()`). For concurrent interactive client writes, layer a thin group-commit coordinator on top (see [`examples/group_commit.rs`](examples/group_commit.rs)).
- **No empty keys:** empty keys are rejected on write and during recovery.

## Dependency Footprint & `unsafe` Audit

```text
$ cargo tree -p ramdb
ramdb v0.1.0
└── libc v0.2.191
```

All `unsafe` code in the library crate is confined to two small leaf modules (see [docs/DESIGN.md](docs/DESIGN.md#unsafe-audit)):
- `src/os.rs`: POSIX `fdatasync` / `fsync` / `fcntl(F_FULLFSYNC)`, `flock`, `writev`, and OS entropy (`arc4random_buf` / `getrandom`).
- `src/crc32c.rs`: runtime-detected ARMv8 / x86_64 SSE4.2 CRC32C intrinsics with a pure-safe software fallback.
- **0 lines of `unsafe`** in the hash map, MVCC tracker, WAL writer, snapshot writer, framing codec, and recovery engine.

## Verification & Crash Safety

Every commit runs in CI across x86_64 Linux, ARM64 Linux, and macOS (Rust 1.96 MSRV):
- **Unit & integration suite (`tests/integration.rs`):** read-your-own-writes vs committed `Reader` isolation, concurrent multi-account balance conservation under `ReadView`, non-oldest-pin MVCC GC, `open_at_lsn`, `open_truncate`, `min_retained_lsn` zero-2PC multi-shard rollback, and corruption rejection (missing middle WAL, duplicate commits, non-canonical filenames, interior zeros, length bitflips).
- **Deterministic I/O fault injection & crash-edge tests (`src/wal.rs`, `src/snapshot.rs`, `src/os.rs`, `tests/io_faults.rs`):** live `ENOSPC` / `EIO` injection on `writev`, `fdatasync`, `sync_dir`, and short vectored writes (verifying mid-commit torn-write truncation, rollover poisoning, and snapshot temp-file cleanup), plus exhaustive byte-by-byte truncation of WAL frame headers and rollover file headers, spilled `> 32 MiB` single-epoch replay, `chdir` isolation, and 128 KiB small-stack drop of a 6,000-node MVCC chain.
- **Deterministic parser & recovery fuzzing (`src/format.rs`, `src/recovery.rs`, `sharded/src/proto.rs`):** tens of thousands of mutated and random inputs against WAL/snapshot record decoders, on-disk file recovery (verifying every successful open matches an exact committed LSN prefix), and `ramdb-shard` TCP wire framing (including length/count-bomb rejection before allocation).
- **Multi-process `SIGKILL` crash oracle (`tools/src/bin/crash_test.rs`):** continuously commits batches with WAL rollovers and online snapshots, kills the child with `SIGKILL` at random intervals, and verifies `recovered_lsn >= acked_lsn` and exact deterministic state on every restart.

## Development & Verification

```bash
# Unit, integration, and deterministic I/O fault tests
cargo test --workspace

# Lints and docs
cargo clippy --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps

# Runnable examples
cargo run --example ledger
cargo run --example sharded
cargo run --example group_commit

# Benchmarks and multi-process SIGKILL crash tests (in `ramdb-tools` and `ramdb-shard`)
cargo run --release -p ramdb-tools --bin qualify -- /tmp/ramdb-qualify 16384
cargo run --release -p ramdb-tools --bin churn -- /tmp/ramdb-churn 16384 200
cargo run --release -p ramdb-tools --bin hotread -- /tmp/ramdb-hotread 2
cargo run --release -p ramdb-tools --bin crash_test -- /tmp/ramdb-crash 15
cargo build --release -p ramdb-shard --bins
cargo run --release -p ramdb-shard --bin cluster_crash_test -- /tmp/ramdb-cluster-crash 16
cargo run --release -p ramdb-shard --bin shard_bench -- /tmp/ramdb-shard-bench 4 200000 20000 30 128 8
```

## License

Apache-2.0. See [LICENSE](LICENSE).
