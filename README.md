# ramdb

> **Status:** Experimental / pre-1.0. APIs and the v1 on-disk format are open for design review before freezing 1.0. MSRV: Rust 1.96.

Embedded, persistent, RAM-resident hash key-value store in Rust with batched durable WAL writes, consistent committed-version reads, and online full snapshots.

**Think of `ramdb` as a concurrent `HashMap` with a write-ahead log, MVCC snapshots, and crash recovery** — embedded like SQLite or `redb`, RAM-resident like Redis, and built for millions of durable writes per second without LSM compaction stalls.

## What It's For

`ramdb` fits services whose active state fits in RAM (on one machine or sharded across several) and that need in-memory speed with strict crash durability — without compaction pauses, page-cache churn, or a separate database cluster.

Typical workloads:

- **Ledgers, clearing, and accounting engines:** millions of durable balance updates per second, with `ReadView` providing consistent multi-key reads (for example, balance conservation) while new batches commit ([`examples/ledger.rs`](examples/ledger.rs)).
- **Deterministic state machines and consensus / blockchain execution:** apply a block of mutations in parallel, commit with one `fdatasync`, serve concurrent committed reads to RPC/indexers, and roll back cleanly on reorgs or partial shard crashes via `open_truncate`.
- **Order books, matching engines, and risk / position state:** sub-microsecond in-memory lookups with batched WAL durability and fast snapshot recovery on restart.
- **High-throughput counters, rate limiters, routing tables, and game-server state:** point-lookup state that outgrows an in-memory map because it must survive restarts and serve heavy concurrent reads without Redis network hops or compaction spikes.
- **Custom stateful servers and sharded daemons:** pair `ramdb` with a thin group-commit loop ([`examples/group_commit.rs`](examples/group_commit.rs)) or the included `ramdb-shard` layer ([`sharded/`](sharded/)) to build a durable, horizontally sharded key-value service without two-phase commit.

| Compared to… | How `ramdb` differs |
| --- | --- |
| **`HashMap` / `DashMap`** | Adds crash durability (batched WAL + `fdatasync`), atomic multi-key `ReadView`s, and stall-free online snapshots. |
| **Redis** | Embedded in-process (no server/network hop), multi-threaded writes and reads, strict per-epoch durability, and consistent multi-key snapshots while writing. |
| **RocksDB / `redb` / SQLite** | Trades larger-than-RAM datasets and ordered range scans for RAM-resident latency, no compaction stalls or write amplification, and zero transitive dependencies. |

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

## Highlights

- **Minimal dependencies:** the `ramdb` library crate depends only on `libc` (zero transitive dependencies). Hashing (SipHash-2-4), hardware-accelerated CRC32C (ARMv8 / x86_64 SSE4.2 with software fallback), framing, and threading use `std` only.
- **100% safe map backend:** per-shard open-addressed hash table with 1-byte fingerprint metadata (`ctrl`), single contiguous `key || value` allocation per entry, and descending-LSN MVCC version chains. `unsafe` is limited to POSIX I/O/locking wrappers (`src/os.rs`) and CPU CRC32C intrinsics (`src/crc32c.rs`).
- **Single-coordinator epochs with parallel workers:** `Epoch<'_>` borrows `&mut Database` and spawns per-worker `Writer` handles (`Send`, `!Sync`). Consuming the epoch with `sync()` or `sync_and_snapshot()` statically guarantees all worker writes finish before WAL heads drain.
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
- **Crash recovery:** `Database::open` loads the highest valid snapshot `<= target_lsn`, replays subsequent WAL files in strict contiguous LSN order, truncates torn or zero-filled tails at the last valid commit boundary, and fsyncs the recovered tail before accepting new writes. Interior corruption or missing middle WAL files return `Error::Corruption`.
- **Time travel & rollback:**
  - `Database::open_at_lsn(dir, lsn, cfg)` returns a `ReadOnlyDatabase` at `lsn` without mutating files.
  - `Database::open_truncate(dir, lsn, cfg)` recovers to `lsn` and durably discards all later commits using a validate-before-delete two-phase pass.
  - `Database::verify(dir)` validates every snapshot and WAL file on disk without mutating them.
- **I/O failure semantics:**
  - A WAL write or sync error poisons the writer, returns `Error::Io`, and does not advance in-process `committed_lsn` (so in-process `Reader` and `ReadView` handles never observe that epoch's writes). As with any POSIX WAL, if the commit frame already reached disk before an `fdatasync` error, recovery after restart may still accept that commit (uncertain commit outcome; callers must reopen and inspect `current_lsn` before retrying).
  - A WAL rollover error occurs *after* the preceding commit has already been synced durably: that `sync()` succeeds and advances `committed_lsn`, while all subsequent writes, syncs, and snapshots fail with `Error::Io`.
  - Failed snapshots clean up temp files, unpin their `ReadView`, clear `snapshot_in_progress`, and preserve prior WAL/snapshot coverage.
- **Exclusive lock:** `Database::open` holds a non-blocking `flock` on `LOCK`. Surviving `Reader` and `ReadView` handles hold only in-memory references and never delay WAL shutdown or `LOCK` release when `Database` drops.
- **macOS sync mode:** `Config::full_fsync` defaults to `false` (`fsync(2)`). Set `full_fsync: true` on macOS for strict power-loss durability (`fcntl(F_FULLFSYNC)`).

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

On multi-core Linux systems, glibc `malloc` becomes the primary bottleneck on high-concurrency `grow`, `replace`, and `churn` workloads (see benchmarks below). Production binaries should configure `jemalloc` (e.g. `tikv-jemallocator` or `LD_PRELOAD=libjemalloc.so.2`) or `mimalloc`:

```rust
// In your application binary (not a library crate):
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
```

On high-core-count Linux hosts (64–128 threads), tuning `MALLOC_CONF` (for example `narenas:32,dirty_decay_ms:500,muzzy_decay_ms:0`) keeps peak RSS lower while preserving full jemalloc write throughput.

For pre-1.100 MSRV compatibility, `ramdb` allocates through `Global` today. Parameterizing `Database<A: Allocator = Global>` on Rust 1.100's stabilized `std::alloc::Allocator` (for per-instance/per-shard arenas or enforced `heap_bytes` limits) is a clean future option once target toolchains require 1.100+.

## Benchmarks

Benchmarks live in the `ramdb-tools` workspace member (`tools/src/bin/`).

### Linux — AMD EPYC 9554 (64c / 128t, Linux 6.18, `/dev/md0` ext4 `fdatasync`)

Direct glibc vs system `jemalloc` (`LD_PRELOAD=/usr/lib/libjemalloc.so.2`) comparison on `qualify` (1M × 128B, `WA=16384`):

| Workload | Allocator | Grow / Replace Put | Sync (Grow / Replace) | Throughput (Grow / Replace) | Reopen / Verify | Total | Max RSS |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `qualify` 8w | glibc | 6.85 / 10.56 ms | 6.72 / 6.53 ms | 4.83M / 3.84M/s | 990 / 336 ms | 4.74 s | 373.5 MB |
| `qualify` 8w | jemalloc | 5.38 / 6.69 ms | 6.09 / 6.61 ms | 5.71M / 4.93M/s | 328 / 320 ms | 3.78 s | 418.3 MB |
| `qualify` 32w | glibc | 7.56 / 5.66 ms | 6.11 / 5.70 ms | 4.80M / 5.77M/s | 975 / 336 ms | 3.97 s | 290.8 MB |
| `qualify` 32w | jemalloc | 3.24 / 3.07 ms | 6.26 / 6.75 ms | 6.90M / 6.68M/s | 865 / 309 ms | 3.60 s | 564.4 MB |
| `qualify` 64w | glibc | 8.45 / 4.96 ms | 5.86 / 5.84 ms | 4.58M / 6.07M/s | 987 / 334 ms | 3.91 s | 267.5 MB |
| `qualify` 64w | jemalloc | 3.16 / 3.14 ms | 5.62 / 5.54 ms | 7.46M / 7.55M/s | 866 / 307 ms | 3.48 s | 679.1 MB |
| `qualify` 64w | jemalloc (`narenas:32`) | 3.17 / 3.21 ms | 6.85 / 6.23 ms | 6.54M / 6.94M/s | 893 / 305 ms | 3.55 s | 593.9 MB |

`churn` (200 rounds, 262k keys, 16–1400B mixed values + removes, 8 writers + 2 committed readers, `WA=16384`):

| Allocator | Put p50 | Put p95 | Put max (GC spike) | Sync p50 | Snapshots | Reopen | Total | Max RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| glibc | 15.40 ms | 20.39 ms | 40.77 ms | 7.84 ms | 7/7 ok | 1316 ms | 6.55 s | 318.0 MB |
| jemalloc | 9.81 ms | 12.57 ms | 17.16 ms | 7.21 ms | 7/7 ok | 431 ms | 4.63 s | 391.6 MB |
| jemalloc (`narenas:32,dirty_decay_ms:500,muzzy_decay_ms:0`) | 9.80 ms | 12.12 ms | 15.08 ms | 7.25 ms | 7/7 ok | 1126 ms | 5.01 s | 452.3 MB |

Hot-key overwrite on `qualify` at 64w is ~0.8M ops/s. Disk `fdatasync` floor on this volume is ~4.5 ms.

**Concurrent committed read scaling (`hotread`, 262,144 keys, EPYC 9554):**

| Reader Threads | Spread Keys | Single Hot Key |
| --- | --- | --- |
| 1 | 5.4–5.7M/s | 49.1–50.8M/s |
| 8 | 37.8–41.0M/s | 22.9–24.7M/s |
| 32 | 154.3–157.0M/s | 22.0–23.0M/s |
| 64 | 295.2–306.6M/s | 22.0–22.3M/s |

**Multi-process zero-2PC sharded cluster (`shard_bench`, `jemalloc`, TCP loopback, EPYC 9554, 200k × 128B keys, 20k ops/block, 30 rounds):**

| `shardd` Processes | Grow (ops/s, p50 / p95) | Steady Replace (ops/s, p50 / p95 / max) | Cross-Shard `GetAt(2000)` (reads/s, p50 / p95) |
| ---: | --- | --- | --- |
| 1 | 702k/s (26.6 / 30.1 ms) | 793k/s (25.6 / 27.6 / 28.1 ms) | 1.21M/s (1.46 / 1.94 ms) |
| 2 | 978k/s (19.3 / 21.7 ms) | 1.04M/s (19.3 / 20.6 / 21.2 ms) | 2.25M/s (0.80 / 1.03 ms) |
| 4 | 998k/s (19.7 / 20.0 ms) | 1.03M/s (19.7 / 20.2 / 20.3 ms) | 3.12M/s (0.63 / 0.77 ms) |
| 8 | 1.10M/s (17.6 / 18.8 ms) | 1.17M/s (17.5 / 18.4 / 18.4 ms) | 3.48M/s (0.57 / 0.65 ms) |

At 50k ops/block on 4 shards (1M × 128B keys), steady replace reaches **1.69M durable ops/s** (p50 = 29.7 ms, max = 31.6 ms), and offline `4 -> 8` resharding of 1,000,000 × 128B keys (via `ramdb::SnapshotWriter`, including full read-only `verify_with_config` + item-count + XOR-digest verification) completes in **0.93 s** (**1.07M items/s**).

### macOS — Apple M4 Max (16c, APFS, `full_fsync: false`)

| Workload | Config | Grow | Replace | Hot Key | Snapshot | Reopen / Verify | Total | Max RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `qualify` (1M x 128B) | 8w, WA=0 | 4.93 / 0.68 ms (11.68M/s) | 5.87 / 0.62 ms (10.09M/s) | 1.01M/s | 58.0 ms (144 MiB) | 286 / 129 ms | 2.06 s | 395 MB |
| `qualify` (1M x 128B) | 8w, WA=16K | 5.65 / 0.54 ms (10.59M/s) | 6.51 / 0.44 ms (9.42M/s) | 0.92M/s | 61.4 ms (144 MiB) | 290 / 130 ms | 2.23 s | 409 MB |
| `churn` (200 rounds) | 8w + 2r, WA=0 | 8.50 ms p50 put | 1.45 ms p50 sync | 7/7 snaps ok | 7/7 ok | — | 2.60 s | 579–780 MB |
| `churn` (200 rounds) | 8w + 2r, WA=16K | 9.33 ms p50 put | 0.91 ms p50 sync | 7/7 snaps ok | 7/7 ok | — | 2.69 s | 579–780 MB |

Caveats:
- macOS numbers use `full_fsync: false` (`fsync(2)`). Enabling `F_FULLFSYNC` adds APFS flush latency per `sync()`.
- macOS `churn` RSS reflects Apple libmalloc magazine retention under mixed-size churn; on Linux glibc/EPYC the same 200-round workload stays at 312–319 MB RSS.

## Non-Goals

- **Not range-ordered:** hash-indexed only (no prefix or ordered range scans).
- **Dataset fits in RAM:** all live keys and values live in memory.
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
- **Deterministic I/O & crash-edge tests (`tests/io_faults.rs`):** snapshot open/rename failures, poisoned WAL rollover, exhaustive byte-by-byte truncation of WAL frame headers and rollover file headers (plus zero-filled trailing rollover files), spilled `> 32 MiB` single-epoch replay, `chdir` isolation across rollover/snapshot, and 128 KiB small-stack drop of a 6,000-node MVCC chain.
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
