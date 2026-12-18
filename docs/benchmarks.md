# Benchmarks

Benchmarks live in the `ramdb-tools` workspace member (`tools/src/bin/`), `ramdb-shard` (`sharded/src/bin/`), and `ramdb-tx` (`tx/src/bin/`). See [docs/religion.md](religion.md#4-benchmark-aged-workloads-not-fresh-heaps) for our aged-churn benchmarking principles and [docs/architecture.md](architecture.md#shared-mmap-segment-pool--memory-behavior-srcarenars) for the built-in 64 KiB `mmap` segment pool.

Measured with Rust 1.96.0 on the default system allocator (with the built-in 64 KiB `SegmentPool` and zero-copy `ramdb-shard` wire framing) unless noted.

All write numbers below measure **batched durable throughput** (one `fdatasync` / `fsync` per epoch or block):
- **`qualify`**: 1,048,576 keys × 128 B values across 6 passes of 16 epochs × **65,536 ops/epoch** (1 grow, 4 replace, 1 hot-key = 96 write epochs total), with an online full snapshot after the 3rd replace pass, followed by pass 4 replace, hot-key, reopen, and full verification.
- **`churn`**: 200 epochs of **65,536 mixed-size ops/epoch** (8 writers × 8,192 ops; discrete value sizes `16, 64, 200, 600, 1,400 B` + ~19% removes) across 262,144 keys, with 2 continuous committed `Reader` threads and an online full snapshot every 25 epochs (7 snapshots total).
- **`hotread`**: continuous concurrent `Reader` lookups across 262,144 keys (spread keys vs. single hot key).
- **`shard_bench`**: multi-process `ramdb-shard` cluster over TCP loopback with per-block parallel `ApplyBlock` and cross-shard `GetAt`.
- **`tx_bench`**: `ramdb-tx` strictly serializable OCC transactions (`rw-disjoint` 2-account transfers across 10k accounts, `rw-hot-64` contended transfers across 64 accounts, `mixed-80-20`, and `ro-4key` zero-fsync reads) in fused local mode and 4-shard disaggregated mode (sync `async_epochs=0` vs pipelined `async_epochs=64`).

## Linux — AMD EPYC 9554 (64c / 128t, Linux 6.18, `/dev/md0` ext4 `fdatasync`)

### `qualify` — Default `glibc` (with `jemalloc` Reference)

Because live KV records and `> 32 B` MVCC history up to 32 KiB live in `ramdb`'s `mmap`-backed 64 KiB `SegmentPool`, default Linux `glibc` now matches or beats `jemalloc` (`LD_PRELOAD=/usr/lib/libjemalloc.so.2`) while using **37% less RSS** (`qualify`, 1M × 128 B, **65,536 ops/epoch**, `WA=16384`):

| Workload | Allocator | Grow / Replace Put | Sync (Grow / Replace) | Throughput (Grow / Replace) | Reopen / Verify | Total | Max RSS |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `qualify` 8w | glibc (default) | 6.47 / 9.46 ms | 6.08 / 6.90 ms | 5.22M / 4.01M/s | 322 / 367 ms | 3.92 s | 449.6 MB |
| `qualify` 32w | glibc (default) | 3.53 / 3.80 ms | 5.80 / 6.39 ms | 7.03M / 6.43M/s | 310 / 362 ms | 3.15 s | 434.3 MB |
| `qualify` 64w | glibc (default) | 3.25 / 3.39 ms | 6.06 / 6.56 ms | **7.04M / 6.58M/s** | 318 / 360 ms | 3.54 s | **424.2 MB** |
| `qualify` 64w | jemalloc (ref) | 3.37 / 3.57 ms | 6.15 / 6.51 ms | 6.88M / 6.50M/s | 332 / 349 ms | 3.05 s | 671.6 MB |

Hot-key overwrite on `qualify` is `0.58–0.80M ops/s`. Disk `fdatasync` floor on this volume is ~5–6 ms.

### `churn` — Mixed-Size Churn with Concurrent Readers & Online Snapshots

200 epochs, 262k keys, **65,536 ops/epoch** (`16–1,400 B` values + removes), 8 writers + 2 committed readers, online full snapshot every 25 epochs, `WA=16384`:

| Allocator | Put p50 | Put p95 | Put max | Sync p50 | Snapshots | Reopen | Total | Max RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| glibc (default) | 12.66 ms | 15.69 ms | 17.13 ms | 7.68 ms | 7/7 ok | 448 ms | 5.05 s | **576.0 MB** |
| jemalloc (ref) | 12.58 ms | 14.53 ms | 16.31 ms | 7.55 ms | 7/7 ok | 471 ms | 5.01 s | 650.2 MB |

### `hotread` — Concurrent Committed Read Scaling

262,144 keys, concurrent `Reader` threads (default `glibc`):

| Reader Threads | Spread Keys | Single Hot Key |
| ---: | --- | --- |
| 1 | 4.41M/s | 42.42M/s |
| 8 | 27.37M/s | 21.96M/s |
| 32 | 110.40M/s | 15.12M/s |
| 64 | **223.86M/s** | 14.36M/s |

### `shard_bench` — Multi-Process Zero-2PC Sharded Cluster

TCP loopback, 200k × 128 B keys, **20,000 ops/block**, 30 rounds, default `glibc` (zero-copy borrowed wire framing and streaming `GetAt` encoding):

| `shardd` Processes | Grow (ops/s, p50 / p95) | Steady Replace (ops/s, p50 / p95 / max) | Cross-Shard `GetAt(2000)` (reads/s, p50 / p95) |
| ---: | --- | --- | --- |
| 1 | 733k/s (19.0 / 24.2 ms) | 1.03M/s (19.5 / 22.5 / 23.4 ms) | 1.59M/s (1.16 / 1.47 ms) |
| 2 | 863k/s (15.3 / 19.0 ms) | 1.37M/s (15.0 / 15.9 / 16.3 ms) | 2.93M/s (0.67 / 0.76 ms) |
| 4 | 938k/s (13.2 / 17.0 ms) | 1.48M/s (12.5 / 16.7 / 16.9 ms) | 4.33M/s (0.45 / 0.59 ms) |
| 8 | 945k/s (14.5 / 15.7 ms) | **1.57M/s** (13.5 / 14.8 / 15.0 ms) | **5.16M/s** (0.38 / 0.52 ms) |

At **50,000 ops/block** (1M × 128 B keys, default `glibc`), steady replace reaches **2.43M durable ops/s** on 4 shards (`p50 = 20.9 ms`, `max = 27.2 ms`) and **2.74M durable ops/s** on 8 shards (`p50 = 18.0 ms`, `max = 22.5 ms`; `jemalloc` reference: `2.55M/s`, `p50 = 19.5 ms`), with cross-shard `GetAt(2000)` at **4.71M reads/s** (`p50 = 0.41 ms`). Offline `4 -> 8` resharding of 1,000,000 × 128 B keys (via `ramdb::SnapshotWriter`, including full read-only `verify_with_config` + item-count + XOR-digest verification) completes in **1.05 s** (**0.95M items/s**).

### `tx_bench` — Strictly Serializable Transactions (`ramdb-tx`)

5 s per workload, 10,000 accounts, `/dev/md0` ext4 `fdatasync`. In single-host 4-shard mode, all 5 WALs (1 TC WAL + 4 shard WALs) share `/dev/md0`; pipelined async shipping (`async_epochs=64`) overlaps TC and shard `fdatasync` calls to deliver +62–75% write throughput and -35–46% p50 latency over sync (`async_epochs=0`):

| Mode | Threads | `rw-disjoint` (tx/s, p50 / p99) | `rw-hot-64` (tx/s, p50 / p99) | `mixed-80-20` (tx/s, p50 / p99) | `ro-4key` (tx/s, p50 / p99) |
| --- | ---: | --- | --- | --- | --- |
| Local (fused) | 32 | 3,364 (9.1 / 12.7 ms) | 2,995 (8.9 / 43.4 ms) | 18,941 (7 µs / 9.3 ms) | **3.97M** (7 / 11 µs) |
| 4-shard sync (`0`) | 32 | 1,130 (26.2 / 52.3 ms) | 760 (31.5 / 375 ms) | 5,715 (103 µs / 35.1 ms) | 565k (53 / 107 µs) |
| 4-shard async (`64`) | 32 | **1,826** (16.9 / 28.4 ms) | **1,247** (17.1 / 104 ms) | **7,601** (107 µs / 24.0 ms) | 560k (54 / 108 µs) |
| 4-shard sync (`0`) | 64 | 2,051 (29.5 / 65.7 ms) | 1,101 (25.6 / 55.4 ms) | 12,457 (126 µs / 29.2 ms) | 623k (92 / 254 µs) |
| 4-shard async (`64`) | 64 | **3,579** (17.1 / 38.1 ms) | **1,354** (21.0 / 418 ms) | **16,861** (106 µs / 25.1 ms) | **665k** (87 / 234 µs) |

## macOS — Apple M4 Max (16c, APFS, `full_fsync: false`)

### `qualify` (1,048,576 × 128 B, 65,536/epoch)

| Config | Grow (put / sync, ops/s) | Replace (put / sync, ops/s) | Hot Key | Snapshot | Reopen / Verify | Total | Max RSS |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 8w, `WA=0` | 5.05 / 0.86 ms (11.07M/s) | 5.63 / 0.86 ms (10.09M/s) | 0.98M/s | 68.5 ms (144 MiB) | 88 / 131 ms | 1.88 s | 557.5 MB |
| 8w, `WA=16384` | 5.47 / 0.92 ms (10.26M/s) | 6.16 / 0.76 ms (9.47M/s) | 0.86M/s | 75.6 ms (144 MiB) | 95 / 133 ms | 2.09 s | 549.1 MB |

### `churn` (200 rounds, 65,536/epoch, 8w + 2r)

| Config | Put p50 | Put max | Sync p50 | Snapshots | Reopen | Total | Max RSS |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 8w + 2r, `WA=0` | 8.20 ms | 18.28 ms | 1.47 ms | 7/7 ok | 127 ms | 2.31 s | 892.8 MB |
| 8w + 2r, `WA=16384` | 8.73 ms | 10.68 ms | 0.91 ms | 7/7 ok | 135 ms | 2.30 s | 887.7 MB |

### `tx_bench` (16 threads, 3 s, 10,000 accounts, `full_fsync: false`)

| Mode | `rw-disjoint` (tx/s, p50) | `rw-hot-64` (tx/s, p50) | `mixed-80-20` (tx/s, p50) | `ro-4key` (tx/s, p50) |
| --- | --- | --- | --- | --- |
| Local (fused) | 187.2k (81 µs) | 162.9k (95 µs) | 799.8k (< 1 µs) | 2.21M (4 µs) |
| 4-shard sync (`0`) | 34.3k (454 µs) | 37.5k (418 µs) | 41.3k (292 µs) | 40.9k (385 µs) |
| 4-shard async (`64`) | 37.4k (413 µs) | **67.4k** (233 µs) | 39.2k (318 µs) | 39.8k (389 µs) |

Caveats:
- macOS numbers use `full_fsync: false` (`fsync(2)`). Enabling `F_FULLFSYNC` adds APFS flush latency per `sync()`.
- On macOS, `SegmentPool` releases excess segments via `MADV_FREE`, which marks pages lazily reclaimable under OS memory pressure without immediately deducting them from `ru_maxrss` (unlike Linux `MADV_DONTNEED`, where the same 200-round `churn` run stays at `576 MB` RSS).

## Reproducing

`qualify`, `churn`, and `hotread` require a fresh directory path (remove `/tmp/ramdb-*` before re-running):

```bash
# qualify: NEW_DIR 0|16384 [WORKERS] (default 8)
cargo run --release -p ramdb-tools --bin qualify -- /tmp/ramdb-qualify 16384 8

# churn: NEW_DIR 0|16384 ROUNDS
cargo run --release -p ramdb-tools --bin churn -- /tmp/ramdb-churn 16384 200

# hotread: NEW_DIR [SECONDS_PER_STEP]
cargo run --release -p ramdb-tools --bin hotread -- /tmp/ramdb-hotread 2

# shard_bench: NEW_DIR SHARDS TOTAL_KEYS BATCH_OPS ROUNDS VAL_BYTES [RESHARD_TO]
cargo build --release -p ramdb-shard --bins
cargo run --release -p ramdb-shard --bin shard_bench -- /tmp/ramdb-shard-bench 4 200000 20000 30 128 8

# tx_bench: --mode local|sharded [--shards N] [--async-epochs N] [--threads N] [--secs N] [--dir NEW_DIR]
cargo run --release -p ramdb-tx --bin tx_bench -- --mode local --threads 32 --secs 5
cargo run --release -p ramdb-tx --bin tx_bench -- --mode sharded --shards 4 --async-epochs 64 --threads 32 --secs 5
```
