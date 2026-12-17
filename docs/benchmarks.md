# Benchmarks

Benchmarks live in the `ramdb-tools` workspace member (`tools/src/bin/`) and `ramdb-shard` (`sharded/src/bin/`).

All write numbers below measure **batched durable throughput** (one `fdatasync` / `fsync` per epoch or block):
- **`qualify`**: 1,048,576 keys × 128B values across 6 passes of 16 epochs × **65,536 ops/epoch** (1 grow, 4 replace, 1 hot-key = 96 write epochs total), with an online full snapshot after the 3rd replace pass, followed by pass 4 replace, hot-key, reopen, and full verification.
- **`churn`**: 200 epochs of **65,536 mixed-size ops/epoch** (8 writers × 8,192 ops; discrete value sizes `16, 64, 200, 600, 1,400B` + ~19% removes) across 262,144 keys, with 2 continuous committed `Reader` threads and an online full snapshot every 25 epochs (7 snapshots total).
- **`hotread`**: continuous concurrent `Reader` lookups across 262,144 keys (spread keys vs. single hot key).
- **`shard_bench`**: multi-process `ramdb-shard` cluster over TCP loopback with per-block parallel `ApplyBlock` and cross-shard `GetAt`.

## Linux — AMD EPYC 9554 (64c / 128t, Linux 6.18, `/dev/md0` ext4 `fdatasync`)

### `qualify` — glibc vs. `jemalloc`

Direct glibc vs. system `jemalloc` (`LD_PRELOAD=/usr/lib/libjemalloc.so.2`) on `qualify` (1M × 128B, **65,536 ops/epoch**, `WA=16384`):

| Workload | Allocator | Grow / Replace Put | Sync (Grow / Replace) | Throughput (Grow / Replace) | Reopen / Verify | Total | Max RSS |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `qualify` 8w | glibc | 6.85 / 10.56 ms | 6.72 / 6.53 ms | 4.83M / 3.84M/s | 990 / 336 ms | 4.74 s | 373.5 MB |
| `qualify` 8w | jemalloc | 5.38 / 6.69 ms | 6.09 / 6.61 ms | 5.71M / 4.93M/s | 328 / 320 ms | 3.78 s | 418.3 MB |
| `qualify` 32w | glibc | 7.56 / 5.66 ms | 6.11 / 5.70 ms | 4.80M / 5.77M/s | 975 / 336 ms | 3.97 s | 290.8 MB |
| `qualify` 32w | jemalloc | 3.24 / 3.07 ms | 6.26 / 6.75 ms | 6.90M / 6.68M/s | 865 / 309 ms | 3.60 s | 564.4 MB |
| `qualify` 64w | glibc | 8.45 / 4.96 ms | 5.86 / 5.84 ms | 4.58M / 6.07M/s | 987 / 334 ms | 3.91 s | 267.5 MB |
| `qualify` 64w | jemalloc | 3.16 / 3.14 ms | 5.62 / 5.54 ms | 7.46M / 7.55M/s | 866 / 307 ms | 3.48 s | 679.1 MB |
| `qualify` 64w | jemalloc (`narenas:32`) | 3.17 / 3.21 ms | 6.85 / 6.23 ms | 6.54M / 6.94M/s | 893 / 305 ms | 3.55 s | 593.9 MB |

Hot-key overwrite on `qualify` at 64w is ~0.8M ops/s. Disk `fdatasync` floor on this volume is ~4.5 ms.

### `churn` — Mixed-Size Churn with Concurrent Readers & Online Snapshots

200 epochs, 262k keys, **65,536 ops/epoch** (16–1,400B values + removes), 8 writers + 2 committed readers, online full snapshot every 25 epochs, `WA=16384`:

| Allocator | Put p50 | Put p95 | Put max (GC spike) | Sync p50 | Snapshots | Reopen | Total | Max RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| glibc | 15.40 ms | 20.39 ms | 40.77 ms | 7.84 ms | 7/7 ok | 1316 ms | 6.55 s | 318.0 MB |
| jemalloc | 9.81 ms | 12.57 ms | 17.16 ms | 7.21 ms | 7/7 ok | 431 ms | 4.63 s | 391.6 MB |
| jemalloc (`narenas:32,dirty_decay_ms:500,muzzy_decay_ms:0`) | 9.80 ms | 12.12 ms | 15.08 ms | 7.25 ms | 7/7 ok | 1126 ms | 5.01 s | 452.3 MB |

### `hotread` — Concurrent Committed Read Scaling

262,144 keys, concurrent `Reader` threads:

| Reader Threads | Spread Keys | Single Hot Key |
| --- | --- | --- |
| 1 | 5.4–5.7M/s | 49.1–50.8M/s |
| 8 | 37.8–41.0M/s | 22.9–24.7M/s |
| 32 | 154.3–157.0M/s | 22.0–23.0M/s |
| 64 | 295.2–306.6M/s | 22.0–22.3M/s |

### `shard_bench` — Multi-Process Zero-2PC Sharded Cluster

`jemalloc`, TCP loopback, 200k × 128B keys, **20,000 ops/block**, 30 rounds:

| `shardd` Processes | Grow (ops/s, p50 / p95) | Steady Replace (ops/s, p50 / p95 / max) | Cross-Shard `GetAt(2000)` (reads/s, p50 / p95) |
| ---: | --- | --- | --- |
| 1 | 702k/s (26.6 / 30.1 ms) | 793k/s (25.6 / 27.6 / 28.1 ms) | 1.21M/s (1.46 / 1.94 ms) |
| 2 | 978k/s (19.3 / 21.7 ms) | 1.04M/s (19.3 / 20.6 / 21.2 ms) | 2.25M/s (0.80 / 1.03 ms) |
| 4 | 1.02M/s (18.1 / 25.8 ms) | 1.10M/s (18.2 / 21.5 / 22.2 ms) | 3.74M/s (0.51 / 0.73 ms) |
| 8 | 1.10M/s (18.0 / 19.6 ms) | 1.28M/s (15.9 / 17.3 / 18.3 ms) | 4.12M/s (0.48 / 0.54 ms) |

At **50,000 ops/block** (1M × 128B keys), steady replace reaches **1.80M durable ops/s** on 4 shards (`p50 = 27.2 ms`, `max = 31.0 ms`) and **2.12M durable ops/s** on 8 shards (`p50 = 23.9 ms`, `max = 26.1 ms`), and offline `4 -> 8` resharding of 1,000,000 × 128B keys (via `ramdb::SnapshotWriter`, including full read-only `verify_with_config` + item-count + XOR-digest verification) completes in **0.93 s** (**1.07M items/s**).

## macOS — Apple M4 Max (16c, APFS, `full_fsync: false`)

### `qualify` (1,048,576 × 128B, 65,536/epoch)

| Config | Grow (put / sync, ops/s) | Replace (put / sync, ops/s) | Hot Key | Snapshot | Reopen / Verify | Total | Max RSS |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 8w, `WA=0` | 4.93 / 0.68 ms (11.68M/s) | 5.87 / 0.62 ms (10.09M/s) | 1.01M/s | 58.0 ms (144 MiB) | 286 / 129 ms | 2.06 s | 395 MB |
| 8w, `WA=16384` | 5.65 / 0.54 ms (10.59M/s) | 6.51 / 0.44 ms (9.42M/s) | 0.92M/s | 61.4 ms (144 MiB) | 290 / 130 ms | 2.23 s | 409 MB |

### `churn` (200 rounds, 65,536/epoch, 8w + 2r)

| Config | Put p50 | Sync p50 | Snapshots | Total | Max RSS |
| --- | --- | --- | --- | --- | --- |
| 8w + 2r, `WA=0` | 8.50 ms | 1.45 ms | 7/7 ok | 2.60 s | 579–780 MB |
| 8w + 2r, `WA=16384` | 9.33 ms | 0.91 ms | 7/7 ok | 2.69 s | 579–780 MB |

Caveats:
- macOS numbers use `full_fsync: false` (`fsync(2)`). Enabling `F_FULLFSYNC` adds APFS flush latency per `sync()`.
- macOS `churn` RSS reflects Apple libmalloc magazine retention under mixed-size churn; on Linux glibc/EPYC the same 200-round workload stays at 312–319 MB RSS.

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
```
