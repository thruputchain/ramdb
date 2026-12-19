# RamDB Benchmarks

Benchmarks live in `crates/ramdb-tools/src/bin/`, `crates/ramdb-shard/src/bin/`, and `crates/ramdb-tx/src/bin/`. See [docs/religion.md](religion.md#4-benchmark-aged-workloads-not-fresh-heaps) for our aged-churn benchmarking principles and [docs/architecture.md](architecture.md#shared-mmap-segment-pool--memory-behavior-cratesramdbsrcarenars) for the built-in 64 KiB `mmap` segment pool.

Measured with Rust 1.96.0 on the default system allocator (with the built-in 64 KiB `SegmentPool` and zero-copy `ramdb-shard` wire framing) unless noted.

All write numbers below measure **batched durable throughput** (one `fdatasync` / `fsync` per epoch or block):
- **`qualify`**: 1,048,576 keys × 128 B values across 6 passes of 16 epochs × **65,536 ops/epoch** (1 grow, 4 replace, 1 hot-key = 96 write epochs total), with an online full snapshot after the 3rd replace pass, followed by pass 4 replace, hot-key, reopen, and full verification.
- **`churn`**: 200 epochs of **65,536 mixed-size ops/epoch** (8 writers × 8,192 ops; discrete value sizes `16, 64, 200, 600, 1,400 B` + ~19% removes) across 262,144 keys, with 2 continuous committed `Reader` threads and an online full snapshot every 25 epochs (7 snapshots total).
- **`hotread`**: continuous concurrent `Reader` lookups across 262,144 keys (spread keys vs. single hot key).
- **`shard_bench`**: multi-process `ramdb-shard` cluster over TCP loopback with per-block parallel `ApplyBlock` and cross-shard `GetAt`.
- **`tx_bench`**: `ramdb-tx` strictly serializable OCC transactions (`rw-disjoint` 2-account transfers across 10k accounts, `rw-hot-64` contended transfers across 64 accounts, `mixed-80-20`, and `ro-4key` zero-fsync reads) in fused local mode and 4-shard disaggregated mode (sync `async_epochs=0` vs pipelined `async_epochs=64`).
- **`storage_probe`**: flush cost, write bandwidth and a RamDB epoch sweep on one directory. It prints the inputs of the [performance model](#storage-and-the-performance-model).

## Storage and the performance model

A durable commit has two parts: CPU work to apply and encode the writes, and a sync that makes the WAL durable. The CPU part costs about the same on every disk. The sync part depends on the storage under the WAL. It is the main reason the same build commits small transactions 27× faster on one disk than on another disk of the same host.

### The model

```text
epoch time ≈ put (CPU) + sync
transfer   = WAL bytes per commit ÷ write bandwidth
tail       = WAL bytes not yet submitted for writeback when sync() starts ÷ write bandwidth
sync       ≈ flush cost + max(transfer − put, tail)     Linux, early writeback on
sync       ≈ flush cost + transfer                      early writeback off (default), or not Linux
```

- **Flush cost** is the time of one `fdatasync` after a small append. The device sets it: a drive with power-loss protection (PLP) can acknowledge a flush from its protected cache, and a drive without PLP must first write its cache to flash.
- **Write bandwidth** is the sustained rate at which the device takes new data.
- **Early writeback.** The WAL thread writes chunks during the put phase (`Config::wal_write_ahead_bytes`; with 0, heads still seal 256 KiB chunks). On Linux, with `Config::wal_writeback_bytes` set (default 0, off), once that many of those bytes are pending, a separate thread calls `sync_file_range(SYNC_FILE_RANGE_WRITE)`, so the device starts the transfer while the puts run without the call holding up the WAL thread. The sync then pays the flush, the tail and any transfer the put phase was too short to cover. Durability still comes from `fdatasync` alone.
- Without early writeback the bytes wait in the page cache, and the whole transfer happens inside `fdatasync`. The two terms add. Write-ahead alone hides syscall and copy cost, not device transfer.
- The overlap formula is an estimate. The device may not reach full bandwidth while the CPU puts, and the tail includes the commit frame and the last partial page.
- **Break-even commit size** = flush cost × bandwidth. At this size the two terms are equal.
- **Storage class.** Let r = WAL bytes per commit ÷ break-even. If r < 0.25, the workload is *flush-bound*: a sync costs about one flush, whatever the commit size. If r > 4, it is *bandwidth-bound*: sync time grows with the bytes. Between these, it is *mixed*.

What each benchmark stresses:

| Benchmark | WAL bytes per commit | Stresses |
| --- | --- | --- |
| `tx_bench` | ~1 KB per batch of ~16 transactions (assumed; the probe's `class_tx_batch` uses this size) | Flush cost. In 4-shard mode, 5 WALs (1 transaction-coordinator (TC) WAL + 4 shard WALs) flush on one device at the same time. |
| `qualify` | 9.4 MB per epoch | Flush cost and bandwidth. The online snapshot (151 MB) is bandwidth. |
| `churn` | 25.3 MB per epoch | Bandwidth. |
| Reopen, verify, `hotread`, read-only `tx_bench` | none | CPU and memory. The same on every disk. |

tmpfs has no device. `fdatasync` returns at once, and the probe's "bandwidth" is the memory-copy rate of `write(2)`. Write-ahead copies most bytes during the put phase, so sync copies only the tail. Early writeback has nothing to do there. The model and the classes do not apply to tmpfs. On Linux tmpfs and ramfs, the probe prints `NA` for the break-even size, the classes and the predicted syncs. Use tmpfs to see the CPU ceiling.

### Measure your disk

`storage_probe NEW_DIR` measures the model inputs with the syscalls RamDB uses: `writev`, then `fdatasync` on Linux, or `fsync(2)` on macOS (`F_FULLFSYNC` with `--full-fsync`). RamDB's default `Config` uses `F_FULLFSYNC` on macOS; pass `--full-fsync` to measure that. The benchmarks and the probe default use `fsync(2)`. Point `NEW_DIR` at the volume that will hold the WAL. The probe creates `NEW_DIR`, writes about 2 GiB in it, and removes it at the end. A run takes 4–15 s on the disks below. `--quick` uses fewer samples and smaller sizes.

1. **Flush cost:** append 4 KiB, then sync, 2,000 times. Each append grows the file, as RamDB's WAL appends do (no preallocation), so each sync also commits a size change.
2. **Write + sync:** 64 KiB, 1 MiB, 8 MiB and 32 MiB, each written and then synced.
3. **Sustained bandwidth:** 2 GiB in 1 MiB writes, one sync at the end. The data is random but repeats every 1 MiB, so storage that deduplicates or compresses shows a bandwidth that is too high.
4. **Concurrent flush:** 5 files, one thread each, 4 KiB append + sync. This models 4-shard `ramdb-tx` on one device.
5. **Epoch sweep:** a real `Database` commits 5 epochs at each size. It uses the default `Config`, except that `full_fsync` follows `--full-fsync`, `wal_writeback_bytes` follows `--writeback-bytes` (default 0) and sync statistics are on. The probe prints the measured sync next to the model's estimate, computed per epoch from its put time and the bytes it submitted for writeback, and `wal_writeback_bytes`.

The probe prints one `key=value` line per metric on stdout, including the break-even size and the class of the three reference workloads. A human summary goes to stderr.

### Three mounts on one host

Same build and host as the Linux tables below (AMD EPYC 9554, Linux 6.18, ext4 on both block devices), 2026-12-18:

| Mount | Device | Flush p50 / p99 | Bandwidth | Break-even | 5-file flush p50 / p99 | Class: `tx_bench` / `qualify` / `churn` |
| --- | --- | --- | --- | --- | --- | --- |
| `md0` | 2× Samsung 990 PRO 4 TB, RAID0, no PLP | 5.57 / 6.90 ms | 4,033 MB/s | 22.4 MB | 9.80 / 17.0 ms | flush-bound / mixed / mixed |
| PLP NVMe | Micron 7450 PRO 480 GB, PLP | 81 / 113 µs | 559 MB/s | 45 KB | 159 / 440 µs | flush-bound / bandwidth-bound / bandwidth-bound |
| tmpfs | RAM | 2.4 / 5.2 µs | 3,475 MB/s (memory copy) | — | 2.4 / 5.7 µs | — |

`md0` has a slow flush and high bandwidth. The PLP NVMe has a fast flush and modest bandwidth. Their break-even sizes differ by 500×.

Epoch sweep, sync time per commit, measured / estimated, with early writeback on (`--writeback-bytes 1048576`) and off (default):

| Mount | Writeback | 64 KiB | 1 MiB | 8 MiB | 32 MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| `md0` | on | 6.92 / 5.33 ms | 6.41 / 5.56 ms | 6.18 / 5.55 ms | 7.03 / 5.53 ms |
| `md0` | off | 5.94 / 5.58 ms | 6.62 / 5.83 ms | 8.17 / 7.65 ms | 16.0 / 13.9 ms |
| PLP NVMe | on | 0.24 / 0.22 ms | 0.91 / 2.24 ms | 1.57 / 2.20 ms | 1.17 / 2.02 ms |
| PLP NVMe | off | 0.27 / 0.20 ms | 0.83 / 1.96 ms | 13.9 / 15.1 ms | 48.8 / 60.1 ms |
| tmpfs | on | 0.07 ms | 0.30 ms | 0.56 ms | 0.52 ms |

The "on" rows come from a later probe run (`md0`: 5.31 ms flush, 4,206 MB/s; PLP NVMe: 81 µs, 485 MB/s). At 8 MiB and 32 MiB the puts take 30–128 ms, long enough to submit almost every byte before `sync()`. The PLP NVMe sync drops from 14–49 ms to about 1.5 ms, and `md0` syncs at the flush cost plus 1–2 ms. In this run the 64 KiB and 1 MiB commits submitted nothing for writeback: their pending bytes stayed below the 1 MiB threshold. Below threshold the estimate is flush + transfer, and the PLP NVMe at 1 MiB shows it can over-predict when the kernel overlaps part of the transfer by itself. The model is a first-order estimate: read it to within a millisecond or so, not as a precise prediction.

### Workloads across the three mounts

These tables were measured before early writeback, which is the same as `wal_writeback_bytes = 0`. For the change with writeback on, see [Early writeback](#early-writeback). Each benchmark ran 3 times on each mount, with runs interleaved across mounts. Cells show the median of 3 runs (min–max). No run had more than 1.1 co-tenant cores.

`qualify` (64 workers, `WA=16384`: 16 KiB write-ahead, `Config::wal_write_ahead_bytes`; 9.4 MB WAL per epoch):

| Mount | Grow | Replace | Grow sync p50 | Replace sync p50 | Predicted sync | Snapshot | Total |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `md0` | 6.88M/s (6.39–7.36) | 7.10M/s (6.51–7.23) | 5.43 ms (5.29–6.88) | 5.35 ms (5.31–6.58) | 7.9 ms | 184 ms | 3.03 s |
| PLP NVMe | 1.80M/s (1.61–4.08) | 2.94M/s (2.43–3.95) | 29.1 ms (12.5–36.1) | 17.0 ms (12.4–22.3) | 17.0 ms | 411 ms | 4.63 s |
| tmpfs | 13.30M/s (13.16–13.32) | 13.79M/s (13.46–13.83) | 1.47 ms (1.41–1.51) | 1.21 ms (1.17–1.23) | — | 195 ms | 2.55 s |

On `md0`, `qualify` is mixed: the 5.6 ms flush is the larger term, and 4 GB/s moves an epoch in about 2.3 ms. On the PLP NVMe it is bandwidth-bound: 9.4 MB at 559 MB/s takes about 17 ms. Throughput drops to less than half, and the snapshot takes twice as long. Here the disk with the slow flush wins. The PLP NVMe sync also moves from run to run (12–43 ms per epoch) on a quiet host, so read the range. On `md0` the measured sync is close to the flush cost alone, and the model over-predicts by about 50%. Treat the sum as an upper estimate there.

`churn` (8 writers + 2 readers, 200 epochs, `WA=16384`, 25.3 MB WAL per epoch):

| Mount | Put p50 | Put p95 | Sync p50 | Sync p95 | Predicted sync | Total |
| --- | --- | --- | --- | --- | --- | --- |
| `md0` | 12.88 ms (12.68–13.00) | 14.86 ms (14.78–15.05) | 7.76 ms (7.51–7.85) | 10.40 ms (9.40–11.13) | 11.8 ms | 5.14 s (5.04–5.16) |
| PLP NVMe | 13.28 ms (13.28–13.36) | 14.14 ms (14.00–14.43) | 41.70 ms (37.35–41.84) | 52.33 ms (48.74–57.41) | 45.4 ms | 12.90 s (12.17–13.11) |
| tmpfs | 13.40 ms (13.36–13.62) | 16.01 ms (15.95–16.25) | 0.31 ms (0.30–0.33) | 0.41 ms (0.40–0.46) | — | 3.65 s (3.65–3.67) |

Put is CPU work and costs the same on all three mounts. Sync makes the difference: the PLP NVMe is bandwidth-bound, and a full run takes 2.5× as long as on `md0`.

`tx_bench` (32 threads, 5 s, 10,000 accounts), tx/s (p50 latency):

| Mode | Workload | `md0` | PLP NVMe | tmpfs |
| --- | --- | --- | --- | --- |
| Local (fused) | `rw-disjoint` | 3,698 (8.7 ms) | 100,421 (315 µs) | 161,802 (195 µs) |
| Local (fused) | `rw-hot-64` | 2,729 (9.4 ms) | 72,769 (303 µs) | 105,374 (205 µs) |
| 4-shard sync (`0`) | `rw-disjoint` | 1,172 (26.4 ms) | 40,049 (786 µs) | 65,014 (472 µs) |
| 4-shard sync (`0`) | `rw-hot-64` | 1,020 (26.3 ms) | 29,335 (748 µs) | 47,061 (461 µs) |
| 4-shard async (`64`) | `rw-disjoint` | 1,857 (16.8 ms) | 54,461 (572 µs) | 74,425 (421 µs) |
| 4-shard async (`64`) | `rw-hot-64` | 1,175 (21.2 ms) | 32,940 (683 µs) | 55,148 (384 µs) |

The spread was under 20% of the median for every row except local `rw-disjoint` on tmpfs (126,750–187,193 tx/s) and 4-shard async `rw-hot-64` on `md0` (1,005–1,275 tx/s). A commit of about 1 KB (assumed typical size) is far below break-even on both block devices, so flush cost sets the rate. The PLP NVMe runs local `rw-disjoint` 27× faster than `md0`. In 4-shard mode, 5 WALs share one device: on `md0` the 5-file flush p50 is 9.8 ms, against 5.6 ms for one file. Pipelined shipping (`tx_bench --async-epochs 64`, which sets `ShardedTxConfig::max_inflight_epochs`) overlaps TC and shard flushes. It adds 58% to `rw-disjoint` on `md0`, 36% on the PLP NVMe and 14% on tmpfs.

### Early writeback

The first table measured the earlier version, which called `sync_file_range` on the WAL thread. The [block benchmarks](#block-commits-beside-snapshots) below measured the current version, which calls it from its own thread.

Off (`wal_writeback_bytes = 0`, the default) → on (1 MiB), same build and host, 2026-12-18. Each cell is the median of 5 runs (6 for `qualify` on the PLP NVMe), off and on interleaved. Epoch = put + sync. These runs did not apply the co-tenant CPU filter from [Noise](#noise). The host load average was 2–9 on 128 threads, including the benchmark itself, and an earlier set of runs taken during heavy compile load on the host is not used.

| Benchmark | Mount | Epoch p50 | Epoch p95 | Epoch p99 | Put p50 | Total |
| --- | --- | --- | --- | --- | --- | --- |
| `qualify` WA=16384 | `md0` | 8.8 → 9.3 ms | 84.4 → 82.2 ms | 86.3 → 83.3 ms | 3.4 → 3.4 ms | 3.02 → 3.00 s |
| `qualify` WA=16384 | PLP NVMe | 23.5 → 20.3 ms | 100.5 → 79.0 ms | 105.6 → 80.6 ms | 3.5 → 3.6 ms | 4.68 → 4.11 s |
| `qualify` WA=16384 | tmpfs | 4.9 → 4.9 ms | 77.1 → 77.1 ms | 78.1 → 78.5 ms | 3.5 → 3.5 ms | 2.58 → 2.58 s |
| `qualify` WA=0 | `md0` | 11.0 → 10.8 ms | 82.5 → 80.8 ms | 83.6 → 82.0 ms | 3.1 → 3.1 ms | 3.14 → 3.13 s |
| `qualify` WA=0 | PLP NVMe | 25.1 → 24.7 ms | 96.5 → 78.0 ms | 97.9 → 79.4 ms | 3.3 → 3.6 ms | 4.71 → 4.43 s |
| `qualify` WA=0 | tmpfs | 7.7 → 7.6 ms | 76.8 → 77.4 ms | 78.6 → 78.9 ms | 3.2 → 3.1 ms | 2.83 → 2.82 s |
| `churn` WA=16384 | `md0` | 20.5 → 17.8 ms | 25.7 → 22.7 ms | 29.5 → 27.2 ms | 13.0 → 13.0 ms | 5.05 → 4.51 s |
| `churn` WA=16384 | PLP NVMe | 55.5 → 43.3 ms | 63.9 → 58.5 ms | 198.3 → 187.9 ms | 13.3 → 13.2 ms | 12.83 → 10.69 s |
| `churn` WA=16384 | tmpfs | 13.8 → 13.7 ms | 16.9 → 16.4 ms | 18.0 → 17.7 ms | 13.4 → 13.3 ms | 3.62 → 3.61 s |
| `churn` WA=0 | `md0` | 23.4 → 23.2 ms | 27.6 → 26.5 ms | 30.3 → 28.8 ms | 12.9 → 12.9 ms | 5.62 → 5.42 s |
| `churn` WA=0 | PLP NVMe | 58.3 → 50.2 ms | 73.8 → 60.5 ms | 198.8 → 206.9 ms | 13.1 → 13.1 ms | 13.65 → 11.76 s |
| `churn` WA=0 | tmpfs | 17.3 → 17.7 ms | 19.5 → 19.4 ms | 21.1 → 21.1 ms | 12.9 → 12.8 ms | 4.33 → 4.33 s |

- The bandwidth-bound PLP NVMe gains most: `churn` finishes 14–17% sooner, and `qualify` epoch p95 drops by about a fifth. `md0` gains 4–11% on `churn`. `qualify` on `md0` is flush-bound enough that the change stays within run-to-run noise (epoch p50 8.7–9.9 ms off, 8.4–9.4 ms on).
- tmpfs does not change, as expected.
- Put p50 moves by 8% or less. Every change is inside the run-to-run range.
- The `churn` p99 (about 190–210 ms on the PLP NVMe) comes from the epochs that run beside an online snapshot. Writeback does not change their median. The worst single epoch of all 1,000 (5 runs × 200) was 24–60 ms higher with writeback on.
- `tx_bench` makes no writeback call: a batch of about 1 KB never reaches 1 MiB. Its off/on differences were run-to-run noise in both directions.
- **Why it is off by default.** See [block commits beside snapshots](#block-commits-beside-snapshots): on the PLP NVMe, the slowest blocks that commit beside a full snapshot are still a little slower with writeback on.

#### Block commits beside snapshots

hogd commits one block per epoch and calls `sync_and_snapshot()` when `snapshot_recommended()` says so, so a full snapshot writes beside many blocks. Off → on (1 MiB), with `sync_file_range` on its own thread. Same build and host, 2026-12-19, off and on interleaved, 3 runs each, every run under 2 co-tenant cores. Each cell is the median of the 3 runs, with the range. Block = apply (or put) + sync.

| Benchmark | Mount | Block p50 | Block p99 | Block max |
| --- | --- | --- | --- | --- |
| hogd `hog_db_bench`, Rust engine, 1M payments × 100 blocks | PLP NVMe | 231 → 151 ms | 356 (353–360) → 381 (379–392) ms | 371 (356–443) → 395 (388–409) ms |
| same | `md0` | 68 → 60 ms | 104 → 74 ms | 124 → 86 ms |
| hogd `hog_db_bench`, 100k payments × 300 blocks | PLP NVMe | 23.4 → 15.0 ms | 40.3 → 32.9 ms | 52.2 → 41.8 ms |
| same | `md0` | 15.4 → 13.7 ms | 20.7 → 16.9 ms | 23.5 → 22.0 ms |
| 8M accounts, 18 MB WAL per block, 600 blocks | PLP NVMe | 47 → 28 ms | 386 (382–427) → 413 (392–523) ms | 673 (656–814) → 693 (688–741) ms |
| same | `md0` | 29 → 25 ms | 92 → 97 ms | 107 → 107 ms |
| 8M accounts, 2.3 MB WAL per block, 600 blocks | PLP NVMe | 5.5 → 4.6 ms | 239 (114–241) → 254 (246–272) ms | 299 (275–642) → 309 (288–327) ms |
| same | `md0` | 8.6 → 7.6 ms | 16.2 → 15.8 ms | 48.2 → 39.2 ms |

- The median block drops on both disks, by up to 40% on the PLP NVMe.
- On `md0` the tail is the same or better.
- On the PLP NVMe the p99 of the 1M-payment and 2.3 MB-per-block runs is 6–7% higher, above every off run. The slow blocks are the ones beside a snapshot. A likely cause, not measured: the commit's `fdatasync` waits on WAL pages that writeback queued behind the snapshot's I/O.
- With the earlier version, where the WAL thread made the call, the same 18 MB-per-block run had a p99 of 587–652 ms and a max up to 918 ms: the WAL thread waited inside `sync_file_range` for up to 510 ms while the snapshot filled the queue.
- In the same runs, `qualify` and `churn` were the same or better on all three mounts, as in the first table.

### Tuning for your disk

- Run `storage_probe` on the WAL volume. Compare your WAL bytes per commit with the break-even size.
- **Flush-bound** (small commits, most often on drives without PLP): a sync costs about one flush, whatever the size. Put more work in each commit. Batch client writes and acknowledge them after one sync (see [group_commit.rs](../crates/ramdb/examples/group_commit.rs)), or use larger epochs. Both raise commit latency, because each write waits for the rest of its batch. On `md0`, a 64 KiB commit syncs in 5.9 ms and an 8 MiB commit in 8.2 ms.
- **Bandwidth-bound** (large commits on a drive with modest bandwidth): sync time grows with the bytes, and larger epochs do not help per byte. Watch the WAL bytes per operation (value size and record overhead) and the snapshot size, because snapshots also write at the device bandwidth. On Linux, early writeback overlaps the transfer with the put phase: with puts as long as the transfer, the sync drops to about one flush plus the tail. Write-ahead alone does not shorten the device transfer. Shards on separate devices each get their own bandwidth.
- **Try early writeback** (`Config::wal_writeback_bytes = 1 << 20`) for large commits on Linux, and compare the epoch tail with it off. Measure with snapshots running if your application takes them. On a bandwidth-bound device the median epoch can drop while the slowest epochs get slower.
- **Several WALs on one device** share its flushes. Sharded `ramdb-tx` on one host pays this cost. Pipelined async mode (`ShardedTxConfig::max_inflight_epochs > 0`) overlaps the TC and shard flushes. It helps most when the flush cost is high. It is opt-in and has operational requirements, such as single-TC exclusivity and shard ring sizing: see [the `ramdb-tx` contract](../crates/ramdb-tx/README.md#concurrency--durability-contract) before you turn it on.
- **tmpfs** shows the CPU ceiling. It is not durable. Use it to separate CPU cost from storage cost, not to hold production data.

### Noise

Host noise can look like a storage effect. The numbers above follow these rules. Follow them when you repeat the measurements:

- Each benchmark runs 3 times per mount, interleaved across mounts to spread host drift. Tables show the median and the range.
- Record co-tenant CPU for each run: the host busy CPU (user + nice + system + steal) from `/proc/stat` minus the benchmark's own CPU, over the run. Interrupt time is left out, because sharded `tx_bench` causes loopback softirq work that would read as co-tenant load. Runs with more than 2 co-tenant cores on average are not used.
- Co-tenant CPU does not catch device-level variation. The PLP NVMe `qualify` sync moved between 12 and 43 ms per epoch from run to run with no other CPU or I/O load. Look at the range, not only the median.

## Linux — AMD EPYC 9554 (64c / 128t, Linux 6.18, `/dev/md0` ext4 `fdatasync`)

### `qualify` — Default `glibc` (with `jemalloc` Reference)

Because live KV records and `> 32 B` MVCC history up to 32 KiB live in `ramdb`'s `mmap`-backed 64 KiB `SegmentPool`, default Linux `glibc` now matches or beats `jemalloc` (`LD_PRELOAD=/usr/lib/libjemalloc.so.2`) while using **37% less RSS** (`qualify`, 1M × 128 B, **65,536 ops/epoch**, `WA=16384`):

| Workload | Allocator | Grow / Replace Put | Sync (Grow / Replace) | Throughput (Grow / Replace) | Reopen / Verify | Total | Max RSS |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `qualify` 8w | glibc (default) | 6.47 / 9.46 ms | 6.08 / 6.90 ms | 5.22M / 4.01M/s | 322 / 367 ms | 3.92 s | 449.6 MB |
| `qualify` 32w | glibc (default) | 3.53 / 3.80 ms | 5.80 / 6.39 ms | 7.03M / 6.43M/s | 310 / 362 ms | 3.15 s | 434.3 MB |
| `qualify` 64w | glibc (default) | 3.25 / 3.39 ms | 6.06 / 6.56 ms | **7.04M / 6.58M/s** | 318 / 360 ms | 3.54 s | **424.2 MB** |
| `qualify` 64w | jemalloc (ref) | 3.37 / 3.57 ms | 6.15 / 6.51 ms | 6.88M / 6.50M/s | 332 / 349 ms | 3.05 s | 671.6 MB |

Hot-key overwrite on `qualify` is `0.58–0.80M ops/s`. For the flush cost and bandwidth of this volume, see [Three mounts on one host](#three-mounts-on-one-host).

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

`qualify`, `churn`, `hotread`, and `storage_probe` require a fresh directory path (remove `/tmp/ramdb-*` before re-running). On many Linux hosts `/tmp` is tmpfs: to measure a disk, give a path on that disk.

```bash
# qualify: NEW_DIR 0|16384 [WORKERS] (default 8) [--writeback-bytes N]
cargo run --release -p ramdb-tools --bin qualify -- /tmp/ramdb-qualify 16384 8

# churn: NEW_DIR 0|16384 ROUNDS [--writeback-bytes N]
cargo run --release -p ramdb-tools --bin churn -- /tmp/ramdb-churn 16384 200

# hotread: NEW_DIR [SECONDS_PER_STEP]
cargo run --release -p ramdb-tools --bin hotread -- /tmp/ramdb-hotread 2

# shard_bench: NEW_DIR SHARDS TOTAL_KEYS BATCH_OPS ROUNDS VAL_BYTES [RESHARD_TO]
cargo build --release -p ramdb-shard --bin shardd
cargo run --release -p ramdb-tools --bin shard_bench -- /tmp/ramdb-shard-bench 4 200000 20000 30 128 8

# tx_bench: --mode local|sharded [--shards N] [--async-epochs N] [--threads N] [--secs N] [--dir NEW_DIR]
cargo run --release -p ramdb-tools --bin tx_bench -- --mode local --threads 32 --secs 5
cargo run --release -p ramdb-tools --bin tx_bench -- --mode sharded --shards 4 --async-epochs 64 --threads 32 --secs 5
```

To place a disk on the [performance model](#storage-and-the-performance-model), run `storage_probe` on it. To compare mounts, run `qualify` (64 workers, `WA=16384`), `churn` (200 rounds) and `tx_bench` (local, 4-shard sync and async, `--dir` on the mount) on each mount, and follow the [noise](#noise) rules.

```bash
# storage_probe: NEW_DIR [--full-fsync] [--quick]
cargo run --release -p ramdb-tools --bin storage_probe -- /mnt/disk/ramdb-probe
```
