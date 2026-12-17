# Testing, Verification & Development

Every commit runs in CI across `x86_64` Linux, `aarch64` Linux, and macOS at the MSRV (Rust 1.96): formatting (`cargo fmt --check`), Clippy (`-D warnings`), rustdoc (`-D warnings`), dependency-tree checks, debug and release test suites, runnable examples, and multi-process `SIGKILL` crash oracles.

## Verification Layers

- **Unit & integration suite (`src/`, `tests/integration.rs`, `sharded/tests/cluster.rs`):**
  - Read-your-own-writes vs. committed `Reader` isolation, concurrent multi-account balance conservation under `ReadView`, non-oldest-pin MVCC GC, and `Epoch` poison-on-dirty-drop (including worker panics and `mem::forget`).
  - `open_at_lsn`, `open_truncate`, strict `verify`, read-only `verify_recoverable`, `min_retained_lsn` zero-2PC multi-shard rollback, and corruption rejection (missing middle WAL, overlapping WAL ranges, oldest-snapshot gaps, below-snapshot tail gaps, duplicate commits, non-canonical filenames, interior zeros, length bitflips).
  - `ramdb-shard` fencing, wiped-`db/` rejection, mid-frame read timeout closure, intra-shard worker bucket balance + same-key ordering, `GetAt` ring eviction + concurrent `Truncate` draining, and offline `M -> N` resharding.
- **Deterministic I/O fault injection & crash-edge tests (`src/wal.rs`, `src/snapshot.rs`, `src/os.rs`, `tests/io_faults.rs`):**
  - Live `ENOSPC` / `EIO` injection on `writev`, `fdatasync`, `sync_dir`, and short vectored writes (verifying mid-commit torn-write truncation, post-rollover write-ahead EIO truncation, rollover poisoning, WAL `EIO` precedence over `Error::Poisoned`, and snapshot temp-file cleanup).
  - Exhaustive byte-by-byte truncation of WAL frame headers and rollover file headers, spilled `> 32 MiB` single-epoch replay, `chdir` isolation, and 128 KiB small-stack drop of a 6,000-node MVCC chain.
- **Deterministic parser, recovery & wire fuzzing (`src/format.rs`, `src/recovery.rs`, `sharded/src/proto.rs`):**
  - Tens of thousands of mutated and random inputs against WAL/snapshot record decoders, on-disk file recovery (verifying every successful open matches an exact committed LSN prefix), and `ramdb-shard` TCP wire framing (including length/count-bomb rejection before allocation).
- **Multi-process `SIGKILL` crash oracles (`tools/src/bin/crash_test.rs`, `sharded/src/bin/cluster_crash_test.rs`):**
  - Continuously commit batches with WAL rollovers and online snapshots, kill child processes with `SIGKILL` at random intervals, and verify `recovered_lsn >= acked_lsn` (or aligned cluster `common_lsn`) and exact deterministic state on every restart.

## Commands

```bash
# Unit, integration, and deterministic I/O fault tests (debug and release)
cargo test --workspace
cargo test --workspace --release

# Formatting, lints, and docs (matches CI)
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc -p ramdb -p ramdb-shard --no-deps

# Runnable examples
cargo run --example ledger
cargo run --example sharded
cargo run --example group_commit

# Multi-process SIGKILL crash oracles
cargo run --release -p ramdb-tools --bin crash_test -- /tmp/ramdb-crash 15
cargo build --release -p ramdb-shard --bins
cargo run --release -p ramdb-shard --bin cluster_crash_test -- /tmp/ramdb-cluster-crash 16
```

For benchmark commands (`qualify`, `churn`, `hotread`, `shard_bench`) and hardware results, see [docs/benchmarks.md](benchmarks.md).
