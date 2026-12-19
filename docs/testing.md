# RamDB Testing, Verification & Development

On pushes and pull requests to `main`, CI runs at the MSRV (Rust 1.96):
- **`dependency-policy` & `workflow-lint` jobs (`thruputchain/actions`):** `cargo-deny` (`deny.toml`), 8-day `Cargo.lock` publish-age cooldown (`.cargo/cooldown.toml`), `actionlint`, and `zizmor`.
- **`check` job (`x86_64` Linux):** formatting (`cargo fmt --all -- --check`), Clippy (`-D warnings`), rustdoc (`-D warnings` on `ramdb`, `ramdb-shard`, and `ramdb-tx`), and library dependency-tree checks.
- **`test` matrix (`x86_64` Linux, `aarch64` Linux, and `aarch64` macOS):** debug and release workspace test suites, runnable examples, and the multi-process `SIGKILL` crash oracles (`crash_test`, `cluster_crash_test`, and `tc_crash_test`).
- **Scheduled `sanitizers` workflow (`.github/workflows/sanitizers.yml`, daily + `workflow_dispatch` on `x86_64` Linux):** Miri (`-Zmiri-strict-provenance -Zmiri-symbolic-alignment-check` over in-memory and `unsafe`-bearing unit tests; `arena.rs` swaps `mmap` for heap under `#[cfg(miri)]`, while native `mmap`/`madvise`/`munmap` reclamation stays verified by `ci.yml`, ASan, and TSan), AddressSanitizer (`--workspace --lib --tests`), and ThreadSanitizer (`-Zbuild-std` across concurrent `ramdb`, `ramdb-shard`, and `ramdb-tx` suites).

## Verification Layers

- **Unit & integration suite (`crates/ramdb/src/`, `crates/ramdb/tests/integration.rs`, `crates/ramdb-shard/tests/cluster.rs`, `crates/ramdb-tx/src/`, `crates/ramdb-tx/tests/`):**
  - Read-your-own-writes vs. committed `Reader` isolation, concurrent multi-account balance conservation under `ReadView`, non-oldest-pin MVCC GC, and `Epoch` poison-on-dirty-drop (including worker panics and `mem::forget`).
  - `SegmentPool` recycling, `madvise`/`munmap` reclamation, and barrier-synchronized concurrent stress (`crates/ramdb/src/arena.rs`); bimodal segment cleaning, 32 B `Option<Entry>` layout assertions, inline history, and `> 32 KiB` fallback (`crates/ramdb/src/map.rs`).
  - Opt-in `ramdb::live` APIs (`LatestReader`, `scan_partition_tagged`, `apply_parallel`, `apply_partitions`, unwind poisoning) and 1-byte record tags (`put_tagged`, `get_tagged*`, `for_each_tagged`, snapshots, and recovery).
  - `open_at_lsn`, `open_truncate`, strict `verify`, read-only `verify_recoverable`, `min_retained_lsn` zero-2PC multi-shard rollback, ignoring non-canonical leading-zero filenames, stale older snapshots from interrupted cleanup, and corruption rejection (missing middle WAL, overlapping WAL ranges, newest-snapshot gaps, below-snapshot tail gaps, duplicate commits, post-commit zero+stale tails, length bitflips).
  - `ramdb-shard` fencing, wiped-`db/` rejection, mid-frame read timeout closure, intra-shard worker bucket balance + same-key ordering, `GetAt` ring eviction + concurrent `Truncate` draining, and offline `M -> N` resharding.
  - `ramdb-tx` OCC strict serializability (write skew, negative-read phantoms, lost updates, blind-write coalescing, baton-passing starvation freedom, leader unwind/poison ordering), `TcLog` torn-tail/interior-corruption/pre-truncate recovery, `ShardReadPool` idle-timeout reconnection + oversized response bisection + `GetAtFenced` fencing, and async redo shipper failure, lagged TC-log GC, tombstone overlay, pinned `SnapshotExpired`, and backpressure conservation.
- **Deterministic I/O fault injection, Nth-op fault sweeps & crash-edge tests (`crates/ramdb/src/{wal,snapshot,recovery,os,fault_sweep}.rs`, `crates/ramdb/tests/io_faults.rs`, `crates/ramdb-tx/src/tc_log.rs`):**
  - Live `ENOSPC` / `EIO` / `EACCES` injection on `writev`, `fdatasync`, `sync_dir`, `remove_file`, and short vectored writes (verifying mid-commit torn-write truncation, post-rollover write-ahead EIO truncation, rollover poisoning, WAL `EIO` precedence over `Error::Poisoned`, snapshot temp-file cleanup, and two-phase snapshot-then-WAL cleanup ordering).
  - SQLite-style Nth-operation fault sweeps (`FaultSpec::FailNth`, one-shot `EIO`, persistent `EIO`, and `ENOSPC` partial header/payload writes) failing every hooked I/O op (`open`, `read_dir`, `read`, `write`, `set_len`, `sync_file`, `rename`, `remove_file`, `sync_dir`) across core `ramdb` write/rollover/snapshot/cleanup, `Database::open` and `open_truncate` recovery, read-only `verify`/`verify_recoverable`/`open_at_lsn` disk immutability, and `ramdb-tx` `TcLog` lifecycle, multi-segment GC, and torn-tail/torn-rollover recovery.
  - Exhaustive byte-by-byte truncation of WAL frame headers and rollover file headers, spilled `> 32 MiB` single-epoch replay, `chdir` isolation, and 128 KiB small-stack drop of a 6,000-node MVCC chain.
- **Deterministic power-loss & crash-reordering simulator (`crates/ramdb/src/crash_sim.rs`):**
  - Records real `Database` filesystem mutations and sync barriers (`create`, `writev`, `set_len`, `rename`, `remove_file`, `sync_file`, `sync_dir`) across commits, WAL rollovers, online snapshots, cleanup, `open_truncate`, and `open_truncate(0)`, then replays a two-layer durable/pending POSIX storage model across every step to synthesize torn prefixes, zero-extended files, out-of-order 512-byte sectors, and dropped/reordered directory ops. Every crash image is checked against `verify_recoverable`, `open`, an exact `BTreeMap` state oracle, `oldest_recoverable_lsn` / `open_at_lsn`, strict post-open `verify`, and post-crash writes (reproducible via `RAMDB_SIM_SEED=<hex>`).
- **Seeded model-based op fuzzer (`crates/ramdb/src/model_fuzz.rs`):**
  - Reuses `crash_sim`'s seeded `Rng` and versioned `BTreeMap` oracle to drive single-threaded op streams (`put`, `put_tagged`, `remove`, empty epochs, repeated same-key writes, `sync`, `sync_and_snapshot`, dirty-epoch drop + poison + reopen, `Reader`/`ReadView` pin/clone/drop and detached handles, `collect_garbage`, `set_min_retained_lsn`, `reopen`, `open_at_lsn`, and `open_truncate`) with per-seed swarm `Config` variation and value sizes crossing the 32/33 B inline history and 32 KiB segment boundaries. Verifies `get`, `get_tagged`, `for_each_tagged`, `stats().current_lsn`, and returned LSNs across all handles, audits map and version-table invariants after every step, shrinks failures by truncating and dropping ops, and includes a negative-control test (`RAMDB_MODEL_SEED=<hex>` replays one seed, or sets the start seed when combined with `RAMDB_MODEL_ITERS=<n>`).
- **Controlled-schedule concurrent fuzzer (`crates/ramdb/src/sched_fuzz.rs`, `crates/ramdb/src/sync_point.rs`):**
  - Uses `#[cfg(test)]` synchronization gates across `lib.rs`, `map.rs`, `version.rs`, and `snapshot.rs` to force deterministic thread interleavings on core concurrency boundaries: commit publish vs. `Reader::get*` and `Reader::snapshot` (`pin_view`), `ReadView` unpin vs. background GC and inline `can_reuse_prev` fast reuse, concurrent same-key writes across `Epoch::writer` and `Database::apply_parallel` (verified against both live state and single-/multi-threaded WAL replay), `Database::apply_partitions` (inline, worker-pool `>= 64`-op, and `TooBig` pre-validation paths), and online `sync_and_snapshot` mid-scan overlap (including `Error::Busy` rejection). Runs engine `debug_assert!` invariants (`map.rs` slot/slab/segment counts and `prev`-chain LSN monotonicity, `version.rs` `ViewsState` and `fast_gc_safe` monotonicity) in debug builds or when `CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true` (plain `--release` compiles out `debug_assert!`, even with debug symbols enabled) plus full shard audits, shrinks failures, and includes three negative-control tests (`RAMDB_SCHED_SEED=<hex>` replays one seed, or sets the start seed when combined with `RAMDB_SCHED_ITERS=<n>`).
- **Deterministic parser, recovery & wire fuzzing (`crates/ramdb/src/{format,recovery}.rs`, `crates/ramdb-shard/src/proto.rs`):**
  - 20,000 mutated/random inputs each against WAL/snapshot record decoders and `ramdb-shard` TCP wire framing (including length/count-bomb rejection before allocation), plus 240 mutated-seed on-disk file recovery iterations verifying every successful open matches an exact committed LSN prefix.
- **Strict-serializability checking — Elle list-append (`crates/ramdb-tx/tests/elle/`):**
  - Self-contained, `#![forbid(unsafe_code)]`, zero-dependency Elle list-append checker verifying `G-internal` (repeatable read, RYOW, no own future reads, intra-tx append order), `G1a` (aborted reads), `G1b` (intermediate reads), `G0` (dirty-write interleaving), `IncompatibleOrders`, `StaleRmwRead`, atomic `CommitUnknown` resolution, and strict-serializability acyclicity over `ww ∪ wr ∪ rw ∪ rt` (exact real-time frontier transitive reduction + iterative Tarjan SCC + bounded BFS short-cycle witness).
  - Runs local, sync-sharded, and async-sharded (`TcOverlay` + `ShardReadPool`) mixed RO/RW workloads across 4-shard partitioned keys with tight `conflict_table_slots = 64`, deterministic `CommitUnknown` and async shipper-poison recovery with immediate post-recovery scans, full 4-shard restart durability checks kept separate from serializability, and synthetic + live real-time negative controls (`RAMDB_ELLE_SEED=<hex>`, `RAMDB_ELLE_OPS=<n>`).
- **Multi-process `SIGKILL` crash oracles (`crates/ramdb-tools/src/bin/{crash_test,cluster_crash_test,tc_crash_test}.rs`):**
  - Continuously commit batches with WAL rollovers and online snapshots, kill child processes with `SIGKILL` at random intervals, and verify `recovered_lsn >= acked_lsn` (or aligned cluster `common_lsn`) and exact deterministic state on every restart.
  - `tc_crash_test` spawns 4 shard child processes and a separate `ramdb-tx` TC child process, stalls `ApplyBlock` delivery to force acked-but-unshipped epochs (including `max_inflight_epochs` backpressure and simultaneous TC + shard `SIGKILL`s), proves `min_shard_lsn < max_acked_lsn` via pre-recovery `Probe`, and verifies exact recovered balances, auxiliary puts/tombstones, acked/aborted/indeterminate tx sets, fencing continuity, and post-genesis `.tlog` GC across cycles (`crates/ramdb-tools/tests/tc_crash.rs` runs a 4-cycle smoke test and `--negative-control`).

## Writing Regression & Trace Tests

- **Negative trace tests must observe existing files:** Any test that asserts an I/O operation (such as `Truncate`, `SyncFile`, or `SyncDir`) did *not* run must ensure the trace harness tracks pre-existing files in the target directory, not only files created after `TraceGuard::start`.
- **Verify guards against mutants:** When adding a durability, sync, corruption, or negative-trace guard, confirm that removing the production guard makes the regression test fail so the test cannot pass vacuously.

## Commands

```bash
# Unit, integration, and deterministic I/O fault tests (debug and release)
cargo test --workspace
cargo test --workspace --release

# Formatting, lints, and docs (matches CI)
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc -p ramdb -p ramdb-shard -p ramdb-tx --no-deps

# Runnable examples
cargo run -p ramdb --example inventory
cargo run -p ramdb-tx --example transactions
cargo run -p ramdb --example game_server
cargo run -p ramdb --example ledger
cargo run -p ramdb --example sharded
cargo run -p ramdb-shard --example shard_client
cargo run -p ramdb --example group_commit

# Multi-process SIGKILL crash oracles (build `shardd` before `cluster_crash_test`)
cargo run --release -p ramdb-tools --bin crash_test -- /tmp/ramdb-crash 15
cargo build --release -p ramdb-shard --bin shardd
cargo run --release -p ramdb-tools --bin cluster_crash_test -- /tmp/ramdb-cluster-crash 16
cargo run --release -p ramdb-tools --bin tc_crash_test -- /tmp/ramdb-tc-crash 16
cargo run --release -p ramdb-tools --bin tc_crash_test -- /tmp/ramdb-tc-crash-neg --negative-control

# Longer model-based op fuzzer soak (2,000 seeds; replay a failing seed with RAMDB_MODEL_SEED=<hex>).
# Plain `--release` compiles out `debug_assert!` even with debuginfo enabled; set
# `CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true` to keep inline engine assertions active.
CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true RAMDB_MODEL_ITERS=2000 cargo test --release -p ramdb --lib model_fuzz::model_based_op_fuzzer

# Longer controlled-schedule concurrent fuzzer soak (1,000 seeds; replay with RAMDB_SCHED_SEED=<hex>)
CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true RAMDB_SCHED_ITERS=1000 cargo test --release -p ramdb --lib sched_fuzz::controlled_schedule_concurrent_fuzzer

# Longer Elle list-append strict-serializability soak (RAMDB_ELLE_OPS in 4..=1000; RAMDB_ELLE_SEED=<hex> fixes generated op choices, while thread scheduling remains nondeterministic)
RAMDB_ELLE_OPS=200 cargo test --release -p ramdb-tx --test elle

# AddressSanitizer (requires nightly; use your host target triple)
RUSTFLAGS="-Zsanitizer=address" cargo +nightly test --target aarch64-apple-darwin --workspace --lib --tests

# ThreadSanitizer (requires nightly + rust-src)
RUSTFLAGS="-Zsanitizer=thread" cargo +nightly test -Zbuild-std --target x86_64-unknown-linux-gnu -p ramdb --lib sched_fuzz

# Miri on in-memory and unsafe-bearing unit tests (requires nightly + miri + rust-src)
MIRIFLAGS="-Zmiri-strict-provenance -Zmiri-symbolic-alignment-check" cargo +nightly miri test -p ramdb --lib arena::tests
```

For benchmark commands (`qualify`, `churn`, `hotread`, `shard_bench`, `tx_bench`, `storage_probe`) and hardware results, see [docs/benchmarks.md](benchmarks.md).
