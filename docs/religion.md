# The RamDB Religion

Every storage engine is a bundle of opinions about which costs are real and which ones only show up in benchmarks. This document states ours. The systems beliefs behind RamDB, the engineering rules enforced in the codebase today, and the open directions where the current implementation still compromises.

If [docs/architecture.md](architecture.md) explains *how* RamDB works, this file explains *why* it is built that way and what not to trade away when changing it.

## Priority Order

When design goals conflict, resolve them in this order:

1. **Correctness and durability:** never silently lose a committed epoch, corrupt state, or publish uncommitted writes.
2. **Predictable aged behavior:** bounded RSS under size-class churn, bounded recovery memory, and no compaction cliffs.
3. **Sustained throughput and tail latency:** millions of batched durable writes per second with flat p99s.
4. **API convenience:** keep the core surface small, explicit, and honest about its tradeoffs.

---

## Systems Beliefs

### 1. DRAM is for live state; SSD is for recovery

Disk-backed engines spend most of their complexity fighting random I/O, buffer-pool eviction, and LSM compaction stalls. Following [RAMCloud](https://doi.org/10.1145/2806887), `ramdb` assumes live state fits in RAM (on one machine or sharded across several) and uses persistent storage strictly as a sequential recovery medium. Reads never touch disk. Commits issue sequential `writev` calls followed by one `fdatasync` (or `F_FULLFSYNC` on macOS) per epoch.

### 2. Fungibility over slab ossification

General-purpose slab allocators look fast on fresh workloads and fail slowly in production. When a workload shifts from 16-byte keys to 1 KiB values and back, slab allocators trap free memory in the wrong size classes or thread caches ("ossification"). Adding a slab rebalancer later is a band-aid on the wrong abstraction.

Log-structured memory gives **fungibility**: any free byte can hold an item of any size class at any moment. Instead of hoping a third-party allocator returns pages to the OS, RamDB manages its own 64 KiB `mmap`-backed segments ([`crates/ramdb/src/arena.rs`](../crates/ramdb/src/arena.rs)) and explicitly trades a small, bounded amount of cleaning CPU for flat RSS under arbitrary size-class shifts.

### 3. Bimodal cleaning beats `1/(1-u)`

The textbook objection to log-structured memory is cleaning write amplification: at 95% utilization, naive cleaning appears to copy 19 bytes to reclaim 1 byte (`1/(1-u)`). That math assumes uniform random deaths and FIFO cleaning order.

Real workloads are not uniform:

- **Objects born together tend to die together.** Segments naturally separate into mostly-dead and mostly-live (a bimodal distribution).
- **Cost-benefit victim selection** targets the emptiest, oldest segments first, keeping foreground copy amplification below `1.0x` (`< 50%` live threshold) and overall cleaning cost well below naive `1/(1-u)`.
- **Survivor regrouping reinforces locality.** Copying surviving records out of `fresh_head` segments into a separate `survivor_head` segregates long-lived cold data from short-lived churn, making future cleaning *cheaper*, not more expensive.
- **Memory bandwidth is cheap.** On a key-value store, copying live bytes out of a 64 KiB segment in DRAM is negligible next to heap fragmentation, allocator lock contention, or SSD `fdatasync`.

### 4. Benchmark aged workloads, not fresh heaps

Unaged microbenchmarks flatter slab allocators and hide fragmentation, retention leaks, and cleaner starvation. Every memory or layout change should be measured under **aged churn**: multi-cycle size-class shifts (`16 B -> 1 KiB -> 16 KiB -> 16 B`), concurrent snapshots, pinned `ReadView`s, and delete-all reclamation (the in-repo `churn` binary exercises mixed `16..1,400 B` sizes; full multi-cycle size-class shift and delete-all suites are tracked as part of ongoing qualification). Peak throughput on a cold heap does not count if RSS ratchets upward over time.

### 5. Build a narrow toolkit, not a monolith

Following [Deuteronomy](https://www.microsoft.com/en-us/research/publication/deuteronomy-transaction-support-for-cloud-data/), keep the record store narrow and decoupled from replication, consensus, and SQL. A small, deterministic epoch-batched engine (`ramdb`) can be embedded directly for minimal latency, scaled horizontally without two-phase commit (`ramdb-shard`), or paired with an optional strictly serializable transaction coordinator (`ramdb-tx`) that runs fused in-process or disaggregated across shards from the same API.

---

## Engineering Contract

Inspired by [TigerStyle](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/TIGER_STYLE.md), adapted for an embedded variable-size Rust store:

- **Minimal dependency tree (`libc`-only):** All three library crates (`ramdb`, `ramdb-shard`, and `ramdb-tx`) stay strictly `libc`-only with zero third-party dependencies. No C++ toolchain, no external allocator dependency, no transitive dependency drift. CI enforces exact dependency counts for all three crates.
- **Isolated `unsafe` leaves:** In `ramdb`, `unsafe` is restricted to thin OS/hardware leaf modules (`crates/ramdb/src/os.rs`, `crc32c.rs`, `arena.rs`), each with `SAFETY:` invariants; `ramdb-tx` is `#![forbid(unsafe_code)]` (100% safe Rust). See the full audit in [docs/architecture.md](architecture.md#dependency-footprint--unsafe-audit).
- **Validate once at the trust boundary:**
  - *Untrusted input and caller arguments* (on-disk files, wire frames, peer messages, config/API bounds): validate at the single internal entry point *before* taking locks, draining buffers, or mutating state, and return a typed `Error`. Never panic, never allocate unbounded memory before checking length/count limits. Check frame identity and monotonic invariants (`magic`, `version`, `commit.lsn == expected_file_lsn`) *before* entering any torn-tail tolerance branch — a valid salted `Commit` for a later LSN is never a torn tail of the current epoch.
  - *Trusted internal state* (same-node bugs, worker panic under a lock, callback re-entry, dirty `Epoch` drop, `EIO` from a WAL write or `fdatasync`): **fail-stop** via assertions, lock poisoning, or permanent `Database` poisoning. Check re-entry guards before taking locks, and poison the epoch on every failure (including unwind) after a WAL append. Do not add speculative recovery loops for bugs inside the same trust boundary.
  - *Optional OS calls* (hints such as `sync_file_range` or `madvise` that only save time): fail-stop only on errors from the call that owns the guarantee. Check at open that the optional call is allowed, then count its runtime failures and go on. Do not second-guess the OS: `fdatasync` reports the device errors that matter. A speedup that needs extra error paths, threads or races to stay safe is not worth its cost.
- **Never trust unsynced prior state across crashes or retries:** In-process dirty flags do not survive restarts, and `exists()` only proves page-cache visibility. Multi-step destructive paths (`discard_from`, `cleanup`) must establish a `sync_dir` barrier before unlinking, directory creation must remain durable across crash-and-reopen, and advertised safety watermarks (`oldest_recoverable_lsn`) must fail closed on stat or `read_dir` failures after unlinks may have run rather than advertising deleted history.
- **Keep sibling paths symmetric:** Share one `EINTR`-safe helper across recovery readers, keep same-epoch dirty-shard marking consistent across `put` and `remove`, and check exact reachable integer ranges for partial multi-byte header prefixes instead of per-byte approximations.
- **Explicit bounds and strict lock order:** Cap every wire frame, record size, per-shard bucket count, warm segment pool, and recovery buffer. Document and enforce a strict acyclic lock hierarchy ([docs/architecture.md](architecture.md#lock-hierarchy)); never hold `SegmentPool.state` across OS `mmap`/`madvise`/`munmap`, and never hold shard or pool locks across disk I/O.
- **Keep hot-path layouts mechanical:** `Option<Entry>` is 32 bytes (two per cache line), guarded by layout assertions in tests. Same-size overwrites update the head record in place (and reuse dead `OldVersion` slots and buffers in place when unpinned). MVCC history up to 32 bytes lives inline in a flat per-shard slab with non-recursive drop.
- **Test the failure modes disks actually produce:** Happy-path tests are table stakes. Rely on deterministic POSIX crash-reordering simulation (`crates/ramdb/src/crash_sim.rs`), live `EIO`/`ENOSPC`/`EACCES` injection (`crates/ramdb/tests/io_faults.rs`), parser and wire fuzzing, and multi-process `SIGKILL` crash oracles ([docs/testing.md](testing.md)).

---

## Open Architectural Directions

Being honest about doctrine means naming where the current implementation still compromises:

1. **Snapshotless defragmented WAL (RAMCloud):**
   Today `ramdb` uses a WAL plus periodic online full snapshots. That keeps recovery simple and bounded, but pays snapshot space amplification and write amplification. A unified design where the persistent WAL *is* the backing store (cleaned alongside in-memory segments, with parallel out-of-order convergent replay on recovery) would eliminate full snapshots entirely.
2. **Single-version redo-only shards and replicated TC log (Deuteronomy):**
   `ramdb-tx` now delivers the transaction coordinator half of Deuteronomy: fused single-node OCC transactions (`open_local`), disaggregated zero-2PC sharded transactions over `ramdb-shard` (`open_sharded`), and opt-in pipelined async redo shipping with a short-horizon TC MVCC overlay (`TcOverlay`). Two pieces remain open:
   - Shards still maintain full MVCC version chains and a pinned `ReadView` ring for `GetAtFenced` fallback; stripping version chains down to single-version redo-only shards (where all active-snapshot versioning lives in the TC) would further cut shard memory overhead.
   - Pipelined async mode currently uses a local TC redo log (`TcLog`) and requires external single-TC exclusivity; replicating the TC log (e.g. via Raft/Paxos) would give high-availability async shipping without an external lease.
3. **Hard memory ceiling, `O_DIRECT`, and cold-file CRC scrubbing:**
   - Add a real configurable memory ceiling backed by per-shard live + retained arena accounting (`MemoryStats`) so soft/hard limits propagate `Error::NoMemory` cleanly before exhausting OS memory (`SegmentPool::alloc` failures already propagate `Error::NoMemory` without panicking or poisoning shard locks), making stuck `ReadView` retention directly observable.
   - Optional Linux `O_DIRECT` for WAL and snapshots to avoid double-buffering RAM and eliminate Linux page-cache `errseq_t` ambiguity after a failed `fdatasync`.
   - Background read-only CRC scrubbing of cold WAL/snapshot files to catch silent bitrot before a restart or rollback depends on them.
