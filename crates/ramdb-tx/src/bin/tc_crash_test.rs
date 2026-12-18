//! Multi-process `SIGKILL` transaction-coordinator (TC) crash oracle for `ramdb-tx`.
//!
//! Spawns 4 real shard child processes (`--shard-worker`) and a separate TC child process
//! (`--tc-worker`) running `TxEngine::open_sharded` against a shared `tc_wal_dir`. Across crash
//! cycles, exercises four regimes:
//! 1. **Async stalled TC kill:** stalls `ApplyBlock` frames on one shard through a TCP relay so
//!    the TC durably acknowledges multiple epochs in `TcLog` + `TcOverlay` while shards lag behind
//!    (and non-stalled shards advance 1 LSN ahead of the stalled shard), then `SIGKILL`s the TC.
//! 2. **Async stalled TC + simultaneous shard kill (with backpressure):** runs with a tight
//!    `max_inflight_epochs` window (`8`) so commits hit `TcOverlay` backpressure while unshipped
//!    epochs accumulate across `.tlog` rollovers, then sends `SIGKILL` to the TC and 2 shard
//!    processes simultaneously.
//! 3. **Async burst TC kill:** unthrottled concurrent async commits + overlay reads, `SIGKILL`ed
//!    mid-burst without a proxy.
//! 4. **Sync sharded TC (+ shard) kill:** `max_inflight_epochs == 0`, `SIGKILL`ed mid-commit.
//!
//! Before every recovery, checks the ACK lag bound and every shard's fencing metadata.
//! A stalled cycle also requires a fresh audit at the target lag and `min_shard_lsn < max_acked_lsn`.
//! After recovery via `TxEngine::open_sharded` (alternating sync and async
//! reopen), verifies exact key-value state (every acked tx present, zero aborted or unsubmitted
//! txs present, atomic in-flight indeterminate txs, exact balances across all accounts, balance
//! conservation, exact per-worker auxiliary puts and tombstones, shard epoch/LSN/writer-ID
//! continuity, and post-genesis `.tlog` rollover + GC), then continues writing in the next cycle.
//!
//! Usage:
//! - `tc_crash_test NEW_DIR [CYCLES]`
//! - `tc_crash_test NEW_DIR --negative-control`

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{self, Child, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use ramdb::Config;
use ramdb_shard::proto::{
    Request, Response, ShardStatus, read_request, read_response, write_request, write_response,
};
use ramdb_shard::{ClusterConfig, PartitionConfig, ShardMeta, ShardServer, init_shard};
use ramdb_tx::{ShardedTxConfig, TxConfig, TxEngine, TxError};

const NUM_SHARDS: usize = 4;
const ACCOUNTS: usize = 200;
const INITIAL_BAL: i64 = 10_000;
const TOTAL_SUPPLY: i64 = (ACCOUNTS as i64) * INITIAL_BAL;
const WORKERS: usize = 4;
const AUX_SLOTS_PER_WORKER: usize = 4;
const ASYNC_MAX_INFLIGHT: usize = 32;
const BACKPRESSURE_MAX_INFLIGHT: usize = 8;
const SHARD_WAL_THRESHOLD: u64 = 4096;
const SHARD_RING_CAPACITY: usize = 128;
const TC_LOG_SEGMENT_BYTES: u64 = 4096;
const CLUSTER_ID: u64 = 0x5241_4D44_4254;
const PARTITION: PartitionConfig = PartitionConfig {
    seed_k0: 0x0123_4567_89ab_cdef,
    seed_k1: 0xfedc_ba98_7654_3210,
    prefix_len: 0,
};
const AUX_LEN_CHOICES: [u16; 3] = [24, 40, 512];

fn acc_key(id: usize) -> Vec<u8> {
    let mut k = Vec::with_capacity(8);
    k.extend_from_slice(b"acc:");
    k.extend_from_slice(&(id as u32).to_le_bytes());
    k
}

fn rec_key(tx_id: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(12);
    k.extend_from_slice(b"rec:");
    k.extend_from_slice(&tx_id.to_le_bytes());
    k
}

fn aux_key(worker: u8, slot: u8) -> Vec<u8> {
    vec![b'a', b'u', b'x', b':', worker, slot]
}

fn encode_bal(v: i64) -> [u8; 8] {
    v.to_le_bytes()
}

fn decode_bal(b: &[u8]) -> Result<i64, String> {
    let arr: [u8; 8] = b
        .try_into()
        .map_err(|_| format!("invalid balance length {}", b.len()))?;
    Ok(i64::from_le_bytes(arr))
}

fn sanitize_single_line(msg: impl ToString) -> String {
    msg.to_string().replace(['\r', '\n'], " ")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TxSpec {
    tx_id: u64,
    from: u32,
    to: u32,
    amt: i64,
    worker: u8,
    slot: u8,
    aux_is_put: bool,
    aux_fill: u8,
    aux_len: u16,
}

impl TxSpec {
    fn encode_record(&self) -> [u8; 22] {
        let mut buf = [0u8; 22];
        buf[0..4].copy_from_slice(&self.from.to_le_bytes());
        buf[4..8].copy_from_slice(&self.to.to_le_bytes());
        buf[8..16].copy_from_slice(&self.amt.to_le_bytes());
        buf[16] = self.worker;
        buf[17] = self.slot;
        buf[18] = u8::from(self.aux_is_put);
        buf[19] = self.aux_fill;
        buf[20..22].copy_from_slice(&self.aux_len.to_le_bytes());
        buf
    }

    fn aux_value(&self) -> Option<Vec<u8>> {
        if self.aux_is_put {
            Some(vec![self.aux_fill; self.aux_len as usize])
        } else {
            None
        }
    }
}

#[derive(Clone, Debug)]
struct OracleState {
    balances: Vec<i64>,
    aux: Vec<Vec<Option<Vec<u8>>>>,
    // IDs are never reused. A missing record must stay absent on every reopen.
    records: BTreeMap<u64, Option<[u8; 22]>>,
}

impl OracleState {
    fn genesis() -> Self {
        Self {
            balances: vec![INITIAL_BAL; ACCOUNTS],
            aux: vec![vec![None; AUX_SLOTS_PER_WORKER]; WORKERS],
            records: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Copy)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// Write a complete line into the parent pipe and flush immediately.
/// Exits the child process on any pipe error so a worker can never enter `tx.commit()`
/// without a recorded `SUBMIT` line.
fn emit_line(out: &Mutex<io::Stdout>, line: &str) {
    let mut lock = out.lock().unwrap();
    if lock.write_all(line.as_bytes()).is_err() || lock.flush().is_err() {
        process::exit(1);
    }
}

fn shard_db_config(wal_threshold: u64) -> Config {
    Config {
        initial_buckets: 1024,
        lock_shards: 16,
        write_heads: 4,
        wal_file_threshold: wal_threshold,
        full_fsync: false,
        ..Config::default()
    }
}

fn cluster_config(endpoints: Vec<SocketAddr>) -> ClusterConfig {
    ClusterConfig {
        cluster_id: CLUSTER_ID,
        topology_gen: 0,
        partition: PARTITION,
        endpoints,
        connect_timeout: Duration::from_secs(10),
        io_timeout: Duration::from_secs(20),
    }
}

fn sharded_tx_config(
    endpoints: Vec<SocketAddr>,
    max_inflight_epochs: usize,
    tc_log_segment_bytes: u64,
) -> ShardedTxConfig {
    let mut cfg = ShardedTxConfig::new(cluster_config(endpoints));
    cfg.read_pool_conns_per_shard = 8;
    cfg.tc_log_segment_bytes = tc_log_segment_bytes;
    cfg.full_fsync = false;
    cfg.max_inflight_epochs = max_inflight_epochs;
    cfg
}

fn tx_config() -> TxConfig {
    TxConfig {
        conflict_table_slots: 1 << 14,
        max_queued_commits: 1024,
        max_batch_txns: 64,
        max_retries: 64,
        auto_snapshot: false,
    }
}

// ---------------------------------------------------------------------------
// Child mode 1: real OS shard process (`--shard-worker`)
// ---------------------------------------------------------------------------

fn run_shard_worker(args: &[String]) {
    let dir = PathBuf::from(&args[0]);
    let wal_threshold: u64 = args[1].parse().expect("wal_threshold");
    let ring_cap: usize = args[2].parse().expect("ring_cap");
    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let server = ShardServer::start(&dir, bind_addr, shard_db_config(wal_threshold), ring_cap)
        .unwrap_or_else(|e| panic!("ShardServer::start({}) failed: {e}", dir.display()));
    println!("READY {}", server.local_addr());
    let _ = io::stdout().flush();
    // Stay alive until SIGKILLed by the parent driver.
    loop {
        thread::sleep(Duration::from_secs(60));
    }
}

// ---------------------------------------------------------------------------
// Child mode 2: real OS TC process (`--tc-worker`)
// ---------------------------------------------------------------------------

fn run_tc_worker(args: &[String]) {
    let tc_wal_dir = PathBuf::from(&args[0]);
    let cycle: u64 = args[1].parse().expect("cycle");
    let max_inflight: usize = args[2].parse().expect("max_inflight");
    let seg_bytes: u64 = args[3].parse().expect("seg_bytes");
    let endpoints: Vec<SocketAddr> = args[4]
        .split(',')
        .map(|s| s.parse().expect("endpoint SocketAddr"))
        .collect();

    let engine = Arc::new(
        TxEngine::open_sharded(
            &tc_wal_dir,
            sharded_tx_config(endpoints, max_inflight, seg_bytes),
            tx_config(),
        )
        .unwrap_or_else(|e| panic!("tc-worker open_sharded failed on cycle {cycle}: {e}")),
    );
    let out = Arc::new(Mutex::new(io::stdout()));
    let init_stats = engine.stats();
    emit_line(
        &out,
        &format!(
            "READY {} {}\n",
            init_stats.current_lsn, init_stats.dc_confirmed_lsn
        ),
    );

    let stop = Arc::new(AtomicBool::new(false));
    let next_seq = Arc::new(AtomicU64::new(1));

    // Report thread panics immediately instead of waiting on sequential `join()` of healthy threads.
    struct PanicReportGuard {
        role: String,
        stop: Arc<AtomicBool>,
        out: Arc<Mutex<io::Stdout>>,
    }
    impl Drop for PanicReportGuard {
        fn drop(&mut self) {
            if thread::panicking() {
                self.stop.store(true, Ordering::Release);
                emit_line(&self.out, &format!("FATAL {}_panicked\n", self.role));
            }
        }
    }

    // Concurrent read-only auditor checks cross-shard + overlay balance conservation live.
    let audit_engine = Arc::clone(&engine);
    let audit_stop = Arc::clone(&stop);
    let audit_out = Arc::clone(&out);
    let stalled = Arc::new(AtomicBool::new(false));
    let audit_stalled = Arc::clone(&stalled);
    let audit_handle = thread::spawn(move || {
        let _panic_guard = PanicReportGuard {
            role: "audit_thread".into(),
            stop: Arc::clone(&audit_stop),
            out: Arc::clone(&audit_out),
        };
        let keys: Vec<Vec<u8>> = (0..ACCOUNTS).map(acc_key).collect();
        let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        while !audit_stop.load(Ordering::Relaxed) {
            // Sample before begin so an audit already in progress cannot qualify.
            let during_stall = audit_stalled.load(Ordering::Acquire);
            let mut tx = match audit_engine.begin() {
                Ok(tx) => tx,
                Err(TxError::EnginePoisoned(msg)) => {
                    emit_line(
                        &audit_out,
                        &format!("POISON audit_begin {}\n", sanitize_single_line(msg)),
                    );
                    audit_stop.store(true, Ordering::Release);
                    break;
                }
                Err(e) => {
                    emit_line(
                        &audit_out,
                        &format!("FATAL audit_begin {}\n", sanitize_single_line(e)),
                    );
                    audit_stop.store(true, Ordering::Release);
                    break;
                }
            };
            let read_lsn = tx.read_lsn();
            match tx.get_many(&key_refs) {
                Ok(vals) => {
                    let mut sum: i64 = 0;
                    for (idx, val) in vals.into_iter().enumerate() {
                        match val {
                            Some(bytes) => match decode_bal(&bytes) {
                                Ok(v) => sum += v,
                                Err(msg) => {
                                    emit_line(
                                        &audit_out,
                                        &format!(
                                            "FATAL audit_decode acc={idx} {}\n",
                                            sanitize_single_line(msg)
                                        ),
                                    );
                                    audit_stop.store(true, Ordering::Release);
                                    return;
                                }
                            },
                            None => {
                                emit_line(
                                    &audit_out,
                                    &format!("FATAL audit_missing acc={idx} lsn={read_lsn}\n"),
                                );
                                audit_stop.store(true, Ordering::Release);
                                return;
                            }
                        }
                    }
                    if sum != TOTAL_SUPPLY {
                        emit_line(
                            &audit_out,
                            &format!(
                                "FATAL conservation_violation lsn={read_lsn} sum={sum} expected={TOTAL_SUPPLY}\n"
                            ),
                        );
                        audit_stop.store(true, Ordering::Release);
                        return;
                    }
                    tx.commit().expect("read-only audit commit");
                    let tag = if during_stall {
                        "STALLED_AUDIT"
                    } else {
                        "AUDIT"
                    };
                    emit_line(&audit_out, &format!("{tag} {read_lsn}\n"));
                }
                Err(TxError::SnapshotExpired | TxError::Overloaded(_)) => {}
                Err(TxError::EnginePoisoned(_) | TxError::ReadIo(_)) => {
                    emit_line(&audit_out, "POISON audit_read\n");
                    audit_stop.store(true, Ordering::Release);
                    break;
                }
                Err(e) => {
                    emit_line(
                        &audit_out,
                        &format!("FATAL audit_read {}\n", sanitize_single_line(e)),
                    );
                    audit_stop.store(true, Ordering::Release);
                    break;
                }
            }
            thread::sleep(Duration::from_millis(2));
        }
    });

    let mut worker_handles = Vec::with_capacity(WORKERS);
    for worker_id in 0..WORKERS {
        let eng = Arc::clone(&engine);
        let stop_flag = Arc::clone(&stop);
        let out_pipe = Arc::clone(&out);
        let seq_gen = Arc::clone(&next_seq);
        worker_handles.push(thread::spawn(move || {
            let _panic_guard = PanicReportGuard {
                role: format!("worker_{worker_id}"),
                stop: Arc::clone(&stop_flag),
                out: Arc::clone(&out_pipe),
            };
            let mut rng = SplitMix64(
                0xC001_CAFE_0000_0001u64
                    ^ cycle.wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    ^ ((worker_id as u64 + 1).wrapping_mul(0xBF58_476D_1CE4_E5B9)),
            );
            let mut step: u64 = 0;
            while !stop_flag.load(Ordering::Relaxed) {
                step += 1;
                let from = (rng.next_u64() as usize) % ACCOUNTS;
                let mut to = (rng.next_u64() as usize) % ACCOUNTS;
                if to == from {
                    to = (from + 1) % ACCOUNTS;
                }
                let want_amt = ((rng.next_u64() % 50) + 1) as i64;
                let slot = (rng.next_u64() as usize % AUX_SLOTS_PER_WORKER) as u8;
                let aux_is_put = (rng.next_u64() & 3) != 0; // 75% put, 25% remove
                let aux_fill = (rng.next_u64() & 0xFF) as u8;
                let aux_len = if aux_is_put {
                    AUX_LEN_CHOICES[(rng.next_u64() as usize) % AUX_LEN_CHOICES.len()]
                } else {
                    0
                };

                let mut tx = match eng.begin() {
                    Ok(tx) => tx,
                    Err(TxError::EnginePoisoned(msg)) => {
                        emit_line(
                            &out_pipe,
                            &format!("POISON begin {}\n", sanitize_single_line(msg)),
                        );
                        stop_flag.store(true, Ordering::Release);
                        break;
                    }
                    Err(e) => {
                        emit_line(
                            &out_pipe,
                            &format!("FATAL begin {}\n", sanitize_single_line(e)),
                        );
                        stop_flag.store(true, Ordering::Release);
                        break;
                    }
                };

                let k_from = acc_key(from);
                let k_to = acc_key(to);
                let pair = match tx.get_many(&[&k_from, &k_to]) {
                    Ok(v) => v,
                    Err(TxError::SnapshotExpired | TxError::Overloaded(_)) => continue,
                    Err(e @ (TxError::EnginePoisoned(_) | TxError::ReadIo(_))) => {
                        emit_line(
                            &out_pipe,
                            &format!("POISON read {}\n", sanitize_single_line(e)),
                        );
                        stop_flag.store(true, Ordering::Release);
                        break;
                    }
                    Err(e) => {
                        emit_line(
                            &out_pipe,
                            &format!("FATAL read {}\n", sanitize_single_line(e)),
                        );
                        stop_flag.store(true, Ordering::Release);
                        break;
                    }
                };
                let (Some(b_from), Some(b_to)) = (&pair[0], &pair[1]) else {
                    emit_line(
                        &out_pipe,
                        &format!("FATAL missing_account from={from} to={to}\n"),
                    );
                    stop_flag.store(true, Ordering::Release);
                    break;
                };
                let bal_from = match decode_bal(b_from) {
                    Ok(v) => v,
                    Err(msg) => {
                        emit_line(
                            &out_pipe,
                            &format!("FATAL decode_from {}\n", sanitize_single_line(msg)),
                        );
                        stop_flag.store(true, Ordering::Release);
                        break;
                    }
                };
                let bal_to = match decode_bal(b_to) {
                    Ok(v) => v,
                    Err(msg) => {
                        emit_line(
                            &out_pipe,
                            &format!("FATAL decode_to {}\n", sanitize_single_line(msg)),
                        );
                        stop_flag.store(true, Ordering::Release);
                        break;
                    }
                };
                let amt = if bal_from >= want_amt {
                    want_amt
                } else if bal_from > 0 {
                    bal_from
                } else {
                    continue;
                };

                let local_seq = seq_gen.fetch_add(1, Ordering::Relaxed);
                let tx_id = (cycle << 32) | local_seq;
                let spec = TxSpec {
                    tx_id,
                    from: from as u32,
                    to: to as u32,
                    amt,
                    worker: worker_id as u8,
                    slot,
                    aux_is_put,
                    aux_fill,
                    aux_len,
                };

                if let Err(e) = tx.put(&k_from, &encode_bal(bal_from - amt)) {
                    emit_line(
                        &out_pipe,
                        &format!("FATAL put_from {}\n", sanitize_single_line(e)),
                    );
                    stop_flag.store(true, Ordering::Release);
                    break;
                }
                if let Err(e) = tx.put(&k_to, &encode_bal(bal_to + amt)) {
                    emit_line(
                        &out_pipe,
                        &format!("FATAL put_to {}\n", sanitize_single_line(e)),
                    );
                    stop_flag.store(true, Ordering::Release);
                    break;
                }
                if let Err(e) = tx.put(&rec_key(tx_id), &spec.encode_record()) {
                    emit_line(
                        &out_pipe,
                        &format!("FATAL put_rec {}\n", sanitize_single_line(e)),
                    );
                    stop_flag.store(true, Ordering::Release);
                    break;
                }
                let k_aux = aux_key(spec.worker, spec.slot);
                let aux_res = match spec.aux_value() {
                    Some(bytes) => tx.put(&k_aux, &bytes),
                    None => tx.remove(&k_aux),
                };
                if let Err(e) = aux_res {
                    emit_line(
                        &out_pipe,
                        &format!("FATAL put_aux {}\n", sanitize_single_line(e)),
                    );
                    stop_flag.store(true, Ordering::Release);
                    break;
                }

                // Flush SUBMIT into the kernel pipe buffer strictly BEFORE calling `tx.commit()`
                // so any tx that enters commit is recorded even if SIGKILL lands immediately after.
                emit_line(
                    &out_pipe,
                    &format!(
                        "SUBMIT {} {} {} {} {} {} {} {} {}\n",
                        spec.tx_id,
                        spec.from,
                        spec.to,
                        spec.amt,
                        spec.worker,
                        spec.slot,
                        u8::from(spec.aux_is_put),
                        spec.aux_fill,
                        spec.aux_len
                    ),
                );

                match tx.commit() {
                    Ok(commit_lsn) => {
                        let st = eng.stats();
                        emit_line(
                            &out_pipe,
                            &format!(
                                "ACK {} {} {} {}\n",
                                spec.tx_id, commit_lsn, st.current_lsn, st.dc_confirmed_lsn
                            ),
                        );
                    }
                    Err(TxError::Conflict | TxError::SnapshotExpired | TxError::Overloaded(_)) => {
                        emit_line(&out_pipe, &format!("ABORT {}\n", spec.tx_id));
                    }
                    Err(
                        e @ (TxError::CommitUnknown(_)
                        | TxError::EnginePoisoned(_)
                        | TxError::Storage(_)
                        | TxError::ReadIo(_)),
                    ) => {
                        // Valid only when the driver killed a shard while TC was alive; the driver
                        // asserts no POISON occurred before any shard SIGKILL.
                        emit_line(
                            &out_pipe,
                            &format!("POISON tx={} {}\n", spec.tx_id, sanitize_single_line(e)),
                        );
                        stop_flag.store(true, Ordering::Release);
                        break;
                    }
                    Err(e) => {
                        emit_line(
                            &out_pipe,
                            &format!("FATAL commit {}\n", sanitize_single_line(e)),
                        );
                        stop_flag.store(true, Ordering::Release);
                        break;
                    }
                }

                if step.is_multiple_of(8) {
                    thread::yield_now();
                }
            }
        }));
    }

    // Async reads can be ahead of the shards even during warmup. The driver
    // signals once the proxy holds a block and the target lag has built up.
    if matches!(
        regime_for_cycle(cycle),
        Regime::AsyncStalledTc | Regime::AsyncStalledTcAndShards
    ) {
        // EOF means the driver stopped waiting after a worker failure.
        if io::stdin().read(&mut [0]).expect("stall signal") == 1 {
            stalled.store(true, Ordering::Release);
        }
    }

    for h in worker_handles {
        if h.join().is_err() {
            emit_line(&out, "FATAL worker_thread_panicked\n");
        }
    }
    stop.store(true, Ordering::Release);
    if audit_handle.join().is_err() {
        emit_line(&out, "FATAL audit_thread_panicked\n");
    }
}

// ---------------------------------------------------------------------------
// Driver helpers: managed child processes & ApplyBlock-stalling TCP relay
// ---------------------------------------------------------------------------

struct SpawnedShard {
    dir: PathBuf,
    child: Child,
    addr: SocketAddr,
    reaped: bool,
}

impl SpawnedShard {
    fn spawn(exe: &Path, dir: PathBuf) -> Self {
        let mut child = Command::new(exe)
            .arg("--shard-worker")
            .arg(&dir)
            .arg(SHARD_WAL_THRESHOLD.to_string())
            .arg(SHARD_RING_CAPACITY.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap_or_else(|e| panic!("failed to spawn shard worker: {e}"));
        let stdout = child.stdout.take().expect("shard stdout");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .expect("failed reading shard READY line");
        let addr_str = line
            .trim()
            .strip_prefix("READY ")
            .unwrap_or_else(|| panic!("unexpected shard startup line: {line:?}"));
        let addr: SocketAddr = addr_str.parse().expect("parse shard addr");
        Self {
            dir,
            child,
            addr,
            reaped: false,
        }
    }

    fn send_sigkill(&mut self) {
        if !self.reaped {
            let _ = self.child.kill();
        }
    }

    fn wait_reap(&mut self) {
        if !self.reaped {
            let _ = self.child.wait();
            self.reaped = true;
        }
    }

    fn sigkill(&mut self) {
        self.send_sigkill();
        self.wait_reap();
    }
}

impl Drop for SpawnedShard {
    fn drop(&mut self) {
        self.sigkill();
    }
}

struct SpawnedTc {
    child: Child,
    reaped: bool,
}

impl SpawnedTc {
    fn spawn(
        exe: &Path,
        tc_wal_dir: &Path,
        cycle: u64,
        max_inflight: usize,
        endpoints: &[SocketAddr],
    ) -> (Self, ChildStdout) {
        let ep_csv = endpoints
            .iter()
            .map(SocketAddr::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let mut child = Command::new(exe)
            .arg("--tc-worker")
            .arg(tc_wal_dir)
            .arg(cycle.to_string())
            .arg(max_inflight.to_string())
            .arg(TC_LOG_SEGMENT_BYTES.to_string())
            .arg(ep_csv)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap_or_else(|e| panic!("failed to spawn tc worker: {e}"));
        let stdout = child.stdout.take().expect("tc stdout");
        (
            Self {
                child,
                reaped: false,
            },
            stdout,
        )
    }

    fn send_sigkill(&mut self) {
        if !self.reaped {
            let _ = self.child.kill();
        }
    }

    fn wait_reap(&mut self) {
        if !self.reaped {
            let _ = self.child.wait();
            self.reaped = true;
        }
    }

    fn sigkill(&mut self) {
        self.send_sigkill();
        self.wait_reap();
    }
}

impl Drop for SpawnedTc {
    fn drop(&mut self) {
        self.sigkill();
    }
}

struct ProxyLifecycle {
    stopped: bool,
    streams: Vec<TcpStream>,
}

struct ProxyControl {
    stall_apply: AtomicBool,
    /// `expected_lsn` of the first `ApplyBlock` held by the proxy (`u64::MAX` until stalled).
    /// Because that `ApplyBlock` is never forwarded, the upstream shard stays at `<= stalled_lsn`.
    stalled_lsn: AtomicU64,
    stop: AtomicBool,
    lifecycle: Mutex<ProxyLifecycle>,
}

impl ProxyControl {
    /// Register a socket clone for shutdown on drop, returning `false` if already stopped.
    fn register_stream(&self, stream: &TcpStream) -> bool {
        let mut lc = self.lifecycle.lock().unwrap();
        if lc.stopped {
            return false;
        }
        if let Ok(cloned) = stream.try_clone() {
            lc.streams.push(cloned);
            true
        } else {
            false
        }
    }

    fn stop_and_shutdown(&self) {
        let mut lc = self.lifecycle.lock().unwrap();
        lc.stopped = true;
        self.stop.store(true, Ordering::Release);
        for s in lc.streams.drain(..) {
            let _ = s.shutdown(Shutdown::Both);
        }
    }
}

/// Safe TCP relay that forwards all shard RPCs normally except `Request::ApplyBlock`, which
/// stalls before reaching the upstream shard whenever `stall_apply` is set.
struct StallProxy {
    addr: SocketAddr,
    ctrl: Arc<ProxyControl>,
    accept_thread: Option<JoinHandle<()>>,
}

impl StallProxy {
    fn start(upstream: SocketAddr) -> Self {
        let listener =
            TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();

        let ctrl = Arc::new(ProxyControl {
            stall_apply: AtomicBool::new(false),
            stalled_lsn: AtomicU64::new(u64::MAX),
            stop: AtomicBool::new(false),
            lifecycle: Mutex::new(ProxyLifecycle {
                stopped: false,
                streams: Vec::new(),
            }),
        });
        let accept_ctrl = Arc::clone(&ctrl);

        let accept_thread = thread::spawn(move || {
            let mut conns: Vec<JoinHandle<()>> = Vec::new();
            while !accept_ctrl.stop.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((client, _)) => {
                        let _ = client.set_nonblocking(false);
                        let _ = client.set_nodelay(true);
                        let _ = client.set_write_timeout(Some(Duration::from_secs(10)));
                        if !accept_ctrl.register_stream(&client) {
                            let _ = client.shutdown(Shutdown::Both);
                            break;
                        }
                        let conn_ctrl = Arc::clone(&accept_ctrl);
                        conns.push(thread::spawn(move || {
                            proxy_conn(client, upstream, conn_ctrl);
                        }));
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
            for h in conns {
                let _ = h.join();
            }
        });

        Self {
            addr,
            ctrl,
            accept_thread: Some(accept_thread),
        }
    }

    fn set_stall_apply(&self, stall: bool) {
        self.ctrl.stall_apply.store(stall, Ordering::Release);
    }

    fn stalled_lsn(&self) -> Option<u64> {
        let v = self.ctrl.stalled_lsn.load(Ordering::Acquire);
        (v != u64::MAX).then_some(v)
    }
}

impl Drop for StallProxy {
    fn drop(&mut self) {
        self.ctrl.stop_and_shutdown();
        if let Some(h) = self.accept_thread.take() {
            let _ = h.join();
        }
    }
}

fn proxy_conn(client: TcpStream, upstream_addr: SocketAddr, ctrl: Arc<ProxyControl>) {
    let Ok(upstream) = TcpStream::connect_timeout(&upstream_addr, Duration::from_secs(10)) else {
        return;
    };
    let _ = upstream.set_nodelay(true);
    let _ = upstream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = upstream.set_write_timeout(Some(Duration::from_secs(10)));
    if !ctrl.register_stream(&upstream) {
        let _ = upstream.shutdown(Shutdown::Both);
        return;
    }

    let Ok(client_w_sock) = client.try_clone() else {
        return;
    };
    let Ok(up_w_sock) = upstream.try_clone() else {
        return;
    };
    let mut client_r = BufReader::new(client);
    let mut client_w = BufWriter::new(client_w_sock);
    let mut up_r = BufReader::new(upstream);
    let mut up_w = BufWriter::new(up_w_sock);

    // No short read timeout on `client_r`: teardown shuts down sockets atomically via
    // `ProxyControl::stop_and_shutdown`, avoiding mid-frame timeout framing desync.
    while !ctrl.stop.load(Ordering::Acquire) {
        let Ok(Some(req)) = read_request(&mut client_r) else {
            break;
        };

        if let Request::ApplyBlock { expected_lsn, .. } = &req
            && ctrl.stall_apply.load(Ordering::Acquire)
        {
            let _ = ctrl.stalled_lsn.compare_exchange(
                u64::MAX,
                *expected_lsn,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
            while ctrl.stall_apply.load(Ordering::Acquire) && !ctrl.stop.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(5));
            }
            if ctrl.stop.load(Ordering::Acquire) {
                break;
            }
        }

        if write_request(&mut up_w, &req).is_err() {
            break;
        }
        let Ok(resp) = read_response(&mut up_r) else {
            break;
        };
        if write_response(&mut client_w, &resp).is_err() {
            break;
        }
    }
}

fn probe_shard(addr: SocketAddr) -> ShardStatus {
    let stream = TcpStream::connect_timeout(&addr, Duration::from_secs(10))
        .unwrap_or_else(|e| panic!("probe connect {addr} failed: {e}"));
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let mut r = BufReader::new(stream.try_clone().unwrap());
    let mut w = BufWriter::new(stream);
    write_request(&mut w, &Request::Probe).expect("write Probe");
    match read_response(&mut r).expect("read Probe") {
        Response::ProbeOk(st) => st,
        other => panic!("unexpected Probe response from {addr}: {other:?}"),
    }
}

fn tc_log_min_segment_lsn(tc_wal_dir: &Path) -> Option<u64> {
    let entries = fs::read_dir(tc_wal_dir).ok()?;
    let mut min_lsn: Option<u64> = None;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(s) = name.to_str() else { continue };
        let Some(stem) = s.strip_suffix(".tlog") else {
            continue;
        };
        if let Ok(lsn) = stem.parse::<u64>() {
            min_lsn = Some(min_lsn.map_or(lsn, |cur| cur.min(lsn)));
        }
    }
    min_lsn
}

// ---------------------------------------------------------------------------
// Driver event stream & exact state oracle
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct CycleEvents {
    ready_lsn: Option<(u64, u64)>,
    submitted: BTreeMap<u64, TxSpec>,
    acked: BTreeMap<u64, u64>, // tx_id -> commit_lsn
    aborted: BTreeSet<u64>,
    max_acked_lsn: u64,
    max_reported_lag: u64,
    max_observed_confirmed_lsn: u64,
    stalled_audit_lsn: u64,
    audits: usize,
    poisoned: Option<String>,
    fatal: Option<String>,
    eof: bool,
}

fn parse_event_line(line: &str, ev: &mut CycleEvents) {
    let trimmed = line.trim_end_matches(['\r', '\n']);
    let mut parts = trimmed.split_whitespace();
    let Some(tag) = parts.next() else { return };
    match tag {
        "READY" => {
            if let (Some(cur), Some(conf), None) = (parts.next(), parts.next(), parts.next())
                && let (Ok(c), Ok(d)) = (cur.parse::<u64>(), conf.parse::<u64>())
            {
                ev.ready_lsn = Some((c, d));
                ev.max_observed_confirmed_lsn = ev.max_observed_confirmed_lsn.max(d);
            } else {
                ev.fatal = Some(format!("malformed READY line: {trimmed}"));
            }
        }
        "SUBMIT" => {
            let vals: Vec<&str> = parts.collect();
            if vals.len() == 9
                && let (
                    Ok(tx_id),
                    Ok(from),
                    Ok(to),
                    Ok(amt),
                    Ok(worker),
                    Ok(slot),
                    Ok(aux_is_put),
                    Ok(aux_fill),
                    Ok(aux_len),
                ) = (
                    vals[0].parse::<u64>(),
                    vals[1].parse::<u32>(),
                    vals[2].parse::<u32>(),
                    vals[3].parse::<i64>(),
                    vals[4].parse::<u8>(),
                    vals[5].parse::<u8>(),
                    vals[6].parse::<u8>(),
                    vals[7].parse::<u8>(),
                    vals[8].parse::<u16>(),
                )
            {
                ev.submitted.insert(
                    tx_id,
                    TxSpec {
                        tx_id,
                        from,
                        to,
                        amt,
                        worker,
                        slot,
                        aux_is_put: aux_is_put != 0,
                        aux_fill,
                        aux_len,
                    },
                );
            } else {
                ev.fatal = Some(format!("malformed SUBMIT line: {trimmed}"));
            }
        }
        "ACK" => {
            if let (Some(id), Some(clsn), Some(_cur), Some(conf), None) = (
                parts.next(),
                parts.next(),
                parts.next(),
                parts.next(),
                parts.next(),
            ) && let (Ok(tx_id), Ok(commit_lsn), Ok(conf_lsn)) =
                (id.parse::<u64>(), clsn.parse::<u64>(), conf.parse::<u64>())
            {
                ev.acked.insert(tx_id, commit_lsn);
                ev.max_acked_lsn = ev.max_acked_lsn.max(commit_lsn);
                ev.max_reported_lag = ev.max_reported_lag.max(commit_lsn.saturating_sub(conf_lsn));
                ev.max_observed_confirmed_lsn = ev.max_observed_confirmed_lsn.max(conf_lsn);
            } else {
                ev.fatal = Some(format!("malformed ACK line: {trimmed}"));
            }
        }
        "ABORT" => {
            if let (Some(id), None) = (parts.next(), parts.next())
                && let Ok(tx_id) = id.parse::<u64>()
            {
                ev.aborted.insert(tx_id);
            } else {
                ev.fatal = Some(format!("malformed ABORT line: {trimmed}"));
            }
        }
        "AUDIT" | "STALLED_AUDIT" => {
            if let (Some(lsn), None) = (parts.next(), parts.next())
                && let Ok(read_lsn) = lsn.parse::<u64>()
            {
                ev.audits += 1;
                if tag == "STALLED_AUDIT" {
                    ev.stalled_audit_lsn = read_lsn;
                }
            } else {
                ev.fatal = Some(format!("malformed AUDIT line: {trimmed}"));
            }
        }
        "POISON" => {
            if ev.poisoned.is_none() {
                ev.poisoned = Some(trimmed.to_string());
            }
        }
        "FATAL" => {
            if ev.fatal.is_none() {
                ev.fatal = Some(trimmed.to_string());
            }
        }
        _ => {
            if ev.fatal.is_none() {
                ev.fatal = Some(format!("unknown tc-worker line: {trimmed}"));
            }
        }
    }
}

#[derive(Clone)]
struct RecoveredSnapshot {
    current_lsn: u64,
    dc_confirmed_lsn: u64,
    prior_records: BTreeMap<u64, Option<Vec<u8>>>,
    cycle_records: BTreeMap<u64, Option<Vec<u8>>>,
    extra_probe_records: BTreeMap<u64, Option<Vec<u8>>>,
    accounts: Vec<Option<Vec<u8>>>,
    aux: Vec<Vec<Option<Vec<u8>>>>,
}

fn fetch_records(tx: &mut ramdb_tx::Tx, ids: &[u64]) -> BTreeMap<u64, Option<Vec<u8>>> {
    let mut out = BTreeMap::new();
    if ids.is_empty() {
        return out;
    }
    let keys: Vec<Vec<u8>> = ids.iter().map(|&id| rec_key(id)).collect();
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let vals = tx.get_many(&refs).expect("verify get_many records");
    for (&id, val) in ids.iter().zip(vals) {
        out.insert(id, val);
    }
    out
}

fn read_recovered_snapshot(
    engine: &TxEngine,
    prior_tx_ids: &[u64],
    cycle_tx_ids: &[u64],
    extra_probe_ids: &[u64],
) -> RecoveredSnapshot {
    let st = engine.stats();
    let mut tx = engine.begin().expect("verify begin");

    let prior_records = fetch_records(&mut tx, prior_tx_ids);
    let cycle_records = fetch_records(&mut tx, cycle_tx_ids);
    let extra_probe_records = fetch_records(&mut tx, extra_probe_ids);

    let acc_keys: Vec<Vec<u8>> = (0..ACCOUNTS).map(acc_key).collect();
    let acc_refs: Vec<&[u8]> = acc_keys.iter().map(Vec::as_slice).collect();
    let accounts = tx.get_many(&acc_refs).expect("verify accounts");

    let mut aux_keys = Vec::with_capacity(WORKERS * AUX_SLOTS_PER_WORKER);
    for w in 0..WORKERS {
        for s in 0..AUX_SLOTS_PER_WORKER {
            aux_keys.push(aux_key(w as u8, s as u8));
        }
    }
    let aux_refs: Vec<&[u8]> = aux_keys.iter().map(Vec::as_slice).collect();
    let flat_aux = tx.get_many(&aux_refs).expect("verify aux");
    let mut aux = vec![vec![None; AUX_SLOTS_PER_WORKER]; WORKERS];
    let mut it = flat_aux.into_iter();
    for row in &mut aux {
        for cell in row.iter_mut() {
            *cell = it.next().unwrap();
        }
    }

    tx.commit().expect("verify ro commit");

    RecoveredSnapshot {
        current_lsn: st.current_lsn,
        dc_confirmed_lsn: st.dc_confirmed_lsn,
        prior_records,
        cycle_records,
        extra_probe_records,
        accounts,
        aux,
    }
}

/// Exact state oracle check shared by live recovery verification and `--negative-control`.
fn verify_oracle_against_snapshot(
    prev: &OracleState,
    ev: &CycleEvents,
    snap: &RecoveredSnapshot,
) -> Result<(OracleState, usize), String> {
    if let Some(ref fatal) = ev.fatal {
        return Err(format!("tc-worker reported fatal error: {fatal}"));
    }
    if snap.dc_confirmed_lsn != snap.current_lsn {
        return Err(format!(
            "unconfirmed epochs left after recovery: current_lsn={} dc_confirmed_lsn={}",
            snap.current_lsn, snap.dc_confirmed_lsn
        ));
    }
    let min_expected_lsn = ev.max_acked_lsn.max(ev.max_observed_confirmed_lsn);
    if snap.current_lsn < min_expected_lsn {
        return Err(format!(
            "lost acked LSN: recovered_lsn={} < min_expected_lsn={min_expected_lsn}",
            snap.current_lsn
        ));
    }

    // 1. Check every ID observed on earlier cycles, including absent records.
    for (&tx_id, expected) in &prev.records {
        let actual = snap
            .prior_records
            .get(&tx_id)
            .ok_or_else(|| format!("prior tx {tx_id:#x} not probed"))?;
        if actual.as_deref() != expected.as_ref().map(|bytes| bytes.as_slice()) {
            let change = match (expected, actual) {
                (None, _) => "appeared after recovery",
                (_, None) => "disappeared after recovery",
                _ => "record corrupted",
            };
            return Err(format!("prior tx {tx_id:#x} {change}"));
        }
    }

    let mut next = prev.clone();
    // 2. Unsubmitted probe tx_ids (internal seq gaps and beyond max submitted) must never exist.
    for (&tx_id, val) in &snap.extra_probe_records {
        if val.is_some() {
            return Err(format!(
                "unsubmitted phantom tx {tx_id:#x} found in recovered DB"
            ));
        }
        next.records.insert(tx_id, None);
    }

    // 3. Classify every submitted tx of this cycle.
    let mut indeterminate_committed = 0usize;

    for (&tx_id, &commit_lsn) in &ev.acked {
        if !ev.submitted.contains_key(&tx_id) {
            return Err(format!(
                "protocol bug: ACK for tx {tx_id:#x} (lsn={commit_lsn}) without SUBMIT"
            ));
        }
    }

    // Iterate in strict ascending `tx_id` order so each worker's per-slot aux writes replay in
    // exact execution order (`tx_id` is assigned sequentially before commit).
    for (&tx_id, spec) in &ev.submitted {
        let is_acked = ev.acked.contains_key(&tx_id);
        let is_aborted = ev.aborted.contains(&tx_id);
        let actual = snap
            .cycle_records
            .get(&tx_id)
            .ok_or_else(|| format!("submitted tx {tx_id:#x} not probed"))?
            .as_deref();
        let expected = spec.encode_record();

        match (is_acked, is_aborted, actual) {
            (true, _, None) => {
                return Err(format!(
                    "LOST ACKED TX: tx {tx_id:#x} (acked at lsn={}) missing after recovery",
                    ev.acked[&tx_id]
                ));
            }
            (true, _, Some(bytes)) if bytes != expected.as_slice() => {
                return Err(format!("acked tx {tx_id:#x} record bytes mismatch"));
            }
            (_, true, Some(_)) => {
                return Err(format!(
                    "PHANTOM ABORTED TX: aborted tx {tx_id:#x} present after recovery"
                ));
            }
            (false, false, Some(bytes)) if bytes != expected.as_slice() => {
                return Err(format!("indeterminate tx {tx_id:#x} record bytes mismatch"));
            }
            (is_a, false, Some(_)) => {
                if !is_a {
                    indeterminate_committed += 1;
                }
                next.balances[spec.from as usize] -= spec.amt;
                next.balances[spec.to as usize] += spec.amt;
                next.aux[spec.worker as usize][spec.slot as usize] = spec.aux_value();
                next.records.insert(tx_id, Some(expected));
            }
            (false, _, None) => {
                next.records.insert(tx_id, None);
            }
        }
    }

    // 4. Verify exact account balances and total conservation.
    let mut sum: i64 = 0;
    for (id, expected_bal) in next.balances.iter().enumerate() {
        let Some(bytes) = snap.accounts.get(id).and_then(|v| v.as_deref()) else {
            return Err(format!("account {id} missing after recovery"));
        };
        let actual_bal = decode_bal(bytes)?;
        sum += actual_bal;
        if actual_bal != *expected_bal {
            return Err(format!(
                "account {id} balance mismatch: actual={actual_bal} expected={expected_bal}"
            ));
        }
    }
    if sum != TOTAL_SUPPLY {
        return Err(format!(
            "balance conservation violated: sum={sum} expected={TOTAL_SUPPLY}"
        ));
    }

    // 5. Verify exact auxiliary key values and tombstones (`None`).
    for (w, row) in next.aux.iter().enumerate() {
        for (s, expected_val) in row.iter().enumerate() {
            let actual_val = &snap.aux[w][s];
            if actual_val != expected_val {
                return Err(format!(
                    "aux({w},{s}) mismatch: actual_len={:?} expected_len={:?}",
                    actual_val.as_ref().map(Vec::len),
                    expected_val.as_ref().map(Vec::len)
                ));
            }
        }
    }

    Ok((next, indeterminate_committed))
}

#[derive(Clone, Copy, Debug)]
enum Regime {
    AsyncStalledTc,
    AsyncStalledTcAndShards,
    AsyncBurstTc,
    SyncTcAndShard,
}

fn regime_for_cycle(cycle: u64) -> Regime {
    match (cycle - 1) % 4 {
        0 => Regime::AsyncStalledTc,
        1 => Regime::AsyncStalledTcAndShards,
        2 => Regime::AsyncBurstTc,
        _ => Regime::SyncTcAndShard,
    }
}

struct RunSummary {
    cycles: u64,
    unshipped_kills: u64,
    skewed_shard_kills: u64,
    combined_tc_shard_kills: u64,
    total_acked_txs: usize,
    total_indeterminate_committed: usize,
    total_audits: usize,
    tc_log_gc_observed: bool,
    final_lsn: u64,
    final_epoch: u64,
}

fn init_cluster_and_genesis(
    exe: &Path,
    root: &Path,
) -> (Vec<SpawnedShard>, PathBuf, OracleState, u64, u64) {
    let shards_root = root.join("shards");
    let tc_wal_dir = root.join("tc_wal");
    fs::create_dir_all(&shards_root).expect("create shards_root");
    fs::create_dir_all(&tc_wal_dir).expect("create tc_wal_dir");

    let mut shards = Vec::with_capacity(NUM_SHARDS);
    for sid in 0..NUM_SHARDS {
        let dir = shards_root.join(format!("shard-{sid}"));
        let meta = ShardMeta {
            cluster_id: CLUSTER_ID,
            shard_id: sid as u32,
            num_shards: NUM_SHARDS as u32,
            topology_gen: 0,
            partition: PARTITION,
            coordinator_epoch: 0,
            last_writer_id: None,
        };
        init_shard(&dir, meta, shard_db_config(SHARD_WAL_THRESHOLD))
            .unwrap_or_else(|e| panic!("init_shard {sid} failed: {e}"));
        shards.push(SpawnedShard::spawn(exe, dir));
    }

    let endpoints: Vec<SocketAddr> = shards.iter().map(|s| s.addr).collect();
    let engine = TxEngine::open_sharded(
        &tc_wal_dir,
        sharded_tx_config(endpoints, 0, TC_LOG_SEGMENT_BYTES),
        tx_config(),
    )
    .expect("genesis open_sharded");

    let mut tx = engine.begin().expect("genesis begin");
    for id in 0..ACCOUNTS {
        tx.put(&acc_key(id), &encode_bal(INITIAL_BAL))
            .expect("genesis put");
    }
    let lsn = tx.commit().expect("genesis commit");
    assert_eq!(lsn, 1);
    drop(engine);

    let init_st = probe_shard(shards[0].addr);
    let genesis_writer_id = init_st
        .meta
        .last_writer_id
        .expect("genesis must persist TC_META tc_id on shards");
    (
        shards,
        tc_wal_dir,
        OracleState::genesis(),
        init_st.meta.coordinator_epoch,
        genesis_writer_id,
    )
}

fn assert_tc_healthy_before_kill(events: &Mutex<CycleEvents>, cycle: u64, regime: Regime) {
    let ev = events.lock().unwrap();
    assert!(
        ev.fatal.is_none(),
        "cycle {cycle} ({regime:?}): tc-worker reported FATAL before kill: {:?}",
        ev.fatal
    );
    assert!(
        ev.poisoned.is_none(),
        "cycle {cycle} ({regime:?}): unexpected tc-worker POISON before kill: {:?}",
        ev.poisoned
    );
    assert!(
        !ev.eof,
        "cycle {cycle} ({regime:?}): tc-worker exited unexpectedly before kill"
    );
}

fn wait_for_stall(
    events: &Mutex<CycleEvents>,
    stalled_lsn: impl Fn() -> Option<u64>,
    signal: impl Write,
    required_lag: u64,
    deadline: Instant,
) {
    let mut signal = Some(signal);
    loop {
        let stalled = stalled_lsn();
        let (acked, audited, above) = {
            let ev = events.lock().unwrap();
            if ev.fatal.is_some() || ev.poisoned.is_some() || ev.eof {
                return; // The caller reports the worker failure.
            }
            let above = stalled.map_or(0, |s| ev.acked.values().filter(|&&lsn| lsn > s).count());
            (ev.max_acked_lsn, ev.stalled_audit_lsn, above)
        };
        if let Some(s) = stalled
            && acked.saturating_sub(s) >= required_lag
            && above >= 8
        {
            if let Some(mut pipe) = signal.take() {
                pipe.write_all(&[1]).expect("signal stalled auditor");
            }
            if audited > s {
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for lag >= {required_lag} and stalled audit (stalled_lsn={stalled:?}, max_acked_lsn={acked}, stalled_audit_lsn={audited})"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

fn assert_fence(meta: &ShardMeta, epoch: u64, writer_id: u64) {
    assert_eq!(
        meta.coordinator_epoch, epoch,
        "shard {} fencing epoch",
        meta.shard_id
    );
    assert_eq!(
        meta.last_writer_id,
        Some(writer_id),
        "shard {} writer identity",
        meta.shard_id
    );
}

fn assert_ack_bound(events: &CycleEvents, min_shard_lsn: u64, max_inflight: usize) {
    // Shards can catch up before the kill, or advance past the last ACK in the pipe.
    let probe_lag = events.max_acked_lsn.saturating_sub(min_shard_lsn);
    let lag = events.max_reported_lag.max(probe_lag);
    assert!(
        lag <= max_inflight as u64,
        "ACK lag {lag} exceeds limit {max_inflight} (reported={}, max_acked_lsn={}, min_shard_lsn={min_shard_lsn})",
        events.max_reported_lag,
        events.max_acked_lsn
    );
}

fn run_single_cycle(
    exe: &Path,
    shards: &mut [SpawnedShard],
    tc_wal_dir: &Path,
    cycle: u64,
    prev_lsn: u64,
    last_epoch: u64,
    writer_id: u64,
) -> (CycleEvents, bool, bool, bool) {
    let regime = regime_for_cycle(cycle);
    let real_endpoints: Vec<SocketAddr> = shards.iter().map(|s| s.addr).collect();
    let stall_idx = (cycle as usize) % NUM_SHARDS;

    let (proxy, tc_endpoints, max_inflight) = match regime {
        Regime::AsyncStalledTc => {
            let p = StallProxy::start(real_endpoints[stall_idx]);
            let mut eps = real_endpoints.clone();
            eps[stall_idx] = p.addr;
            (Some(p), eps, ASYNC_MAX_INFLIGHT)
        }
        Regime::AsyncStalledTcAndShards => {
            let p = StallProxy::start(real_endpoints[stall_idx]);
            let mut eps = real_endpoints.clone();
            eps[stall_idx] = p.addr;
            (Some(p), eps, BACKPRESSURE_MAX_INFLIGHT)
        }
        Regime::AsyncBurstTc => (None, real_endpoints.clone(), ASYNC_MAX_INFLIGHT),
        Regime::SyncTcAndShard => (None, real_endpoints.clone(), 0),
    };

    let (mut tc_proc, tc_stdout) =
        SpawnedTc::spawn(exe, tc_wal_dir, cycle, max_inflight, &tc_endpoints);

    let events = Arc::new(Mutex::new(CycleEvents::default()));
    let ev_reader = Arc::clone(&events);
    let reader_thread = thread::spawn(move || {
        let mut r = BufReader::new(tc_stdout);
        let mut buf = String::new();
        loop {
            buf.clear();
            match r.read_line(&mut buf) {
                Ok(0) => break,
                Ok(_) => {
                    // Only parse complete newline-terminated lines (guard against partial pipe write).
                    if buf.ends_with('\n') {
                        let mut ev = ev_reader.lock().unwrap();
                        parse_event_line(&buf, &mut ev);
                    }
                }
                Err(_) => break,
            }
        }
        ev_reader.lock().unwrap().eof = true;
    });

    // Wait for READY.
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        {
            let ev = events.lock().unwrap();
            if ev.fatal.is_some() || ev.poisoned.is_some() || ev.eof || ev.ready_lsn.is_some() {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "cycle {cycle} ({regime:?}): timed out waiting for tc-worker READY"
        );
        thread::sleep(Duration::from_millis(5));
    }
    assert_tc_healthy_before_kill(&events, cycle, regime);

    let mut combined_kill = false;

    match regime {
        Regime::AsyncStalledTc | Regime::AsyncStalledTcAndShards => {
            let p = proxy.as_ref().unwrap();
            // Phase A: let confirmed LSN advance so `.tlog` rolls over and GC runs before stalling.
            let warmup_target = prev_lsn + 6;
            let warmup_deadline = Instant::now() + Duration::from_secs(10);
            let mut warmup_reached = false;
            loop {
                let (conf, abort_wait) = {
                    let ev = events.lock().unwrap();
                    (
                        ev.max_observed_confirmed_lsn,
                        ev.fatal.is_some() || ev.poisoned.is_some() || ev.eof,
                    )
                };
                if conf >= warmup_target {
                    warmup_reached = true;
                    break;
                }
                if abort_wait || Instant::now() >= warmup_deadline {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
            assert_tc_healthy_before_kill(&events, cycle, regime);
            assert!(
                warmup_reached,
                "cycle {cycle} ({regime:?}): timed out waiting for warmup confirmed_lsn >= {warmup_target} (got {})",
                events.lock().unwrap().max_observed_confirmed_lsn
            );

            // Phase B: stall ApplyBlock on `stall_idx` and wait until the proxy actually holds an
            // `ApplyBlock { expected_lsn: s }` AND the TC acknowledges epochs strictly above `s`.
            // In `AsyncStalledTcAndShards` (`max_inflight == 8`), wait until the full inflight
            // window fills (`acked_lsn >= s + 8`) to cover killing a backpressured commit leader.
            let required_lag: u64 = if matches!(regime, Regime::AsyncStalledTcAndShards) {
                BACKPRESSURE_MAX_INFLIGHT as u64
            } else {
                4
            };
            p.set_stall_apply(true);
            wait_for_stall(
                &events,
                || p.stalled_lsn(),
                tc_proc.child.stdin.take().expect("tc stdin"),
                required_lag,
                Instant::now() + Duration::from_secs(12),
            );
            assert_tc_healthy_before_kill(&events, cycle, regime);
            // In backpressure mode (`max_inflight == 8`), give the workers a brief moment after
            // filling the window so the commit leader parks inside `wait_for_inflight_room()`.
            if matches!(regime, Regime::AsyncStalledTcAndShards) {
                thread::sleep(Duration::from_millis(15));
                assert_tc_healthy_before_kill(&events, cycle, regime);
            }

            // SIGKILL the TC (and in combined mode, 2 shards simultaneously before reaping).
            if matches!(regime, Regime::AsyncStalledTcAndShards) {
                let other_idx = (stall_idx + 1) % NUM_SHARDS;
                tc_proc.send_sigkill();
                shards[stall_idx].send_sigkill();
                shards[other_idx].send_sigkill();
                tc_proc.wait_reap();
                shards[stall_idx].wait_reap();
                shards[other_idx].wait_reap();
                combined_kill = true;
                drop(proxy);
                let dir_a = shards[stall_idx].dir.clone();
                let dir_b = shards[other_idx].dir.clone();
                shards[stall_idx] = SpawnedShard::spawn(exe, dir_a);
                shards[other_idx] = SpawnedShard::spawn(exe, dir_b);
            } else {
                tc_proc.sigkill();
                drop(proxy);
            }
        }
        Regime::AsyncBurstTc => {
            let burst_deadline = Instant::now() + Duration::from_secs(10);
            let mut burst_reached = false;
            loop {
                let (acked_cnt, abort_wait) = {
                    let ev = events.lock().unwrap();
                    (
                        ev.acked.len(),
                        ev.fatal.is_some() || ev.poisoned.is_some() || ev.eof,
                    )
                };
                if acked_cnt >= 24 {
                    burst_reached = true;
                    break;
                }
                if abort_wait || Instant::now() >= burst_deadline {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
            assert_tc_healthy_before_kill(&events, cycle, regime);
            assert!(
                burst_reached,
                "cycle {cycle} ({regime:?}): timed out waiting for 24 acked txs (got {})",
                events.lock().unwrap().acked.len()
            );
            thread::sleep(Duration::from_millis(5 + (cycle % 5) * 4));
            assert_tc_healthy_before_kill(&events, cycle, regime);
            tc_proc.sigkill();
        }
        Regime::SyncTcAndShard => {
            let sync_deadline = Instant::now() + Duration::from_secs(10);
            let mut sync_reached = false;
            loop {
                let (acked_cnt, abort_wait) = {
                    let ev = events.lock().unwrap();
                    (
                        ev.acked.len(),
                        ev.fatal.is_some() || ev.poisoned.is_some() || ev.eof,
                    )
                };
                if acked_cnt >= 12 {
                    sync_reached = true;
                    break;
                }
                if abort_wait || Instant::now() >= sync_deadline {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
            assert_tc_healthy_before_kill(&events, cycle, regime);
            assert!(
                sync_reached,
                "cycle {cycle} ({regime:?}): timed out waiting for 12 sync acked txs (got {})",
                events.lock().unwrap().acked.len()
            );
            // Alternate between simultaneous shard + TC kill (starting on cycle 4 so the 4-cycle
            // smoke test covers it too) and TC-only sync kill.
            if !(cycle / 4).is_multiple_of(2) {
                let victim = (cycle as usize + 2) % NUM_SHARDS;
                shards[victim].send_sigkill();
                tc_proc.send_sigkill();
                shards[victim].wait_reap();
                tc_proc.wait_reap();
                let dir = shards[victim].dir.clone();
                shards[victim] = SpawnedShard::spawn(exe, dir);
                combined_kill = true;
            } else {
                tc_proc.sigkill();
            }
        }
    }

    reader_thread.join().expect("reader thread join");
    let ev = Arc::try_unwrap(events)
        .ok()
        .expect("single events owner")
        .into_inner()
        .unwrap();

    if let Some(ref fatal) = ev.fatal {
        panic!("cycle {cycle} ({regime:?}): tc-worker FATAL: {fatal}");
    }
    if !combined_kill && let Some(ref poison) = ev.poisoned {
        panic!(
            "cycle {cycle} ({regime:?}): unexpected tc-worker POISON without shard kill: {poison}"
        );
    }

    // Direct pre-recovery shard Probe proves unshipped epochs and shard skew at the OS boundary.
    let statuses: Vec<ShardStatus> = shards.iter().map(|s| probe_shard(s.addr)).collect();
    let min_shard_lsn = statuses.iter().map(|s| s.current_lsn).min().unwrap_or(0);
    let max_shard_lsn = statuses.iter().map(|s| s.current_lsn).max().unwrap_or(0);
    // The worker opened once since the last recovery. A new Hello and replay
    // could repair a lost fence or hide an early ACK, so check before reopening.
    for status in &statuses {
        assert_fence(&status.meta, last_epoch + 1, writer_id);
    }
    assert_ack_bound(&ev, min_shard_lsn, max_inflight);
    let was_unshipped = min_shard_lsn < ev.max_acked_lsn;
    let was_skewed = max_shard_lsn > min_shard_lsn;

    if matches!(
        regime,
        Regime::AsyncStalledTc | Regime::AsyncStalledTcAndShards
    ) {
        assert!(
            was_unshipped,
            "cycle {cycle} ({regime:?}): expected acked-but-unshipped epochs at kill time, got min_shard_lsn={min_shard_lsn} max_shard_lsn={max_shard_lsn} max_acked_lsn={}",
            ev.max_acked_lsn
        );
    }

    (ev, was_unshipped, was_skewed, combined_kill)
}

fn run_crash_oracle(root: &Path, cycles: u64) -> RunSummary {
    let exe = env::current_exe().expect("current_exe");
    let (mut shards, tc_wal_dir, mut oracle, mut last_epoch, genesis_writer_id) =
        init_cluster_and_genesis(&exe, root);
    let mut current_lsn = 1u64;
    let mut unshipped_kills = 0u64;
    let mut skewed_shard_kills = 0u64;
    let mut combined_tc_shard_kills = 0u64;
    let mut total_acked_txs = 0usize;
    let mut total_indeterminate_committed = 0usize;
    let mut total_audits = 0usize;
    let mut tc_log_gc_observed = false;

    for cycle in 1..=cycles {
        let regime = regime_for_cycle(cycle);
        let (ev, was_unshipped, was_skewed, combined_kill) = run_single_cycle(
            &exe,
            &mut shards,
            &tc_wal_dir,
            cycle,
            current_lsn,
            last_epoch,
            genesis_writer_id,
        );
        if was_unshipped {
            unshipped_kills += 1;
        }
        if was_skewed {
            skewed_shard_kills += 1;
        }
        if combined_kill {
            combined_tc_shard_kills += 1;
        }
        total_acked_txs += ev.acked.len();
        total_audits += ev.audits;

        // Alternate sync (`0`) and async (`ASYNC_MAX_INFLIGHT`) reopen on recovery so both
        // recovery paths are exercised from unshipped crashes.
        let recover_inflight = if cycle.is_multiple_of(2) {
            ASYNC_MAX_INFLIGHT
        } else {
            0
        };
        let endpoints: Vec<SocketAddr> = shards.iter().map(|s| s.addr).collect();
        let engine = TxEngine::open_sharded(
            &tc_wal_dir,
            sharded_tx_config(endpoints, recover_inflight, TC_LOG_SEGMENT_BYTES),
            tx_config(),
        )
        .unwrap_or_else(|e| panic!("cycle {cycle} ({regime:?}) recovery open_sharded failed: {e}"));

        let prior_ids: Vec<u64> = oracle.records.keys().copied().collect();
        let cycle_ids: Vec<u64> = ev.submitted.keys().copied().collect();
        let max_local_seq = ev
            .submitted
            .keys()
            .map(|&id| id & 0xFFFF_FFFF)
            .max()
            .unwrap_or(0);
        // Probe both internal `local_seq` gaps (workers killed before SUBMIT) and IDs beyond max.
        let mut extra_probe_ids = Vec::new();
        for seq in 1..=max_local_seq.saturating_add(WORKERS as u64 + 2) {
            let id = (cycle << 32) | seq;
            if !ev.submitted.contains_key(&id) {
                extra_probe_ids.push(id);
            }
        }

        let snap = read_recovered_snapshot(&engine, &prior_ids, &cycle_ids, &extra_probe_ids);
        let (next_oracle, indet_committed) = verify_oracle_against_snapshot(&oracle, &ev, &snap)
            .unwrap_or_else(|err| {
                panic!(
                    "cycle {cycle} ({regime:?}) ORACLE FAILURE: {err} (acked={} submitted={} recovered_lsn={} max_acked_lsn={})",
                    ev.acked.len(),
                    ev.submitted.len(),
                    snap.current_lsn,
                    ev.max_acked_lsn
                )
            });

        // Verify all 4 shards agree on recovered LSN, identical higher fencing epoch, and the
        // original genesis `TC_META.tc_id` writer identity.
        let post_statuses: Vec<ShardStatus> = shards.iter().map(|s| probe_shard(s.addr)).collect();
        let new_epoch = last_epoch + 2; // One open by the worker and one by recovery.
        for st in &post_statuses {
            assert_eq!(
                st.current_lsn, snap.current_lsn,
                "cycle {cycle}: shard {} LSN {} != recovered {}",
                st.meta.shard_id, st.current_lsn, snap.current_lsn
            );
            assert_fence(&st.meta, new_epoch, genesis_writer_id);
        }
        last_epoch = new_epoch;

        drop(engine);

        // Genesis (200 accounts) already rolls `0.tlog` -> `1.tlog`, so require `min_lsn > 1`
        // to confirm post-genesis `.tlog` rollover and GC.
        if tc_log_min_segment_lsn(&tc_wal_dir).is_some_and(|min_lsn| min_lsn > 1) {
            tc_log_gc_observed = true;
        }

        oracle = next_oracle;
        current_lsn = snap.current_lsn;
        total_indeterminate_committed += indet_committed;
    }

    drop(shards);

    assert!(
        unshipped_kills > 0,
        "expected at least one acked-but-unshipped TC SIGKILL"
    );
    if cycles >= 2 {
        assert!(
            combined_tc_shard_kills > 0,
            "expected at least one combined TC + shard SIGKILL"
        );
    }
    assert!(total_acked_txs > 0, "expected acknowledged transactions");
    assert!(total_audits > 0, "expected live conservation audits");
    if cycles >= 4 {
        assert!(
            tc_log_gc_observed,
            "expected post-genesis TcLog segment rollover and GC across crash cycles"
        );
    }

    RunSummary {
        cycles,
        unshipped_kills,
        skewed_shard_kills,
        combined_tc_shard_kills,
        total_acked_txs,
        total_indeterminate_committed,
        total_audits,
        tc_log_gc_observed,
        final_lsn: current_lsn,
        final_epoch: last_epoch,
    }
}

fn run_negative_control(root: &Path) {
    let exe = env::current_exe().expect("current_exe");
    let (mut shards, tc_wal_dir, oracle, init_epoch, writer_id) =
        init_cluster_and_genesis(&exe, root);

    let (ev, was_unshipped, _skewed, _combined) =
        run_single_cycle(&exe, &mut shards, &tc_wal_dir, 1, 1, init_epoch, writer_id);
    assert!(was_unshipped, "negative control expected unshipped kill");
    assert!(
        !ev.acked.is_empty(),
        "negative control expected acked transactions"
    );

    let endpoints: Vec<SocketAddr> = shards.iter().map(|s| s.addr).collect();
    let engine = TxEngine::open_sharded(
        &tc_wal_dir,
        sharded_tx_config(endpoints, 0, TC_LOG_SEGMENT_BYTES),
        tx_config(),
    )
    .expect("negative control recovery");

    let cycle_ids: Vec<u64> = ev.submitted.keys().copied().collect();
    let snap = read_recovered_snapshot(&engine, &[], &cycle_ids, &[]);
    drop(engine);
    drop(shards);

    // Baseline must pass cleanly.
    verify_oracle_against_snapshot(&oracle, &ev, &snap)
        .expect("baseline recovery must pass oracle");

    // Mutant 1: drop an acknowledged tx record -> must fail with LOST ACKED TX.
    let (&acked_id, _) = ev.acked.iter().next().unwrap();
    let mut bad_missing = snap.clone();
    bad_missing.cycle_records.insert(acked_id, None);
    let err1 = verify_oracle_against_snapshot(&oracle, &ev, &bad_missing)
        .expect_err("oracle must catch lost acked tx");
    assert!(
        err1.contains("LOST ACKED TX"),
        "unexpected error for lost acked tx: {err1}"
    );

    // Mutant 2: perturb account 0 balance by +1 -> must fail with balance mismatch.
    let mut bad_bal = snap.clone();
    let orig = decode_bal(bad_bal.accounts[0].as_deref().unwrap()).unwrap();
    bad_bal.accounts[0] = Some(encode_bal(orig + 1).to_vec());
    let err2 = verify_oracle_against_snapshot(&oracle, &ev, &bad_bal)
        .expect_err("oracle must catch balance mismatch");
    assert!(
        err2.contains("balance mismatch"),
        "unexpected error for balance mismatch: {err2}"
    );

    // Mutant 3: resurrect/corrupt an aux key -> must fail with aux mismatch.
    let mut bad_aux = snap.clone();
    bad_aux.aux[0][0] = match bad_aux.aux[0][0] {
        Some(_) => None,
        None => Some(vec![0xEE; 16]),
    };
    let err3 = verify_oracle_against_snapshot(&oracle, &ev, &bad_aux)
        .expect_err("oracle must catch aux mismatch");
    assert!(
        err3.contains("aux(0,0) mismatch"),
        "unexpected error for aux mismatch: {err3}"
    );

    // Mutants 4 and 5: an aborted record appears immediately or on a later recovery.
    let mut ev_with_abort = ev.clone();
    let fake_abort_id = (1u64 << 32) | 0x7FFF_FFFF;
    let fake_spec = TxSpec {
        tx_id: fake_abort_id,
        from: 0,
        to: 1,
        amt: 1,
        worker: 0,
        slot: 0,
        aux_is_put: false,
        aux_fill: 0,
        aux_len: 0,
    };
    ev_with_abort.submitted.insert(fake_abort_id, fake_spec);
    ev_with_abort.aborted.insert(fake_abort_id);
    // An aborted record that was absent on the first recovery must stay absent.
    let mut absent = snap.clone();
    absent.cycle_records.insert(fake_abort_id, None);
    let (history, _) = verify_oracle_against_snapshot(&oracle, &ev_with_abort, &absent)
        .expect("absent aborted record");
    let mut later = absent;
    later.prior_records = std::mem::take(&mut later.cycle_records);
    let empty = CycleEvents::default();
    verify_oracle_against_snapshot(&history, &empty, &later).expect("unchanged prior records");
    later
        .prior_records
        .insert(fake_abort_id, Some(fake_spec.encode_record().to_vec()));
    let err = verify_oracle_against_snapshot(&history, &empty, &later)
        .expect_err("oracle must catch a resurrected record on a later recovery");
    assert!(err.contains("appeared after recovery"), "{err}");

    let mut bad_abort = snap;
    bad_abort
        .cycle_records
        .insert(fake_abort_id, Some(fake_spec.encode_record().to_vec()));
    let err4 = verify_oracle_against_snapshot(&oracle, &ev_with_abort, &bad_abort)
        .expect_err("oracle must catch phantom aborted tx");
    assert!(
        err4.contains("PHANTOM ABORTED TX"),
        "unexpected error for phantom aborted tx: {err4}"
    );

    println!(
        "tc_crash_test NEGATIVE CONTROL PASSED: caught lost_acked, balance_mismatch, aux_mismatch, phantom_aborted, resurrected_record"
    );
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    if let Some(first) = args.first() {
        match first.as_str() {
            "--shard-worker" => {
                run_shard_worker(&args[1..]);
                return;
            }
            "--tc-worker" => {
                run_tc_worker(&args[1..]);
                return;
            }
            _ => {}
        }
    }

    if args.is_empty() {
        eprintln!("Usage: tc_crash_test NEW_DIR [CYCLES | --negative-control]");
        process::exit(2);
    }

    let root = PathBuf::from(&args[0]);
    if root.exists() {
        eprintln!(
            "refusing to reuse existing directory {}; pass a fresh path",
            root.display()
        );
        process::exit(2);
    }
    fs::create_dir_all(&root).expect("create root dir");

    let t0 = Instant::now();
    if args.get(1).is_some_and(|a| a == "--negative-control") {
        run_negative_control(&root);
        let _ = fs::remove_dir_all(&root);
        return;
    }

    let cycles: u64 = args
        .get(1)
        .map(|s| s.parse().expect("cycles must be a positive integer"))
        .unwrap_or(8);
    assert!(cycles >= 1, "cycles must be >= 1");

    let summary = run_crash_oracle(&root, cycles);
    let _ = fs::remove_dir_all(&root);

    println!(
        "tc_crash_test PASSED: cycles={} unshipped_kills={} skewed_shard_kills={} combined_tc_shard_kills={} acked_txs={} indet_committed={} audits={} tc_log_gc={} final_lsn={} final_epoch={} elapsed={:.2}s",
        summary.cycles,
        summary.unshipped_kills,
        summary.skewed_shard_kills,
        summary.combined_tc_shard_kills,
        summary.total_acked_txs,
        summary.total_indeterminate_committed,
        summary.total_audits,
        summary.tc_log_gc_observed,
        summary.final_lsn,
        summary.final_epoch,
        t0.elapsed().as_secs_f64()
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[should_panic(expected = "max_acked_lsn=16, stalled_audit_lsn=0")]
    fn warmup_audit_cannot_satisfy_stall_even_if_ahead() {
        let mut ev = CycleEvents::default();
        for lsn in 9..=16 {
            parse_event_line(&format!("ACK {lsn} {lsn} {lsn} 8"), &mut ev);
        }
        parse_event_line("AUDIT 39", &mut ev);
        // An expired deadline also exercises the timeout diagnostic.
        wait_for_stall(&Mutex::new(ev), || Some(8), io::sink(), 8, Instant::now());
    }

    fn ack(acked: u64, confirmed: u64) -> CycleEvents {
        let mut ev = CycleEvents::default();
        parse_event_line(&format!("ACK 1 {acked} {acked} {confirmed}"), &mut ev);
        ev
    }

    #[test]
    #[should_panic(expected = "ACK lag 1 exceeds limit 0")]
    fn sync_ack_requires_all_shards() {
        assert_ack_bound(&ack(57, 57), 56, 0);
    }

    #[test]
    #[should_panic(expected = "ACK lag 9 exceeds limit 8")]
    fn async_ack_cannot_exceed_window_even_if_shards_catch_up() {
        assert_ack_bound(&ack(40, 31), 40, 8);
    }

    #[test]
    fn shard_may_be_ahead_of_last_observed_ack() {
        assert_ack_bound(&ack(10, 10), 11, 0);
        assert_ack_bound(&ack(40, 32), 32, 8);
    }

    fn shard_meta() -> ShardMeta {
        ShardMeta {
            cluster_id: CLUSTER_ID,
            shard_id: 3,
            num_shards: NUM_SHARDS as u32,
            topology_gen: 0,
            partition: PARTITION,
            coordinator_epoch: 4,
            last_writer_id: Some(42),
        }
    }

    #[test]
    #[should_panic(expected = "shard 3 fencing epoch")]
    fn restarted_shard_must_retain_epoch() {
        let mut meta = shard_meta();
        meta.coordinator_epoch = 0;
        assert_fence(&meta, 4, 42);
    }

    #[test]
    #[should_panic(expected = "shard 3 writer identity")]
    fn restarted_shard_must_retain_writer_id() {
        let mut meta = shard_meta();
        meta.last_writer_id = None;
        assert_fence(&meta, 4, 42);
    }
}
