#![forbid(unsafe_code)]

mod checker;

use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::io::{self, BufReader, BufWriter, Write};
use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ramdb::Config;
use ramdb_shard::proto::{Request, read_request, read_response, write_request, write_response};
use ramdb_shard::{ClusterConfig, PartitionConfig, ShardMeta, ShardServer, init_shard};
use ramdb_tx::{ShardedTxConfig, Tx, TxConfig, TxEngine, TxError};

use checker::{Anomaly, CheckSummary, EdgeKind, Op, Outcome, TxRecord, check_strict_serializable};

const NUM_SHARDS: u32 = 4;
const KEYS_PER_SHARD: usize = 2;
const NUM_KEYS: usize = (NUM_SHARDS as usize) * KEYS_PER_SHARD;
const DEFAULT_WORKERS: usize = 6;
const DEFAULT_OPS_PER_WORKER: usize = 36;
const DEFAULT_SEED: u64 = 0xE11E_0000_0001;
const CLUSTER_ID: u64 = 0xE11E_5441_5244;
const PARTITION: PartitionConfig = PartitionConfig {
    seed_k0: 0x1111_2222_3333_4444,
    seed_k1: 0x5555_6666_7777_8888,
    prefix_len: 0,
};

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let pid = std::process::id();
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("ramdb-tx-elle-{prefix}-{pid}-{nanos}-{n}"));
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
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

    fn next_usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }
}

struct EventClock(AtomicU64);

impl EventClock {
    fn new() -> Self {
        Self(AtomicU64::new(1))
    }

    fn tick(&self) -> u64 {
        self.0.fetch_add(1, Ordering::SeqCst)
    }
}

fn elle_seed() -> u64 {
    match env::var("RAMDB_ELLE_SEED") {
        Ok(raw) => {
            let trimmed = raw.trim().trim_start_matches("0x").trim_start_matches("0X");
            u64::from_str_radix(trimmed, 16)
                .unwrap_or_else(|e| panic!("invalid RAMDB_ELLE_SEED {raw:?}: {e}"))
        }
        Err(_) => DEFAULT_SEED,
    }
}

fn elle_ops_per_worker() -> usize {
    match env::var("RAMDB_ELLE_OPS") {
        Ok(raw) => {
            let n = raw
                .trim()
                .parse::<usize>()
                .unwrap_or_else(|e| panic!("invalid RAMDB_ELLE_OPS {raw:?}: {e}"));
            assert!(
                (4..=1000).contains(&n),
                "RAMDB_ELLE_OPS must be in 4..=1000 (got {n}); larger runs risk exceeding max_item_bytes per key"
            );
            n
        }
        Err(_) => DEFAULT_OPS_PER_WORKER,
    }
}

/// Select `NUM_KEYS` byte keys so `KEYS_PER_SHARD` keys route to each shard `0..NUM_SHARDS`.
fn build_partitioned_keys() -> Vec<Vec<u8>> {
    let mut by_shard: Vec<Vec<Vec<u8>>> = vec![Vec::new(); NUM_SHARDS as usize];
    let mut candidate: u32 = 0;
    while by_shard.iter().any(|v| v.len() < KEYS_PER_SHARD) {
        let key = format!("elle:{candidate}").into_bytes();
        let sid = PARTITION.shard_for(&key, NUM_SHARDS) as usize;
        if by_shard[sid].len() < KEYS_PER_SHARD {
            by_shard[sid].push(key);
        }
        candidate += 1;
    }
    let mut keys = Vec::with_capacity(NUM_KEYS);
    for slot in 0..KEYS_PER_SHARD {
        for shard_keys in &by_shard {
            keys.push(shard_keys[slot].clone());
        }
    }
    // Verify round-robin shard placement (`key i` maps to shard `i % NUM_SHARDS`).
    for (idx, k) in keys.iter().enumerate() {
        assert_eq!(
            PARTITION.shard_for(k, NUM_SHARDS) as usize,
            idx % NUM_SHARDS as usize
        );
    }
    keys
}

fn encode_list(vals: &[u64]) -> Vec<u8> {
    let mut out = Vec::with_capacity(vals.len() * 8);
    for &v in vals {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out
}

fn decode_list(raw: Option<&[u8]>) -> Vec<u64> {
    let Some(bytes) = raw else {
        return Vec::new();
    };
    let (chunks, rem) = bytes.as_chunks::<8>();
    assert!(
        rem.is_empty(),
        "corrupt list encoding: len {} not a multiple of 8",
        bytes.len()
    );
    chunks.iter().map(|&c| u64::from_le_bytes(c)).collect()
}

fn fast_db_cfg() -> Config {
    Config {
        initial_buckets: 1024,
        lock_shards: 16,
        write_heads: 4,
        wal_file_threshold: 64 * 1024,
        full_fsync: false,
        ..Config::default()
    }
}

fn elle_tx_cfg() -> TxConfig {
    TxConfig {
        // Small conflict table intentionally exercises conservative hash-collision handling.
        conflict_table_slots: 64,
        max_queued_commits: 1024,
        max_batch_txns: 64,
        max_retries: 32,
        auto_snapshot: false,
    }
}

struct TestCluster {
    root: TempDir,
    ring_capacity: usize,
    shard_dirs: Vec<PathBuf>,
    servers: Vec<Option<ShardServer>>,
    endpoints: Vec<SocketAddr>,
}

impl TestCluster {
    fn start(prefix: &str, ring_capacity: usize) -> Self {
        let root = TempDir::new(prefix);
        let mut shard_dirs = Vec::with_capacity(NUM_SHARDS as usize);
        let mut servers = Vec::with_capacity(NUM_SHARDS as usize);
        let mut endpoints = Vec::with_capacity(NUM_SHARDS as usize);

        for sid in 0..NUM_SHARDS {
            let dir = root.path().join(format!("shard-{sid}"));
            let meta = ShardMeta {
                cluster_id: CLUSTER_ID,
                shard_id: sid,
                num_shards: NUM_SHARDS,
                topology_gen: 1,
                partition: PARTITION,
                coordinator_epoch: 0,
                last_writer_id: None,
            };
            init_shard(&dir, meta, fast_db_cfg()).unwrap();
            let srv = ShardServer::start(
                &dir,
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                fast_db_cfg(),
                ring_capacity,
            )
            .unwrap();
            endpoints.push(srv.local_addr());
            servers.push(Some(srv));
            shard_dirs.push(dir);
        }

        Self {
            root,
            ring_capacity,
            shard_dirs,
            servers,
            endpoints,
        }
    }

    fn tc_wal_dir(&self) -> PathBuf {
        self.root.path().join("tc-wal")
    }

    fn sharded_cfg(&self, max_inflight_epochs: usize) -> ShardedTxConfig {
        self.sharded_cfg_with_endpoints(self.endpoints.clone(), max_inflight_epochs)
    }

    fn sharded_cfg_with_endpoints(
        &self,
        endpoints: Vec<SocketAddr>,
        max_inflight_epochs: usize,
    ) -> ShardedTxConfig {
        let cluster = ClusterConfig {
            cluster_id: CLUSTER_ID,
            topology_gen: 1,
            partition: PARTITION,
            endpoints,
            connect_timeout: Duration::from_secs(10),
            io_timeout: Duration::from_secs(20),
        };
        let mut cfg = ShardedTxConfig::new(cluster);
        cfg.read_pool_conns_per_shard = 8;
        cfg.tc_log_segment_bytes = 4096;
        cfg.full_fsync = false;
        cfg.max_inflight_epochs = max_inflight_epochs;
        cfg
    }

    fn stop_shard(&mut self, sid: usize) {
        if let Some(srv) = self.servers[sid].take() {
            srv.shutdown();
        }
    }

    /// Stop and restart every shard on its persisted directory to exercise full shard durability.
    fn restart_all(&mut self) {
        for sid in 0..self.servers.len() {
            self.stop_shard(sid);
        }
        for sid in 0..self.servers.len() {
            let srv = ShardServer::start(
                &self.shard_dirs[sid],
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                fast_db_cfg(),
                self.ring_capacity,
            )
            .unwrap();
            self.endpoints[sid] = srv.local_addr();
            self.servers[sid] = Some(srv);
        }
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        for sid in 0..self.servers.len() {
            self.stop_shard(sid);
        }
    }
}

struct ProxyLifecycle {
    stopped: bool,
    streams: Vec<TcpStream>,
}

struct ProxyControl {
    apply_delay: Duration,
    stop: AtomicBool,
    lifecycle: Mutex<ProxyLifecycle>,
}

impl ProxyControl {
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

/// Safe TCP relay that delays only `Request::ApplyBlock` frames before forwarding them to the
/// upstream shard, letting concurrent async-mode readers reliably observe `dc_base < read_ts`
/// and exercise the `TcOverlay` + `ShardReadPool` merge path.
struct DelayApplyProxy {
    addr: SocketAddr,
    ctrl: Arc<ProxyControl>,
    accept_thread: Option<JoinHandle<()>>,
}

impl DelayApplyProxy {
    fn start(upstream: SocketAddr, apply_delay: Duration) -> Self {
        let listener =
            TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();

        let ctrl = Arc::new(ProxyControl {
            apply_delay,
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
                        thread::sleep(Duration::from_millis(2));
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

    fn addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Drop for DelayApplyProxy {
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

    // No short read timeout on `client_r`: teardown shuts down registered sockets atomically via
    // `ProxyControl::stop_and_shutdown`, avoiding mid-frame timeout desync.
    while !ctrl.stop.load(Ordering::Acquire) {
        let Ok(Some(req)) = read_request(&mut client_r) else {
            break;
        };
        if matches!(req, Request::ApplyBlock { .. }) && !ctrl.apply_delay.is_zero() {
            thread::sleep(ctrl.apply_delay);
            if ctrl.stop.load(Ordering::Acquire) {
                break;
            }
        }
        if write_request(&mut up_w, &req).is_err() || up_w.flush().is_err() {
            break;
        }
        let Ok(resp) = read_response(&mut up_r) else {
            break;
        };
        if write_response(&mut client_w, &resp).is_err() || client_w.flush().is_err() {
            break;
        }
    }
}

#[derive(Clone, Copy)]
enum PlannedOp {
    Read(usize),
    Append(usize, u64),
}

fn gen_planned_tx(rng: &mut SplitMix64, next_val: &AtomicU64) -> Vec<PlannedOp> {
    let roll = rng.next_usize(100);
    let mut ops = Vec::with_capacity(4);
    if roll < 35 {
        // Read-only transaction (2..=4 keys) exercising the zero-fsync fast path.
        let count = 2 + rng.next_usize(3);
        let mut chosen = BTreeSet::new();
        while chosen.len() < count {
            chosen.insert(rng.next_usize(NUM_KEYS));
        }
        for k in chosen {
            ops.push(PlannedOp::Read(k));
        }
    } else if roll < 90 {
        // Mixed read + append transaction (1..=2 reads + 1..=2 appends), occasionally repeating a
        // key to test repeatable reads, RYOW, and multi-append atomicity (`G1b`).
        let r_count = 1 + rng.next_usize(2);
        let a_count = 1 + rng.next_usize(2);
        let mut first_append_key = None;
        for _ in 0..r_count {
            ops.push(PlannedOp::Read(rng.next_usize(NUM_KEYS)));
        }
        for _ in 0..a_count {
            let k = if let Some(prev) = first_append_key
                && rng.next_usize(4) == 0
            {
                prev
            } else {
                rng.next_usize(NUM_KEYS)
            };
            first_append_key.get_or_insert(k);
            let v = next_val.fetch_add(1, Ordering::Relaxed);
            ops.push(PlannedOp::Append(k, v));
        }
        // Occasionally add a trailing read of an appended key to check RYOW.
        if let Some(k) = first_append_key
            && rng.next_usize(3) == 0
        {
            ops.push(PlannedOp::Read(k));
        }
    } else {
        // Multi-key append-only transaction across 2..=3 keys.
        let count = 2 + rng.next_usize(2);
        for _ in 0..count {
            let k = rng.next_usize(NUM_KEYS);
            let v = next_val.fetch_add(1, Ordering::Relaxed);
            ops.push(PlannedOp::Append(k, v));
        }
    }
    ops
}

#[derive(Default)]
struct ReadModeCounts {
    batched_ro_get_many: AtomicUsize,
    single_get: AtomicUsize,
    single_get_with: AtomicUsize,
    single_get_many: AtomicUsize,
    overlay_lagged_txs: AtomicUsize,
}

impl ReadModeCounts {
    fn assert_all_exercised(&self, label: &str) {
        assert!(
            self.batched_ro_get_many.load(Ordering::Relaxed) > 0,
            "{label}: batched read-only get_many never succeeded"
        );
        assert!(
            self.single_get.load(Ordering::Relaxed) > 0,
            "{label}: tx.get never succeeded"
        );
        assert!(
            self.single_get_with.load(Ordering::Relaxed) > 0,
            "{label}: tx.get_with never succeeded"
        );
        assert!(
            self.single_get_many.load(Ordering::Relaxed) > 0,
            "{label}: single-key tx.get_many never succeeded"
        );
    }
}

fn read_key_with_mode(
    tx: &mut Tx,
    key: &[u8],
    mode: usize,
    counts: &ReadModeCounts,
) -> ramdb_tx::Result<Vec<u64>> {
    match mode % 3 {
        0 => {
            let v = decode_list(tx.get(key)?.as_deref());
            counts.single_get.fetch_add(1, Ordering::Relaxed);
            Ok(v)
        }
        1 => {
            let v = tx.get_with(key, decode_list)?;
            counts.single_get_with.fetch_add(1, Ordering::Relaxed);
            Ok(v)
        }
        _ => {
            let vals = tx.get_many(&[key])?;
            assert_eq!(vals.len(), 1, "single-key get_many returned wrong length");
            counts.single_get_many.fetch_add(1, Ordering::Relaxed);
            Ok(decode_list(vals[0].as_deref()))
        }
    }
}

fn abort_record(
    tx_id: usize,
    invoke_ts: u64,
    clock: &EventClock,
    mut recorded_ops: Vec<Op>,
    remaining: &[PlannedOp],
) -> TxRecord {
    for &rem in remaining {
        recorded_ops.push(match rem {
            PlannedOp::Read(key) => Op::Read {
                key,
                observed: None,
            },
            PlannedOp::Append(key, val) => Op::Append {
                key,
                val,
                observed_before: None,
            },
        });
    }
    TxRecord {
        id: tx_id,
        invoke_ts,
        complete_ts: Some(clock.tick()),
        ops: recorded_ops,
        outcome: Outcome::Abort,
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_tx(
    engine: &TxEngine,
    keys: &[Vec<u8>],
    clock: &EventClock,
    tx_id: usize,
    planned: &[PlannedOp],
    read_mode_seed: usize,
    allow_fault_errors: bool,
    read_counts: &ReadModeCounts,
) -> TxRecord {
    let invoke_ts = clock.tick();
    let tx = match engine.begin() {
        Ok(tx) => {
            // `dc_confirmed_lsn` is monotonically non-decreasing, so `dc_base <= dc_after`.
            // Observing `tx.read_lsn() > dc_after` proves `dc_base < read_ts` at snapshot pin.
            if tx.read_lsn() > engine.stats().dc_confirmed_lsn {
                read_counts
                    .overlay_lagged_txs
                    .fetch_add(1, Ordering::Relaxed);
            }
            tx
        }
        Err(TxError::EnginePoisoned(_)) if allow_fault_errors => {
            return abort_record(tx_id, invoke_ts, clock, Vec::new(), planned);
        }
        Err(e) => panic!("unexpected begin() error: {e}"),
    };
    execute_started_tx(
        tx,
        invoke_ts,
        keys,
        clock,
        tx_id,
        planned,
        read_mode_seed,
        allow_fault_errors,
        read_counts,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_started_tx(
    mut tx: Tx,
    invoke_ts: u64,
    keys: &[Vec<u8>],
    clock: &EventClock,
    tx_id: usize,
    planned: &[PlannedOp],
    read_mode_seed: usize,
    allow_fault_errors: bool,
    read_counts: &ReadModeCounts,
) -> TxRecord {
    let mut recorded_ops: Vec<Op> = Vec::with_capacity(planned.len());

    // If the entire transaction is read-only and `read_mode_seed` is even, batch via `get_many`
    // to exercise pipelined cross-shard multi-key reads alongside single-key `get`/`get_with`.
    let all_reads = planned.iter().all(|p| matches!(p, PlannedOp::Read(_)));
    if all_reads && read_mode_seed.is_multiple_of(2) {
        let key_indices: Vec<usize> = planned
            .iter()
            .map(|p| match *p {
                PlannedOp::Read(k) => k,
                PlannedOp::Append(_, _) => unreachable!(),
            })
            .collect();
        let key_refs: Vec<&[u8]> = key_indices.iter().map(|&k| keys[k].as_slice()).collect();
        match tx.get_many(&key_refs) {
            Ok(vals) => {
                assert_eq!(
                    vals.len(),
                    key_indices.len(),
                    "batched get_many returned wrong length"
                );
                read_counts
                    .batched_ro_get_many
                    .fetch_add(1, Ordering::Relaxed);
                for (&k, raw) in key_indices.iter().zip(vals) {
                    recorded_ops.push(Op::Read {
                        key: k,
                        observed: Some(decode_list(raw.as_deref())),
                    });
                }
            }
            Err(TxError::SnapshotExpired | TxError::Overloaded(_)) => {
                return abort_record(tx_id, invoke_ts, clock, recorded_ops, planned);
            }
            Err(TxError::ReadIo(_) | TxError::EnginePoisoned(_)) if allow_fault_errors => {
                return abort_record(tx_id, invoke_ts, clock, recorded_ops, planned);
            }
            Err(e) => panic!("unexpected get_many() error: {e}"),
        }
    } else {
        for (i, &p) in planned.iter().enumerate() {
            match p {
                PlannedOp::Read(k) => {
                    match read_key_with_mode(&mut tx, &keys[k], read_mode_seed + i, read_counts) {
                        Ok(list) => recorded_ops.push(Op::Read {
                            key: k,
                            observed: Some(list),
                        }),
                        Err(TxError::SnapshotExpired | TxError::Overloaded(_)) => {
                            return abort_record(
                                tx_id,
                                invoke_ts,
                                clock,
                                recorded_ops,
                                &planned[i..],
                            );
                        }
                        Err(TxError::ReadIo(_) | TxError::EnginePoisoned(_))
                            if allow_fault_errors =>
                        {
                            return abort_record(
                                tx_id,
                                invoke_ts,
                                clock,
                                recorded_ops,
                                &planned[i..],
                            );
                        }
                        Err(e) => panic!("unexpected read error: {e}"),
                    }
                }
                PlannedOp::Append(k, val) => {
                    let mut list = match read_key_with_mode(
                        &mut tx,
                        &keys[k],
                        read_mode_seed + i,
                        read_counts,
                    ) {
                        Ok(l) => l,
                        Err(TxError::SnapshotExpired | TxError::Overloaded(_)) => {
                            return abort_record(
                                tx_id,
                                invoke_ts,
                                clock,
                                recorded_ops,
                                &planned[i..],
                            );
                        }
                        Err(TxError::ReadIo(_) | TxError::EnginePoisoned(_))
                            if allow_fault_errors =>
                        {
                            return abort_record(
                                tx_id,
                                invoke_ts,
                                clock,
                                recorded_ops,
                                &planned[i..],
                            );
                        }
                        Err(e) => panic!("unexpected append pre-read error: {e}"),
                    };
                    let before = list.clone();
                    list.push(val);
                    tx.put(&keys[k], &encode_list(&list))
                        .expect("put list append");
                    recorded_ops.push(Op::Append {
                        key: k,
                        val,
                        observed_before: Some(before),
                    });
                }
            }
        }
    }

    match tx.commit() {
        Ok(_lsn) => TxRecord {
            id: tx_id,
            invoke_ts,
            complete_ts: Some(clock.tick()),
            ops: recorded_ops,
            outcome: Outcome::Ok,
        },
        Err(TxError::CommitUnknown(_)) if allow_fault_errors => TxRecord {
            id: tx_id,
            invoke_ts,
            complete_ts: None,
            ops: recorded_ops,
            outcome: Outcome::Indeterminate,
        },
        Err(TxError::Conflict | TxError::SnapshotExpired | TxError::Overloaded(_)) => {
            abort_record(tx_id, invoke_ts, clock, recorded_ops, &[])
        }
        Err(TxError::ReadIo(_) | TxError::EnginePoisoned(_)) if allow_fault_errors => {
            abort_record(tx_id, invoke_ts, clock, recorded_ops, &[])
        }
        Err(e) => panic!("unexpected commit() error: {e}"),
    }
}

/// Run a timed full read-only scan of all keys `0..NUM_KEYS` and return both the raw lists and a
/// timed `TxRecord` to append to the Elle history.
fn timed_full_scan(
    engine: &TxEngine,
    keys: &[Vec<u8>],
    clock: &EventClock,
    next_tx_id: &AtomicUsize,
) -> (Vec<Vec<u64>>, TxRecord) {
    let tx_id = next_tx_id.fetch_add(1, Ordering::Relaxed);
    let invoke_ts = clock.tick();
    let mut tx = engine.begin().expect("scan begin");
    let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let raw = tx.get_many(&key_refs).expect("scan get_many");
    assert_eq!(raw.len(), keys.len(), "scan get_many returned wrong length");
    tx.commit().expect("scan commit");
    let complete_ts = clock.tick();
    let lists: Vec<Vec<u64>> = raw.iter().map(|v| decode_list(v.as_deref())).collect();
    let ops = lists
        .iter()
        .enumerate()
        .map(|(k, l)| Op::Read {
            key: k,
            observed: Some(l.clone()),
        })
        .collect();
    let rec = TxRecord {
        id: tx_id,
        invoke_ts,
        complete_ts: Some(complete_ts),
        ops,
        outcome: Outcome::Ok,
    };
    (lists, rec)
}

#[allow(clippy::too_many_arguments)]
fn run_concurrent_wave(
    engine: &Arc<TxEngine>,
    keys: &Arc<Vec<Vec<u8>>>,
    clock: &Arc<EventClock>,
    next_tx_id: &Arc<AtomicUsize>,
    next_val: &Arc<AtomicU64>,
    seed: u64,
    workers: usize,
    ops_per_worker: usize,
    read_counts: &Arc<ReadModeCounts>,
) -> Vec<TxRecord> {
    let barrier = Arc::new(Barrier::new(workers));
    let records = Arc::new(Mutex::new(Vec::with_capacity(workers * ops_per_worker)));
    let mut handles = Vec::with_capacity(workers);

    for wid in 0..workers {
        let eng = Arc::clone(engine);
        let ks = Arc::clone(keys);
        let clk = Arc::clone(clock);
        let tx_ids = Arc::clone(next_tx_id);
        let vals = Arc::clone(next_val);
        let bar = Arc::clone(&barrier);
        let recs = Arc::clone(&records);
        let rc = Arc::clone(read_counts);
        handles.push(thread::spawn(move || {
            let mut rng = SplitMix64(seed ^ ((wid as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)));
            let mut local = Vec::with_capacity(ops_per_worker);
            bar.wait();
            for step in 0..ops_per_worker {
                let tx_id = tx_ids.fetch_add(1, Ordering::Relaxed);
                let planned = gen_planned_tx(&mut rng, &vals);
                let rec = execute_tx(&eng, &ks, &clk, tx_id, &planned, wid + step, false, &rc);
                local.push(rec);
            }
            recs.lock().unwrap().extend(local);
        }));
    }

    for h in handles {
        h.join().expect("elle worker panicked");
    }
    Arc::try_unwrap(records).unwrap().into_inner().unwrap()
}

fn count_committed_appends(records: &[TxRecord]) -> usize {
    records
        .iter()
        .filter(|tx| tx.outcome == Outcome::Ok)
        .flat_map(|tx| &tx.ops)
        .filter(|op| matches!(op, Op::Append { .. }))
        .count()
}

fn assert_strict_serializable_or_dump(
    label: &str,
    base_seed: u64,
    seed: u64,
    history: &[TxRecord],
    final_state: &[Vec<u64>],
) -> CheckSummary {
    match check_strict_serializable(NUM_KEYS, history, final_state) {
        Ok(summary) => summary,
        Err(anomaly) => {
            let dump = checker::format_history_summary(history, final_state);
            panic!(
                "ELLE STRICT-SERIALIZABILITY FAILURE in {label} (RAMDB_ELLE_SEED={base_seed:#x}, run_seed={seed:#x}): {anomaly}\n\n{dump}"
            );
        }
    }
}

/// Verify every `Outcome::Ok` append in `history` is present in `state`.
fn assert_acked_present(label: &str, history: &[TxRecord], state: &[Vec<u64>]) {
    let mut present = BTreeSet::new();
    for (k, list) in state.iter().enumerate() {
        for &v in list {
            present.insert((k, v));
        }
    }
    for tx in history {
        if tx.outcome == Outcome::Ok {
            for op in &tx.ops {
                if let Op::Append { key, val, .. } = *op {
                    assert!(
                        present.contains(&(key, val)),
                        "{label}: acknowledged append val {val} on k{key} from tx {} missing",
                        tx.id
                    );
                }
            }
        }
    }
}

/// Separate durability verification across close + reopen: assert `post_reopen_state` matches
/// `pre_close_state` byte-for-byte and contains every `Outcome::Ok` append in `history`.
fn assert_acked_durability(
    label: &str,
    history: &[TxRecord],
    pre_close_state: &[Vec<u64>],
    post_reopen_state: &[Vec<u64>],
) {
    assert_eq!(
        post_reopen_state, pre_close_state,
        "{label}: post-reopen state diverged from pre-close state"
    );
    assert_acked_present(label, history, post_reopen_state);
}

#[test]
fn elle_local_strict_serializability() {
    let base_seed = elle_seed();
    let seed = base_seed;
    let ops_per_worker = elle_ops_per_worker();
    let dir = TempDir::new("local");
    let keys = Arc::new(build_partitioned_keys());
    let clock = Arc::new(EventClock::new());
    let next_tx_id = Arc::new(AtomicUsize::new(1));
    let next_val = Arc::new(AtomicU64::new(1));
    let read_counts = Arc::new(ReadModeCounts::default());

    let engine = Arc::new(TxEngine::open_local(dir.path(), fast_db_cfg(), elle_tx_cfg()).unwrap());
    let mut history = run_concurrent_wave(
        &engine,
        &keys,
        &clock,
        &next_tx_id,
        &next_val,
        seed,
        DEFAULT_WORKERS,
        ops_per_worker,
        &read_counts,
    );
    let (final_state, final_scan) = timed_full_scan(&engine, &keys, &clock, &next_tx_id);
    history.push(final_scan);

    let summary =
        assert_strict_serializable_or_dump("local", base_seed, seed, &history, &final_state);
    assert!(count_committed_appends(&history) > 0);
    assert!(summary.ww_edges > 0 && summary.wr_edges > 0 && summary.rt_edges > 0);
    if ops_per_worker >= 16 {
        read_counts.assert_all_exercised("local");
    }

    // Separate durability check across clean close + reopen.
    drop(engine);
    let reopened = TxEngine::open_local(dir.path(), fast_db_cfg(), elle_tx_cfg()).unwrap();
    let (reopened_state, _) = timed_full_scan(&reopened, &keys, &clock, &next_tx_id);
    assert_acked_durability("local", &history, &final_state, &reopened_state);
}

#[test]
fn elle_sync_sharded_strict_serializability() {
    let base_seed = elle_seed();
    let seed = base_seed.wrapping_add(1);
    let ops_per_worker = elle_ops_per_worker();
    let mut cluster = TestCluster::start("sync", 64);
    let keys = Arc::new(build_partitioned_keys());
    let clock = Arc::new(EventClock::new());
    let next_tx_id = Arc::new(AtomicUsize::new(1));
    let next_val = Arc::new(AtomicU64::new(1));
    let read_counts = Arc::new(ReadModeCounts::default());

    let engine = Arc::new(
        TxEngine::open_sharded(cluster.tc_wal_dir(), cluster.sharded_cfg(0), elle_tx_cfg())
            .unwrap(),
    );
    let mut history = run_concurrent_wave(
        &engine,
        &keys,
        &clock,
        &next_tx_id,
        &next_val,
        seed,
        DEFAULT_WORKERS,
        ops_per_worker,
        &read_counts,
    );
    let (final_state, final_scan) = timed_full_scan(&engine, &keys, &clock, &next_tx_id);
    history.push(final_scan);

    let summary =
        assert_strict_serializable_or_dump("sync-sharded", base_seed, seed, &history, &final_state);
    assert!(count_committed_appends(&history) > 0);
    assert!(summary.ww_edges > 0 && summary.wr_edges > 0 && summary.rt_edges > 0);
    if ops_per_worker >= 16 {
        read_counts.assert_all_exercised("sync-sharded");
    }

    // Separate durability check across full 4-shard restart + TC reopen.
    drop(engine);
    cluster.restart_all();
    let reopened =
        TxEngine::open_sharded(cluster.tc_wal_dir(), cluster.sharded_cfg(0), elle_tx_cfg())
            .unwrap();
    let (reopened_state, _) = timed_full_scan(&reopened, &keys, &clock, &next_tx_id);
    assert_acked_durability("sync-sharded", &history, &final_state, &reopened_state);
}

#[test]
fn elle_async_sharded_strict_serializability() {
    let base_seed = elle_seed();
    let seed = base_seed.wrapping_add(2);
    let ops_per_worker = elle_ops_per_worker();
    let mut cluster = TestCluster::start("async", 64);
    let keys = Arc::new(build_partitioned_keys());
    let clock = Arc::new(EventClock::new());
    let next_tx_id = Arc::new(AtomicUsize::new(1));
    let next_val = Arc::new(AtomicU64::new(1));
    let read_counts = Arc::new(ReadModeCounts::default());

    // Delay only `ApplyBlock` to shard 0 so concurrent transactions reliably pin snapshots with
    // `dc_base < read_ts` and merge `TcOverlay` with `ShardReadPool`.
    let proxy = DelayApplyProxy::start(cluster.endpoints[0], Duration::from_millis(3));
    let mut endpoints = cluster.endpoints.clone();
    endpoints[0] = proxy.addr();

    let engine = Arc::new(
        TxEngine::open_sharded(
            cluster.tc_wal_dir(),
            cluster.sharded_cfg_with_endpoints(endpoints, 16),
            elle_tx_cfg(),
        )
        .unwrap(),
    );
    let mut history = run_concurrent_wave(
        &engine,
        &keys,
        &clock,
        &next_tx_id,
        &next_val,
        seed,
        DEFAULT_WORKERS,
        ops_per_worker,
        &read_counts,
    );
    let (final_state, final_scan) = timed_full_scan(&engine, &keys, &clock, &next_tx_id);
    history.push(final_scan);

    let summary = assert_strict_serializable_or_dump(
        "async-sharded",
        base_seed,
        seed,
        &history,
        &final_state,
    );
    assert!(count_committed_appends(&history) > 0);
    assert!(summary.ww_edges > 0 && summary.wr_edges > 0 && summary.rt_edges > 0);
    if ops_per_worker >= 16 {
        read_counts.assert_all_exercised("async-sharded");
    }
    assert!(
        read_counts.overlay_lagged_txs.load(Ordering::Relaxed) > 0,
        "async-sharded: expected transactions to pin lagged overlay snapshots (dc_base < read_ts)"
    );

    // Separate durability check across full 4-shard restart + TC reopen.
    drop(engine);
    drop(proxy);
    cluster.restart_all();
    let reopened =
        TxEngine::open_sharded(cluster.tc_wal_dir(), cluster.sharded_cfg(16), elle_tx_cfg())
            .unwrap();
    let (reopened_state, _) = timed_full_scan(&reopened, &keys, &clock, &next_tx_id);
    assert_acked_durability("async-sharded", &history, &final_state, &reopened_state);
}

#[test]
fn elle_sync_sharded_commit_unknown_recovery_and_durability() {
    let base_seed = elle_seed();
    let seed = base_seed.wrapping_add(3);
    let wave_ops = (elle_ops_per_worker() / 2).max(12);
    let mut cluster = TestCluster::start("sync-unknown", 64);
    let keys = Arc::new(build_partitioned_keys());
    let clock = Arc::new(EventClock::new());
    let next_tx_id = Arc::new(AtomicUsize::new(1));
    let next_val = Arc::new(AtomicU64::new(1));
    let read_counts = Arc::new(ReadModeCounts::default());

    let engine = Arc::new(
        TxEngine::open_sharded(cluster.tc_wal_dir(), cluster.sharded_cfg(0), elle_tx_cfg())
            .unwrap(),
    );
    let mut history = run_concurrent_wave(
        &engine,
        &keys,
        &clock,
        &next_tx_id,
        &next_val,
        seed,
        4,
        wave_ops,
        &read_counts,
    );

    // Deterministic `CommitUnknown`: prepare a 2-key cross-shard append (k0 on shard 0, k1 on
    // shard 1), stop shard 0 right before commit, and require `TxError::CommitUnknown`.
    let unknown_tx_id = next_tx_id.fetch_add(1, Ordering::Relaxed);
    let unknown_v0 = next_val.fetch_add(1, Ordering::Relaxed);
    let unknown_v1 = next_val.fetch_add(1, Ordering::Relaxed);
    let unknown_inv = clock.tick();
    let mut unknown_tx = engine.begin().expect("begin unknown tx");
    let before0 = decode_list(unknown_tx.get(&keys[0]).unwrap().as_deref());
    let before1 = decode_list(unknown_tx.get(&keys[1]).unwrap().as_deref());
    let mut next0 = before0.clone();
    next0.push(unknown_v0);
    let mut next1 = before1.clone();
    next1.push(unknown_v1);
    unknown_tx.put(&keys[0], &encode_list(&next0)).unwrap();
    unknown_tx.put(&keys[1], &encode_list(&next1)).unwrap();

    cluster.stop_shard(0);
    let err = unknown_tx
        .commit()
        .expect_err("stopping shard 0 mid-sync-commit must return CommitUnknown");
    assert!(
        matches!(err, TxError::CommitUnknown(_)),
        "expected CommitUnknown, got {err:?}"
    );
    history.push(TxRecord {
        id: unknown_tx_id,
        invoke_ts: unknown_inv,
        complete_ts: None,
        ops: vec![
            Op::Append {
                key: 0,
                val: unknown_v0,
                observed_before: Some(before0),
            },
            Op::Append {
                key: 1,
                val: unknown_v1,
                observed_before: Some(before1),
            },
        ],
        outcome: Outcome::Indeterminate,
    });

    // Restart all 4 shards and reopen TC. Scan immediately BEFORE follow-up writes to resolve
    // the CommitUnknown outcome and verify TC log replay + durability.
    drop(engine);
    cluster.restart_all();
    let recovered = Arc::new(
        TxEngine::open_sharded(cluster.tc_wal_dir(), cluster.sharded_cfg(0), elle_tx_cfg())
            .unwrap(),
    );
    let (post_recovery_state, recovery_scan) =
        timed_full_scan(&recovered, &keys, &clock, &next_tx_id);
    // Sync mode persisted the epoch to TcLog before commit_block failed, so recovery MUST replay it.
    assert!(
        post_recovery_state[0].contains(&unknown_v0)
            && post_recovery_state[1].contains(&unknown_v1),
        "sync CommitUnknown tx persisted in TcLog must be replayed on reopen"
    );
    history.push(recovery_scan);
    assert_acked_present("sync-unknown-post-recovery", &history, &post_recovery_state);

    // Continue writing after recovery on the same monotonic clock and verify the combined history.
    let follow_up = run_concurrent_wave(
        &recovered,
        &keys,
        &clock,
        &next_tx_id,
        &next_val,
        seed.wrapping_add(100),
        4,
        wave_ops,
        &read_counts,
    );
    assert!(
        count_committed_appends(&follow_up) > 0,
        "sync-unknown: expected at least one committed append in post-recovery wave"
    );
    history.extend(follow_up);
    let (final_state, final_scan) = timed_full_scan(&recovered, &keys, &clock, &next_tx_id);
    history.push(final_scan);

    let summary =
        assert_strict_serializable_or_dump("sync-unknown", base_seed, seed, &history, &final_state);
    assert_eq!(summary.indeterminate_committed, 1);
    assert_eq!(summary.indeterminate_aborted, 0);
    read_counts.assert_all_exercised("sync-unknown");

    drop(recovered);
    cluster.restart_all();
    let final_reopen =
        TxEngine::open_sharded(cluster.tc_wal_dir(), cluster.sharded_cfg(0), elle_tx_cfg())
            .unwrap();
    let (reopened_state, _) = timed_full_scan(&final_reopen, &keys, &clock, &next_tx_id);
    assert_acked_durability(
        "sync-unknown-final",
        &history,
        &final_state,
        &reopened_state,
    );
}

#[test]
fn elle_async_sharded_shipper_poison_recovery_and_durability() {
    let base_seed = elle_seed();
    let seed = base_seed.wrapping_add(4);
    let wave_ops = (elle_ops_per_worker() / 2).max(12);
    let mut cluster = TestCluster::start("async-poison", 64);
    let keys = Arc::new(build_partitioned_keys());
    let clock = Arc::new(EventClock::new());
    let next_tx_id = Arc::new(AtomicUsize::new(1));
    let next_val = Arc::new(AtomicU64::new(1));
    let read_counts = Arc::new(ReadModeCounts::default());

    // `max_inflight_epochs = 1` gives deterministic drain -> ack-before-poison -> shipper poison.
    let engine = Arc::new(
        TxEngine::open_sharded(cluster.tc_wal_dir(), cluster.sharded_cfg(1), elle_tx_cfg())
            .unwrap(),
    );
    let mut history = run_concurrent_wave(
        &engine,
        &keys,
        &clock,
        &next_tx_id,
        &next_val,
        seed,
        4,
        wave_ops,
        &read_counts,
    );

    // Wait for async shipper to drain the overlay before stopping shard 0.
    let drain_deadline = Instant::now() + Duration::from_secs(10);
    while engine.stats().dc_confirmed_lsn < engine.stats().current_lsn {
        assert!(
            Instant::now() < drain_deadline,
            "timed out waiting for async overlay drain"
        );
        thread::sleep(Duration::from_millis(2));
    }

    // Prepare a 2-key cross-shard append, stop shard 0, commit -> must acknowledge via TcLog,
    // then the background shipper must poison the engine.
    let acked_tx_id = next_tx_id.fetch_add(1, Ordering::Relaxed);
    let acked_v0 = next_val.fetch_add(1, Ordering::Relaxed);
    let acked_v1 = next_val.fetch_add(1, Ordering::Relaxed);
    let acked_inv = clock.tick();
    let mut acked_tx = engine.begin().expect("begin async acked tx");
    let before0 = decode_list(acked_tx.get(&keys[0]).unwrap().as_deref());
    let before1 = decode_list(acked_tx.get(&keys[1]).unwrap().as_deref());
    let mut next0 = before0.clone();
    next0.push(acked_v0);
    let mut next1 = before1.clone();
    next1.push(acked_v1);
    acked_tx.put(&keys[0], &encode_list(&next0)).unwrap();
    acked_tx.put(&keys[1], &encode_list(&next1)).unwrap();

    cluster.stop_shard(0);
    acked_tx.commit().expect(
        "async commit with drained overlay must ack on TcLog before shipper hits dead shard",
    );
    history.push(TxRecord {
        id: acked_tx_id,
        invoke_ts: acked_inv,
        complete_ts: Some(clock.tick()),
        ops: vec![
            Op::Append {
                key: 0,
                val: acked_v0,
                observed_before: Some(before0),
            },
            Op::Append {
                key: 1,
                val: acked_v1,
                observed_before: Some(before1),
            },
        ],
        outcome: Outcome::Ok,
    });

    // Wait for the background shipper to fail and poison the engine.
    let poison_deadline = Instant::now() + Duration::from_secs(10);
    while !engine.stats().poisoned {
        assert!(
            Instant::now() < poison_deadline,
            "timed out waiting for async shipper poison"
        );
        thread::sleep(Duration::from_millis(2));
    }

    // Verify a post-poison transaction is rejected as Abort (`EnginePoisoned`) and leaves no trace.
    let rejected_tx_id = next_tx_id.fetch_add(1, Ordering::Relaxed);
    let rejected_val = next_val.fetch_add(1, Ordering::Relaxed);
    let rejected = execute_tx(
        &engine,
        &keys,
        &clock,
        rejected_tx_id,
        &[PlannedOp::Append(2, rejected_val)],
        0,
        true,
        &read_counts,
    );
    assert_eq!(rejected.outcome, Outcome::Abort);
    history.push(rejected);

    // Restart all 4 shards, reopen TC, and scan immediately BEFORE follow-up writes.
    drop(engine);
    cluster.restart_all();
    let recovered = Arc::new(
        TxEngine::open_sharded(cluster.tc_wal_dir(), cluster.sharded_cfg(16), elle_tx_cfg())
            .unwrap(),
    );
    let (post_recovery_state, recovery_scan) =
        timed_full_scan(&recovered, &keys, &clock, &next_tx_id);
    assert!(
        post_recovery_state[0].contains(&acked_v0) && post_recovery_state[1].contains(&acked_v1),
        "async acked tx must be replayed from TcLog on recovery"
    );
    assert!(
        !post_recovery_state[2].contains(&rejected_val),
        "post-poison rejected append must not appear after recovery"
    );
    history.push(recovery_scan);
    assert_acked_present("async-poison-post-recovery", &history, &post_recovery_state);

    // Continue writing after recovery on the same monotonic clock and check the combined history.
    let follow_up = run_concurrent_wave(
        &recovered,
        &keys,
        &clock,
        &next_tx_id,
        &next_val,
        seed.wrapping_add(200),
        4,
        wave_ops,
        &read_counts,
    );
    assert!(
        count_committed_appends(&follow_up) > 0,
        "async-poison: expected at least one committed append in post-recovery wave"
    );
    history.extend(follow_up);
    let (final_state, final_scan) = timed_full_scan(&recovered, &keys, &clock, &next_tx_id);
    history.push(final_scan);

    let _summary =
        assert_strict_serializable_or_dump("async-poison", base_seed, seed, &history, &final_state);
    read_counts.assert_all_exercised("async-poison");

    drop(recovered);
    cluster.restart_all();
    let final_reopen =
        TxEngine::open_sharded(cluster.tc_wal_dir(), cluster.sharded_cfg(16), elle_tx_cfg())
            .unwrap();
    let (reopened_state, _) = timed_full_scan(&final_reopen, &keys, &clock, &next_tx_id);
    assert_acked_durability(
        "async-poison-final",
        &history,
        &final_state,
        &reopened_state,
    );
}

#[test]
fn elle_live_negative_control_breaks_realtime_order() {
    // Live negative control through the harness's real execution and timestamping path:
    // pin an older snapshot BEFORE T1 commits, execute T1 via `execute_tx`, then execute the
    // stale snapshot via `execute_started_tx` with an `invoke_ts` taken strictly after T1
    // completed. This simulates a broken read path serving a stale snapshot after a completed
    // write; the checker must catch `rt + rw`.
    let dir = TempDir::new("neg-live-rt");
    let keys = build_partitioned_keys();
    let clock = EventClock::new();
    let next_tx_id = AtomicUsize::new(3);
    let read_counts = ReadModeCounts::default();

    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), elle_tx_cfg()).unwrap();

    // Pin stale snapshot before T1 writes.
    let stale_ro = engine.begin().unwrap();

    // Run T1 through `execute_tx` so it records real timestamps and append observations.
    let t1_rec = execute_tx(
        &engine,
        &keys,
        &clock,
        1,
        &[PlannedOp::Append(0, 1)],
        0,
        false,
        &read_counts,
    );
    assert_eq!(t1_rec.outcome, Outcome::Ok);

    // Run the stale snapshot through `execute_started_tx` with `invoke_ts` strictly after T1.
    let stale_inv = clock.tick();
    assert!(stale_inv > t1_rec.complete_ts.unwrap());
    let stale_rec = execute_started_tx(
        stale_ro,
        stale_inv,
        &keys,
        &clock,
        2,
        &[PlannedOp::Read(0)],
        1,
        false,
        &read_counts,
    );
    assert_eq!(stale_rec.outcome, Outcome::Ok);
    assert_eq!(
        stale_rec.ops,
        vec![Op::Read {
            key: 0,
            observed: Some(vec![]),
        }]
    );

    let (final_state, final_scan) = timed_full_scan(&engine, &keys, &clock, &next_tx_id);
    let history = vec![t1_rec, stale_rec, final_scan];

    let err = check_strict_serializable(NUM_KEYS, &history, &final_state)
        .expect_err("live negative control must catch broken real-time order");
    match err {
        Anomaly::Cycle { steps } => {
            assert!(
                steps.iter().any(|&(_, kind, _)| kind == EdgeKind::Rt),
                "expected rt edge in witness cycle, got {steps:?}"
            );
            assert!(
                steps.iter().any(|&(_, kind, _)| kind == EdgeKind::Rw(0)),
                "expected rw(k0) edge in witness cycle, got {steps:?}"
            );
        }
        other => panic!("expected Cycle anomaly, got {other}"),
    }
}
