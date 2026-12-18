use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ramdb::Config;
use ramdb_shard::{
    ClusterConfig, Coordinator, PartitionConfig, ShardMeta, ShardServer, init_shard,
};
use ramdb_tx::{ShardedTxConfig, TxConfig, TxEngine, TxError};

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
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("ramdb-tx-sharded-{prefix}-{pid}-{nanos}-{n}"));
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

fn fast_db_cfg() -> Config {
    Config {
        lock_shards: 16,
        wal_file_threshold: 4 * 1024 * 1024,
        full_fsync: false,
        ..Config::default()
    }
}

fn encode_u64(v: u64) -> [u8; 8] {
    v.to_le_bytes()
}

fn decode_u64(b: &[u8]) -> u64 {
    u64::from_le_bytes(b.try_into().unwrap())
}

struct TestCluster {
    root: TempDir,
    cluster_id: u64,
    partition: PartitionConfig,
    ring_capacity: usize,
    idle_timeout: Duration,
    shard_dirs: Vec<PathBuf>,
    servers: Vec<Option<ShardServer>>,
    endpoints: Vec<SocketAddr>,
}

impl TestCluster {
    fn start(prefix: &str, num_shards: u32, ring_capacity: usize) -> Self {
        Self::start_with_idle_timeout(prefix, num_shards, ring_capacity, Duration::from_secs(60))
    }

    fn start_with_idle_timeout(
        prefix: &str,
        num_shards: u32,
        ring_capacity: usize,
        idle_timeout: Duration,
    ) -> Self {
        let root = TempDir::new(prefix);
        let cluster_id = 777;
        let partition = PartitionConfig {
            seed_k0: 0x1111_2222_3333_4444,
            seed_k1: 0x5555_6666_7777_8888,
            prefix_len: 0,
        };
        let mut shard_dirs = Vec::with_capacity(num_shards as usize);
        let mut servers = Vec::with_capacity(num_shards as usize);
        let mut endpoints = Vec::with_capacity(num_shards as usize);

        for sid in 0..num_shards {
            let dir = root.path().join(format!("shard-{sid}"));
            let meta = ShardMeta {
                cluster_id,
                shard_id: sid,
                num_shards,
                topology_gen: 1,
                partition,
                coordinator_epoch: 0,
                last_writer_id: None,
            };
            init_shard(&dir, meta, fast_db_cfg()).unwrap();
            let srv = ShardServer::start_with_limits(
                &dir,
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                fast_db_cfg(),
                ring_capacity,
                256,
                idle_timeout,
            )
            .unwrap();
            endpoints.push(srv.local_addr());
            servers.push(Some(srv));
            shard_dirs.push(dir);
        }

        Self {
            root,
            cluster_id,
            partition,
            ring_capacity,
            idle_timeout,
            shard_dirs,
            servers,
            endpoints,
        }
    }

    fn tc_dir(&self) -> PathBuf {
        self.root.path().join("tc-wal")
    }

    fn cluster_cfg(&self) -> ClusterConfig {
        ClusterConfig {
            cluster_id: self.cluster_id,
            topology_gen: 1,
            partition: self.partition,
            endpoints: self.endpoints.clone(),
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(10),
        }
    }

    fn sharded_tx_cfg(&self) -> ShardedTxConfig {
        let mut cfg = ShardedTxConfig::new(self.cluster_cfg());
        cfg.full_fsync = false;
        cfg.read_pool_conns_per_shard = 16;
        cfg
    }

    fn stop_all(&mut self) {
        for srv in &mut self.servers {
            if let Some(s) = srv.take() {
                s.shutdown();
            }
        }
    }

    fn restart_all(&mut self) {
        self.stop_all();
        self.endpoints.clear();
        for (sid, dir) in self.shard_dirs.iter().enumerate() {
            let srv = ShardServer::start_with_limits(
                dir,
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                fast_db_cfg(),
                self.ring_capacity,
                256,
                self.idle_timeout,
            )
            .unwrap();
            self.endpoints.push(srv.local_addr());
            self.servers[sid] = Some(srv);
        }
    }

    fn probe_lsns(&self) -> Vec<u64> {
        let mut lsns = Vec::with_capacity(self.endpoints.len());
        for &addr in &self.endpoints {
            let mut stream = std::net::TcpStream::connect(addr).unwrap();
            ramdb_shard::proto::write_request(&mut stream, &ramdb_shard::proto::Request::Probe)
                .unwrap();
            let resp = ramdb_shard::proto::read_response(&mut stream).unwrap();
            match resp {
                ramdb_shard::proto::Response::ProbeOk(st) => lsns.push(st.current_lsn),
                other => panic!("unexpected Probe response: {other:?}"),
            }
        }
        lsns
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        self.stop_all();
    }
}

fn find_keys_on_distinct_shards(partition: PartitionConfig, num_shards: u32) -> (Vec<u8>, Vec<u8>) {
    let k1 = b"cross-a-0".to_vec();
    let s1 = partition.shard_for(&k1, num_shards);
    for i in 0..1000u64 {
        let k2 = format!("cross-b-{i}").into_bytes();
        if partition.shard_for(&k2, num_shards) != s1 {
            return (k1, k2);
        }
    }
    unreachable!("failed to find key on a distinct shard");
}

#[test]
fn sharded_basic_crud_ryow_get_many_and_reopen() {
    let cluster = TestCluster::start("basic", 4, 64);
    let engine = TxEngine::open_sharded(
        cluster.tc_dir(),
        cluster.sharded_tx_cfg(),
        TxConfig::default(),
    )
    .unwrap();

    // Abort on drop leaves zero side effects.
    {
        let mut tx = engine.begin().unwrap();
        assert_eq!(tx.read_lsn(), 0);
        tx.put(b"drop-me", b"nope").unwrap();
        assert_eq!(tx.get(b"drop-me").unwrap(), Some(b"nope".to_vec()));
    }
    assert_eq!(engine.stats().current_lsn, 0);

    // Commit across shards and verify get, get_with, and 1-RTT get_many with RYOW mix.
    {
        let mut tx = engine.begin().unwrap();
        for i in 0..20u64 {
            let k = format!("key-{i:02}");
            let v = format!("val-{i:02}");
            tx.put(k.as_bytes(), v.as_bytes()).unwrap();
        }
        tx.remove(b"key-05").unwrap();
        assert_eq!(tx.commit().unwrap(), 1);
    }

    {
        let mut tx = engine.begin().unwrap();
        assert_eq!(tx.read_lsn(), 1);
        tx.put(b"key-02", b"ryow-02").unwrap();
        tx.remove(b"key-03").unwrap();
        let vals = tx
            .get_many(&[
                b"key-00", b"key-02", b"key-03", b"key-05", b"key-19", b"absent",
            ])
            .unwrap();
        assert_eq!(
            vals,
            vec![
                Some(b"val-00".to_vec()),
                Some(b"ryow-02".to_vec()),
                None,
                None,
                Some(b"val-19".to_vec()),
                None,
            ]
        );
        let len = tx.get_with(b"key-10", |v| v.map(|b| b.len())).unwrap();
        assert_eq!(len, Some(6));
        assert_eq!(tx.commit().unwrap(), 2);
    }

    drop(engine);

    // Reopen TC against the same live cluster.
    let reopened = TxEngine::open_sharded(
        cluster.tc_dir(),
        cluster.sharded_tx_cfg(),
        TxConfig::default(),
    )
    .unwrap();
    assert_eq!(reopened.stats().current_lsn, 2);
    let mut ro = reopened.begin().unwrap();
    assert_eq!(ro.get(b"key-02").unwrap(), Some(b"ryow-02".to_vec()));
    assert_eq!(ro.get(b"key-03").unwrap(), None);
    assert_eq!(ro.get(b"key-19").unwrap(), Some(b"val-19".to_vec()));
    assert_eq!(ro.commit().unwrap(), 2);
}

#[test]
fn sharded_cross_shard_write_skew_and_negative_read() {
    let cluster = TestCluster::start("skew", 4, 64);
    let engine = TxEngine::open_sharded(
        cluster.tc_dir(),
        cluster.sharded_tx_cfg(),
        TxConfig::default(),
    )
    .unwrap();
    let (ka, kb) = find_keys_on_distinct_shards(cluster.partition, 4);

    for round in 0..20u64 {
        engine
            .transact(|tx| {
                tx.put(&ka, &encode_u64(100))?;
                tx.put(&kb, &encode_u64(100))
            })
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let e1 = engine.clone();
        let e2 = engine.clone();
        let a1 = ka.clone();
        let b1 = kb.clone();
        let a2 = ka.clone();
        let b2 = kb.clone();
        let bar1 = Arc::clone(&barrier);
        let bar2 = Arc::clone(&barrier);

        let h1 = thread::spawn(move || {
            let mut tx = e1.begin().unwrap();
            let vals = tx.get_many(&[&a1, &b1]).unwrap();
            assert_eq!(
                decode_u64(vals[0].as_ref().unwrap()) + decode_u64(vals[1].as_ref().unwrap()),
                200
            );
            tx.put(&a1, &encode_u64(0)).unwrap();
            bar1.wait();
            tx.commit()
        });
        let h2 = thread::spawn(move || {
            let mut tx = e2.begin().unwrap();
            let vals = tx.get_many(&[&a2, &b2]).unwrap();
            assert_eq!(
                decode_u64(vals[0].as_ref().unwrap()) + decode_u64(vals[1].as_ref().unwrap()),
                200
            );
            tx.put(&b2, &encode_u64(0)).unwrap();
            bar2.wait();
            tx.commit()
        });

        let r1 = h1.join().unwrap();
        let r2 = h2.join().unwrap();
        assert!(
            matches!(
                (&r1, &r2),
                (Ok(_), Err(TxError::Conflict)) | (Err(TxError::Conflict), Ok(_))
            ),
            "round {round}: expected 1 commit + 1 conflict, got ({r1:?}, {r2:?})"
        );

        let mut ro = engine.begin().unwrap();
        let vals = ro.get_many(&[&ka, &kb]).unwrap();
        assert_eq!(
            decode_u64(vals[0].as_ref().unwrap()) + decode_u64(vals[1].as_ref().unwrap()),
            100
        );
        ro.commit().unwrap();
    }

    // Negative-read phantom across concurrent sharded transactions.
    let mut t1 = engine.begin().unwrap();
    let mut t2 = engine.begin().unwrap();
    assert_eq!(t1.get(b"unique-shard-key").unwrap(), None);
    assert_eq!(t2.get(b"unique-shard-key").unwrap(), None);
    t1.put(b"unique-shard-key", b"first").unwrap();
    t2.put(b"unique-shard-key", b"second").unwrap();
    assert!(t1.commit().is_ok());
    assert!(matches!(t2.commit(), Err(TxError::Conflict)));
}

#[test]
fn sharded_bank_transfers_conservation_and_group_commit() {
    let cluster = TestCluster::start("bank", 4, 256);
    let tx_cfg = TxConfig {
        conflict_table_slots: 64,
        max_retries: 128,
        ..TxConfig::default()
    };
    let engine =
        TxEngine::open_sharded(cluster.tc_dir(), cluster.sharded_tx_cfg(), tx_cfg).unwrap();

    const ACCOUNTS: usize = 16;
    const INITIAL_BAL: u64 = 1_000;
    const EXPECTED_TOTAL: u64 = ACCOUNTS as u64 * INITIAL_BAL;

    engine
        .transact(|tx| {
            for i in 0..ACCOUNTS {
                let k = format!("acct-{i:02}");
                tx.put(k.as_bytes(), &encode_u64(INITIAL_BAL))?;
            }
            Ok(())
        })
        .unwrap();

    let done = Arc::new(AtomicBool::new(false));
    let audits = Arc::new(AtomicU64::new(0));
    let mut auditor_handles = Vec::new();
    for _ in 0..2 {
        let eng = engine.clone();
        let done_flag = Arc::clone(&done);
        let audit_cnt = Arc::clone(&audits);
        auditor_handles.push(thread::spawn(move || {
            let keys: Vec<Vec<u8>> = (0..ACCOUNTS)
                .map(|i| format!("acct-{i:02}").into_bytes())
                .collect();
            let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
            while !done_flag.load(Ordering::Relaxed) {
                let mut tx = eng.begin().unwrap();
                match tx.get_many(&key_refs) {
                    Ok(vals) => {
                        let sum: u64 = vals.iter().map(|v| decode_u64(v.as_ref().unwrap())).sum();
                        assert_eq!(sum, EXPECTED_TOTAL, "conservation violated across shards");
                        tx.commit().unwrap();
                        audit_cnt.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(TxError::SnapshotExpired) => continue,
                    Err(e) => panic!("unexpected auditor error: {e:?}"),
                }
            }
        }));
    }

    const WORKERS: usize = 10;
    const TRANSFERS: usize = 60;
    let barrier = Arc::new(Barrier::new(WORKERS));
    let mut workers = Vec::with_capacity(WORKERS);
    for tid in 0..WORKERS {
        let eng = engine.clone();
        let bar = Arc::clone(&barrier);
        workers.push(thread::spawn(move || {
            bar.wait();
            let mut rng = (tid as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            for _ in 0..TRANSFERS {
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                let from = (rng as usize) % ACCOUNTS;
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                let mut to = (rng as usize) % ACCOUNTS;
                if to == from {
                    to = (to + 1) % ACCOUNTS;
                }
                let amt = ((rng >> 32) % 25) + 1;
                let fk = format!("acct-{from:02}");
                let tk = format!("acct-{to:02}");
                eng.transact(|tx| {
                    let vals = tx.get_many(&[fk.as_bytes(), tk.as_bytes()])?;
                    let fb = decode_u64(vals[0].as_ref().unwrap());
                    let tb = decode_u64(vals[1].as_ref().unwrap());
                    if fb >= amt {
                        tx.put(fk.as_bytes(), &encode_u64(fb - amt))?;
                        tx.put(tk.as_bytes(), &encode_u64(tb + amt))?;
                    }
                    Ok(())
                })
                .unwrap();
            }
        }));
    }

    for w in workers {
        w.join().unwrap();
    }
    done.store(true, Ordering::Relaxed);
    for a in auditor_handles {
        a.join().unwrap();
    }

    assert!(audits.load(Ordering::Relaxed) > 0);
    let stats = engine.stats();
    assert!(!stats.poisoned);
    assert!(
        stats.batches_committed < stats.tx_committed,
        "expected sharded group commit batching (batches={}, tx={})",
        stats.batches_committed,
        stats.tx_committed
    );

    drop(engine);
    let reopened = TxEngine::open_sharded(
        cluster.tc_dir(),
        cluster.sharded_tx_cfg(),
        TxConfig::default(),
    )
    .unwrap();
    let mut ro = reopened.begin().unwrap();
    let mut sum = 0u64;
    for i in 0..ACCOUNTS {
        let k = format!("acct-{i:02}");
        sum += decode_u64(&ro.get(k.as_bytes()).unwrap().unwrap());
    }
    assert_eq!(sum, EXPECTED_TOTAL);
}

#[test]
fn sharded_snapshot_expired_and_transact_retry() {
    let cluster = TestCluster::start("expired", 2, 2);
    let engine = TxEngine::open_sharded(
        cluster.tc_dir(),
        cluster.sharded_tx_cfg(),
        TxConfig::default(),
    )
    .unwrap();

    engine.transact(|tx| tx.put(b"k", b"v0")).unwrap();
    let mut stale_tx = engine.begin().unwrap();
    assert_eq!(stale_tx.read_lsn(), 1);

    // Advance 4 commits so LSN 1 is evicted from every shard's ring_capacity=2.
    for i in 1..=4u64 {
        engine
            .transact(|tx| tx.put(b"k", format!("v{i}").as_bytes()))
            .unwrap();
    }

    assert!(matches!(stale_tx.get(b"k"), Err(TxError::SnapshotExpired)));
    assert!(matches!(stale_tx.commit(), Err(TxError::TxPoisoned)));

    // transact() automatically retries on SnapshotExpired.
    let eng_writer = engine.clone();
    let mut attempts = 0usize;
    let val = engine
        .transact(|tx| {
            attempts += 1;
            if attempts == 1 {
                for i in 10..14u64 {
                    eng_writer.transact(|w| w.put(b"k", format!("v{i}").as_bytes()))?;
                }
            }
            tx.get(b"k")
        })
        .unwrap();
    assert_eq!(attempts, 2);
    assert_eq!(val, Some(b"v13".to_vec()));
}

#[test]
fn sharded_crash_mid_apply_replays_from_tc_redo_log() {
    let mut cluster = TestCluster::start("replay", 4, 64);
    let tc_dir = cluster.tc_dir();

    {
        let engine =
            TxEngine::open_sharded(&tc_dir, cluster.sharded_tx_cfg(), TxConfig::default()).unwrap();
        for i in 1..=4u64 {
            engine
                .transact(|tx| {
                    for s in 0..16u64 {
                        let k = format!("epoch-{i}-k-{s}");
                        tx.put(k.as_bytes(), &encode_u64(i * 100 + s))?;
                    }
                    Ok(())
                })
                .unwrap();
        }
        assert_eq!(engine.stats().current_lsn, 4);
    }

    // Simulate a crash mid-ApplyBlock for LSN 4: shard 0 never persisted LSN 4 (remains at 3),
    // while shards 1..3 persisted LSN 4 and the TC redo log has LSN 4 durable.
    cluster.stop_all();
    {
        let shard0_db = cluster.shard_dirs[0].join("db");
        let db = ramdb::Database::open_truncate(&shard0_db, 3, fast_db_cfg()).unwrap();
        assert_eq!(db.stats().current_lsn, 3);
    }
    cluster.restart_all();
    assert_eq!(cluster.probe_lsns(), vec![3, 4, 4, 4]);

    // Opening TxEngine must fence, truncate shards 1..3 to 3, replay LSN 4 from TC redo log,
    // and restore all 4 shards to LSN 4 with every key from epoch 4 intact.
    let recovered =
        TxEngine::open_sharded(&tc_dir, cluster.sharded_tx_cfg(), TxConfig::default()).unwrap();
    assert_eq!(recovered.stats().current_lsn, 4);
    assert_eq!(cluster.probe_lsns(), vec![4, 4, 4, 4]);

    let mut ro = recovered.begin().unwrap();
    for i in 1..=4u64 {
        for s in 0..16u64 {
            let k = format!("epoch-{i}-k-{s}");
            assert_eq!(
                decode_u64(&ro.get(k.as_bytes()).unwrap().unwrap()),
                i * 100 + s
            );
        }
    }
    ro.commit().unwrap();
}

#[test]
fn sharded_wiped_tc_log_refused_before_truncating_shards() {
    let mut cluster = TestCluster::start("wiped-tc", 4, 64);
    let tc_dir = cluster.tc_dir();

    {
        let engine =
            TxEngine::open_sharded(&tc_dir, cluster.sharded_tx_cfg(), TxConfig::default()).unwrap();
        for i in 1..=3u64 {
            engine
                .transact(|tx| tx.put(format!("k-{i}").as_bytes(), b"v"))
                .unwrap();
        }
    }

    // Create 1-block skew [2, 3, 3, 3] so Coordinator::connect_and_recover alone WOULD truncate
    // shards 1..3 down to 2.
    cluster.stop_all();
    {
        let shard0_db = cluster.shard_dirs[0].join("db");
        let _ = ramdb::Database::open_truncate(&shard0_db, 2, fast_db_cfg()).unwrap();
    }
    cluster.restart_all();
    assert_eq!(cluster.probe_lsns(), vec![2, 3, 3, 3]);

    // Point TxEngine::open_sharded at a brand-new empty TC log directory.
    let empty_tc = cluster.root.path().join("wiped-tc-wal");
    let res = TxEngine::open_sharded(&empty_tc, cluster.sharded_tx_cfg(), TxConfig::default());
    assert!(res.is_err(), "expected open_sharded to reject wiped TC log");
    assert!(
        !empty_tc.join("TC_META").exists(),
        "failed genesis open must not write TC_META"
    );
    // Healthy shards 1..3 must NOT have been truncated.
    assert_eq!(cluster.probe_lsns(), vec![2, 3, 3, 3]);
}

#[test]
fn sharded_stale_shard_below_tc_gc_base_refused_before_truncating() {
    let mut cluster = TestCluster::start("stale-shard", 4, 64);
    let tc_dir = cluster.tc_dir();
    let mut scfg = cluster.sharded_tx_cfg();
    scfg.tc_log_segment_bytes = 4096;

    let payload = vec![b'p'; 1500];
    let final_lsn = {
        let engine = TxEngine::open_sharded(&tc_dir, scfg.clone(), TxConfig::default()).unwrap();
        for i in 1..=12u64 {
            engine
                .transact(|tx| tx.put(format!("gc-k-{i:02}").as_bytes(), &payload))
                .unwrap();
        }
        engine.stats().current_lsn
    };
    assert_eq!(final_lsn, 12);

    // 0.tlog should have been GC'd by confirm_and_gc, advancing TC_META.gc_base_lsn > 0.
    assert!(
        !tc_dir.join("0.tlog").exists(),
        "expected 0.tlog to be reclaimed by TC log GC"
    );

    // Roll back shard 0 to LSN 0 (below gc_base_lsn) and shards 1..3 to LSN 1 so shard skew
    // is exactly 1 (which ramdb-shard alone would truncate). TC's pre-truncate hook must
    // refuse BEFORE truncating shards 1..3!
    cluster.stop_all();
    {
        let _ = ramdb::Database::open_truncate(cluster.shard_dirs[0].join("db"), 0, fast_db_cfg())
            .unwrap();
        for dir in &cluster.shard_dirs[1..] {
            let _ = ramdb::Database::open_truncate(dir.join("db"), 1, fast_db_cfg()).unwrap();
        }
    }
    cluster.restart_all();
    assert_eq!(cluster.probe_lsns(), vec![0, 1, 1, 1]);

    let mut reopen_cfg = cluster.sharded_tx_cfg();
    reopen_cfg.tc_log_segment_bytes = 4096;
    let res = TxEngine::open_sharded(&tc_dir, reopen_cfg, TxConfig::default());
    assert!(
        res.is_err(),
        "expected open_sharded to reject cluster common_lsn below TC gc_base_lsn"
    );
    // Shards 1..3 must NOT have been truncated to 0.
    assert_eq!(cluster.probe_lsns(), vec![0, 1, 1, 1]);
}

#[test]
fn sharded_tc_log_torn_tail_recovers_and_reports_stats() {
    let cluster = TestCluster::start("tc-torn", 2, 64);
    let tc_dir = cluster.tc_dir();
    {
        let engine =
            TxEngine::open_sharded(&tc_dir, cluster.sharded_tx_cfg(), TxConfig::default()).unwrap();
        engine.transact(|tx| tx.put(b"k1", b"v1")).unwrap();
        engine.transact(|tx| tx.put(b"k2", b"v2")).unwrap();
    }

    let tlog = tc_dir.join("0.tlog");
    {
        let mut f = OpenOptions::new().append(true).open(&tlog).unwrap();
        f.write_all(&[0xFF, 0xEE, 0xDD, 0xCC, 0xBB, 0xAA]).unwrap();
        f.sync_all().unwrap();
    }

    let reopened =
        TxEngine::open_sharded(&tc_dir, cluster.sharded_tx_cfg(), TxConfig::default()).unwrap();
    let st = reopened.stats();
    assert_eq!(st.current_lsn, 2);
    assert_eq!(st.torn_tail_bytes_truncated, 6);
    assert!(st.torn_tail_reason.is_some());

    // Subsequent commits succeed cleanly.
    reopened.transact(|tx| tx.put(b"k3", b"v3")).unwrap();
    assert_eq!(reopened.stats().current_lsn, 3);
}

#[test]
fn sharded_read_pool_transparently_reconnects_after_idle_timeout() {
    let cluster =
        TestCluster::start_with_idle_timeout("idle-reconnect", 2, 64, Duration::from_millis(150));
    let engine = TxEngine::open_sharded(
        cluster.tc_dir(),
        cluster.sharded_tx_cfg(),
        TxConfig::default(),
    )
    .unwrap();

    engine
        .transact(|tx| {
            tx.put(b"a", b"1")?;
            tx.put(b"b", b"2")
        })
        .unwrap();

    // Populate pooled read connections.
    {
        let mut ro = engine.begin().unwrap();
        assert_eq!(
            ro.get_many(&[b"a", b"b"]).unwrap(),
            vec![Some(b"1".to_vec()), Some(b"2".to_vec())]
        );
        ro.commit().unwrap();
    }

    // Sleep past server idle_read_timeout so shards close the idle read sockets.
    thread::sleep(Duration::from_millis(350));

    // Next read must transparently drop the stale socket and retry once on a fresh connection.
    let mut ro = engine.begin().unwrap();
    assert_eq!(
        ro.get_many(&[b"a", b"b"]).unwrap(),
        vec![Some(b"1".to_vec()), Some(b"2".to_vec())]
    );
    ro.commit().unwrap();
}

#[test]
fn coordinator_pre_truncate_hook_blocks_truncation_on_error() {
    let mut cluster = TestCluster::start("pre-trunc-hook", 2, 64);
    {
        let mut coord = Coordinator::connect_and_recover(cluster.cluster_cfg()).unwrap();
        coord
            .commit_block(
                &[ramdb_shard::WriteOp::Put {
                    key: b"k".to_vec(),
                    value: b"v".to_vec(),
                }],
                false,
            )
            .unwrap();
    }
    cluster.stop_all();
    {
        let _ = ramdb::Database::open_truncate(cluster.shard_dirs[0].join("db"), 0, fast_db_cfg())
            .unwrap();
    }
    cluster.restart_all();
    assert_eq!(cluster.probe_lsns(), vec![0, 1]);

    let res = Coordinator::connect_and_recover_with_check(cluster.cluster_cfg(), |statuses| {
        assert_eq!(statuses.len(), 2);
        Err(std::io::Error::other("injected pre-truncate refusal"))
    });
    assert!(res.is_err());
    // Shard 1 must remain at LSN 1 because the hook rejected before Phase 4.
    assert_eq!(cluster.probe_lsns(), vec![0, 1]);
}

#[test]
fn sharded_fenced_engine_cannot_serve_stale_reads() {
    let cluster = TestCluster::start("fenced-reads", 2, 64);
    let engine1 = TxEngine::open_sharded(
        cluster.root.path().join("tc-1"),
        cluster.sharded_tx_cfg(),
        TxConfig::default(),
    )
    .unwrap();

    // A second engine opens against the genesis cluster, fencing engine1 with epoch 2,
    // and commits a new value.
    let engine2 = TxEngine::open_sharded(
        cluster.root.path().join("tc-2"),
        cluster.sharded_tx_cfg(),
        TxConfig::default(),
    )
    .unwrap();
    engine2.transact(|tx| tx.put(b"k", b"v-new")).unwrap();

    // engine1's read MUST be fenced and poison engine1 rather than serving stale `None`.
    let mut stale_ro = engine1.begin().unwrap();
    assert!(matches!(
        stale_ro.get(b"k"),
        Err(TxError::EnginePoisoned(_))
    ));
    assert!(engine1.stats().poisoned);
    assert!(matches!(engine1.begin(), Err(TxError::EnginePoisoned(_))));
}

#[test]
fn sharded_read_pool_multi_conn_idle_timeout_reconnects_fresh() {
    let cluster = TestCluster::start_with_idle_timeout(
        "multi-idle-reconnect",
        2,
        64,
        Duration::from_millis(150),
    );
    let engine = TxEngine::open_sharded(
        cluster.tc_dir(),
        cluster.sharded_tx_cfg(),
        TxConfig::default(),
    )
    .unwrap();

    engine
        .transact(|tx| {
            tx.put(b"a", b"1")?;
            tx.put(b"b", b"2")
        })
        .unwrap();

    // Populate >= 4 concurrent pooled connections per shard.
    const READERS: usize = 6;
    let bar = Arc::new(Barrier::new(READERS));
    let mut handles = Vec::with_capacity(READERS);
    for _ in 0..READERS {
        let eng = engine.clone();
        let b = Arc::clone(&bar);
        handles.push(thread::spawn(move || {
            b.wait();
            for _ in 0..10 {
                let mut ro = eng.begin().unwrap();
                assert_eq!(
                    ro.get_many(&[b"a", b"b"]).unwrap(),
                    vec![Some(b"1".to_vec()), Some(b"2".to_vec())]
                );
                ro.commit().unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    // Sleep past idle_timeout so ALL pooled idle sockets on every shard are closed by the server.
    thread::sleep(Duration::from_millis(350));

    // Next read must bypass remaining dead idle sockets and transparently connect fresh.
    let mut ro = engine.begin().unwrap();
    assert_eq!(
        ro.get_many(&[b"a", b"b"]).unwrap(),
        vec![Some(b"1".to_vec()), Some(b"2".to_vec())]
    );
    ro.commit().unwrap();
}

#[test]
fn sharded_mid_commit_shard_failure_returns_commit_unknown_and_replays_on_reopen() {
    let mut cluster = TestCluster::start("mid-commit-fail", 2, 64);
    let tc_dir = cluster.tc_dir();

    // Default sync mode (`max_inflight_epochs = 0`) surfaces shard failure synchronously as
    // `CommitUnknown` on the committing caller.
    {
        let engine =
            TxEngine::open_sharded(&tc_dir, cluster.sharded_tx_cfg(), TxConfig::default()).unwrap();
        engine.transact(|tx| tx.put(b"init", b"ok")).unwrap();
        assert_eq!(engine.stats().current_lsn, 1);

        // Kill shard 1 so TC persists LSN 2 in TC redo log and then commit_block fails.
        if let Some(s) = cluster.servers[1].take() {
            s.shutdown();
        }

        let mut tx = engine.begin().unwrap();
        tx.put(b"after-fail-a", b"val-a").unwrap();
        tx.put(b"after-fail-b", b"val-b").unwrap();
        assert!(matches!(tx.commit(), Err(TxError::CommitUnknown(_))));
        assert!(engine.stats().poisoned);
        assert!(matches!(engine.begin(), Err(TxError::EnginePoisoned(_))));
    }

    // Restart both shards and reopen TC: LSN 2 must replay durably from the TC redo log.
    cluster.restart_all();
    let recovered =
        TxEngine::open_sharded(&tc_dir, cluster.sharded_tx_cfg(), TxConfig::default()).unwrap();
    assert_eq!(recovered.stats().current_lsn, 2);
    let mut ro = recovered.begin().unwrap();
    assert_eq!(ro.get(b"init").unwrap(), Some(b"ok".to_vec()));
    assert_eq!(ro.get(b"after-fail-a").unwrap(), Some(b"val-a".to_vec()));
    assert_eq!(ro.get(b"after-fail-b").unwrap(), Some(b"val-b".to_vec()));
    ro.commit().unwrap();
}

#[test]
fn sharded_get_many_splits_oversized_response_at_same_lsn() {
    let root = TempDir::new("big-get-many");
    let shard_dir = root.path().join("shard-0");
    let big_db_cfg = Config {
        lock_shards: 16,
        max_item_bytes: 4 * 1024 * 1024,
        full_fsync: false,
        ..Config::default()
    };
    let part = PartitionConfig {
        seed_k0: 1,
        seed_k1: 2,
        prefix_len: 0,
    };
    init_shard(
        &shard_dir,
        ShardMeta {
            cluster_id: 99,
            shard_id: 0,
            num_shards: 1,
            topology_gen: 1,
            partition: part,
            coordinator_epoch: 0,
            last_writer_id: None,
        },
        big_db_cfg.clone(),
    )
    .unwrap();
    let srv = ShardServer::start(
        &shard_dir,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        big_db_cfg,
        16,
    )
    .unwrap();
    let cluster_cfg = ClusterConfig {
        cluster_id: 99,
        topology_gen: 1,
        partition: part,
        endpoints: vec![srv.local_addr()],
        connect_timeout: Duration::from_secs(5),
        io_timeout: Duration::from_secs(10),
    };
    let mut scfg = ShardedTxConfig::new(cluster_cfg);
    scfg.max_item_bytes = 4 * 1024 * 1024;
    scfg.full_fsync = false;

    let engine =
        TxEngine::open_sharded(root.path().join("tc-wal"), scfg, TxConfig::default()).unwrap();

    // Commit 22 keys × 3 MiB = 66 MiB (> 64 MiB MAX_FRAME_BYTES) across 4 epochs.
    let keys: Vec<Vec<u8>> = (0..22u8)
        .map(|i| format!("big-{i:02}").into_bytes())
        .collect();
    for chunk in keys.chunks(6) {
        engine
            .transact(|tx| {
                for k in chunk {
                    let v = vec![k[4]; 3 * 1024 * 1024];
                    tx.put(k, &v)?;
                }
                Ok(())
            })
            .unwrap();
    }

    let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let mut ro = engine.begin().unwrap();
    let vals = ro.get_many(&key_refs).unwrap();
    assert_eq!(vals.len(), 22);
    for (k, v) in keys.iter().zip(vals.iter()) {
        let bytes = v.as_ref().unwrap();
        assert_eq!(bytes.len(), 3 * 1024 * 1024);
        assert_eq!(bytes[0], k[4]);
    }
    ro.commit().unwrap();

    drop(engine);
    srv.shutdown();
}

#[test]
fn sharded_async_shipper_failure_poisons_and_replays_all_acked_epochs() {
    let mut cluster = TestCluster::start("async-ship-fail", 2, 64);
    let tc_dir = cluster.tc_dir();

    let mut acked_lsns = Vec::new();
    {
        let mut scfg = cluster.sharded_tx_cfg();
        // Single in-flight slot forces the second post-failure commit into wait_for_inflight_room()
        // until the async shipper poisons the engine.
        scfg.max_inflight_epochs = 1;
        let engine = TxEngine::open_sharded(&tc_dir, scfg, TxConfig::default()).unwrap();
        engine.transact(|tx| tx.put(b"seed", b"v0")).unwrap();
        // Wait for LSN 1 to confirm on both shards AND evict from the TC overlay before killing shard 1.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while engine.stats().dc_confirmed_lsn < 1 && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(engine.stats().dc_confirmed_lsn, 1);
        assert_eq!(cluster.probe_lsns(), vec![1, 1]);

        // Shut down shard 1 so subsequent TC-acked epochs cannot be shipped to shards.
        if let Some(s) = cluster.servers[1].take() {
            s.shutdown();
        }

        // Submit commits: any commit that returns Ok(lsn) is durably in TcLog and MUST survive
        // recovery, while the async shipper failure must poison the engine promptly.
        for i in 1..=8u64 {
            let mut tx = match engine.begin() {
                Ok(tx) => tx,
                Err(TxError::EnginePoisoned(_)) => break,
                Err(other) => panic!("unexpected begin error: {other:?}"),
            };
            let k = format!("acked-{i}");
            let v = format!("val-{i}");
            tx.put(k.as_bytes(), v.as_bytes()).unwrap();
            match tx.commit() {
                Ok(lsn) => acked_lsns.push((lsn, k, v)),
                Err(TxError::EnginePoisoned(_)) => break,
                Err(other) => panic!("unexpected commit error: {other:?}"),
            }
            if engine.stats().poisoned {
                break;
            }
        }
        assert!(
            !acked_lsns.is_empty(),
            "expected at least one TC-acked epoch before async shipper poisoned engine"
        );

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !engine.stats().poisoned && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(
            engine.stats().poisoned,
            "async shipper failure must poison engine"
        );
        assert!(matches!(engine.begin(), Err(TxError::EnginePoisoned(_))));
    }

    // Restart both shards and reopen: every TC-acked epoch MUST replay cleanly to both shards.
    cluster.restart_all();
    let recovered =
        TxEngine::open_sharded(&tc_dir, cluster.sharded_tx_cfg(), TxConfig::default()).unwrap();
    let last_acked = acked_lsns.last().unwrap().0;
    assert_eq!(recovered.stats().current_lsn, last_acked);
    assert_eq!(cluster.probe_lsns(), vec![last_acked, last_acked]);

    let mut ro = recovered.begin().unwrap();
    assert_eq!(ro.get(b"seed").unwrap(), Some(b"v0".to_vec()));
    for (_, k, v) in acked_lsns {
        assert_eq!(ro.get(k.as_bytes()).unwrap(), Some(v.into_bytes()));
    }
    ro.commit().unwrap();
}

#[test]
fn sharded_async_tombstone_and_pinned_overlay_with_explicit_snapshot_expired() {
    let cluster = TestCluster::start("async-overlay-exp", 2, 2);
    let mut scfg = cluster.sharded_tx_cfg();
    scfg.max_inflight_epochs = 16;
    let engine = TxEngine::open_sharded(cluster.tc_dir(), scfg, TxConfig::default()).unwrap();

    // Seed two keys at LSN 1 and wait for the TC overlay to observe dc_confirmed_lsn == 1
    // (guaranteeing `unchanged` has been evicted from the TC overlay and lives only in DC).
    engine
        .transact(|tx| {
            tx.put(b"unchanged", b"base")?;
            tx.put(b"to-delete", b"alive")
        })
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while engine.stats().dc_confirmed_lsn < 1 && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(engine.stats().dc_confirmed_lsn, 1);

    // Delete `to-delete` and immediately verify get / get_with / get_many all observe the
    // tombstone (even while still in the TC overlay before shard shipping finishes).
    engine.transact(|tx| tx.remove(b"to-delete")).unwrap();
    {
        let mut ro = engine.begin().unwrap();
        assert_eq!(ro.get(b"to-delete").unwrap(), None);
        assert!(!ro.get_with(b"to-delete", |v| v.is_some()).unwrap());
        assert_eq!(
            ro.get_many(&[b"unchanged", b"to-delete"]).unwrap(),
            vec![Some(b"base".to_vec()), None]
        );
        ro.commit().unwrap();
    }

    // Pin a long-lived reader at LSN 2, then advance 6 commits and wait for dc_confirmed_lsn to
    // catch up so the shard ReadView ring (capacity 2) evicts the pinned dc_base.
    let mut pinned = engine.begin().unwrap();
    for i in 0..6u64 {
        engine
            .transact(|tx| tx.put(format!("churn-{i}").as_bytes(), b"x"))
            .unwrap();
    }
    let target = engine.stats().current_lsn;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while engine.stats().dc_confirmed_lsn < target && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(engine.stats().dc_confirmed_lsn, target);

    // Unchanged key absent from pinned's overlay MUST fail explicitly with SnapshotExpired
    // (never silently advancing to a newer shard ReadView).
    assert!(matches!(
        pinned.get(b"unchanged"),
        Err(TxError::SnapshotExpired)
    ));
    assert!(matches!(pinned.commit(), Err(TxError::TxPoisoned)));
}

#[test]
fn sharded_async_lagged_tc_log_gc_preserves_unshipped_segments_across_reopen() {
    let mut cluster = TestCluster::start("async-lagged-gc", 2, 64);
    let tc_dir = cluster.tc_dir();
    let payload = vec![b'z'; 5 * 1024];

    {
        let mut scfg = cluster.sharded_tx_cfg();
        scfg.max_inflight_epochs = 16;
        scfg.tc_log_segment_bytes = 4096;
        let engine = TxEngine::open_sharded(&tc_dir, scfg, TxConfig::default()).unwrap();

        // Commit LSN 1 and wait for shard confirmation + overlay eviction.
        engine.transact(|tx| tx.put(b"seed", b"v0")).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while engine.stats().dc_confirmed_lsn < 1 && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(engine.stats().dc_confirmed_lsn, 1);

        // Shut down shard 1 so no further epochs can be confirmed on shards.
        if let Some(s) = cluster.servers[1].take() {
            s.shutdown();
        }

        // Commit a 5 KiB epoch (LSN 2), which exceeds tc_log_segment_bytes=4096 and forces
        // 0.tlog to roll over to a new segment. Because dc_confirmed_lsn is still 1,
        // confirm_and_gc(1) MUST keep 0.tlog on disk (both inline and on Drop).
        let mut tx = engine.begin().unwrap();
        tx.put(b"big-unshipped", &payload).unwrap();
        let lsn2 = tx.commit().unwrap();
        assert_eq!(lsn2, 2);

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !engine.stats().poisoned && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(engine.stats().poisoned);
        assert_eq!(engine.stats().dc_confirmed_lsn, 1);
    }

    // Even after clean Drop + final opportunistic GC, 0.tlog (containing unshipped LSN 2)
    // must still exist on disk.
    assert!(
        tc_dir.join("0.tlog").exists(),
        "0.tlog containing unshipped LSN 2 must not be GC'd before shard confirmation"
    );

    // Restart both shards and reopen: LSN 2 must replay cleanly from the preserved 0.tlog,
    // and once both shards confirm LSN 2, startup GC can reclaim 0.tlog.
    cluster.restart_all();
    let mut scfg = cluster.sharded_tx_cfg();
    scfg.tc_log_segment_bytes = 4096;
    let recovered = TxEngine::open_sharded(&tc_dir, scfg, TxConfig::default()).unwrap();
    assert_eq!(recovered.stats().current_lsn, 2);
    assert_eq!(recovered.stats().dc_confirmed_lsn, 2);
    assert_eq!(cluster.probe_lsns(), vec![2, 2]);

    let mut ro = recovered.begin().unwrap();
    assert_eq!(ro.get(b"seed").unwrap(), Some(b"v0".to_vec()));
    assert_eq!(ro.get(b"big-unshipped").unwrap(), Some(payload));
    ro.commit().unwrap();
}

#[test]
fn sharded_async_backpressure_conservation_and_linearizability() {
    let cluster = TestCluster::start("async-backpressure", 4, 256);
    let mut scfg = cluster.sharded_tx_cfg();
    // Tiny in-flight cap forces repeated leader backpressure + shipper wakeups.
    scfg.max_inflight_epochs = 2;
    let tx_cfg = TxConfig {
        conflict_table_slots: 128,
        max_retries: 256,
        ..TxConfig::default()
    };
    let engine = TxEngine::open_sharded(cluster.tc_dir(), scfg, tx_cfg).unwrap();

    const ACCOUNTS: usize = 16;
    const INITIAL_BAL: u64 = 1_000;
    const EXPECTED_TOTAL: u64 = ACCOUNTS as u64 * INITIAL_BAL;

    engine
        .transact(|tx| {
            for i in 0..ACCOUNTS {
                let k = format!("acct-{i:02}");
                tx.put(k.as_bytes(), &encode_u64(INITIAL_BAL))?;
            }
            Ok(())
        })
        .unwrap();

    let done = Arc::new(AtomicBool::new(false));
    let audits = Arc::new(AtomicU64::new(0));
    let mut auditor_handles = Vec::new();
    for _ in 0..2 {
        let eng = engine.clone();
        let done_flag = Arc::clone(&done);
        let audit_cnt = Arc::clone(&audits);
        auditor_handles.push(thread::spawn(move || {
            let keys: Vec<Vec<u8>> = (0..ACCOUNTS)
                .map(|i| format!("acct-{i:02}").into_bytes())
                .collect();
            let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
            while !done_flag.load(Ordering::Relaxed) {
                let mut tx = eng.begin().unwrap();
                match tx.get_many(&key_refs) {
                    Ok(vals) => {
                        let sum: u64 = vals.iter().map(|v| decode_u64(v.as_ref().unwrap())).sum();
                        assert_eq!(sum, EXPECTED_TOTAL, "async overlay conservation violated");
                        tx.commit().unwrap();
                        audit_cnt.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(TxError::SnapshotExpired) => continue,
                    Err(e) => panic!("unexpected async auditor error: {e:?}"),
                }
            }
        }));
    }

    const WORKERS: usize = 8;
    const TRANSFERS: usize = 60;
    let barrier = Arc::new(Barrier::new(WORKERS));
    let mut workers = Vec::with_capacity(WORKERS);
    for tid in 0..WORKERS {
        let eng = engine.clone();
        let bar = Arc::clone(&barrier);
        workers.push(thread::spawn(move || {
            bar.wait();
            let mut rng = (tid as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            for _ in 0..TRANSFERS {
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                let from = (rng as usize) % ACCOUNTS;
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                let mut to = (rng as usize) % ACCOUNTS;
                if to == from {
                    to = (to + 1) % ACCOUNTS;
                }
                let amt = ((rng >> 32) % 25) + 1;
                let fk = format!("acct-{from:02}");
                let tk = format!("acct-{to:02}");
                eng.transact(|tx| {
                    let vals = tx.get_many(&[fk.as_bytes(), tk.as_bytes()])?;
                    let fb = decode_u64(vals[0].as_ref().unwrap());
                    let tb = decode_u64(vals[1].as_ref().unwrap());
                    if fb >= amt {
                        tx.put(fk.as_bytes(), &encode_u64(fb - amt))?;
                        tx.put(tk.as_bytes(), &encode_u64(tb + amt))?;
                    }
                    Ok(())
                })
                .unwrap();
            }
        }));
    }

    for w in workers {
        w.join().unwrap();
    }
    done.store(true, Ordering::Relaxed);
    for a in auditor_handles {
        a.join().unwrap();
    }

    assert!(audits.load(Ordering::Relaxed) > 0);
    let expected_lsn = engine.stats().current_lsn;
    // Clean drop drains the async shipper so all 4 shards reach expected_lsn.
    drop(engine);
    assert_eq!(cluster.probe_lsns(), vec![expected_lsn; 4]);

    let reopened = TxEngine::open_sharded(
        cluster.tc_dir(),
        cluster.sharded_tx_cfg(),
        TxConfig::default(),
    )
    .unwrap();
    let mut ro = reopened.begin().unwrap();
    let mut sum = 0u64;
    for i in 0..ACCOUNTS {
        let k = format!("acct-{i:02}");
        sum += decode_u64(&ro.get(k.as_bytes()).unwrap().unwrap());
    }
    assert_eq!(sum, EXPECTED_TOTAL);
}

#[test]
fn sharded_open_rejects_tc_max_item_bytes_exceeding_shard_limit() {
    let root = TempDir::new("max-item-mismatch");
    let small_db_cfg = Config {
        lock_shards: 16,
        max_item_bytes: 4096,
        full_fsync: false,
        ..Config::default()
    };
    let part = PartitionConfig {
        seed_k0: 7,
        seed_k1: 11,
        prefix_len: 0,
    };
    let mut servers = Vec::new();
    let mut endpoints = Vec::new();
    for sid in 0..2u32 {
        let sdir = root.path().join(format!("shard-{sid}"));
        init_shard(
            &sdir,
            ShardMeta {
                cluster_id: 42,
                shard_id: sid,
                num_shards: 2,
                topology_gen: 1,
                partition: part,
                coordinator_epoch: 0,
                last_writer_id: None,
            },
            small_db_cfg.clone(),
        )
        .unwrap();
        let srv = ShardServer::start(
            &sdir,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            small_db_cfg.clone(),
            16,
        )
        .unwrap();
        endpoints.push(srv.local_addr());
        servers.push(srv);
    }

    let cluster_cfg = ClusterConfig {
        cluster_id: 42,
        topology_gen: 1,
        partition: part,
        endpoints,
        connect_timeout: Duration::from_secs(5),
        io_timeout: Duration::from_secs(10),
    };
    let tc_dir = root.path().join("tc-wal");

    // Default ShardedTxConfig has max_item_bytes = 65536 > shard's 4096: must fail with
    // InvalidArgument before writing TC_META or any .tlog file and before fencing shards.
    let mut bad_cfg = ShardedTxConfig::new(cluster_cfg.clone());
    bad_cfg.full_fsync = false;
    assert_eq!(bad_cfg.max_item_bytes, 65536);
    let err = match TxEngine::open_sharded(&tc_dir, bad_cfg, TxConfig::default()) {
        Ok(_) => panic!("expected open_sharded to reject oversized TC max_item_bytes"),
        Err(e) => e,
    };
    assert!(
        matches!(err, TxError::InvalidArgument(_)),
        "expected InvalidArgument, got {err:?}"
    );
    assert!(!tc_dir.join("TC_META").exists());
    assert!(!tc_dir.join("0.tlog").exists());

    // Opening with matching max_item_bytes succeeds and catches oversized writes at Tx::put.
    let mut ok_cfg = ShardedTxConfig::new(cluster_cfg);
    ok_cfg.max_item_bytes = 4096;
    ok_cfg.full_fsync = false;
    let engine = TxEngine::open_sharded(&tc_dir, ok_cfg, TxConfig::default()).unwrap();
    let mut tx = engine.begin().unwrap();
    assert!(matches!(
        tx.put(b"k", &vec![b'x'; 5000]),
        Err(TxError::LimitExceeded(_))
    ));
    drop(tx);
    engine.transact(|tx| tx.put(b"k", b"fits")).unwrap();
    drop(engine);

    for srv in servers {
        srv.shutdown();
    }
}

#[test]
fn sharded_async_reopen_after_external_fence_fails_closed_instead_of_dropping_acked_commits() {
    let cluster = TestCluster::start("async-split-brain", 2, 64);
    let tc_a_dir = cluster.root.path().join("tc-a");
    let tc_b_dir = cluster.root.path().join("tc-b");

    // 1. TC A opens in async mode (wins epoch 1).
    let mut cfg_a = cluster.sharded_tx_cfg();
    cfg_a.max_inflight_epochs = 16;
    let engine_a = TxEngine::open_sharded(&tc_a_dir, cfg_a.clone(), TxConfig::default()).unwrap();

    // 2. TC B opens against the same empty cluster with a separate TC log (fences shards to
    //    epoch 2) and commits B's own LSN 1.
    let engine_b =
        TxEngine::open_sharded(&tc_b_dir, cluster.sharded_tx_cfg(), TxConfig::default()).unwrap();
    engine_b.transact(|tx| tx.put(b"k", b"from-B")).unwrap();

    // 3. TC A (still unaware of epoch 2 in async mode) accepts and acks its own LSN 1 in tc-a's
    //    local TcLog before its background shipper observes Fenced and poisons engine_a.
    let mut tx_a = engine_a.begin().unwrap();
    tx_a.put(b"k", b"from-A").unwrap();
    let lsn_a = tx_a.commit().unwrap();
    assert_eq!(lsn_a, 1);

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !engine_a.stats().poisoned && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(engine_a.stats().poisoned);
    drop(engine_a);

    // 4. Reopening TC A MUST fail closed rather than silently dropping A's acked LSN 1 and
    //    serving B's value (and must not fence TC B).
    let reopen_res = TxEngine::open_sharded(&tc_a_dir, cfg_a, TxConfig::default());
    assert!(
        reopen_res.is_err(),
        "stale TC A must fail closed when cluster epoch advanced past TC_META"
    );

    // TC B must remain unfenced and continue serving its committed history.
    let mut ro_b = engine_b.begin().unwrap();
    assert_eq!(ro_b.get(b"k").unwrap(), Some(b"from-B".to_vec()));
    ro_b.commit().unwrap();
    engine_b.transact(|tx| tx.put(b"k2", b"still-B")).unwrap();
    assert_eq!(engine_b.stats().current_lsn, 2);
}

#[test]
fn sharded_config_bounds_read_pool_conns_below_server_connection_cap() {
    let cluster = TestCluster::start("read-pool-cap", 1, 16);
    let mut scfg = cluster.sharded_tx_cfg();
    scfg.read_pool_conns_per_shard = ramdb_shard::server::DEFAULT_MAX_CONNECTIONS;
    assert!(matches!(scfg.validate(), Err(TxError::InvalidArgument(_))));

    scfg.read_pool_conns_per_shard = ramdb_shard::server::DEFAULT_MAX_CONNECTIONS - 1;
    assert!(scfg.validate().is_ok());
}

#[test]
fn sharded_reopen_after_partial_hello_and_operator_actions() {
    use ramdb_shard::proto::{Request, Response, read_response, write_request};
    use std::io::{BufReader, BufWriter};
    use std::net::TcpStream;

    let probe_meta = |addr: SocketAddr| {
        let stream = TcpStream::connect(addr).unwrap();
        let mut r = BufReader::new(stream.try_clone().unwrap());
        let mut w = BufWriter::new(stream);
        write_request(&mut w, &Request::Probe).unwrap();
        match read_response(&mut r).unwrap() {
            Response::ProbeOk(st) => st.meta,
            other => panic!("unexpected Probe response: {other:?}"),
        }
    };

    let cluster = TestCluster::start("partial-hello-and-ops", 2, 64);
    let tc_a_dir = cluster.tc_dir();
    let tc_b_dir = cluster.root.path().join("tc-misconfigured-fresh");

    // 1. TC A commits 3 LSNs and closes cleanly.
    {
        let engine =
            TxEngine::open_sharded(&tc_a_dir, cluster.sharded_tx_cfg(), TxConfig::default())
                .unwrap();
        engine.transact(|tx| tx.put(b"k1", b"v1")).unwrap();
        engine.transact(|tx| tx.put(b"k2", b"v2")).unwrap();
        engine.transact(|tx| tx.put(b"k3", b"v3")).unwrap();
        assert_eq!(engine.stats().current_lsn, 3);
    }

    let meta_after_a = probe_meta(cluster.endpoints[0]);
    assert_eq!(meta_after_a.coordinator_epoch, 1);
    let tc_a_id = meta_after_a
        .last_writer_id
        .expect("ApplyBlock must stamp last_writer_id");
    assert_ne!(tc_a_id, 0);

    // 2. P2c: A misconfigured fresh TC B opens against the same cluster.
    //    It MUST fail in pre_hello BEFORE sending Hello (leaving shard epochs untouched),
    //    and TC A MUST reopen cleanly afterward.
    let err_b = TxEngine::open_sharded(&tc_b_dir, cluster.sharded_tx_cfg(), TxConfig::default());
    assert!(
        err_b.is_err(),
        "fresh TC B must fail against cluster at LSN 3"
    );
    assert_eq!(
        probe_meta(cluster.endpoints[0]).coordinator_epoch,
        1,
        "failed fresh TC B must not fence shards"
    );
    assert_eq!(
        probe_meta(cluster.endpoints[0]).last_writer_id,
        Some(tc_a_id)
    );

    {
        let engine_a =
            TxEngine::open_sharded(&tc_a_dir, cluster.sharded_tx_cfg(), TxConfig::default())
                .unwrap();
        assert_eq!(engine_a.stats().current_lsn, 3);
        let mut ro = engine_a.begin().unwrap();
        assert_eq!(ro.get(b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(ro.get(b"k3").unwrap(), Some(b"v3".to_vec()));
        ro.commit().unwrap();
    }

    // 3. P2d (read-only): A plain Coordinator::connect_and_recover (no ApplyBlock, no Truncate)
    //    bumps coordinator_epoch but does NOT overwrite last_writer_id -> TC A reopens cleanly.
    let op_ro = Coordinator::connect_and_recover(cluster.cluster_cfg()).unwrap();
    assert_eq!(op_ro.confirmed_lsn(), 3);
    let epoch_after_op_ro = op_ro.coordinator_epoch();
    drop(op_ro);
    assert_eq!(
        probe_meta(cluster.endpoints[0]).last_writer_id,
        Some(tc_a_id)
    );

    // 4. Partial Hello from the SAME TC (shard 0 advances epoch while shard 1 does not)
    //    also reopens cleanly without self-bricking.
    {
        let stream = TcpStream::connect(cluster.endpoints[0]).unwrap();
        let mut r = BufReader::new(stream.try_clone().unwrap());
        let mut w = BufWriter::new(stream);
        write_request(
            &mut w,
            &Request::Hello {
                cluster_id: meta_after_a.cluster_id,
                shard_id: meta_after_a.shard_id,
                num_shards: meta_after_a.num_shards,
                topology_gen: meta_after_a.topology_gen,
                partition: meta_after_a.partition,
                coordinator_epoch: epoch_after_op_ro + 1,
                coordinator_id: tc_a_id,
            },
        )
        .unwrap();
        assert!(matches!(
            read_response(&mut r).unwrap(),
            Response::HelloOk(_)
        ));
    }
    {
        let engine_a =
            TxEngine::open_sharded(&tc_a_dir, cluster.sharded_tx_cfg(), TxConfig::default())
                .unwrap();
        assert_eq!(engine_a.stats().current_lsn, 3);
        engine_a.transact(|tx| tx.put(b"k4", b"v4")).unwrap();
        assert_eq!(engine_a.stats().current_lsn, 4);
    }

    // 5. P2d (mutating operator Truncate): An operator Truncate that rolls back shard 0 from
    //    LSN 4 -> LSN 3 changes shard history and stamps last_writer_id = Some(0), so TC A's
    //    reopen MUST fail closed.
    let next_epoch = probe_meta(cluster.endpoints[0]).coordinator_epoch + 1;
    {
        let stream = TcpStream::connect(cluster.endpoints[0]).unwrap();
        let mut r = BufReader::new(stream.try_clone().unwrap());
        let mut w = BufWriter::new(stream);
        write_request(
            &mut w,
            &Request::Hello {
                cluster_id: meta_after_a.cluster_id,
                shard_id: meta_after_a.shard_id,
                num_shards: meta_after_a.num_shards,
                topology_gen: meta_after_a.topology_gen,
                partition: meta_after_a.partition,
                coordinator_epoch: next_epoch,
                coordinator_id: 0,
            },
        )
        .unwrap();
        assert!(matches!(
            read_response(&mut r).unwrap(),
            Response::HelloOk(_)
        ));
        write_request(&mut w, &Request::Truncate { target_lsn: 3 }).unwrap();
        assert!(matches!(
            read_response(&mut r).unwrap(),
            Response::TruncateOk { current_lsn: 3, .. }
        ));
    }
    assert_eq!(probe_meta(cluster.endpoints[0]).last_writer_id, Some(0));

    let err_after_trunc =
        TxEngine::open_sharded(&tc_a_dir, cluster.sharded_tx_cfg(), TxConfig::default());
    assert!(
        err_after_trunc.is_err(),
        "reopen must fail closed after an operator Truncate modified shard history"
    );
}

#[test]
fn sharded_async_split_brain_when_stale_tc_log_is_ahead_fails_closed() {
    let cluster = TestCluster::start("async-split-brain-ahead", 2, 64);
    let tc_a_dir = cluster.root.path().join("tc-a");
    let tc_b_dir = cluster.root.path().join("tc-b");

    // 1. TC A commits LSN 1 and LSN 2 (leaving tc-a durably at LSN 2) and closes.
    {
        let engine_a =
            TxEngine::open_sharded(&tc_a_dir, cluster.sharded_tx_cfg(), TxConfig::default())
                .unwrap();
        engine_a.transact(|tx| tx.put(b"k", b"from-A-1")).unwrap();
        engine_a.transact(|tx| tx.put(b"k2", b"from-A-2")).unwrap();
        assert_eq!(engine_a.stats().current_lsn, 2);
    }

    // 2. Stand up a second cluster with identical topology where TC B commits only LSN 1
    //    (`k = from-B`), modeling a split-brain where TC A's redo log (LSN 2) is strictly ahead
    //    of TC B's shard history (LSN 1).
    let cluster_b = TestCluster::start("async-split-brain-ahead-b", 2, 64);
    let engine_b =
        TxEngine::open_sharded(&tc_b_dir, cluster_b.sharded_tx_cfg(), TxConfig::default()).unwrap();
    engine_b.transact(|tx| tx.put(b"k", b"from-B")).unwrap();
    assert_eq!(engine_b.stats().current_lsn, 1);

    // 3. Pointing TC A's ahead redo log (LSN 2) at cluster_b (LSN 1, owned by TC B) MUST fail
    //    closed before sending Hello — it must NOT replay A's LSN 2 onto B's LSN 1, and must
    //    NOT fence TC B.
    let mut cfg_a_at_b = cluster_b.sharded_tx_cfg();
    cfg_a_at_b.max_inflight_epochs = 16;
    let reopen_res = TxEngine::open_sharded(&tc_a_dir, cfg_a_at_b, TxConfig::default());
    assert!(
        reopen_res.is_err(),
        "stale TC A with ahead log must fail closed instead of replaying onto B's history"
    );

    let mut ro_b = engine_b.begin().unwrap();
    assert_eq!(ro_b.get(b"k").unwrap(), Some(b"from-B".to_vec()));
    assert_eq!(ro_b.get(b"k2").unwrap(), None);
    ro_b.commit().unwrap();
    engine_b.transact(|tx| tx.put(b"k3", b"still-B")).unwrap();
    assert_eq!(engine_b.stats().current_lsn, 2);
}
