use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use ramdb::Config;
use ramdb_tx::{TxConfig, TxEngine, TxError};

struct TempDir {
    path: std::path::PathBuf,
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
        let path = std::env::temp_dir().join(format!("ramdb-tx-{prefix}-{pid}-{nanos}-{n}"));
        std::fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn path(&self) -> &std::path::Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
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

#[test]
fn basic_crud_ryow_and_abort_on_drop() {
    let dir = TempDir::new("basic");
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();

    // Dropping a tx without commit leaves zero side effects.
    {
        let mut tx = engine.begin().unwrap();
        assert_eq!(tx.read_lsn(), 0);
        tx.put(b"ephemeral", b"gone").unwrap();
        assert_eq!(tx.get(b"ephemeral").unwrap(), Some(b"gone".to_vec()));
        tx.remove(b"ephemeral").unwrap();
        assert_eq!(tx.get(b"ephemeral").unwrap(), None);
        tx.put(b"ephemeral", b"still-dropped").unwrap();
    }
    assert_eq!(engine.stats().current_lsn, 0);

    // Commit writes and verify RYOW via get, get_with, and get_many.
    {
        let mut tx = engine.begin().unwrap();
        assert_eq!(tx.get(b"ephemeral").unwrap(), None);
        tx.put(b"k1", b"v1").unwrap();
        tx.put(b"k2", b"v2").unwrap();
        tx.put(b"k3", b"v3").unwrap();
        tx.remove(b"k2").unwrap();

        let len = tx.get_with(b"k1", |v| v.map(|s| s.len())).unwrap();
        assert_eq!(len, Some(2));
        let missing = tx.get_with(b"k2", |v| v.is_some()).unwrap();
        assert!(!missing);
        let many = tx.get_many(&[b"k1", b"k2", b"k3", b"k4"]).unwrap();
        assert_eq!(
            many,
            vec![Some(b"v1".to_vec()), None, Some(b"v3".to_vec()), None]
        );

        let lsn = tx.commit().unwrap();
        assert_eq!(lsn, 1);
    }

    // Reopen and verify durable state.
    drop(engine);
    let reopened = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();
    assert_eq!(reopened.stats().current_lsn, 1);
    let mut ro = reopened.begin().unwrap();
    assert_eq!(ro.read_lsn(), 1);
    assert_eq!(ro.get(b"k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(ro.get(b"k2").unwrap(), None);
    assert_eq!(
        ro.get_with(b"k3", |v| v.map(|b| b.to_vec())).unwrap(),
        Some(b"v3".to_vec())
    );
    assert_eq!(ro.commit().unwrap(), 1);
}

#[test]
fn write_skew_prevented_sequential_and_concurrent() {
    let dir = TempDir::new("write-skew");
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();

    // Sequential write-skew: invariant A + B >= 100.
    {
        let mut init = engine.begin().unwrap();
        init.put(b"A", &encode_u64(100)).unwrap();
        init.put(b"B", &encode_u64(100)).unwrap();
        init.commit().unwrap();
    }

    let mut t1 = engine.begin().unwrap();
    let mut t2 = engine.begin().unwrap();

    let a1 = decode_u64(&t1.get(b"A").unwrap().unwrap());
    let b1 = decode_u64(&t1.get(b"B").unwrap().unwrap());
    assert!(a1 + b1 >= 100);
    t1.put(b"A", &encode_u64(0)).unwrap();

    let a2 = decode_u64(&t2.get(b"A").unwrap().unwrap());
    let b2 = decode_u64(&t2.get(b"B").unwrap().unwrap());
    assert!(a2 + b2 >= 100);
    t2.put(b"B", &encode_u64(0)).unwrap();

    assert!(t1.commit().is_ok());
    assert!(matches!(t2.commit(), Err(TxError::Conflict)));

    let mut check = engine.begin().unwrap();
    let a = decode_u64(&check.get(b"A").unwrap().unwrap());
    let b = decode_u64(&check.get(b"B").unwrap().unwrap());
    assert_eq!(a + b, 100);
    check.commit().unwrap();

    // Concurrent same-batch write-skew across 40 rounds.
    for round in 0..40u64 {
        {
            let mut reset = engine.begin().unwrap();
            reset.put(b"A", &encode_u64(100)).unwrap();
            reset.put(b"B", &encode_u64(100)).unwrap();
            reset.commit().unwrap();
        }
        let barrier = Arc::new(Barrier::new(2));
        let e1 = engine.clone();
        let e2 = engine.clone();
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);

        let h1 = thread::spawn(move || {
            let mut tx = e1.begin().unwrap();
            let a = decode_u64(&tx.get(b"A").unwrap().unwrap());
            let b = decode_u64(&tx.get(b"B").unwrap().unwrap());
            assert!(a + b >= 100);
            tx.put(b"A", &encode_u64(0)).unwrap();
            b1.wait();
            tx.commit()
        });
        let h2 = thread::spawn(move || {
            let mut tx = e2.begin().unwrap();
            let a = decode_u64(&tx.get(b"A").unwrap().unwrap());
            let b = decode_u64(&tx.get(b"B").unwrap().unwrap());
            assert!(a + b >= 100);
            tx.put(b"B", &encode_u64(0)).unwrap();
            b2.wait();
            tx.commit()
        });

        let r1 = h1.join().unwrap();
        let r2 = h2.join().unwrap();
        assert!(
            matches!(
                (&r1, &r2),
                (Ok(_), Err(TxError::Conflict)) | (Err(TxError::Conflict), Ok(_))
            ),
            "round {round}: expected exactly one commit and one conflict, got ({r1:?}, {r2:?})"
        );

        let mut ro = engine.begin().unwrap();
        let a = decode_u64(&ro.get(b"A").unwrap().unwrap());
        let b = decode_u64(&ro.get(b"B").unwrap().unwrap());
        assert_eq!(a + b, 100, "round {round}: write skew violated invariant");
        ro.commit().unwrap();
    }
}

#[test]
fn lost_update_prevented_under_hot_key_contention() {
    let dir = TempDir::new("lost-update");
    let tx_cfg = TxConfig {
        max_retries: 256,
        ..TxConfig::default()
    };
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), tx_cfg).unwrap();

    engine
        .transact(|tx| tx.put(b"counter", &encode_u64(0)))
        .unwrap();

    let threads = 8usize;
    let per_thread = 40usize;
    let barrier = Arc::new(Barrier::new(threads));

    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let eng = engine.clone();
        let bar = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            bar.wait();
            for _ in 0..per_thread {
                eng.transact(|tx| {
                    let cur = decode_u64(&tx.get(b"counter")?.unwrap());
                    tx.put(b"counter", &encode_u64(cur + 1))
                })
                .unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let mut ro = engine.begin().unwrap();
    let final_val = decode_u64(&ro.get(b"counter").unwrap().unwrap());
    assert_eq!(final_val, (threads * per_thread) as u64);
    assert!(engine.stats().tx_conflicts > 0);
}

#[test]
fn negative_read_phantom_prevented() {
    let dir = TempDir::new("negative-read");
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();

    let mut t1 = engine.begin().unwrap();
    let mut t2 = engine.begin().unwrap();

    assert_eq!(t1.get(b"only-once").unwrap(), None);
    assert_eq!(t2.get(b"only-once").unwrap(), None);

    t1.put(b"only-once", b"t1").unwrap();
    t2.put(b"only-once", b"t2").unwrap();

    assert_eq!(t1.commit().unwrap(), 1);
    assert!(matches!(t2.commit(), Err(TxError::Conflict)));

    let mut ro = engine.begin().unwrap();
    assert_eq!(ro.get(b"only-once").unwrap(), Some(b"t1".to_vec()));
}

#[test]
fn blind_write_coalescing_and_parallel_apply_durable() {
    let dir = TempDir::new("blind-write");
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();

    // Concurrent blind writes (empty read set) on the same key must all commit cleanly.
    let threads = 8usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);
    for id in 0..threads {
        let eng = engine.clone();
        let bar = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let mut tx = eng.begin().unwrap();
            tx.put(b"blind", &encode_u64(id as u64)).unwrap();
            bar.wait();
            tx.commit().unwrap()
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let before_reopen = {
        let mut ro = engine.begin().unwrap();
        let v = decode_u64(&ro.get(b"blind").unwrap().unwrap());
        assert!(v < threads as u64);
        v
    };

    // Exercise parallel apply_unique_ops (>= 512 unique keys in a single batch).
    let mut big = engine.begin().unwrap();
    for i in 0..700u64 {
        let k = format!("bulk-{i:04}");
        big.put(k.as_bytes(), &encode_u64(i * 3)).unwrap();
    }
    let big_lsn = big.commit().unwrap();

    drop(engine);
    let reopened = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();
    assert_eq!(reopened.stats().current_lsn, big_lsn);
    let mut ro = reopened.begin().unwrap();
    assert_eq!(
        decode_u64(&ro.get(b"blind").unwrap().unwrap()),
        before_reopen
    );
    for i in 0..700u64 {
        let k = format!("bulk-{i:04}");
        assert_eq!(decode_u64(&ro.get(k.as_bytes()).unwrap().unwrap()), i * 3);
    }
}

#[test]
fn read_only_fast_path_and_snapshot_isolation() {
    let dir = TempDir::new("ro-fast-path");
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();

    {
        let mut tx = engine.begin().unwrap();
        tx.put(b"x", b"old-x").unwrap();
        tx.put(b"y", b"old-y").unwrap();
        assert_eq!(tx.commit().unwrap(), 1);
    }

    let mut ro = engine.begin().unwrap();
    assert_eq!(ro.read_lsn(), 1);
    assert_eq!(ro.get(b"x").unwrap(), Some(b"old-x".to_vec()));

    // Concurrent read-write transaction updates both x and y.
    {
        let mut rw = engine.begin().unwrap();
        rw.put(b"x", b"new-x").unwrap();
        rw.put(b"y", b"new-y").unwrap();
        assert_eq!(rw.commit().unwrap(), 2);
    }

    // `ro` still sees consistent snapshot at LSN 1 and commits with zero batches added.
    assert_eq!(ro.get(b"y").unwrap(), Some(b"old-y".to_vec()));
    let before = engine.stats();
    assert_eq!(ro.commit().unwrap(), 1);
    let after = engine.stats();
    assert_eq!(after.current_lsn, 2);
    assert_eq!(after.batches_committed, before.batches_committed);
    assert_eq!(
        after.tx_read_only_committed,
        before.tx_read_only_committed + 1
    );
}

#[test]
fn failed_op_poisons_tx_even_on_empty_write_set() {
    let dir = TempDir::new("tx-poison");
    let db_cfg = Config {
        max_item_bytes: 64,
        ..fast_db_cfg()
    };
    let engine = TxEngine::open_local(dir.path(), db_cfg, TxConfig::default()).unwrap();

    // Failed get poisons the tx; subsequent operations and commit() must fail with TxPoisoned.
    let mut tx = engine.begin().unwrap();
    assert!(matches!(tx.get(b""), Err(TxError::InvalidArgument(_))));
    assert!(matches!(tx.get(b"a"), Err(TxError::TxPoisoned)));
    assert!(matches!(
        tx.get_with(b"a", |_| ()),
        Err(TxError::TxPoisoned)
    ));
    assert!(matches!(tx.get_many(&[]), Err(TxError::TxPoisoned)));
    assert!(matches!(tx.put(b"a", b"1"), Err(TxError::TxPoisoned)));
    assert!(matches!(tx.remove(b"a"), Err(TxError::TxPoisoned)));
    assert!(matches!(tx.commit(), Err(TxError::TxPoisoned)));

    // Oversized value poisons the tx; earlier buffered writes must NOT be committed.
    let mut tx2 = engine.begin().unwrap();
    tx2.put(b"ok", b"val").unwrap();
    assert!(matches!(
        tx2.put(b"big", &[0u8; 64]),
        Err(TxError::LimitExceeded(_))
    ));
    assert!(matches!(tx2.commit(), Err(TxError::TxPoisoned)));

    let mut ro = engine.begin().unwrap();
    assert_eq!(ro.get(b"ok").unwrap(), None);
}

#[test]
fn bank_transfers_conservation_and_group_commit_batching() {
    let dir = TempDir::new("bank");
    let tx_cfg = TxConfig {
        conflict_table_slots: 64, // deliberately tiny to stress hash collisions
        max_retries: 128,
        ..TxConfig::default()
    };
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), tx_cfg).unwrap();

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
    let audit_runs = Arc::new(AtomicU64::new(0));
    let mut auditors = Vec::new();
    for _ in 0..2 {
        let eng = engine.clone();
        let done_flag = Arc::clone(&done);
        let audits = Arc::clone(&audit_runs);
        auditors.push(thread::spawn(move || {
            while !done_flag.load(Ordering::Relaxed) {
                let mut tx = eng.begin().unwrap();
                let mut sum = 0u64;
                for i in 0..ACCOUNTS {
                    let k = format!("acct-{i:02}");
                    sum += decode_u64(&tx.get(k.as_bytes()).unwrap().unwrap());
                }
                assert_eq!(sum, EXPECTED_TOTAL, "conservation violated during audit");
                tx.commit().unwrap();
                audits.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    const WORKERS: usize = 12;
    const TRANSFERS_PER_WORKER: usize = 120;
    let barrier = Arc::new(Barrier::new(WORKERS));
    let mut workers = Vec::with_capacity(WORKERS);
    for tid in 0..WORKERS {
        let eng = engine.clone();
        let bar = Arc::clone(&barrier);
        workers.push(thread::spawn(move || {
            bar.wait();
            let mut state = (tid as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            for _ in 0..TRANSFERS_PER_WORKER {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let from = (state as usize) % ACCOUNTS;
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let mut to = (state as usize) % ACCOUNTS;
                if to == from {
                    to = (to + 1) % ACCOUNTS;
                }
                let amt = ((state >> 32) % 25) + 1;
                let from_k = format!("acct-{from:02}");
                let to_k = format!("acct-{to:02}");

                eng.transact(|tx| {
                    let fb = decode_u64(&tx.get(from_k.as_bytes())?.unwrap());
                    let tb = decode_u64(&tx.get(to_k.as_bytes())?.unwrap());
                    if fb >= amt {
                        tx.put(from_k.as_bytes(), &encode_u64(fb - amt))?;
                        tx.put(to_k.as_bytes(), &encode_u64(tb + amt))?;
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
    for a in auditors {
        a.join().unwrap();
    }

    assert!(audit_runs.load(Ordering::Relaxed) > 0);
    let stats = engine.stats();
    assert!(!stats.poisoned);
    assert!(stats.tx_committed > 0);
    assert!(
        stats.batches_committed < stats.tx_committed,
        "expected group commit batching (batches={}, committed={})",
        stats.batches_committed,
        stats.tx_committed
    );

    drop(engine);
    let reopened = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();
    let mut ro = reopened.begin().unwrap();
    let mut sum = 0u64;
    for i in 0..ACCOUNTS {
        let k = format!("acct-{i:02}");
        sum += decode_u64(&ro.get(k.as_bytes()).unwrap().unwrap());
    }
    assert_eq!(sum, EXPECTED_TOTAL);
}

#[test]
fn strict_linearizability_read_after_commit() {
    let dir = TempDir::new("linearizability");
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();

    const ROUNDS: u64 = 80;
    let published = Arc::new(AtomicU64::new(0));
    let writer_eng = engine.clone();
    let writer_pub = Arc::clone(&published);

    let writer = thread::spawn(move || {
        for i in 1..=ROUNDS {
            let mut tx = writer_eng.begin().unwrap();
            tx.put(b"seq", &encode_u64(i)).unwrap();
            tx.commit().unwrap();
            writer_pub.store(i, Ordering::Release);
        }
    });

    let mut observed = 0u64;
    while observed < ROUNDS {
        let floor = published.load(Ordering::Acquire);
        if floor > 0 {
            let mut ro = engine.begin().unwrap();
            let got = decode_u64(&ro.get(b"seq").unwrap().unwrap());
            assert!(
                got >= floor,
                "stale read after commit returned: floor={floor}, got={got}"
            );
            observed = got;
        } else {
            thread::yield_now();
        }
    }
    writer.join().unwrap();
}

#[test]
fn auto_snapshot_and_reopen_durability() {
    let dir = TempDir::new("auto-snap");
    let db_cfg = Config {
        lock_shards: 16,
        wal_file_threshold: 2048,
        full_fsync: false,
        ..Config::default()
    };
    let tx_cfg = TxConfig {
        auto_snapshot: true,
        ..TxConfig::default()
    };
    let engine = TxEngine::open_local(dir.path(), db_cfg.clone(), tx_cfg.clone()).unwrap();

    let payload = vec![b'z'; 512];
    for i in 0..40u64 {
        let k = format!("snap-key-{i:03}");
        engine
            .transact(|tx| tx.put(k.as_bytes(), &payload))
            .unwrap();
    }

    let stats = engine.stats();
    assert!(stats.last_snapshot_error.is_none());
    let expected_lsn = stats.current_lsn;
    assert_eq!(expected_lsn, 40);

    // Drop waits for any in-flight background snapshot.
    drop(engine);

    // At least one snapshot file should exist on disk.
    let has_snap = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| e.file_name().to_string_lossy().ends_with(".snap"));
    assert!(has_snap, "expected auto_snapshot to produce a .snap file");

    let reopened = TxEngine::open_local(dir.path(), db_cfg, tx_cfg).unwrap();
    assert_eq!(reopened.stats().current_lsn, expected_lsn);
    {
        let mut ro = reopened.begin().unwrap();
        for i in 0..40u64 {
            let k = format!("snap-key-{i:03}");
            assert_eq!(ro.get(k.as_bytes()).unwrap().as_deref(), Some(&payload[..]));
        }
    }

    let next_lsn = {
        let mut tx = reopened.begin().unwrap();
        tx.put(b"after-reopen", b"ok").unwrap();
        tx.commit().unwrap()
    };
    assert_eq!(next_lsn, expected_lsn + 1);
}

#[test]
fn transact_max_retries_and_non_retryable_errors() {
    let dir = TempDir::new("transact-retries");
    let tx_cfg = TxConfig {
        max_retries: 0,
        ..TxConfig::default()
    };
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), tx_cfg).unwrap();

    // Non-retryable error stops immediately on attempt 1.
    let mut calls = 0usize;
    let err = engine.transact(|tx| {
        calls += 1;
        tx.put(b"", b"bad")
    });
    assert!(matches!(err, Err(TxError::InvalidArgument(_))));
    assert_eq!(calls, 1);

    // With max_retries == 0, a forced conflict is not retried.
    engine.transact(|tx| tx.put(b"k", b"v0")).unwrap();
    let eng_for_conflict = engine.clone();
    let mut conflict_calls = 0usize;
    let err = engine.transact(|tx| {
        conflict_calls += 1;
        let _ = tx.get(b"k")?;
        // Interleave a committing writer before this tx commits.
        eng_for_conflict.transact(|w| w.put(b"k", b"v1"))?;
        tx.put(b"k", b"v2")
    });
    assert!(matches!(err, Err(TxError::Conflict)));
    assert_eq!(conflict_calls, 1);
}

#[test]
fn all_conflicting_batch_does_not_advance_lsn() {
    let dir = TempDir::new("all-conflict-batch");
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();

    engine.transact(|tx| tx.put(b"hot", b"v0")).unwrap();

    // Pin two transactions at LSN 1 reading "hot".
    let mut t1 = engine.begin().unwrap();
    let mut t2 = engine.begin().unwrap();
    assert_eq!(t1.get(b"hot").unwrap(), Some(b"v0".to_vec()));
    assert_eq!(t2.get(b"hot").unwrap(), Some(b"v0".to_vec()));
    t1.put(b"hot", b"t1").unwrap();
    t2.put(b"hot", b"t2").unwrap();

    // Advance "hot" to LSN 2 so both t1 and t2 must conflict.
    engine.transact(|tx| tx.put(b"hot", b"v1")).unwrap();
    let before = engine.stats();
    assert_eq!(before.current_lsn, 2);

    let barrier = Arc::new(Barrier::new(2));
    let b1 = Arc::clone(&barrier);
    let b2 = Arc::clone(&barrier);
    let h1 = thread::spawn(move || {
        b1.wait();
        t1.commit()
    });
    let h2 = thread::spawn(move || {
        b2.wait();
        t2.commit()
    });

    assert!(matches!(h1.join().unwrap(), Err(TxError::Conflict)));
    assert!(matches!(h2.join().unwrap(), Err(TxError::Conflict)));

    let after = engine.stats();
    assert_eq!(after.current_lsn, before.current_lsn);
    assert_eq!(after.batches_committed, before.batches_committed);
    assert_eq!(after.tx_conflicts, before.tx_conflicts + 2);
}

#[test]
fn leader_handoff_prevents_commit_starvation_under_sustained_writes() {
    let dir = TempDir::new("leader-handoff");
    let tx_cfg = TxConfig {
        max_batch_txns: 1,
        ..TxConfig::default()
    };
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), tx_cfg).unwrap();

    // 8 writers hammer continuous single-tx batches; record the LSN visible right when the
    // LSN-1 committer returns. With single-batch baton handoff, LSN 1 must return promptly
    // instead of being pinned in a drain loop until all 800 commits complete.
    const WRITERS: usize = 8;
    const PER_WRITER: usize = 100;
    let barrier = Arc::new(Barrier::new(WRITERS));
    let lsn1_observed_current = Arc::new(AtomicU64::new(u64::MAX));

    let mut handles = Vec::with_capacity(WRITERS);
    for tid in 0..WRITERS {
        let eng = engine.clone();
        let bar = Arc::clone(&barrier);
        let obs = Arc::clone(&lsn1_observed_current);
        handles.push(thread::spawn(move || {
            bar.wait();
            for i in 0..PER_WRITER {
                let mut tx = eng.begin().unwrap();
                tx.put(format!("t{tid}-{i}").as_bytes(), b"v").unwrap();
                let lsn = tx.commit().unwrap();
                if lsn == 1 {
                    obs.store(eng.stats().current_lsn, Ordering::Relaxed);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let total = (WRITERS * PER_WRITER) as u64;
    assert_eq!(engine.stats().current_lsn, total);
    let seen = lsn1_observed_current.load(Ordering::Relaxed);
    assert!(
        seen < total / 2,
        "LSN 1 committer starved until current_lsn={seen} (total={total})"
    );
}

#[test]
fn max_batch_txns_splits_overflow_across_handoffs() {
    let dir = TempDir::new("batch-split");
    let tx_cfg = TxConfig {
        max_batch_txns: 2,
        ..TxConfig::default()
    };
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), tx_cfg).unwrap();

    const WRITERS: usize = 8;
    let barrier = Arc::new(Barrier::new(WRITERS));
    let mut handles = Vec::with_capacity(WRITERS);
    for tid in 0..WRITERS {
        let eng = engine.clone();
        let bar = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let mut tx = eng.begin().unwrap();
            tx.put(format!("k-{tid}").as_bytes(), b"ok").unwrap();
            bar.wait();
            tx.commit().unwrap()
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let stats = engine.stats();
    assert_eq!(stats.tx_committed, WRITERS as u64);
    assert!(
        stats.batches_committed >= (WRITERS / 2) as u64,
        "expected >= 4 batches with max_batch_txns=2, got {}",
        stats.batches_committed
    );
}

#[test]
fn multi_writer_follower_linearizability() {
    let dir = TempDir::new("follower-linearizability");
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();

    const WRITERS: usize = 6;
    const ROUNDS: u64 = 60;
    let floors: Arc<Vec<AtomicU64>> = Arc::new((0..WRITERS).map(|_| AtomicU64::new(0)).collect());
    let done = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(WRITERS));

    let mut handles = Vec::with_capacity(WRITERS);
    for tid in 0..WRITERS {
        let eng = engine.clone();
        let fl = Arc::clone(&floors);
        let bar = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let key = format!("w-{tid}");
            bar.wait();
            for seq in 1..=ROUNDS {
                let mut tx = eng.begin().unwrap();
                tx.put(key.as_bytes(), &encode_u64(seq)).unwrap();
                tx.commit().unwrap();
                fl[tid].store(seq, Ordering::Release);
            }
        }));
    }

    let reader_eng = engine.clone();
    let reader_floors = Arc::clone(&floors);
    let reader_done = Arc::clone(&done);
    let reader = thread::spawn(move || {
        while !reader_done.load(Ordering::Acquire) {
            let snapshot_floors: Vec<u64> = reader_floors
                .iter()
                .map(|a| a.load(Ordering::Acquire))
                .collect();
            let mut ro = reader_eng.begin().unwrap();
            for (tid, &floor) in snapshot_floors.iter().enumerate() {
                if floor > 0 {
                    let key = format!("w-{tid}");
                    let got = decode_u64(&ro.get(key.as_bytes()).unwrap().unwrap());
                    assert!(
                        got >= floor,
                        "stale read after follower commit on w-{tid}: floor={floor}, got={got}"
                    );
                }
            }
            ro.commit().unwrap();
        }
    });

    for h in handles {
        h.join().unwrap();
    }
    done.store(true, Ordering::Release);
    reader.join().unwrap();
}

#[test]
fn post_reopen_occ_conflict_same_batch_negative_read_and_remove_conflict() {
    let dir = TempDir::new("reopen-occ");
    {
        let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();
        engine
            .transact(|tx| {
                tx.put(b"A", &encode_u64(100))?;
                tx.put(b"B", &encode_u64(100))?;
                tx.put(b"del-target", b"alive")
            })
            .unwrap();
        assert_eq!(engine.stats().current_lsn, 1);
    }

    // Reopen at non-zero LSN (fresh zero-initialized ConflictTable) and verify write-skew conflict.
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();
    assert_eq!(engine.stats().current_lsn, 1);

    let mut t1 = engine.begin().unwrap();
    let mut t2 = engine.begin().unwrap();
    let _ = t1.get(b"A").unwrap();
    let _ = t1.get(b"B").unwrap();
    let _ = t2.get(b"A").unwrap();
    let _ = t2.get(b"B").unwrap();
    t1.put(b"A", &encode_u64(0)).unwrap();
    t2.put(b"B", &encode_u64(0)).unwrap();
    assert_eq!(t1.commit().unwrap(), 2);
    assert!(matches!(t2.commit(), Err(TxError::Conflict)));

    // Read vs concurrent remove conflict.
    let mut r_tx = engine.begin().unwrap();
    assert_eq!(r_tx.get(b"del-target").unwrap(), Some(b"alive".to_vec()));
    r_tx.put(b"derived", b"from-alive").unwrap();

    engine.transact(|tx| tx.remove(b"del-target")).unwrap();
    assert!(matches!(r_tx.commit(), Err(TxError::Conflict)));

    // Barrier-synchronized same-batch negative-read phantom conflict.
    for round in 0..20u64 {
        let key = format!("phantom-{round}");
        let barrier = Arc::new(Barrier::new(2));
        let e1 = engine.clone();
        let e2 = engine.clone();
        let k1 = key.clone();
        let k2 = key;
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);

        let h1 = thread::spawn(move || {
            let mut tx = e1.begin().unwrap();
            assert_eq!(tx.get(k1.as_bytes()).unwrap(), None);
            tx.put(k1.as_bytes(), b"1").unwrap();
            b1.wait();
            tx.commit()
        });
        let h2 = thread::spawn(move || {
            let mut tx = e2.begin().unwrap();
            assert_eq!(tx.get(k2.as_bytes()).unwrap(), None);
            tx.put(k2.as_bytes(), b"2").unwrap();
            b2.wait();
            tx.commit()
        });
        let r1 = h1.join().unwrap();
        let r2 = h2.join().unwrap();
        assert!(matches!(
            (&r1, &r2),
            (Ok(_), Err(TxError::Conflict)) | (Err(TxError::Conflict), Ok(_))
        ));
    }
}

#[test]
fn torn_tail_diagnostics_preserved_on_open() {
    use std::io::Write as _;

    let dir = TempDir::new("torn-tail-stats");
    {
        let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();
        engine.transact(|tx| tx.put(b"k1", b"v1")).unwrap();
        assert_eq!(engine.stats().torn_tail_bytes_truncated, 0);
        assert_eq!(engine.stats().torn_tail_reason, None);
    }

    // Append a torn trailing garbage fragment to the active WAL file.
    let wal_path = dir.path().join("0.log");
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&wal_path)
        .unwrap();
    f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03])
        .unwrap();
    f.sync_all().unwrap();
    drop(f);

    let reopened = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();
    let stats = reopened.stats();
    assert_eq!(stats.current_lsn, 1);
    assert_eq!(stats.torn_tail_bytes_truncated, 7);
    assert!(stats.torn_tail_reason.is_some());
    drop(reopened);

    // Subsequent clean reopen reports zero truncated tail bytes.
    let clean = TxEngine::open_local(dir.path(), fast_db_cfg(), TxConfig::default()).unwrap();
    assert_eq!(clean.stats().torn_tail_bytes_truncated, 0);
    assert_eq!(clean.stats().torn_tail_reason, None);
}

#[test]
fn snapshot_failure_surfaced_without_subsequent_write() {
    let dir = TempDir::new("snap-fail-stats");
    let db_cfg = Config {
        lock_shards: 16,
        wal_file_threshold: 512,
        full_fsync: false,
        ..Config::default()
    };
    let engine = TxEngine::open_local(dir.path(), db_cfg, TxConfig::default()).unwrap();

    // Write enough bytes in LSN 1 so LSN 2 recommends a snapshot.
    engine
        .transact(|tx| tx.put(b"seed", &[b'x'; 4096]))
        .unwrap();

    // Block creation of the temp snapshot file for LSN 2 with a colliding directory.
    std::fs::create_dir(dir.path().join("__2.snap.tmp")).unwrap();
    engine.transact(|tx| tx.put(b"trigger", b"1")).unwrap();
    assert_eq!(engine.stats().current_lsn, 2);

    // Poll stats() with NO subsequent writes: the failed snapshot must surface once finished.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut saw_error = false;
    while std::time::Instant::now() < deadline {
        if engine.stats().last_snapshot_error.is_some() {
            saw_error = true;
            break;
        }
        thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(
        saw_error,
        "expected stats().last_snapshot_error to surface without another write"
    );

    // Subsequent writes remain healthy and unpoisoned.
    engine.transact(|tx| tx.put(b"after-fail", b"2")).unwrap();
    let stats = engine.stats();
    assert!(!stats.poisoned);
    assert_eq!(stats.current_lsn, 3);
}

#[test]
fn transact_retries_overloaded_with_backoff() {
    assert!(TxError::Overloaded("queue full".into()).is_retryable());

    let dir = TempDir::new("retry-overloaded");
    let tx_cfg = TxConfig {
        max_retries: 8,
        ..TxConfig::default()
    };
    let engine = TxEngine::open_local(dir.path(), fast_db_cfg(), tx_cfg).unwrap();

    let mut calls = 0usize;
    engine
        .transact(|tx| {
            calls += 1;
            if calls <= 2 {
                return Err(TxError::Overloaded("simulated backpressure".into()));
            }
            tx.put(b"ok", b"after-retry")
        })
        .unwrap();
    assert_eq!(calls, 3);

    let mut ro = engine.begin().unwrap();
    assert_eq!(ro.get(b"ok").unwrap(), Some(b"after-retry".to_vec()));
    ro.commit().unwrap();
}
