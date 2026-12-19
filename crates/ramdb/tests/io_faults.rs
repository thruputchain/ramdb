use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use ramdb::format::{DbFileName, FILE_HEADER_SIZE, FRAME_HEADER_SIZE, FileHeader, FileKind};
use ramdb::{Config, Database, Error};

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("ramdb-iofault-{label}-{pid}-{id}"));
        let _ = fs::remove_dir_all(&path);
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

fn fault_cfg() -> Config {
    Config {
        initial_buckets: 256,
        lock_shards: 16,
        write_heads: 4,
        wal_file_threshold: 128 * 1024 * 1024,
        wal_write_ahead_bytes: 0,
        collect_sync_stats: true,
        full_fsync: false,
        ..Config::default()
    }
}

#[test]
fn failed_snapshot_open_and_rename_preserve_coverage_and_unpin_view() {
    let dir = TempDir::new("snap-fault");
    let mut db = Database::open(dir.path(), fault_cfg()).unwrap();
    let reader = db.reader();

    // Epoch 1: baseline durable snapshot at LSN 1.
    db.put(b"k1", b"v1").unwrap();
    let (lsn1, snap1) = db.sync_and_snapshot().unwrap();
    assert_eq!(lsn1, 1);
    snap1.wait().unwrap();
    assert_eq!(db.stats().max_snapshot_end_lsn, 1);
    assert!(dir.path().join("1.snap").is_file());

    // Failure point A: opening the temp snapshot file fails deterministically with EISDIR.
    let tmp2 = dir.path().join(DbFileName::snapshot_tmp_name(2));
    fs::create_dir(&tmp2).unwrap();
    db.put(b"k1", b"v2").unwrap();
    db.put(b"k2", b"v2").unwrap();
    let (lsn2, snap2) = db.sync_and_snapshot().unwrap();
    assert_eq!(lsn2, 2);
    assert!(matches!(snap2.wait(), Err(Error::Io(_))));

    // Sync succeeded, snapshot failed cleanly without leaking lock/flag/view or advancing coverage.
    assert_eq!(reader.get(b"k1").as_deref(), Some(b"v2".as_slice()));
    assert_eq!(reader.get(b"k2").as_deref(), Some(b"v2".as_slice()));
    let st = db.stats();
    assert!(!st.snapshot_in_progress);
    assert_eq!(st.active_read_views, 0);
    assert_eq!(st.max_snapshot_end_lsn, 1);
    assert!(dir.path().join("1.snap").is_file());
    assert!(dir.path().join("0.log").is_file());

    fs::remove_dir(&tmp2).unwrap();

    // Failure point B: temp snapshot writes and syncs, then atomic rename onto non-empty
    // directory `3.snap/` fails deterministically with EISDIR/ENOTEMPTY.
    let snap3_dir = dir.path().join(DbFileName::snapshot_name(3));
    fs::create_dir(&snap3_dir).unwrap();
    fs::write(snap3_dir.join("blocker"), b"x").unwrap();
    db.put(b"k3", b"v3").unwrap();
    let (lsn3, snap3) = db.sync_and_snapshot().unwrap();
    assert_eq!(lsn3, 3);
    assert!(matches!(snap3.wait(), Err(Error::Io(_))));

    assert!(!dir.path().join(DbFileName::snapshot_tmp_name(3)).exists());
    let st = db.stats();
    assert!(!st.snapshot_in_progress);
    assert_eq!(st.active_read_views, 0);
    assert_eq!(st.max_snapshot_end_lsn, 1);

    fs::remove_dir_all(&snap3_dir).unwrap();

    // Subsequent snapshot succeeds cleanly once path is writable again.
    db.put(b"k4", b"v4").unwrap();
    let (lsn4, snap4) = db.sync_and_snapshot().unwrap();
    assert_eq!(lsn4, 4);
    let stats4 = snap4.wait().unwrap();
    assert_eq!(stats4.end_lsn, 4);
    assert_eq!(stats4.items, 4);
    assert_eq!(db.stats().max_snapshot_end_lsn, 4);
    assert!(!db.stats().snapshot_in_progress);
    assert_eq!(db.stats().active_read_views, 0);

    drop(db);

    assert_eq!(Database::verify(dir.path()).unwrap(), 4);
    let db = Database::open(dir.path(), fault_cfg()).unwrap();
    assert_eq!(db.get(b"k1").as_deref(), Some(b"v2".as_slice()));
    assert_eq!(db.get(b"k2").as_deref(), Some(b"v2".as_slice()));
    assert_eq!(db.get(b"k3").as_deref(), Some(b"v3".as_slice()));
    assert_eq!(db.get(b"k4").as_deref(), Some(b"v4".as_slice()));
}

#[test]
fn poisoned_wal_rollover_rejects_future_writes_and_hides_uncommitted_state() {
    let dir = TempDir::new("wal-poison");
    let mut cfg = fault_cfg();
    cfg.wal_file_threshold = 512;

    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    let reader = db.reader();

    // Block rollover target `1.log` with a directory so rollover after commit 0 fails with EISDIR.
    fs::create_dir(dir.path().join("1.log")).unwrap();

    // Write > 512 bytes so epoch 1 commits durably to `0.log` and then triggers rollover.
    let v1 = vec![0x11u8; 700];
    db.put(b"k1", &v1).unwrap();
    assert_eq!(db.sync().unwrap(), 1);
    let view1 = db.snapshot();
    assert_eq!(view1.lsn(), 1);

    // Attempt epoch 2: even if `put` runs before the worker finishes poisoning, `sync()` MUST
    // fail because the WAL worker exited on rollover error before processing commit 1.
    let v2 = vec![0x22u8; 700];
    let _ = db.put(b"k1", &v2);
    let _ = db.put(b"k_uncommitted", b"never_visible");
    assert!(matches!(db.sync(), Err(Error::Io(_))));

    // Committed readers and pinned ReadViews MUST NOT observe any uncommitted epoch-2 writes.
    assert_eq!(db.stats().current_lsn, 1);
    assert_eq!(reader.get(b"k1").as_deref(), Some(v1.as_slice()));
    assert_eq!(reader.get(b"k_uncommitted"), None);
    assert_eq!(view1.get(b"k1").as_deref(), Some(v1.as_slice()));
    assert_eq!(view1.get(b"k_uncommitted"), None);

    // Once poisoned, all subsequent mutations, syncs, and snapshots fail cleanly.
    assert!(matches!(db.put(b"k3", b"v3"), Err(Error::Io(_))));
    assert!(matches!(db.remove(b"k1"), Err(Error::Io(_))));
    assert!(matches!(db.sync(), Err(Error::Io(_))));
    assert!(matches!(db.sync_and_snapshot(), Err(Error::Io(_))));
    assert!(!db.stats().snapshot_in_progress);
    assert_eq!(db.stats().active_read_views, 1);

    drop(view1);
    drop(db);

    // Removing the blocking directory lets recovery reopen cleanly at LSN 1.
    fs::remove_dir(dir.path().join("1.log")).unwrap();
    assert_eq!(Database::verify(dir.path()).unwrap(), 1);

    let db = Database::open(dir.path(), cfg).unwrap();
    assert_eq!(db.stats().current_lsn, 1);
    assert_eq!(db.get(b"k1").as_deref(), Some(v1.as_slice()));
    assert_eq!(db.get(b"k_uncommitted"), None);
    assert_eq!(db.get(b"k3"), None);
}

#[test]
fn open_fails_cleanly_when_initial_wal_path_blocked() {
    let dir = TempDir::new("open-fault");
    fs::create_dir(dir.path().join("0.log")).unwrap();

    assert!(matches!(
        Database::open(dir.path(), fault_cfg()),
        Err(Error::Io(_))
    ));

    // Directory lock was released on open failure; removing blocker allows clean open.
    fs::remove_dir(dir.path().join("0.log")).unwrap();
    let mut db = Database::open(dir.path(), fault_cfg()).unwrap();
    db.put(b"ok", b"yes").unwrap();
    assert_eq!(db.sync().unwrap(), 1);
}

#[test]
fn torn_wal_frame_headers_and_rollover_file_header_recover_at_every_byte() {
    // 1. Exhaustively truncate a second WAL batch at every single intermediate byte offset
    //    (partial DataChunk header 1..15, partial payload, partial Commit header 1..15,
    //    partial Commit payload) and verify clean recovery to LSN 1.
    let src = TempDir::new("torn-src");
    let base_len = {
        let mut db = Database::open(src.path(), fault_cfg()).unwrap();
        db.put(b"k1", b"committed_v1").unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        let len = fs::metadata(src.path().join("0.log")).unwrap().len();

        db.put(b"k1", b"uncommitted_v2").unwrap();
        db.put(b"k2", b"batch2_value").unwrap();
        assert_eq!(db.sync().unwrap(), 2);
        len
    };

    let full_wal = fs::read(src.path().join("0.log")).unwrap();
    assert!(full_wal.len() as u64 > base_len + (FRAME_HEADER_SIZE as u64) * 2);

    // Every strict prefix between the end of batch 1 and the last byte before batch 2's
    // completed commit frame must recover cleanly to LSN 1 and truncate back to `base_len`.
    for cut in (base_len as usize + 1)..full_wal.len() {
        let dir = TempDir::new("torn-cut");
        fs::write(dir.path().join("0.log"), &full_wal[..cut]).unwrap();

        let db = Database::open(dir.path(), fault_cfg()).unwrap();
        assert_eq!(
            db.stats().current_lsn,
            1,
            "expected clean recovery to LSN 1 at truncation offset {cut} (base={base_len}, full={})",
            full_wal.len()
        );
        assert_eq!(db.get(b"k1").as_deref(), Some(b"committed_v1".as_slice()));
        assert_eq!(db.get(b"k2"), None);
        drop(db);
        assert_eq!(
            fs::metadata(dir.path().join("0.log")).unwrap().len(),
            base_len
        );
    }

    // 2. Exhaustively truncate a freshly rolled `1.log` FileHeader at every byte 1..31
    //    and verify clean recovery to LSN 1.
    let valid_rollover_hdr = FileHeader {
        kind: FileKind::Wal,
        begin_lsn: 1,
        file_salt: 0x1234_5678_9ABC_DEF0,
    }
    .encode();
    for cut in 1..FILE_HEADER_SIZE {
        let dir = TempDir::new("torn-rollover-hdr");
        fs::write(dir.path().join("0.log"), &full_wal[..base_len as usize]).unwrap();
        fs::write(dir.path().join("1.log"), &valid_rollover_hdr[..cut]).unwrap();

        let db = Database::open(dir.path(), fault_cfg()).unwrap();
        assert_eq!(db.stats().current_lsn, 1);
        assert_eq!(db.get(b"k1").as_deref(), Some(b"committed_v1".as_slice()));
    }

    // 2b. A zero-filled trailing rollover file (24 or 4096 zero bytes from filesystem extent
    //     allocation before header flush) must also recover cleanly to LSN 1.
    for zero_len in [FILE_HEADER_SIZE, 4096] {
        let dir = TempDir::new("zero-rollover-hdr");
        fs::write(dir.path().join("0.log"), &full_wal[..base_len as usize]).unwrap();
        fs::write(dir.path().join("1.log"), vec![0u8; zero_len]).unwrap();

        let db = Database::open(dir.path(), fault_cfg()).unwrap();
        assert_eq!(db.stats().current_lsn, 1);
        assert_eq!(db.get(b"k1").as_deref(), Some(b"committed_v1".as_slice()));
    }

    // 3. A corrupted (non-prefix, non-zero) short rollover FileHeader MUST still fail with Corruption.
    let bad_dir = TempDir::new("bad-rollover-hdr");
    fs::write(bad_dir.path().join("0.log"), &full_wal[..base_len as usize]).unwrap();
    fs::write(bad_dir.path().join("1.log"), b"NOTRAMDB").unwrap();
    assert!(matches!(
        Database::open(bad_dir.path(), fault_cfg()),
        Err(Error::Corruption { .. })
    ));

    // 4. A 5-byte Commit header with an impossible payload_len low byte (0xFF != 16) past
    //    last_commit_off: verify() rejects strictly, while open() truncates it as a torn tail.
    let bad_commit_dir = TempDir::new("bad-commit-len-prefix");
    let mut bad_wal = full_wal[..base_len as usize].to_vec();
    bad_wal.extend_from_slice(&[2, 0, 0, 0, 0xFF]);
    fs::write(bad_commit_dir.path().join("0.log"), &bad_wal).unwrap();
    assert!(matches!(
        Database::verify(bad_commit_dir.path()),
        Err(Error::Corruption { .. })
    ));
    let recovered = Database::open(bad_commit_dir.path(), fault_cfg()).unwrap();
    assert_eq!(recovered.stats().current_lsn, 1);
    assert_eq!(
        fs::metadata(bad_commit_dir.path().join("0.log"))
            .unwrap()
            .len(),
        base_len
    );
}

#[test]
fn large_single_epoch_spills_recovery_buffer_and_replays_cleanly() {
    let dir = TempDir::new("large-epoch-spill");
    let mut cfg = fault_cfg();
    cfg.wal_write_ahead_bytes = 64 * 1024;

    // Commit a small prefix epoch first (so the wave has a committed prefix before the spill),
    // then write > 34 MiB of repeated overwrites inside ONE single epoch (exceeding the 32 MiB
    // in-memory batch cache so recovery exercises two-pass offset replay), followed by a third
    // epoch (to confirm clean seek to `resume_pos`) and a snapshot (so `verify` also exercises
    // spilled snapshot-covered commit skipping).
    {
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        db.put(b"before_spill", b"prefix_ok").unwrap();
        assert_eq!(db.sync().unwrap(), 1);

        let mut val = vec![0u8; 4096];
        for round in 0..8_600u32 {
            let key = (round % 32).to_le_bytes();
            val[0..4].copy_from_slice(&round.to_le_bytes());
            db.put(&key, &val).unwrap();
        }
        assert_eq!(db.sync().unwrap(), 2);

        db.put(b"after_spill", b"epoch3_ok").unwrap();
        assert_eq!(db.sync().unwrap(), 3);
    }

    // First verify + reopen from WAL only (exercises prefix flush + spilled WAL apply).
    assert_eq!(Database::verify(dir.path()).unwrap(), 3);
    let mut reopened = Database::open(dir.path(), cfg.clone()).unwrap();
    assert_eq!(reopened.stats().current_lsn, 3);
    assert_eq!(
        reopened.get(b"before_spill").as_deref(),
        Some(b"prefix_ok".as_slice())
    );
    assert_eq!(
        reopened.get(b"after_spill").as_deref(),
        Some(b"epoch3_ok".as_slice())
    );
    // Verify final overwritten value for every key 0..32 from the spilled epoch.
    for k in 0..32u32 {
        let last_round = (0..8_600u32).rev().find(|&r| r % 32 == k).unwrap();
        let got = reopened.get(&k.to_le_bytes()).unwrap();
        assert_eq!(got.len(), 4096);
        assert_eq!(&got[0..4], &last_round.to_le_bytes());
    }

    // Take a snapshot while pinning min_retained_lsn = Some(0) so 0.log (containing the spilled
    // epoch) remains on disk and `verify` exercises spilled snapshot-covered skip under verify_all.
    reopened.set_min_retained_lsn(Some(0));
    reopened.put(b"post_snap", b"ok").unwrap();
    let (lsn4, snap) = reopened.sync_and_snapshot().unwrap();
    assert_eq!(lsn4, 4);
    snap.wait().unwrap();
    drop(reopened);

    assert_eq!(Database::verify(dir.path()).unwrap(), 4);
    let reopened2 = Database::open(dir.path(), cfg).unwrap();
    assert_eq!(reopened2.stats().current_lsn, 4);
    assert_eq!(
        reopened2.get(b"post_snap").as_deref(),
        Some(b"ok".as_slice())
    );
}

#[test]
fn background_cleanup_updates_oldest_recoverable_lsn_and_expired_lsn_returns_not_found() {
    let dir = TempDir::new("cleanup-floor");
    let mut cfg = fault_cfg();
    cfg.wal_file_threshold = 512;

    // Create a snapshot at LSN 2, keep `0.log` initially, then reopen and trigger background
    // rollover cleanup so `0.log` is deleted by `ramdb-bg` rather than the snapshot thread.
    {
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        db.put(b"k1", b"v1").unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        db.put(b"k1", b"v2").unwrap();
        let (lsn2, snap) = db.sync_and_snapshot().unwrap();
        assert_eq!(lsn2, 2);
        snap.wait().unwrap();
        // `0.log` is still open and only ~100 bytes (< 512), so it hasn't rolled over yet.
        assert!(dir.path().join("0.log").is_file());
        assert_eq!(db.stats().oldest_recoverable_lsn, 0);
    }

    // Reopen (now writing into `2.log`, while `0.log` is still on disk -> oldest == 0).
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    assert_eq!(db.stats().oldest_recoverable_lsn, 0);

    // Push enough WAL bytes (> 4 * 512) to trigger rollover + `ramdb-bg` cleanup of `0.log`.
    let big = vec![0x5Au8; 600];
    for i in 0..6u64 {
        db.put(&i.to_le_bytes(), &big).unwrap();
        db.sync().unwrap();
    }

    // Wait briefly for `ramdb-bg` to run cleanup and refresh `oldest_recoverable_lsn`.
    let deadline = Instant::now() + Duration::from_secs(5);
    while db.stats().oldest_recoverable_lsn == 0 && Instant::now() < deadline {
        db.trigger_cleanup();
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(db.stats().oldest_recoverable_lsn, 2);
    assert!(!dir.path().join("0.log").exists());
    drop(db);

    // Requesting expired LSN 1 must return `Error::LsnNotRecoverable` (not `Error::Corruption`),
    // while LSN 2 (the snapshot floor) still opens cleanly.
    assert!(matches!(
        Database::open_at_lsn(dir.path(), 1, cfg.clone()),
        Err(Error::LsnNotRecoverable {
            requested: 1,
            oldest: 2,
            latest: None,
        })
    ));
    let ro = Database::open_at_lsn(dir.path(), 2, cfg).unwrap();
    assert_eq!(ro.loaded_lsn(), 2);
    assert_eq!(ro.get(b"k1").as_deref(), Some(b"v2".as_slice()));
}

#[test]
fn dropping_surviving_views_with_deep_mvcc_chain_does_not_overflow_small_stack() {
    let dir = TempDir::new("deep-chain");
    let handle = thread::Builder::new()
        .stack_size(128 * 1024)
        .spawn(move || {
            let mut db = Database::open(dir.path(), fault_cfg()).unwrap();
            let mut views = Vec::with_capacity(6_000);
            for i in 0..6_000u64 {
                db.put(b"hot", &i.to_le_bytes()).unwrap();
                db.sync().unwrap();
                views.push(db.snapshot());
            }
            // Drop Database first so background GC stops, leaving the full 6,000-node chain
            // alive until the last surviving ReadView drops the Arc<ShardedMap>.
            drop(db);
            drop(views);
        })
        .unwrap();
    handle.join().unwrap();
}

#[test]
fn relative_open_survives_chdir_across_rollover_and_snapshot() {
    const CHILD_ENV: &str = "RAMDB_CHDIR_REGRESSION_ROOT";
    if let Ok(root_str) = std::env::var(CHILD_ENV) {
        let root = PathBuf::from(root_str);
        let dir_a = root.join("a");
        let dir_b = root.join("b");
        fs::create_dir_all(&dir_a).unwrap();
        fs::create_dir_all(dir_b.join("db")).unwrap();

        std::env::set_current_dir(&dir_a).unwrap();
        let mut cfg = fault_cfg();
        cfg.wal_file_threshold = 512;

        // Open using a relative path (`db` under `a`).
        let mut db = Database::open("db", cfg.clone()).unwrap();
        let v1 = vec![0x11u8; 700];
        db.put(b"k1", &v1).unwrap();
        assert_eq!(db.sync().unwrap(), 1);

        // Change working directory to `b`, then force rollover + second commit + snapshot.
        std::env::set_current_dir(&dir_b).unwrap();
        let v2 = vec![0x22u8; 700];
        db.put(b"k2", &v2).unwrap();
        let (lsn2, snap) = db.sync_and_snapshot().unwrap();
        assert_eq!(lsn2, 2);
        snap.wait().unwrap();
        drop(db);

        // `b/db` must remain completely untouched; `a/db` must have LSN 2 and `2.snap`.
        assert!(fs::read_dir(dir_b.join("db")).unwrap().next().is_none());
        let reopened = Database::open(dir_a.join("db"), cfg).unwrap();
        assert_eq!(reopened.stats().current_lsn, 2);
        assert_eq!(reopened.get(b"k1").as_deref(), Some(v1.as_slice()));
        assert_eq!(reopened.get(b"k2").as_deref(), Some(v2.as_slice()));
        return;
    }

    // Parent: spawn this exact test in a fresh subprocess so `chdir` is fully isolated.
    let root = TempDir::new("chdir-subproc");
    let exe = std::env::current_exe().unwrap();
    let status = Command::new(exe)
        .arg("--exact")
        .arg("relative_open_survives_chdir_across_rollover_and_snapshot")
        .arg("--nocapture")
        .env(CHILD_ENV, root.path())
        .status()
        .unwrap();
    assert!(
        status.success(),
        "chdir regression subprocess failed: {status}"
    );
}
