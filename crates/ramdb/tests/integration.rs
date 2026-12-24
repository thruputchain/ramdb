use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;

use ramdb::format::{
    CommitPayload, FILE_HEADER_SIZE, FRAME_HEADER_SIZE, FileHeader, FileKind, FrameHeader,
    FrameKind,
};
use ramdb::{Config, Database, Error, TornTailReason, VerifyReport};

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("ramdb-test-{label}-{pid}-{id}"));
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

fn test_cfg() -> Config {
    Config {
        initial_buckets: 1024,
        lock_shards: 64,
        write_heads: 8,
        wal_file_threshold: 128 * 1024 * 1024,
        wal_write_ahead_bytes: 0,
        collect_sync_stats: true,
        full_fsync: false,
        ..Config::default()
    }
}

fn key_bytes(k: u64) -> [u8; 8] {
    k.to_le_bytes()
}

fn val_bytes(seed: u64, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((seed.wrapping_mul(31).wrapping_add(i as u64)) & 0xFF) as u8)
        .collect()
}

#[test]
fn simple_insertions_and_read_apis() {
    let dir = TempDir::new("simple");
    let mut db = Database::open(dir.path(), test_cfg()).unwrap();

    for i in 0..500u64 {
        db.put(&key_bytes(i), &val_bytes(i, 64)).unwrap();
    }
    let lsn = db.sync().unwrap();
    assert_eq!(lsn, 1);

    let mut scratch = Vec::new();
    for i in 0..500u64 {
        let want = val_bytes(i, 64);
        assert_eq!(db.get(&key_bytes(i)).as_deref(), Some(want.as_slice()));
        assert!(db.get_into(&key_bytes(i), &mut scratch));
        assert_eq!(scratch, want);
        assert_eq!(db.get_size(&key_bytes(i)), Some(64));
        let sum = db
            .get_with(&key_bytes(i), |v| v.iter().map(|&b| b as u64).sum::<u64>())
            .unwrap();
        assert_eq!(sum, want.iter().map(|&b| b as u64).sum::<u64>());
    }
    assert_eq!(db.get(b"missing"), None);
    assert!(!db.get_into(b"missing", &mut scratch));

    let mut count = 0usize;
    db.for_each(|_, _| count += 1);
    assert_eq!(count, 500);

    // Reopen and verify persistence.
    drop(db);
    let db = Database::open(dir.path(), test_cfg()).unwrap();
    for i in 0..500u64 {
        assert_eq!(db.get(&key_bytes(i)).unwrap(), val_bytes(i, 64));
    }
    assert_eq!(db.stats().current_lsn, 1);
}

#[test]
fn empty_key_and_oversized_item_rejected() {
    let dir = TempDir::new("validation");
    let mut db = Database::open(dir.path(), test_cfg()).unwrap();

    assert!(matches!(
        db.put(b"", b"val"),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(db.remove(b""), Err(Error::InvalidArgument(_))));

    let big = vec![0xAB; 64 * 1024];
    assert!(matches!(db.put(b"k", &big), Err(Error::TooBig { .. })));

    db.put(b"good", b"ok").unwrap();
    db.sync().unwrap();
    drop(db);

    // Database reopens cleanly (hogd#5140 regression check).
    let db = Database::open(dir.path(), test_cfg()).unwrap();
    assert_eq!(db.get(b"good").as_deref(), Some(b"ok".as_slice()));
}

#[test]
fn exclusive_dir_lock() {
    let dir = TempDir::new("lock");
    let db1 = Database::open(dir.path(), test_cfg()).unwrap();
    assert!(matches!(
        Database::open(dir.path(), test_cfg()),
        Err(Error::Locked)
    ));
    drop(db1);
    assert!(Database::open(dir.path(), test_cfg()).is_ok());
}

#[test]
fn concurrent_epoch_writers_and_readers_during_sync() {
    let dir = TempDir::new("concurrent");
    let mut db = Database::open(dir.path(), test_cfg()).unwrap();
    let reader = db.reader();

    let stop = Arc::new(AtomicBool::new(false));
    let reader_stop = Arc::clone(&stop);
    let reader_thread = thread::spawn(move || {
        let mut reads = 0u64;
        while !reader_stop.load(Ordering::Relaxed) {
            let k = reads % 4096;
            if let Some(v) = reader.get(&key_bytes(k)) {
                assert_eq!(v.len(), 32);
            }
            reads += 1;
        }
        reads
    });

    for pass in 0..4u64 {
        let epoch = db.begin_epoch();
        thread::scope(|s| {
            for w in 0..8u64 {
                let mut writer = epoch.writer();
                s.spawn(move || {
                    for i in 0..512u64 {
                        let k = w * 512 + i;
                        writer.put(&key_bytes(k), &val_bytes(k + pass, 32)).unwrap();
                    }
                });
            }
        });
        let lsn = epoch.sync().unwrap();
        assert_eq!(lsn, pass + 1);
    }

    stop.store(true, Ordering::Relaxed);
    assert!(reader_thread.join().unwrap() > 0);
    drop(db);

    let db = Database::open(dir.path(), test_cfg()).unwrap();
    for k in 0..4096u64 {
        assert_eq!(db.get(&key_bytes(k)).unwrap(), val_bytes(k + 3, 32));
    }
}

#[test]
fn write_ahead_stats_rollover_and_uncommitted_tail() {
    let dir = TempDir::new("write_ahead");
    let mut cfg = test_cfg();
    cfg.wal_file_threshold = 32 * 1024;
    cfg.wal_write_ahead_bytes = 2048;

    let mut oracle = HashMap::new();
    {
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        for batch in 0..3u64 {
            for i in 0..300u64 {
                let k = batch * 100 + i;
                let v = val_bytes(k + batch, 200);
                db.put(&key_bytes(k), &v).unwrap();
                oracle.insert(k, v);
            }
            for i in (0..300u64).step_by(5) {
                db.remove(&key_bytes(i)).unwrap();
                oracle.remove(&i);
            }
            db.sync().unwrap();
            let st = db.last_sync_stats().unwrap();
            assert_eq!(st.lsn, batch + 1);
            assert!(st.bytes_early + st.bytes_synced > 0);
        }

        // Write uncommitted records that flush via write-ahead, wait until the active WAL file
        // grows on disk, then close cleanly without sync().
        let total_log_bytes = || -> u64 {
            fs::read_dir(dir.path())
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| e.file_name().to_string_lossy().ends_with(".log"))
                .map(|e| e.metadata().unwrap().len())
                .sum()
        };
        let synced_log_bytes = total_log_bytes();
        for i in 0..200u64 {
            db.put(&key_bytes(90_000 + i), &val_bytes(i, 200)).unwrap();
        }
        // Wait for at least one full write-ahead chunk (> 2048 B, well above a 32 B async
        // rollover header) to reach disk before clean shutdown.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while total_log_bytes() < synced_log_bytes + 2048 {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for write-ahead chunk to flush to disk"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    // Recovery owns uncommitted WAL tail cleanup: clean shutdown leaves already-flushed
    // write-ahead chunks for recovery, which reports them distinctly as UncommittedDataChunk
    // (not damage) and truncates them on writable open.
    assert_eq!(Database::verify(dir.path()).unwrap(), 3);
    let rep = Database::verify_recoverable(dir.path(), &test_cfg()).unwrap();
    assert_eq!(rep.loaded_lsn, 3);
    assert!(
        rep.torn_tail_bytes >= 2048,
        "expected flushed uncommitted chunks in WAL tail, got {}",
        rep.torn_tail_bytes
    );
    assert_eq!(
        rep.torn_tail_reason,
        Some(TornTailReason::UncommittedDataChunk)
    );
    let db = Database::open(dir.path(), test_cfg()).unwrap();
    assert_eq!(db.stats().current_lsn, 3);
    assert_eq!(db.stats().torn_tail_bytes_truncated, rep.torn_tail_bytes);
    assert_eq!(
        db.stats().torn_tail_reason,
        Some(TornTailReason::UncommittedDataChunk)
    );
    assert_eq!(db.stats().items, oracle.len());
    for (k, v) in &oracle {
        assert_eq!(db.get(&key_bytes(*k)).as_ref(), Some(v));
    }
    assert_eq!(db.get(&key_bytes(90_000)), None);
    drop(db);
    let clean_rep = Database::verify_recoverable(dir.path(), &test_cfg()).unwrap();
    assert_eq!(clean_rep.loaded_lsn, 3);
    assert_eq!(clean_rep.torn_tail_bytes, 0);
    assert_eq!(clean_rep.torn_tail_reason, None);
}

#[test]
fn recovery_zero_tail_vs_interior_zeros_vs_garbage_vs_length_bitflip() {
    // Helper: create a DB with 2 commits.
    let make_db = |label: &str| {
        let dir = TempDir::new(label);
        let mut db = Database::open(dir.path(), test_cfg()).unwrap();
        db.put(b"k1", &val_bytes(1, 128)).unwrap();
        db.sync().unwrap();
        db.put(b"k2", &val_bytes(2, 128)).unwrap();
        db.sync().unwrap();
        drop(db);
        dir
    };

    // 1. Zero-filled tail in last file -> truncated cleanly.
    {
        let dir = make_db("zero_tail");
        let log = dir.path().join("0.log");
        let orig_len = fs::metadata(&log).unwrap().len();
        let mut f = OpenOptions::new().append(true).open(&log).unwrap();
        f.write_all(&[0u8; 64]).unwrap();
        drop(f);

        // verify() must NOT truncate.
        assert_eq!(Database::verify(dir.path()).unwrap(), 2);
        assert_eq!(fs::metadata(&log).unwrap().len(), orig_len + 64);

        // open() truncates cleanly.
        let db = Database::open(dir.path(), test_cfg()).unwrap();
        assert_eq!(db.stats().current_lsn, 2);
        assert_eq!(fs::metadata(&log).unwrap().len(), orig_len);
        assert_eq!(db.get(b"k2").unwrap(), val_bytes(2, 128));
    }

    // 2. Trailing zeros followed by stale non-zero bytes after final commit:
    //    verify() is strict (Corruption), while open() treats it as a torn uncommitted tail
    //    (since no valid Commit frame follows) and truncates cleanly to orig_len.
    {
        let dir = make_db("tail_zero_stale");
        let log = dir.path().join("0.log");
        let orig_len = fs::metadata(&log).unwrap().len();
        let mut f = OpenOptions::new().append(true).open(&log).unwrap();
        f.write_all(&[0u8; 32]).unwrap();
        f.write_all(&[0x42u8; 16]).unwrap();
        drop(f);
        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        let db = Database::open(dir.path(), test_cfg()).unwrap();
        assert_eq!(db.stats().current_lsn, 2);
        assert_eq!(fs::metadata(&log).unwrap().len(), orig_len);
    }

    // 3. Garbage tail after final commit: verify() rejects, open() truncates cleanly.
    {
        let dir = make_db("garbage_tail");
        let log = dir.path().join("0.log");
        let orig_len = fs::metadata(&log).unwrap().len();
        let mut f = OpenOptions::new().append(true).open(&log).unwrap();
        f.write_all(&[0x5Au8; 64]).unwrap();
        drop(f);
        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        let db = Database::open(dir.path(), test_cfg()).unwrap();
        assert_eq!(db.stats().current_lsn, 2);
        assert_eq!(fs::metadata(&log).unwrap().len(), orig_len);
    }

    // 4. Single bit flip in committed frame's payload_len -> Corruption (NOT silent EOF truncation!).
    {
        let dir = make_db("len_bitflip");
        let log = dir.path().join("0.log");
        let mut bytes = fs::read(&log).unwrap();
        // First DataChunk frame header starts at offset FILE_HEADER_SIZE (24).
        // payload_len is bytes [4..8] of the frame header -> offset 28..32.
        bytes[FILE_HEADER_SIZE + 5] ^= 0x01;
        fs::write(&log, &bytes).unwrap();
        assert!(matches!(
            Database::open(dir.path(), test_cfg()),
            Err(Error::Corruption { .. })
        ));
    }

    // 5. Partial valid DataChunk tail in last file -> truncated cleanly.
    {
        let dir = make_db("partial_chunk");
        let log = dir.path().join("0.log");
        let orig_len = fs::metadata(&log).unwrap().len();
        let salt = read_file_salt(&log);
        let hdr = FrameHeader {
            kind: FrameKind::DataChunk,
            payload_len: 100,
            payload_crc: 0x1234_5678,
        }
        .encode(salt);
        let mut f = OpenOptions::new().append(true).open(&log).unwrap();
        f.write_all(&hdr).unwrap();
        f.write_all(&[0x11u8; 40]).unwrap(); // cut off mid-payload
        drop(f);

        let db = Database::open(dir.path(), test_cfg()).unwrap();
        assert_eq!(db.stats().current_lsn, 2);
        assert_eq!(fs::metadata(&log).unwrap().len(), orig_len);
    }
}

fn read_file_salt(path: &std::path::Path) -> u64 {
    let raw = fs::read(path).unwrap();
    FileHeader::decode(raw[..FILE_HEADER_SIZE].try_into().unwrap())
        .unwrap()
        .file_salt
}

#[test]
fn recovery_rejects_bad_snapshot_commit_and_non_canonical_aliases() {
    let dir = TempDir::new("snap_bad");
    {
        let mut db = Database::open(dir.path(), test_cfg()).unwrap();
        db.put(b"a", b"1").unwrap();
        let (lsn, h) = db.sync_and_snapshot().unwrap();
        assert_eq!(lsn, 1);
        h.wait().unwrap();
    }

    // Add a non-canonical alias "01.snap" with garbage bytes -> must be ignored!
    fs::write(dir.path().join("01.snap"), b"garbage").unwrap();
    assert_eq!(Database::verify(dir.path()).unwrap(), 1);

    // Zero-ended snapshot "0.snap" -> Corruption!
    let zero_snap = dir.path().join("0.snap");
    let mut f = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&zero_snap)
        .unwrap();
    let zero_salt = 0x1122_3344_5566_7788u64;
    f.write_all(
        &FileHeader {
            kind: FileKind::Snapshot,
            begin_lsn: 0,
            file_salt: zero_salt,
        }
        .encode(),
    )
    .unwrap();
    f.write_all(
        &CommitPayload {
            lsn: 0,
            chunk_count: 0,
            chunks_crc: 0,
        }
        .encode_frame(zero_salt),
    )
    .unwrap();
    drop(f);
    // Open at LSN 0 selects 0.snap and must reject it.
    assert!(matches!(
        Database::open_at_lsn(dir.path(), 0, test_cfg()),
        Err(Error::Corruption { .. })
    ));
    fs::remove_file(&zero_snap).unwrap();

    // Corrupt commit LSN inside 1.snap (rewrite commit frame with lsn=99, valid CRCs).
    let snap_path = dir.path().join("1.snap");
    let mut data = fs::read(&snap_path).unwrap();
    let snap_salt = FileHeader::decode(data[..FILE_HEADER_SIZE].try_into().unwrap())
        .unwrap()
        .file_salt;
    let commit_off = data.len() - (FRAME_HEADER_SIZE + 16);
    let orig_commit =
        CommitPayload::decode(data[commit_off + FRAME_HEADER_SIZE..].try_into().unwrap());
    let bad_commit = CommitPayload {
        lsn: 99,
        chunk_count: orig_commit.chunk_count,
        chunks_crc: orig_commit.chunks_crc,
    }
    .encode_frame(snap_salt);
    data[commit_off..].copy_from_slice(&bad_commit);
    fs::write(&snap_path, &data).unwrap();

    assert!(matches!(
        Database::verify(dir.path()),
        Err(Error::Corruption { .. })
    ));
}

#[test]
fn open_at_lsn_and_open_truncate() {
    let dir = TempDir::new("truncate");
    let mut cfg = test_cfg();
    cfg.wal_file_threshold = 4096; // force multiple WAL files

    {
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        for lsn in 1..=6u64 {
            for i in 0..40u64 {
                db.put(&key_bytes(i), &val_bytes(i + lsn * 100, 64))
                    .unwrap();
            }
            assert_eq!(db.sync().unwrap(), lsn);
            if lsn == 4 {
                let (slsn, h) = db.sync_and_snapshot().unwrap();
                assert_eq!(slsn, 5);
                h.wait().unwrap();
                break;
            }
        }
        // Add commits 6 and 7 after snapshot at 5.
        db.put(&key_bytes(999), b"after_snap_6").unwrap();
        assert_eq!(db.sync().unwrap(), 6);
        db.put(&key_bytes(1000), b"after_snap_7").unwrap();
        assert_eq!(db.sync().unwrap(), 7);
    }

    // Read-only open_at_lsn(6) sees commit 6, not 7, and leaves commit 7 intact on disk.
    let ro = Database::open_at_lsn(dir.path(), 6, cfg.clone()).unwrap();
    assert_eq!(ro.loaded_lsn(), 6);
    assert_eq!(
        ro.get(&key_bytes(999)).as_deref(),
        Some(b"after_snap_6".as_slice())
    );
    assert_eq!(ro.get(&key_bytes(1000)), None);
    drop(ro);
    assert_eq!(Database::verify(dir.path()).unwrap(), 7);

    // Truncate back to LSN 6, write a new commit 7 with different data, reopen and verify.
    {
        let mut db = Database::open_truncate(dir.path(), 6, cfg.clone()).unwrap();
        assert_eq!(db.stats().current_lsn, 6);
        assert_eq!(db.get(&key_bytes(1000)), None);
        db.put(&key_bytes(1000), b"new_branch_7").unwrap();
        assert_eq!(db.sync().unwrap(), 7);
    }
    let db = Database::open(dir.path(), cfg.clone()).unwrap();
    assert_eq!(db.stats().current_lsn, 7);
    assert_eq!(
        db.get(&key_bytes(1000)).as_deref(),
        Some(b"new_branch_7".as_slice())
    );
    drop(db);

    // Truncate to missing future LSN fails without mutating disk.
    assert!(matches!(
        Database::open_truncate(dir.path(), 99, cfg),
        Err(Error::LsnNotRecoverable {
            requested: 99,
            oldest: 5,
            latest: Some(7),
        })
    ));
    assert_eq!(Database::verify(dir.path()).unwrap(), 7);
}

#[test]
fn snapshot_ongoing_puts_removes_repeatable_and_drop_awaits() {
    let dir = TempDir::new("snap_live");
    let mut db = Database::open(dir.path(), test_cfg()).unwrap();

    // Seed 2000 keys at LSN 0 -> sync to LSN 1.
    for k in 0..2000u64 {
        db.put(&key_bytes(k), &val_bytes(k, 128)).unwrap();
    }
    db.sync().unwrap();

    // Remove even keys in [0..500) -> sync to LSN 2.
    for k in (0..500u64).step_by(2) {
        db.remove(&key_bytes(k)).unwrap();
    }
    let (snap_lsn, handle) = db.sync_and_snapshot().unwrap();
    assert_eq!(snap_lsn, 2);

    // Mutate & remove keys while the snapshot is in flight (hits MVCC history isolation;
    // deterministic overlapping-Busy coverage lives in `lib.rs` with a snapshot barrier).
    for k in 0..2000u64 {
        if k % 3 == 0 {
            db.remove(&key_bytes(k)).unwrap();
        } else {
            db.put(&key_bytes(k), &val_bytes(k + 9999, 256)).unwrap();
        }
    }
    let post_lsn = db.sync().unwrap();
    assert_eq!(post_lsn, 3);

    let stats = handle.wait().unwrap();
    assert_eq!(stats.end_lsn, 2);
    assert_eq!(stats.items, 1750); // 2000 - 250 removed before snap_lsn!

    // Check read-only open_at_lsn(2) recovers exact snapshot state (before post_lsn mutations).
    let ro = Database::open_at_lsn(dir.path(), 2, test_cfg()).unwrap();
    assert_eq!(ro.len(), 1750);
    for k in 0..2000u64 {
        if k < 500 && k % 2 == 0 {
            assert_eq!(ro.get(&key_bytes(k)), None, "removed key {k} resurrected!");
        } else {
            assert_eq!(ro.get(&key_bytes(k)).unwrap(), val_bytes(k, 128));
        }
    }
    drop(ro);

    // Second snapshot dropped without explicit wait -> Database::drop must await it cleanly.
    let (snap2_lsn, _dropped_handle) = db.sync_and_snapshot().unwrap();
    assert_eq!(snap2_lsn, 4);
    drop(db);

    // Full reopen recovers latest state (LSN 4) from snapshot 4.snap!
    assert!(dir.path().join("4.snap").exists());
    let db = Database::open(dir.path(), test_cfg()).unwrap();
    assert_eq!(db.stats().current_lsn, 4);
    for k in 0..2000u64 {
        if k % 3 == 0 {
            assert_eq!(db.get(&key_bytes(k)), None);
        } else {
            assert_eq!(db.get(&key_bytes(k)).unwrap(), val_bytes(k + 9999, 256));
        }
    }
}

#[test]
fn snapshot_recommended_and_wal_cleanup() {
    let dir = TempDir::new("cleanup");
    let mut cfg = test_cfg();
    cfg.wal_file_threshold = 4096; // 4x threshold = 16 KiB

    let mut db = Database::open(dir.path(), cfg).unwrap();
    assert!(!db.snapshot_recommended());

    for round in 0..10u64 {
        for i in 0..50u64 {
            db.put(&key_bytes(i), &val_bytes(i + round, 128)).unwrap();
        }
        db.sync().unwrap();
    }
    assert!(db.snapshot_recommended());

    let (_, h) = db.sync_and_snapshot().unwrap();
    h.wait().unwrap();
    assert!(!db.snapshot_recommended());

    // Obsolete WAL files before the snapshot should have been cleaned up.
    let (snaps, wals) = ramdb::recovery::list_db_files(dir.path()).unwrap();
    assert_eq!(snaps.len(), 1);
    assert!(wals.len() <= 2, "expected old WALs cleaned, got {wals:?}");

    // Ensure non-empty file integrity via read check.
    let mut f = OpenOptions::new()
        .read(true)
        .open(dir.path().join(&snaps[0].name))
        .unwrap();
    f.seek(SeekFrom::Start(0)).unwrap();
    let mut magic = [0u8; 8];
    f.read_exact(&mut magic).unwrap();
    assert_eq!(magic, ramdb::format::FILE_MAGIC);
}

#[test]
fn surviving_reader_allows_clean_reopen_without_racing_wal() {
    let dir = TempDir::new("reader_survives");
    let reader = {
        let mut db = Database::open(dir.path(), test_cfg()).unwrap();
        db.put(b"k1", b"v1").unwrap();
        db.sync().unwrap();
        db.reader()
    };

    // Original Database dropped (WAL stopped & LOCK released), Reader still works on old map.
    assert_eq!(reader.get(b"k1").as_deref(), Some(b"v1".as_slice()));

    // New Database opens cleanly on the same directory and writes new commits.
    let mut db2 = Database::open(dir.path(), test_cfg()).unwrap();
    assert_eq!(db2.get(b"k1").as_deref(), Some(b"v1".as_slice()));
    db2.put(b"k2", b"v2").unwrap();
    assert_eq!(db2.sync().unwrap(), 2);
    drop(db2);
    drop(reader);

    let db3 = Database::open(dir.path(), test_cfg()).unwrap();
    assert_eq!(db3.get(b"k1").as_deref(), Some(b"v1".as_slice()));
    assert_eq!(db3.get(b"k2").as_deref(), Some(b"v2".as_slice()));
}

#[test]
fn recovery_rejects_missing_middle_wal_and_duplicate_commit() {
    // 1. Missing middle WAL: 0.log (LSNs 0..2), 2.log (LSNs 2..4), 4.log (header only).
    //    Deleting 2.log must fail both verify() and open() with Corruption.
    {
        let dir = TempDir::new("missing_middle");
        let mut cfg = test_cfg();
        cfg.wal_file_threshold = 256; // force rollover every commit
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        for i in 0..4u64 {
            db.put(&key_bytes(i), &val_bytes(i, 300)).unwrap();
            db.sync().unwrap();
        }
        drop(db);

        let (_, wals) = ramdb::recovery::list_db_files(dir.path()).unwrap();
        assert!(wals.len() >= 3, "expected >=3 WAL files, got {wals:?}");
        // Remove the second WAL file (middle of chain).
        fs::remove_file(dir.path().join(&wals[1].name)).unwrap();

        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        assert!(matches!(
            Database::open(dir.path(), cfg),
            Err(Error::Corruption { .. })
        ));
    }

    // 2. Duplicate commit LSN in a WAL file must be rejected.
    {
        let dir = TempDir::new("dup_commit");
        let mut db = Database::open(dir.path(), test_cfg()).unwrap();
        db.put(b"a", b"1").unwrap();
        db.sync().unwrap();
        drop(db);

        // Append a second Commit frame with lsn = 0 (duplicate!).
        let log = dir.path().join("0.log");
        let salt = read_file_salt(&log);
        let mut f = OpenOptions::new().append(true).open(&log).unwrap();
        f.write_all(
            &CommitPayload {
                lsn: 0,
                chunk_count: 0,
                chunks_crc: 0,
            }
            .encode_frame(salt),
        )
        .unwrap();
        drop(f);

        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        assert!(matches!(
            Database::open(dir.path(), test_cfg()),
            Err(Error::Corruption { .. })
        ));
    }
}

#[test]
fn config_rejects_max_item_bytes_above_chunk_limit_and_dirty_dropped_epoch_poisons_db() {
    let dir = TempDir::new("cfg_and_epoch");
    let mut bad_cfg = test_cfg();
    bad_cfg.max_item_bytes = ramdb::format::MAX_CHUNK_BYTES + 1;
    assert!(matches!(
        Database::open(dir.path(), bad_cfg),
        Err(Error::InvalidArgument(_))
    ));

    // 1. Dropping an untouched Epoch (including after an upfront validation error) does NOT poison.
    let mut cfg = test_cfg();
    cfg.wal_write_ahead_bytes = 32; // force write-ahead chunk flush in step 2
    {
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        let reader = db.reader();
        db.put(b"committed", b"v1").unwrap();
        assert_eq!(db.sync().unwrap(), 1);

        {
            let epoch = db.begin_epoch();
            assert!(matches!(
                epoch.put(b"", b"bad"),
                Err(Error::InvalidArgument(_))
            ));
            // Drop untouched epoch without syncing.
        }
        {
            let epoch = db.begin_epoch();
            epoch.put(b"still_ok", b"v2").unwrap();
            assert_eq!(epoch.sync().unwrap(), 2);
        }

        // 2. Dropping a dirty Epoch poisons the Database so partial writes cannot commit later.
        {
            let epoch = db.begin_epoch();
            epoch.put(b"partial_1", &[b'p'; 64]).unwrap();
            let too_big = vec![0u8; cfg.max_item_bytes + 1];
            assert!(matches!(
                epoch.put(b"partial_2", &too_big),
                Err(Error::TooBig { .. })
            ));
            // Caller returns early on TooBig, dropping the dirty Epoch without syncing.
        }

        // Committed reader never sees the dropped epoch's mutation.
        assert_eq!(reader.get(b"partial_1"), None);
        assert_eq!(reader.get(b"still_ok").as_deref(), Some(b"v2".as_slice()));

        // Every subsequent mutation or sync fails with Error::Poisoned (direct or via new Epoch).
        assert!(matches!(db.put(b"after", b"x"), Err(Error::Poisoned)));
        assert!(matches!(db.remove(b"still_ok"), Err(Error::Poisoned)));
        assert!(matches!(db.sync(), Err(Error::Poisoned)));
        assert!(matches!(db.sync_and_snapshot(), Err(Error::Poisoned)));
        {
            let epoch = db.begin_epoch();
            assert!(matches!(epoch.put(b"after2", b"y"), Err(Error::Poisoned)));
            assert!(matches!(epoch.sync(), Err(Error::Poisoned)));
        }
    }

    // Reopening recovers cleanly to LSN 2, discarding any uncommitted write-ahead chunk from the
    // dropped dirty epoch.
    let db = Database::open(dir.path(), cfg.clone()).unwrap();
    assert_eq!(db.stats().current_lsn, 2);
    assert_eq!(db.get(b"committed").as_deref(), Some(b"v1".as_slice()));
    assert_eq!(db.get(b"still_ok").as_deref(), Some(b"v2".as_slice()));
    assert_eq!(db.get(b"partial_1"), None);
    drop(db);

    // 3. A worker panic mid-epoch caught via catch_unwind also leaves the Database poisoned.
    {
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let epoch = db.begin_epoch();
            thread::scope(|s| {
                let mut w1 = epoch.writer();
                let w2 = epoch.writer();
                s.spawn(move || {
                    w1.put(b"before_panic", b"must_not_commit").unwrap();
                });
                s.spawn(move || {
                    let _ = w2;
                    panic!("simulated worker panic");
                });
            });
            let _ = epoch.sync();
        }));
        assert!(res.is_err());
        assert!(matches!(db.sync(), Err(Error::Poisoned)));
    }
    let db = Database::open(dir.path(), cfg.clone()).unwrap();
    assert_eq!(db.stats().current_lsn, 2);
    assert_eq!(db.get(b"before_panic"), None);
    drop(db);

    // 4. Forgetting a dirty Epoch via mem::forget also poisons on next &mut Database call.
    {
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        let epoch = db.begin_epoch();
        epoch.put(b"forgotten_key", b"must_not_commit").unwrap();
        std::mem::forget(epoch);
        assert!(matches!(db.sync(), Err(Error::Poisoned)));
        assert!(matches!(db.put(b"k_after", b"v"), Err(Error::Poisoned)));
    }
    let db = Database::open(dir.path(), cfg).unwrap();
    assert_eq!(db.stats().current_lsn, 2);
    assert_eq!(db.get(b"forgotten_key"), None);
}

#[test]
fn reader_hides_uncommitted_writes_until_sync() {
    let dir = TempDir::new("mvcc_uncommitted");
    let mut db = Database::open(dir.path(), test_cfg()).unwrap();
    let reader = db.reader();

    // Seed k1 at LSN 0 -> committed at LSN 1.
    db.put(b"k1", b"v1").unwrap();
    // Uncommitted: visible to Database::get, invisible to Reader and ReadView!
    assert_eq!(db.get(b"k1").as_deref(), Some(b"v1".as_slice()));
    assert_eq!(reader.get(b"k1"), None);
    let v0 = reader.snapshot();
    assert_eq!(v0.lsn(), 0);
    assert_eq!(v0.get(b"k1"), None);

    assert_eq!(db.sync().unwrap(), 1);
    assert_eq!(reader.get(b"k1").as_deref(), Some(b"v1".as_slice()));
    assert_eq!(v0.get(b"k1"), None); // pinned view stays at LSN 0

    // Uncommitted overwrite + new key via direct Database::put (still invisible to Reader).
    db.put(b"k1", b"v2_bigger").unwrap();
    db.put(b"k2", b"new_uncommitted").unwrap();
    assert_eq!(db.get(b"k1").as_deref(), Some(b"v2_bigger".as_slice()));
    assert_eq!(
        db.get(b"k2").as_deref(),
        Some(b"new_uncommitted".as_slice())
    );
    // Committed reader still sees exact LSN 1 state!
    assert_eq!(reader.get(b"k1").as_deref(), Some(b"v1".as_slice()));
    assert_eq!(reader.get(b"k2"), None);

    // Same-epoch put + remove of brand-new k3 erases cleanly.
    db.put(b"k3", b"ephemeral").unwrap();
    db.remove(b"k3").unwrap();
    assert_eq!(db.get(b"k3"), None);
    assert_eq!(reader.get(b"k3"), None);

    // Uncommitted remove of committed k1 is hidden from reader until sync.
    db.remove(b"k1").unwrap();
    assert_eq!(db.get(b"k1"), None);
    assert_eq!(reader.get(b"k1").as_deref(), Some(b"v1".as_slice()));

    // Commit epoch 1 -> reader atomically sees k1 removed and k2 present.
    assert_eq!(db.sync().unwrap(), 2);
    assert_eq!(reader.get(b"k1"), None);
    assert_eq!(
        reader.get(b"k2").as_deref(),
        Some(b"new_uncommitted".as_slice())
    );
    assert_eq!(v0.get(b"k1"), None);
    assert_eq!(v0.get(b"k2"), None);
    drop(v0);
}

#[test]
fn read_view_multi_epoch_isolation_and_non_oldest_pin_gc() {
    let dir = TempDir::new("mvcc_views_gc");
    let mut db = Database::open(dir.path(), test_cfg()).unwrap();
    let reader = db.reader();

    // Epoch 0: insert a, b
    db.put(b"a", b"a0").unwrap();
    db.put(b"b", b"b0").unwrap();
    assert_eq!(db.sync().unwrap(), 1);
    let v1 = reader.snapshot();
    assert_eq!(v1.lsn(), 1);

    // Epoch 1: update a (same size), remove b, insert c
    db.put(b"a", b"a1").unwrap();
    db.remove(b"b").unwrap();
    db.put(b"c", b"c1").unwrap();
    assert_eq!(db.sync().unwrap(), 2);
    let v2 = reader.snapshot();
    let v2_clone = v2.clone();
    assert_eq!(v2.lsn(), 2);

    // Epoch 2: resize a, re-insert b, update c
    db.put(b"a", b"a2_resized").unwrap();
    db.put(b"b", b"b2_reborn").unwrap();
    db.put(b"c", b"c2").unwrap();
    assert_eq!(db.sync().unwrap(), 3);
    let v3 = reader.snapshot();
    assert_eq!(v3.lsn(), 3);

    // Epoch 3: remove a and c
    db.remove(b"a").unwrap();
    db.remove(b"c").unwrap();
    assert_eq!(db.sync().unwrap(), 4);

    // Verify all 4 snapshots simultaneously!
    assert_eq!(v1.get(b"a").as_deref(), Some(b"a0".as_slice()));
    assert_eq!(v1.get(b"b").as_deref(), Some(b"b0".as_slice()));
    assert_eq!(v1.get(b"c"), None);

    assert_eq!(v2.get(b"a").as_deref(), Some(b"a1".as_slice()));
    assert_eq!(v2.get(b"b"), None);
    assert_eq!(v2.get(b"c").as_deref(), Some(b"c1".as_slice()));

    assert_eq!(v3.get(b"a").as_deref(), Some(b"a2_resized".as_slice()));
    assert_eq!(v3.get(b"b").as_deref(), Some(b"b2_reborn".as_slice()));
    assert_eq!(v3.get(b"c").as_deref(), Some(b"c2".as_slice()));

    assert_eq!(reader.get(b"a"), None);
    assert_eq!(reader.get(b"b").as_deref(), Some(b"b2_reborn".as_slice()));
    assert_eq!(reader.get(b"c"), None);

    assert_eq!(db.stats().active_read_views, 4); // v1, v2, v2_clone, v3
    assert_eq!(db.stats().oldest_active_view_lsn, Some(1));
    db.collect_garbage();
    assert_eq!(db.stats().retained_old_versions, 9);

    // Also cover direct committed Reader variants (`get_into`, `get_with`, `get_size`, `for_each`).
    let mut scratch = Vec::new();
    assert!(reader.get_into(b"b", &mut scratch));
    assert_eq!(scratch, b"b2_reborn");
    assert_eq!(reader.get_size(b"b"), Some(b"b2_reborn".len()));
    assert_eq!(reader.get_with(b"b", |v| v.len()), Some(b"b2_reborn".len()));
    let mut committed_keys = Vec::new();
    reader.for_each(|k, _| committed_keys.push(k.to_vec()));
    assert_eq!(committed_keys, vec![b"b".to_vec()]);

    // Drop non-oldest pin v2 + v2_clone -> intermediate versions for LSN 2 become reclaimable!
    drop(v2);
    drop(v2_clone);
    db.collect_garbage();
    assert_eq!(db.stats().retained_old_versions, 6);

    // v1 and v3 must remain 100% intact!
    assert_eq!(v1.get(b"a").as_deref(), Some(b"a0".as_slice()));
    assert_eq!(v1.get(b"b").as_deref(), Some(b"b0".as_slice()));
    assert_eq!(v3.get(b"a").as_deref(), Some(b"a2_resized".as_slice()));
    assert_eq!(v3.get(b"c").as_deref(), Some(b"c2".as_slice()));

    // Drop remaining views -> GC reclaims everything down to 0 retained versions!
    drop(v1);
    drop(v3);
    db.collect_garbage();
    let st = db.stats();
    assert_eq!(st.active_read_views, 0);
    assert_eq!(st.oldest_active_view_lsn, None);
    assert_eq!(st.retained_old_versions, 0);
    assert_eq!(st.items, 1); // only `b` remains live
}

#[test]
fn partition_scan_keeps_the_pinned_version_across_growth_and_deletes() {
    let dir = TempDir::new("partition-view");
    let mut db = Database::open(dir.path(), test_cfg()).unwrap();
    for i in 0..512u32 {
        db.put_tagged(&i.to_le_bytes(), i as u8, b"original")
            .unwrap();
    }
    db.sync().unwrap();
    let view = db.snapshot();
    let mut seen = HashMap::new();
    for part in 0..view.scan_partition_count() {
        if part == view.scan_partition_count() / 2 {
            for i in 0..8192u32 {
                db.put(&i.to_le_bytes(), b"new").unwrap();
            }
            db.sync().unwrap();
            for i in 0..512u32 {
                db.remove(&i.to_le_bytes()).unwrap();
            }
            db.collect_garbage();
        }
        view.scan_partition_tagged(part, |key, tag, value| {
            assert_eq!(value, b"original");
            assert!(seen.insert(key.to_vec(), tag).is_none());
        });
    }
    assert_eq!(seen.len(), 512);
    for i in 0..512u32 {
        assert_eq!(seen[&i.to_le_bytes()[..]], i as u8);
    }
}

#[test]
fn sync_history_tracks_published_epochs_and_resets_on_reopen() {
    let dir = TempDir::new("sync-history");
    let mut db = Database::open(dir.path(), test_cfg()).unwrap();
    let reader = db.reader();
    assert!(reader.recent_syncs().unwrap().is_empty());
    for i in 1..=160u64 {
        db.put(b"key", &i.to_le_bytes()).unwrap();
        db.sync().unwrap();
    }
    db.put(b"key", b"pending").unwrap();
    let samples = reader.recent_syncs().unwrap();
    assert_eq!(samples.first().unwrap().lsn, 33);
    assert!(
        samples
            .windows(2)
            .all(|pair| pair[0].lsn + 1 == pair[1].lsn)
    );
    let last = samples.last().unwrap();
    assert_eq!(last.lsn, reader.snapshot().lsn());
    assert_eq!(last.total, db.last_sync_stats().unwrap().total);
    assert!(last.bytes_synced > 0);
    drop(db);
    assert!(reader.recent_syncs().is_none());
    let reopened = Database::open(dir.path(), test_cfg()).unwrap();
    assert!(reopened.reader().recent_syncs().unwrap().is_empty());
    drop(reopened);
    let db = Database::open(
        dir.path(),
        Config {
            collect_sync_stats: false,
            ..test_cfg()
        },
    )
    .unwrap();
    assert!(db.reader().recent_syncs().is_none());
}

#[test]
fn storage_samples_report_files_and_arena_usage_without_pinning_views() {
    let dir = TempDir::new("storage-sample");
    let mut db = Database::open(dir.path(), test_cfg()).unwrap();
    let reader = db.reader();
    for i in 0..512u32 {
        db.put(&i.to_le_bytes(), &[1; 128]).unwrap();
    }
    let (lsn, handle) = db.sync_and_snapshot().unwrap();
    handle.wait().unwrap();
    let sample = reader.storage_stats().unwrap().unwrap();
    assert_eq!(sample.shard_items.len(), test_cfg().lock_shards);
    assert_eq!(sample.shard_items.iter().sum::<usize>(), 512);
    assert!(sample.memory.arena_live_bytes >= 512 * 128);
    assert!(sample.memory.arena_used_bytes >= sample.memory.arena_live_bytes);
    assert_eq!(
        sample.memory.table_capacity,
        db.memory_stats().table_capacity
    );
    assert_eq!(sample.snapshots.last().unwrap().end_lsn, lsn);
    assert!(!sample.wals.is_empty());
    for wal in sample.wals {
        assert_eq!(
            wal.bytes,
            fs::metadata(dir.path().join(wal.name)).unwrap().len()
        );
    }
    assert_eq!(db.stats().active_read_views, 0);
    drop(db);
    assert!(reader.storage_stats().unwrap().is_none());
}

#[test]
fn reader_stats_track_the_original_database_only() {
    let dir = TempDir::new("reader-stats");
    let mut db = Database::open(dir.path(), test_cfg()).unwrap();
    let reader = db.reader();
    db.put(b"k", b"v").unwrap();
    let pending = reader.stats().unwrap();
    assert_eq!(pending.items, 1);
    assert_eq!(pending.current_lsn, 0);
    assert!(reader.get(b"k").is_none());
    let committed = db.sync().unwrap();
    let view = reader.snapshot();
    let stats = reader.stats().unwrap();
    assert_eq!(stats.current_lsn, committed);
    assert_eq!(stats.oldest_active_view_lsn, Some(view.lsn()));
    assert!(stats.wal_bytes_written > 0);
    drop(db);
    let reopened = Database::open(dir.path(), test_cfg()).unwrap();
    assert!(reader.stats().is_none());
    assert_eq!(reader.get(b"k"), reopened.get(b"k"));
}

#[test]
fn surviving_read_view_after_database_drop_and_reopen() {
    let dir = TempDir::new("mvcc_surviving_view");
    let view = {
        let mut db = Database::open(dir.path(), test_cfg()).unwrap();
        db.put(b"k", b"committed_v1").unwrap();
        db.sync().unwrap();
        let v = db.snapshot();
        db.put(b"k", b"uncommitted_v2").unwrap();
        v
    };

    // Original DB dropped; surviving ReadView still reads exact v1 and does not hold LOCK.
    assert_eq!(view.get(b"k").as_deref(), Some(b"committed_v1".as_slice()));
    let mut db2 = Database::open(dir.path(), test_cfg()).unwrap();
    assert_eq!(db2.get(b"k").as_deref(), Some(b"committed_v1".as_slice()));
    db2.put(b"k", b"new_v2").unwrap();
    db2.sync().unwrap();
    assert_eq!(view.get(b"k").as_deref(), Some(b"committed_v1".as_slice()));
}

#[test]
fn concurrent_ledger_transfers_never_observe_torn_epoch() {
    let dir = TempDir::new("mvcc_ledger_invariant");
    let mut db = Database::open(dir.path(), test_cfg()).unwrap();

    const ACCOUNTS: usize = 512;
    const INITIAL_BAL: i64 = 1_000;
    const TOTAL_SUM: i64 = (ACCOUNTS as i64) * INITIAL_BAL;

    // Seed all accounts.
    let mut balances = vec![INITIAL_BAL; ACCOUNTS];
    for (id, &bal) in balances.iter().enumerate() {
        db.put(&key_bytes(id as u64), &bal.to_le_bytes()).unwrap();
    }
    db.sync().unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let views_checked = Arc::new(AtomicU64::new(0));
    let mut readers = Vec::new();
    for tid in 0..4usize {
        let reader = db.reader();
        let stop = Arc::clone(&stop);
        let views_checked = Arc::clone(&views_checked);
        readers.push(thread::spawn(move || {
            let mut buf = Vec::with_capacity(8);
            while !stop.load(Ordering::Relaxed) {
                let view = reader.snapshot();
                let mut sum = 0i64;
                let mut count = 0usize;
                if tid % 2 == 0 {
                    view.for_each(|_, v| {
                        sum += i64::from_le_bytes(v.try_into().unwrap());
                        count += 1;
                    });
                } else {
                    for id in 0..ACCOUNTS as u64 {
                        assert!(view.get_into(&key_bytes(id), &mut buf));
                        sum += i64::from_le_bytes(buf.as_slice().try_into().unwrap());
                        count += 1;
                    }
                }
                assert_eq!(
                    count,
                    ACCOUNTS,
                    "missing account in view at lsn {}",
                    view.lsn()
                );
                assert_eq!(
                    sum,
                    TOTAL_SUM,
                    "TORN READ detected at lsn {}: sum={sum}, expected={TOTAL_SUM}",
                    view.lsn()
                );
                views_checked.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    // Run 40 epochs of multi-key transfers with periodic background disk snapshots.
    let mut snap = None;
    for round in 0..40u64 {
        // Partition pairs disjointly across 8 workers so each worker mutates its own accounts.
        let mut delta = vec![0i64; ACCOUNTS];
        for i in (0..ACCOUNTS).step_by(2) {
            let amt = ((round as i64 + i as i64) % 17) + 1;
            delta[i] -= amt;
            delta[i + 1] += amt;
        }
        for i in 0..ACCOUNTS {
            balances[i] += delta[i];
        }

        let epoch = db.begin_epoch();
        thread::scope(|s| {
            for w in 0..8usize {
                let mut writer = epoch.writer();
                let bals = &balances;
                s.spawn(move || {
                    for id in (w..ACCOUNTS).step_by(8) {
                        writer
                            .put(&key_bytes(id as u64), &bals[id].to_le_bytes())
                            .unwrap();
                    }
                });
            }
        });
        if round > 0 && round % 10 == 0 {
            if let Some(prev) = snap.take() {
                let h: ramdb::SnapshotHandle = prev;
                h.wait().unwrap();
            }
            let (_, h) = epoch.sync_and_snapshot().unwrap();
            snap = Some(h);
        } else {
            epoch.sync().unwrap();
        }
    }

    if let Some(prev) = snap.take() {
        prev.wait().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    for h in readers {
        h.join().unwrap();
    }
    assert!(views_checked.load(Ordering::Relaxed) > 0);
    drop(db);

    // Reopen and verify final balances match.
    let db = Database::open(dir.path(), test_cfg()).unwrap();
    let mut sum = 0i64;
    for (id, &want) in balances.iter().enumerate() {
        let got = i64::from_le_bytes(db.get(&key_bytes(id as u64)).unwrap().try_into().unwrap());
        assert_eq!(got, want);
        sum += got;
    }
    assert_eq!(sum, TOTAL_SUM);
}

#[test]
fn min_retained_lsn_preserves_rollback_across_snapshots_and_reclaims_when_raised() {
    use std::time::{Duration, Instant};

    let dir = TempDir::new("min_retained");
    let mut cfg = test_cfg();
    cfg.wal_file_threshold = 512; // force WAL rollover on every block
    cfg.min_retained_lsn = Some(0);

    let big = vec![0x5Au8; 600];
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    assert_eq!(db.min_retained_lsn(), Some(0));
    assert_eq!(db.stats().min_retained_lsn, Some(0));

    // Block 1 & 2 (with snapshot at 2): WAL rolls over, but pin at 0 must keep 0.log & 1.log.
    db.put(b"k", b"v1").unwrap();
    db.put(b"pad1", &big).unwrap();
    assert_eq!(db.sync().unwrap(), 1);

    db.put(b"k", b"v2").unwrap();
    db.put(b"pad2", &big).unwrap();
    let (lsn2, snap2) = db.sync_and_snapshot().unwrap();
    assert_eq!(lsn2, 2);
    snap2.wait().unwrap();

    assert!(dir.path().join("0.log").is_file());
    assert!(dir.path().join("2.snap").is_file());
    assert_eq!(db.stats().oldest_recoverable_lsn, 0);

    // Raising min_retained_lsn to Some(2) should asynchronously reclaim 0.log and 1.log.
    db.set_min_retained_lsn(Some(2));
    assert_eq!(db.min_retained_lsn(), Some(2));
    let deadline = Instant::now() + Duration::from_secs(5);
    while db.stats().oldest_recoverable_lsn < 2 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(db.stats().oldest_recoverable_lsn, 2);
    assert!(!dir.path().join("0.log").exists());
    assert!(dir.path().join("2.snap").is_file());

    // Blocks 3..=5 with snapshot at 5 while min_retained_lsn stays pinned at Some(2)
    // (simulating shard 0 completing snapshot 5 before peer shards confirm block 5).
    for lsn in 3..=4u64 {
        db.put(b"k", format!("v{lsn}").as_bytes()).unwrap();
        db.put(format!("pad{lsn}").as_bytes(), &big).unwrap();
        assert_eq!(db.sync().unwrap(), lsn);
    }
    db.put(b"k", b"v5").unwrap();
    db.put(b"pad5", &big).unwrap();
    let (lsn5, snap5) = db.sync_and_snapshot().unwrap();
    assert_eq!(lsn5, 5);
    snap5.wait().unwrap();

    // Both 2.snap and 5.snap must remain on disk, and oldest_recoverable_lsn stays at 2.
    assert!(dir.path().join("2.snap").is_file());
    assert!(dir.path().join("5.snap").is_file());
    assert_eq!(db.stats().oldest_recoverable_lsn, 2);
    assert_eq!(db.stats().max_snapshot_end_lsn, 5);
    drop(db);

    // Roll back to LSN 4 via open_truncate (even though 5.snap already finished!).
    let mut rolled = Database::open_truncate(dir.path(), 4, cfg.clone()).unwrap();
    assert_eq!(rolled.stats().current_lsn, 4);
    assert_eq!(rolled.get(b"k").as_deref(), Some(b"v4".as_slice()));
    assert!(!dir.path().join("5.snap").exists());

    // Re-commit block 5 with snapshot at 5, then clear pin (`None`) -> reclaims 2.snap & old WALs.
    rolled.put(b"k", b"v5_retry").unwrap();
    rolled.put(b"pad5r", &big).unwrap();
    let (lsn5r, snap5r) = rolled.sync_and_snapshot().unwrap();
    assert_eq!(lsn5r, 5);
    snap5r.wait().unwrap();
    assert!(dir.path().join("2.snap").is_file());

    // Lowering the floor after raising it serializes against any in-flight cleanup; once
    // `set_min_retained_lsn(Some(2))` returns, `oldest_recoverable_lsn` accurately reports
    // whether LSN 2 survived or was already reclaimed before lowering.
    rolled.set_min_retained_lsn(None);
    assert_eq!(rolled.stats().min_retained_lsn, None);
    let deadline = Instant::now() + Duration::from_secs(5);
    while rolled.stats().oldest_recoverable_lsn < 5 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(rolled.stats().oldest_recoverable_lsn, 5);
    assert!(!dir.path().join("2.snap").exists());
    assert!(dir.path().join("5.snap").is_file());

    // Lowering the floor to Some(0) after LSN 0..4 expired does not resurrect deleted files,
    // but blocks future snapshots from advancing oldest_recoverable_lsn past 5.
    rolled.set_min_retained_lsn(Some(0));
    assert_eq!(rolled.stats().oldest_recoverable_lsn, 5);
    rolled.put(b"k", b"v6").unwrap();
    rolled.put(b"pad6", &big).unwrap();
    let (lsn6, snap6) = rolled.sync_and_snapshot().unwrap();
    assert_eq!(lsn6, 6);
    snap6.wait().unwrap();
    assert!(dir.path().join("5.snap").is_file());
    assert!(dir.path().join("6.snap").is_file());
    assert_eq!(rolled.stats().oldest_recoverable_lsn, 5);
}

#[test]
fn sharded_zero_2pc_partial_commit_with_snapshot_recovers_to_common_lsn() {
    let root = TempDir::new("sharded_no_2pc");
    let shard_dirs: Vec<PathBuf> = (0..3)
        .map(|i| root.path().join(format!("shard-{i}")))
        .collect();

    let mut cfg = test_cfg();
    cfg.wal_file_threshold = 512;
    cfg.min_retained_lsn = Some(0);
    let pad = vec![0x77u8; 600];

    let mut shards: Vec<Database> = shard_dirs
        .iter()
        .map(|d| Database::open(d, cfg.clone()).unwrap())
        .collect();

    // Commit blocks 1..=4 across all 3 shards, advancing min_retained_lsn only AFTER all
    // shards durably commit each block (zero 2PC).
    for block in 1..=4u64 {
        for (sid, db) in shards.iter_mut().enumerate() {
            db.put(b"val", format!("s{sid}:b{block}").as_bytes())
                .unwrap();
            db.put(format!("p{block}").as_bytes(), &pad).unwrap();
            assert_eq!(db.sync().unwrap(), block);
        }
        for db in &shards {
            db.set_min_retained_lsn(Some(block));
        }
    }

    // Block 5 partial crash:
    // - shard 0 commits AND completes a full snapshot at LSN 5 (running post-snapshot cleanup!)
    // - shard 1 commits block 5
    // - shard 2 crashes BEFORE committing block 5 (stays at LSN 4)
    shards[0].put(b"val", b"s0:b5").unwrap();
    shards[0].put(b"p5", &pad).unwrap();
    let (lsn0, snap0) = shards[0].sync_and_snapshot().unwrap();
    assert_eq!(lsn0, 5);
    snap0.wait().unwrap();

    shards[1].put(b"val", b"s1:b5").unwrap();
    shards[1].put(b"p5", &pad).unwrap();
    assert_eq!(shards[1].sync().unwrap(), 5);

    // Simulate process/node crash on all shards.
    drop(shards);

    // Recovery: inspect each shard's committed LSN, compute `common_lsn = min(lsns) == 4`,
    // and roll back ahead shards via `open_truncate` (no 2PC coordinator log required).
    let recovered_lsns: Vec<u64> = shard_dirs
        .iter()
        .map(|d| Database::verify_with_config(d, &cfg).unwrap())
        .collect();
    assert_eq!(recovered_lsns, vec![5, 5, 4]);
    let common_lsn = *recovered_lsns.iter().min().unwrap();
    assert_eq!(common_lsn, 4);

    let mut reopen_cfg = cfg.clone();
    reopen_cfg.min_retained_lsn = Some(common_lsn);
    let mut aligned: Vec<Database> = shard_dirs
        .iter()
        .zip(recovered_lsns.iter())
        .map(|(d, &lsn)| {
            if lsn > common_lsn {
                Database::open_truncate(d, common_lsn, reopen_cfg.clone()).unwrap()
            } else {
                Database::open(d, reopen_cfg.clone()).unwrap()
            }
        })
        .collect();

    for (sid, db) in aligned.iter().enumerate() {
        assert_eq!(db.stats().current_lsn, 4);
        assert_eq!(
            db.get(b"val").as_deref(),
            Some(format!("s{sid}:b4").as_bytes())
        );
    }

    // Deterministically replay block 5 across all 3 shards and advance retention floor to 5.
    for (sid, db) in aligned.iter_mut().enumerate() {
        db.put(b"val", format!("s{sid}:b5").as_bytes()).unwrap();
        assert_eq!(db.sync().unwrap(), 5);
    }
    for db in &aligned {
        db.set_min_retained_lsn(Some(5));
        assert_eq!(db.stats().current_lsn, 5);
    }
}

#[test]
fn snapshot_writer_creates_standalone_db_empty_shard_and_rejects_bad_inputs() {
    use ramdb::SnapshotWriter;

    let root = TempDir::new("snap_writer");
    let cfg = test_cfg();

    // Rejects end_lsn == 0, end_lsn == u64::MAX, and existing directories.
    assert!(matches!(
        SnapshotWriter::create(root.path().join("zero"), 0, &cfg),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        SnapshotWriter::create(root.path().join("max"), u64::MAX, &cfg),
        Err(Error::InvalidArgument(_))
    ));
    let existing = root.path().join("existing");
    fs::create_dir(&existing).unwrap();
    assert!(matches!(
        SnapshotWriter::create(&existing, 10, &cfg),
        Err(Error::InvalidArgument(_))
    ));

    // Populated shard at H = 42 (locks destination dir while open).
    let dir_a = root.path().join("shard-a");
    let mut w = SnapshotWriter::create(&dir_a, 42, &cfg).unwrap();
    assert!(matches!(
        Database::open(&dir_a, cfg.clone()),
        Err(Error::Locked)
    ));
    assert_eq!(w.end_lsn(), 42);
    assert!(matches!(w.put(b"", b"v"), Err(Error::InvalidArgument(_))));
    assert!(matches!(
        w.put(b"k", &vec![0u8; 64 * 1024]),
        Err(Error::TooBig { .. })
    ));
    for i in 0..500u64 {
        w.put(&key_bytes(i), &val_bytes(i, 96)).unwrap();
    }
    let stats = w.finish().unwrap();
    assert_eq!(stats.end_lsn, 42);
    assert_eq!(stats.items, 500);
    assert_eq!(Database::verify_with_config(&dir_a, &cfg).unwrap(), 42);

    let ro = Database::open_at_lsn(&dir_a, 42, cfg.clone()).unwrap();
    assert_eq!(ro.len(), 500);
    drop(ro);

    let mut db = Database::open(&dir_a, cfg.clone()).unwrap();
    assert_eq!(db.stats().current_lsn, 42);
    assert_eq!(db.stats().oldest_recoverable_lsn, 42);
    for i in 0..500u64 {
        assert_eq!(db.get(&key_bytes(i)).unwrap(), val_bytes(i, 96));
    }
    db.put(b"after", b"ok").unwrap();
    assert_eq!(db.sync().unwrap(), 43);
    drop(db);

    // Empty shard (0 keys) at H = 42 opens cleanly at LSN 42.
    let dir_empty = root.path().join("shard-empty");
    let w_empty = SnapshotWriter::create(&dir_empty, 42, &cfg).unwrap();
    let empty_stats = w_empty.finish().unwrap();
    assert_eq!(empty_stats.items, 0);
    assert_eq!(Database::verify_with_config(&dir_empty, &cfg).unwrap(), 42);
    let db_empty = Database::open(&dir_empty, cfg.clone()).unwrap();
    assert_eq!(db_empty.stats().current_lsn, 42);
    assert_eq!(db_empty.stats().items, 0);

    // Dropped unfinished writer leaves no canonical snapshot file behind.
    let dir_aborted = root.path().join("shard-aborted");
    {
        let mut w_drop = SnapshotWriter::create(&dir_aborted, 42, &cfg).unwrap();
        w_drop.put(b"k", b"v").unwrap();
    }
    assert!(!dir_aborted.join("42.snap").exists());
    assert!(!dir_aborted.join("__42.snap.tmp").exists());
}

#[test]
fn parallel_recovery_preserves_exact_key_order_and_rejects_mid_wave_corruption() {
    let dir = TempDir::new("parallel_recovery");
    let mut cfg = test_cfg();
    cfg.lock_shards = 64;
    cfg.write_heads = 4;
    cfg.wal_write_ahead_bytes = 32 * 1024;
    cfg.wal_file_threshold = 64 * 1024 * 1024;

    // Seed enough data (> 3 MiB snapshot + > 3 MiB WAL across multiple commits) to trigger
    // multi-worker Stage 1 + Stage 2 parallel recovery on both snapshot and WAL paths.
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    let num_keys = 12_000u64;
    for k in 0..num_keys {
        db.put(&key_bytes(k), &val_bytes(k, 256)).unwrap();
    }
    let (lsn1, snap) = db.sync_and_snapshot().unwrap();
    assert_eq!(lsn1, 1);
    snap.wait().unwrap();

    // Commit 5 post-snapshot epochs that repeatedly overwrite AND remove overlapping keys
    // (including same-epoch repeated writes to the same keys across write-ahead chunks).
    let mut expected_at_lsn3 = Vec::new();
    for epoch in 0..5u64 {
        for k in 0..4_000u64 {
            let v = val_bytes(k.wrapping_mul(31).wrapping_add(epoch), 200);
            db.put(&key_bytes(k), &v).unwrap();
        }
        // Same-epoch overwrite of k in 0..1000 after write-ahead chunks have already flushed.
        for k in 0..1_000u64 {
            let v = val_bytes(k.wrapping_mul(97).wrapping_add(epoch + 100), 200);
            db.put(&key_bytes(k), &v).unwrap();
        }
        // Remove keys 1000..1500 on even epochs, re-insert on odd epochs.
        for k in 1_000..1_500u64 {
            if epoch % 2 == 0 {
                db.remove(&key_bytes(k)).unwrap();
            } else {
                db.put(&key_bytes(k), &val_bytes(k + epoch * 1000, 128))
                    .unwrap();
            }
        }
        let lsn = db.sync().unwrap();
        assert_eq!(lsn, epoch + 2);
        if lsn == 3 {
            for k in 0..num_keys {
                expected_at_lsn3.push(db.get(&key_bytes(k)));
            }
        }
    }

    // Record exact expected final state before closing.
    let mut expected = Vec::with_capacity(num_keys as usize);
    for k in 0..num_keys {
        expected.push(db.get(&key_bytes(k)));
    }
    drop(db);

    // Parallel verify, point-in-time `open_at_lsn` mid-wave stop, and parallel reopen must match.
    assert_eq!(Database::verify_with_config(dir.path(), &cfg).unwrap(), 6);
    let ro3 = Database::open_at_lsn(dir.path(), 3, cfg.clone()).unwrap();
    assert_eq!(ro3.loaded_lsn(), 3);
    assert_eq!(
        ro3.len(),
        expected_at_lsn3.iter().filter(|v| v.is_some()).count()
    );
    for (k, want) in expected_at_lsn3.iter().enumerate() {
        assert_eq!(
            ro3.get(&key_bytes(k as u64)),
            *want,
            "mismatch on key {k} at open_at_lsn(3)"
        );
    }
    drop(ro3);

    // Also verify single-threaded mode (`recovery_threads = 1`) produces identical results.
    let mut single_cfg = cfg.clone();
    single_cfg.recovery_threads = 1;
    assert_eq!(
        Database::verify_with_config(dir.path(), &single_cfg).unwrap(),
        6
    );
    let reopened = Database::open(dir.path(), cfg.clone()).unwrap();
    assert_eq!(reopened.stats().current_lsn, 6);
    assert_eq!(
        reopened.stats().items,
        expected.iter().filter(|v| v.is_some()).count()
    );
    for (k, want) in expected.iter().enumerate() {
        assert_eq!(
            reopened.get(&key_bytes(k as u64)),
            *want,
            "mismatch on key {k} after parallel recovery"
        );
    }
    drop(reopened);

    // Flip 1 byte in the middle of the WAL file (inside a parallel wave) -> MUST return Corruption.
    let wal_path = dir.path().join("0.log");
    let mut bytes = fs::read(&wal_path).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0x01;
    fs::write(&wal_path, &bytes).unwrap();
    assert!(matches!(
        Database::verify_with_config(dir.path(), &cfg),
        Err(Error::Corruption { .. })
    ));
    assert!(matches!(
        Database::open(dir.path(), cfg),
        Err(Error::Corruption { .. })
    ));
}

#[test]
fn torn_uncommitted_chunk_and_commit_and_open_truncate_past_torn_tail() {
    // 1. Full-length uncommitted DataChunk whose payload pages are zeroed (unsynced write-ahead).
    {
        let dir = TempDir::new("torn-wa-chunk");
        let mut db = Database::open(dir.path(), test_cfg()).unwrap();
        db.put(b"k1", b"v1").unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        db.put(b"k2", b"v2").unwrap();
        assert_eq!(db.sync().unwrap(), 2);
        drop(db);

        let log = dir.path().join("0.log");
        let orig_len = fs::metadata(&log).unwrap().len();
        let salt = read_file_salt(&log);
        let hdr = FrameHeader {
            kind: FrameKind::DataChunk,
            payload_len: 128,
            payload_crc: 0xDEAD_BEEF, // CRC of real unsynced payload, but pages landed as zeros!
        }
        .encode(salt);
        let mut f = OpenOptions::new().append(true).open(&log).unwrap();
        f.write_all(&hdr).unwrap();
        f.write_all(&[0u8; 128]).unwrap();
        drop(f);

        // verify() stays strict; verify_recoverable() reports the torn tail without mutating disk;
        // open() recovers LSN 2, truncates torn write-ahead chunk, and surfaces stats().
        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        let rep = Database::verify_recoverable(dir.path(), &test_cfg()).unwrap();
        assert_eq!(
            rep,
            VerifyReport {
                loaded_lsn: 2,
                torn_tail_bytes: (FRAME_HEADER_SIZE + 128) as u64,
                torn_tail_reason: Some(TornTailReason::UncommittedDataChunk),
            }
        );
        // verify_recoverable must NOT modify the WAL file on disk.
        assert_eq!(
            fs::metadata(&log).unwrap().len(),
            orig_len + (FRAME_HEADER_SIZE + 128) as u64
        );

        let db = Database::open(dir.path(), test_cfg()).unwrap();
        let st = db.stats();
        assert_eq!(st.current_lsn, 2);
        assert_eq!(
            st.torn_tail_bytes_truncated,
            (FRAME_HEADER_SIZE + 128) as u64
        );
        assert_eq!(
            st.torn_tail_reason,
            Some(TornTailReason::UncommittedDataChunk)
        );
        assert_eq!(fs::metadata(&log).unwrap().len(), orig_len);
        assert_eq!(db.get(b"k2").as_deref(), Some(b"v2".as_slice()));
        drop(db);

        // Clean reopen and verify_recoverable after truncation report zero bytes and None.
        let clean_rep = Database::verify_recoverable(dir.path(), &test_cfg()).unwrap();
        assert_eq!(
            clean_rep,
            VerifyReport {
                loaded_lsn: 2,
                torn_tail_bytes: 0,
                torn_tail_reason: None,
            }
        );
        let db2 = Database::open(dir.path(), test_cfg()).unwrap();
        assert_eq!(db2.stats().torn_tail_bytes_truncated, 0);
        assert_eq!(db2.stats().torn_tail_reason, None);
    }

    // 2. Commit frame split across a sector boundary (bad commit payload CRC) + open_truncate
    //    rolling back to LSN 1 right past the torn LSN 2+ tail.
    {
        let dir = TempDir::new("torn-commit-and-truncate");
        let mut db = Database::open(dir.path(), test_cfg()).unwrap();
        db.put(b"k1", b"v1").unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        db.put(b"k2", b"v2").unwrap();
        assert_eq!(db.sync().unwrap(), 2);
        drop(db);

        let log = dir.path().join("0.log");
        let salt = read_file_salt(&log);
        let mut commit_frame = CommitPayload {
            lsn: 2,
            chunk_count: 0,
            chunks_crc: 0,
        }
        .encode_frame(salt);
        // Flip a byte inside the commit payload so payload_crc fails (sector-split commit).
        commit_frame[FRAME_HEADER_SIZE + 3] ^= 0xFF;
        let mut f = OpenOptions::new().append(true).open(&log).unwrap();
        f.write_all(&commit_frame).unwrap();
        drop(f);

        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        // open_truncate(1) must stop at LSN 0 (lsn == target - 1) and succeed cleanly!
        let db = Database::open_truncate(dir.path(), 1, test_cfg()).unwrap();
        assert_eq!(db.stats().current_lsn, 1);
        assert_eq!(db.stats().torn_tail_bytes_truncated, 0);
        assert_eq!(db.stats().torn_tail_reason, None);
        assert_eq!(db.get(b"k1").as_deref(), Some(b"v1".as_slice()));
        assert_eq!(db.get(b"k2"), None);
    }

    // 3. Bitflip in the last committed Commit frame: verify() rejects, open() truncates back
    //    to LSN 1 and surfaces the exact truncated byte count and reason; clean reopen clears it.
    {
        let dir = TempDir::new("torn-last-acked-commit");
        let mut db = Database::open(dir.path(), test_cfg()).unwrap();
        db.put(b"k1", b"v1").unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        let lsn1_len = fs::metadata(dir.path().join("0.log")).unwrap().len();
        db.put(b"k2", b"v2").unwrap();
        assert_eq!(db.sync().unwrap(), 2);
        drop(db);

        let log = dir.path().join("0.log");
        let mut raw = fs::read(&log).unwrap();
        let lsn2_bytes = raw.len() as u64 - lsn1_len;
        assert!(lsn2_bytes > 0);
        // Flip a byte inside the final Commit frame's payload.
        let last = raw.len() - 1;
        raw[last] ^= 0xFF;
        fs::write(&log, &raw).unwrap();

        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        let rep = Database::verify_recoverable(dir.path(), &test_cfg()).unwrap();
        assert_eq!(
            rep,
            VerifyReport {
                loaded_lsn: 1,
                torn_tail_bytes: lsn2_bytes,
                torn_tail_reason: Some(TornTailReason::CommitPayloadCrcMismatch),
            }
        );
        // verify_recoverable leaves the damaged tail intact on disk for inspection/archival.
        assert_eq!(fs::metadata(&log).unwrap().len(), raw.len() as u64);

        let db = Database::open(dir.path(), test_cfg()).unwrap();
        let st = db.stats();
        assert_eq!(st.current_lsn, 1);
        assert_eq!(st.torn_tail_bytes_truncated, lsn2_bytes);
        assert_eq!(
            st.torn_tail_reason,
            Some(TornTailReason::CommitPayloadCrcMismatch)
        );
        assert_eq!(
            st.torn_tail_reason.unwrap().to_string(),
            "commit payload CRC mismatch"
        );
        assert_eq!(db.get(b"k1").as_deref(), Some(b"v1".as_slice()));
        assert_eq!(db.get(b"k2"), None);
        drop(db);

        assert_eq!(Database::verify(dir.path()).unwrap(), 1);
        let db2 = Database::open(dir.path(), test_cfg()).unwrap();
        assert_eq!(db2.stats().current_lsn, 1);
        assert_eq!(db2.stats().torn_tail_bytes_truncated, 0);
        assert_eq!(db2.stats().torn_tail_reason, None);
    }

    // 4. verify_recoverable still strictly rejects non-final WAL corruption.
    {
        let dir = TempDir::new("verify-recoverable-rejects-non-final");
        let mut cfg = test_cfg();
        cfg.wal_file_threshold = 64; // force WAL rollover between commits
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        db.put(b"k1", b"val-one-padding").unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        db.put(b"k2", b"val-two-padding").unwrap();
        assert_eq!(db.sync().unwrap(), 2);
        drop(db);

        let log0 = dir.path().join("0.log");
        let mut raw0 = fs::read(&log0).unwrap();
        let last = raw0.len() - 1;
        raw0[last] ^= 0xFF;
        fs::write(&log0, &raw0).unwrap();

        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        assert!(matches!(
            Database::verify_recoverable(dir.path(), &cfg),
            Err(Error::Corruption { .. })
        ));
    }

    // 5. Both verify() and verify_recoverable() reject a torn/corrupt tail on the final WAL
    //    when its last valid commit falls below max_snapshot_end_lsn (below-snapshot WAL gap).
    {
        let dir = TempDir::new("verify-recoverable-rejects-below-snap-tail-gap");
        let mut cfg = test_cfg();
        cfg.min_retained_lsn = Some(0);
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        db.put(b"a", b"1").unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        db.put(b"a", b"2").unwrap();
        let (lsn2, snap) = db.sync_and_snapshot().unwrap();
        assert_eq!(lsn2, 2);
        snap.wait().unwrap();
        drop(db);

        // Corrupt the final Commit frame in 0.log (LSN 1 -> commit for LSN 2, below 2.snap).
        let log = dir.path().join("0.log");
        let mut raw = fs::read(&log).unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 0xFF;
        fs::write(&log, &raw).unwrap();

        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        assert!(matches!(
            Database::verify_recoverable(dir.path(), &cfg),
            Err(Error::Corruption { .. })
        ));
        // Database::open must ALSO reject snapshot-covered corruption rather than silently
        // truncating 0.log below 2.snap and leaving a permanent WAL gap.
        assert!(matches!(
            Database::open(dir.path(), cfg.clone()),
            Err(Error::Corruption { .. })
        ));
    }

    // 6. Both verify() and verify_recoverable() reject overlapping WAL ranges (e.g. 0.log
    //    containing commits through LSN 2 alongside a header-only 1.log).
    {
        let dir = TempDir::new("verify-recoverable-rejects-overlapping-wal");
        let mut cfg = test_cfg();
        cfg.min_retained_lsn = Some(0);
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        db.put(b"a", b"1").unwrap();
        let (lsn1, snap) = db.sync_and_snapshot().unwrap();
        assert_eq!(lsn1, 1);
        snap.wait().unwrap();
        db.put(b"a", b"2").unwrap();
        assert_eq!(db.sync().unwrap(), 2);
        drop(db);

        // Write a valid header-only 1.log overlapping 0.log's LSN 1..2 commit.
        let hdr = FileHeader {
            kind: FileKind::Wal,
            begin_lsn: 1,
            file_salt: 0xAAAA_BBBB_CCCC_DDDD,
        }
        .encode();
        fs::write(dir.path().join("1.log"), hdr).unwrap();

        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        assert!(matches!(
            Database::verify_recoverable(dir.path(), &cfg),
            Err(Error::Corruption { .. })
        ));
    }

    // 7. Both verify() and verify_recoverable() reject a missing WAL after the newest
    //    snapshot (e.g. 1.snap + 2.log with 0.log and 1.log deleted).
    {
        let dir = TempDir::new("verify-recoverable-rejects-newest-snap-gap");
        let mut cfg = test_cfg();
        cfg.wal_file_threshold = 64;
        cfg.min_retained_lsn = Some(0);
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        db.put(b"a", &[b'1'; 64]).unwrap();
        let (lsn1, s1) = db.sync_and_snapshot().unwrap();
        assert_eq!(lsn1, 1);
        s1.wait().unwrap();
        db.put(b"b", &[b'2'; 64]).unwrap();
        assert_eq!(db.sync().unwrap(), 2);
        db.put(b"c", &[b'3'; 64]).unwrap();
        assert_eq!(db.sync().unwrap(), 3);
        drop(db);

        // Delete 0.log and 1.log so newest snapshot 1.snap has no WAL coverage up to 2.log.
        let _ = fs::remove_file(dir.path().join("0.log"));
        fs::remove_file(dir.path().join("1.log")).unwrap();

        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        assert!(matches!(
            Database::verify_recoverable(dir.path(), &cfg),
            Err(Error::Corruption { .. })
        ));
        assert!(matches!(
            Database::open_at_lsn(dir.path(), 2, cfg.clone()),
            Err(Error::Corruption { .. })
        ));
        assert!(matches!(
            Database::open_truncate(dir.path(), 2, cfg.clone()),
            Err(Error::Corruption { .. })
        ));
    }

    // 8. A stale older snapshot left behind by an interrupted cleanup (S1.end_lsn < first_wal.begin_lsn
    //    <= S2.end_lsn) is NOT corruption: verify/verify_recoverable/open succeed, open_at_lsn and
    //    open_truncate to S1.end_lsn return LsnNotRecoverable, and subsequent cleanup removes S1.
    {
        let dir = TempDir::new("verify-allows-stale-older-snapshot");
        let mut cfg = test_cfg();
        cfg.wal_file_threshold = 64;
        cfg.min_retained_lsn = None;

        let s1_path = dir.path().join("1.snap");
        let s1_backup: Vec<u8>;
        let latest_lsn;
        {
            let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
            db.put(b"a", &[b'1'; 64]).unwrap();
            let (lsn1, s1) = db.sync_and_snapshot().unwrap();
            assert_eq!(lsn1, 1);
            s1.wait().unwrap();
            s1_backup = fs::read(&s1_path).unwrap();

            db.put(b"b", &[b'2'; 64]).unwrap();
            assert_eq!(db.sync().unwrap(), 2);
            db.put(b"c", &[b'3'; 64]).unwrap();
            assert_eq!(db.sync().unwrap(), 3);
            db.put(b"d", &[b'4'; 64]).unwrap();
            let (lsn4, s2) = db.sync_and_snapshot().unwrap();
            assert_eq!(lsn4, 4);
            s2.wait().unwrap();

            db.put(b"e", &[b'5'; 64]).unwrap();
            latest_lsn = db.sync().unwrap();
            assert_eq!(latest_lsn, 5);
        }

        // Cleanup after S2 should have removed 1.snap and superseded WALs below 4.snap.
        assert!(!s1_path.exists(), "cleanup should have deleted 1.snap");
        let (snaps, wals) = ramdb::recovery::list_db_files(dir.path()).unwrap();
        assert_eq!(snaps.len(), 1);
        assert_eq!(snaps[0].end_lsn, 4);
        assert!(
            wals.first().unwrap().begin_lsn > 1,
            "expected first retained WAL begin_lsn > 1, got {}",
            wals.first().unwrap().begin_lsn
        );

        // Restore stale 1.snap alongside 4.snap to model a snapshot unlink that never persisted.
        fs::write(&s1_path, &s1_backup).unwrap();

        assert_eq!(Database::verify(dir.path()).unwrap(), latest_lsn);
        let report = Database::verify_recoverable(dir.path(), &cfg).unwrap();
        assert_eq!(report.loaded_lsn, latest_lsn);
        assert_eq!(report.torn_tail_bytes, 0);
        assert_eq!(report.torn_tail_reason, None);

        // Historical reads and truncation to the stale snapshot LSN must return LsnNotRecoverable,
        // never load stale 1.snap or report Corruption.
        assert!(matches!(
            Database::open_at_lsn(dir.path(), 1, cfg.clone()),
            Err(Error::LsnNotRecoverable {
                requested: 1,
                oldest: 4,
                latest: None,
            })
        ));
        assert!(matches!(
            Database::open_at_lsn(dir.path(), 2, cfg.clone()),
            Err(Error::LsnNotRecoverable {
                requested: 2,
                oldest: 4,
                latest: None,
            })
        ));
        assert!(matches!(
            Database::open_truncate(dir.path(), 1, cfg.clone()),
            Err(Error::LsnNotRecoverable {
                requested: 1,
                oldest: 4,
                latest: None,
            })
        ));
        let ro4 = Database::open_at_lsn(dir.path(), 4, cfg.clone()).unwrap();
        assert_eq!(ro4.loaded_lsn(), 4);
        assert_eq!(ro4.get(b"d").as_deref(), Some(&[b'4'; 64][..]));
        assert_eq!(ro4.get(b"e"), None);

        // Corrupt bytes inside stale 1.snap are still caught by verify/verify_recoverable,
        // while open() still recovers cleanly from 4.snap.
        let mut corrupt_s1 = s1_backup.clone();
        let mid = corrupt_s1.len() / 2;
        corrupt_s1[mid] ^= 0xFF;
        fs::write(&s1_path, &corrupt_s1).unwrap();
        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        assert!(matches!(
            Database::verify_recoverable(dir.path(), &cfg),
            Err(Error::Corruption { .. })
        ));
        {
            let open_with_corrupt_s1 = Database::open(dir.path(), cfg.clone()).unwrap();
            assert_eq!(open_with_corrupt_s1.stats().current_lsn, latest_lsn);
        }
        fs::write(&s1_path, &s1_backup).unwrap();

        // Open recovers cleanly to latest_lsn with oldest_recoverable_lsn == S2.end_lsn (4).
        let db = Database::open(dir.path(), cfg.clone()).unwrap();
        assert_eq!(db.stats().current_lsn, latest_lsn);
        assert_eq!(db.stats().oldest_recoverable_lsn, 4);
        assert_eq!(db.get(b"a").as_deref(), Some(&[b'1'; 64][..]));
        assert_eq!(db.get(b"e").as_deref(), Some(&[b'5'; 64][..]));

        // Explicit snapshot + cleanup removes stale 1.snap cleanly.
        drop(db);
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        db.put(b"f", &[b'6'; 64]).unwrap();
        let (_, s3) = db.sync_and_snapshot().unwrap();
        s3.wait().unwrap();
        assert!(!s1_path.exists(), "next cleanup must delete stale 1.snap");
        drop(db);

        // Restoring stale 1.snap and calling open_truncate(6) removes stale 1.snap cleanly.
        fs::write(&s1_path, &s1_backup).unwrap();
        let db = Database::open_truncate(dir.path(), 6, cfg.clone()).unwrap();
        assert_eq!(db.stats().current_lsn, 6);
        assert!(!s1_path.exists(), "open_truncate must remove stale 1.snap");
    }

    // 9. Out-of-order sector write on the final un-fsynced epoch: `Commit(E)` landed while
    //    `DataChunk` payload of the same epoch `E` stayed zeroed. Strict verify() rejects it,
    //    while verify_recoverable() and open() truncate back to `E - 1`. If a subsequent
    //    `Commit(E + 1)` follows, both open() and verify_recoverable() reject it as Corruption.
    {
        let dir = TempDir::new("ooo-sector-final-commit-payload");
        let cfg = test_cfg();
        let lsn1_end: usize;
        {
            let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
            db.put(b"k1", b"v1").unwrap();
            assert_eq!(db.sync().unwrap(), 1);
            lsn1_end = fs::metadata(dir.path().join("0.log")).unwrap().len() as usize;

            db.put(b"k2", &[b'X'; 1024]).unwrap();
            assert_eq!(db.sync().unwrap(), 2);
        }
        let log = dir.path().join("0.log");
        let mut raw = fs::read(&log).unwrap();
        let tail_len = (raw.len() - lsn1_end) as u64;
        // Zero out the middle of epoch 2's DataChunk payload while keeping its header and
        // trailing Commit(lsn=1) frame intact.
        let zero_start = lsn1_end + 16 + 32;
        raw[zero_start..zero_start + 512].fill(0);
        fs::write(&log, &raw).unwrap();

        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
        let rep = Database::verify_recoverable(dir.path(), &cfg).unwrap();
        assert_eq!(rep.loaded_lsn, 1);
        assert_eq!(rep.torn_tail_bytes, tail_len);
        assert_eq!(
            rep.torn_tail_reason,
            Some(TornTailReason::DataChunkPayloadCrcMismatch)
        );

        let db = Database::open(dir.path(), cfg.clone()).unwrap();
        assert_eq!(db.stats().current_lsn, 1);
        assert_eq!(db.stats().torn_tail_bytes_truncated, tail_len);
        assert_eq!(
            db.stats().torn_tail_reason,
            Some(TornTailReason::DataChunkPayloadCrcMismatch)
        );
        assert_eq!(db.get(b"k1").as_deref(), Some(b"v1".as_slice()));
        assert_eq!(db.get(b"k2"), None);
    }

    {
        // Same corruption in epoch 2, but epoch 3 follows -> must be Corruption even on open().
        let dir = TempDir::new("ooo-sector-interior-commit-payload");
        let cfg = test_cfg();
        let lsn1_end: usize;
        {
            let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
            db.put(b"k1", b"v1").unwrap();
            assert_eq!(db.sync().unwrap(), 1);
            lsn1_end = fs::metadata(dir.path().join("0.log")).unwrap().len() as usize;

            db.put(b"k2", &[b'X'; 1024]).unwrap();
            assert_eq!(db.sync().unwrap(), 2);

            db.put(b"k3", b"v3").unwrap();
            assert_eq!(db.sync().unwrap(), 3);
        }
        let log = dir.path().join("0.log");
        let mut raw = fs::read(&log).unwrap();
        let zero_start = lsn1_end + 16 + 32;
        raw[zero_start..zero_start + 512].fill(0);
        fs::write(&log, &raw).unwrap();

        assert!(matches!(
            Database::verify_recoverable(dir.path(), &cfg),
            Err(Error::Corruption { .. })
        ));
        assert!(matches!(
            Database::open(dir.path(), cfg),
            Err(Error::Corruption { .. })
        ));
    }
}

#[test]
fn verify_accepts_large_custom_max_item_bytes_cleans_tmp_and_catches_below_snap_gap() {
    assert!(Config::default().full_fsync);

    // 1. Item larger than DEFAULT_MAX_ITEM_BYTES (1 MiB) verifies cleanly with Database::verify().
    {
        let dir = TempDir::new("large-item-verify");
        let mut cfg = test_cfg();
        cfg.max_item_bytes = 3 * 1024 * 1024;
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        let big = vec![0x7Au8; 2 * 1024 * 1024];
        db.put(b"big", &big).unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        drop(db);

        // Default Database::verify() uses hard format limit MAX_CHUNK_BYTES (4 MiB).
        assert_eq!(Database::verify(dir.path()).unwrap(), 1);

        // Stale snapshot temp file is cleaned up on read-write open (not on verify).
        let stale_tmp = dir.path().join("__99.snap.tmp");
        fs::write(&stale_tmp, b"partial-snapshot").unwrap();
        assert_eq!(Database::verify(dir.path()).unwrap(), 1);
        assert!(stale_tmp.exists());

        let db = Database::open(dir.path(), cfg).unwrap();
        assert!(!stale_tmp.exists());
        assert_eq!(db.get(b"big").unwrap().len(), 2 * 1024 * 1024);
    }

    // 2. Missing middle WAL below newest snapshot is caught by Database::verify().
    {
        let dir = TempDir::new("verify-below-snap-gap");
        let mut cfg = test_cfg();
        cfg.wal_file_threshold = 256;
        cfg.min_retained_lsn = Some(0);
        let mut db = Database::open(dir.path(), cfg).unwrap();
        for i in 1u64..=4 {
            db.put(&key_bytes(i), &val_bytes(i, 400)).unwrap();
            if i == 4 {
                let (_, snap) = db.sync_and_snapshot().unwrap();
                snap.wait().unwrap();
            } else {
                db.sync().unwrap();
            }
        }
        drop(db);

        // We have 0.log, 1.log, 2.log, 3.log, 4.log and 4.snap; remove middle 2.log below 4.snap.
        assert!(dir.path().join("4.snap").exists());
        assert!(dir.path().join("2.log").exists());
        fs::remove_file(dir.path().join("2.log")).unwrap();
        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::Corruption { .. })
        ));
    }
}

#[test]
fn empty_commits_trigger_snapshot_recommended_consistently_across_reopen_and_cleanup() {
    let dir = TempDir::new("empty-commit-wal-growth");
    let mut cfg = test_cfg();
    cfg.wal_file_threshold = 256; // snapshot recommendation threshold = 4 * 256 = 1,024 bytes.

    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    assert!(!db.snapshot_recommended());

    // Exact repro scenario: 128 empty commits with wal_file_threshold = 256.
    // Must flip `snapshot_recommended()` to true in-process once on-disk WAL bytes reach 1,024,
    // while preserving payload-only semantics on `DbStats::wal_bytes_written` (0 payload bytes).
    let mut first_recommended_at = None;
    for i in 1u64..=128 {
        assert_eq!(db.sync().unwrap(), i);
        if first_recommended_at.is_none() && db.snapshot_recommended() {
            first_recommended_at = Some(i);
        }
    }
    let rec_at = first_recommended_at.expect("empty commits must trigger snapshot_recommended()");
    assert!(
        rec_at <= 40,
        "expected recommendation near 1,024B (~30-35 empty commits), got commit {rec_at}"
    );
    assert!(db.snapshot_recommended());
    assert_eq!(
        db.stats().wal_bytes_written,
        0,
        "DbStats::wal_bytes_written must preserve payload-byte semantics"
    );

    // Reopen WITHOUT taking a snapshot: must still recommend a snapshot.
    drop(db);
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    assert!(db.snapshot_recommended());

    // Take a snapshot: uncovered WAL bytes drop below threshold and obsolete WALs are cleaned up.
    let (snap_lsn, handle) = db.sync_and_snapshot().unwrap();
    assert_eq!(snap_lsn, 129);
    handle.wait().unwrap();
    assert!(!db.snapshot_recommended());

    let (_, wals_after_snap) = ramdb::recovery::list_db_files(dir.path()).unwrap();
    assert!(
        wals_after_snap.len() <= 2,
        "obsolete empty-commit WALs must be cleaned up after snapshot, found {}",
        wals_after_snap.len()
    );

    // Reopen right after snapshot: must STILL report `snapshot_recommended() == false`.
    drop(db);
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    assert!(!db.snapshot_recommended());

    // Reopen with min_retained_lsn pinning old WALs below a snapshot: old covered WALs must not
    // cause a false recommendation immediately after reopen.
    db.set_min_retained_lsn(Some(129));
    for _ in 0..40 {
        db.sync().unwrap();
    }
    assert!(db.snapshot_recommended());
    let (_, h2) = db.sync_and_snapshot().unwrap();
    h2.wait().unwrap();
    assert!(!db.snapshot_recommended());
    drop(db);

    let mut pinned_cfg = cfg.clone();
    pinned_cfg.min_retained_lsn = Some(129);
    let db = Database::open(dir.path(), pinned_cfg).unwrap();
    assert!(
        !db.snapshot_recommended(),
        "covered WALs retained for min_retained_lsn must not trigger false recommendation on reopen"
    );
    drop(db);

    // Straddling WAL across snapshot boundary: snapshot at LSN 7 inside `0.log`
    // (before rollover at 256B), then empty commits through LSN 32. Reopen must subtract the
    // covered prefix in `0.log` so `snapshot_recommended()` stays identical across reopen.
    let straddle_dir = TempDir::new("empty-commit-straddle");
    let mut db = Database::open(straddle_dir.path(), cfg.clone()).unwrap();
    for _ in 0..6 {
        db.sync().unwrap();
    }
    let (lsn7, h) = db.sync_and_snapshot().unwrap();
    assert_eq!(lsn7, 7);
    h.wait().unwrap();
    for _ in 7..32 {
        db.sync().unwrap();
    }
    let rec_before_reopen = db.snapshot_recommended();
    assert!(
        !rec_before_reopen,
        "25 empty commits after snapshot (800B + rollovers < 1024B) should stay below threshold"
    );
    drop(db);

    let db = Database::open(straddle_dir.path(), cfg).unwrap();
    assert_eq!(
        db.snapshot_recommended(),
        rec_before_reopen,
        "snapshot_recommended() must not flip from false to true across reopen on a straddling WAL"
    );
}

#[test]
fn tagged_point_reads_writes_visibility_boundaries_and_bitflip_verify() {
    // 1. Core tag visibility, MVCC pinning, reopen, and plain-put tag reset to 0.
    {
        let dir = TempDir::new("tagged-core");
        let mut cfg = test_cfg();
        cfg.min_retained_lsn = Some(0);
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        let reader = db.reader();

        let key = b"tagged-key";
        let val = b"identical-payload".to_vec();

        db.put_tagged(key, 1, &val).unwrap();
        assert_eq!(db.get_tagged(key), Some((1, val.clone())));
        assert_eq!(reader.get_tagged(key), None);
        assert_eq!(db.sync().unwrap(), 1);
        assert_eq!(reader.get_tagged(key), Some((1, val.clone())));
        assert_eq!(reader.get(key), Some(val.clone()));

        let view_lsn1 = reader.snapshot();
        assert_eq!(view_lsn1.lsn(), 1);
        assert_eq!(view_lsn1.get_tagged(key), Some((1, val.clone())));

        // Overwrite with tag 2 and identical value bytes.
        db.put_tagged(key, 2, &val).unwrap();
        assert_eq!(db.get_tagged(key), Some((2, val.clone())));
        assert_eq!(reader.get_tagged(key), Some((1, val.clone())));
        assert_eq!(view_lsn1.get_tagged(key), Some((1, val.clone())));

        assert_eq!(db.sync().unwrap(), 2);
        assert_eq!(reader.get_tagged(key), Some((2, val.clone())));
        assert_eq!(view_lsn1.get_tagged(key), Some((1, val.clone())));
        drop(view_lsn1);
        drop(reader);
        drop(db);

        // Historical read at LSN 1 sees tag 1; reopen sees tag 2.
        let ro1 = Database::open_at_lsn(dir.path(), 1, cfg.clone()).unwrap();
        assert_eq!(ro1.get_tagged(key), Some((1, val.clone())));
        drop(ro1);

        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        assert_eq!(db.get_tagged(key), Some((2, val.clone())));

        // Plain overwrite resets tag to 0 without changing key identity.
        db.put(key, &val).unwrap();
        assert_eq!(db.get_tagged(key), Some((0, val.clone())));
        assert_eq!(db.sync().unwrap(), 3);
        assert_eq!(db.reader().get_tagged(key), Some((0, val.clone())));
        assert_eq!(db.stats().items, 1);
        drop(db);

        let db = Database::open(dir.path(), cfg).unwrap();
        assert_eq!(db.get_tagged(key), Some((0, val)));
        assert_eq!(db.stats().items, 1);
    }

    // 2. Concurrent committed reads must never observe a mixed (tag, value) pair.
    {
        let dir = TempDir::new("tagged-concurrent-atomic-pair");
        let mut db = Database::open(dir.path(), test_cfg()).unwrap();
        let key = b"hot-tagged-key";
        let val_a = vec![0xAAu8; 256];
        let val_b = vec![0xBBu8; 512];

        {
            let epoch = db.begin_epoch();
            epoch.put_tagged(key, 1, &val_a).unwrap();
            assert_eq!(epoch.sync().unwrap(), 1);
        }

        let stop = Arc::new(AtomicBool::new(false));
        let checks = Arc::new(AtomicU64::new(0));
        let mut reader_handles = Vec::new();
        for _ in 0..4 {
            let r = db.reader();
            let s = Arc::clone(&stop);
            let c = Arc::clone(&checks);
            let va = val_a.clone();
            let vb = val_b.clone();
            reader_handles.push(thread::spawn(move || {
                while !s.load(Ordering::Relaxed) {
                    let pair = r.get_tagged(key).expect("key must remain live");
                    assert!(
                        (pair.0 == 1 && pair.1 == va) || (pair.0 == 2 && pair.1 == vb),
                        "observed torn (tag, value) pair: tag={}, len={}",
                        pair.0,
                        pair.1.len()
                    );
                    c.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }

        for round in 0..64u64 {
            let epoch = db.begin_epoch();
            {
                let mut w = epoch.writer();
                if round % 2 == 0 {
                    w.put_tagged(key, 2, &val_b).unwrap();
                } else {
                    w.put_tagged(key, 1, &val_a).unwrap();
                }
            }
            assert_eq!(epoch.sync().unwrap(), round + 2);
        }

        stop.store(true, Ordering::Relaxed);
        for h in reader_handles {
            h.join().unwrap();
        }
        assert!(
            checks.load(Ordering::Relaxed) > 0,
            "expected concurrent reader checks to run"
        );
    }

    // 3. Empty value, tag 255, exact default size boundary (33 + 65,479), one byte over,
    //    WAL-only & snapshot-only reopen, and tag-byte bitflip strict verification.
    {
        let dir = TempDir::new("tagged-boundaries-and-bitflips");
        let cfg = Config {
            lock_shards: 16,
            write_heads: 4,
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();

        let empty_key = b"empty-val-key";
        let max_key = vec![0x33u8; 33];
        let max_val = vec![0x77u8; 65_479]; // 24 + 33 + 65,479 = 65,536 = DEFAULT_MAX_ITEM_BYTES
        let over_val = vec![0x77u8; 65_480];

        assert!(db.item_fits(max_key.len(), max_val.len()));
        assert!(!db.item_fits(max_key.len(), over_val.len()));
        assert!(cfg.item_fits(max_key.len(), max_val.len()));
        assert!(!cfg.item_fits(max_key.len(), over_val.len()));
        assert!(matches!(
            db.put_tagged(&max_key, u8::MAX, &over_val),
            Err(Error::TooBig {
                key_len: 33,
                val_len: 65_480,
                max_bytes: ramdb::DEFAULT_MAX_ITEM_BYTES,
            })
        ));

        db.put_tagged(empty_key, u8::MAX, b"").unwrap();
        db.put_tagged(&max_key, u8::MAX, &max_val).unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        drop(db);

        // Reopen from WAL alone (no snapshot exists yet).
        assert_eq!(Database::verify(dir.path()).unwrap(), 1);
        let wal_orig_bytes = fs::read(dir.path().join("0.log")).unwrap();
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        assert_eq!(db.get_tagged(empty_key), Some((u8::MAX, Vec::new())));
        assert_eq!(db.get_tagged(&max_key), Some((u8::MAX, max_val.clone())));

        // Take an online snapshot at LSN 2 (tags must survive snapshot alone).
        let (lsn2, snap) = db.sync_and_snapshot().unwrap();
        assert_eq!(lsn2, 2);
        snap.wait().unwrap();
        drop(db);

        // Reopen from online snapshot ALONE (copied into a fresh directory with zero WALs).
        let snap_only_dir = TempDir::new("tagged-snap-only");
        let snap_src = dir.path().join("2.snap");
        let snap_dst = snap_only_dir.path().join("2.snap");
        fs::copy(&snap_src, &snap_dst).unwrap();
        assert_eq!(Database::verify(snap_only_dir.path()).unwrap(), 2);
        {
            let ro_snap = Database::open_at_lsn(snap_only_dir.path(), 2, cfg.clone()).unwrap();
            assert_eq!(ro_snap.get_tagged(empty_key), Some((u8::MAX, Vec::new())));
            assert_eq!(
                ro_snap.get_tagged(&max_key),
                Some((u8::MAX, max_val.clone()))
            );
            drop(ro_snap);

            let db_snap = Database::open(snap_only_dir.path(), cfg.clone()).unwrap();
            assert_eq!(db_snap.get_tagged(empty_key), Some((u8::MAX, Vec::new())));
            assert_eq!(db_snap.get_tagged(&max_key), Some((u8::MAX, max_val)));
        }

        // Flip the 1-byte record tag inside the WAL (`0.log`) -> strict verify() rejects.
        // Record layout inside first DataChunk:
        //   FileHeader (32) + FrameHeader (16) + record_kind (1) + tag (1) -> byte offset 49.
        let wal_flip_dir = TempDir::new("tagged-wal-bitflip");
        let mut wal_bytes = wal_orig_bytes;
        let tag_off = FILE_HEADER_SIZE + FRAME_HEADER_SIZE + 1;
        assert_eq!(wal_bytes[tag_off], u8::MAX);
        wal_bytes[tag_off] ^= 0x01;
        fs::write(wal_flip_dir.path().join("0.log"), &wal_bytes).unwrap();
        assert!(matches!(
            Database::verify(wal_flip_dir.path()),
            Err(Error::Corruption { .. })
        ));

        // Flip the 1-byte record tag inside the snapshot (`2.snap`) -> strict verify() rejects.
        let snap_flip_dir = TempDir::new("tagged-snap-bitflip");
        let mut snap_bytes = fs::read(&snap_src).unwrap();
        assert_eq!(snap_bytes[tag_off], u8::MAX);
        snap_bytes[tag_off] ^= 0x01;
        fs::write(snap_flip_dir.path().join("2.snap"), &snap_bytes).unwrap();
        assert!(matches!(
            Database::verify(snap_flip_dir.path()),
            Err(Error::Corruption { .. })
        ));
    }
}

#[test]
fn tagged_scans_callbacks_version_reuse_delete_rollback_and_snapshot_writer() {
    use std::collections::BTreeMap;

    let dir = TempDir::new("tagged-1b-lifecycle");
    let mut cfg = test_cfg();
    cfg.min_retained_lsn = Some(0);
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    let reader = db.reader();

    let collect_db = |db: &Database| {
        let mut m = BTreeMap::new();
        db.for_each_tagged(|k, t, v| {
            m.insert(k.to_vec(), (t, v.to_vec()));
        });
        m
    };
    let collect_reader = |r: &ramdb::Reader| {
        let mut m = BTreeMap::new();
        r.for_each_tagged(|k, t, v| {
            m.insert(k.to_vec(), (t, v.to_vec()));
        });
        m
    };
    let collect_view = |v: &ramdb::ReadView| {
        let mut m = BTreeMap::new();
        v.for_each_tagged(|k, t, val| {
            m.insert(k.to_vec(), (t, val.to_vec()));
        });
        m
    };
    let collect_ro = |ro: &ramdb::ReadOnlyDatabase| {
        let mut m = BTreeMap::new();
        ro.for_each_tagged(|k, t, v| {
            m.insert(k.to_vec(), (t, v.to_vec()));
        });
        m
    };

    // LSN 1: seed k1(tag=1), k2(tag=2), k3(tag=3). Also test same-epoch put -> remove
    // (immediate erase when no prior version exists) and `get_tagged_into` leaving `out` untouched.
    db.put_tagged(b"k1", 1, b"v1").unwrap();
    db.put_tagged(b"k2", 2, b"v2").unwrap();
    db.put_tagged(b"k3", 3, b"v3").unwrap();
    db.put_tagged(b"ephemeral", 9, b"tmp").unwrap();
    assert_eq!(db.get_tagged(b"ephemeral"), Some((9, b"tmp".to_vec())));
    db.remove(b"ephemeral").unwrap();
    assert_eq!(db.get_tagged(b"ephemeral"), None);
    let mut buf = b"sentinel".to_vec();
    assert_eq!(db.get_tagged_into(b"ephemeral", &mut buf), None);
    assert_eq!(
        buf, b"sentinel",
        "get_tagged_into must leave out untouched on None"
    );
    assert_eq!(db.get_tagged_with(b"ephemeral", |t, v| (t, v.len())), None);
    assert_eq!(db.sync().unwrap(), 1);

    let view1 = reader.snapshot();
    assert_eq!(view1.lsn(), 1);

    // LSN 2: partial update (k1 tag-only change, k2 untouched, k3 deleted).
    db.put_tagged(b"k1", 10, b"v1").unwrap();
    db.remove(b"k3").unwrap();
    // Uncommitted Database reads see updated k1 and deleted k3; Reader still sees LSN 1.
    assert_eq!(
        db.get_tagged_with(b"k1", |t, v| (t, v.to_vec())),
        Some((10, b"v1".to_vec()))
    );
    assert_eq!(db.get_tagged(b"k3"), None);
    assert_eq!(
        reader.get_tagged_with(b"k1", |t, v| (t, v.to_vec())),
        Some((1, b"v1".to_vec()))
    );
    assert_eq!(reader.get_tagged_into(b"k3", &mut buf), Some(3));
    assert_eq!(buf, b"v3");
    assert_eq!(db.sync().unwrap(), 2);

    let view2 = reader.snapshot();
    assert_eq!(view2.lsn(), 2);

    // Verify ReadView isolation on deleted key k3 across views.
    assert_eq!(view1.get_tagged_into(b"k3", &mut buf), Some(3));
    assert_eq!(buf, b"v3");
    buf = b"keep".to_vec();
    assert_eq!(view2.get_tagged_into(b"k3", &mut buf), None);
    assert_eq!(buf, b"keep");
    assert_eq!(view2.get_tagged_with(b"k3", |t, _| t), None);

    // LSN 3: reinsert k3 with a new tag (30), update k2 value (keeping tag 2), and exercise
    // same-epoch remove -> put_tagged on an already-committed key (k2).
    db.put_tagged(b"k3", 30, b"v3-reborn").unwrap();
    db.remove(b"k2").unwrap();
    assert_eq!(db.get_tagged(b"k2"), None);
    assert_eq!(reader.get_tagged(b"k2"), Some((2, b"v2".to_vec())));
    db.put_tagged(b"k2", 2, b"v2-updated").unwrap();
    assert_eq!(db.sync().unwrap(), 3);

    // LSN 4..=9: overwrite k1 across multiple epochs while pinning additional views at
    // LSN 5 and LSN 7 (with view1 still pinned at LSN 1) to build a multi-version tag chain.
    let mut mid_views = Vec::new();
    for lsn in 4u64..=9 {
        let tag = (lsn as u8) * 11;
        let val = format!("v1-epoch-{lsn}").into_bytes();
        db.put_tagged(b"k1", tag, &val).unwrap();
        assert_eq!(db.sync().unwrap(), lsn);
        if lsn == 5 || lsn == 7 {
            mid_views.push((lsn, tag, val, reader.snapshot()));
        }
        if lsn == 6 || lsn == 8 {
            let _ = db.collect_garbage();
        }
    }

    // Every pinned view sees its exact historical (tag, value) via all tagged read APIs.
    let expected1 = BTreeMap::from([
        (b"k1".to_vec(), (1u8, b"v1".to_vec())),
        (b"k2".to_vec(), (2u8, b"v2".to_vec())),
        (b"k3".to_vec(), (3u8, b"v3".to_vec())),
    ]);
    let expected2 = BTreeMap::from([
        (b"k1".to_vec(), (10u8, b"v1".to_vec())),
        (b"k2".to_vec(), (2u8, b"v2".to_vec())),
    ]);
    let expected9 = BTreeMap::from([
        (b"k1".to_vec(), (99u8, b"v1-epoch-9".to_vec())),
        (b"k2".to_vec(), (2u8, b"v2-updated".to_vec())),
        (b"k3".to_vec(), (30u8, b"v3-reborn".to_vec())),
    ]);

    assert_eq!(collect_view(&view1), expected1);
    assert_eq!(collect_view(&view2), expected2);
    assert_eq!(collect_db(&db), expected9);
    assert_eq!(collect_reader(&reader), expected9);
    for (lsn, tag, val, v) in &mid_views {
        assert_eq!(v.lsn(), *lsn);
        assert_eq!(v.get_tagged_into(b"k1", &mut buf), Some(*tag));
        assert_eq!(buf, *val);
        assert_eq!(
            v.get_tagged_with(b"k1", |t, slice| (t, slice.to_vec())),
            Some((*tag, val.clone()))
        );
    }

    // Offline backup round-trip using ReadView::for_each_tagged + SnapshotWriter::put_tagged.
    // Includes tag 0, non-zero tags, and empty value.
    db.put(b"plain", b"zero-tag").unwrap();
    db.put_tagged(b"empty", u8::MAX, b"").unwrap();
    assert_eq!(db.sync().unwrap(), 10);
    let view10 = reader.snapshot();
    let expected10 = collect_view(&view10);
    assert_eq!(
        expected10.get(b"plain".as_slice()),
        Some(&(0, b"zero-tag".to_vec()))
    );
    assert_eq!(
        expected10.get(b"empty".as_slice()),
        Some(&(u8::MAX, Vec::new()))
    );

    let backup_root = TempDir::new("tagged-snapshot-writer-backup");
    let backup_dir = backup_root.path().join("db");
    let mut writer = ramdb::SnapshotWriter::create(&backup_dir, view10.lsn(), &cfg).unwrap();
    let mut write_err = None;
    view10.for_each_tagged(|k, tag, v| {
        if write_err.is_none()
            && let Err(e) = writer.put_tagged(k, tag, v)
        {
            write_err = Some(e);
        }
    });
    assert!(
        write_err.is_none(),
        "SnapshotWriter::put_tagged failed: {write_err:?}"
    );
    let stats = writer.finish().unwrap();
    assert_eq!(stats.end_lsn, 10);
    assert_eq!(stats.items, expected10.len() as u64);

    assert_eq!(Database::verify(&backup_dir).unwrap(), 10);
    let ro_backup = Database::open_at_lsn(&backup_dir, 10, cfg.clone()).unwrap();
    assert_eq!(collect_ro(&ro_backup), expected10);
    assert_eq!(ro_backup.get_tagged_into(b"k3", &mut buf), Some(30));
    assert_eq!(buf, b"v3-reborn");
    assert_eq!(
        ro_backup.get_tagged_with(b"empty", |t, v| (t, v.len())),
        Some((u8::MAX, 0))
    );
    drop(ro_backup);

    let db_backup = Database::open(&backup_dir, cfg.clone()).unwrap();
    assert_eq!(collect_db(&db_backup), expected10);
    drop(db_backup);

    drop(view10);
    drop(mid_views);
    drop(view2);
    drop(view1);

    // Unpinned overwrite sequence with zero active ReadViews verifying committed Reader
    // isolation across consecutive tagged updates and GC sweeps. (Deterministic `can_reuse_prev`
    // and `free_versions` tag reuse is tested in `map::tests::version_reuse_and_free_versions_overwrite_stale_tags`.)
    let mut prev_tag = 99u8;
    let mut prev_val = b"v1-epoch-9".to_vec();
    for lsn in 11u64..=14 {
        let next_tag = (lsn as u8) * 13;
        let next_val = format!("v1-reuse-{lsn}").into_bytes();
        db.put_tagged(b"k1", next_tag, &next_val).unwrap();
        // Before sync, committed Reader still sees previous version (pushed into reused prev).
        assert_eq!(reader.get_tagged(b"k1"), Some((prev_tag, prev_val.clone())));
        assert_eq!(db.get_tagged(b"k1"), Some((next_tag, next_val.clone())));
        assert_eq!(db.sync().unwrap(), lsn);
        assert_eq!(reader.get_tagged(b"k1"), Some((next_tag, next_val.clone())));
        if lsn == 12 {
            let _ = db.collect_garbage();
        }
        prev_tag = next_tag;
        prev_val = next_val;
    }

    drop(reader);
    drop(db);

    // Historical open_at_lsn checks at LSN 1 and LSN 2, then open_truncate rollback to LSN 2.
    let ro1 = Database::open_at_lsn(dir.path(), 1, cfg.clone()).unwrap();
    assert_eq!(collect_ro(&ro1), expected1);
    drop(ro1);
    let ro2 = Database::open_at_lsn(dir.path(), 2, cfg.clone()).unwrap();
    assert_eq!(collect_ro(&ro2), expected2);
    drop(ro2);

    let db_trunc = Database::open_truncate(dir.path(), 2, cfg.clone()).unwrap();
    assert_eq!(db_trunc.stats().current_lsn, 2);
    assert_eq!(collect_db(&db_trunc), expected2);
    drop(db_trunc);

    let db_reopen = Database::open(dir.path(), cfg).unwrap();
    assert_eq!(db_reopen.stats().current_lsn, 2);
    assert_eq!(collect_db(&db_reopen), expected2);
}

#[test]
fn live_latest_reader_uncommitted_visibility_and_lifecycle() {
    use std::collections::BTreeMap;

    let dir = TempDir::new("live-latest-reader");
    let cfg = test_cfg();
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    let committed = db.reader();
    let live = db.latest_reader();

    // Commit baseline key.
    db.put_tagged(b"base", 1, b"v0").unwrap();
    assert_eq!(db.sync().unwrap(), 1);
    assert_eq!(committed.get_tagged(b"base"), Some((1, b"v0".to_vec())));
    assert_eq!(live.get_tagged(b"base"), Some((1, b"v0".to_vec())));

    // Uncommitted writes: visible on LatestReader, invisible on committed Reader.
    db.put_tagged(b"base", 2, b"v1-uncommitted").unwrap();
    db.put_tagged(b"new-key", 42, b"hello").unwrap();
    db.put_tagged(b"empty-val", 99, b"").unwrap();
    db.put_tagged(b"to-del", 7, b"bye").unwrap();
    db.remove(b"to-del").unwrap();

    assert_eq!(committed.get_tagged(b"base"), Some((1, b"v0".to_vec())));
    assert_eq!(committed.get_tagged(b"new-key"), None);
    assert_eq!(committed.get_tagged(b"empty-val"), None);

    assert_eq!(
        live.get(b"base").as_deref(),
        Some(b"v1-uncommitted".as_slice())
    );
    assert_eq!(live.get_tagged(b"new-key"), Some((42, b"hello".to_vec())));
    assert_eq!(live.get_tagged(b"empty-val"), Some((99, Vec::new())));
    assert_eq!(live.get(b"to-del"), None);
    assert_eq!(live.get_size(b"new-key"), Some(5));
    assert_eq!(live.get_size(b"empty-val"), Some(0));
    assert_eq!(live.get_size(b"missing"), None);

    let mut buf = b"sentinel".to_vec();
    assert!(!live.get_into(b"missing", &mut buf));
    assert_eq!(buf, b"sentinel");
    assert_eq!(live.get_tagged_into(b"missing", &mut buf), None);
    assert_eq!(buf, b"sentinel");
    assert!(live.get_into(b"new-key", &mut buf));
    assert_eq!(buf, b"hello");
    assert_eq!(live.get_tagged_into(b"empty-val", &mut buf), Some(99));
    assert!(buf.is_empty());

    assert_eq!(live.get_with(b"new-key", |v| v.len()), Some(5));
    assert_eq!(
        live.get_tagged_with(b"base", |t, v| (t, v.to_vec())),
        Some((2, b"v1-uncommitted".to_vec()))
    );

    // Parallel partitioned scan must match for_each / for_each_tagged exactly once per key.
    let mut seq_untagged = BTreeMap::new();
    live.for_each(|k, v| {
        assert!(seq_untagged.insert(k.to_vec(), v.to_vec()).is_none());
    });
    let mut seq_tagged = BTreeMap::new();
    live.for_each_tagged(|k, t, v| {
        assert!(seq_tagged.insert(k.to_vec(), (t, v.to_vec())).is_none());
    });
    assert_eq!(seq_untagged.len(), 3);
    assert_eq!(seq_tagged.len(), 3);

    let part_count = live.scan_partition_count();
    assert!(part_count > 0);
    let par_seen = std::sync::Mutex::new(BTreeMap::new());
    let num_threads = 4usize;
    thread::scope(|s| {
        for tid in 0..num_threads {
            let live_clone = live.clone();
            let par_seen = &par_seen;
            s.spawn(move || {
                let mut p = tid;
                while p < part_count {
                    live_clone.scan_partition_tagged(p, |k, t, v| {
                        let prev = par_seen.lock().unwrap().insert(k.to_vec(), (t, v.to_vec()));
                        assert!(prev.is_none(), "duplicate key visited across partitions");
                    });
                    p += num_threads;
                }
            });
        }
    });
    assert_eq!(par_seen.into_inner().unwrap(), seq_tagged);

    // Sync makes writes visible to committed Reader as well.
    assert_eq!(db.sync().unwrap(), 2);
    assert_eq!(
        committed.get_tagged(b"base"),
        Some((2, b"v1-uncommitted".to_vec()))
    );

    // Dropping Database while `live` survives must still release DirLock cleanly so reopen works.
    let surviving_live = live.clone();
    drop(committed);
    drop(live);
    drop(db);

    let db2 = Database::open(dir.path(), cfg).unwrap();
    assert_eq!(db2.stats().current_lsn, 2);
    assert_eq!(db2.get_tagged(b"new-key"), Some((42, b"hello".to_vec())));
    // Surviving handle still safely reads its detached map without UB or lock interference.
    assert_eq!(
        surviving_live.get_tagged(b"new-key"),
        Some((42, b"hello".to_vec()))
    );
}

#[test]
fn live_apply_partitions_ordering_parallelism_and_concurrency() {
    use ramdb::live::PartitionOp;

    let dir = TempDir::new("live-apply-partitions");
    let cfg = test_cfg();
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    let live = db.latest_reader();
    let committed = db.reader();

    // Empty inputs are valid no-ops.
    db.apply_partitions(&[]).unwrap();
    db.apply_partitions(&[&[], &[]]).unwrap();

    // Small batch (inline path): verifies same-key overwrite + remove ordering within partition.
    let small = [
        PartitionOp::Put {
            key: b"seq",
            tag: 1,
            value: b"first",
        },
        PartitionOp::Put {
            key: b"seq",
            tag: 2,
            value: b"second",
        },
        PartitionOp::Put {
            key: b"gone",
            tag: 3,
            value: b"temp",
        },
        PartitionOp::Remove { key: b"gone" },
    ];
    db.apply_partitions(&[&small]).unwrap();
    assert_eq!(live.get_tagged(b"seq"), Some((2, b"second".to_vec())));
    assert_eq!(live.get(b"gone"), None);
    assert_eq!(committed.get(b"seq"), None);

    // Parallel batch (>= 64 ops across 8 partitions): each partition writes chunk before head
    // (modeling chunked contract writes). Concurrent LatestReader threads verify that whenever a
    // head key is visible, its chunk key is already visible.
    let num_parts = 8usize;
    let items_per_part = 64usize;
    let mut owned_keys: Vec<Vec<Vec<u8>>> = Vec::with_capacity(num_parts);
    let mut owned_vals: Vec<Vec<Vec<u8>>> = Vec::with_capacity(num_parts);
    for p in 0..num_parts {
        let mut p_keys = Vec::with_capacity(items_per_part * 3);
        let mut p_vals = Vec::with_capacity(items_per_part * 3);
        for i in 0..items_per_part {
            p_keys.push(format!("p{p}-chunk-{i}").into_bytes());
            p_vals.push(format!("chunk-data-{p}-{i}").into_bytes());
            p_keys.push(format!("p{p}-head-{i}").into_bytes());
            p_vals.push(format!("head-meta-{p}-{i}").into_bytes());
            p_keys.push(format!("p{p}-tmp-{i}").into_bytes());
            p_vals.push(b"ephemeral".to_vec());
        }
        owned_keys.push(p_keys);
        owned_vals.push(p_vals);
    }

    let mut part_ops: Vec<Vec<PartitionOp<'_>>> = Vec::with_capacity(num_parts);
    for p in 0..num_parts {
        let mut ops = Vec::with_capacity(items_per_part * 4);
        for i in 0..items_per_part {
            let base = i * 3;
            // Write chunk BEFORE head within the same partition.
            ops.push(PartitionOp::Put {
                key: &owned_keys[p][base],
                tag: 10,
                value: &owned_vals[p][base],
            });
            ops.push(PartitionOp::Put {
                key: &owned_keys[p][base + 1],
                tag: 20,
                value: &owned_vals[p][base + 1],
            });
            // Write then remove ephemeral key in order.
            ops.push(PartitionOp::Put {
                key: &owned_keys[p][base + 2],
                tag: 30,
                value: &owned_vals[p][base + 2],
            });
            ops.push(PartitionOp::Remove {
                key: &owned_keys[p][base + 2],
            });
        }
        part_ops.push(ops);
    }
    // Interleave empty slices into the parallel batch to exercise empty-partition skipping.
    let mut part_slices: Vec<&[PartitionOp<'_>]> = Vec::with_capacity(part_ops.len() * 2 + 1);
    part_slices.push(&[]);
    for ops in &part_ops {
        part_slices.push(ops.as_slice());
        part_slices.push(&[]);
    }

    let start_barrier = std::sync::Barrier::new(3);
    let stop = std::sync::atomic::AtomicBool::new(false);
    let head_hits = std::sync::atomic::AtomicUsize::new(0);
    thread::scope(|s| {
        for reader_id in 0..2usize {
            let live = live.clone();
            let start_barrier = &start_barrier;
            let stop = &stop;
            let head_hits = &head_hits;
            s.spawn(move || {
                start_barrier.wait();
                loop {
                    let stopping = stop.load(Ordering::Acquire);
                    for p in (reader_id..num_parts).step_by(2) {
                        for i in 0..items_per_part {
                            let head_k = format!("p{p}-head-{i}");
                            if live.get_tagged(head_k.as_bytes()).is_some() {
                                let chunk_k = format!("p{p}-chunk-{i}");
                                let chunk = live.get_tagged(chunk_k.as_bytes());
                                assert_eq!(
                                    chunk,
                                    Some((10, format!("chunk-data-{p}-{i}").into_bytes())),
                                    "head visible before its preceding chunk in same partition!"
                                );
                                head_hits.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                    if stopping {
                        break;
                    }
                }
            });
        }

        start_barrier.wait();
        db.apply_partitions(&part_slices).unwrap();
        stop.store(true, Ordering::Release);
    });
    assert!(
        head_hits.load(Ordering::Relaxed) >= num_parts * items_per_part,
        "expected concurrent + final scans to verify every head->chunk pair"
    );

    // Committed Reader still sees nothing until sync().
    assert_eq!(committed.get(b"p0-head-0"), None);

    assert_eq!(db.sync().unwrap(), 1);
    assert_eq!(committed.get_tagged(b"seq"), Some((2, b"second".to_vec())));
    assert_eq!(committed.get(b"p0-tmp-0"), None);

    drop(committed);
    drop(live);
    drop(db);

    // Reopen and verify full durability and ordering on disk.
    let db_reopen = Database::open(dir.path(), cfg).unwrap();
    assert_eq!(db_reopen.stats().current_lsn, 1);
    assert_eq!(db_reopen.get_tagged(b"seq"), Some((2, b"second".to_vec())));
    assert_eq!(db_reopen.get(b"gone"), None);
    for p in 0..num_parts {
        for i in 0..items_per_part {
            assert_eq!(
                db_reopen.get_tagged(format!("p{p}-chunk-{i}").as_bytes()),
                Some((10, format!("chunk-data-{p}-{i}").into_bytes()))
            );
            assert_eq!(
                db_reopen.get_tagged(format!("p{p}-head-{i}").as_bytes()),
                Some((20, format!("head-meta-{p}-{i}").into_bytes()))
            );
            assert_eq!(db_reopen.get(format!("p{p}-tmp-{i}").as_bytes()), None);
        }
    }
}

#[test]
fn live_apply_partitions_poison_semantics() {
    use ramdb::live::PartitionOp;

    let mut cfg = test_cfg();
    cfg.max_item_bytes = 128;
    let oversized = vec![b'x'; 200];

    // Case A: Op #0 TooBig on a clean epoch does NOT poison.
    {
        let dir = TempDir::new("live-apply-clean-toobig");
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        db.put_tagged(b"init", 1, b"ok").unwrap();
        assert_eq!(db.sync().unwrap(), 1);

        let bad = [PartitionOp::Put {
            key: b"too-big",
            tag: 2,
            value: &oversized,
        }];
        assert!(matches!(
            db.apply_partitions(&[&bad]),
            Err(Error::TooBig { .. })
        ));
        // DB remains usable and healthy.
        db.put_tagged(b"after", 3, b"still-good").unwrap();
        assert_eq!(db.sync().unwrap(), 2);
    }

    // Case B: Op #0 TooBig AFTER an earlier valid put() in the same epoch does NOT poison.
    {
        let dir = TempDir::new("live-apply-prior-put-toobig");
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        db.put_tagged(b"prior", 5, b"keep-me").unwrap();

        let bad = [PartitionOp::Put {
            key: b"too-big",
            tag: 2,
            value: &oversized,
        }];
        assert!(matches!(
            db.apply_partitions(&[&bad]),
            Err(Error::TooBig { .. })
        ));
        assert_eq!(db.sync().unwrap(), 1);
        assert_eq!(db.get_tagged(b"prior"), Some((5, b"keep-me".to_vec())));
    }

    // Case C: Inline mid-batch TooBig is caught up front without applying or poisoning.
    {
        let dir = TempDir::new("live-apply-inline-prevalidate");
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        let committed = db.reader();
        let live = db.latest_reader();
        db.put_tagged(b"base", 1, b"v0").unwrap();
        assert_eq!(db.sync().unwrap(), 1);

        let partial = [
            PartitionOp::Put {
                key: b"partial",
                tag: 9,
                value: b"never-applied",
            },
            PartitionOp::Put {
                key: b"boom",
                tag: 9,
                value: &oversized,
            },
        ];
        assert!(matches!(
            db.apply_partitions(&[&partial]),
            Err(Error::TooBig { .. })
        ));

        // No mutation entered the map or WAL, and the Database stays healthy.
        assert_eq!(committed.get(b"partial"), None);
        assert_eq!(live.get(b"partial"), None);
        assert_eq!(db.get(b"partial"), None);
        db.put_tagged(b"after", 2, b"ok").unwrap();
        assert_eq!(db.sync().unwrap(), 2);
        assert_eq!(committed.get_tagged(b"after"), Some((2, b"ok".to_vec())));
    }

    // Case D: Parallel-sized batch with a mid-batch TooBig is caught up front without applying
    // any partition or poisoning the Database.
    {
        let dir = TempDir::new("live-apply-parallel-prevalidate");
        let mut wa_cfg = cfg.clone();
        wa_cfg.wal_write_ahead_bytes = 256;
        let mut db = Database::open(dir.path(), wa_cfg.clone()).unwrap();
        db.put_tagged(b"base", 1, b"v0").unwrap();
        assert_eq!(db.sync().unwrap(), 1);

        let num_parts = 4usize;
        let ops_per_part = 32usize; // 128 total ops -> parallel path
        let mut keys: Vec<Vec<Vec<u8>>> = Vec::with_capacity(num_parts);
        for p in 0..num_parts {
            keys.push(
                (0..ops_per_part)
                    .map(|i| format!("par-{p}-{i}").into_bytes())
                    .collect(),
            );
        }
        let mut part_ops: Vec<Vec<PartitionOp<'_>>> = Vec::with_capacity(num_parts);
        for (p, part_keys) in keys.iter().enumerate() {
            let mut ops = Vec::with_capacity(ops_per_part);
            for (i, key) in part_keys.iter().enumerate() {
                let val: &[u8] = if p == 3 && i == 16 { &oversized } else { b"ok" };
                ops.push(PartitionOp::Put {
                    key,
                    tag: 4,
                    value: val,
                });
            }
            part_ops.push(ops);
        }
        let slices: Vec<&[PartitionOp<'_>]> = part_ops.iter().map(|v| v.as_slice()).collect();

        assert!(matches!(
            db.apply_partitions(&slices),
            Err(Error::TooBig { .. })
        ));
        assert_eq!(db.get(b"par-0-0"), None);
        assert_eq!(db.get(b"par-3-0"), None);
        assert_eq!(db.sync().unwrap(), 2);
        drop(db);

        let db2 = Database::open(dir.path(), wa_cfg).unwrap();
        assert_eq!(db2.stats().current_lsn, 2);
        assert_eq!(db2.get_tagged(b"base"), Some((1, b"v0".to_vec())));
        assert_eq!(db2.get(b"par-3-0"), None);
    }

    // Case E: Forgotten dirty Epoch is reaped by apply_partitions(&[]) -> Err(Error::Poisoned).
    {
        let dir = TempDir::new("live-apply-reaps-forgotten-epoch");
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        let epoch = db.begin_epoch();
        epoch.put(b"leaked", b"v").unwrap();
        std::mem::forget(epoch);
        assert!(matches!(db.apply_partitions(&[]), Err(Error::Poisoned)));
    }

    // Case F: Invalid ops anywhere in partitions are rejected up front without applying or poisoning.
    {
        let dir = TempDir::new("live-apply-empty-key");
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        let bad_first = [PartitionOp::Remove { key: b"" }];
        assert!(matches!(
            db.apply_partitions(&[&bad_first]),
            Err(Error::InvalidArgument(_))
        ));
        assert_eq!(db.sync().unwrap(), 1);

        let bad_second = [
            PartitionOp::Put {
                key: b"good",
                tag: 1,
                value: b"v",
            },
            PartitionOp::Put {
                key: b"",
                tag: 1,
                value: b"v",
            },
        ];
        assert!(matches!(
            db.apply_partitions(&[&bad_second]),
            Err(Error::InvalidArgument(_))
        ));
        assert_eq!(db.get(b"good"), None);
        assert_eq!(db.sync().unwrap(), 2);

        let oversized = vec![0xAAu8; cfg.max_item_bytes + 1];
        let bad_too_big = [
            PartitionOp::Put {
                key: b"good2",
                tag: 1,
                value: b"v",
            },
            PartitionOp::Put {
                key: b"big",
                tag: 1,
                value: &oversized,
            },
        ];
        assert!(matches!(
            db.apply_partitions(&[&bad_too_big]),
            Err(Error::TooBig { .. })
        ));
        assert_eq!(db.get(b"good2"), None);
        assert_eq!(db.sync().unwrap(), 3);
    }
}

#[test]
#[should_panic(expected = "out of bounds")]
fn live_latest_reader_scan_partition_out_of_bounds_panics() {
    let dir = TempDir::new("live-scan-oob");
    let db = Database::open(dir.path(), test_cfg()).unwrap();
    let live = db.latest_reader();
    let count = live.scan_partition_count();
    live.scan_partition_tagged(count, |_, _, _| {});
}

#[test]
fn live_apply_parallel_drives_external_threads_and_poisons_on_partial_error() {
    let dir = TempDir::new("live-apply-parallel");
    let mut cfg = test_cfg();
    cfg.max_item_bytes = 128;
    cfg.wal_write_ahead_bytes = 256;
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    let live = db.latest_reader();
    let committed = db.reader();

    // Seed a key to delete inside apply_parallel.
    db.put(b"to-remove", b"bye").unwrap();
    assert_eq!(db.sync().unwrap(), 1);

    // Empty closure returns arbitrary R cleanly.
    let val = db.apply_parallel(|_| Ok(42usize)).unwrap();
    assert_eq!(val, 42);

    // Multi-threaded external scope writes directly via &ParallelWriter (put, put_tagged, remove).
    db.apply_parallel(|pw| {
        thread::scope(|s| {
            for t in 0..4usize {
                s.spawn(move || {
                    for i in 0..32usize {
                        let k = format!("ext-{t}-{i}");
                        let v = format!("val-{t}-{i}");
                        if t == 0 {
                            pw.put(k.as_bytes(), v.as_bytes()).unwrap();
                        } else {
                            pw.put_tagged(k.as_bytes(), (t as u8) + 1, v.as_bytes())
                                .unwrap();
                        }
                    }
                });
            }
            s.spawn(move || {
                pw.remove(b"to-remove").unwrap();
            });
        });
        Ok(())
    })
    .unwrap();

    // Uncommitted writes are visible to LatestReader, hidden from committed Reader.
    assert_eq!(live.get_tagged(b"ext-0-0"), Some((0, b"val-0-0".to_vec())));
    assert_eq!(
        live.get_tagged(b"ext-2-15"),
        Some((3, b"val-2-15".to_vec()))
    );
    assert_eq!(live.get(b"to-remove"), None);
    assert_eq!(committed.get(b"ext-0-0"), None);
    assert_eq!(committed.get(b"ext-2-15"), None);
    assert_eq!(
        committed.get(b"to-remove").as_deref(),
        Some(b"bye".as_slice())
    );

    assert_eq!(db.sync().unwrap(), 2);
    assert_eq!(committed.get(b"to-remove"), None);

    // Pre-mutation error after a prior uncommitted db.put() does NOT poison and preserves prior write.
    db.put(b"still-healthy", b"yes").unwrap();
    assert!(matches!(
        db.apply_parallel(|_| Err::<(), _>(Error::invalid("pre-mutation abort"))),
        Err(Error::InvalidArgument(_))
    ));
    assert_eq!(db.sync().unwrap(), 3);

    // Multi-threaded error propagation where one worker hits TooBig while peers succeed poisons DB.
    let err = db.apply_parallel(|pw| {
        let first_err = std::sync::Mutex::new(None);
        thread::scope(|s| {
            s.spawn(|| {
                for i in 0..32usize {
                    let k = format!("partial-peer-{i}");
                    let _ = pw.put_tagged(k.as_bytes(), 5, b"must-not-commit");
                }
            });
            s.spawn(|| {
                let huge = vec![0x5Au8; 256];
                if let Err(e) = pw.put_tagged(b"too-big", 5, &huge) {
                    *first_err.lock().unwrap() = Some(e);
                }
            });
        });
        if let Some(e) = first_err.into_inner().unwrap() {
            return Err(e);
        }
        Ok(())
    });
    assert!(matches!(err, Err(Error::TooBig { .. })));
    assert!(matches!(db.sync(), Err(Error::Poisoned)));

    // Calling apply_parallel on an already-poisoned DB returns Poisoned without running closure.
    let mut ran = false;
    assert!(matches!(
        db.apply_parallel(|_| {
            ran = true;
            Ok(())
        }),
        Err(Error::Poisoned)
    ));
    assert!(!ran);
    assert_eq!(committed.get(b"partial-peer-0"), None);

    drop(committed);
    drop(live);
    drop(db);

    let db2 = Database::open(dir.path(), cfg).unwrap();
    assert_eq!(db2.stats().current_lsn, 3);
    for t in 0..4usize {
        for i in 0..32usize {
            let k = format!("ext-{t}-{i}");
            let v = format!("val-{t}-{i}");
            let expected_tag = if t == 0 { 0 } else { (t as u8) + 1 };
            assert_eq!(
                db2.get_tagged(k.as_bytes()),
                Some((expected_tag, v.into_bytes()))
            );
        }
    }
    assert_eq!(db2.get(b"to-remove"), None);
    assert_eq!(
        db2.get(b"still-healthy").as_deref(),
        Some(b"yes".as_slice())
    );
    for i in 0..32usize {
        assert_eq!(db2.get(format!("partial-peer-{i}").as_bytes()), None);
    }
}

#[test]
fn live_apply_parallel_unwind_and_forgotten_epoch_poison_semantics() {
    let dir = TempDir::new("live-apply-parallel-unwind");
    let cfg = test_cfg();
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();

    // Panic BEFORE any mutation inside apply_parallel (even with a prior uncommitted db.put)
    // must NOT poison the database, and the prior write must still commit cleanly.
    db.put(b"prior", b"ok").unwrap();
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = db.apply_parallel(|_| -> Result<(), Error> {
            panic!("pre-mutation panic");
        });
    }));
    assert!(res.is_err());
    assert_eq!(db.sync().unwrap(), 1);

    // Panic AFTER a mutation inside a scoped worker thread must poison the database and discard
    // partial writes on reopen.
    let committed = db.reader();
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = db.apply_parallel(|pw| -> Result<(), Error> {
            thread::scope(|s| {
                s.spawn(|| {
                    pw.put(b"unwound-write", b"partial").unwrap();
                });
                s.spawn(|| {
                    pw.put(b"unwound-other", b"partial").unwrap();
                    panic!("worker panic after mutation");
                });
            });
            Ok(())
        });
    }));
    assert!(res.is_err());
    assert!(matches!(db.sync(), Err(Error::Poisoned)));
    assert_eq!(committed.get(b"unwound-write"), None);
    drop(committed);
    drop(db);

    let mut db2 = Database::open(dir.path(), cfg.clone()).unwrap();
    assert_eq!(db2.stats().current_lsn, 1);
    assert_eq!(db2.get(b"prior").as_deref(), Some(b"ok".as_slice()));
    assert_eq!(db2.get(b"unwound-write"), None);
    assert_eq!(db2.get(b"unwound-other"), None);

    // Forgotten dirty Epoch must also cause apply_parallel to fail with Poisoned without running f.
    let epoch = db2.begin_epoch();
    epoch.put(b"forgotten", b"dirty").unwrap();
    std::mem::forget(epoch);

    let mut ran = false;
    assert!(matches!(
        db2.apply_parallel(|_| {
            ran = true;
            Ok(())
        }),
        Err(Error::Poisoned)
    ));
    assert!(!ran);
}

#[test]
fn live_apply_parallel_concurrent_same_key_matches_wal_replay() {
    let dir = TempDir::new("live-apply-parallel-same-key");
    let cfg = test_cfg();
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();

    // Multiple threads concurrently put/put_tagged/remove the same hot keys.
    // Final winners are nondeterministic, but in-memory state and WAL replay must agree.
    db.apply_parallel(|pw| {
        thread::scope(|s| {
            for t in 0..8usize {
                s.spawn(move || {
                    for round in 0..64usize {
                        for k_idx in 0..4usize {
                            let k = format!("hot-{k_idx}");
                            match (t + round) % 3 {
                                0 => {
                                    let v = format!("t{t}-r{round}");
                                    pw.put(k.as_bytes(), v.as_bytes()).unwrap();
                                }
                                1 => {
                                    let v = format!("tag-t{t}-r{round}");
                                    pw.put_tagged(k.as_bytes(), (t as u8) + 1, v.as_bytes())
                                        .unwrap();
                                }
                                _ => {
                                    pw.remove(k.as_bytes()).unwrap();
                                }
                            }
                        }
                    }
                });
            }
        });
        Ok(())
    })
    .unwrap();
    assert_eq!(db.sync().unwrap(), 1);

    let mut mem_state = std::collections::BTreeMap::new();
    for k_idx in 0..4usize {
        let k = format!("hot-{k_idx}").into_bytes();
        mem_state.insert(k.clone(), db.get_tagged(&k));
    }
    drop(db);

    let db2 = Database::open(dir.path(), cfg).unwrap();
    assert_eq!(db2.stats().current_lsn, 1);
    for (k, expected) in mem_state {
        assert_eq!(db2.get_tagged(&k), expected);
    }
}

#[test]
fn latest_reader_is_instance_bound_across_poison_and_reopen() {
    let dir = TempDir::new("latest-reader-detached");
    let cfg = test_cfg();
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    db.put(b"committed", b"v1").unwrap();
    assert_eq!(db.sync().unwrap(), 1);

    let old_latest = db.latest_reader();
    let committed = db.reader();

    // Poison db via a failing apply_parallel after writing an uncommitted key.
    let err = db.apply_parallel(|pw| {
        pw.put(b"partial", b"uncommitted")?;
        Err::<(), _>(Error::invalid("abort after partial write"))
    });
    assert!(matches!(err, Err(Error::InvalidArgument(_))));
    assert!(matches!(db.sync(), Err(Error::Poisoned)));

    // Committed readers never see the partial write; old_latest observes the poisoned instance.
    assert_eq!(committed.get(b"partial"), None);
    assert_eq!(
        old_latest.get(b"partial").as_deref(),
        Some(b"uncommitted".as_slice())
    );

    // Dropping db releases LOCK even while old_latest is still alive, and reopening creates a
    // clean fresh map. old_latest stays bound to the old map until dropped; callers must replace
    // it with a handle from the reopened Database.
    drop(db);
    let db2 = Database::open(dir.path(), cfg).unwrap();
    let new_latest = db2.latest_reader();
    assert_eq!(
        old_latest.get(b"partial").as_deref(),
        Some(b"uncommitted".as_slice())
    );
    assert_eq!(new_latest.get(b"partial"), None);
    assert_eq!(
        new_latest.get(b"committed").as_deref(),
        Some(b"v1".as_slice())
    );
    drop(old_latest);
    drop(committed);
}

#[test]
fn forged_commit_frame_in_value_does_not_block_torn_tail_recovery() {
    // Regression test: an untrusted value embeds valid-looking 32-byte Commit frames
    // (for salt 0 and several guessed salts, with lsn = u64::MAX and lsn = 2). When the
    // final epoch lacks a commit, even with a torn header or payload, open() and
    // verify_recoverable() MUST truncate cleanly instead of misclassifying the forged
    // payload bytes as a later committed epoch.
    let mut forged_val = Vec::new();
    for guessed_salt in [0u64, 1, 0xDEAD_BEEF_CAFE_BABE] {
        for forged_lsn in [2u64, 3, u64::MAX] {
            forged_val.extend_from_slice(
                &CommitPayload {
                    lsn: forged_lsn,
                    chunk_count: 0,
                    chunks_crc: 0,
                }
                .encode_frame(guessed_salt),
            );
        }
    }

    for expected_reason in [
        TornTailReason::CorruptZeroHeaderTail,
        TornTailReason::CorruptFrameHeader,
        TornTailReason::UncommittedDataChunk,
        TornTailReason::TruncatedDataChunkPayload,
    ] {
        let dir = TempDir::new("forged-commit");
        let cfg = test_cfg();
        let lsn1_len;
        {
            let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
            db.put(b"safe", b"v1").unwrap();
            assert_eq!(db.sync().unwrap(), 1);
            lsn1_len = fs::metadata(dir.path().join("0.log")).unwrap().len() as usize;

            // Write epoch 1 containing the forged Commit frames inside the value.
            db.put(b"attacker", &forged_val).unwrap();
            assert_eq!(db.sync().unwrap(), 2);
        }

        // Drop the real commit, keeping the forged frames in the tail.
        let log = dir.path().join("0.log");
        let mut raw = fs::read(&log).unwrap();
        raw.truncate(raw.len() - FRAME_HEADER_SIZE - 16);
        match expected_reason {
            TornTailReason::CorruptZeroHeaderTail => {
                raw[lsn1_len..lsn1_len + FRAME_HEADER_SIZE].fill(0)
            }
            TornTailReason::CorruptFrameHeader => raw[lsn1_len] ^= 0xFF,
            TornTailReason::UncommittedDataChunk => {}
            TornTailReason::TruncatedDataChunkPayload => {
                raw.pop();
            }
            _ => unreachable!(),
        }
        fs::write(&log, &raw).unwrap();
        let expected_torn = (raw.len() - lsn1_len) as u64;

        let rep = Database::verify_recoverable(dir.path(), &cfg).unwrap();
        assert_eq!(
            rep,
            VerifyReport {
                loaded_lsn: 1,
                torn_tail_bytes: expected_torn,
                torn_tail_reason: Some(expected_reason),
            }
        );

        let db = Database::open(dir.path(), cfg.clone()).unwrap();
        assert_eq!(db.stats().current_lsn, 1);
        assert_eq!(db.stats().torn_tail_bytes_truncated, expected_torn);
        assert_eq!(db.stats().torn_tail_reason, Some(expected_reason));
        assert_eq!(db.get(b"safe").as_deref(), Some(b"v1".as_slice()));
        assert_eq!(db.get(b"attacker"), None);
    }
}

#[test]
fn interior_corruption_reports_recoverable_lsn_matching_open_truncate() {
    let dir = TempDir::new("interior-corrupt-recoverable-lsn");
    let cfg = test_cfg();
    let lsn1_len;
    let lsn2_len;
    {
        let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
        db.put(b"k1", b"v1").unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        lsn1_len = fs::metadata(dir.path().join("0.log")).unwrap().len() as usize;

        db.put(b"k2", b"v2").unwrap();
        assert_eq!(db.sync().unwrap(), 2);
        lsn2_len = fs::metadata(dir.path().join("0.log")).unwrap().len() as usize;

        db.put(b"k3", b"v3").unwrap();
        assert_eq!(db.sync().unwrap(), 3);
    }

    // Zero epoch 1's DataChunk header while real salted Commit(2) follows -> interior corruption!
    let log = dir.path().join("0.log");
    let mut raw = fs::read(&log).unwrap();
    assert!(lsn2_len > lsn1_len + FRAME_HEADER_SIZE);
    raw[lsn1_len..lsn1_len + FRAME_HEADER_SIZE].fill(0);
    fs::write(&log, &raw).unwrap();

    let err_verify = Database::verify_recoverable(dir.path(), &cfg).unwrap_err();
    assert_eq!(
        err_verify.recoverable_lsn(),
        Some(1),
        "expected recoverable_lsn=Some(1), got {err_verify:?}"
    );
    assert!(
        err_verify.to_string().contains("up to LSN 1"),
        "expected Display to mention LSN 1: {err_verify}"
    );

    let err_open = Database::open(dir.path(), cfg.clone())
        .err()
        .expect("interior corruption must fail open");
    assert_eq!(err_open.recoverable_lsn(), Some(1));

    // Recover using the reported LSN with open_truncate().
    let target = err_verify.recoverable_lsn().unwrap();
    let db = Database::open_truncate(dir.path(), target, cfg).unwrap();
    assert_eq!(db.stats().current_lsn, 1);
    assert_eq!(db.get(b"k1").as_deref(), Some(b"v1".as_slice()));
    assert_eq!(db.get(b"k2"), None);
    assert_eq!(db.get(b"k3"), None);
}

#[test]
fn unsupported_format_version_returns_distinct_error() {
    let cfg = test_cfg();

    // 1. Short 24-byte v1 WAL header (exact old v1 header length < v2 FILE_HEADER_SIZE).
    {
        let dir = TempDir::new("v1-short-wal");
        let mut v1_hdr = [0u8; 24];
        v1_hdr[0..8].copy_from_slice(b"RAMDB\0\x01\0");
        v1_hdr[8] = FileKind::Wal as u8;
        fs::write(dir.path().join("0.log"), v1_hdr).unwrap();

        assert!(matches!(
            Database::open(dir.path(), cfg.clone()),
            Err(Error::UnsupportedVersion { found: 1 })
        ));
        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::UnsupportedVersion { found: 1 })
        ));
        assert!(matches!(
            Database::verify_recoverable(dir.path(), &cfg),
            Err(Error::UnsupportedVersion { found: 1 })
        ));
    }

    // 2. Full-length WAL and Snapshot files carrying an unknown future version (v99).
    {
        let dir = TempDir::new("v99-wal");
        let mut hdr = FileHeader {
            kind: FileKind::Wal,
            begin_lsn: 0,
            file_salt: 42,
        }
        .encode();
        hdr[6..8].copy_from_slice(&99u16.to_le_bytes());
        fs::write(dir.path().join("0.log"), hdr).unwrap();

        assert!(matches!(
            Database::open(dir.path(), cfg.clone()),
            Err(Error::UnsupportedVersion { found: 99 })
        ));
    }
    {
        let dir = TempDir::new("v99-snap");
        let mut hdr = FileHeader {
            kind: FileKind::Snapshot,
            begin_lsn: 0,
            file_salt: 42,
        }
        .encode();
        hdr[6..8].copy_from_slice(&99u16.to_le_bytes());
        fs::write(dir.path().join("1.snap"), hdr).unwrap();

        assert!(matches!(
            Database::open(dir.path(), cfg.clone()),
            Err(Error::UnsupportedVersion { found: 99 })
        ));
        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::UnsupportedVersion { found: 99 })
        ));
    }

    // 3. Short 24-byte v1 snapshot header must also return UnsupportedVersion { found: 1 }.
    {
        let dir = TempDir::new("v1-short-snap");
        let mut v1_hdr = [0u8; 24];
        v1_hdr[0..8].copy_from_slice(b"RAMDB\0\x01\0");
        v1_hdr[8] = FileKind::Snapshot as u8;
        fs::write(dir.path().join("1.snap"), v1_hdr).unwrap();

        assert!(matches!(
            Database::open(dir.path(), cfg.clone()),
            Err(Error::UnsupportedVersion { found: 1 })
        ));
        assert!(matches!(
            Database::verify(dir.path()),
            Err(Error::UnsupportedVersion { found: 1 })
        ));
    }
}

#[test]
fn recoverable_lsn_handles_mid_wave_corruption_and_below_oldest_floor() {
    // 1. Mid-wave payload CRC corruption in commit 1 (commits 0..3 buffered in one wave):
    //    both verify() and open() must report recoverable_lsn == Some(1) (the exact failing
    //    commit boundary, NOT 3), and open_truncate(1) must recover commit 0 cleanly.
    {
        let dir = TempDir::new("mid-wave-recoverable-lsn");
        let cfg = test_cfg();
        let lsn1_len;
        let lsn2_len;
        {
            let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
            db.put(b"k0", b"val-zero").unwrap();
            assert_eq!(db.sync().unwrap(), 1);
            lsn1_len = fs::metadata(dir.path().join("0.log")).unwrap().len() as usize;

            db.put(b"k1", b"val-one-payload").unwrap();
            assert_eq!(db.sync().unwrap(), 2);
            lsn2_len = fs::metadata(dir.path().join("0.log")).unwrap().len() as usize;

            db.put(b"k2", b"val-two").unwrap();
            assert_eq!(db.sync().unwrap(), 3);
        }

        // Flip a byte inside commit 1's DataChunk payload (valid FrameHeader + valid Commit(1)
        // + valid Commit(2) after it). Strict verify() hits this in process_wave; open() hits
        // it in verify_recovery_wave -> contains_valid_commit_after(Commit(2)).
        let log = dir.path().join("0.log");
        let mut raw = fs::read(&log).unwrap();
        let payload_byte = lsn1_len + FRAME_HEADER_SIZE + 8;
        assert!(payload_byte < lsn2_len);
        raw[payload_byte] ^= 0x55;
        fs::write(&log, &raw).unwrap();

        let err_verify = Database::verify(dir.path()).unwrap_err();
        assert_eq!(err_verify.recoverable_lsn(), Some(1));
        let err_vr = Database::verify_recoverable(dir.path(), &cfg).unwrap_err();
        assert_eq!(err_vr.recoverable_lsn(), Some(1));
        let err_open = Database::open(dir.path(), cfg.clone())
            .err()
            .expect("mid-wave corruption must fail open");
        assert_eq!(err_open.recoverable_lsn(), Some(1));

        let db = Database::open_truncate(dir.path(), 1, cfg).unwrap();
        assert_eq!(db.stats().current_lsn, 1);
        assert_eq!(db.get(b"k0").as_deref(), Some(b"val-zero".as_slice()));
        assert_eq!(db.get(b"k1"), None);
        assert_eq!(db.get(b"k2"), None);
    }

    // 2. Corruption below oldest_recoverable_lsn (e.g. straddling WAL corrupted below the sole
    //    surviving snapshot, with no 0.log) must report recoverable_lsn == None because
    //    open_truncate cannot roll back below oldest_recoverable_lsn.
    {
        let dir2 = TempDir::new("straddling-below-snap-corrupt");
        let mut cfg2 = test_cfg();
        cfg2.wal_file_threshold = 1 << 20;
        {
            let mut db = Database::open(dir2.path(), cfg2.clone()).unwrap();
            db.put(b"k0", b"v0").unwrap();
            assert_eq!(db.sync().unwrap(), 1);
            db.put(b"k1", b"v1").unwrap();
            assert_eq!(db.sync().unwrap(), 2);
            db.put(b"k2", b"v2").unwrap();
            let (lsn3, snap) = db.sync_and_snapshot().unwrap();
            assert_eq!(lsn3, 3);
            snap.wait().unwrap();
        }
        // Remove 0.log and place a corrupt 1.log (straddling 3.snap, with no 0.log ->
        // oldest_recoverable_lsn == 3).
        fs::remove_file(dir2.path().join("0.log")).unwrap();
        let mut bad_hdr = FileHeader {
            kind: FileKind::Wal,
            begin_lsn: 1,
            file_salt: 77,
        }
        .encode();
        bad_hdr[FILE_HEADER_SIZE - 1] ^= 0xFF; // corrupt header CRC
        fs::write(dir2.path().join("1.log"), bad_hdr).unwrap();

        let err_vr = Database::verify_recoverable(dir2.path(), &cfg2).unwrap_err();
        assert_eq!(
            err_vr.recoverable_lsn(),
            None,
            "corruption below oldest_recoverable_lsn must not claim a recoverable LSN: {err_vr:?}"
        );
        let err_open = Database::open(dir2.path(), cfg2)
            .err()
            .expect("corrupt straddling WAL must fail open");
        assert_eq!(err_open.recoverable_lsn(), None);
    }

    // 3. When open() skips an older superseded WAL behind a snapshot (`first_wal_idx > 0`),
    //    open() must NOT claim a `recoverable_lsn` without having verified the skipped WAL
    //    (because `open_truncate` / `discard_from` validates all kept WALs from 0.log onward).
    //    `verify_recoverable()` checks all retained WALs and detects the corrupt `0.log`.
    {
        let dir3 = TempDir::new("skipped-older-wal-no-unverified-hint");
        let mut cfg3 = test_cfg();
        cfg3.wal_file_threshold = 64;
        cfg3.min_retained_lsn = Some(0);
        let lsn3_len;
        {
            let mut db = Database::open(dir3.path(), cfg3.clone()).unwrap();
            db.put(b"k0", &[b'0'; 64]).unwrap();
            assert_eq!(db.sync().unwrap(), 1); // 0.log -> rolls to 1.log
            db.put(b"k1", &[b'1'; 64]).unwrap();
            let (lsn2, snap) = db.sync_and_snapshot().unwrap();
            assert_eq!(lsn2, 2); // 1.log -> rolls to 2.log, 2.snap written
            snap.wait().unwrap();
            // Switch to large threshold so commits 2, 3, 4 all land in 2.log.
        }
        cfg3.wal_file_threshold = 1 << 20;
        {
            let mut db = Database::open(dir3.path(), cfg3.clone()).unwrap();
            db.put(b"k2", b"v2").unwrap();
            assert_eq!(db.sync().unwrap(), 3);
            lsn3_len = fs::metadata(dir3.path().join("2.log")).unwrap().len() as usize;
            db.put(b"k3", b"v3").unwrap();
            assert_eq!(db.sync().unwrap(), 4);
            db.put(b"k4", b"v4").unwrap();
            assert_eq!(db.sync().unwrap(), 5);
        }

        // Corrupt 0.log (behind 2.snap) AND inject interior corruption in 2.log at LSN 3
        // (with valid commit 4 following).
        let mut raw0 = fs::read(dir3.path().join("0.log")).unwrap();
        raw0[FILE_HEADER_SIZE - 1] ^= 0xFF;
        fs::write(dir3.path().join("0.log"), &raw0).unwrap();

        let log2 = dir3.path().join("2.log");
        let mut raw2 = fs::read(&log2).unwrap();
        raw2[lsn3_len..lsn3_len + FRAME_HEADER_SIZE].fill(0);
        fs::write(&log2, &raw2).unwrap();

        // open() skips 0.log (`first_wal_idx > 0`), so it must not attach an unverified hint.
        let err_open = Database::open(dir3.path(), cfg3.clone())
            .err()
            .expect("interior corruption in 2.log must fail open");
        assert_eq!(err_open.recoverable_lsn(), None);

        // verify_recoverable() scans from 0.log and reports LSN 0 (before corrupt 0.log),
        // and open_truncate() must accept that hint cleanly.
        let err_vr = Database::verify_recoverable(dir3.path(), &cfg3).unwrap_err();
        let target = err_vr.recoverable_lsn();
        assert_eq!(target, Some(0));
        let db = Database::open_truncate(dir3.path(), target.unwrap(), cfg3).unwrap();
        assert_eq!(db.stats().current_lsn, 0);
        assert_eq!(db.stats().items, 0);
    }
}

#[test]
fn memory_stats_reports_arena_large_items_table_retained_and_cleaner_bytes() {
    let dir = TempDir::new("memory-stats");
    let cfg = Config {
        lock_shards: 4,
        initial_buckets: 64,
        write_heads: 2,
        full_fsync: false,
        max_item_bytes: 128 * 1024,
        ..Config::default()
    };

    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();

    // 1. Fresh empty DB: zero arena/large/retained/relocated bytes, non-zero table capacity.
    let m0 = db.memory_stats();
    assert_eq!(m0.arena_live_bytes, 0);
    assert_eq!(m0.arena_used_bytes, 0);
    assert_eq!(m0.arena_checked_out_bytes, 0);
    assert_eq!(m0.arena_mapped_bytes, 0);
    assert_eq!(m0.large_items_bytes, 0);
    assert!(m0.table_capacity >= 4 * 16);
    assert!(m0.table_bytes >= (m0.table_capacity * 33) as u64);
    assert_eq!(m0.retained_version_bytes, 0);
    assert_eq!(m0.cleaner_bytes_relocated, 0);

    // 2. Insert medium records (1 KiB each -> arena segments) and one large record (> 32 KiB ->
    //    large_items fallback).
    let medium_val = vec![0x11u8; 1024];
    for i in 0u32..300 {
        db.put(format!("m-{i:04}").as_bytes(), &medium_val).unwrap();
    }
    let large_key = b"big-key";
    let large_val = vec![0x22u8; 40 * 1024];
    db.put(large_key, &large_val).unwrap();
    assert_eq!(db.sync().unwrap(), 1);

    let m1 = db.memory_stats();
    assert!(m1.arena_live_bytes >= 300 * 1024);
    assert!(m1.arena_live_bytes <= m1.arena_used_bytes);
    assert!(m1.arena_used_bytes <= m1.arena_checked_out_bytes);
    assert!(m1.arena_checked_out_bytes <= m1.arena_mapped_bytes);
    assert_eq!(
        m1.large_items_bytes,
        (large_key.len() + large_val.len()) as u64
    );

    // 3. Pin a ReadView and overwrite both medium and large keys so old versions are retained.
    let view = db.snapshot();
    let medium_val2 = vec![0x33u8; 1024];
    for i in 0u32..200 {
        db.put(format!("m-{i:04}").as_bytes(), &medium_val2)
            .unwrap();
    }
    let large_val2 = vec![0x44u8; 42 * 1024];
    db.put(large_key, &large_val2).unwrap();
    assert_eq!(db.sync().unwrap(), 2);

    let m_pinned = db.memory_stats();
    assert!(
        m_pinned.retained_version_bytes >= 200 * 1024 + large_val.len() as u64,
        "expected retained_version_bytes to reflect pinned medium + large old values: {m_pinned:?}"
    );
    assert_eq!(
        m_pinned.large_items_bytes,
        (large_key.len() + large_val2.len() + large_val.len()) as u64
    );

    // 4. Delete most medium keys, drop the pinned view, and run GC so the cleaner relocates
    //    survivors and frees old versions.
    for i in 0u32..250 {
        db.remove(format!("m-{i:04}").as_bytes()).unwrap();
    }
    assert_eq!(db.sync().unwrap(), 3);
    drop(view);
    db.collect_garbage();

    let m_after_gc = db.memory_stats();
    assert!(
        m_after_gc.retained_version_bytes < m_pinned.retained_version_bytes,
        "GC should reclaim retained_version_bytes: before={m_pinned:?} after={m_after_gc:?}"
    );
    assert_eq!(
        m_after_gc.large_items_bytes,
        (large_key.len() + large_val2.len()) as u64
    );
    assert!(
        m_after_gc.cleaner_bytes_relocated > 0,
        "expected segment cleaner to relocate surviving records: {m_after_gc:?}"
    );

    // 5. Remove remaining keys and verify arena + large_items drop cleanly to 0.
    for i in 250u32..300 {
        db.remove(format!("m-{i:04}").as_bytes()).unwrap();
    }
    db.remove(large_key).unwrap();
    assert_eq!(db.sync().unwrap(), 4);
    db.collect_garbage();

    let m_empty = db.memory_stats();
    assert_eq!(m_empty.arena_live_bytes, 0);
    assert_eq!(m_empty.arena_used_bytes, 0);
    assert_eq!(m_empty.arena_checked_out_bytes, 0);
    assert_eq!(m_empty.large_items_bytes, 0);
    assert_eq!(m_empty.retained_version_bytes, 0);
    drop(db);

    // 6. ReadOnlyDatabase::memory_stats reports consistent historical state at LSN 1.
    let ro = Database::open_at_lsn(dir.path(), 1, cfg).unwrap();
    let m_ro = ro.memory_stats();
    assert!(m_ro.arena_live_bytes >= 300 * 1024);
    assert!(m_ro.arena_live_bytes <= m_ro.arena_used_bytes);
    assert!(m_ro.arena_used_bytes <= m_ro.arena_checked_out_bytes);
    assert!(m_ro.arena_checked_out_bytes <= m_ro.arena_mapped_bytes);
    assert_eq!(
        m_ro.large_items_bytes,
        (large_key.len() + large_val.len()) as u64
    );
    assert_eq!(m_ro.retained_version_bytes, 0);
}

#[test]
fn database_is_poisoned_and_configured_item_fits() {
    let dir = TempDir::new("is-poisoned-and-item-fits");
    let cfg = Config {
        lock_shards: 16,
        max_item_bytes: 256,
        full_fsync: false,
        ..Config::default()
    };
    let mut db = Database::open(dir.path(), cfg.clone()).unwrap();
    assert!(!db.is_poisoned());

    // `item_fits` uses the configured limit (256 B), not DEFAULT_MAX_ITEM_BYTES (64 KiB).
    assert!(cfg.item_fits(8, 224)); // 24 + 8 + 224 = 256
    assert!(!cfg.item_fits(8, 225));
    assert!(db.item_fits(8, 224));
    assert!(!db.item_fits(8, 225));
    assert!(db.put(b"12345678", &[0x11; 224]).is_ok());
    assert!(matches!(
        db.put(b"12345678", &[0x11; 225]),
        Err(Error::TooBig {
            key_len: 8,
            val_len: 225,
            max_bytes: 256,
        })
    ));
    assert!(!db.is_poisoned());
    assert_eq!(db.sync().unwrap(), 1);
    assert!(!db.is_poisoned());

    // Dropping a dirty epoch poisons the DB.
    {
        let epoch = db.begin_epoch();
        epoch.put(b"k1", b"v1").unwrap();
    }
    assert!(db.is_poisoned());
    drop(db);

    // Leaking a dirty epoch via `mem::forget` is also detected by `is_poisoned()`.
    let dir2 = TempDir::new("is-poisoned-forget");
    let mut db2 = Database::open(dir2.path(), cfg.clone()).unwrap();
    {
        let epoch = db2.begin_epoch();
        epoch.put(b"k1", b"v1").unwrap();
        std::mem::forget(epoch);
    }
    assert!(db2.is_poisoned());
    drop(db2);

    // Partial-batch failure inside `apply_parallel` poisons the DB even though the returned error
    // is `Error::TooBig` (not `Error::Poisoned`).
    let dir3 = TempDir::new("is-poisoned-apply-parallel");
    let mut db3 = Database::open(dir3.path(), cfg).unwrap();
    let err = db3
        .apply_parallel(|w| {
            w.put(b"ok", b"v")?;
            w.put(b"big", &[0x22; 250])
        })
        .unwrap_err();
    assert!(matches!(err, Error::TooBig { .. }));
    assert!(db3.is_poisoned());
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "re-entered the same database")]
fn debug_callback_reentry_guard_catches_nested_reader_get() {
    let dir = TempDir::new("reentry-guard");
    let mut db = Database::open(dir.path(), test_cfg()).unwrap();
    db.put(b"k1", b"v1").unwrap();
    db.sync().unwrap();
    let reader = db.reader();
    db.for_each(|k, _| {
        let _ = reader.get(k);
    });
}

#[test]
fn callback_may_read_distinct_database_without_triggering_reentry_guard() {
    let dir1 = TempDir::new("reentry-distinct-1");
    let dir2 = TempDir::new("reentry-distinct-2");
    let mut db1 = Database::open(dir1.path(), test_cfg()).unwrap();
    let mut db2 = Database::open(dir2.path(), test_cfg()).unwrap();
    db1.put(b"k1", b"v1").unwrap();
    db1.sync().unwrap();
    db2.put(b"k1", b"v2").unwrap();
    db2.sync().unwrap();

    let mut seen = Vec::new();
    db1.for_each(|k, v1| {
        let v2 = db2.get(k).unwrap();
        seen.push((v1.to_vec(), v2));
    });
    assert_eq!(seen, vec![(b"v1".to_vec(), b"v2".to_vec())]);
}
