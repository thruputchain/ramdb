//! Full-snapshot streaming writer used by both online MVCC `ReadView` snapshots and
//! offline database creation/resharding.
//!
//! For online snapshots (`write_snapshot_from_view`), `ReadView` pins the exact committed
//! state at `end_lsn`, each shard is staged into an owned buffer under its read lock,
//! the read lock is released before any disk I/O, and the `ReadView` is dropped once scanning
//! finishes (before final chunk flush, `Commit` frame, `sync_file`, atomic `rename`, and `sync_dir`).

use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};

use crate::crc32c::crc32c;
use crate::error::{Error, Result};
use crate::format::{
    CommitPayload, DbFileName, FILE_HEADER_SIZE, FRAME_HEADER_SIZE, FileHeader, FileKind,
    FrameHeader, FrameKind, MAX_CHUNK_BYTES, RECORD_HEADER_SIZE, encode_put, item_fits,
};
use crate::map::ShardedMap;
use crate::os::{
    DirLock, create_dir_exclusive_durable, remove_file, rename, sync_dir, sync_file,
    trace_file_created, write_all_vectored,
};
use crate::{Config, ReadView};

const SNAP_CHUNK_BYTES: usize = 256 * 1024;

/// Statistics returned by [`crate::SnapshotHandle::wait`] or [`SnapshotWriter::finish`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SnapshotStats {
    /// Exclusive committed LSN captured by the snapshot.
    pub end_lsn: u64,
    /// Number of live key-value items written to the snapshot.
    pub items: u64,
    /// Total bytes written to the snapshot file.
    pub bytes_written: u64,
}

/// Streaming builder for a standalone full snapshot (`{end_lsn}.snap`) in a new database
/// directory.
///
/// Intended for offline resharding, backup materialization, or bootstrapping a fresh
/// `ramdb` directory directly at a historical `end_lsn` (`1 <= end_lsn < u64::MAX`) without
/// replaying empty commits.
///
/// # Preconditions
/// - Callers must supply each key at most once (guaranteed when streaming from
///   [`crate::ReadOnlyDatabase::for_each`], [`crate::ReadOnlyDatabase::for_each_tagged`],
///   [`crate::ReadView::for_each`], or [`crate::ReadView::for_each_tagged`]). Use
///   `for_each_tagged` with [`SnapshotWriter::put_tagged`] to preserve non-zero record tags.
/// - The destination directory must not already exist; [`SnapshotWriter::create`]
///   atomically creates the leaf directory and acquires the `ramdb` directory lock for the
///   writer's lifetime so concurrent openers cannot race with an in-progress snapshot.
/// - Dropping an unfinished or failed `SnapshotWriter` before `finish()`'s atomic rename
///   removes its temporary staging file and never publishes `{end_lsn}.snap`. If `finish()`
///   fails specifically during the post-rename directory sync, `{end_lsn}.snap` is already
///   renamed on disk.
pub struct SnapshotWriter {
    dir: PathBuf,
    tmp_path: PathBuf,
    final_path: PathBuf,
    file: fs::File,
    file_salt: u64,
    end_lsn: u64,
    max_item_bytes: usize,
    full_fsync: bool,
    bytes_written: u64,
    total_items: u64,
    chunk_crcs: Vec<u32>,
    chunk_buf: Vec<u8>,
    finished: bool,
    poisoned: bool,
    // Held last so Drop removes tmp_path and closes `file` before releasing LOCK.
    _lock: Option<DirLock>,
}

impl SnapshotWriter {
    /// Create a fresh database directory at `dir` and start streaming a full snapshot for
    /// exclusive `end_lsn` (`1 <= end_lsn < u64::MAX`).
    ///
    /// Fails with [`Error::InvalidArgument`] if `end_lsn` is `0` or `u64::MAX`, `cfg` is
    /// invalid, or `dir` already exists. As with [`crate::Database::open`], syncing
    /// existing ancestors requires read access to the parent of the deepest one.
    pub fn create(dir: impl AsRef<Path>, end_lsn: u64, cfg: &Config) -> Result<Self> {
        cfg.validate()?;
        if end_lsn == 0 || end_lsn == u64::MAX {
            return Err(Error::invalid("snapshot end_lsn must be in 1..u64::MAX"));
        }
        let raw_dir = dir.as_ref();
        let dir = match create_dir_exclusive_durable(raw_dir, cfg.full_fsync) {
            Ok(d) => d,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                return Err(Error::invalid(format!(
                    "snapshot destination directory already exists: {}",
                    raw_dir.display()
                )));
            }
            Err(e) => return Err(Error::Io(e)),
        };
        let lock = DirLock::acquire(&dir)?;
        // Verify no other process populated `dir` between directory creation and lock acquisition.
        #[cfg(test)]
        crate::os::fault::check_read_dir()?;
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            if entry.file_name().as_os_str() != "LOCK" {
                return Err(Error::invalid(format!(
                    "snapshot destination directory is not empty: {}",
                    dir.display()
                )));
            }
        }
        Self::open_tmp(
            dir,
            end_lsn,
            cfg.max_item_bytes,
            cfg.full_fsync,
            true,
            Some(lock),
        )
    }

    /// Internal constructor used by online `write_snapshot_from_view` inside an already-open
    /// locked database directory.
    pub(crate) fn create_in_existing_dir(
        dir: &Path,
        end_lsn: u64,
        max_item_bytes: usize,
        full_fsync: bool,
    ) -> Result<Self> {
        Self::open_tmp(
            dir.to_path_buf(),
            end_lsn,
            max_item_bytes,
            full_fsync,
            false,
            None,
        )
    }

    fn open_tmp(
        dir: PathBuf,
        end_lsn: u64,
        max_item_bytes: usize,
        full_fsync: bool,
        exclusive_tmp: bool,
        lock: Option<DirLock>,
    ) -> Result<Self> {
        let file_salt = crate::os::random_u64()?;
        let tmp_path = dir.join(DbFileName::snapshot_tmp_name(end_lsn));
        let final_path = dir.join(DbFileName::snapshot_name(end_lsn));

        let mut opts = OpenOptions::new();
        opts.write(true);
        // `create_new` for fresh `SnapshotWriter::create` dirs; truncate for retries in a locked DB dir.
        if exclusive_tmp {
            opts.create_new(true);
        } else {
            opts.create(true).truncate(true);
        }
        #[cfg(test)]
        crate::os::fault::check_open()?;
        let file = opts.open(&tmp_path)?;
        trace_file_created(&tmp_path, &file);

        let hdr = FileHeader {
            kind: FileKind::Snapshot,
            begin_lsn: 0,
            file_salt,
        }
        .encode();
        if let Err(e) = write_all_vectored(&file, &[&hdr]) {
            drop(file);
            let _ = remove_file(&tmp_path);
            return Err(Error::Io(e));
        }

        Ok(Self {
            dir,
            tmp_path,
            final_path,
            file,
            file_salt,
            end_lsn,
            max_item_bytes,
            full_fsync,
            bytes_written: FILE_HEADER_SIZE as u64,
            total_items: 0,
            chunk_crcs: Vec::with_capacity(64),
            chunk_buf: Vec::with_capacity(SNAP_CHUNK_BYTES),
            finished: false,
            poisoned: false,
            _lock: lock,
        })
    }

    /// Exclusive `end_lsn` configured for this snapshot.
    pub fn end_lsn(&self) -> u64 {
        self.end_lsn
    }

    /// Append one live key-value pair (tag `0`) to the snapshot.
    ///
    /// Rejects empty keys and items exceeding `cfg.max_item_bytes`. Callers must ensure
    /// keys are unique across the snapshot.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.put_tagged(key, 0, value)
    }

    /// Append one live key-value pair with a 1-byte `tag` to the snapshot.
    ///
    /// Rejects empty keys and items exceeding `cfg.max_item_bytes`. Callers must ensure
    /// keys are unique across the snapshot.
    pub fn put_tagged(&mut self, key: &[u8], tag: u8, value: &[u8]) -> Result<()> {
        if self.poisoned {
            return Err(Error::Io(std::io::Error::other(
                "snapshot writer poisoned by earlier I/O error",
            )));
        }
        if key.is_empty() {
            return Err(Error::invalid("key must not be empty"));
        }
        if !item_fits(key.len(), value.len(), self.max_item_bytes) {
            return Err(Error::TooBig {
                key_len: key.len(),
                val_len: value.len(),
                max_bytes: self.max_item_bytes,
            });
        }

        let rec_len = RECORD_HEADER_SIZE + key.len() + value.len();
        if !self.chunk_buf.is_empty()
            && (self.chunk_buf.len() + rec_len > SNAP_CHUNK_BYTES
                || self.chunk_buf.len() + rec_len > MAX_CHUNK_BYTES)
        {
            self.flush_chunk()?;
        }
        encode_put(&mut self.chunk_buf, tag, key, value);
        self.total_items += 1;
        Ok(())
    }

    /// Append pre-encoded packed Put records staged directly from one map shard.
    pub(crate) fn append_encoded_records(
        &mut self,
        shard_staging: &[u8],
        n_items: u64,
    ) -> Result<()> {
        if self.poisoned {
            return Err(Error::Io(std::io::Error::other(
                "snapshot writer poisoned by earlier I/O error",
            )));
        }
        self.total_items += n_items;
        let mut off = 0usize;
        while off < shard_staging.len() {
            let key_len =
                u16::from_le_bytes([shard_staging[off + 2], shard_staging[off + 3]]) as usize;
            let val_len = u32::from_le_bytes([
                shard_staging[off + 4],
                shard_staging[off + 5],
                shard_staging[off + 6],
                shard_staging[off + 7],
            ]) as usize;
            let rec_len = RECORD_HEADER_SIZE + key_len + val_len;
            debug_assert!(rec_len <= MAX_CHUNK_BYTES);

            if !self.chunk_buf.is_empty()
                && (self.chunk_buf.len() + rec_len > SNAP_CHUNK_BYTES
                    || self.chunk_buf.len() + rec_len > MAX_CHUNK_BYTES)
            {
                self.flush_chunk()?;
            }
            self.chunk_buf
                .extend_from_slice(&shard_staging[off..off + rec_len]);
            off += rec_len;
        }
        Ok(())
    }

    /// Flush remaining records, write the checksummed `Commit` frame, sync via `sync_file`,
    /// atomically rename `__{end_lsn}.snap.tmp` to `{end_lsn}.snap`, and sync the directory.
    pub fn finish(mut self) -> Result<SnapshotStats> {
        if self.poisoned {
            return Err(Error::Io(std::io::Error::other(
                "snapshot writer poisoned by earlier I/O error",
            )));
        }
        if !self.chunk_buf.is_empty() {
            self.flush_chunk()?;
        }

        let chunk_count = u32::try_from(self.chunk_crcs.len()).map_err(|_| {
            self.poisoned = true;
            Error::Io(std::io::Error::other(
                "snapshot chunk count exceeds u32::MAX",
            ))
        })?;
        let mut crc_bytes = Vec::with_capacity(self.chunk_crcs.len() * 4);
        for &c in &self.chunk_crcs {
            crc_bytes.extend_from_slice(&c.to_le_bytes());
        }
        let commit_frame = CommitPayload {
            lsn: self.end_lsn,
            chunk_count,
            chunks_crc: crc32c(&crc_bytes),
        }
        .encode_frame(self.file_salt);

        if let Err(e) = write_all_vectored(&self.file, &[&commit_frame]) {
            self.poisoned = true;
            return Err(Error::Io(e));
        }
        self.bytes_written += commit_frame.len() as u64;

        if let Err(e) = sync_file(&self.file, self.full_fsync) {
            self.poisoned = true;
            return Err(Error::Io(e));
        }
        if let Err(e) = rename(&self.tmp_path, &self.final_path) {
            self.poisoned = true;
            return Err(Error::Io(e));
        }
        if let Err(e) = sync_dir(&self.dir, self.full_fsync) {
            self.poisoned = true;
            return Err(Error::Io(e));
        }

        self.finished = true;
        Ok(SnapshotStats {
            end_lsn: self.end_lsn,
            items: self.total_items,
            bytes_written: self.bytes_written,
        })
    }

    fn flush_chunk(&mut self) -> Result<()> {
        let payload_crc = crc32c(&self.chunk_buf);
        let fhdr = FrameHeader {
            kind: FrameKind::DataChunk,
            payload_len: self.chunk_buf.len() as u32,
            payload_crc,
        }
        .encode(self.file_salt);
        if let Err(e) = write_all_vectored(&self.file, &[&fhdr, &self.chunk_buf]) {
            self.poisoned = true;
            return Err(Error::Io(e));
        }
        self.bytes_written += (FRAME_HEADER_SIZE + self.chunk_buf.len()) as u64;
        self.chunk_crcs.push(payload_crc);
        self.chunk_buf.clear();
        Ok(())
    }
}

impl Drop for SnapshotWriter {
    fn drop(&mut self) {
        if !self.finished {
            let _ = remove_file(&self.tmp_path);
        }
    }
}

/// Write a complete full snapshot for `view.lsn()` to `{end_lsn}.snap`.
///
/// Drops `view` immediately after scanning completes (before `sync_file` / `rename` /
/// `sync_dir`) so retained old versions can be reclaimed while disk flush finishes.
pub fn write_snapshot_from_view(
    dir: &Path,
    map: &ShardedMap,
    view: ReadView,
    max_item_bytes: usize,
    full_fsync: bool,
) -> Result<SnapshotStats> {
    let end_lsn = view.lsn();
    let mut writer =
        SnapshotWriter::create_in_existing_dir(dir, end_lsn, max_item_bytes, full_fsync)?;
    let mut shard_staging: Vec<u8> = Vec::with_capacity(64 * 1024);

    #[cfg(test)]
    let mid_shard = map.shard_count() / 2;
    for shard_idx in 0..map.shard_count() {
        #[cfg(test)]
        if shard_idx == mid_shard {
            crate::sync_point::hit(crate::sync_point::SyncPoint::SnapshotMidScan);
        }
        shard_staging.clear();
        // Copy this shard's visible records under the shard read lock, then release
        // the lock before any CRC or disk I/O.
        let n_items = map.stage_shard_for_snapshot(shard_idx, end_lsn, &mut shard_staging);
        if !shard_staging.is_empty() {
            writer.append_encoded_records(&shard_staging, n_items)?;
        }
    }

    // Release the pinned MVCC view before final flush, Commit frame, sync_file, rename, and sync_dir.
    drop(view);

    writer.finish()
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::error::Error;
    use crate::os::fault::{FaultGuard, FaultSpec};
    use crate::{Config, Database};

    fn fresh_dir(name: &str) -> PathBuf {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "ramdb-snap-fault-{name}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn has_tmp_files(dir: &std::path::Path) -> bool {
        fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
    }

    #[test]
    fn enospc_during_snapshot_cleans_temp_file_and_allows_retry() {
        let dir = fresh_dir("enospc");
        let guard = FaultGuard::install(FaultSpec::ShortWrite {
            max_bytes_per_call: usize::MAX,
        });
        guard.set(None);

        let cfg = Config {
            lock_shards: 16,
            write_heads: 4,
            wal_write_ahead_bytes: 0,
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg.clone()).unwrap();

        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            for i in 0u64..200 {
                w.put(&i.to_le_bytes(), &[i as u8; 128]).unwrap();
            }
            assert_eq!(epoch.sync().unwrap(), 1);
        }

        // Skip the WAL commit write (1 call) and the snapshot FileHeader write (1 call),
        // then fail the snapshot chunk write with ENOSPC + partial bytes.
        guard.set(Some(FaultSpec::FailWrite {
            skip: 2,
            partial_bytes: Some(17),
            raw_os_error: libc::ENOSPC,
        }));
        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"extra", b"v2").unwrap();
            let (lsn, snap) = epoch.sync_and_snapshot().unwrap();
            assert_eq!(lsn, 2);
            let err = snap.wait().unwrap_err();
            match err {
                Error::Io(io_err) => assert_eq!(io_err.raw_os_error(), Some(libc::ENOSPC)),
                other => panic!("expected Error::Io(ENOSPC), got {other:?}"),
            }
        }
        assert!(!db.stats().snapshot_in_progress);
        assert!(!has_tmp_files(&dir));

        // Clear fault and verify a subsequent snapshot succeeds and recovers cleanly.
        guard.set(None);
        {
            let epoch = db.begin_epoch();
            let (lsn, snap) = epoch.sync_and_snapshot().unwrap();
            assert_eq!(lsn, 3);
            let stats = snap.wait().unwrap();
            assert_eq!(stats.end_lsn, 3);
            assert_eq!(stats.items, 201);
        }
        drop(db);

        let reopened = Database::open(&dir, cfg).unwrap();
        assert_eq!(reopened.stats().current_lsn, 3);
        assert_eq!(reopened.get(b"extra").as_deref(), Some(b"v2".as_slice()));
        assert_eq!(reopened.stats().items, 201);
        drop(reopened);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn eio_on_snapshot_sync_file_cleans_temp_file_and_preserves_wal() {
        let dir = fresh_dir("eio-sync");
        let guard = FaultGuard::install(FaultSpec::ShortWrite {
            max_bytes_per_call: usize::MAX,
        });
        guard.set(None);

        let cfg = Config {
            lock_shards: 16,
            write_heads: 4,
            wal_write_ahead_bytes: 0,
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg.clone()).unwrap();

        // Skip WAL commit sync_file (1 call), then fail snapshot's sync_file before rename.
        guard.set(Some(FaultSpec::FailSyncFile {
            skip: 1,
            raw_os_error: libc::EIO,
        }));
        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"k", b"val").unwrap();
            let (lsn, snap) = epoch.sync_and_snapshot().unwrap();
            assert_eq!(lsn, 1);
            let err = snap.wait().unwrap_err();
            match err {
                Error::Io(io_err) => assert_eq!(io_err.raw_os_error(), Some(libc::EIO)),
                other => panic!("expected Error::Io(EIO), got {other:?}"),
            }
        }
        guard.set(None);
        assert!(!db.stats().snapshot_in_progress);
        assert!(!has_tmp_files(&dir));
        assert!(!dir.join("1.snap").exists());
        drop(db);

        // Reopen recovers from WAL cleanly even though snapshot failed.
        let reopened = Database::open(&dir, cfg).unwrap();
        assert_eq!(reopened.stats().current_lsn, 1);
        assert_eq!(reopened.get(b"k").as_deref(), Some(b"val".as_slice()));
        drop(reopened);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn snapshot_failures_surface_in_stats_and_backoff_snapshot_recommended() {
        let dir = fresh_dir("snap-backoff");
        let guard = FaultGuard::disarmed();

        let wal_threshold = 2048u64;
        let cfg = Config {
            lock_shards: 16,
            write_heads: 4,
            wal_write_ahead_bytes: 0,
            wal_file_threshold: wal_threshold,
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg).unwrap();

        let mut seq = 0u64;
        let mut commit_bytes = |db: &mut Database, val_len: usize| {
            seq += 1;
            let val = vec![(seq & 0xFF) as u8; val_len];
            db.put(format!("k{seq}").as_bytes(), &val).unwrap();
            db.sync().unwrap();
        };

        // Advance WAL past the normal threshold (4 * 2048 = 8192 B).
        while !db.snapshot_recommended() {
            commit_bytes(&mut db, 512);
        }
        assert_eq!(db.stats().snapshot_failures, 0);
        assert_eq!(db.stats().last_snapshot_error, None);

        // Deterministically fail only the snapshot's FileHeader write without racing WAL
        // rollover: pause `ramdb-snap` at `snapshot_gate`, wait for `ramdb-wal` to settle,
        // arm a zero-skip write fault, then release the gate.
        let trigger_failed_snapshot = |db: &mut Database, guard: &FaultGuard, errno: i32| {
            use std::sync::{Arc, Condvar, Mutex};

            let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
            db.set_snapshot_gate(Some(Arc::clone(&gate)));
            let epoch = db.begin_epoch();
            let (_lsn, snap) = epoch.sync_and_snapshot().unwrap();
            {
                let (mu, cv) = &*gate;
                let mut st = mu.lock().unwrap();
                while !st.0 {
                    st = cv.wait(st).unwrap();
                }
            }
            db.wait_for_background_idle();
            guard.set(Some(FaultSpec::FailWrite {
                skip: 0,
                partial_bytes: None,
                raw_os_error: errno,
            }));
            {
                let (mu, cv) = &*gate;
                let mut st = mu.lock().unwrap();
                st.1 = true;
                cv.notify_all();
            }
            let err = snap.wait().unwrap_err();
            guard.set(None);
            db.set_snapshot_gate(None);
            match err {
                Error::Io(io_err) => assert_eq!(io_err.raw_os_error(), Some(errno)),
                other => panic!("expected Error::Io({errno}), got {other:?}"),
            }
        };

        // Failure #1 -> backoff = 1 * wal_file_threshold (2048 B).
        trigger_failed_snapshot(&mut db, &guard, libc::ENOSPC);
        let st1 = db.stats();
        assert_eq!(st1.snapshot_failures, 1);
        assert!(
            st1.last_snapshot_error.is_some(),
            "last_snapshot_error must be populated after failure #1"
        );
        assert!(
            !db.snapshot_recommended(),
            "snapshot_recommended must back off immediately after failure #1"
        );

        let before_1 = db.stats().wal_bytes_written;
        let mut commits_1 = 0u64;
        while !db.snapshot_recommended() {
            commit_bytes(&mut db, 256);
            commits_1 += 1;
            assert!(commits_1 < 64, "backoff #1 never cleared");
        }
        let delta_1 = db.stats().wal_bytes_written - before_1;
        assert!(
            commits_1 >= 4,
            "expected several commits during 1x backoff, got {commits_1} (payload delta={delta_1})"
        );

        // Failure #2 -> backoff = 2 * wal_file_threshold (4096 B).
        trigger_failed_snapshot(&mut db, &guard, libc::EIO);
        let st2 = db.stats();
        assert_eq!(st2.snapshot_failures, 2);
        assert!(st2.last_snapshot_error.is_some());
        assert!(!db.snapshot_recommended());

        let before_2 = db.stats().wal_bytes_written;
        let mut commits_2 = 0u64;
        while !db.snapshot_recommended() {
            commit_bytes(&mut db, 256);
            commits_2 += 1;
            assert!(commits_2 < 128, "backoff #2 never cleared");
        }
        let delta_2 = db.stats().wal_bytes_written - before_2;
        assert!(
            commits_2 > commits_1,
            "expected 2x backoff ({commits_2} commits, {delta_2}B) > 1x backoff ({commits_1} commits, {delta_1}B)"
        );

        // Failure #3 -> backoff = 4 * wal_file_threshold (8192 B, reaches normal threshold cap).
        trigger_failed_snapshot(&mut db, &guard, libc::ENOSPC);
        let st3 = db.stats();
        assert_eq!(st3.snapshot_failures, 3);
        assert!(st3.last_snapshot_error.is_some());
        assert!(!db.snapshot_recommended());

        let mut commits_3 = 0u64;
        while !db.snapshot_recommended() {
            commit_bytes(&mut db, 256);
            commits_3 += 1;
            assert!(commits_3 < 256, "backoff #3 never cleared");
        }
        assert!(
            commits_3 > commits_2,
            "expected 4x backoff ({commits_3} commits) > 2x backoff ({commits_2} commits)"
        );

        // Failure #4 -> 8 * wal_file_threshold exceeds threshold, so backoff stays capped at
        // threshold (same order as #3, NOT doubling to 2x #3).
        trigger_failed_snapshot(&mut db, &guard, libc::EIO);
        assert_eq!(db.stats().snapshot_failures, 4);
        assert!(!db.snapshot_recommended());
        let mut commits_4 = 0u64;
        while !db.snapshot_recommended() {
            commit_bytes(&mut db, 256);
            commits_4 += 1;
            assert!(commits_4 < 256, "capped backoff #4 never cleared");
        }
        assert!(
            commits_4 <= commits_3 + 2,
            "expected failure #4 backoff ({commits_4} commits) to stay capped near #3 ({commits_3} commits)"
        );

        // A subsequent successful snapshot preserves monotonic `snapshot_failures`, clears
        // `last_snapshot_error`, and resets backoff back to 1x on any future failure.
        let (_lsn, snap) = db.sync_and_snapshot().unwrap();
        let snap_stats = snap.wait().unwrap();
        let st_ok = db.stats();
        assert_eq!(st_ok.snapshot_failures, 4);
        assert_eq!(st_ok.last_snapshot_error, None);
        assert!(!db.snapshot_recommended());

        // Advance past the post-snapshot threshold, trigger one failure, and confirm the
        // backoff reset to 1x (`wal_file_threshold`) rather than staying at the capped level.
        while !db.snapshot_recommended() {
            commit_bytes(&mut db, 512);
        }
        trigger_failed_snapshot(&mut db, &guard, libc::ENOSPC);
        assert_eq!(db.stats().snapshot_failures, 5);
        assert!(db.stats().last_snapshot_error.is_some());
        assert!(!db.snapshot_recommended());
        let mut commits_after_reset = 0u64;
        while !db.snapshot_recommended() {
            commit_bytes(&mut db, 256);
            commits_after_reset += 1;
            assert!(
                commits_after_reset < 128,
                "post-reset backoff never cleared"
            );
        }
        // Only assert strictly below commits_2 if the post-snapshot threshold stayed >= 2x wal_threshold
        // (it is max(4 * 2048, snap_stats.bytes_written) >= 8192).
        assert!(snap_stats.bytes_written > 0);
        assert!(
            commits_after_reset < commits_2,
            "expected post-success failure backoff ({commits_after_reset} commits) to reset below 2x ({commits_2} commits)"
        );

        drop(db);
        let _ = fs::remove_dir_all(&dir);
    }
}
