//! Chunked, producer-CRC Write-Ahead Log writer with sharded write heads and
//! optional write-ahead streaming.

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::crc32c::crc32c;
use crate::error::{Error, Result};
use crate::format::{
    ChunkSummary, CommitPayload, DbFileName, FILE_HEADER_SIZE, FRAME_HEADER_SIZE, FileHeader,
    FileKind, FrameHeader, FrameKind, MAX_CHUNK_BYTES, encode_put, encode_remove,
};
use crate::os::{
    page_size, set_len, start_writeback, sync_dir, sync_file, trace_file_created,
    write_all_vectored,
};

const DEFAULT_HEAD_CHUNK_CAP: usize = 256 * 1024;
const MAX_QUEUED_BYTES: usize = 64 * 1024 * 1024;
const SYNC_HISTORY: usize = 128;
// One sync can finish before the writer publishes its LSN.
const SYNC_CAPACITY: usize = SYNC_HISTORY + 1;

/// Timing and byte breakdown of a completed [`crate::Database::sync`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SyncStats {
    /// New exclusive committed LSN produced by this sync.
    pub lsn: u64,
    /// Number of write heads that contained pending records at `sync()`.
    pub dirty_heads: usize,
    /// Payload bytes drained from write heads at `sync()`.
    pub bytes_drained: usize,
    /// Payload bytes already streamed to disk before `sync()` via write-ahead.
    pub bytes_early: usize,
    /// Payload bytes written during `sync()`.
    pub bytes_synced: usize,
    /// Number of data chunks written during `sync()`.
    pub chunks_synced: usize,
    /// Time spent draining write heads and computing their CRCs.
    pub drain: Duration,
    /// Time waiting for an already in-flight write-ahead write to finish.
    pub inflight: Duration,
    /// Time spent computing CRC32C checksums on the sync thread.
    pub crc: Duration,
    /// Time spent in vectored `writev` calls during `sync()`.
    pub write: Duration,
    /// Time spent in `fdatasync` / `fsync` / `F_FULLFSYNC`.
    pub fdatasync: Duration,
    /// Time the writeback thread spent in early-writeback calls
    /// ([`crate::Config::wal_writeback_bytes`]) that returned since the previous commit. A
    /// call that spans a commit counts toward the next one.
    pub writeback: Duration,
    /// WAL file bytes of this epoch (frame headers included) in early-writeback calls that
    /// succeeded and returned before `sync()` began. A failed call counts toward `writeback`
    /// but adds no bytes. Bytes queued for the writeback thread but not yet
    /// submitted do not count. A call that returns just as the commit completes can be left
    /// out, so this can undercount slightly; the commit never waits for the call.
    pub writeback_bytes: usize,
    /// End-to-end wall-clock duration of `sync()`.
    pub total: Duration,
}

#[repr(align(128))]
struct CachePadded<T>(T);

struct WriteHead {
    buf: Vec<u8>,
}

struct SealedChunk {
    data: Vec<u8>,
    payload_crc: u32,
}

enum WorkItem {
    Chunk(SealedChunk),
    Commit {
        lsn: u64,
    },
    Shutdown,
    #[cfg(test)]
    PanicForTest(Option<Arc<(Mutex<bool>, Condvar)>>),
}

#[derive(Clone)]
struct StoredIoError {
    raw_os_error: Option<i32>,
    kind: std::io::ErrorKind,
    message: String,
}

impl StoredIoError {
    fn from_io(err: &std::io::Error) -> Self {
        Self {
            raw_os_error: err.raw_os_error(),
            kind: err.kind(),
            message: err.to_string(),
        }
    }

    fn to_io(&self) -> std::io::Error {
        if let Some(code) = self.raw_os_error {
            std::io::Error::from_raw_os_error(code)
        } else {
            std::io::Error::new(self.kind, self.message.clone())
        }
    }
}

struct QueueState {
    queue: VecDeque<WorkItem>,
    queued_bytes: usize,
    io_error: Option<StoredIoError>,
    synced_lsn: u64,
    writer_stats: SyncStats,
    recent_syncs: VecDeque<SyncStats>,
    #[cfg(test)]
    worker_busy: bool,
    #[cfg(test)]
    worker_exited: bool,
    #[cfg(test)]
    commit_waiters: usize,
    #[cfg(test)]
    space_waiters: usize,
}

struct Shared {
    dir: PathBuf,
    file_size_threshold: u64,
    full_fsync: bool,
    collect_sync_stats: bool,
    chunk_seal_bytes: usize,
    /// Pending bytes that trigger early writeback; 0 disables it (always 0 off Linux).
    writeback_bytes: u64,
    page_size: u64,
    writeback: WritebackShared,

    queue_mu: Mutex<QueueState>,
    worker_cv: Condvar,
    commit_cv: Condvar,
    space_cv: Condvar,

    free_bufs: Mutex<Vec<Vec<u8>>>,
    max_free_bufs: usize,

    bytes_out: AtomicU64,
    disk_bytes_out: AtomicU64,
    synced_disk_bytes: AtomicU64,
    poisoned: AtomicBool,
    /// Early-writeback calls that failed (see `writeback_worker`).
    writeback_errors: AtomicU64,
    sync_begin_ns: AtomicU64,
    epoch_origin: Instant,

    wal_grew_cb: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Shared {
    fn take_buf(&self) -> Vec<u8> {
        let mut pool = self.free_bufs.lock().unwrap();
        if let Some(mut v) = pool.pop() {
            v.clear();
            v
        } else {
            Vec::with_capacity(self.chunk_seal_bytes.max(16 * 1024))
        }
    }

    fn return_buf(&self, mut buf: Vec<u8>) {
        if buf.capacity() > MAX_CHUNK_BYTES {
            return;
        }
        buf.clear();
        let mut pool = self.free_bufs.lock().unwrap();
        if pool.len() < self.max_free_bufs {
            pool.push(buf);
        }
    }

    fn enqueue_chunk(&self, chunk: SealedChunk) -> Result<()> {
        let n = chunk.data.len();
        let mut st = self.queue_mu.lock().unwrap();
        while st.queued_bytes >= MAX_QUEUED_BYTES && st.io_error.is_none() {
            #[cfg(test)]
            {
                st.space_waiters += 1;
            }
            st = self.space_cv.wait(st).unwrap();
            #[cfg(test)]
            {
                st.space_waiters -= 1;
            }
        }
        if let Some(ref err) = st.io_error {
            return Err(Error::Io(err.to_io()));
        }
        let was_empty = st.queue.is_empty();
        st.queued_bytes += n;
        st.queue.push_back(WorkItem::Chunk(chunk));
        if was_empty {
            self.worker_cv.notify_one();
        }
        Ok(())
    }

    fn signal_io_error(&self, err: &std::io::Error) {
        let mut st = self.queue_mu.lock().unwrap();
        if st.io_error.is_none() {
            st.io_error = Some(StoredIoError::from_io(err));
        }
        #[cfg(test)]
        {
            st.worker_busy = false;
        }
        // Set `poisoned` while still holding `queue_mu` after storing `io_error` so any thread
        // observing `poisoned == true` is guaranteed to see `Some(io_error)` once it locks `queue_mu`.
        self.poisoned.store(true, Ordering::Release);
        self.commit_cv.notify_all();
        self.space_cv.notify_all();
    }

    fn now_ns(&self) -> u64 {
        self.epoch_origin.elapsed().as_nanos() as u64
    }
}

pub struct WalWriter {
    shared: Arc<Shared>,
    heads: Vec<CachePadded<Mutex<WriteHead>>>,
    cur_lsn: AtomicU64,
    worker: Mutex<Option<JoinHandle<()>>>,
    writeback_worker: Mutex<Option<JoinHandle<()>>>,
}

/// Guard holding one write head lock while appending a record and handing off
/// to the map shard lock.
pub struct WalHeadGuard<'a> {
    wal: &'a WalWriter,
    guard: std::sync::MutexGuard<'a, WriteHead>,
}

impl<'a> WalHeadGuard<'a> {
    pub fn append_put(&mut self, tag: u8, key: &[u8], val: &[u8]) -> Result<()> {
        self.wal.check_poisoned()?;
        let record_len = crate::format::RECORD_HEADER_SIZE + key.len() + val.len();
        if !self.guard.buf.is_empty() && self.guard.buf.len() + record_len > MAX_CHUNK_BYTES {
            self.flush_head()?;
        }
        encode_put(&mut self.guard.buf, tag, key, val);
        if self.guard.buf.len() >= self.wal.shared.chunk_seal_bytes {
            self.flush_head()?;
        }
        Ok(())
    }

    pub fn append_remove(&mut self, key: &[u8]) -> Result<()> {
        self.wal.check_poisoned()?;
        let record_len = crate::format::RECORD_HEADER_SIZE + key.len();
        if !self.guard.buf.is_empty() && self.guard.buf.len() + record_len > MAX_CHUNK_BYTES {
            self.flush_head()?;
        }
        encode_remove(&mut self.guard.buf, key);
        if self.guard.buf.len() >= self.wal.shared.chunk_seal_bytes {
            self.flush_head()?;
        }
        Ok(())
    }

    fn flush_head(&mut self) -> Result<()> {
        if self.guard.buf.is_empty() {
            return Ok(());
        }
        let replacement = self.wal.shared.take_buf();
        let data = std::mem::replace(&mut self.guard.buf, replacement);
        let payload_crc = crc32c(&data);
        self.wal
            .shared
            .enqueue_chunk(SealedChunk { data, payload_crc })
    }
}

impl WalWriter {
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        dir: &Path,
        start_lsn: u64,
        write_heads: usize,
        file_size_threshold: u64,
        write_ahead_bytes: usize,
        writeback_bytes: usize,
        collect_sync_stats: bool,
        full_fsync: bool,
        wal_grew_cb: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Result<Self> {
        assert!(write_heads.is_power_of_two() && write_heads > 0);
        let chunk_seal_bytes = if write_ahead_bytes > 0 {
            write_ahead_bytes.min(MAX_CHUNK_BYTES)
        } else {
            DEFAULT_HEAD_CHUNK_CAP
        };

        // Synchronously create & sync the initial WAL file so open-time disk errors surface immediately.
        let (initial_file, initial_salt) = create_wal_file(dir, start_lsn, full_fsync)?;
        let writeback_bytes = if cfg!(target_os = "linux") {
            writeback_bytes as u64
        } else {
            0
        };

        let shared = Arc::new(Shared {
            dir: dir.to_path_buf(),
            file_size_threshold,
            full_fsync,
            collect_sync_stats,
            chunk_seal_bytes,
            writeback_bytes,
            page_size: page_size(),
            writeback: WritebackShared::new(),
            queue_mu: Mutex::new(QueueState {
                queue: VecDeque::with_capacity(write_heads * 2 + 4),
                queued_bytes: 0,
                io_error: None,
                synced_lsn: start_lsn,
                writer_stats: SyncStats::default(),
                recent_syncs: VecDeque::with_capacity(if collect_sync_stats {
                    SYNC_CAPACITY
                } else {
                    0
                }),
                #[cfg(test)]
                worker_busy: false,
                #[cfg(test)]
                worker_exited: false,
                #[cfg(test)]
                commit_waiters: 0,
                #[cfg(test)]
                space_waiters: 0,
            }),
            worker_cv: Condvar::new(),
            commit_cv: Condvar::new(),
            space_cv: Condvar::new(),
            free_bufs: Mutex::new(Vec::with_capacity(write_heads * 2)),
            max_free_bufs: write_heads * 2 + 16,
            bytes_out: AtomicU64::new(0),
            disk_bytes_out: AtomicU64::new(0),
            synced_disk_bytes: AtomicU64::new(0),
            poisoned: AtomicBool::new(false),
            writeback_errors: AtomicU64::new(0),
            sync_begin_ns: AtomicU64::new(0),
            epoch_origin: Instant::now(),
            wal_grew_cb,
        });

        let mut heads = Vec::with_capacity(write_heads);
        for _ in 0..write_heads {
            heads.push(CachePadded(Mutex::new(WriteHead {
                buf: Vec::with_capacity(chunk_seal_bytes.min(64 * 1024)),
            })));
        }

        let writeback_worker = if shared.writeback_bytes != 0 {
            let wb_shared = Arc::clone(&shared);
            Some(
                thread::Builder::new()
                    .name("ramdb-wal-wb".into())
                    .spawn(move || writeback_worker(wb_shared))
                    .map_err(Error::Io)?,
            )
        } else {
            None
        };
        let worker_shared = Arc::clone(&shared);
        let worker = match thread::Builder::new()
            .name("ramdb-wal".into())
            .spawn(move || write_worker(worker_shared, initial_file, initial_salt))
        {
            Ok(h) => h,
            Err(e) => {
                if let Some(h) = writeback_worker {
                    shared.writeback.stop();
                    let _ = h.join();
                }
                return Err(Error::Io(e));
            }
        };

        Ok(Self {
            shared,
            heads,
            cur_lsn: AtomicU64::new(start_lsn),
            worker: Mutex::new(Some(worker)),
            writeback_worker: Mutex::new(writeback_worker),
        })
    }

    #[inline]
    pub fn current_lsn(&self) -> u64 {
        self.cur_lsn.load(Ordering::Acquire)
    }

    /// The exclusive LSN can reach MAX, but no epoch can start there.
    #[inline]
    pub fn writable_lsn(&self) -> Result<u64> {
        let lsn = self.current_lsn();
        if lsn == u64::MAX {
            // Preserve a storage error from the last rollover, if any.
            self.check_poisoned()?;
            return Err(Error::invalid("WAL LSN space exhausted (u64::MAX)"));
        }
        Ok(lsn)
    }

    #[inline]
    pub fn bytes_out(&self) -> u64 {
        self.shared.bytes_out.load(Ordering::Relaxed)
    }

    pub fn writeback_errors(&self) -> u64 {
        self.shared.writeback_errors.load(Ordering::Relaxed)
    }

    /// Total on-disk WAL bytes written by this writer since open (including frame headers,
    /// commit frames, and rolled WAL file headers; excludes the initial open file header
    /// already accounted for by `wal_bytes_at_open`).
    #[inline]
    pub fn disk_bytes_out(&self) -> u64 {
        self.shared.disk_bytes_out.load(Ordering::Acquire)
    }

    /// Exact on-disk WAL bytes written up through the latest completed `sync()` commit frame
    /// (captured before any post-commit WAL rollover header is written).
    #[inline]
    pub fn synced_disk_bytes(&self) -> u64 {
        self.shared.synced_disk_bytes.load(Ordering::Acquire)
    }

    #[inline]
    pub fn file_size_threshold(&self) -> u64 {
        self.shared.file_size_threshold
    }

    pub fn bytes_queued(&self) -> usize {
        self.shared.queue_mu.lock().unwrap().queued_bytes
    }

    pub fn last_sync_stats(&self) -> Option<SyncStats> {
        self.shared
            .queue_mu
            .lock()
            .unwrap()
            .recent_syncs
            .back()
            .copied()
    }

    pub fn recent_syncs(&self, tracker: &crate::version::VersionTracker) -> Vec<SyncStats> {
        let mut samples = Vec::with_capacity(SYNC_HISTORY);
        let queue = self.shared.queue_mu.lock().unwrap();
        let committed = tracker.committed_lsn();
        let history = &queue.recent_syncs;
        let end = history.partition_point(|sample| sample.lsn <= committed);
        samples.extend(
            history
                .range(end.saturating_sub(SYNC_HISTORY)..end)
                .copied(),
        );
        samples
    }

    #[inline]
    pub fn lock_head(&self, hash: u64) -> WalHeadGuard<'_> {
        let idx = (hash as usize) & (self.heads.len() - 1);
        let guard = self.heads[idx].0.lock().unwrap();
        WalHeadGuard { wal: self, guard }
    }

    #[cfg(test)]
    pub(crate) fn is_head_locked(&self, hash: u64) -> bool {
        let idx = (hash as usize) & (self.heads.len() - 1);
        matches!(
            self.heads[idx].0.try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        )
    }

    /// Waits until the WAL worker has written every queued chunk and the writeback thread has
    /// handled every range posted so far.
    #[cfg(test)]
    pub(crate) fn wait_for_idle(&self) {
        self.wait_for_worker_idle();
        self.shared.writeback.wait_idle();
    }

    #[cfg(test)]
    pub(crate) fn wait_for_worker_idle(&self) {
        let deadline = Instant::now() + TestGate::MAX_HOLD;
        let mut st = self.shared.queue_mu.lock().unwrap();
        while (!st.queue.is_empty() || st.worker_busy) && st.io_error.is_none() && !st.worker_exited
        {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(!left.is_zero(), "ramdb-wal never went idle");
            st = self.shared.commit_cv.wait_timeout(st, left).unwrap().0;
        }
        assert!(
            !st.worker_exited || st.io_error.is_some(),
            "ramdb-wal thread exited unexpectedly"
        );
    }

    /// Lock-free check for whether the background WAL writer is poisoned.
    #[inline]
    pub(crate) fn is_poisoned(&self) -> bool {
        self.shared.poisoned.load(Ordering::Acquire)
    }

    /// Makes the writeback thread wait on `gate` before each call (see [`TestGate`]).
    #[cfg(test)]
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) fn set_writeback_gate(&self, gate: Option<Arc<TestGate>>) {
        *self.shared.writeback.gate.lock().unwrap() = gate;
    }

    /// Returns `Err(Error::Io)` with the original OS error if the background WAL writer is poisoned.
    #[inline]
    pub(crate) fn check_poisoned(&self) -> Result<()> {
        if self.shared.poisoned.load(Ordering::Acquire) {
            let st = self.shared.queue_mu.lock().unwrap();
            let err = st
                .io_error
                .as_ref()
                .map(StoredIoError::to_io)
                .unwrap_or_else(|| std::io::Error::other("WAL writer poisoned"));
            return Err(Error::Io(err));
        }
        Ok(())
    }

    /// Drain all dirty write heads, append a Commit frame for `cur_lsn`, wait until durable,
    /// and return the new exclusive LSN (`cur_lsn + 1`).
    ///
    /// Caller must ensure no concurrent `lock_head` writers are active (enforced by `Epoch`/`&mut Database`).
    pub fn sync(&self) -> Result<u64> {
        self.check_poisoned()?;
        let commit_lsn = self.writable_lsn()?;
        let target_lsn = commit_lsn + 1;

        let collect = self.shared.collect_sync_stats;
        let t_start = if collect { Some(Instant::now()) } else { None };
        if collect {
            self.shared
                .sync_begin_ns
                .store(self.shared.now_ns(), Ordering::Relaxed);
        }

        let mut dirty_heads = 0usize;
        let mut bytes_drained = 0usize;
        let mut drained_chunks = Vec::with_capacity(self.heads.len());
        let mut crc_dur = Duration::ZERO;

        for padded in &self.heads {
            let mut h = padded.0.lock().unwrap();
            if h.buf.is_empty() {
                continue;
            }
            dirty_heads += 1;
            bytes_drained += h.buf.len();
            let replacement = self.shared.take_buf();
            let data = std::mem::replace(&mut h.buf, replacement);
            drop(h);

            let c0 = if collect { Some(Instant::now()) } else { None };
            let payload_crc = crc32c(&data);
            if let Some(c0) = c0 {
                crc_dur += c0.elapsed();
            }
            drained_chunks.push(SealedChunk { data, payload_crc });
        }

        let mut st = self.shared.queue_mu.lock().unwrap();
        if let Some(ref err) = st.io_error {
            self.shared.sync_begin_ns.store(0, Ordering::Relaxed);
            return Err(Error::Io(err.to_io()));
        }

        for chunk in drained_chunks {
            st.queued_bytes += chunk.data.len();
            st.queue.push_back(WorkItem::Chunk(chunk));
        }
        st.queue.push_back(WorkItem::Commit { lsn: commit_lsn });
        self.shared.worker_cv.notify_one();

        let drain_dur = t_start.map(|t| t.elapsed()).unwrap_or_default();

        while st.synced_lsn < target_lsn && st.io_error.is_none() {
            #[cfg(test)]
            {
                st.commit_waiters += 1;
            }
            st = self.shared.commit_cv.wait(st).unwrap();
            #[cfg(test)]
            {
                st.commit_waiters -= 1;
            }
        }
        self.shared.sync_begin_ns.store(0, Ordering::Relaxed);

        // If this commit already completed durably before a subsequent rollover failed,
        // still acknowledge this commit (future operations will see the poisoned error).
        if st.synced_lsn < target_lsn {
            let err = st
                .io_error
                .as_ref()
                .map(StoredIoError::to_io)
                .unwrap_or_else(|| std::io::Error::other("WAL writer stopped before commit"));
            return Err(Error::Io(err));
        }

        self.cur_lsn.store(target_lsn, Ordering::Release);

        if collect {
            let mut stats = st.writer_stats;
            stats.lsn = target_lsn;
            stats.dirty_heads = dirty_heads;
            stats.bytes_drained = bytes_drained;
            stats.crc += crc_dur;
            stats.drain = drain_dur;
            stats.total = t_start.unwrap().elapsed();
            if st.recent_syncs.len() == SYNC_CAPACITY {
                st.recent_syncs.pop_front();
            }
            st.recent_syncs.push_back(stats);
        }

        Ok(target_lsn)
    }
    /// Synchronously stop and join the WAL worker thread. Safe to call multiple times.
    pub fn shutdown(&self) {
        let handle = {
            let mut st = self
                .shared
                .queue_mu
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            st.queue.push_back(WorkItem::Shutdown);
            self.shared.worker_cv.notify_one();
            self.worker.lock().unwrap_or_else(|e| e.into_inner()).take()
        };
        if let Some(h) = handle {
            let _ = h.join();
        }
        // After the WAL worker, the only poster, has exited.
        let wb_handle = self.writeback_worker.lock().unwrap().take();
        if let Some(h) = wb_handle {
            self.shared.writeback.stop();
            let _ = h.join();
        }
    }
}

impl Drop for WalWriter {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn create_wal_file(dir: &Path, begin_lsn: u64, full_fsync: bool) -> Result<(File, u64)> {
    use std::os::unix::fs::OpenOptionsExt;

    let file_salt = crate::os::random_u64()?;
    let path = dir.join(DbFileName::wal_name(begin_lsn));
    #[cfg(test)]
    crate::os::fault::check_open()?;
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(libc::O_NOFOLLOW) // Refuse to follow symlinks at `{begin_lsn}.log`.
        .open(&path)?;
    trace_file_created(&path, &file);
    let hdr = FileHeader {
        kind: FileKind::Wal,
        begin_lsn,
        file_salt,
    }
    .encode();
    write_all_vectored(&file, &[&hdr])?;
    sync_file(&file, full_fsync)?;
    sync_dir(dir, full_fsync)?;
    Ok((file, file_salt))
}

fn write_worker(shared: Arc<Shared>, file: File, mut file_salt: u64) {
    struct WorkerExitGuard<'a> {
        shared: &'a Shared,
        clean_shutdown: bool,
    }
    impl Drop for WorkerExitGuard<'_> {
        fn drop(&mut self) {
            let mut st = self
                .shared
                .queue_mu
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if !self.clean_shutdown && st.io_error.is_none() {
                st.io_error = Some(StoredIoError::from_io(&std::io::Error::other(
                    "WAL worker thread terminated unexpectedly",
                )));
                self.shared.poisoned.store(true, Ordering::Release);
            }
            #[cfg(test)]
            {
                st.worker_busy = false;
                st.worker_exited = true;
            }
            self.shared.commit_cv.notify_all();
            self.shared.space_cv.notify_all();
        }
    }
    let mut exit_guard = WorkerExitGuard {
        shared: &shared,
        clean_shutdown: false,
    };

    let mut file_bytes: u64 = FILE_HEADER_SIZE as u64;
    let mut last_synced_file_bytes: u64 = FILE_HEADER_SIZE as u64;
    let mut batch = ChunkSummary::default();
    let mut local_q: VecDeque<WorkItem> = VecDeque::with_capacity(128);
    let mut pending_chunks: Vec<SealedChunk> = Vec::with_capacity(64);
    let mut pending_headers: Vec<[u8; FRAME_HEADER_SIZE]> = Vec::with_capacity(64);
    let mut st_stats = SyncStats::default();
    // Shared with the writeback thread, which may still hold a range of a rolled-over file.
    let mut file = Arc::new(file);
    let mut file_gen: u64 = 0;
    let mut writeback = WritebackState::new();

    loop {
        {
            let mut st = shared.queue_mu.lock().unwrap();
            #[cfg(test)]
            if st.worker_busy {
                st.worker_busy = false;
                shared.commit_cv.notify_all();
            }
            while st.queue.is_empty() {
                st = shared.worker_cv.wait(st).unwrap();
            }
            #[cfg(test)]
            {
                st.worker_busy = true;
            }
            std::mem::swap(&mut st.queue, &mut local_q);
        }

        let mut shutdown = false;

        while let Some(item) = local_q.pop_front() {
            match item {
                WorkItem::Chunk(chunk) => {
                    batch.push(chunk.payload_crc);
                    pending_chunks.push(chunk);
                    // Flush eagerly at the end of `local_q` for write-ahead, or at 31 chunks so
                    // `31 * 2 + 1 = 63` iovecs stay within `MAX_IOV` (64) in one `writev(2)`.
                    let should_flush = local_q.is_empty() || pending_chunks.len() >= 31;
                    if should_flush
                        && let Err(err) = flush_chunks(
                            &shared,
                            &file,
                            file_salt,
                            &mut pending_chunks,
                            &mut pending_headers,
                            None,
                            &mut file_bytes,
                            &mut st_stats,
                        )
                    {
                        shared.signal_io_error(&err);
                        return;
                    }
                    if should_flush {
                        post_writeback_if_due(&shared, &file, file_gen, file_bytes, &mut writeback);
                    }
                }
                WorkItem::Commit { lsn } => {
                    let Ok(chunk_count) = u32::try_from(batch.count) else {
                        shared.signal_io_error(&std::io::Error::other(
                            "WAL batch chunk count exceeds u32::MAX",
                        ));
                        return;
                    };
                    let commit_frame = CommitPayload {
                        lsn,
                        chunk_count,
                        chunks_crc: batch.crc,
                    }
                    .encode_frame(file_salt);

                    if let Err(err) = flush_chunks(
                        &shared,
                        &file,
                        file_salt,
                        &mut pending_chunks,
                        &mut pending_headers,
                        Some(&commit_frame),
                        &mut file_bytes,
                        &mut st_stats,
                    ) {
                        shared.signal_io_error(&err);
                        return;
                    }
                    batch = ChunkSummary::default();

                    let s0 = if shared.collect_sync_stats {
                        Some(Instant::now())
                    } else {
                        None
                    };
                    if let Err(err) = sync_file(&file, shared.full_fsync) {
                        // Best-effort truncate back to the last durably synced commit offset before
                        // poisoning so a still-writable filesystem drops the unacked commit frame
                        // from the kernel page cache (reducing non-reboot restart replay on Linux).
                        // If the filesystem went read-only or the host crashed beforehand, this is
                        // a no-op and callers must still treat EIO as a storage fault.
                        let _ = set_len(&file, last_synced_file_bytes);
                        shared.signal_io_error(&err);
                        return;
                    }
                    last_synced_file_bytes = file_bytes;
                    writeback.after_commit(file_bytes, shared.page_size);
                    if let Some(s0) = s0 {
                        st_stats.fdatasync = s0.elapsed();
                    }
                    if shared.writeback_bytes != 0 {
                        shared
                            .writeback
                            .start_epoch(file_gen, file_bytes, &mut st_stats);
                    }

                    let synced_lsn = lsn + 1;
                    // Publish before waking `sync()` and before post-commit rollover adds
                    // `FILE_HEADER_SIZE` to `disk_bytes_out`, so `sync_and_snapshot` sees exact
                    // WAL bytes covered by this commit.
                    shared.synced_disk_bytes.store(
                        shared.disk_bytes_out.load(Ordering::Relaxed),
                        Ordering::Release,
                    );
                    {
                        let mut st = shared.queue_mu.lock().unwrap();
                        st.synced_lsn = synced_lsn;
                        if shared.collect_sync_stats {
                            st.writer_stats = st_stats;
                            st_stats = SyncStats::default();
                        }
                        shared.commit_cv.notify_all();
                    }

                    // Roll over WAL file if threshold exceeded.
                    if file_bytes >= shared.file_size_threshold {
                        match create_wal_file(&shared.dir, synced_lsn, shared.full_fsync) {
                            Ok((next_file, next_salt)) => {
                                file = Arc::new(next_file);
                                file_gen += 1;
                                file_salt = next_salt;
                                file_bytes = FILE_HEADER_SIZE as u64;
                                last_synced_file_bytes = FILE_HEADER_SIZE as u64;
                                writeback = WritebackState::new();
                                if shared.writeback_bytes != 0 {
                                    shared.writeback.start_file(file_gen);
                                }
                                shared
                                    .disk_bytes_out
                                    .fetch_add(FILE_HEADER_SIZE as u64, Ordering::Release);
                                if let Some(ref cb) = shared.wal_grew_cb {
                                    cb();
                                }
                            }
                            Err(Error::Io(err)) => {
                                shared.signal_io_error(&err);
                                return;
                            }
                            Err(other) => {
                                shared.signal_io_error(&std::io::Error::other(other.to_string()));
                                return;
                            }
                        }
                    }
                }
                WorkItem::Shutdown => {
                    shutdown = true;
                    break;
                }
                #[cfg(test)]
                WorkItem::PanicForTest(gate) => {
                    if let Some(gate) = gate {
                        let (mu, cv) = &*gate;
                        let mut go = mu.lock().unwrap();
                        while !*go {
                            go = cv.wait(go).unwrap();
                        }
                    }
                    panic!("injected WAL worker panic for test");
                }
            }
        }

        if shutdown {
            // Discard any uncommitted trailing chunks cleanly.
            for c in pending_chunks.drain(..) {
                shared.return_buf(c.data);
            }
            exit_guard.clean_shutdown = true;
            return;
        }
    }
}

/// Early-writeback position in the active WAL file, owned by the WAL worker.
struct WritebackState {
    /// Offset up to which writeback has been posted (page-aligned).
    off: u64,
}

impl WritebackState {
    /// State for a new WAL file, whose header was synced at creation.
    fn new() -> Self {
        Self { off: 0 }
    }

    fn after_commit(&mut self, file_bytes: u64, page_size: u64) {
        self.off = file_bytes & !(page_size - 1);
    }
}

/// Posts the whole pages in `[wb.off, file_bytes)` to the writeback thread once at least
/// `shared.writeback_bytes` are pending. The page still being appended stays out of the range,
/// so the next `writev` does not wait on a page under writeback.
fn post_writeback_if_due(
    shared: &Shared,
    file: &Arc<File>,
    file_gen: u64,
    file_bytes: u64,
    wb: &mut WritebackState,
) {
    if shared.writeback_bytes == 0 {
        return;
    }
    let end = file_bytes & !(shared.page_size - 1);
    if end - wb.off < shared.writeback_bytes {
        return;
    }
    shared.writeback.post(WritebackRange {
        file: Arc::clone(file),
        file_gen,
        off: wb.off,
        end,
    });
    wb.off = end;
}

/// A page-aligned range of a WAL file to start writeback on.
struct WritebackRange {
    file: Arc<File>,
    /// Rollover count of `file`, to tell its ranges from those of a later file.
    file_gen: u64,
    off: u64,
    end: u64,
}

/// One-slot mailbox between the WAL worker and the `ramdb-wal-wb` thread.
///
/// `mu` is a leaf lock: it is never held together with `queue_mu`, across a syscall, or
/// across a join. A `WritebackRange` taken out of the slot is dropped after the unlock, so a
/// file `close` never runs under `mu`.
struct WritebackShared {
    mu: Mutex<WritebackMailbox>,
    cv: Condvar,
    #[cfg(test)]
    gate: Mutex<Option<Arc<TestGate>>>,
}

struct WritebackMailbox {
    req: Option<WritebackRange>,
    /// A call is in progress.
    #[cfg(test)]
    busy: bool,
    /// Shutdown: the thread exits and posts are dropped.
    stopped: bool,
    /// Rollover count of the active WAL file.
    file_gen: u64,
    /// Offset where the current epoch's bytes begin in the active WAL file.
    epoch_start: u64,
    /// `SyncStats::writeback_bytes` of the current epoch.
    epoch_bytes: u64,
    /// `SyncStats::writeback` of the current epoch, in nanoseconds.
    epoch_call_ns: u64,
}

impl WritebackShared {
    fn new() -> Self {
        Self {
            mu: Mutex::new(WritebackMailbox {
                req: None,
                #[cfg(test)]
                busy: false,
                stopped: false,
                file_gen: 0,
                epoch_start: FILE_HEADER_SIZE as u64,
                epoch_bytes: 0,
                epoch_call_ns: 0,
            }),
            cv: Condvar::new(),
            #[cfg(test)]
            gate: Mutex::new(None),
        }
    }

    /// Puts `range` in the slot, or extends the pending range to its end. The slot only holds
    /// ranges of the current epoch, which are all in the active file.
    fn post(&self, range: WritebackRange) {
        let mut st = self.mu.lock().unwrap();
        if st.stopped {
            drop(st);
            return;
        }
        let extra = match st.req.as_mut() {
            Some(r) => {
                debug_assert!(r.file_gen == range.file_gen && r.end <= range.off);
                r.end = range.end;
                Some(range)
            }
            None => {
                st.req = Some(range);
                None
            }
        };
        self.cv.notify_all();
        drop(st);
        drop(extra);
    }

    /// Called by the WAL worker after a commit's sync: drops the pending range, whose pages
    /// that sync made durable, moves this epoch's counters into `stats`, and starts the next
    /// epoch at `file_bytes`.
    fn start_epoch(&self, file_gen: u64, file_bytes: u64, stats: &mut SyncStats) {
        let synced = {
            let mut st = self.mu.lock().unwrap();
            debug_assert_eq!(st.file_gen, file_gen);
            stats.writeback_bytes = std::mem::take(&mut st.epoch_bytes) as usize;
            stats.writeback = Duration::from_nanos(std::mem::take(&mut st.epoch_call_ns));
            st.epoch_start = file_bytes;
            let synced = st.req.take();
            // Only `wait_idle` waits for an empty slot.
            #[cfg(test)]
            if synced.is_some() {
                self.cv.notify_all();
            }
            synced
        };
        drop(synced);
    }

    /// Called by the WAL worker after rollover to `file_gen`.
    fn start_file(&self, file_gen: u64) {
        let mut st = self.mu.lock().unwrap();
        st.file_gen = file_gen;
        st.epoch_start = FILE_HEADER_SIZE as u64;
    }

    fn stop(&self) {
        let displaced = {
            let mut st = self.mu.lock().unwrap();
            st.stopped = true;
            self.cv.notify_all();
            st.req.take()
        };
        drop(displaced);
    }

    #[cfg(test)]
    fn wait_idle(&self) {
        let deadline = Instant::now() + TestGate::MAX_HOLD;
        let mut st = self.mu.lock().unwrap();
        while (st.req.is_some() || st.busy) && !st.stopped {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(!left.is_zero(), "ramdb-wal-wb never went idle");
            st = self.cv.wait_timeout(st, left).unwrap().0;
        }
    }
}

/// Body of the `ramdb-wal-wb` thread: starts writeback on posted ranges so that a call that
/// blocks on a full device queue does not hold up the WAL worker.
///
/// A failed call is counted and skipped. It only loses the head start: the commit's
/// `fdatasync` writes the same pages and reports any writeback error the filesystem
/// recorded. Opening the database already checked that the call is allowed.
fn writeback_worker(shared: Arc<Shared>) {
    // Faults injected here need not surface to a caller.
    #[cfg(test)]
    let _best_effort = crate::os::fault::enter_best_effort_cleanup();
    let wb = &shared.writeback;
    loop {
        let range = {
            let mut st = wb.mu.lock().unwrap();
            while st.req.is_none() && !st.stopped {
                st = wb.cv.wait(st).unwrap();
            }
            if st.stopped {
                return;
            }
            #[cfg(test)]
            {
                st.busy = true;
            }
            st.req.take().unwrap()
        };
        #[cfg(test)]
        {
            let gate = wb.gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                gate.pass();
            }
        }
        let t0 = shared.collect_sync_stats.then(Instant::now);
        let res = start_writeback(&range.file, range.off, range.end - range.off);
        let done = t0.map(|t0| (t0.elapsed(), shared.now_ns()));
        if res.is_err() {
            shared.writeback_errors.fetch_add(1, Ordering::Relaxed);
        }
        {
            let mut st = wb.mu.lock().unwrap();
            if let Some((call, done_ns)) = done {
                st.epoch_call_ns += call.as_nanos() as u64;
                // Count only this epoch's bytes, in calls that returned before `sync()` began:
                // the transfer that overlapped the put phase. The WAL worker moves the counters
                // out under `mu` after the commit's sync and before `sync()` clears
                // `sync_begin_ns`; after that, `epoch_start` is past every range already posted.
                let begin_ns = shared.sync_begin_ns.load(Ordering::Relaxed);
                if res.is_ok()
                    && range.file_gen == st.file_gen
                    && (begin_ns == 0 || done_ns < begin_ns)
                {
                    st.epoch_bytes += range.end.saturating_sub(range.off.max(st.epoch_start));
                }
            }
            #[cfg(test)]
            {
                st.busy = false;
                wb.cv.notify_all();
            }
        }
    }
}

/// Test hook that holds a thread at a fixed point until released.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestGate {
    mu: Mutex<GateState>,
    cv: Condvar,
}

#[cfg(test)]
#[derive(Default)]
struct GateState {
    entered: bool,
    released: bool,
    timed_out: bool,
}

#[cfg(test)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
impl TestGate {
    /// Bounded so that a failing test cannot hang the run.
    const MAX_HOLD: Duration = Duration::from_secs(30);

    fn pass(&self) {
        let mut st = self.mu.lock().unwrap();
        st.entered = true;
        self.cv.notify_all();
        let deadline = Instant::now() + Self::MAX_HOLD;
        while !st.released {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                st.timed_out = true;
                return;
            }
            st = self.cv.wait_timeout(st, left).unwrap().0;
        }
    }

    pub(crate) fn wait_entered(&self) {
        let mut st = self.mu.lock().unwrap();
        let deadline = Instant::now() + Self::MAX_HOLD;
        while !st.entered {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(!left.is_zero(), "the gated thread never reached the gate");
            st = self.cv.wait_timeout(st, left).unwrap().0;
        }
    }

    /// A thread is waiting in the gate now.
    pub(crate) fn is_holding(&self) -> bool {
        let st = self.mu.lock().unwrap();
        st.entered && !st.released && !st.timed_out
    }

    pub(crate) fn release(&self) {
        self.mu.lock().unwrap().released = true;
        self.cv.notify_all();
    }
}

#[allow(clippy::too_many_arguments)]
fn flush_chunks(
    shared: &Shared,
    file: &File,
    file_salt: u64,
    pending_chunks: &mut Vec<SealedChunk>,
    pending_headers: &mut Vec<[u8; FRAME_HEADER_SIZE]>,
    commit_frame: Option<&[u8; FRAME_HEADER_SIZE + crate::format::COMMIT_PAYLOAD_SIZE]>,
    file_bytes: &mut u64,
    st_stats: &mut SyncStats,
) -> std::io::Result<()> {
    if pending_chunks.is_empty() && commit_frame.is_none() {
        return Ok(());
    }

    let collect = shared.collect_sync_stats;
    let t0_ns = if collect { shared.now_ns() } else { 0 };
    let t0 = if collect { Some(Instant::now()) } else { None };

    pending_headers.clear();
    let mut payload_bytes = 0usize;
    let mut total_wire_bytes = 0usize;

    for chunk in pending_chunks.iter() {
        payload_bytes += chunk.data.len();
        total_wire_bytes += FRAME_HEADER_SIZE + chunk.data.len();
        pending_headers.push(
            FrameHeader {
                kind: FrameKind::DataChunk,
                payload_len: chunk.data.len() as u32,
                payload_crc: chunk.payload_crc,
            }
            .encode(file_salt),
        );
    }

    let mut slices: Vec<&[u8]> =
        Vec::with_capacity(pending_chunks.len() * 2 + usize::from(commit_frame.is_some()));
    for (hdr, chunk) in pending_headers.iter().zip(pending_chunks.iter()) {
        slices.push(hdr.as_slice());
        slices.push(chunk.data.as_slice());
    }
    if let Some(cf) = commit_frame {
        slices.push(cf.as_slice());
        total_wire_bytes += cf.len();
    }

    write_all_vectored(file, &slices)?;
    *file_bytes += total_wire_bytes as u64;
    shared
        .disk_bytes_out
        .fetch_add(total_wire_bytes as u64, Ordering::Release);

    if collect {
        let t1_ns = shared.now_ns();
        let dur = t0.unwrap().elapsed();
        let begin_ns = shared.sync_begin_ns.load(Ordering::Relaxed);
        if payload_bytes > 0 {
            if begin_ns == 0 || t1_ns <= begin_ns {
                st_stats.bytes_early += payload_bytes;
            } else if t0_ns < begin_ns {
                st_stats.bytes_early += payload_bytes;
                st_stats.inflight += Duration::from_nanos(t1_ns - begin_ns);
            } else {
                st_stats.bytes_synced += payload_bytes;
                st_stats.chunks_synced += pending_chunks.len();
                st_stats.write += dur;
            }
        } else {
            st_stats.write += dur;
        }
    }

    // Release chunk buffers back to pool and unblock any backpressured producers.
    if payload_bytes > 0 {
        shared
            .bytes_out
            .fetch_add(payload_bytes as u64, Ordering::Release);
        {
            let mut st = shared.queue_mu.lock().unwrap();
            st.queued_bytes = st.queued_bytes.saturating_sub(payload_bytes);
            shared.space_cv.notify_all();
        }
    }
    for chunk in pending_chunks.drain(..) {
        shared.return_buf(chunk.data);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::error::Error;
    use crate::os::fault::{FaultGuard, FaultSpec};
    use crate::{Config, Database};
    use std::sync::Arc;

    #[cfg(target_os = "linux")]
    use super::TestGate;
    use super::{WritebackRange, WritebackShared};

    fn fresh_dir(name: &str) -> PathBuf {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("ramdb-wal-fault-{name}-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn terminal_lsn_sync_leaves_heads_and_timing_untouched() {
        let _io = crate::os::fault::io_test_lock();
        let dir = fresh_dir("terminal-lsn");
        fs::create_dir(&dir).unwrap();
        let wal =
            super::WalWriter::start(&dir, u64::MAX, 1, 1024, 0, 0, true, false, None).unwrap();
        // Seed a head directly to isolate sync's precondition from public write validation.
        wal.lock_head(0).append_remove(b"key").unwrap();
        let before = wal.heads[0].0.lock().unwrap().buf.clone();
        assert!(!before.is_empty());
        assert!(matches!(wal.sync(), Err(Error::InvalidArgument(_))));
        assert_eq!(wal.heads[0].0.lock().unwrap().buf, before);
        assert_eq!(wal.shared.sync_begin_ns.load(Ordering::Relaxed), 0);
        drop(wal);
        fs::remove_dir_all(dir).unwrap();
    }

    /// Write-ahead seals one 4 KiB chunk per put (see `put_chunks`).
    #[cfg(target_os = "linux")]
    fn writeback_cfg(writeback_bytes: usize) -> Config {
        Config {
            lock_shards: 16,
            write_heads: 4,
            wal_file_threshold: 1 << 30,
            wal_write_ahead_bytes: 4096,
            wal_writeback_bytes: writeback_bytes,
            collect_sync_stats: true,
            full_fsync: false,
            ..Config::default()
        }
    }

    /// WAL bytes of one `put_chunks` record: frame header + record header + key + value.
    #[cfg(target_os = "linux")]
    const CHUNK_WIRE_BYTES: u64 = crate::format::FRAME_HEADER_SIZE as u64 + 4096;

    /// Puts `n` records whose WAL chunks are 4 KiB each, waiting after each put so the WAL thread
    /// writes every chunk on the write-ahead path (chunks queued together with `Commit` never
    /// start writeback). Returns the first put error.
    #[cfg(target_os = "linux")]
    fn put_chunks(epoch: &crate::Epoch<'_>, first_key: u64, n: u64) -> crate::Result<()> {
        let mut w = epoch.writer();
        for k in first_key..first_key + n {
            w.put(&k.to_le_bytes(), &[0xA5; 4096 - 16])?;
            epoch.wait_for_wal_idle();
        }
        Ok(())
    }

    /// Number of `put_chunks` records that write at least `pages` whole pages.
    #[cfg(target_os = "linux")]
    fn chunks_for_pages(pages: u64) -> u64 {
        (pages * crate::os::page_size()).div_ceil(CHUNK_WIRE_BYTES) + 1
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn early_writeback_starts_only_once_threshold_is_reached() {
        let page = crate::os::page_size();
        let dir = fresh_dir("writeback-threshold");
        let guard = FaultGuard::disarmed();
        let mut db = Database::open(&dir, writeback_cfg(3 * page as usize)).unwrap();
        // Epoch 1 stays below three pages: no writeback.
        let below = 2 * page / CHUNK_WIRE_BYTES;
        let epoch = db.begin_epoch();
        put_chunks(&epoch, 0, below).unwrap();
        assert_eq!(epoch.sync().unwrap(), 1);
        let stats = db.last_sync_stats().unwrap();
        // Pins `CHUNK_WIRE_BYTES`: one 4096 B payload (+ 16 B frame header) per put.
        assert_eq!(
            stats.bytes_early + stats.bytes_synced,
            below as usize * 4096
        );
        assert_eq!(stats.writeback_bytes, 0);
        // Epoch 2 crosses it. Writeback counts only this epoch's bytes, from where epoch 1's
        // commit ended up to the last whole page submitted, which is less than one threshold
        // short of the last whole page written.
        let epoch_start = fs::metadata(dir.join("0.log")).unwrap().len();
        let above = chunks_for_pages(5);
        let epoch = db.begin_epoch();
        put_chunks(&epoch, 1000, above).unwrap();
        assert_eq!(epoch.sync().unwrap(), 2);
        let wb = db.last_sync_stats().unwrap().writeback_bytes as u64;
        let max = ((epoch_start + above * CHUNK_WIRE_BYTES) & !(page - 1)) - epoch_start;
        assert!(wb <= max, "writeback_bytes={wb} max={max}");
        assert!(wb > max - 3 * page, "writeback_bytes={wb} max={max}");
        drop(db);
        drop(guard);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn early_writeback_off_or_unreachable_makes_no_call() {
        for writeback_bytes in [0, usize::MAX] {
            let dir = fresh_dir("writeback-off");
            let guard = FaultGuard::disarmed();
            let mut db = Database::open(&dir, writeback_cfg(writeback_bytes)).unwrap();
            // Counts any call after the open-time check.
            guard.set(Some(FaultSpec::FailWriteback {
                skip: 0,
                raw_os_error: libc::EIO,
            }));
            // Two epochs: the second starts from a non-zero writeback offset.
            for lsn in 1..=2u64 {
                let epoch = db.begin_epoch();
                put_chunks(&epoch, lsn * 1000, chunks_for_pages(3)).unwrap();
                assert_eq!(epoch.sync().unwrap(), lsn);
                assert_eq!(db.last_sync_stats().unwrap().writeback_bytes, 0);
            }
            assert_eq!(guard.fired_count(), 0);
            drop(db);
            drop(guard);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn failed_early_writeback_is_counted_and_the_commit_completes() {
        let page = crate::os::page_size() as usize;
        let dir = fresh_dir("writeback-eio");
        let guard = FaultGuard::disarmed();
        let mut db = Database::open(&dir, writeback_cfg(page)).unwrap();
        guard.set(Some(FaultSpec::FailWriteback {
            skip: 0,
            raw_os_error: libc::EIO,
        }));
        let epoch = db.begin_epoch();
        put_chunks(&epoch, 100, chunks_for_pages(3)).unwrap();
        assert_eq!(epoch.sync().unwrap(), 1);
        // The fault fails the first call only; the thread goes on with the later ones.
        assert_eq!(guard.fired_count(), 1);
        assert_eq!(db.stats().wal_writeback_errors, 1);
        assert!(db.last_sync_stats().unwrap().writeback_bytes > 0);
        guard.set(None);
        drop(db);

        let reopened = Database::open(&dir, writeback_cfg(page)).unwrap();
        assert_eq!(reopened.stats().current_lsn, 1);
        assert_eq!(reopened.stats().wal_writeback_errors, 0);
        assert!(reopened.get(&100u64.to_le_bytes()).is_some());
        drop(reopened);
        drop(guard);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn open_fails_when_early_writeback_is_denied() {
        let page = crate::os::page_size() as usize;
        let dir = fresh_dir("writeback-denied");
        let guard = FaultGuard::disarmed();
        let deny = || {
            guard.set(Some(FaultSpec::FailWriteback {
                skip: 0,
                raw_os_error: libc::EPERM,
            }))
        };
        let assert_denied = |res: crate::error::Result<Database>| match res {
            Err(Error::Io(e)) => assert_eq!(e.raw_os_error(), Some(libc::EPERM)),
            Err(e) => panic!("unexpected error: {e:?}"),
            Ok(_) => panic!("open succeeded although writeback is denied"),
        };

        deny();
        assert_denied(Database::open(&dir, writeback_cfg(page)));
        assert_eq!(guard.fired_count(), 1);
        let has_log = fs::read_dir(&dir)
            .unwrap()
            .any(|e| e.unwrap().path().extension().is_some_and(|x| x == "log"));
        assert!(!has_log, "a denied open created a WAL file");

        // Writeback 0 makes no call.
        deny();
        let mut db = Database::open(&dir, writeback_cfg(0)).unwrap();
        assert_eq!(guard.fired_count(), 0);
        for lsn in 1..=2u64 {
            let epoch = db.begin_epoch();
            epoch.writer().put(&lsn.to_le_bytes(), b"v").unwrap();
            assert_eq!(epoch.sync().unwrap(), lsn);
        }
        drop(db);

        // The check runs before `open_truncate` discards any history.
        deny();
        assert_denied(Database::open_truncate(&dir, 1, writeback_cfg(page)));
        guard.set(None);
        let db = Database::open(&dir, writeback_cfg(0)).unwrap();
        assert_eq!(db.stats().current_lsn, 2);
        assert!(db.get(&2u64.to_le_bytes()).is_some());
        drop(db);
        drop(guard);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Puts `n` 4 KiB-chunk records like `put_chunks`, but waits only for the WAL worker, not
    /// the writeback thread.
    #[cfg(target_os = "linux")]
    fn put_chunks_worker_only(epoch: &crate::Epoch<'_>, first_key: u64, n: u64) {
        let mut w = epoch.writer();
        for k in first_key..first_key + n {
            w.put(&k.to_le_bytes(), &[0xA5; 4096 - 16]).unwrap();
            epoch.db.inner.wal.wait_for_worker_idle();
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn blocked_writeback_call_does_not_delay_commit() {
        let page = crate::os::page_size();
        let dir = fresh_dir("writeback-blocked");
        let guard = FaultGuard::disarmed();
        let mut db = Database::open(&dir, writeback_cfg(page as usize)).unwrap();
        let gate = Arc::new(TestGate::default());
        db.inner.wal.set_writeback_gate(Some(Arc::clone(&gate)));
        let epoch = db.begin_epoch();
        put_chunks_worker_only(&epoch, 0, chunks_for_pages(2));
        gate.wait_entered();
        // More ranges while the call is held: they merge into the one slot.
        put_chunks_worker_only(&epoch, 1000, chunks_for_pages(4));
        assert_eq!(epoch.sync().unwrap(), 1);
        assert!(gate.is_holding(), "sync() waited for the writeback call");
        // No call returned before `sync()` began; queued ranges do not count.
        assert_eq!(db.last_sync_stats().unwrap().writeback_bytes, 0);
        // Shutdown stops the mailbox while the call is held, then waits for the call and joins
        // the writeback thread: `drop(db)` must not return while the call is still held.
        let inner = Arc::clone(&db.inner);
        let dropped = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while !inner.wal.shared.writeback.mu.lock().unwrap().stopped {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "shutdown never stopped"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                // A shutdown that skips the join returns well within this window.
                std::thread::sleep(std::time::Duration::from_millis(100));
                let early = dropped.load(Ordering::SeqCst);
                gate.release();
                assert!(!early, "shutdown returned while the call was held");
            });
            drop(db);
            dropped.store(true, Ordering::SeqCst);
        });
        // The joined writeback thread no longer holds the shared state.
        assert_eq!(Arc::strong_count(&inner.wal.shared), 1);
        drop(inner);
        let reopened = Database::open(&dir, writeback_cfg(page as usize)).unwrap();
        assert_eq!(reopened.stats().current_lsn, 1);
        drop(reopened);
        drop(guard);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn writeback_mailbox_merges_ranges_and_drops_them_at_commit() {
        let range = |off, end| WritebackRange {
            file: Arc::new(fs::File::open("/dev/null").unwrap()),
            file_gen: 0,
            off,
            end,
        };
        let wb = WritebackShared::new();
        let slot = |wb: &WritebackShared| {
            let st = wb.mu.lock().unwrap();
            st.req.as_ref().map(|r| (r.off, r.end))
        };
        wb.post(range(0, 4096));
        wb.post(range(4096, 12288));
        assert_eq!(slot(&wb), Some((0, 12288)));
        // The commit's sync made the pending pages durable.
        wb.start_epoch(0, 12300, &mut super::SyncStats::default());
        assert_eq!(slot(&wb), None);
        wb.post(range(12288, 16384));
        assert_eq!(slot(&wb), Some((12288, 16384)));
        wb.stop();
        assert_eq!(slot(&wb), None);
        wb.post(range(16384, 20480));
        assert_eq!(slot(&wb), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn early_writeback_restarts_from_offset_zero_after_rollover() {
        let page = crate::os::page_size();
        let dir = fresh_dir("writeback-rollover");
        let guard = FaultGuard::disarmed();
        let cfg = Config {
            // Each epoch alone crosses the threshold, so every commit rolls over to a new file.
            wal_file_threshold: 2 * page,
            ..writeback_cfg(page as usize)
        };
        let n = chunks_for_pages(3);
        let mut db = Database::open(&dir, cfg).unwrap();
        for lsn in 1..=3u64 {
            let epoch = db.begin_epoch();
            put_chunks(&epoch, lsn * 1000, n).unwrap();
            assert_eq!(epoch.sync().unwrap(), lsn);
            db.wait_for_background_idle();
            // A stale offset from the previous file would underflow (debug) or submit a huge
            // range (release) and break the upper bound.
            let wb = db.last_sync_stats().unwrap().writeback_bytes as u64;
            assert!(
                wb >= page && wb <= n * CHUNK_WIRE_BYTES,
                "writeback_bytes={wb}"
            );
        }
        assert!(dir.join("2.log").exists());
        drop(db);
        drop(guard);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn enospc_mid_commit_torn_write_poisons_and_reopens_to_prior_lsn() {
        let dir = fresh_dir("enospc-mid");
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
        let reader = db.reader();

        // Commit LSN 1 cleanly.
        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"k1", b"committed-v1").unwrap();
            assert_eq!(epoch.sync().unwrap(), 1);
        }
        assert_eq!(
            reader.get(b"k1").as_deref(),
            Some(b"committed-v1".as_slice())
        );

        // Inject ENOSPC with a 29-byte partial torn write on LSN 2's WAL flush.
        guard.set(Some(FaultSpec::FailWrite {
            skip: 0,
            partial_bytes: Some(29),
            raw_os_error: libc::ENOSPC,
        }));
        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"k1", b"uncommitted-v2").unwrap();
            w.put(b"k2", b"only-in-failed-epoch").unwrap();
            let err = epoch.sync().unwrap_err();
            match err {
                Error::Io(io_err) => assert_eq!(io_err.raw_os_error(), Some(libc::ENOSPC)),
                other => panic!("expected Error::Io(ENOSPC), got {other:?}"),
            }
        }

        // In-process Reader must never observe failed epoch 2.
        assert_eq!(db.stats().current_lsn, 1);
        assert_eq!(
            reader.get(b"k1").as_deref(),
            Some(b"committed-v1".as_slice())
        );
        assert_eq!(reader.get(b"k2"), None);

        // Writer is permanently poisoned; further writes and syncs must fail.
        guard.set(None);
        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            assert!(matches!(w.put(b"k3", b"after-poison"), Err(Error::Io(_))));
            assert!(matches!(epoch.sync(), Err(Error::Io(_))));
        }
        drop(reader);
        drop(db);

        // Reopen must cleanly truncate the torn partial write and recover LSN 1.
        let mut reopened = Database::open(&dir, cfg).unwrap();
        assert_eq!(reopened.stats().current_lsn, 1);
        assert_eq!(
            reopened.get(b"k1").as_deref(),
            Some(b"committed-v1".as_slice())
        );
        assert_eq!(reopened.get(b"k2"), None);

        // New writes succeed cleanly after recovery.
        {
            let epoch = reopened.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"k2", b"post-recovery").unwrap();
            assert_eq!(epoch.sync().unwrap(), 2);
        }
        drop(reopened);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn eio_on_fdatasync_poisons_in_process_and_recovers_consistently() {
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
        let reader = db.reader();

        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"acct", b"100").unwrap();
            assert_eq!(epoch.sync().unwrap(), 1);
        }
        let lsn1_wal_len = fs::metadata(dir.join("0.log")).unwrap().len();

        // Inject EIO on fdatasync for LSN 2 (after chunks + commit frame are written).
        guard.set(Some(FaultSpec::FailSyncFile {
            skip: 0,
            raw_os_error: libc::EIO,
        }));
        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"acct", b"200").unwrap();
            let err = epoch.sync().unwrap_err();
            match err {
                Error::Io(io_err) => assert_eq!(io_err.raw_os_error(), Some(libc::EIO)),
                other => panic!("expected Error::Io(EIO), got {other:?}"),
            }
        }

        // In-process committed LSN did not advance; reader stays on LSN 1.
        assert_eq!(db.stats().current_lsn, 1);
        assert_eq!(reader.get(b"acct").as_deref(), Some(b"100".as_slice()));
        // Best-effort truncation rolled the active WAL back to the last synced commit offset.
        assert_eq!(fs::metadata(dir.join("0.log")).unwrap().len(), lsn1_wal_len);
        guard.set(None);
        drop(reader);
        drop(db);

        // Because the unacked commit frame was truncated before poisoning on a writable FS,
        // reopen cleanly recovers LSN 1 without replaying the failed commit.
        let reopened = Database::open(&dir, cfg.clone()).unwrap();
        assert_eq!(reopened.stats().current_lsn, 1);
        assert_eq!(reopened.stats().torn_tail_bytes_truncated, 0);
        assert_eq!(reopened.get(b"acct").as_deref(), Some(b"100".as_slice()));
        drop(reopened);

        // Also verify EIO on the very first commit of a fresh WAL truncates back to FILE_HEADER_SIZE.
        let dir2 = fresh_dir("eio-sync-first");
        let mut db2 = Database::open(&dir2, cfg.clone()).unwrap();
        guard.set(Some(FaultSpec::FailSyncFile {
            skip: 0,
            raw_os_error: libc::EIO,
        }));
        {
            let epoch = db2.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"k", b"v").unwrap();
            assert!(matches!(epoch.sync(), Err(Error::Io(_))));
        }
        assert_eq!(
            fs::metadata(dir2.join("0.log")).unwrap().len(),
            super::FILE_HEADER_SIZE as u64
        );
        guard.set(None);
        drop(db2);

        let reopened2 = Database::open(&dir2, cfg).unwrap();
        assert_eq!(reopened2.stats().current_lsn, 0);
        assert_eq!(reopened2.get(b"k"), None);
        drop(reopened2);

        // Also verify EIO after a WAL rollover with write-ahead enabled resets
        // `last_synced_file_bytes` on the new WAL and truncates early-flushed chunks.
        let dir3 = fresh_dir("eio-sync-post-rollover-wa");
        let wa_cfg = Config {
            lock_shards: 16,
            write_heads: 4,
            wal_file_threshold: 128,
            wal_write_ahead_bytes: 32,
            full_fsync: false,
            ..Config::default()
        };
        let mut db3 = Database::open(&dir3, wa_cfg.clone()).unwrap();
        {
            let epoch = db3.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"k1", &[b'a'; 128]).unwrap();
            assert_eq!(epoch.sync().unwrap(), 1);
        }
        // Empty LSN 2 serializes behind the async rollover to `1.log` without rolling again
        // (`24 + 32 = 56 < 128`), guaranteeing `1.log` is open and strictly smaller than `0.log`.
        assert_eq!(db3.begin_epoch().sync().unwrap(), 2);
        let log0_len = fs::metadata(dir3.join("0.log")).unwrap().len();
        let log1_lsn2_len = fs::metadata(dir3.join("1.log")).unwrap().len();
        assert!(log1_lsn2_len < log0_len);

        guard.set(Some(FaultSpec::FailSyncFile {
            skip: 0,
            raw_os_error: libc::EIO,
        }));
        {
            let epoch = db3.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"k2", &[b'b'; 64]).unwrap();
            w.put(b"k3", &[b'c'; 64]).unwrap();
            assert!(matches!(epoch.sync(), Err(Error::Io(_))));
        }
        assert_eq!(
            fs::metadata(dir3.join("1.log")).unwrap().len(),
            log1_lsn2_len
        );
        guard.set(None);
        drop(db3);

        let reopened3 = Database::open(&dir3, wa_cfg).unwrap();
        assert_eq!(reopened3.stats().current_lsn, 2);
        assert_eq!(reopened3.stats().torn_tail_bytes_truncated, 0);
        assert_eq!(reopened3.get(b"k2"), None);
        assert_eq!(reopened3.get(b"k3"), None);
        drop(reopened3);

        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&dir2);
        let _ = fs::remove_dir_all(&dir3);
    }

    #[test]
    fn enospc_on_wal_rollover_preserves_committed_epoch_and_reopens_cleanly() {
        let dir = fresh_dir("enospc-rollover");
        let guard = FaultGuard::install(FaultSpec::ShortWrite {
            max_bytes_per_call: usize::MAX,
        });
        guard.set(None);

        // Low threshold so LSN 1 triggers a rollover immediately after commit sync.
        let cfg = Config {
            lock_shards: 16,
            write_heads: 4,
            wal_write_ahead_bytes: 0,
            full_fsync: false,
            wal_file_threshold: 256,
            ..Config::default()
        };

        let mut db = Database::open(&dir, cfg.clone()).unwrap();
        let reader = db.reader();

        // Skip LSN 1's commit write_all_vectored (1 call), then fail the rollover
        // FileHeader write with ENOSPC after a 10-byte partial header write.
        guard.set(Some(FaultSpec::FailWrite {
            skip: 1,
            partial_bytes: Some(10),
            raw_os_error: libc::ENOSPC,
        }));
        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"big-key", &[0xAB; 512]).unwrap();
            // Commit sync succeeded before rollover failed.
            assert_eq!(epoch.sync().unwrap(), 1);
        }
        assert_eq!(
            reader.get(b"big-key").as_deref(),
            Some([0xAB; 512].as_slice())
        );

        // Subsequent epoch must see the poisoned WAL writer from the failed rollover.
        // Keep `guard` armed (it is one-shot and clears itself once rollover fires) so we
        // don't race ahead of the background worker entering `create_wal_file`.
        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            let put_res = w.put(b"next-key", b"must-fail");
            let sync_res = epoch.sync();
            assert!(
                matches!(put_res, Err(Error::Io(_))) || matches!(sync_res, Err(Error::Io(_))),
                "expected poisoned error after rollover ENOSPC: put={put_res:?}, sync={sync_res:?}"
            );
        }
        guard.set(None);
        drop(reader);
        drop(db);

        // Reopen must clean up the 10-byte truncated trailing rollover file and keep LSN 1.
        let reopened = Database::open(&dir, cfg).unwrap();
        assert_eq!(reopened.stats().current_lsn, 1);
        assert_eq!(
            reopened.get(b"big-key").as_deref(),
            Some([0xAB; 512].as_slice())
        );
        assert_eq!(reopened.get(b"next-key"), None);
        drop(reopened);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn eio_on_rollover_sync_dir_poisons_and_reopens_cleanly() {
        let dir = fresh_dir("eio-rollover-syncdir");
        let guard = FaultGuard::install(FaultSpec::ShortWrite {
            max_bytes_per_call: usize::MAX,
        });
        guard.set(None);

        let cfg = Config {
            lock_shards: 16,
            write_heads: 4,
            wal_write_ahead_bytes: 0,
            full_fsync: false,
            wal_file_threshold: 256,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg.clone()).unwrap();

        // Fail sync_dir inside create_wal_file during LSN 1's post-commit rollover.
        guard.set(Some(FaultSpec::FailSyncDir {
            skip: 0,
            raw_os_error: libc::EIO,
        }));
        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"k", &[0x55; 512]).unwrap();
            assert_eq!(epoch.sync().unwrap(), 1);
        }
        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            let put_res = w.put(b"k2", b"v2");
            let sync_res = epoch.sync();
            assert!(
                matches!(put_res, Err(Error::Io(_))) || matches!(sync_res, Err(Error::Io(_))),
                "expected poisoned error after rollover sync_dir EIO: put={put_res:?}, sync={sync_res:?}"
            );
        }
        guard.set(None);
        drop(db);

        let reopened = Database::open(&dir, cfg).unwrap();
        assert_eq!(reopened.stats().current_lsn, 1);
        assert_eq!(reopened.get(b"k").as_deref(), Some([0x55; 512].as_slice()));
        assert_eq!(reopened.get(b"k2"), None);
        drop(reopened);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn dropped_dirty_epoch_preserves_underlying_wal_io_error() {
        let dir = fresh_dir("dirty-epoch-preserves-wal-eio");
        let guard = FaultGuard::install(FaultSpec::FailWrite {
            skip: 0,
            partial_bytes: None,
            raw_os_error: libc::EIO,
        });
        guard.set(None);

        let cfg = Config {
            lock_shards: 16,
            write_heads: 1,
            wal_write_ahead_bytes: 32,
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg).unwrap();

        // Inject EIO on writev; the first write seals & enqueues a write-ahead chunk
        // asynchronously (marking the epoch dirty). Wait deterministically for the WAL worker
        // to observe the injected EIO, verify the next write reports EIO, and drop `epoch`.
        guard.set(Some(FaultSpec::FailWrite {
            skip: 0,
            partial_bytes: None,
            raw_os_error: libc::EIO,
        }));
        {
            let epoch = db.begin_epoch();
            let mut w = epoch.writer();
            w.put(b"k0", &[b'x'; 64]).unwrap();

            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while !epoch.is_wal_poisoned() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out waiting for WAL worker to observe injected EIO"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            assert!(matches!(
                w.put(b"k1", b"y"),
                Err(Error::Io(e)) if e.raw_os_error() == Some(libc::EIO)
            ));
            // Drop dirty `epoch` without calling `sync()`.
        }
        guard.set(None);

        // Underlying WAL EIO must take precedence over Error::Poisoned on subsequent calls.
        assert!(matches!(
            db.sync(),
            Err(Error::Io(e)) if e.raw_os_error() == Some(libc::EIO)
        ));
        assert!(matches!(
            db.put(b"after", b"v"),
            Err(Error::Io(e)) if e.raw_os_error() == Some(libc::EIO)
        ));
        assert!(matches!(
            db.apply_partitions(&[]),
            Err(Error::Io(e)) if e.raw_os_error() == Some(libc::EIO)
        ));
        drop(db);

        // Also verify apply_partitions preserves WAL EIO even when epoch_poisoned is false
        // (e.g., after a failed sync()) for both empty and non-empty batches.
        let dir2 = fresh_dir("apply-partitions-preserves-wal-eio");
        let mut db2 = Database::open(
            &dir2,
            Config {
                lock_shards: 16,
                write_heads: 1,
                full_fsync: false,
                ..Config::default()
            },
        )
        .unwrap();
        db2.put(b"k0", b"v0").unwrap();
        guard.set(Some(FaultSpec::FailSyncFile {
            skip: 0,
            raw_os_error: libc::EIO,
        }));
        assert!(matches!(
            db2.sync(),
            Err(Error::Io(e)) if e.raw_os_error() == Some(libc::EIO)
        ));
        guard.set(None);
        assert!(matches!(
            db2.apply_partitions(&[]),
            Err(Error::Io(e)) if e.raw_os_error() == Some(libc::EIO)
        ));
        let bad_op = [crate::live::PartitionOp::Put {
            key: b"",
            tag: 0,
            value: b"v",
        }];
        assert!(matches!(
            db2.apply_partitions(&[&bad_op]),
            Err(Error::Io(e)) if e.raw_os_error() == Some(libc::EIO)
        ));
        drop(db2);
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&dir2);
    }

    #[test]
    fn worker_panic_poisons_and_wakes_sync_and_backpressured_producer() {
        use std::sync::{Arc, Condvar, Mutex, mpsc};
        use std::thread;
        use std::time::{Duration, Instant};

        use super::{MAX_QUEUED_BYTES, SealedChunk, WalWriter, WorkItem};

        let _io_lock = crate::os::fault::io_test_lock();
        let dir = fresh_dir("worker-panic-wakeup");
        let _ = fs::create_dir_all(&dir);
        let wal = Arc::new(
            WalWriter::start(
                &dir,
                0,
                1,
                64 * 1024 * 1024,
                16 * 1024,
                0,
                false,
                false,
                None,
            )
            .unwrap(),
        );

        // First check: hold the worker on a gate, prove `sync()` is parked in `commit_cv.wait()`,
        // then release the gate so the worker unwinds and wakes `sync()` with `Error::Io`.
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        {
            let mut st = wal.shared.queue_mu.lock().unwrap();
            st.queue
                .push_back(WorkItem::PanicForTest(Some(Arc::clone(&gate))));
            wal.shared.worker_cv.notify_one();
        }
        let (sync_tx, sync_rx) = mpsc::channel();
        let wal_c = Arc::clone(&wal);
        let sync_thread = thread::spawn(move || {
            let _ = sync_tx.send(wal_c.sync());
        });
        let wait_deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if wal.shared.queue_mu.lock().unwrap().commit_waiters == 1 {
                break;
            }
            assert!(
                Instant::now() < wait_deadline,
                "timed out waiting for sync() to park on commit_cv"
            );
            thread::sleep(Duration::from_millis(1));
        }
        {
            let (mu, cv) = &*gate;
            *mu.lock().unwrap() = true;
            cv.notify_all();
        }
        let err = sync_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("sync() must wake promptly after worker panic instead of hanging")
            .expect_err("sync must fail after worker panic");
        sync_thread.join().expect("sync thread must not panic");
        assert!(
            matches!(err, Error::Io(_)),
            "expected Error::Io, got {err:?}"
        );
        assert!(matches!(wal.check_poisoned(), Err(Error::Io(_))));
        drop(wal);
        let _ = fs::remove_dir_all(&dir);

        // Second check: prove a backpressured producer is parked in `space_cv.wait()`, then
        // trigger a worker unwind and verify bounded wakeup with `Error::Io`.
        let dir2 = fresh_dir("worker-panic-space-cv");
        let _ = fs::create_dir_all(&dir2);
        let wal2 = WalWriter::start(
            &dir2,
            0,
            1,
            64 * 1024 * 1024,
            16 * 1024,
            0,
            false,
            false,
            None,
        )
        .unwrap();

        let shared = Arc::clone(&wal2.shared);
        {
            let mut st = shared.queue_mu.lock().unwrap();
            st.queued_bytes = MAX_QUEUED_BYTES;
        }
        let (prod_tx, prod_rx) = mpsc::channel();
        let shared_c = Arc::clone(&shared);
        let prod = thread::spawn(move || {
            let res = shared_c.enqueue_chunk(SealedChunk {
                data: vec![0u8; 64],
                payload_crc: 0,
            });
            let _ = prod_tx.send(res);
        });
        let prod_wait_deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if shared.queue_mu.lock().unwrap().space_waiters == 1 {
                break;
            }
            assert!(
                Instant::now() < prod_wait_deadline,
                "timed out waiting for producer to park on space_cv"
            );
            thread::sleep(Duration::from_millis(1));
        }
        {
            let mut st = shared.queue_mu.lock().unwrap();
            st.queue.push_back(WorkItem::PanicForTest(None));
            shared.worker_cv.notify_one();
        }
        let prod_res = prod_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("backpressured producer must wake promptly after worker panic");
        prod.join().expect("producer thread must not panic");
        assert!(
            matches!(prod_res, Err(Error::Io(_))),
            "backpressured producer must wake with Error::Io, got {prod_res:?}"
        );
        drop(wal2);
        let _ = fs::remove_dir_all(&dir2);
    }
}
