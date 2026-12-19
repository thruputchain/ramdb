use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};

/// Durable file sync.
///
/// Uses `fdatasync(2)` on Linux, `fcntl(F_FULLFSYNC)` (when `full_fsync` is true) or `fsync(2)`
/// on macOS, and `fsync(2)` on other Unix platforms.
pub fn sync_file(file: &File, full_fsync: bool) -> io::Result<()> {
    #[cfg(test)]
    fault::check_sync_file()?;
    sync_file_raw(file, full_fsync)?;
    #[cfg(test)]
    trace::record_sync_file(file);
    Ok(())
}

#[inline]
fn retry_eintr(mut op: impl FnMut() -> libc::c_int) -> io::Result<()> {
    loop {
        let rc = op();
        if rc != -1 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
}

fn sync_file_raw(file: &File, full_fsync: bool) -> io::Result<()> {
    let fd = file.as_raw_fd();
    #[cfg(target_os = "macos")]
    {
        if full_fsync {
            // SAFETY: fd is a valid open file descriptor borrowed from `file`.
            return retry_eintr(|| unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) });
        }
        // SAFETY: fd is a valid open file descriptor borrowed from `file`.
        retry_eintr(|| unsafe { libc::fsync(fd) })
    }

    #[cfg(target_os = "linux")]
    {
        let _ = full_fsync;
        // SAFETY: fd is a valid open file descriptor borrowed from `file`.
        retry_eintr(|| unsafe { libc::fdatasync(fd) })
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = full_fsync;
        // SAFETY: fd is a valid open file descriptor borrowed from `file`.
        retry_eintr(|| unsafe { libc::fsync(fd) })
    }
}

/// Starts asynchronous writeback of `[offset, offset + len)` with
/// `sync_file_range(SYNC_FILE_RANGE_WRITE)`. It does not wait for completion (submission can
/// block while the device queue is full) and does not make data durable.
///
/// Never add `SYNC_FILE_RANGE_WAIT_BEFORE` or `WAIT_AFTER`: a wait reports and consumes the
/// file's writeback error (errseq), so the commit's later `fdatasync` would succeed over lost
/// data. `WRITE` alone leaves the error for `fdatasync` to report.
#[cfg(target_os = "linux")]
pub fn start_writeback(file: &File, offset: u64, len: u64) -> io::Result<()> {
    // Linux reads `nbytes == 0` as "to end of file".
    debug_assert!(len > 0);
    #[cfg(test)]
    fault::check_writeback()?;
    // SAFETY: fd is a valid open file descriptor borrowed from `file`.
    let rc = unsafe {
        libc::sync_file_range(
            file.as_raw_fd(),
            offset as _,
            len as _,
            libc::SYNC_FILE_RANGE_WRITE,
        )
    };
    if rc == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// No-op: early writeback is Linux-only.
#[cfg(not(target_os = "linux"))]
pub fn start_writeback(_file: &File, _offset: u64, _len: u64) -> io::Result<()> {
    Ok(())
}

/// The system page size in bytes.
pub fn page_size() -> u64 {
    // SAFETY: `sysconf` has no preconditions.
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    assert!(
        size > 0 && (size as u64).is_power_of_two(),
        "invalid page size {size}"
    );
    size as u64
}

/// Truncate or extend `file` to `new_len` bytes.
pub fn set_len(file: &File, new_len: u64) -> io::Result<()> {
    #[cfg(test)]
    fault::check_set_len()?;
    file.set_len(new_len)?;
    #[cfg(test)]
    trace::record_truncate(file, new_len);
    Ok(())
}

/// Atomically rename `from` to `to` within the same filesystem.
pub fn rename(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(test)]
    fault::check_rename()?;
    fs::rename(from, to)?;
    #[cfg(test)]
    trace::record_rename(from, to);
    Ok(())
}

/// Unlink a file from disk.
pub fn remove_file(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    fault::check_remove_file()?;
    fs::remove_file(path)?;
    #[cfg(test)]
    trace::record_unlink(path);
    Ok(())
}

/// Record a newly created or truncated-on-open file for test power-loss tracing (no-op outside tests).
#[inline]
pub(crate) fn trace_file_created(path: &Path, file: &File) {
    #[cfg(test)]
    trace::record_file_created(path, file);
    #[cfg(not(test))]
    let _ = (path, file);
}

/// Register an existing file opened for write/sync for test power-loss tracing (no-op outside tests).
#[inline]
pub(crate) fn trace_file_opened(path: &Path, file: &File) {
    #[cfg(test)]
    trace::record_file_opened(path, file);
    #[cfg(not(test))]
    let _ = (path, file);
}

/// Sync a directory entry table to durable storage (`F_FULLFSYNC`/`fsync` on macOS, `fsync` elsewhere).
pub fn sync_dir(dir: &Path, full_fsync: bool) -> io::Result<()> {
    #[cfg(test)]
    fault::check_sync_dir()?;
    sync_dir_raw(dir, full_fsync)?;
    #[cfg(test)]
    trace::record_sync_dir(dir);
    Ok(())
}

fn sync_dir_raw(dir: &Path, full_fsync: bool) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;

    // An existing path supplied to open could be a FIFO. Never wait for a writer.
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NONBLOCK)
        .open(dir)?;
    #[cfg(target_os = "macos")]
    {
        let fd = f.as_raw_fd();
        if full_fsync {
            // SAFETY: fd is a valid open directory fd borrowed from `f`.
            return retry_eintr(|| unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) });
        }
        // SAFETY: fd is a valid open directory fd borrowed from `f`.
        retry_eintr(|| unsafe { libc::fsync(fd) })
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = full_fsync;
        let fd = f.as_raw_fd();
        // SAFETY: fd is a valid open directory fd borrowed from `f`.
        retry_eintr(|| unsafe { libc::fsync(fd) })
    }
}

/// Create `dir` (and any missing ancestors), durably syncing each newly created directory
/// and its parent directory, and return its canonical absolute path so later operations
/// remain unaffected by process `chdir`.
pub fn create_dir_all_durable(dir: &Path, full_fsync: bool) -> io::Result<PathBuf> {
    let abs = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };

    let mut missing = Vec::new();
    let mut cur = abs.as_path();
    while !cur.exists() {
        missing.push(cur.to_path_buf());
        match cur.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => cur = parent,
            _ => break,
        }
    }

    // A prior creator may have stopped after mkdir but before syncing its parent.
    // Publish the deepest existing entry before creating any more descendants.
    let existing = fs::canonicalize(cur)?;
    if let Some(parent) = existing.parent() {
        sync_dir(parent, full_fsync)?;
    }
    for p in missing.iter().rev() {
        create_missing_dir(p, full_fsync)?;
    }

    let canon = if missing.is_empty() {
        existing
    } else {
        fs::canonicalize(&abs)?
    };
    sync_dir(&canon, full_fsync)?;
    Ok(canon)
}

fn create_missing_dir(path: &Path, full_fsync: bool) -> io::Result<()> {
    match fs::create_dir(path) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => {}
        Err(e) => return Err(e),
    }
    // A concurrent mkdir does not guarantee the other creator synced the entry.
    sync_dir(path.parent().unwrap(), full_fsync)
}

/// Atomically create a brand-new leaf directory at `dir` (failing with `AlreadyExists` if
/// `dir` already exists), durably syncing any newly created parents, `dir`'s parent, and
/// `dir` itself, and return its canonical absolute path.
pub fn create_dir_exclusive_durable(dir: &Path, full_fsync: bool) -> io::Result<PathBuf> {
    let abs = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };
    if let Some(parent) = abs.parent()
        && !parent.as_os_str().is_empty()
    {
        create_dir_all_durable(parent, full_fsync)?;
    }
    fs::create_dir(&abs)?;
    if let Some(parent) = abs.parent()
        && !parent.as_os_str().is_empty()
    {
        sync_dir(parent, full_fsync)?;
    }
    sync_dir(&abs, full_fsync)?;
    fs::canonicalize(&abs)
}

/// Advisory exclusive process lock held for the lifetime of a `Database` or `SnapshotWriter`.
pub struct DirLock {
    file: File,
}

impl DirLock {
    pub fn acquire(dir: &Path) -> Result<Self> {
        let lock_path = dir.join("LOCK");
        #[cfg(test)]
        fault::check_open()?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        // SAFETY: file.as_raw_fd() is a valid open file descriptor.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == -1 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EWOULDBLOCK)
                || err.raw_os_error() == Some(libc::EAGAIN)
            {
                return Err(Error::Locked);
            }
            return Err(Error::Io(err));
        }
        Ok(Self { file })
    }

    /// Makes one early-writeback call on the lock file, so a sandbox that denies
    /// `sync_file_range` fails `open` before recovery changes any file.
    pub fn check_writeback(&self) -> Result<()> {
        start_writeback(&self.file, 0, 1).map_err(Error::Io)
    }
}

impl Drop for DirLock {
    fn drop(&mut self) {
        // Explicitly unlock before closing so any concurrent fork/exec child that briefly
        // inherited the open file description cannot keep the advisory lock held past Drop.
        // SAFETY: `self.file` is open for the duration of `drop`.
        unsafe {
            let _ = libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

/// Write a slice of byte buffers to `file` using `writev(2)`, handling short writes
/// and `EINTR` until all bytes are written.
pub fn write_all_vectored(file: &File, slices: &[&[u8]]) -> io::Result<()> {
    #[cfg(test)]
    let trace_off = trace::file_offset_if_active(file);
    #[cfg(test)]
    if let Some(action) = fault::take_write_action() {
        match action {
            fault::WriteAction::Fail {
                partial_bytes,
                raw_os_error,
            } => {
                if let Some(limit) = partial_bytes
                    && limit > 0
                {
                    let _ = write_prefix_raw(file, slices, limit);
                }
                return Err(io::Error::from_raw_os_error(raw_os_error));
            }
            fault::WriteAction::ShortLimit(max_bytes) => {
                write_all_vectored_limited(file, slices, max_bytes)?;
                trace::record_write(file, trace_off, slices);
                return Ok(());
            }
        }
    }
    write_all_vectored_limited(file, slices, usize::MAX)?;
    #[cfg(test)]
    trace::record_write(file, trace_off, slices);
    Ok(())
}

fn write_all_vectored_limited(
    file: &File,
    slices: &[&[u8]],
    max_bytes_per_call: usize,
) -> io::Result<()> {
    const MAX_IOV: usize = 64;
    let fd = file.as_raw_fd();
    let mut idx = 0usize;
    let mut off = 0usize;

    while idx < slices.len() {
        let mut iovs = [libc::iovec {
            iov_base: std::ptr::null_mut(),
            iov_len: 0,
        }; MAX_IOV];
        let mut count = 0usize;
        let mut cur_idx = idx;
        let mut cur_off = off;
        let mut call_budget = max_bytes_per_call;

        while cur_idx < slices.len() && count < MAX_IOV && call_budget > 0 {
            let s = &slices[cur_idx][cur_off..];
            cur_off = 0;
            cur_idx += 1;
            if s.is_empty() {
                continue;
            }
            let take = s.len().min(call_budget);
            iovs[count] = libc::iovec {
                iov_base: s.as_ptr().cast_mut().cast(),
                iov_len: take,
            };
            call_budget -= take;
            count += 1;
        }

        if count == 0 {
            break;
        }

        // SAFETY: `fd` is a valid open descriptor borrowed from `file`; `iovs[..count]`
        // (`count <= MAX_IOV`) point to live byte slices in `slices`, and `writev` only reads
        // through `iov_base`.
        let n = unsafe { libc::writev(fd, iovs.as_ptr(), count as libc::c_int) };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "writev returned 0 bytes written",
            ));
        }

        let mut remaining = n as usize;
        while remaining > 0 && idx < slices.len() {
            let avail = slices[idx].len() - off;
            if remaining < avail {
                off += remaining;
                remaining = 0;
            } else {
                remaining -= avail;
                idx += 1;
                off = 0;
            }
        }
    }

    Ok(())
}

fn fill_random_bytes(bytes: &mut [u8]) -> Result<()> {
    #[cfg(any(target_os = "macos", target_os = "freebsd", target_os = "openbsd"))]
    {
        // SAFETY: `bytes` is a valid writable byte buffer of length `bytes.len()`.
        unsafe {
            libc::arc4random_buf(bytes.as_mut_ptr().cast(), bytes.len());
        }
    }
    #[cfg(target_os = "linux")]
    {
        let mut filled = 0;
        while filled < bytes.len() {
            // SAFETY: slice within `bytes` is valid and writable.
            let n = unsafe {
                libc::getrandom(bytes[filled..].as_mut_ptr().cast(), bytes.len() - filled, 0)
            };
            if n > 0 {
                filled += n as usize;
            } else {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                let mut f = File::open("/dev/urandom")?;
                use std::io::Read;
                f.read_exact(&mut bytes[filled..])?;
                break;
            }
        }
    }
    #[cfg(not(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "linux"
    )))]
    {
        let mut f = File::open("/dev/urandom")?;
        use std::io::Read;
        f.read_exact(bytes)?;
    }
    Ok(())
}

/// Returns two OS-random `u64` words for keying SipHash.
pub fn random_u64_pair() -> Result<(u64, u64)> {
    let mut bytes = [0u8; 16];
    fill_random_bytes(&mut bytes)?;
    let k0 = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
    let k1 = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
    Ok((k0, k1))
}

/// Returns one OS-random `u64` for per-file WAL/snapshot header salting.
pub fn random_u64() -> Result<u64> {
    let mut bytes = [0u8; 8];
    fill_random_bytes(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}

#[cfg(test)]
fn write_prefix_raw(file: &File, slices: &[&[u8]], mut limit: usize) -> io::Result<()> {
    use std::io::Write;
    let mut f = file;
    for s in slices {
        if limit == 0 {
            break;
        }
        let n = s.len().min(limit);
        if n > 0 {
            f.write_all(&s[..n])?;
            limit -= n;
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod fault {
    use std::cell::Cell;
    use std::io;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Mutex, MutexGuard};

    static TEST_SERIAL: Mutex<()> = Mutex::new(());
    static FAULT_ACTIVE: AtomicBool = AtomicBool::new(false);
    static ACTIVE: Mutex<FaultState> = Mutex::new(FaultState::empty());

    thread_local! {
        /// Marks the audited best-effort paths (`cleanup_and_refresh_oldest`, `background_loop`'s
        /// `total_wal_bytes` check and the `ramdb-wal-wb` thread) whose I/O errors are
        /// intentionally absorbed rather than surfaced to foreground writers.
        static IN_BEST_EFFORT_CLEANUP: Cell<bool> = const { Cell::new(false) };
    }

    pub(crate) struct BestEffortCleanupGuard {
        prev: bool,
    }

    impl Drop for BestEffortCleanupGuard {
        fn drop(&mut self) {
            IN_BEST_EFFORT_CLEANUP.with(|c| c.set(self.prev));
        }
    }

    #[inline]
    pub(crate) fn enter_best_effort_cleanup() -> BestEffortCleanupGuard {
        let prev = IN_BEST_EFFORT_CLEANUP.with(|c| c.replace(true));
        BestEffortCleanupGuard { prev }
    }

    #[repr(u8)]
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum FaultOpKind {
        Write = 0,
        SyncFile = 1,
        SyncDir = 2,
        RemoveFile = 3,
        SetLen = 4,
        Rename = 5,
        Open = 6,
        ReadDir = 7,
        Read = 8,
        Writeback = 9,
    }

    impl FaultOpKind {
        pub(crate) const fn bit(self) -> u16 {
            1u16 << (self as u8)
        }
    }

    struct FaultState {
        spec: Option<FaultSpec>,
        ops_seen: usize,
        fired_count: usize,
        first_fired_op: Option<FaultOpKind>,
        foreground_fault_fired: bool,
        best_effort_op_mask: u16,
    }

    impl FaultState {
        const fn empty() -> Self {
            Self {
                spec: None,
                ops_seen: 0,
                fired_count: 0,
                first_fired_op: None,
                foreground_fault_fired: false,
                best_effort_op_mask: 0,
            }
        }

        fn reset(&mut self, spec: Option<FaultSpec>) {
            self.spec = spec;
            self.ops_seen = 0;
            self.fired_count = 0;
            self.first_fired_op = None;
            self.foreground_fault_fired = false;
            self.best_effort_op_mask = 0;
            FAULT_ACTIVE.store(spec.is_some(), Ordering::Release);
        }

        fn record_op(&mut self, _kind: FaultOpKind) {
            self.ops_seen += 1;
        }

        fn note_fired(&mut self, kind: FaultOpKind) {
            self.fired_count += 1;
            if self.first_fired_op.is_none() {
                self.first_fired_op = Some(kind);
            }
            if IN_BEST_EFFORT_CLEANUP.with(Cell::get) {
                self.best_effort_op_mask |= kind.bit();
            } else {
                self.foreground_fault_fired = true;
            }
        }
    }

    #[derive(Clone, Copy, Debug)]
    pub(crate) enum FaultSpec {
        FailWrite {
            skip: usize,
            partial_bytes: Option<usize>,
            raw_os_error: i32,
        },
        ShortWrite {
            max_bytes_per_call: usize,
        },
        FailSyncFile {
            skip: usize,
            raw_os_error: i32,
        },
        FailSyncDir {
            skip: usize,
            raw_os_error: i32,
        },
        FailRemoveFile {
            skip: usize,
            raw_os_error: i32,
        },
        #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
        FailWriteback {
            skip: usize,
            raw_os_error: i32,
        },
        /// SQLite-style Nth-operation fault: skips `skip` hooked I/O operations across all op
        /// kinds, then fails the next op (and every subsequent op when `persistent == true`)
        /// with `raw_os_error`. On `Write`, optionally writes `partial_write_bytes` before error.
        FailNth {
            skip: usize,
            persistent: bool,
            partial_write_bytes: Option<usize>,
            raw_os_error: i32,
        },
    }

    pub(crate) enum WriteAction {
        Fail {
            partial_bytes: Option<usize>,
            raw_os_error: i32,
        },
        ShortLimit(usize),
    }

    /// Serializes filesystem-touching unit tests so injected faults never cross-talk.
    pub(crate) fn io_test_lock() -> MutexGuard<'static, ()> {
        TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) struct FaultGuard {
        _serial: MutexGuard<'static, ()>,
    }

    impl FaultGuard {
        pub(crate) fn install(spec: FaultSpec) -> Self {
            let serial = io_test_lock();
            ACTIVE
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .reset(Some(spec));
            Self { _serial: serial }
        }

        pub(crate) fn disarmed() -> Self {
            let serial = io_test_lock();
            ACTIVE.lock().unwrap_or_else(|e| e.into_inner()).reset(None);
            Self { _serial: serial }
        }

        pub(crate) fn set(&self, spec: Option<FaultSpec>) {
            ACTIVE.lock().unwrap_or_else(|e| e.into_inner()).reset(spec);
        }

        pub(crate) fn ops_seen(&self) -> usize {
            ACTIVE.lock().unwrap_or_else(|e| e.into_inner()).ops_seen
        }

        pub(crate) fn fired_count(&self) -> usize {
            ACTIVE.lock().unwrap_or_else(|e| e.into_inner()).fired_count
        }

        pub(crate) fn first_fired_op(&self) -> Option<FaultOpKind> {
            ACTIVE
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .first_fired_op
        }

        pub(crate) fn foreground_fault_fired(&self) -> bool {
            ACTIVE
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .foreground_fault_fired
        }

        pub(crate) fn best_effort_op_mask(&self) -> u16 {
            ACTIVE
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .best_effort_op_mask
        }
    }

    impl Drop for FaultGuard {
        fn drop(&mut self) {
            ACTIVE.lock().unwrap_or_else(|e| e.into_inner()).reset(None);
        }
    }

    pub(crate) fn take_write_action() -> Option<WriteAction> {
        if !FAULT_ACTIVE.load(Ordering::Acquire) {
            return None;
        }
        let mut st = ACTIVE.lock().unwrap_or_else(|e| e.into_inner());
        st.spec?;
        st.record_op(FaultOpKind::Write);
        match st.spec.as_mut()? {
            FaultSpec::FailWrite {
                skip,
                partial_bytes,
                raw_os_error,
            } => {
                if *skip > 0 {
                    *skip -= 1;
                    None
                } else {
                    let action = WriteAction::Fail {
                        partial_bytes: *partial_bytes,
                        raw_os_error: *raw_os_error,
                    };
                    st.note_fired(FaultOpKind::Write);
                    st.spec = None;
                    FAULT_ACTIVE.store(false, Ordering::Release);
                    Some(action)
                }
            }
            FaultSpec::ShortWrite { max_bytes_per_call } => {
                let limit = (*max_bytes_per_call).max(1);
                st.note_fired(FaultOpKind::Write);
                Some(WriteAction::ShortLimit(limit))
            }
            FaultSpec::FailNth {
                skip,
                persistent,
                partial_write_bytes,
                raw_os_error,
            } => {
                if *skip > 0 {
                    *skip -= 1;
                    None
                } else {
                    let action = WriteAction::Fail {
                        partial_bytes: *partial_write_bytes,
                        raw_os_error: *raw_os_error,
                    };
                    let keep = *persistent;
                    st.note_fired(FaultOpKind::Write);
                    if !keep {
                        st.spec = None;
                        FAULT_ACTIVE.store(false, Ordering::Release);
                    }
                    Some(action)
                }
            }
            _ => None,
        }
    }

    fn check_op(kind: FaultOpKind) -> io::Result<()> {
        if !FAULT_ACTIVE.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut st = ACTIVE.lock().unwrap_or_else(|e| e.into_inner());
        if st.spec.is_none() {
            return Ok(());
        }
        st.record_op(kind);
        let fired_err: Option<(i32, bool)> = match st.spec.as_mut() {
            Some(FaultSpec::FailSyncFile { skip, raw_os_error })
                if kind == FaultOpKind::SyncFile =>
            {
                if *skip > 0 {
                    *skip -= 1;
                    None
                } else {
                    Some((*raw_os_error, false))
                }
            }
            Some(FaultSpec::FailSyncDir { skip, raw_os_error }) if kind == FaultOpKind::SyncDir => {
                if *skip > 0 {
                    *skip -= 1;
                    None
                } else {
                    Some((*raw_os_error, false))
                }
            }
            Some(FaultSpec::FailRemoveFile { skip, raw_os_error })
                if kind == FaultOpKind::RemoveFile =>
            {
                if *skip > 0 {
                    *skip -= 1;
                    None
                } else {
                    Some((*raw_os_error, false))
                }
            }
            Some(FaultSpec::FailWriteback { skip, raw_os_error })
                if kind == FaultOpKind::Writeback =>
            {
                if *skip > 0 {
                    *skip -= 1;
                    None
                } else {
                    Some((*raw_os_error, false))
                }
            }
            Some(FaultSpec::FailNth {
                skip,
                persistent,
                raw_os_error,
                ..
            }) => {
                if *skip > 0 {
                    *skip -= 1;
                    None
                } else {
                    Some((*raw_os_error, *persistent))
                }
            }
            _ => None,
        };
        if let Some((raw_os_error, persistent)) = fired_err {
            st.note_fired(kind);
            if !persistent {
                st.spec = None;
                FAULT_ACTIVE.store(false, Ordering::Release);
            }
            return Err(io::Error::from_raw_os_error(raw_os_error));
        }
        Ok(())
    }

    pub(crate) fn check_sync_file() -> io::Result<()> {
        check_op(FaultOpKind::SyncFile)
    }

    pub(crate) fn check_sync_dir() -> io::Result<()> {
        check_op(FaultOpKind::SyncDir)
    }

    pub(crate) fn check_remove_file() -> io::Result<()> {
        check_op(FaultOpKind::RemoveFile)
    }

    pub(crate) fn check_set_len() -> io::Result<()> {
        check_op(FaultOpKind::SetLen)
    }

    pub(crate) fn check_rename() -> io::Result<()> {
        check_op(FaultOpKind::Rename)
    }

    pub(crate) fn check_open() -> io::Result<()> {
        check_op(FaultOpKind::Open)
    }

    pub(crate) fn check_read_dir() -> io::Result<()> {
        check_op(FaultOpKind::ReadDir)
    }

    pub(crate) fn check_read() -> io::Result<()> {
        check_op(FaultOpKind::Read)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn check_writeback() -> io::Result<()> {
        check_op(FaultOpKind::Writeback)
    }
}

#[cfg(test)]
pub(crate) mod trace {
    use std::collections::{BTreeMap, HashMap};
    use std::fs::{self, File};
    use std::io::Seek;
    use std::os::unix::fs::MetadataExt;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Mutex, MutexGuard};

    use super::fault::io_test_lock;

    /// OS file identity `(st_dev, st_ino)`.
    type OsFileKey = (u64, u64);

    /// Monotonic logical inode ID immune to OS inode reuse after unlink.
    pub(crate) type SimInode = u64;

    /// Reference key-value state snapshot used by the deterministic crash oracle.
    pub(crate) type StateSnapshot = BTreeMap<Vec<u8>, Vec<u8>>;

    #[derive(Clone, Debug)]
    pub(crate) enum TraceEvent {
        Create {
            file: SimInode,
            name: String,
        },
        Write {
            file: SimInode,
            offset: u64,
            bytes: Vec<u8>,
        },
        Truncate {
            file: SimInode,
            new_len: u64,
        },
        SyncFile {
            file: SimInode,
        },
        Rename {
            from: String,
            to: String,
        },
        Unlink {
            name: String,
        },
        SyncDir,
        /// Logical validity bounds updated by the workload driver around commits/truncates.
        Bounds {
            min_valid_lsn: u64,
            max_valid_lsn: u64,
            set_state: Option<(u64, StateSnapshot)>,
            trim_above: Option<u64>,
            label: &'static str,
        },
    }

    struct TraceState {
        dir: PathBuf,
        next_sim_ino: SimInode,
        active_inodes: HashMap<OsFileKey, SimInode>,
        live_dir: BTreeMap<String, (OsFileKey, SimInode)>,
        events: Vec<TraceEvent>,
    }

    impl TraceState {
        /// Forget the OS identity of a file that left the trace directory. The OS can give its
        /// inode number to an unrelated file at once (ext4 does), and that file's I/O must not
        /// be recorded here. Keep the key if a newer trace file already owns it.
        fn forget_unlinked(&mut self, (os_key, sim_ino): (OsFileKey, SimInode)) {
            if self.active_inodes.get(&os_key) == Some(&sim_ino) {
                self.active_inodes.remove(&os_key);
            }
        }
    }

    static ACTIVE_FLAG: AtomicBool = AtomicBool::new(false);
    static STATE: Mutex<Option<TraceState>> = Mutex::new(None);

    #[inline]
    fn is_active() -> bool {
        ACTIVE_FLAG.load(Ordering::Acquire)
    }

    fn os_file_key(file: &File) -> Option<OsFileKey> {
        let meta = file.metadata().ok()?;
        Some((meta.dev(), meta.ino()))
    }

    fn dir_entry_name(trace_dir: &Path, path: &Path) -> Option<String> {
        let parent = path.parent()?;
        let matches = if parent == trace_dir {
            true
        } else {
            fs::canonicalize(parent).ok().as_deref() == Some(trace_dir)
        };
        if !matches {
            return None;
        }
        let name = path.file_name()?.to_str()?.to_owned();
        if name == "LOCK" {
            return None;
        }
        Some(name)
    }

    pub(crate) struct TraceGuard {
        _serial: MutexGuard<'static, ()>,
    }

    impl TraceGuard {
        /// Start recording filesystem trace events under `dir`.
        ///
        /// Pre-existing regular files (excluding `LOCK`) are seeded into `live_dir` and
        /// `active_inodes` without emitting `Create` or initial-byte events, so negative
        /// event-presence tests observe `Truncate`/`SyncFile`/`Write`/`Unlink`/`Rename` on
        /// pre-existing inodes. Power-loss replay tests (`crash_sim`) must start from an
        /// empty directory.
        pub(crate) fn start(dir: &Path) -> Self {
            let serial = io_test_lock();
            fs::create_dir_all(dir).expect("create trace dir");
            let canon = fs::canonicalize(dir).expect("canonicalize trace dir");
            let mut st = TraceState {
                dir: canon.clone(),
                next_sim_ino: 1,
                active_inodes: HashMap::new(),
                live_dir: BTreeMap::new(),
                events: Vec::new(),
            };
            let mut existing: Vec<(String, OsFileKey)> = Vec::new();
            for entry in fs::read_dir(&canon).expect("read trace dir") {
                let entry = entry.expect("read trace dir entry");
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                if name == "LOCK" {
                    continue;
                }
                let meta = entry.metadata().expect("stat trace dir entry");
                if meta.is_file() {
                    existing.push((name, (meta.dev(), meta.ino())));
                }
            }
            existing.sort_by(|a, b| a.0.cmp(&b.0));
            for (name, os_key) in existing {
                let sim_ino = st.next_sim_ino;
                st.next_sim_ino += 1;
                st.active_inodes.insert(os_key, sim_ino);
                st.live_dir.insert(name, (os_key, sim_ino));
            }
            *STATE.lock().unwrap_or_else(|e| e.into_inner()) = Some(st);
            ACTIVE_FLAG.store(true, Ordering::Release);
            Self { _serial: serial }
        }

        pub(crate) fn record_bounds(
            &self,
            min_valid_lsn: u64,
            max_valid_lsn: u64,
            set_state: Option<(u64, StateSnapshot)>,
            trim_above: Option<u64>,
            label: &'static str,
        ) {
            let mut guard = STATE.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(st) = guard.as_mut() {
                st.events.push(TraceEvent::Bounds {
                    min_valid_lsn,
                    max_valid_lsn,
                    set_state,
                    trim_above,
                    label,
                });
            }
        }

        pub(crate) fn finish(self) -> Vec<TraceEvent> {
            ACTIVE_FLAG.store(false, Ordering::Release);
            let mut guard = STATE.lock().unwrap_or_else(|e| e.into_inner());
            guard.take().map(|s| s.events).unwrap_or_default()
        }
    }

    impl Drop for TraceGuard {
        fn drop(&mut self) {
            ACTIVE_FLAG.store(false, Ordering::Release);
            *STATE.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
    }

    pub(crate) fn file_offset_if_active(file: &File) -> Option<u64> {
        if !is_active() {
            return None;
        }
        (&*file).stream_position().ok()
    }

    pub(crate) fn record_file_created(path: &Path, file: &File) {
        if !is_active() {
            return;
        }
        let Some(os_key) = os_file_key(file) else {
            return;
        };
        let mut guard = STATE.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.as_mut() else {
            return;
        };
        let Some(name) = dir_entry_name(&st.dir, path) else {
            return;
        };
        if let Some(&(existing_key, sim_ino)) = st.live_dir.get(&name)
            && existing_key == os_key
        {
            // Existing file truncated in place via OpenOptions::truncate(true).
            st.active_inodes.insert(os_key, sim_ino);
            st.events.push(TraceEvent::Truncate {
                file: sim_ino,
                new_len: 0,
            });
            return;
        }
        let sim_ino = st.next_sim_ino;
        st.next_sim_ino += 1;
        st.active_inodes.insert(os_key, sim_ino);
        st.live_dir.insert(name.clone(), (os_key, sim_ino));
        st.events.push(TraceEvent::Create {
            file: sim_ino,
            name,
        });
    }

    pub(crate) fn record_file_opened(path: &Path, file: &File) {
        if !is_active() {
            return;
        }
        let Some(os_key) = os_file_key(file) else {
            return;
        };
        let mut guard = STATE.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.as_mut() else {
            return;
        };
        let Some(name) = dir_entry_name(&st.dir, path) else {
            return;
        };
        if let Some(&(_, sim_ino)) = st.live_dir.get(&name) {
            st.active_inodes.insert(os_key, sim_ino);
        }
    }

    pub(crate) fn record_write(file: &File, offset: Option<u64>, slices: &[&[u8]]) {
        if !is_active() {
            return;
        }
        let Some(offset) = offset else {
            return;
        };
        let Some(os_key) = os_file_key(file) else {
            return;
        };
        let mut guard = STATE.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.as_mut() else {
            return;
        };
        let Some(&sim_ino) = st.active_inodes.get(&os_key) else {
            return;
        };
        let total: usize = slices.iter().map(|s| s.len()).sum();
        let mut bytes = Vec::with_capacity(total);
        for s in slices {
            bytes.extend_from_slice(s);
        }
        st.events.push(TraceEvent::Write {
            file: sim_ino,
            offset,
            bytes,
        });
    }

    pub(crate) fn record_truncate(file: &File, new_len: u64) {
        if !is_active() {
            return;
        }
        let Some(os_key) = os_file_key(file) else {
            return;
        };
        let mut guard = STATE.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.as_mut() else {
            return;
        };
        let Some(&sim_ino) = st.active_inodes.get(&os_key) else {
            return;
        };
        st.events.push(TraceEvent::Truncate {
            file: sim_ino,
            new_len,
        });
    }

    pub(crate) fn record_sync_file(file: &File) {
        if !is_active() {
            return;
        }
        let Some(os_key) = os_file_key(file) else {
            return;
        };
        let mut guard = STATE.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.as_mut() else {
            return;
        };
        let Some(&sim_ino) = st.active_inodes.get(&os_key) else {
            return;
        };
        st.events.push(TraceEvent::SyncFile { file: sim_ino });
    }

    pub(crate) fn record_rename(from: &Path, to: &Path) {
        if !is_active() {
            return;
        }
        let mut guard = STATE.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.as_mut() else {
            return;
        };
        let (Some(from_name), Some(to_name)) =
            (dir_entry_name(&st.dir, from), dir_entry_name(&st.dir, to))
        else {
            return;
        };
        let replaced = match st.live_dir.remove(&from_name) {
            Some(entry) => st.live_dir.insert(to_name.clone(), entry),
            None => st.live_dir.remove(&to_name),
        };
        if let Some(entry) = replaced {
            st.forget_unlinked(entry);
        }
        st.events.push(TraceEvent::Rename {
            from: from_name,
            to: to_name,
        });
    }

    pub(crate) fn record_unlink(path: &Path) {
        if !is_active() {
            return;
        }
        let mut guard = STATE.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.as_mut() else {
            return;
        };
        let Some(name) = dir_entry_name(&st.dir, path) else {
            return;
        };
        if let Some(entry) = st.live_dir.remove(&name) {
            st.forget_unlinked(entry);
        }
        st.events.push(TraceEvent::Unlink { name });
    }

    pub(crate) fn record_sync_dir(dir: &Path) {
        if !is_active() {
            return;
        }
        let mut guard = STATE.lock().unwrap_or_else(|e| e.into_inner());
        let Some(st) = guard.as_mut() else {
            return;
        };
        let matches = if dir == st.dir {
            true
        } else {
            fs::canonicalize(dir).ok().as_deref() == Some(st.dir.as_path())
        };
        if matches {
            st.events.push(TraceEvent::SyncDir);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn durable_mkdir_syncs_parent_when_another_creator_won() {
        let root = crate::crash_sim::fresh_sim_dir("mkdir-race");
        let trace = trace::TraceGuard::start(&root);
        let dir = root.join("db");
        fs::create_dir(&dir).unwrap();
        create_missing_dir(&dir, false).unwrap();
        assert!(matches!(
            trace.finish().as_slice(),
            [trace::TraceEvent::SyncDir]
        ));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn short_write_vectored_reassembles_all_slices() {
        let _guard = fault::FaultGuard::install(fault::FaultSpec::ShortWrite {
            max_bytes_per_call: 7,
        });
        let path =
            std::env::temp_dir().join(format!("ramdb-os-short-write-{}.bin", std::process::id()));
        let _ = fs::remove_file(&path);
        let f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();

        let slices: &[&[u8]] = &[
            b"",
            b"hello",
            b"",
            b" world - vectored short write boundary test!",
            b"0123456789abcdef",
            b"",
            b"end",
        ];
        write_all_vectored(&f, slices).unwrap();
        sync_file(&f, false).unwrap();
        drop(f);

        let mut got = Vec::new();
        File::open(&path).unwrap().read_to_end(&mut got).unwrap();
        let expected: Vec<u8> = slices.iter().flat_map(|s| s.iter().copied()).collect();
        assert_eq!(got, expected);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn trace_ignores_untracked_file_that_reuses_an_unlinked_inode() {
        use trace::TraceEvent;

        // A hard link outside the trace directory keeps the unlinked file's `(st_dev, st_ino)`,
        // like an unrelated new file that reuses its inode number.
        let root =
            std::env::temp_dir().join(format!("ramdb-os-trace-reuse-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let guard = trace::TraceGuard::start(&root.join("db"));

        let traced = root.join("db").join("3.log");
        let f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&traced)
            .unwrap();
        trace_file_created(&traced, &f);
        write_all_vectored(&f, &[b"traced"]).unwrap();
        drop(f);

        let foreign = root.join("foreign.log");
        fs::hard_link(&traced, &foreign).unwrap();
        remove_file(&traced).unwrap();

        let g = OpenOptions::new().write(true).open(&foreign).unwrap();
        write_all_vectored(&g, &[b"foreign"]).unwrap();
        set_len(&g, 3).unwrap();
        sync_file(&g, false).unwrap();
        drop(g);

        let events = guard.finish();
        let unlink_at = events
            .iter()
            .position(|e| matches!(e, TraceEvent::Unlink { name } if name == "3.log"))
            .expect("unlink of 3.log recorded");
        let leaked: Vec<&TraceEvent> = events[unlink_at..]
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    TraceEvent::Write { .. }
                        | TraceEvent::Truncate { .. }
                        | TraceEvent::SyncFile { .. }
                )
            })
            .collect();
        assert!(
            leaked.is_empty(),
            "I/O on an untracked file was recorded against an unlinked trace file: {leaked:?}"
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn trace_ignores_replaced_rename_target_and_keeps_moved_file() {
        use trace::TraceEvent;

        let root =
            std::env::temp_dir().join(format!("ramdb-os-trace-rename-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let guard = trace::TraceGuard::start(&root.join("db"));

        let create = |name: &str| {
            let path = root.join("db").join(name);
            let f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&path)
                .unwrap();
            trace_file_created(&path, &f);
            write_all_vectored(&f, &[name.as_bytes()]).unwrap();
            (path, f)
        };
        let (dst, dst_file) = create("7.snap");
        drop(dst_file);
        let (src, src_file) = create("__7.snap.tmp");

        // The hard link keeps the replaced target's `(st_dev, st_ino)` alive outside the trace dir.
        let foreign = root.join("foreign.snap");
        fs::hard_link(&dst, &foreign).unwrap();
        rename(&src, &dst).unwrap();

        let g = OpenOptions::new().write(true).open(&foreign).unwrap();
        write_all_vectored(&g, &[b"foreign"]).unwrap();
        sync_file(&g, false).unwrap();
        drop(g);
        write_all_vectored(&src_file, &[b"moved"]).unwrap();
        sync_file(&src_file, false).unwrap();
        drop(src_file);

        let events = guard.finish();
        let ino_of = |want: &str| {
            events
                .iter()
                .find_map(|e| match e {
                    TraceEvent::Create { file, name } if name == want => Some(*file),
                    _ => None,
                })
                .unwrap()
        };
        let (dst_ino, src_ino) = (ino_of("7.snap"), ino_of("__7.snap.tmp"));
        let rename_at = events
            .iter()
            .position(|e| matches!(e, TraceEvent::Rename { .. }))
            .expect("rename recorded");
        let after: Vec<&TraceEvent> = events[rename_at..].iter().collect();
        assert!(
            !after.iter().any(|e| matches!(
                e,
                TraceEvent::Write { file, .. } | TraceEvent::SyncFile { file } if *file == dst_ino
            )),
            "I/O on an untracked file was recorded against a replaced rename target: {after:?}"
        );
        assert!(
            after.iter().any(|e| matches!(
                e,
                TraceEvent::Write { file, bytes, .. } if *file == src_ino && bytes == b"moved"
            )),
            "write to the renamed file was not recorded: {after:?}"
        );
        assert!(
            after
                .iter()
                .any(|e| matches!(e, TraceEvent::SyncFile { file } if *file == src_ino)),
            "sync of the renamed file was not recorded: {after:?}"
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn trace_records_truncate_and_sync_on_preexisting_files() {
        use trace::TraceEvent;

        let root =
            std::env::temp_dir().join(format!("ramdb-os-trace-existing-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let db_dir = root.join("db");
        fs::create_dir_all(&db_dir).unwrap();

        let wal_path = db_dir.join("1.log");
        fs::write(&wal_path, b"0123456789abcdef").unwrap();

        let guard = trace::TraceGuard::start(&db_dir);
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&wal_path)
            .unwrap();
        trace_file_opened(&wal_path, &f);
        set_len(&f, 8).unwrap();
        sync_file(&f, false).unwrap();
        drop(f);
        let events = guard.finish();

        assert!(
            events
                .iter()
                .any(|e| matches!(e, TraceEvent::Truncate { new_len: 8, .. })),
            "truncate on pre-existing file was not recorded: {events:?}"
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e, TraceEvent::SyncFile { .. })),
            "sync_file on pre-existing file was not recorded: {events:?}"
        );
        let _ = fs::remove_dir_all(&root);
    }
}
