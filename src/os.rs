use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};

/// Durable file sync.
///
/// On Linux, uses `fdatasync(2)`.
/// On macOS, uses `fcntl(F_FULLFSYNC)` when `full_fsync` is true, or plain `fsync(2)`
/// when false (matching C++ ramdb and RocksDB `-DHAVE_FULLFSYNC=OFF` benchmark parity).
pub fn sync_file(file: &File, full_fsync: bool) -> io::Result<()> {
    #[cfg(test)]
    fault::check_sync_file()?;
    let fd = file.as_raw_fd();
    #[cfg(target_os = "macos")]
    {
        if full_fsync {
            // SAFETY: fd is a valid open file descriptor borrowed from `file`.
            let rc = unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) };
            if rc == -1 {
                return Err(io::Error::last_os_error());
            }
            return Ok(());
        }
        // SAFETY: fd is a valid open file descriptor borrowed from `file`.
        let rc = unsafe { libc::fsync(fd) };
        if rc == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    {
        let _ = full_fsync;
        // SAFETY: fd is a valid open file descriptor borrowed from `file`.
        let rc = unsafe { libc::fdatasync(fd) };
        if rc == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = full_fsync;
        // SAFETY: fd is a valid open file descriptor borrowed from `file`.
        let rc = unsafe { libc::fsync(fd) };
        if rc == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

/// Unlink a file from disk.
pub fn remove_file(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    fault::check_remove_file()?;
    fs::remove_file(path)
}

/// Sync a directory entry table to durable storage.
pub fn sync_dir(dir: &Path, full_fsync: bool) -> io::Result<()> {
    #[cfg(test)]
    fault::check_sync_dir()?;
    let f = File::open(dir)?;
    #[cfg(target_os = "macos")]
    {
        let fd = f.as_raw_fd();
        if full_fsync {
            // SAFETY: fd is a valid open directory fd borrowed from `f`.
            let rc = unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) };
            if rc == -1 {
                return Err(io::Error::last_os_error());
            }
            return Ok(());
        }
        // SAFETY: fd is a valid open directory fd borrowed from `f`.
        let rc = unsafe { libc::fsync(fd) };
        if rc == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = full_fsync;
        // SAFETY: fd is a valid open directory fd borrowed from `f`.
        let rc = unsafe { libc::fsync(f.as_raw_fd()) };
        if rc == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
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

    for p in missing.iter().rev() {
        match fs::create_dir(p) {
            Ok(()) => {
                if let Some(parent) = p.parent()
                    && !parent.as_os_str().is_empty()
                {
                    sync_dir(parent, full_fsync)?;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && p.is_dir() => {}
            Err(e) => return Err(e),
        }
    }

    if !missing.is_empty() {
        sync_dir(&abs, full_fsync)?;
    }

    fs::canonicalize(&abs)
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
        && !parent.exists()
    {
        let _ = create_dir_all_durable(parent, full_fsync)?;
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

/// Advisory exclusive process lock held for the lifetime of a `Database`.
pub struct DirLock {
    file: File,
}

impl DirLock {
    pub fn acquire(dir: &Path) -> Result<Self> {
        let lock_path = dir.join("LOCK");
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
                return write_all_vectored_limited(file, slices, max_bytes);
            }
        }
    }
    write_all_vectored_limited(file, slices, usize::MAX)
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

        // SAFETY: iovs[..count] point to valid immutable byte slices in `slices` for the
        // duration of this syscall, and `fd` is an open writable descriptor.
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

/// Returns two OS-random `u64` words for keying SipHash.
pub fn random_u64_pair() -> Result<(u64, u64)> {
    let mut bytes = [0u8; 16];
    #[cfg(any(target_os = "macos", target_os = "freebsd", target_os = "openbsd"))]
    {
        // SAFETY: `bytes` is a valid writable 16-byte buffer.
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
        f.read_exact(&mut bytes)?;
    }
    let k0 = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
    let k1 = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
    Ok((k0, k1))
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
    use std::io;
    use std::sync::{Mutex, MutexGuard};

    static TEST_SERIAL: Mutex<()> = Mutex::new(());
    static ACTIVE: Mutex<Option<FaultSpec>> = Mutex::new(None);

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
            *ACTIVE.lock().unwrap_or_else(|e| e.into_inner()) = Some(spec);
            Self { _serial: serial }
        }

        pub(crate) fn set(&self, spec: Option<FaultSpec>) {
            *ACTIVE.lock().unwrap_or_else(|e| e.into_inner()) = spec;
        }
    }

    impl Drop for FaultGuard {
        fn drop(&mut self) {
            *ACTIVE.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
    }

    pub(crate) fn take_write_action() -> Option<WriteAction> {
        let mut guard = ACTIVE.lock().unwrap_or_else(|e| e.into_inner());
        match guard.as_mut()? {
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
                    *guard = None;
                    Some(action)
                }
            }
            FaultSpec::ShortWrite { max_bytes_per_call } => {
                Some(WriteAction::ShortLimit((*max_bytes_per_call).max(1)))
            }
            _ => None,
        }
    }

    pub(crate) fn check_sync_file() -> io::Result<()> {
        let mut guard = ACTIVE.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(FaultSpec::FailSyncFile { skip, raw_os_error }) = guard.as_mut() {
            if *skip > 0 {
                *skip -= 1;
            } else {
                let err = io::Error::from_raw_os_error(*raw_os_error);
                *guard = None;
                return Err(err);
            }
        }
        Ok(())
    }

    pub(crate) fn check_sync_dir() -> io::Result<()> {
        let mut guard = ACTIVE.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(FaultSpec::FailSyncDir { skip, raw_os_error }) = guard.as_mut() {
            if *skip > 0 {
                *skip -= 1;
            } else {
                let err = io::Error::from_raw_os_error(*raw_os_error);
                *guard = None;
                return Err(err);
            }
        }
        Ok(())
    }

    pub(crate) fn check_remove_file() -> io::Result<()> {
        let mut guard = ACTIVE.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(FaultSpec::FailRemoveFile { skip, raw_os_error }) = guard.as_mut() {
            if *skip > 0 {
                *skip -= 1;
            } else {
                let err = io::Error::from_raw_os_error(*raw_os_error);
                *guard = None;
                return Err(err);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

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
}
