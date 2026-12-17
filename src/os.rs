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

/// Sync a directory entry table to durable storage.
pub fn sync_dir(dir: &Path, full_fsync: bool) -> io::Result<()> {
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

        while cur_idx < slices.len() && count < MAX_IOV {
            let s = &slices[cur_idx][cur_off..];
            cur_off = 0;
            cur_idx += 1;
            if s.is_empty() {
                continue;
            }
            iovs[count] = libc::iovec {
                iov_base: s.as_ptr().cast_mut().cast(),
                iov_len: s.len(),
            };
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
