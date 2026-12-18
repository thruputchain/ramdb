//! Device phases: each one measures raw write and sync costs with the syscalls RamDB uses.
//!
//! Every phase creates its own files in `dir` and removes them before it returns.

use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, IoSlice, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Barrier;
use std::time::{Duration, Instant};

const KIB: usize = 1024;
const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

/// Mirrors `ramdb::os::sync_file`, which is crate-private.
pub fn sync(file: &File, full_fsync: bool) -> io::Result<()> {
    let fd = file.as_raw_fd();
    #[cfg(target_os = "macos")]
    // SAFETY: fd is a valid open file descriptor borrowed from `file`.
    let rc = unsafe {
        if full_fsync {
            libc::fcntl(fd, libc::F_FULLFSYNC)
        } else {
            libc::fsync(fd)
        }
    };
    #[cfg(target_os = "linux")]
    let rc = {
        let _ = full_fsync;
        // SAFETY: fd is a valid open file descriptor borrowed from `file`.
        unsafe { libc::fdatasync(fd) }
    };
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let rc = {
        let _ = full_fsync;
        // SAFETY: fd is a valid open file descriptor borrowed from `file`.
        unsafe { libc::fsync(fd) }
    };
    if rc == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Fills `buf` with xorshift64* output so that compressing or deduplicating
/// devices cannot shrink the writes.
pub fn fill_random(buf: &mut [u8], seed: u64) {
    let mut x = seed | 1;
    for chunk in buf.chunks_mut(8) {
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        let v = x.wrapping_mul(0x2545_F491_4F6C_DD1D).to_le_bytes();
        chunk.copy_from_slice(&v[..chunk.len()]);
    }
}

/// A probe file that is removed on drop, also on error and panic paths.
struct ProbeFile {
    path: PathBuf,
    file: File,
}

impl ProbeFile {
    fn create(dir: &Path, name: &str) -> io::Result<Self> {
        let path = dir.join(name);
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(Self { path, file })
    }

    fn write_all(&self, buf: &[u8]) -> io::Result<()> {
        let mut off = 0;
        while off < buf.len() {
            match (&self.file).write_vectored(&[IoSlice::new(&buf[off..])]) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => off += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Appends `buf`, syncs, and returns the elapsed seconds.
    fn timed_write_sync(&self, buf: &[u8], full_fsync: bool) -> io::Result<f64> {
        let start = Instant::now();
        self.write_all(buf)?;
        sync(&self.file, full_fsync)?;
        Ok(start.elapsed().as_secs_f64())
    }
}

impl Drop for ProbeFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

fn random_buf(len: usize, seed: u64) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    fill_random(&mut buf, seed);
    buf
}

/// Seconds per 4 KiB append + sync to one file.
pub fn flush_cost(dir: &Path, samples: usize, full_fsync: bool) -> io::Result<Vec<f64>> {
    let file = ProbeFile::create(dir, "probe-flush")?;
    let buf = random_buf(4 * KIB, 1);
    (0..samples)
        .map(|_| file.timed_write_sync(&buf, full_fsync))
        .collect()
}

/// Seconds per sample to write `bytes` to a fresh file and sync it.
pub fn write_sync(
    dir: &Path,
    bytes: usize,
    samples: usize,
    full_fsync: bool,
) -> io::Result<Vec<f64>> {
    let buf = random_buf(bytes, 2);
    (0..samples)
        .map(|i| {
            let file = ProbeFile::create(dir, &format!("probe-write-{i}"))?;
            file.timed_write_sync(&buf, full_fsync)
        })
        .collect()
}

/// Free bytes available to an unprivileged user on the file system that holds `dir`.
pub fn free_bytes(dir: &Path) -> io::Result<u64> {
    let path = CString::new(dir.as_os_str().as_bytes())?;
    // SAFETY: statvfs is plain data; all-zero bytes are a valid value.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `path` is a valid NUL-terminated string and `st` is a valid out pointer.
    let rc = unsafe { libc::statvfs(path.as_ptr(), &mut st) };
    if rc == -1 {
        return Err(io::Error::last_os_error());
    }
    #[allow(
        clippy::useless_conversion,
        reason = "statvfs field types differ by platform"
    )]
    let (avail, frsize) = (u64::from(st.f_bavail), u64::from(st.f_frsize));
    Ok(avail.saturating_mul(frsize))
}

/// True if `dir` is on tmpfs or ramfs. There, sync reaches no device and the
/// bandwidth phase measures memory copies.
#[cfg(target_os = "linux")]
pub fn is_ram_fs(dir: &Path) -> io::Result<bool> {
    // From linux/magic.h. libc has no RAMFS_MAGIC, and its TMPFS_MAGIC type
    // differs by C library.
    const TMPFS_MAGIC: u32 = 0x0102_1994;
    const RAMFS_MAGIC: u32 = 0x8584_58f6;
    let path = CString::new(dir.as_os_str().as_bytes())?;
    // SAFETY: statfs is plain data; all-zero bytes are a valid value.
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `path` is a valid NUL-terminated string and `st` is a valid out pointer.
    let rc = unsafe { libc::statfs(path.as_ptr(), &mut st) };
    if rc == -1 {
        return Err(io::Error::last_os_error());
    }
    // f_type is signed or unsigned, 32 or 64 bits, by C library and target.
    // The magic numbers are 32 bits, so compare the low 32 bits.
    #[allow(
        clippy::unnecessary_cast,
        reason = "f_type is already u32 on some targets"
    )]
    let magic = st.f_type as u32;
    Ok(matches!(magic, TMPFS_MAGIC | RAMFS_MAGIC))
}

#[cfg(not(target_os = "linux"))]
pub fn is_ram_fs(_dir: &Path) -> io::Result<bool> {
    Ok(false)
}

/// Bandwidth phase size: at most half the free space, and leaves at least
/// 1 GiB free. Rounded down to 1 MiB; 0 means skip the phase.
pub fn bandwidth_size(requested: u64, free: u64) -> u64 {
    let size = requested.min(free / 2).min(free.saturating_sub(GIB));
    size / MIB * MIB
}

/// Bytes per second to write `total` bytes in 1 MiB writes, including one
/// final sync.
pub fn sustained_bandwidth(dir: &Path, total: u64, full_fsync: bool) -> io::Result<f64> {
    let file = ProbeFile::create(dir, "probe-bandwidth")?;
    let buf = random_buf(MIB as usize, 3);
    let start = Instant::now();
    let mut left = total;
    while left > 0 {
        let n = left.min(MIB);
        file.write_all(&buf[..n as usize])?;
        left -= n;
    }
    sync(&file.file, full_fsync)?;
    Ok(total as f64 / start.elapsed().as_secs_f64())
}

/// Pooled seconds per sync with one thread per file, each in a 4 KiB
/// append + sync loop for `dur` or `max_samples` appends, whichever ends
/// first. `max_samples` bounds file growth on tmpfs, where a sync takes a
/// few microseconds.
pub fn concurrent_flush(
    dir: &Path,
    files: usize,
    dur: Duration,
    max_samples: usize,
    full_fsync: bool,
) -> io::Result<Vec<f64>> {
    let barrier = Barrier::new(files);
    let per_thread: Vec<io::Result<Vec<f64>>> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..files)
            .map(|t| {
                let barrier = &barrier;
                s.spawn(move || {
                    let file = ProbeFile::create(dir, &format!("probe-concurrent-{t}"));
                    // Every thread must reach the barrier, even after a failed
                    // create, or the others wait forever.
                    barrier.wait();
                    let file = file?;
                    let buf = random_buf(4 * KIB, 4 + t as u64);
                    let end = Instant::now() + dur;
                    let mut samples = Vec::new();
                    loop {
                        samples.push(file.timed_write_sync(&buf, full_fsync)?);
                        if samples.len() >= max_samples || Instant::now() >= end {
                            return Ok(samples);
                        }
                    }
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("concurrent flush thread panicked"))
            .collect()
    });
    let mut pooled = Vec::new();
    for samples in per_thread {
        pooled.extend(samples?);
    }
    Ok(pooled)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bandwidth_size_fits_free_space() {
        const G: u64 = 1 << 30;
        assert_eq!(bandwidth_size(2 * G, 100 * G), 2 * G);
        assert_eq!(bandwidth_size(2 * G, 3 * G), (3 * G) / 2);
        assert_eq!(bandwidth_size(2 * G, G + (G / 2)), G / 2);
        assert_eq!(bandwidth_size(2 * G, G), 0);
    }

    #[test]
    fn fill_random_is_not_constant() {
        let mut a = vec![0u8; 4096];
        fill_random(&mut a, 1);
        assert!(a.iter().any(|&b| b != a[0]));
    }

    #[test]
    fn phases_remove_their_files() {
        let dir = std::env::temp_dir().join(format!("storage-probe-device-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        assert_eq!(flush_cost(&dir, 5, false).unwrap().len(), 5);
        assert_eq!(write_sync(&dir, 64 * 1024, 2, false).unwrap().len(), 2);
        assert!(sustained_bandwidth(&dir, 4 << 20, false).unwrap() > 0.0);
        assert!(
            !concurrent_flush(&dir, 2, Duration::from_millis(50), 1000, false)
                .unwrap()
                .is_empty()
        );
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        std::fs::remove_dir(&dir).unwrap();
    }

    #[test]
    fn concurrent_flush_stops_at_max_samples() {
        let dir = std::env::temp_dir().join(format!("storage-probe-cap-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let samples = concurrent_flush(&dir, 2, Duration::from_secs(600), 3, false).unwrap();
        assert_eq!(samples.len(), 6);
        std::fs::remove_dir(&dir).unwrap();
    }
}
