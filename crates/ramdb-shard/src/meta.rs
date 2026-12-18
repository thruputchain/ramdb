//! Deterministic key partitioning, durable `SHARD_META`, `SHARD_LOCK`, and directory sync helpers.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

use ramdb::crc32c::crc32c;

const META_MAGIC: [u8; 8] = *b"RSHARD\x02\0";
const META_SIZE: usize = 72;

/// Deterministic key-to-shard routing configuration.
///
/// Routing is always derived purely from the stored key (either the full key when
/// `prefix_len == 0`, or the first `min(key.len(), prefix_len)` bytes for account-grouped
/// keys) so offline resharding can reproduce the exact shard mapping from `(key, value)` alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionConfig {
    /// First 64-bit word of the SipHash-2-4 key.
    pub seed_k0: u64,
    /// Second 64-bit word of the SipHash-2-4 key.
    pub seed_k1: u64,
    /// Fixed key prefix length to hash (`0` = hash entire key).
    pub prefix_len: u16,
}

impl PartitionConfig {
    /// Route `key` deterministically to a shard in `0..num_shards`.
    ///
    /// Computes the modulus in `u64` before converting to `u32` so results are identical
    /// across 32-bit and 64-bit hosts.
    #[inline]
    pub fn shard_for(&self, key: &[u8], num_shards: u32) -> u32 {
        assert!(num_shards > 0, "num_shards must be > 0");
        let slice = if self.prefix_len == 0 {
            key
        } else {
            let n = (self.prefix_len as usize).min(key.len());
            &key[..n]
        };
        let h = siphash24(self.seed_k0, self.seed_k1, slice);
        (h % (num_shards as u64)) as u32
    }

    /// Hash a `(key, tag, value)` record into a 64-bit digest for offline reshard verification.
    ///
    /// Appends `[tag]` only when `tag != 0` (after the length-prefixed value so the optional byte
    /// cannot alias a length field), keeping untagged records identical to [`Self::record_digest`].
    #[inline]
    pub fn record_digest_tagged(&self, key: &[u8], tag: u8, value: &[u8]) -> u64 {
        let mut h = SipHasher24::new(self.seed_k0, self.seed_k1);
        h.write(&(key.len() as u64).to_le_bytes());
        h.write(key);
        h.write(&(value.len() as u64).to_le_bytes());
        h.write(value);
        if tag != 0 {
            h.write(&[tag]);
        }
        h.finish()
    }

    /// Hash an untagged `(key, value)` record (tag `0`) into a 64-bit digest.
    #[inline]
    pub fn record_digest(&self, key: &[u8], value: &[u8]) -> u64 {
        self.record_digest_tagged(key, 0, value)
    }
}

/// Durable identity and fencing metadata stored in `SHARD_META` beside a shard's `ramdb` dir.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardMeta {
    pub cluster_id: u64,
    pub shard_id: u32,
    pub num_shards: u32,
    pub topology_gen: u64,
    pub partition: PartitionConfig,
    /// Highest durably fenced coordinator epoch observed by this shard (`0` before first Hello).
    pub coordinator_epoch: u64,
    /// Opaque coordinator owner identifier of the last session that mutated shard history
    /// (`ApplyBlock` or `Truncate`), or `None` before any write/truncate has occurred.
    ///
    /// Persisted durably before the first history-changing operation of a session takes effect
    /// (read-only `Probe`/`Hello` never overwrites it), allowing persistent coordinators such as
    /// `ramdb-tx` to distinguish harmless read-only probes/connects and retries of their own
    /// interrupted `Hello` from foreign writes or truncations.
    pub last_writer_id: Option<u64>,
}

impl ShardMeta {
    pub const FILENAME: &'static str = "SHARD_META";
    pub const ENCODED_SIZE: usize = META_SIZE;
    const TMP_FILENAME: &'static str = "__SHARD_META.tmp";
    const FLAG_HAS_LAST_WRITER: u8 = 1 << 0;

    pub fn encode(&self) -> [u8; META_SIZE] {
        let mut buf = [0u8; META_SIZE];
        buf[0..8].copy_from_slice(&META_MAGIC);
        buf[8..16].copy_from_slice(&self.cluster_id.to_le_bytes());
        buf[16..20].copy_from_slice(&self.shard_id.to_le_bytes());
        buf[20..24].copy_from_slice(&self.num_shards.to_le_bytes());
        buf[24..32].copy_from_slice(&self.topology_gen.to_le_bytes());
        buf[32..40].copy_from_slice(&self.partition.seed_k0.to_le_bytes());
        buf[40..48].copy_from_slice(&self.partition.seed_k1.to_le_bytes());
        buf[48..50].copy_from_slice(&self.partition.prefix_len.to_le_bytes());
        match self.last_writer_id {
            Some(id) => {
                buf[50] = Self::FLAG_HAS_LAST_WRITER;
                buf[60..68].copy_from_slice(&id.to_le_bytes());
            }
            None => {
                buf[50] = 0;
            }
        }
        // byte 51 reserved 0
        buf[52..60].copy_from_slice(&self.coordinator_epoch.to_le_bytes());
        let crc = crc32c(&buf[0..68]);
        buf[68..72].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn decode(buf: &[u8; META_SIZE]) -> io::Result<Self> {
        if buf[0..8] != META_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid SHARD_META magic",
            ));
        }
        if buf[51] != 0 || (buf[50] & !Self::FLAG_HAS_LAST_WRITER) != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid flags or reserved bytes in SHARD_META",
            ));
        }
        let want_crc = u32::from_le_bytes(buf[68..72].try_into().unwrap());
        let got_crc = crc32c(&buf[0..68]);
        if want_crc != got_crc {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "SHARD_META CRC mismatch",
            ));
        }
        let shard_id = u32::from_le_bytes(buf[16..20].try_into().unwrap());
        let num_shards = u32::from_le_bytes(buf[20..24].try_into().unwrap());
        if num_shards == 0 || shard_id >= num_shards {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid shard_id={shard_id} for num_shards={num_shards}"),
            ));
        }
        let raw_writer_id = u64::from_le_bytes(buf[60..68].try_into().unwrap());
        let last_writer_id = if (buf[50] & Self::FLAG_HAS_LAST_WRITER) != 0 {
            Some(raw_writer_id)
        } else {
            if raw_writer_id != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "non-zero last_writer_id without FLAG_HAS_LAST_WRITER in SHARD_META",
                ));
            }
            None
        };
        Ok(Self {
            cluster_id: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
            shard_id,
            num_shards,
            topology_gen: u64::from_le_bytes(buf[24..32].try_into().unwrap()),
            partition: PartitionConfig {
                seed_k0: u64::from_le_bytes(buf[32..40].try_into().unwrap()),
                seed_k1: u64::from_le_bytes(buf[40..48].try_into().unwrap()),
                prefix_len: u16::from_le_bytes(buf[48..50].try_into().unwrap()),
            },
            coordinator_epoch: u64::from_le_bytes(buf[52..60].try_into().unwrap()),
            last_writer_id,
        })
    }

    /// Validate structural invariants of this `ShardMeta` (`num_shards > 0`, `shard_id < num_shards`).
    pub fn validate(&self) -> io::Result<()> {
        if self.num_shards == 0 || self.shard_id >= self.num_shards {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "invalid shard_id={} for num_shards={}",
                    self.shard_id, self.num_shards
                ),
            ));
        }
        Ok(())
    }

    /// Read and validate `SHARD_META` from `shard_root`.
    pub fn load(shard_root: &Path) -> io::Result<Self> {
        let bytes = fs::read(shard_root.join(Self::FILENAME))?;
        let raw: [u8; META_SIZE] = bytes
            .try_into()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid SHARD_META length"))?;
        Self::decode(&raw)
    }

    /// Atomically write and durably sync `SHARD_META` inside `shard_root`.
    pub fn save_atomic(&self, shard_root: &Path) -> io::Result<()> {
        self.validate()?;
        let tmp = shard_root.join(Self::TMP_FILENAME);
        let final_path = shard_root.join(Self::FILENAME);
        let raw = self.encode();
        {
            let mut f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp)?;
            f.write_all(&raw)?;
            f.sync_all()?;
        }
        fs::rename(&tmp, &final_path)?;
        sync_dir(shard_root)?;
        Ok(())
    }

    /// Check that this shard matches the expected cluster topology (ignoring `coordinator_epoch`).
    pub fn matches_topology(&self, other: &ShardMeta) -> bool {
        self.cluster_id == other.cluster_id
            && self.shard_id == other.shard_id
            && self.num_shards == other.num_shards
            && self.topology_gen == other.topology_gen
            && self.partition == other.partition
    }
}

/// Sync a file's data to durable storage (`fdatasync` on Linux, `F_FULLFSYNC` when `full_fsync`
/// is true or `fsync` when false on macOS, and `fsync` on other Unix platforms).
pub fn sync_file(file: &File, full_fsync: bool) -> io::Result<()> {
    let fd = file.as_raw_fd();
    #[cfg(target_os = "macos")]
    {
        let rc = if full_fsync {
            // SAFETY: `fd` is a valid open file descriptor borrowed from `file`.
            unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) }
        } else {
            // SAFETY: `fd` is a valid open file descriptor borrowed from `file`.
            unsafe { libc::fsync(fd) }
        };
        if rc == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(target_os = "linux")]
    {
        let _ = full_fsync;
        // SAFETY: `fd` is a valid open file descriptor borrowed from `file`.
        let rc = unsafe { libc::fdatasync(fd) };
        if rc == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = full_fsync;
        // SAFETY: `fd` is a valid open file descriptor borrowed from `file`.
        let rc = unsafe { libc::fsync(fd) };
        if rc == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

/// Sync a directory entry table to durable storage.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    let f = File::open(dir)?;
    // SAFETY: `f` is an open directory descriptor for the duration of this call.
    let rc = unsafe { libc::fsync(f.as_raw_fd()) };
    if rc == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Create `dir` (and any missing ancestors), syncing each newly created directory and its parent.
pub fn create_dir_all_durable(dir: &Path) -> io::Result<()> {
    let abs = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };
    let mut missing: Vec<PathBuf> = Vec::new();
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
                    sync_dir(parent)?;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && p.is_dir() => {}
            Err(e) => return Err(e),
        }
    }
    if !missing.is_empty() {
        sync_dir(&abs)?;
    }
    Ok(())
}

/// Atomically create a brand-new leaf directory at `dir` (failing with `AlreadyExists` if
/// `dir` already exists), durably syncing any newly created parents, `dir`'s parent, and `dir`.
pub fn create_dir_exclusive_durable(dir: &Path) -> io::Result<()> {
    let abs = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };
    if let Some(parent) = abs.parent()
        && !parent.as_os_str().is_empty()
        && !parent.exists()
    {
        create_dir_all_durable(parent)?;
    }
    fs::create_dir(&abs)?;
    if let Some(parent) = abs.parent()
        && !parent.as_os_str().is_empty()
    {
        sync_dir(parent)?;
    }
    sync_dir(&abs)?;
    Ok(())
}

/// Exclusive advisory process lock on `shard_root/SHARD_LOCK` held for the lifetime of a
/// running `ShardServer` (including across `Truncate` drop/reopen windows).
pub struct ShardRootLock {
    file: File,
}

impl ShardRootLock {
    pub const FILENAME: &'static str = "SHARD_LOCK";

    pub fn acquire(shard_root: &Path) -> io::Result<Self> {
        let lock_path = shard_root.join(Self::FILENAME);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        // SAFETY: `file` is a valid open file descriptor.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == -1 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EWOULDBLOCK)
                || err.raw_os_error() == Some(libc::EAGAIN)
            {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!("shard root already locked: {}", shard_root.display()),
                ));
            }
            return Err(err);
        }
        Ok(Self { file })
    }
}

impl Drop for ShardRootLock {
    fn drop(&mut self) {
        // SAFETY: `self.file` is open for the duration of `drop`.
        unsafe {
            let _ = libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

/// Compute SipHash-2-4(k0, k1, data) deterministically with zero external dependencies.
#[inline]
pub fn siphash24(k0: u64, k1: u64, data: &[u8]) -> u64 {
    let mut h = SipHasher24::new(k0, k1);
    h.write(data);
    h.finish()
}

struct SipHasher24 {
    v0: u64,
    v1: u64,
    v2: u64,
    v3: u64,
    tail: [u8; 8],
    tail_len: usize,
    total_len: usize,
}

impl SipHasher24 {
    #[inline]
    fn new(k0: u64, k1: u64) -> Self {
        Self {
            v0: k0 ^ 0x736f_6d65_7073_6575,
            v1: k1 ^ 0x646f_7261_6e64_6f6d,
            v2: k0 ^ 0x6c79_6765_6e65_7261,
            v3: k1 ^ 0x7465_6462_7974_6573,
            tail: [0u8; 8],
            tail_len: 0,
            total_len: 0,
        }
    }

    #[inline(always)]
    fn sipround(&mut self) {
        self.v0 = self.v0.wrapping_add(self.v1);
        self.v1 = self.v1.rotate_left(13);
        self.v1 ^= self.v0;
        self.v0 = self.v0.rotate_left(32);
        self.v2 = self.v2.wrapping_add(self.v3);
        self.v3 = self.v3.rotate_left(16);
        self.v3 ^= self.v2;
        self.v0 = self.v0.wrapping_add(self.v3);
        self.v3 = self.v3.rotate_left(21);
        self.v3 ^= self.v0;
        self.v2 = self.v2.wrapping_add(self.v1);
        self.v1 = self.v1.rotate_left(17);
        self.v1 ^= self.v2;
        self.v2 = self.v2.rotate_left(32);
    }

    #[inline(always)]
    fn compress(&mut self, m: u64) {
        self.v3 ^= m;
        self.sipround();
        self.sipround();
        self.v0 ^= m;
    }

    fn write(&mut self, mut data: &[u8]) {
        self.total_len = self.total_len.wrapping_add(data.len());
        if self.tail_len > 0 {
            let need = 8 - self.tail_len;
            let take = need.min(data.len());
            self.tail[self.tail_len..self.tail_len + take].copy_from_slice(&data[..take]);
            self.tail_len += take;
            data = &data[take..];
            if self.tail_len == 8 {
                let m = u64::from_le_bytes(self.tail);
                self.compress(m);
                self.tail_len = 0;
            }
        }
        let (chunks, rem) = data.as_chunks::<8>();
        for c in chunks {
            self.compress(u64::from_le_bytes(*c));
        }
        if !rem.is_empty() {
            self.tail[..rem.len()].copy_from_slice(rem);
            self.tail_len = rem.len();
        }
    }

    fn finish(mut self) -> u64 {
        let mut last = ((self.total_len as u64) & 0xff) << 56;
        for (i, &b) in self.tail[..self.tail_len].iter().enumerate() {
            last |= (b as u64) << (i * 8);
        }
        self.compress(last);
        self.v2 ^= 0xff;
        self.sipround();
        self.sipround();
        self.sipround();
        self.sipround();
        self.v0 ^ self.v1 ^ self.v2 ^ self.v3
    }
}
