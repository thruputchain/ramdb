//! Deterministic key partitioning, durable `SHARD_META`, `SHARD_LOCK`, and directory sync helpers.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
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
            #[cfg(test)]
            meta_io_hook::record_and_check(meta_io_hook::MetaIoOp::WriteTmp)?;
            f.write_all(&raw)?;
            sync_meta_tmp(&f)?;
        }
        #[cfg(test)]
        meta_io_hook::record_and_check(meta_io_hook::MetaIoOp::Rename)?;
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

/// Sync a file's data to durable storage (`fdatasync` on Linux, `F_FULLFSYNC` when `full_fsync`
/// is true or `fsync` when false on macOS, and `fsync` on other Unix platforms), retrying
/// interrupted syscalls (`EINTR`).
pub fn sync_file(file: &File, full_fsync: bool) -> io::Result<()> {
    let fd = file.as_raw_fd();
    #[cfg(target_os = "macos")]
    {
        if full_fsync {
            // SAFETY: `fd` is a valid open file descriptor borrowed from `file`.
            return retry_eintr(|| unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) });
        }
        // SAFETY: `fd` is a valid open file descriptor borrowed from `file`.
        retry_eintr(|| unsafe { libc::fsync(fd) })
    }
    #[cfg(target_os = "linux")]
    {
        let _ = full_fsync;
        // SAFETY: `fd` is a valid open file descriptor borrowed from `file`.
        retry_eintr(|| unsafe { libc::fdatasync(fd) })
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = full_fsync;
        // SAFETY: `fd` is a valid open file descriptor borrowed from `file`.
        retry_eintr(|| unsafe { libc::fsync(fd) })
    }
}

/// Sync a metadata staging file to durable storage before renaming it into place.
fn sync_meta_tmp(file: &File) -> io::Result<()> {
    #[cfg(test)]
    meta_io_hook::record_and_check(meta_io_hook::MetaIoOp::SyncTmp)?;
    file.sync_all()
}

/// Sync a directory entry table to durable storage (`F_FULLFSYNC` on macOS, `fsync` elsewhere,
/// retrying `EINTR` via `std::fs::File::sync_all`).
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(test)]
    meta_io_hook::record_and_check(meta_io_hook::MetaIoOp::SyncDir(dir.to_path_buf()))?;

    // An existing path can be a FIFO. Do not wait for a writer.
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NONBLOCK)
        .open(dir)?
        .sync_all()
}

/// Create `dir` and any missing ancestors. Sync the deepest existing entry before
/// descending, each new entry before creating a child, and the final directory.
/// This requires read access to the parent of the deepest existing directory.
pub fn create_dir_all_durable(dir: &Path) -> io::Result<()> {
    let abs = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };
    let mut missing: Vec<PathBuf> = Vec::new();
    let mut cur = abs.as_path();
    while !cur.try_exists()? {
        missing.push(cur.to_path_buf());
        match cur.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => cur = parent,
            _ => break,
        }
    }
    // A previous creator may have stopped between mkdir and its parent sync.
    if let Some(parent) = fs::canonicalize(cur)?.parent() {
        sync_dir(parent)?;
    }
    for p in missing.iter().rev() {
        create_missing_dir(p)?;
    }
    sync_dir(&abs)
}

fn create_missing_dir(path: &Path) -> io::Result<()> {
    match fs::create_dir(path) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => {}
        Err(e) => return Err(e),
    }
    // A concurrent creator may not have synced the entry yet.
    sync_dir(path.parent().unwrap())
}

/// Atomically create a brand-new leaf directory at `dir` (failing with `AlreadyExists` if
/// `dir` already exists), durably syncing the parent path, `dir`'s parent, and `dir`.
pub fn create_dir_exclusive_durable(dir: &Path) -> io::Result<()> {
    let abs = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };
    if let Some(parent) = abs.parent()
        && !parent.as_os_str().is_empty()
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

#[cfg(test)]
pub(crate) mod meta_io_hook {
    use std::io;
    use std::path::PathBuf;
    use std::sync::{Mutex, MutexGuard};

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub(crate) enum MetaIoOp {
        WriteTmp,
        SyncTmp,
        Rename,
        SyncDir(PathBuf),
    }

    struct HookState {
        recording: bool,
        ops: Vec<MetaIoOp>,
        fail_on: Option<MetaIoOp>,
    }

    static SERIAL: Mutex<()> = Mutex::new(());
    static STATE: Mutex<HookState> = Mutex::new(HookState {
        recording: false,
        ops: Vec::new(),
        fail_on: None,
    });

    pub(crate) struct MetaIoGuard {
        _serial: MutexGuard<'static, ()>,
    }

    impl MetaIoGuard {
        pub(crate) fn start() -> Self {
            let serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
            let mut st = STATE.lock().unwrap_or_else(|e| e.into_inner());
            st.recording = true;
            st.ops.clear();
            st.fail_on = None;
            Self { _serial: serial }
        }

        pub(crate) fn clear(&self) {
            STATE.lock().unwrap_or_else(|e| e.into_inner()).ops.clear();
        }

        pub(crate) fn set_fail_on(&self, op: Option<MetaIoOp>) {
            STATE.lock().unwrap_or_else(|e| e.into_inner()).fail_on = op;
        }

        pub(crate) fn ops(&self) -> Vec<MetaIoOp> {
            STATE.lock().unwrap_or_else(|e| e.into_inner()).ops.clone()
        }
    }

    impl Drop for MetaIoGuard {
        fn drop(&mut self) {
            let mut st = STATE.lock().unwrap_or_else(|e| e.into_inner());
            st.recording = false;
            st.ops.clear();
            st.fail_on = None;
        }
    }

    pub(crate) fn record_and_check(op: MetaIoOp) -> io::Result<()> {
        let mut st = STATE.lock().unwrap_or_else(|e| e.into_inner());
        if st.recording {
            st.ops.push(op.clone());
        }
        if st.fail_on.as_ref() == Some(&op) {
            return Err(io::Error::other(format!(
                "injected SHARD_META {op:?} failure"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::meta_io_hook::{MetaIoGuard, MetaIoOp};
    use super::*;

    fn syncs(paths: &[&Path]) -> Vec<MetaIoOp> {
        paths
            .iter()
            .map(|p| MetaIoOp::SyncDir(p.to_path_buf()))
            .collect()
    }

    fn interrupted_root(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("ramdb-shard-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir(&dir).unwrap();
        fs::canonicalize(dir).unwrap()
    }

    #[test]
    fn durable_mkdir_syncs_parent_when_another_creator_won() {
        let guard = MetaIoGuard::start();
        let root = interrupted_root("race");
        create_missing_dir(&root).unwrap();
        assert_eq!(guard.ops(), syncs(&[root.parent().unwrap()]));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn durable_reopen_syncs_existing_entry_and_leaf() {
        let guard = MetaIoGuard::start();
        let root = interrupted_root("reopen");
        create_dir_all_durable(&root).unwrap();
        assert_eq!(guard.ops(), syncs(&[root.parent().unwrap(), &root]));

        let file = root.join("file");
        fs::write(&file, []).unwrap();
        assert!(create_dir_all_durable(&file).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn durable_creation_stops_before_descending_past_unsynced_entry() {
        let guard = MetaIoGuard::start();
        let root = interrupted_root("nested");
        let child = root.join("subdir");
        let leaf = child.join("manifest");
        guard.set_fail_on(Some(MetaIoOp::SyncDir(root.parent().unwrap().to_owned())));
        create_dir_all_durable(&leaf).unwrap_err();
        assert!(!child.exists());

        guard.set_fail_on(Some(MetaIoOp::SyncDir(root.clone())));
        create_dir_all_durable(&leaf).unwrap_err();
        assert!(child.is_dir());
        assert!(!leaf.exists());

        guard.clear();
        guard.set_fail_on(None);
        create_dir_all_durable(&leaf).unwrap();
        assert_eq!(guard.ops(), syncs(&[&root, &child, &leaf]));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn durable_exclusive_creation_prepares_existing_parent_first() {
        let guard = MetaIoGuard::start();
        let root = interrupted_root("exclusive");
        let leaf = root.join("shard");
        guard.set_fail_on(Some(MetaIoOp::SyncDir(root.parent().unwrap().to_owned())));
        create_dir_exclusive_durable(&leaf).unwrap_err();
        assert!(!leaf.exists());

        guard.clear();
        guard.set_fail_on(None);
        create_dir_exclusive_durable(&leaf).unwrap();
        assert_eq!(
            guard.ops(),
            syncs(&[root.parent().unwrap(), &root, &root, &leaf])
        );
        assert_eq!(
            create_dir_exclusive_durable(&leaf).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn save_atomic_syncs_tmp_renames_and_syncs_dir_in_order() {
        let dir = std::env::temp_dir().join(format!(
            "ramdb-shard-meta-sync-guard-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let meta = ShardMeta {
            cluster_id: 1,
            shard_id: 0,
            num_shards: 2,
            topology_gen: 1,
            partition: PartitionConfig {
                seed_k0: 10,
                seed_k1: 20,
                prefix_len: 0,
            },
            coordinator_epoch: 3,
            last_writer_id: Some(7),
        };

        let guard = MetaIoGuard::start();
        meta.save_atomic(&dir).unwrap();
        assert_eq!(
            guard.ops(),
            vec![
                MetaIoOp::WriteTmp,
                MetaIoOp::SyncTmp,
                MetaIoOp::Rename,
                MetaIoOp::SyncDir(dir.clone()),
            ],
            "save_atomic must write tmp, sync tmp, rename, then sync_dir"
        );
        assert_eq!(ShardMeta::load(&dir).unwrap(), meta);

        // Injecting failure on post-rename SyncDir must propagate an error instead of returning Ok.
        guard.clear();
        guard.set_fail_on(Some(MetaIoOp::SyncDir(dir.clone())));
        let mut next = meta;
        next.coordinator_epoch = 4;
        let err = next
            .save_atomic(&dir)
            .expect_err("save_atomic must propagate post-rename sync_dir error");
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert_eq!(
            guard.ops(),
            vec![
                MetaIoOp::WriteTmp,
                MetaIoOp::SyncTmp,
                MetaIoOp::Rename,
                MetaIoOp::SyncDir(dir.clone()),
            ]
        );
        drop(guard);

        let _ = fs::remove_dir_all(&dir);
    }
}
