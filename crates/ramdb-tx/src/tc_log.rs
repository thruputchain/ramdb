//! Durable Transaction Coordinator (TC) redo log for disaggregated `ramdb-tx` mode.
//!
//! 100% safe Rust (`#![forbid(unsafe_code)]`) sequential CRC32C-framed epoch log:
//! - Exclusive directory lock (`TC_LOCK`) via `File::try_lock()`.
//! - Atomic, checksummed `TC_META` binding `(cluster_id, num_shards, topology_gen, partition,
//!   gc_base_lsn, tc_id)`.
//! - Contiguous segment files `{begin_lsn}.tlog`, each starting with a 32-byte checksummed header
//!   followed by salted checksummed epoch frames (`TCEP`).
//! - Read-only scan in [`TcLog::open`]; disk mutations (torn-tail truncation, torn rollover
//!   removal, genesis creation, and pre-replay fsync) run only in [`TcLog::finalize_after_fence`]
//!   after shards are fenced and validated.
//! - Rejects interior corruption in the final segment by scanning for subsequent valid frames
//!   before allowing truncation.
//! - Crash-safe GC: atomically persists advanced `gc_base_lsn` in `TC_META` BEFORE unlinking
//!   superseded `.tlog` segments in ascending order with per-unlink `sync_dir`.

use std::collections::hash_map::RandomState;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::hash::{BuildHasher as _, Hasher as _};
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use ramdb::TornTailReason;
use ramdb::crc32c::{crc32c, crc32c_append};
use ramdb_shard::{ClusterConfig, PartitionConfig, WriteOp as ShardWriteOp};

use crate::error::{Result, TxError};

const TC_LOCK_NAME: &str = "TC_LOCK";
const TC_META_NAME: &str = "TC_META";
const TC_META_TMP_NAME: &str = "TC_META.tmp";

const TC_META_MAGIC: [u8; 8] = *b"RMDBTCM1";
const TC_META_VERSION: u32 = 2;
const TC_META_SIZE: usize = 72;

const TLOG_MAGIC: [u8; 8] = *b"RMDBTLG1";
const TLOG_VERSION: u32 = 2;
const TLOG_HEADER_SIZE: usize = 32;

const FRAME_MAGIC: [u8; 4] = *b"TCEP";
const FRAME_HEADER_SIZE: usize = 24;

fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(test)]
    tc_fault::check_sync_dir(dir)?;
    ramdb_shard::meta::sync_dir(dir)
}

#[inline]
fn write_all_checked(file: &mut File, buf: &[u8]) -> io::Result<()> {
    #[cfg(test)]
    if let Some((partial_bytes, err)) = tc_fault::take_write_fault() {
        if let Some(limit) = partial_bytes
            && limit > 0
        {
            let n = limit.min(buf.len());
            let _ = file.write_all(&buf[..n]);
        }
        return Err(err);
    }
    file.write_all(buf)
}

#[inline]
fn read_exact_checked(file: &mut File, buf: &mut [u8]) -> io::Result<()> {
    #[cfg(test)]
    tc_fault::check_op(tc_fault::TcFaultOp::Read)?;
    file.read_exact(buf)
}

#[inline]
fn read_file_checked(path: &Path) -> io::Result<Vec<u8>> {
    #[cfg(test)]
    {
        tc_fault::check_op(tc_fault::TcFaultOp::Open)?;
        tc_fault::check_op(tc_fault::TcFaultOp::Read)?;
    }
    fs::read(path)
}

#[inline]
fn open_read_checked(path: &Path) -> io::Result<File> {
    #[cfg(test)]
    tc_fault::check_op(tc_fault::TcFaultOp::Open)?;
    File::open(path)
}

#[inline]
fn open_opts_checked(opts: &OpenOptions, path: &Path) -> io::Result<File> {
    #[cfg(test)]
    tc_fault::check_op(tc_fault::TcFaultOp::Open)?;
    opts.open(path)
}

#[inline]
fn read_dir_checked(dir: &Path) -> io::Result<fs::ReadDir> {
    #[cfg(test)]
    tc_fault::check_op(tc_fault::TcFaultOp::ReadDir)?;
    fs::read_dir(dir)
}

#[inline]
fn rename_checked(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(test)]
    tc_fault::check_op(tc_fault::TcFaultOp::Rename)?;
    fs::rename(from, to)
}

#[inline]
fn remove_file_checked(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    tc_fault::check_op(tc_fault::TcFaultOp::RemoveFile)?;
    fs::remove_file(path)
}

#[inline]
fn set_len_checked(file: &File, len: u64) -> io::Result<()> {
    #[cfg(test)]
    tc_fault::check_op(tc_fault::TcFaultOp::SetLen)?;
    file.set_len(len)
}

/// Publish each directory entry before creating children. An interrupted call
/// can leave only its last mkdir waiting for a parent sync. Keep this ordering
/// local so each sync passes through the TC fault hook even with older shards.
fn create_dir_all_durable(dir: &Path) -> io::Result<PathBuf> {
    let abs = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };
    let mut missing = Vec::new();
    let mut cur = abs.as_path();
    loop {
        match fs::metadata(cur) {
            Ok(meta) if meta.is_dir() => break,
            Ok(_) => return Err(io::ErrorKind::NotADirectory.into()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                missing.push(cur);
                cur = cur.parent().ok_or(e)?;
            }
            Err(e) => return Err(e),
        }
    }

    let existing = fs::canonicalize(cur)?;
    if let Some(parent) = existing.parent() {
        sync_dir(parent)?;
    }
    for path in missing.iter().rev() {
        create_missing_dir(path)?;
    }
    let canon = if missing.is_empty() {
        existing
    } else {
        fs::canonicalize(&abs)?
    };
    sync_dir(&canon)?;
    Ok(canon)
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

fn sync_file_data(file: &File, full_fsync: bool) -> io::Result<()> {
    #[cfg(test)]
    tc_fault::check_op(tc_fault::TcFaultOp::SyncFile)?;
    ramdb_shard::meta::sync_file(file, full_fsync)
}

fn sync_file_meta(file: &File, full_fsync: bool) -> io::Result<()> {
    #[cfg(test)]
    tc_fault::check_op(tc_fault::TcFaultOp::SyncFile)?;
    if cfg!(target_os = "macos") {
        ramdb_shard::meta::sync_file(file, full_fsync)
    } else {
        file.sync_all()
    }
}

fn storage_io(e: io::Error) -> TxError {
    TxError::Storage(ramdb::Error::Io(e))
}

fn corruption(msg: impl Into<String>) -> TxError {
    TxError::Storage(ramdb::Error::corruption(msg))
}

fn generate_tc_id() -> u64 {
    let mut h = RandomState::new().build_hasher();
    h.write_u32(std::process::id());
    if let Ok(d) = SystemTime::now().duration_since(UNIX_EPOCH) {
        h.write_u128(d.as_nanos());
    }
    let id = h.finish();
    if id == 0 { 1 } else { id }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TcMeta {
    pub(crate) cluster_id: u64,
    pub(crate) num_shards: u32,
    pub(crate) topology_gen: u64,
    pub(crate) partition: PartitionConfig,
    pub(crate) gc_base_lsn: u64,
    /// Permanent non-zero random owner ID for this `TcLog` instance, sent in `Hello` and
    /// persisted into each shard's `SHARD_META.last_writer_id` on the session's first write or
    /// truncate so restarts distinguish harmless probes/connects and retries of our own
    /// interrupted `Hello` from foreign history mutations.
    pub(crate) tc_id: u64,
}

impl TcMeta {
    fn from_cluster(cfg: &ClusterConfig, gc_base_lsn: u64, tc_id: u64) -> Self {
        let num_shards = u32::try_from(cfg.endpoints.len()).expect("validated shard count");
        assert!(num_shards > 0, "cluster must have at least 1 shard");
        assert!(tc_id != 0, "tc_id must be non-zero");
        Self {
            cluster_id: cfg.cluster_id,
            num_shards,
            topology_gen: cfg.topology_gen,
            partition: cfg.partition,
            gc_base_lsn,
            tc_id,
        }
    }

    fn matches_topology(&self, other: &Self) -> bool {
        self.cluster_id == other.cluster_id
            && self.num_shards == other.num_shards
            && self.topology_gen == other.topology_gen
            && self.partition == other.partition
    }

    fn encode(&self) -> [u8; TC_META_SIZE] {
        let mut buf = [0u8; TC_META_SIZE];
        buf[0..8].copy_from_slice(&TC_META_MAGIC);
        buf[8..12].copy_from_slice(&TC_META_VERSION.to_le_bytes());
        buf[12..16].copy_from_slice(&self.num_shards.to_le_bytes());
        buf[16..24].copy_from_slice(&self.cluster_id.to_le_bytes());
        buf[24..32].copy_from_slice(&self.topology_gen.to_le_bytes());
        buf[32..40].copy_from_slice(&self.partition.seed_k0.to_le_bytes());
        buf[40..48].copy_from_slice(&self.partition.seed_k1.to_le_bytes());
        buf[48..50].copy_from_slice(&self.partition.prefix_len.to_le_bytes());
        buf[50..52].copy_from_slice(&0u16.to_le_bytes());
        buf[52..60].copy_from_slice(&self.gc_base_lsn.to_le_bytes());
        buf[60..68].copy_from_slice(&self.tc_id.to_le_bytes());
        let crc = crc32c(&buf[0..68]);
        buf[68..72].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    fn decode(buf: &[u8]) -> Result<Self> {
        if buf.len() != TC_META_SIZE {
            return Err(corruption(format!(
                "invalid TC_META length: {} (expected {TC_META_SIZE})",
                buf.len()
            )));
        }
        if buf[0..8] != TC_META_MAGIC {
            return Err(corruption("invalid TC_META magic"));
        }
        let stored_crc = u32::from_le_bytes(buf[68..72].try_into().unwrap());
        let calc_crc = crc32c(&buf[0..68]);
        if stored_crc != calc_crc {
            return Err(corruption("TC_META CRC32C mismatch"));
        }
        let version = u32::from_le_bytes(buf[8..12].try_into().unwrap());
        if version != TC_META_VERSION {
            return Err(corruption(format!("unsupported TC_META version {version}")));
        }
        let num_shards = u32::from_le_bytes(buf[12..16].try_into().unwrap());
        if num_shards == 0 {
            return Err(corruption("TC_META has num_shards == 0"));
        }
        let reserved = u16::from_le_bytes(buf[50..52].try_into().unwrap());
        if reserved != 0 {
            return Err(corruption("TC_META non-zero reserved field"));
        }
        let tc_id = u64::from_le_bytes(buf[60..68].try_into().unwrap());
        if tc_id == 0 {
            return Err(corruption("TC_META has tc_id == 0"));
        }
        Ok(Self {
            num_shards,
            cluster_id: u64::from_le_bytes(buf[16..24].try_into().unwrap()),
            topology_gen: u64::from_le_bytes(buf[24..32].try_into().unwrap()),
            partition: PartitionConfig {
                seed_k0: u64::from_le_bytes(buf[32..40].try_into().unwrap()),
                seed_k1: u64::from_le_bytes(buf[40..48].try_into().unwrap()),
                prefix_len: u16::from_le_bytes(buf[48..50].try_into().unwrap()),
            },
            gc_base_lsn: u64::from_le_bytes(buf[52..60].try_into().unwrap()),
            tc_id,
        })
    }

    fn persist_atomic(&self, dir: &Path, full_fsync: bool) -> io::Result<()> {
        let tmp_path = dir.join(TC_META_TMP_NAME);
        let final_path = dir.join(TC_META_NAME);
        let bytes = self.encode();
        let mut opts = OpenOptions::new();
        opts.create(true).truncate(true).write(true);
        let mut f = open_opts_checked(&opts, &tmp_path)?;
        write_all_checked(&mut f, &bytes)?;
        sync_file_meta(&f, full_fsync)?;
        drop(f);
        rename_checked(&tmp_path, &final_path)?;
        sync_dir(dir)?;
        Ok(())
    }
}

fn generate_file_salt() -> io::Result<u64> {
    ramdb::format::random_file_salt().map_err(|e| match e {
        ramdb::Error::Io(io_err) => io_err,
        other => io::Error::other(other.to_string()),
    })
}

fn check_tlog_version_if_magic(prefix: &[u8; 12]) -> Result<()> {
    if prefix[0..8] == TLOG_MAGIC {
        let version = u32::from_le_bytes(prefix[8..12].try_into().unwrap());
        if version != TLOG_VERSION {
            return Err(TxError::Storage(ramdb::Error::UnsupportedVersion {
                found: u16::try_from(version).unwrap_or(u16::MAX),
            }));
        }
    }
    Ok(())
}

#[inline]
fn tlog_frame_header_crc(prefix: &[u8; 20], file_salt: u64) -> u32 {
    crc32c_append(file_salt as u32, prefix)
}

#[inline]
fn tlog_frame_payload_crc(payload: &[u8], file_salt: u64) -> u32 {
    crc32c_append((file_salt >> 32) as u32, payload)
}

fn encode_tlog_header(begin_lsn: u64, file_salt: u64) -> [u8; TLOG_HEADER_SIZE] {
    let mut buf = [0u8; TLOG_HEADER_SIZE];
    buf[0..8].copy_from_slice(&TLOG_MAGIC);
    buf[8..12].copy_from_slice(&TLOG_VERSION.to_le_bytes());
    buf[12..20].copy_from_slice(&begin_lsn.to_le_bytes());
    buf[20..28].copy_from_slice(&file_salt.to_le_bytes());
    let crc = crc32c(&buf[0..28]);
    buf[28..32].copy_from_slice(&crc.to_le_bytes());
    buf
}

fn decode_tlog_header(buf: &[u8; TLOG_HEADER_SIZE], path: &Path) -> Result<(u64, u64)> {
    if buf[0..8] != TLOG_MAGIC {
        return Err(corruption(format!(
            "invalid tlog magic in {}",
            path.display()
        )));
    }
    check_tlog_version_if_magic(buf[0..12].try_into().unwrap())?;
    let stored = u32::from_le_bytes(buf[28..32].try_into().unwrap());
    if stored != crc32c(&buf[0..28]) {
        return Err(corruption(format!(
            "tlog header CRC mismatch in {}",
            path.display()
        )));
    }
    let begin_lsn = u64::from_le_bytes(buf[12..20].try_into().unwrap());
    let file_salt = u64::from_le_bytes(buf[20..28].try_into().unwrap());
    Ok((begin_lsn, file_salt))
}

fn tlog_filename(begin_lsn: u64) -> String {
    format!("{begin_lsn}.tlog")
}

fn parse_tlog_filename(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".tlog")?;
    let lsn = stem.parse::<u64>().ok()?;
    if tlog_filename(lsn) != name {
        return None;
    }
    Some(lsn)
}

fn encode_epoch_frame(
    dst: &mut Vec<u8>,
    lsn: u64,
    file_salt: u64,
    ops: &[ShardWriteOp],
) -> io::Result<()> {
    let op_count = u32::try_from(ops.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many ops in TC epoch"))?;

    let mut payload_len = 4usize;
    for op in ops {
        match op {
            ShardWriteOp::Put { key, value } => {
                let _ = u32::try_from(key.len()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "key exceeds u32::MAX")
                })?;
                let _ = u32::try_from(value.len()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "value exceeds u32::MAX")
                })?;
                payload_len = payload_len
                    .checked_add(1 + 4)
                    .and_then(|n| n.checked_add(key.len()))
                    .and_then(|n| n.checked_add(4))
                    .and_then(|n| n.checked_add(value.len()))
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "TC epoch payload overflow")
                    })?;
            }
            ShardWriteOp::Remove { key } => {
                let _ = u32::try_from(key.len()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "key exceeds u32::MAX")
                })?;
                payload_len = payload_len
                    .checked_add(1 + 4)
                    .and_then(|n| n.checked_add(key.len()))
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "TC epoch payload overflow")
                    })?;
            }
        }
    }
    let payload_len_u32 = u32::try_from(payload_len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "TC epoch payload exceeds u32::MAX",
        )
    })?;

    dst.clear();
    dst.reserve(FRAME_HEADER_SIZE + payload_len);
    dst.resize(FRAME_HEADER_SIZE, 0);

    dst.extend_from_slice(&op_count.to_le_bytes());
    for op in ops {
        match op {
            ShardWriteOp::Put { key, value } => {
                dst.push(1);
                dst.extend_from_slice(&(key.len() as u32).to_le_bytes());
                dst.extend_from_slice(key);
                dst.extend_from_slice(&(value.len() as u32).to_le_bytes());
                dst.extend_from_slice(value);
            }
            ShardWriteOp::Remove { key } => {
                dst.push(2);
                dst.extend_from_slice(&(key.len() as u32).to_le_bytes());
                dst.extend_from_slice(key);
            }
        }
    }
    debug_assert_eq!(dst.len(), FRAME_HEADER_SIZE + payload_len);

    let payload_crc = tlog_frame_payload_crc(&dst[FRAME_HEADER_SIZE..], file_salt);
    dst[0..4].copy_from_slice(&FRAME_MAGIC);
    dst[4..8].copy_from_slice(&payload_len_u32.to_le_bytes());
    dst[8..16].copy_from_slice(&lsn.to_le_bytes());
    dst[16..20].copy_from_slice(&payload_crc.to_le_bytes());
    let hdr_crc = tlog_frame_header_crc(dst[0..20].try_into().unwrap(), file_salt);
    dst[20..24].copy_from_slice(&hdr_crc.to_le_bytes());
    Ok(())
}

fn decode_epoch_payload(payload: &[u8]) -> Result<Vec<ShardWriteOp>> {
    if payload.len() < 4 {
        return Err(corruption("TC epoch payload shorter than op_count"));
    }
    let op_count = u32::from_le_bytes(payload[0..4].try_into().unwrap()) as usize;
    let mut off = 4usize;
    // Minimum encoded op is Remove with a 1-byte key (1 + 4 + 1 = 6 bytes).
    if op_count > (payload.len() - off) / 6 {
        return Err(corruption(format!(
            "TC epoch op_count {op_count} exceeds payload size {}",
            payload.len()
        )));
    }
    let mut ops = Vec::with_capacity(op_count);
    for _ in 0..op_count {
        if off >= payload.len() {
            return Err(corruption("truncated TC epoch op kind"));
        }
        let kind = payload[off];
        off += 1;
        if payload.len() - off < 4 {
            return Err(corruption("truncated TC epoch key_len"));
        }
        let key_len = u32::from_le_bytes(payload[off..off + 4].try_into().unwrap()) as usize;
        off += 4;
        if key_len == 0 || payload.len() - off < key_len {
            return Err(corruption("invalid or truncated TC epoch key"));
        }
        let key = payload[off..off + key_len].to_vec();
        off += key_len;
        match kind {
            1 => {
                if payload.len() - off < 4 {
                    return Err(corruption("truncated TC epoch val_len"));
                }
                let val_len =
                    u32::from_le_bytes(payload[off..off + 4].try_into().unwrap()) as usize;
                off += 4;
                if payload.len() - off < val_len {
                    return Err(corruption("truncated TC epoch value"));
                }
                let value = payload[off..off + val_len].to_vec();
                off += val_len;
                ops.push(ShardWriteOp::Put { key, value });
            }
            2 => ops.push(ShardWriteOp::Remove { key }),
            _ => {
                return Err(corruption(format!("invalid TC epoch op kind {kind}")));
            }
        }
    }
    if off != payload.len() {
        return Err(corruption("trailing bytes in TC epoch payload"));
    }
    Ok(ops)
}

fn rest_is_zero(file: &mut File, from_off: u64, file_len: u64) -> io::Result<bool> {
    file.seek(SeekFrom::Start(from_off))?;
    let mut buf = [0u8; 8192];
    let mut rem = file_len - from_off;
    while rem > 0 {
        let to_read = (rem as usize).min(buf.len());
        read_exact_checked(file, &mut buf[..to_read])?;
        if buf[..to_read].iter().any(|&b| b != 0) {
            return Ok(false);
        }
        rem -= to_read as u64;
    }
    Ok(true)
}

/// Scan `file[start_off..file_len]` for any valid `TCEP` frame with `frame_lsn > min_lsn`.
/// Used before classifying a corrupt header/payload on the final segment as a torn tail so
/// interior corruption never silently truncates valid later epochs.
fn contains_valid_frame_after(
    file: &mut File,
    start_off: u64,
    file_len: u64,
    min_lsn: u64,
    file_salt: u64,
) -> io::Result<bool> {
    if file_len.saturating_sub(start_off) < FRAME_HEADER_SIZE as u64 {
        return Ok(false);
    }
    let mut tail = Vec::with_capacity((file_len - start_off).min(4 * 1024 * 1024) as usize);
    file.seek(SeekFrom::Start(start_off))?;
    let mut pos = start_off;
    let mut window = [0u8; 64 * 1024];
    let mut carry_len = 0usize;

    while pos < file_len {
        let to_read = ((file_len - pos) as usize).min(window.len() - carry_len);
        read_exact_checked(file, &mut window[carry_len..carry_len + to_read])?;
        let chunk_len = carry_len + to_read;
        let base_off = pos - carry_len as u64;

        let scan_end = chunk_len.saturating_sub(FRAME_HEADER_SIZE - 1);
        for i in 0..scan_end {
            if window[i..i + 4] != FRAME_MAGIC {
                continue;
            }
            let hdr: &[u8; FRAME_HEADER_SIZE] =
                window[i..i + FRAME_HEADER_SIZE].try_into().unwrap();
            let stored_hdr_crc = u32::from_le_bytes(hdr[20..24].try_into().unwrap());
            if stored_hdr_crc != tlog_frame_header_crc(hdr[0..20].try_into().unwrap(), file_salt) {
                continue;
            }
            let payload_len = u32::from_le_bytes(hdr[4..8].try_into().unwrap()) as u64;
            let frame_lsn = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
            if frame_lsn <= min_lsn {
                continue;
            }
            let frame_off = base_off + i as u64;
            let payload_start = frame_off + FRAME_HEADER_SIZE as u64;
            if file_len.saturating_sub(payload_start) < payload_len {
                continue;
            }
            let plen = payload_len as usize;
            tail.resize(plen, 0);
            file.seek(SeekFrom::Start(payload_start))?;
            read_exact_checked(file, &mut tail)?;
            let stored_payload_crc = u32::from_le_bytes(hdr[16..20].try_into().unwrap());
            if stored_payload_crc == tlog_frame_payload_crc(&tail, file_salt)
                && decode_epoch_payload(&tail).is_ok()
            {
                return Ok(true);
            }
            // Restore read cursor to resume scanning the stream.
            file.seek(SeekFrom::Start(pos + to_read as u64))?;
        }

        pos += to_read as u64;
        let keep = chunk_len.min(FRAME_HEADER_SIZE - 1);
        window.copy_within(chunk_len - keep..chunk_len, 0);
        carry_len = keep;
    }
    Ok(false)
}

#[derive(Clone, Debug)]
struct SegmentInfo {
    begin_lsn: u64,
    end_lsn: u64,
    valid_bytes: u64,
    file_salt: u64,
    path: PathBuf,
}

enum TailFailure {
    Reason {
        reason: TornTailReason,
        check_later_frames: bool,
    },
    Fatal(TxError),
}

fn scan_segment(
    path: &Path,
    expected_begin_lsn: u64,
    is_final: bool,
    gc_base_lsn: u64,
) -> std::result::Result<(SegmentInfo, Option<(u64, TornTailReason)>), TxError> {
    let mut file = open_read_checked(path).map_err(storage_io)?;
    let file_len = file.metadata().map_err(storage_io)?.len();
    if file_len < TLOG_HEADER_SIZE as u64 {
        if file_len >= 12 {
            let mut prefix = [0u8; 12];
            read_exact_checked(&mut file, &mut prefix).map_err(storage_io)?;
            check_tlog_version_if_magic(&prefix)?;
        }
        return Err(corruption(format!(
            "truncated TC log header in {} ({file_len} bytes)",
            path.display()
        )));
    }
    let mut hdr = [0u8; TLOG_HEADER_SIZE];
    read_exact_checked(&mut file, &mut hdr).map_err(storage_io)?;
    let (begin_lsn, file_salt) = decode_tlog_header(&hdr, path)?;
    if begin_lsn != expected_begin_lsn {
        return Err(corruption(format!(
            "TC log {} header begin_lsn {begin_lsn} != filename {expected_begin_lsn}",
            path.display()
        )));
    }

    let mut cur_lsn = begin_lsn;
    let mut off = TLOG_HEADER_SIZE as u64;
    let mut frame_hdr = [0u8; FRAME_HEADER_SIZE];
    let mut payload_buf = Vec::new();
    let mut torn: Option<(u64, TornTailReason)> = None;

    while off < file_len {
        let rem = file_len - off;
        let fail = if rem < FRAME_HEADER_SIZE as u64 {
            Some(TailFailure::Reason {
                reason: TornTailReason::TruncatedFrameHeader,
                check_later_frames: false,
            })
        } else {
            read_exact_checked(&mut file, &mut frame_hdr).map_err(storage_io)?;
            if frame_hdr == [0u8; FRAME_HEADER_SIZE] {
                if rest_is_zero(&mut file, off + FRAME_HEADER_SIZE as u64, file_len)
                    .map_err(storage_io)?
                {
                    Some(TailFailure::Reason {
                        reason: TornTailReason::ZeroFilledTail,
                        check_later_frames: false,
                    })
                } else {
                    Some(TailFailure::Reason {
                        reason: TornTailReason::CorruptZeroHeaderTail,
                        check_later_frames: true,
                    })
                }
            } else if frame_hdr[0..4] != FRAME_MAGIC {
                Some(TailFailure::Reason {
                    reason: TornTailReason::CorruptFrameHeader,
                    check_later_frames: true,
                })
            } else {
                let stored_hdr_crc = u32::from_le_bytes(frame_hdr[20..24].try_into().unwrap());
                if stored_hdr_crc
                    != tlog_frame_header_crc(frame_hdr[0..20].try_into().unwrap(), file_salt)
                {
                    Some(TailFailure::Reason {
                        reason: TornTailReason::CorruptFrameHeader,
                        check_later_frames: true,
                    })
                } else {
                    let payload_len =
                        u32::from_le_bytes(frame_hdr[4..8].try_into().unwrap()) as u64;
                    let frame_lsn = u64::from_le_bytes(frame_hdr[8..16].try_into().unwrap());
                    let expected_lsn = cur_lsn
                        .checked_add(1)
                        .ok_or_else(|| corruption("TC log LSN overflow during recovery scan"))?;
                    if frame_lsn != expected_lsn {
                        Some(TailFailure::Fatal(corruption(format!(
                            "TC log {} LSN discontinuity: got {frame_lsn}, expected {expected_lsn}",
                            path.display()
                        ))))
                    } else if rem - (FRAME_HEADER_SIZE as u64) < payload_len {
                        Some(TailFailure::Reason {
                            reason: TornTailReason::TruncatedCommitPayload,
                            check_later_frames: false,
                        })
                    } else {
                        let plen = payload_len as usize;
                        payload_buf.resize(plen, 0);
                        read_exact_checked(&mut file, &mut payload_buf).map_err(storage_io)?;
                        let stored_payload_crc =
                            u32::from_le_bytes(frame_hdr[16..20].try_into().unwrap());
                        if stored_payload_crc != tlog_frame_payload_crc(&payload_buf, file_salt) {
                            Some(TailFailure::Reason {
                                reason: TornTailReason::CommitPayloadCrcMismatch,
                                check_later_frames: true,
                            })
                        } else if let Err(e) = decode_epoch_payload(&payload_buf) {
                            Some(TailFailure::Fatal(e))
                        } else {
                            cur_lsn = frame_lsn;
                            off += FRAME_HEADER_SIZE as u64 + payload_len;
                            None
                        }
                    }
                }
            }
        };

        if let Some(failure) = fail {
            match failure {
                TailFailure::Fatal(e) => return Err(e),
                TailFailure::Reason {
                    reason,
                    check_later_frames,
                } => {
                    if !is_final || cur_lsn < gc_base_lsn {
                        return Err(corruption(format!(
                            "corrupt TC log {} at offset {off} (lsn={cur_lsn}, gc_base={gc_base_lsn}): {reason:?}",
                            path.display()
                        )));
                    }
                    if check_later_frames
                        && contains_valid_frame_after(
                            &mut file,
                            off + 1,
                            file_len,
                            cur_lsn,
                            file_salt,
                        )
                        .map_err(storage_io)?
                    {
                        return Err(corruption(format!(
                            "interior corruption in TC log {} at offset {off} (valid later epoch exists): {reason:?}",
                            path.display()
                        )));
                    }
                    let truncated = file_len - off;
                    torn = Some((truncated, reason));
                    break;
                }
            }
        }
    }

    Ok((
        SegmentInfo {
            begin_lsn,
            end_lsn: cur_lsn,
            valid_bytes: off,
            file_salt,
            path: path.to_path_buf(),
        },
        torn,
    ))
}

fn read_segment_epochs_after(
    seg: &SegmentInfo,
    from_lsn: u64,
    out: &mut Vec<(u64, Vec<ShardWriteOp>)>,
) -> Result<()> {
    if seg.end_lsn <= from_lsn {
        return Ok(());
    }
    let mut file = open_read_checked(&seg.path).map_err(storage_io)?;
    file.seek(SeekFrom::Start(TLOG_HEADER_SIZE as u64))
        .map_err(storage_io)?;
    let mut off = TLOG_HEADER_SIZE as u64;
    let mut frame_hdr = [0u8; FRAME_HEADER_SIZE];
    let mut payload_buf = Vec::new();

    while off < seg.valid_bytes {
        read_exact_checked(&mut file, &mut frame_hdr).map_err(storage_io)?;
        let payload_len = u32::from_le_bytes(frame_hdr[4..8].try_into().unwrap()) as usize;
        let frame_lsn = u64::from_le_bytes(frame_hdr[8..16].try_into().unwrap());
        let stored_payload_crc = u32::from_le_bytes(frame_hdr[16..20].try_into().unwrap());
        if frame_lsn <= from_lsn {
            off += FRAME_HEADER_SIZE as u64 + payload_len as u64;
            file.seek(SeekFrom::Start(off)).map_err(storage_io)?;
            continue;
        }
        payload_buf.resize(payload_len, 0);
        read_exact_checked(&mut file, &mut payload_buf).map_err(storage_io)?;
        if stored_payload_crc != tlog_frame_payload_crc(&payload_buf, seg.file_salt) {
            return Err(corruption(format!(
                "TC log {} payload CRC mismatch during replay at LSN {frame_lsn}",
                seg.path.display()
            )));
        }
        let ops = decode_epoch_payload(&payload_buf)?;
        out.push((frame_lsn, ops));
        off += FRAME_HEADER_SIZE as u64 + payload_len as u64;
    }
    Ok(())
}

pub(crate) struct TcLog {
    dir: PathBuf,
    meta: TcMeta,
    meta_persisted: bool,
    full_fsync: bool,
    segment_threshold_bytes: u64,
    current_lsn: u64,
    closed_segments: Vec<SegmentInfo>,
    active_segment: Option<SegmentInfo>,
    active_file: Option<File>,
    active_size: u64,
    encode_buf: Vec<u8>,
    pending_remove_rollover: Option<PathBuf>,
    pending_truncate: Option<(PathBuf, u64)>,
    pub(crate) torn_tail_bytes_truncated: u64,
    pub(crate) torn_tail_reason: Option<TornTailReason>,
    // Held last so Drop closes all segment files before releasing the directory lock.
    _lock_file: File,
}

impl TcLog {
    /// Open and validate a TC redo log directory without mutating `TC_META` or `.tlog` segments.
    ///
    /// Creates `dir` if absent, acquires `TC_LOCK`, and removes any leftover `TC_META.tmp` file.
    /// All state-changing log mutations (genesis `TC_META` creation, epoch update, torn rollover
    /// removal, torn-tail truncation, and pre-replay fsync) are deferred to
    /// [`TcLog::finalize_after_fence`], called only after shards are fenced and validated against
    /// `(gc_base_lsn, current_lsn)`.
    pub(crate) fn open(
        dir: &Path,
        cluster_cfg: &ClusterConfig,
        segment_threshold_bytes: u64,
        full_fsync: bool,
    ) -> Result<Self> {
        let expected_meta = TcMeta::from_cluster(cluster_cfg, 0, generate_tc_id());
        assert!(
            segment_threshold_bytes >= 4096,
            "tc_log_segment_bytes must be validated >= 4096"
        );

        let canon_dir = create_dir_all_durable(dir).map_err(storage_io)?;

        let lock_path = canon_dir.join(TC_LOCK_NAME);
        let mut lock_opts = OpenOptions::new();
        lock_opts
            .create(true)
            .read(true)
            .write(true)
            .truncate(false);
        let lock_file = open_opts_checked(&lock_opts, &lock_path).map_err(storage_io)?;
        match lock_file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(TxError::Storage(ramdb::Error::Locked));
            }
            Err(TryLockError::Error(e)) => return Err(storage_io(e)),
        }

        // Remove any leftover atomic-rename temp file from an interrupted TC_META update.
        let tmp_meta = canon_dir.join(TC_META_TMP_NAME);
        if tmp_meta.exists() {
            remove_file_checked(&tmp_meta).map_err(storage_io)?;
            sync_dir(&canon_dir).map_err(storage_io)?;
        }

        let mut tlog_files: Vec<(u64, PathBuf)> = Vec::new();
        for entry in read_dir_checked(&canon_dir).map_err(storage_io)? {
            let entry = entry.map_err(storage_io)?;
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if let Some(begin_lsn) = parse_tlog_filename(name_str) {
                tlog_files.push((begin_lsn, entry.path()));
            }
        }
        tlog_files.sort_by_key(|(lsn, _)| *lsn);

        let meta_path = canon_dir.join(TC_META_NAME);
        if !meta_path.exists() {
            // Allow either a clean empty directory or an interrupted genesis initialization
            // (a single `0.tlog` with <= 32 bytes and zero committed epochs), while still
            // rejecting an unsupported-version `0.tlog` header instead of overwriting it.
            let interrupted_empty_genesis = if tlog_files.len() == 1 && tlog_files[0].0 == 0 {
                let len = fs::metadata(&tlog_files[0].1).map_err(storage_io)?.len();
                if len <= TLOG_HEADER_SIZE as u64 {
                    if len >= 12 {
                        let mut f = open_read_checked(&tlog_files[0].1).map_err(storage_io)?;
                        let mut prefix = [0u8; 12];
                        read_exact_checked(&mut f, &mut prefix).map_err(storage_io)?;
                        check_tlog_version_if_magic(&prefix)?;
                    }
                    true
                } else {
                    false
                }
            } else {
                false
            };
            if !tlog_files.is_empty() && !interrupted_empty_genesis {
                return Err(corruption(format!(
                    "TC redo log directory {} has .tlog segments but is missing {TC_META_NAME}",
                    canon_dir.display()
                )));
            }
            return Ok(Self {
                dir: canon_dir,
                meta: expected_meta,
                meta_persisted: false,
                full_fsync,
                segment_threshold_bytes,
                current_lsn: 0,
                closed_segments: Vec::new(),
                active_segment: None,
                active_file: None,
                active_size: 0,
                encode_buf: Vec::new(),
                pending_remove_rollover: None,
                pending_truncate: None,
                torn_tail_bytes_truncated: 0,
                torn_tail_reason: None,
                _lock_file: lock_file,
            });
        }

        let raw_meta = read_file_checked(&meta_path).map_err(storage_io)?;
        let meta = TcMeta::decode(&raw_meta)?;
        if !meta.matches_topology(&expected_meta) {
            return Err(corruption(format!(
                "TC_META cluster topology mismatch: on-disk {meta:?}, configured {expected_meta:?}"
            )));
        }

        if tlog_files.is_empty() {
            return Err(corruption(format!(
                "TC redo log directory {} has {TC_META_NAME} (gc_base={}) but no .tlog segments",
                canon_dir.display(),
                meta.gc_base_lsn
            )));
        }

        let mut torn_tail_bytes_truncated = 0u64;
        let mut torn_tail_reason = None;
        let mut pending_remove_rollover: Option<PathBuf> = None;

        // Detect an interrupted trailing rollover header (requires >= 2 files and <= 32 bytes
        // with a truncated, zero-filled, or CRC-corrupt header; an unsupported format version or
        // a valid-CRC header with wrong begin_lsn is fatal, not a torn rollover).
        let mut torn_rollover_candidate: Option<(u64, PathBuf, u64, TornTailReason)> = None;
        if tlog_files.len() >= 2 {
            let (last_begin, ref last_path) = *tlog_files.last().unwrap();
            let last_len = fs::metadata(last_path).map_err(storage_io)?.len();
            if last_len <= TLOG_HEADER_SIZE as u64 {
                let header_torn = if last_len < TLOG_HEADER_SIZE as u64 {
                    if last_len >= 12 {
                        let mut f = open_read_checked(last_path).map_err(storage_io)?;
                        let mut prefix = [0u8; 12];
                        read_exact_checked(&mut f, &mut prefix).map_err(storage_io)?;
                        check_tlog_version_if_magic(&prefix)?;
                    }
                    Some(TornTailReason::TruncatedWalFileHeader)
                } else {
                    let mut f = open_read_checked(last_path).map_err(storage_io)?;
                    let mut hdr = [0u8; TLOG_HEADER_SIZE];
                    read_exact_checked(&mut f, &mut hdr).map_err(storage_io)?;
                    if hdr == [0u8; TLOG_HEADER_SIZE] {
                        Some(TornTailReason::ZeroFilledWalFileHeader)
                    } else {
                        match decode_tlog_header(&hdr, last_path) {
                            Ok(_) => None,
                            Err(
                                err @ TxError::Storage(ramdb::Error::UnsupportedVersion { .. }),
                            ) => {
                                return Err(err);
                            }
                            Err(_) => Some(TornTailReason::CorruptFrameHeader),
                        }
                    }
                };
                if let Some(reason) = header_torn {
                    torn_rollover_candidate =
                        Some((last_begin, last_path.clone(), last_len, reason));
                    tlog_files.pop();
                }
            }
        }

        let mut pending_truncate: Option<(PathBuf, u64)> = None;
        let mut segments = Vec::with_capacity(tlog_files.len());
        for (idx, (begin_lsn, path)) in tlog_files.iter().enumerate() {
            let is_final = idx + 1 == tlog_files.len();
            let (seg, seg_torn) = scan_segment(path, *begin_lsn, is_final, meta.gc_base_lsn)?;
            if idx == 0 {
                if seg.begin_lsn > meta.gc_base_lsn {
                    return Err(corruption(format!(
                        "TC log history gap: first segment begins at LSN {}, above gc_base_lsn {}",
                        seg.begin_lsn, meta.gc_base_lsn
                    )));
                }
            } else {
                let prev: &SegmentInfo = &segments[idx - 1];
                if seg.begin_lsn != prev.end_lsn {
                    return Err(corruption(format!(
                        "TC log segment discontinuity: {} ended at LSN {}, next {} begins at {}",
                        prev.path.display(),
                        prev.end_lsn,
                        seg.path.display(),
                        seg.begin_lsn
                    )));
                }
            }
            if let Some((trunc_bytes, reason)) = seg_torn {
                pending_truncate = Some((seg.path.clone(), seg.valid_bytes));
                torn_tail_bytes_truncated = torn_tail_bytes_truncated.saturating_add(trunc_bytes);
                torn_tail_reason = Some(reason);
            }
            segments.push(seg);
        }

        if let Some((rollover_begin, rollover_path, rollover_len, reason)) = torn_rollover_candidate
        {
            let prev = segments.last().unwrap();
            if rollover_begin != prev.end_lsn {
                return Err(corruption(format!(
                    "torn TC rollover {} begins at LSN {rollover_begin}, expected {}",
                    rollover_path.display(),
                    prev.end_lsn
                )));
            }
            pending_remove_rollover = Some(rollover_path);
            if rollover_len > 0 {
                torn_tail_bytes_truncated = torn_tail_bytes_truncated.saturating_add(rollover_len);
                if torn_tail_reason.is_none() {
                    torn_tail_reason = Some(reason);
                }
            }
        }

        let last_seg = segments.pop().unwrap();
        let current_lsn = last_seg.end_lsn;
        if current_lsn < meta.gc_base_lsn {
            return Err(corruption(format!(
                "TC log end LSN {current_lsn} is below TC_META gc_base_lsn {}",
                meta.gc_base_lsn
            )));
        }

        let active_size = last_seg.valid_bytes;
        Ok(Self {
            dir: canon_dir,
            meta,
            meta_persisted: true,
            full_fsync,
            segment_threshold_bytes,
            current_lsn,
            closed_segments: segments,
            active_segment: Some(last_seg),
            active_file: None,
            active_size,
            encode_buf: Vec::new(),
            pending_remove_rollover,
            pending_truncate,
            torn_tail_bytes_truncated,
            torn_tail_reason,
            _lock_file: lock_file,
        })
    }

    pub(crate) fn current_lsn(&self) -> u64 {
        self.current_lsn
    }

    pub(crate) fn gc_base_lsn(&self) -> u64 {
        self.meta.gc_base_lsn
    }

    pub(crate) fn tc_id(&self) -> u64 {
        self.meta.tc_id
    }

    pub(crate) fn meta_persisted(&self) -> bool {
        self.meta_persisted
    }

    /// Apply any deferred recovery disk actions AFTER shard fencing has validated recovery bounds
    /// and durably fsync the active segment + directory BEFORE any epoch is replayed to shards.
    pub(crate) fn finalize_after_fence(&mut self) -> Result<()> {
        if !self.meta_persisted {
            let file_salt = generate_file_salt().map_err(storage_io)?;
            let seg_path = self.dir.join(tlog_filename(0));
            let mut opts = OpenOptions::new();
            opts.create(true).truncate(true).read(true).write(true);
            let mut f = open_opts_checked(&opts, &seg_path).map_err(storage_io)?;
            write_all_checked(&mut f, &encode_tlog_header(0, file_salt)).map_err(storage_io)?;
            sync_file_meta(&f, self.full_fsync).map_err(storage_io)?;
            sync_dir(&self.dir).map_err(storage_io)?;
            self.meta
                .persist_atomic(&self.dir, self.full_fsync)
                .map_err(storage_io)?;
            self.meta_persisted = true;
            self.active_size = TLOG_HEADER_SIZE as u64;
            self.active_segment = Some(SegmentInfo {
                begin_lsn: 0,
                end_lsn: 0,
                valid_bytes: TLOG_HEADER_SIZE as u64,
                file_salt,
                path: seg_path,
            });
            self.active_file = Some(f);
            return Ok(());
        }

        if let Some(rollover_path) = self.pending_remove_rollover.take() {
            match remove_file_checked(&rollover_path) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(storage_io(e)),
            }
            sync_dir(&self.dir).map_err(storage_io)?;
        }

        if let Some((trunc_path, valid_bytes)) = self.pending_truncate.take() {
            let mut opts = OpenOptions::new();
            opts.write(true);
            let f = open_opts_checked(&opts, &trunc_path).map_err(storage_io)?;
            set_len_checked(&f, valid_bytes).map_err(storage_io)?;
            sync_file_meta(&f, self.full_fsync).map_err(storage_io)?;
        }

        let last_seg = self
            .active_segment
            .as_ref()
            .expect("initialized TC log must have active segment");
        let mut active_opts = OpenOptions::new();
        active_opts.read(true).write(true);
        let mut active_file =
            open_opts_checked(&active_opts, &last_seg.path).map_err(storage_io)?;
        // Always sync the recovered final segment and directory BEFORE replaying epochs to
        // shards so page-cache-only frames cannot disappear on power loss after shards apply them.
        sync_file_meta(&active_file, self.full_fsync).map_err(storage_io)?;
        sync_dir(&self.dir).map_err(storage_io)?;
        active_file
            .seek(SeekFrom::Start(last_seg.valid_bytes))
            .map_err(storage_io)?;
        self.active_file = Some(active_file);
        Ok(())
    }

    /// Load all durable epochs strictly after `from_lsn` (`from_lsn + 1 ..= current_lsn`) for
    /// deterministic cluster replay during recovery.
    pub(crate) fn load_epochs_after(&self, from_lsn: u64) -> Result<Vec<(u64, Vec<ShardWriteOp>)>> {
        if from_lsn >= self.current_lsn {
            return Ok(Vec::new());
        }
        assert!(
            from_lsn >= self.meta.gc_base_lsn,
            "replay start LSN {from_lsn} below TC gc_base_lsn {}",
            self.meta.gc_base_lsn
        );
        let mut out = Vec::with_capacity((self.current_lsn - from_lsn) as usize);
        for seg in &self.closed_segments {
            read_segment_epochs_after(seg, from_lsn, &mut out)?;
        }
        if let Some(ref seg) = self.active_segment {
            read_segment_epochs_after(seg, from_lsn, &mut out)?;
        }
        let mut expected = from_lsn + 1;
        for &(lsn, _) in &out {
            assert_eq!(
                lsn, expected,
                "validated TC log replay LSN mismatch: got {lsn}, expected {expected}"
            );
            expected += 1;
        }
        assert_eq!(
            expected,
            self.current_lsn + 1,
            "validated TC log replay ended at {}, expected {}",
            expected - 1,
            self.current_lsn
        );
        Ok(out)
    }

    /// Durably append and fsync one validated epoch (`target_lsn == current_lsn + 1`).
    pub(crate) fn append_epoch(&mut self, target_lsn: u64, ops: &[ShardWriteOp]) -> io::Result<()> {
        debug_assert!(self.meta_persisted);
        debug_assert_eq!(target_lsn, self.current_lsn + 1);
        let active_salt = self
            .active_segment
            .as_ref()
            .expect("TC redo log must have active segment")
            .file_salt;
        encode_epoch_frame(&mut self.encode_buf, target_lsn, active_salt, ops)?;

        let file = self
            .active_file
            .as_mut()
            .expect("TC redo log must be finalized before append");
        write_all_checked(file, &self.encode_buf)?;
        sync_file_data(file, self.full_fsync)?;

        self.current_lsn = target_lsn;
        self.active_size += self.encode_buf.len() as u64;
        if let Some(ref mut seg) = self.active_segment {
            seg.end_lsn = target_lsn;
            seg.valid_bytes = self.active_size;
        }
        if self.encode_buf.capacity() > 2 * 1024 * 1024 {
            self.encode_buf.clear();
            self.encode_buf.shrink_to(2 * 1024 * 1024);
        }

        if self.active_size >= self.segment_threshold_bytes {
            self.roll_segment(target_lsn)?;
        }
        Ok(())
    }

    fn roll_segment(&mut self, begin_lsn: u64) -> io::Result<()> {
        let file_salt = generate_file_salt()?;
        let new_path = self.dir.join(tlog_filename(begin_lsn));
        let mut opts = OpenOptions::new();
        opts.create_new(true).read(true).write(true);
        let mut new_file = open_opts_checked(&opts, &new_path)?;
        write_all_checked(&mut new_file, &encode_tlog_header(begin_lsn, file_salt))?;
        sync_file_meta(&new_file, self.full_fsync)?;
        sync_dir(&self.dir)?;

        if let Some(old_seg) = self.active_segment.take() {
            self.closed_segments.push(old_seg);
        }
        self.active_file = Some(new_file);
        self.active_size = TLOG_HEADER_SIZE as u64;
        self.active_segment = Some(SegmentInfo {
            begin_lsn,
            end_lsn: begin_lsn,
            valid_bytes: TLOG_HEADER_SIZE as u64,
            file_salt,
            path: new_path,
        });
        Ok(())
    }

    /// Advance `TC_META.gc_base_lsn` and unlink closed `.tlog` segments fully covered by
    /// `confirmed_lsn` (all shards have durably applied `confirmed_lsn`).
    ///
    /// Only updates `TC_META` when at least one closed segment is eligible for reclamation,
    /// avoiding extra metadata fsyncs on every batch.
    pub(crate) fn confirm_and_gc(&mut self, confirmed_lsn: u64) -> io::Result<()> {
        let reclaimable = self
            .closed_segments
            .iter()
            .take_while(|seg| seg.end_lsn <= confirmed_lsn)
            .count();
        if reclaimable == 0 {
            return Ok(());
        }

        // Persist advanced gc_base_lsn BEFORE unlinking any segment so a crash never leaves
        // TC_META pointing below the first retained segment.
        if confirmed_lsn > self.meta.gc_base_lsn {
            let mut next_meta = self.meta;
            next_meta.gc_base_lsn = confirmed_lsn;
            next_meta.persist_atomic(&self.dir, self.full_fsync)?;
            self.meta = next_meta;
        }

        // Unlink oldest-first with per-unlink sync_dir; only pop closed_segments[0] AFTER
        // sync_dir succeeds so a failed sync_dir retries on index 0 before touching index 1.
        for _ in 0..reclaimable {
            let path = self.closed_segments[0].path.clone();
            match remove_file_checked(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            sync_dir(&self.dir)?;
            self.closed_segments.remove(0);
        }
        Ok(())
    }
}

// Mirrors `ramdb::os::fault`; test-only modules cannot be shared across crates without a feature flag.
#[cfg(test)]
pub(crate) mod tc_fault {
    use std::io;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Mutex, MutexGuard};

    static TEST_SERIAL: Mutex<()> = Mutex::new(());
    static FAULT_ACTIVE: AtomicBool = AtomicBool::new(false);
    static ACTIVE: Mutex<FaultState> = Mutex::new(FaultState::empty());

    #[repr(u8)]
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum TcFaultOp {
        Write = 0,
        SyncFile = 1,
        SyncDir = 2,
        RemoveFile = 3,
        SetLen = 4,
        Rename = 5,
        Open = 6,
        ReadDir = 7,
        Read = 8,
    }

    impl TcFaultOp {
        pub(super) const fn bit(self) -> u16 {
            1u16 << (self as u8)
        }
    }

    #[derive(Clone, Copy, Debug)]
    pub(super) struct FailNth {
        pub(super) skip: usize,
        pub(super) persistent: bool,
        pub(super) partial_write_bytes: Option<usize>,
        pub(super) kind: io::ErrorKind,
    }

    struct FaultState {
        spec: Option<FailNth>,
        fired_count: usize,
        first_fired_op: Option<TcFaultOp>,
        failed_dir: Option<PathBuf>,
    }

    impl FaultState {
        const fn empty() -> Self {
            Self {
                spec: None,
                fired_count: 0,
                first_fired_op: None,
                failed_dir: None,
            }
        }

        fn reset(&mut self, spec: Option<FailNth>) {
            self.spec = spec;
            self.fired_count = 0;
            self.first_fired_op = None;
            self.failed_dir = None;
            FAULT_ACTIVE.store(spec.is_some(), Ordering::Release);
        }
    }

    pub(crate) fn io_test_lock() -> MutexGuard<'static, ()> {
        TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) struct FaultGuard {
        _serial: MutexGuard<'static, ()>,
    }

    impl FaultGuard {
        pub(super) fn disarmed() -> Self {
            let serial = io_test_lock();
            ACTIVE.lock().unwrap_or_else(|e| e.into_inner()).reset(None);
            Self { _serial: serial }
        }

        pub(super) fn set(&self, spec: Option<FailNth>) {
            ACTIVE.lock().unwrap_or_else(|e| e.into_inner()).reset(spec);
        }

        pub(super) fn fired_count(&self) -> usize {
            ACTIVE.lock().unwrap_or_else(|e| e.into_inner()).fired_count
        }

        pub(super) fn failed_dir(&self) -> Option<PathBuf> {
            ACTIVE
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .failed_dir
                .clone()
        }

        pub(super) fn first_fired_op(&self) -> Option<TcFaultOp> {
            ACTIVE
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .first_fired_op
        }
    }

    impl Drop for FaultGuard {
        fn drop(&mut self) {
            ACTIVE.lock().unwrap_or_else(|e| e.into_inner()).reset(None);
        }
    }

    pub(super) fn take_write_fault() -> Option<(Option<usize>, io::Error)> {
        if !FAULT_ACTIVE.load(Ordering::Acquire) {
            return None;
        }
        let mut st = ACTIVE.lock().unwrap_or_else(|e| e.into_inner());
        let spec = st.spec.as_mut()?;
        if spec.skip > 0 {
            spec.skip -= 1;
            return None;
        }
        let partial = spec.partial_write_bytes;
        let err = io::Error::new(spec.kind, "injected tc_log write fault");
        let persistent = spec.persistent;
        st.fired_count += 1;
        if st.first_fired_op.is_none() {
            st.first_fired_op = Some(TcFaultOp::Write);
        }
        if !persistent {
            st.spec = None;
            FAULT_ACTIVE.store(false, Ordering::Release);
        }
        Some((partial, err))
    }

    pub(super) fn check_sync_dir(dir: &Path) -> io::Result<()> {
        check_op(TcFaultOp::SyncDir).inspect_err(|_| {
            ACTIVE.lock().unwrap_or_else(|e| e.into_inner()).failed_dir = Some(dir.to_path_buf());
        })
    }

    pub(super) fn check_op(op: TcFaultOp) -> io::Result<()> {
        if !FAULT_ACTIVE.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut st = ACTIVE.lock().unwrap_or_else(|e| e.into_inner());
        let Some(spec) = st.spec.as_mut() else {
            return Ok(());
        };
        if spec.skip > 0 {
            spec.skip -= 1;
            return Ok(());
        }
        let err = io::Error::new(spec.kind, "injected tc_log fault");
        let persistent = spec.persistent;
        st.fired_count += 1;
        if st.first_fired_op.is_none() {
            st.first_fired_op = Some(op);
        }
        if !persistent {
            st.spec = None;
            FAULT_ACTIVE.store(false, Ordering::Release);
        }
        Err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::tc_fault::{FailNth, FaultGuard, TcFaultOp, io_test_lock};
    use super::*;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    fn test_cluster_cfg() -> ClusterConfig {
        ClusterConfig {
            cluster_id: 42,
            topology_gen: 1,
            partition: PartitionConfig {
                seed_k0: 11,
                seed_k1: 22,
                prefix_len: 0,
            },
            endpoints: vec![
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9000),
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001),
            ],
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(5),
        }
    }

    fn temp_log_dir(name: &str) -> PathBuf {
        static N: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "ramdb-tx-tclog-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn fail_open_sync(guard: &FaultGuard, dir: &Path, skip: usize, expected: &Path) {
        guard.set(Some(FailNth {
            skip,
            persistent: false,
            partial_write_bytes: None,
            kind: io::ErrorKind::Other,
        }));
        assert!(matches!(
            TcLog::open(dir, &test_cluster_cfg(), 4096, false),
            Err(TxError::Storage(ramdb::Error::Io(_)))
        ));
        assert_eq!(guard.failed_dir().as_deref(), Some(expected));
        assert!(!dir.join(TC_LOCK_NAME).exists());
    }

    #[test]
    fn durable_mkdir_syncs_a_concurrent_directory_and_rejects_files() {
        let guard = FaultGuard::disarmed();
        let dir = TempDirGuard(temp_log_dir("race"));
        fs::create_dir(&dir.0).unwrap();
        let leaf = fs::canonicalize(&dir.0).unwrap();
        guard.set(Some(FailNth {
            skip: 0,
            persistent: false,
            partial_write_bytes: None,
            kind: io::ErrorKind::Other,
        }));
        create_missing_dir(&leaf).unwrap_err();
        assert_eq!(guard.failed_dir().as_deref(), leaf.parent());

        let file = leaf.join("file");
        fs::write(&file, []).unwrap();
        assert_eq!(
            create_missing_dir(&file).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            create_dir_all_durable(&file).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
    }

    #[test]
    fn durable_reopen_syncs_parent_and_leaf_before_lock() {
        let guard = FaultGuard::disarmed();
        let dir = TempDirGuard(temp_log_dir("reopen"));
        fs::create_dir(&dir.0).unwrap();
        let leaf = fs::canonicalize(&dir.0).unwrap();
        fail_open_sync(&guard, &leaf, 0, leaf.parent().unwrap());
        fail_open_sync(&guard, &leaf, 1, &leaf);
        guard.set(None);
        TcLog::open(&leaf, &test_cluster_cfg(), 4096, false).unwrap();
    }

    #[test]
    fn durable_reopen_syncs_the_resolved_parent_through_a_symlink() {
        let guard = FaultGuard::disarmed();
        let dir = TempDirGuard(temp_log_dir("symlink"));
        let target = dir.0.join("logs/tc");
        fs::create_dir_all(&target).unwrap();
        let alias = dir.0.join("alias");
        std::os::unix::fs::symlink(&target, &alias).unwrap();
        let leaf = fs::canonicalize(target).unwrap();
        fail_open_sync(&guard, &alias, 0, leaf.parent().unwrap());
    }

    #[test]
    fn durable_creation_syncs_each_entry_before_descending() {
        let guard = FaultGuard::disarmed();
        let dir = TempDirGuard(temp_log_dir("nested"));
        fs::create_dir(&dir.0).unwrap();
        let root = fs::canonicalize(&dir.0).unwrap();
        let child = root.join("subdir");
        let leaf = child.join("tc");
        fail_open_sync(&guard, &leaf, 0, root.parent().unwrap());
        assert!(!child.exists());
        fail_open_sync(&guard, &leaf, 1, &root);
        assert!(child.is_dir());
        assert!(!leaf.exists());
        fail_open_sync(&guard, &leaf, 0, &root);
        assert!(!leaf.exists());
        fail_open_sync(&guard, &leaf, 1, &child);
        assert!(leaf.is_dir());

        let fresh = root.join("fresh");
        fail_open_sync(&guard, &fresh, 2, &fresh);
    }

    #[test]
    fn tc_log_append_roll_gc_torn_tail_and_replay() {
        let _io = io_test_lock();
        let dir = temp_log_dir("lifecycle");
        let cfg = test_cluster_cfg();

        {
            let mut log = TcLog::open(&dir, &cfg, 4096, false).unwrap();
            assert_eq!(log.current_lsn(), 0);
            assert_eq!(log.gc_base_lsn(), 0);
            log.finalize_after_fence().unwrap();

            let val = vec![b'a'; 1500];
            for lsn in 1..=10u64 {
                let ops = vec![ShardWriteOp::Put {
                    key: format!("k-{lsn}").into_bytes(),
                    value: val.clone(),
                }];
                log.append_epoch(lsn, &ops).unwrap();
                log.confirm_and_gc(lsn).unwrap();
            }
            assert_eq!(log.current_lsn(), 10);
            assert!(log.gc_base_lsn() > 0);
        }

        // Append torn bytes to the final segment and verify reopen truncates only after finalize.
        let mut segs: Vec<(u64, PathBuf)> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter_map(|e| {
                let s = e.file_name().to_str()?.to_owned();
                Some((parse_tlog_filename(&s)?, e.path()))
            })
            .collect();
        segs.sort_by_key(|(lsn, _)| *lsn);
        let last_path = segs.last().unwrap().1.clone();
        let len_before_torn = fs::metadata(&last_path).unwrap().len();
        {
            let mut f = OpenOptions::new().append(true).open(&last_path).unwrap();
            f.write_all(&[0xAA, 0xBB, 0xCC, 0xDD, 0xEE]).unwrap();
            f.sync_all().unwrap();
        }

        let mut log = TcLog::open(&dir, &cfg, 4096, false).unwrap();
        assert_eq!(log.current_lsn(), 10);
        assert_eq!(log.torn_tail_bytes_truncated, 5);
        assert_eq!(
            log.torn_tail_reason,
            Some(TornTailReason::TruncatedFrameHeader)
        );
        // Before finalize_after_fence(), disk must NOT have been mutated yet.
        assert_eq!(fs::metadata(&last_path).unwrap().len(), len_before_torn + 5);
        log.finalize_after_fence().unwrap();
        assert_eq!(fs::metadata(&last_path).unwrap().len(), len_before_torn);

        let replay = log.load_epochs_after(log.gc_base_lsn()).unwrap();
        assert_eq!(replay.len(), (10 - log.gc_base_lsn()) as usize);
        drop(log);

        // Wrong topology must be rejected on reopen.
        let mut wrong_cfg = cfg;
        wrong_cfg.cluster_id = 999;
        assert!(TcLog::open(&dir, &wrong_cfg, 4096, false).is_err());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn tc_log_rejects_interior_corruption_without_truncating() {
        let _io = io_test_lock();
        let dir = temp_log_dir("interior-corrupt");
        let cfg = test_cluster_cfg();

        {
            let mut log = TcLog::open(&dir, &cfg, 64 * 1024, false).unwrap();
            log.finalize_after_fence().unwrap();
            for lsn in 1..=4u64 {
                let ops = vec![ShardWriteOp::Put {
                    key: format!("k-{lsn}").into_bytes(),
                    value: vec![b'x'; 128],
                }];
                log.append_epoch(lsn, &ops).unwrap();
            }
        }

        let seg_path = dir.join("0.tlog");
        let orig = fs::read(&seg_path).unwrap();
        // Flip a byte inside epoch 2's payload (after epoch 1, before valid epochs 3 and 4).
        let mut damaged = orig.clone();
        let e1_len = FRAME_HEADER_SIZE
            + u32::from_le_bytes(
                orig[TLOG_HEADER_SIZE + 4..TLOG_HEADER_SIZE + 8]
                    .try_into()
                    .unwrap(),
            ) as usize;
        let flip_idx = TLOG_HEADER_SIZE + e1_len + FRAME_HEADER_SIZE + 8;
        damaged[flip_idx] ^= 0xFF;
        fs::write(&seg_path, &damaged).unwrap();

        let res = TcLog::open(&dir, &cfg, 64 * 1024, false);
        assert!(
            matches!(res, Err(TxError::Storage(ramdb::Error::Corruption { .. }))),
            "expected fatal Corruption on interior damage"
        );
        // File length must remain untouched on disk.
        assert_eq!(fs::metadata(&seg_path).unwrap().len(), orig.len() as u64);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn tc_log_recovers_interrupted_empty_genesis_but_rejects_missing_meta_with_epochs() {
        let _io = io_test_lock();
        let dir = temp_log_dir("genesis-resume");
        let cfg = test_cluster_cfg();
        fs::create_dir_all(&dir).unwrap();

        // Simulate crash after writing empty 0.tlog header and before creating TC_META.
        fs::write(dir.join("0.tlog"), encode_tlog_header(0, 0x1234)).unwrap();

        let mut log = TcLog::open(&dir, &cfg, 4096, false).unwrap();
        assert_eq!(log.current_lsn(), 0);
        log.finalize_after_fence().unwrap();
        log.append_epoch(
            1,
            &[ShardWriteOp::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            }],
        )
        .unwrap();
        drop(log);

        // Removing TC_META once epochs exist in 0.tlog MUST fail with Corruption.
        fs::remove_file(dir.join(TC_META_NAME)).unwrap();
        assert!(matches!(
            TcLog::open(&dir, &cfg, 4096, false),
            Err(TxError::Storage(ramdb::Error::Corruption { .. }))
        ));

        let _ = fs::remove_dir_all(&dir);
    }

    struct TempDirGuard(PathBuf);
    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn copy_dir_files(src: &Path, dst: &Path) {
        fs::create_dir_all(dst).unwrap();
        for entry in fs::read_dir(src).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name();
            if name == TC_LOCK_NAME {
                continue;
            }
            if entry.file_type().unwrap().is_file() {
                fs::copy(entry.path(), dst.join(name)).unwrap();
            }
        }
    }

    fn epoch_ops(lsn: u64) -> Vec<ShardWriteOp> {
        vec![
            ShardWriteOp::Put {
                key: format!("k-{lsn}").into_bytes(),
                value: vec![(lsn as u8).wrapping_mul(17) | 1; 1600],
            },
            ShardWriteOp::Remove {
                key: format!("del-{}", lsn.saturating_sub(1)).into_bytes(),
            },
        ]
    }

    fn snapshot_tc_files(dir: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
        let mut out = std::collections::BTreeMap::new();
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            if name == TC_LOCK_NAME || name == TC_META_TMP_NAME {
                continue;
            }
            if entry.file_type().unwrap().is_file() {
                out.insert(name, fs::read(entry.path()).unwrap());
            }
        }
        out
    }

    #[allow(clippy::too_many_arguments)]
    fn verify_tc_log_recovery(
        dir: &Path,
        cfg: &ClusterConfig,
        min_lsn: u64,
        max_lsn: u64,
        allowed_gc_bases: &[u64],
        expected_tc_id: Option<u64>,
        all_epochs: &[(u64, Vec<ShardWriteOp>)],
        ctx: &str,
    ) -> std::result::Result<u64, String> {
        let mut log = TcLog::open(dir, cfg, 4096, false)
            .map_err(|e| format!("{ctx}: TcLog::open after fault failed: {e:?}"))?;
        log.finalize_after_fence()
            .map_err(|e| format!("{ctx}: finalize_after_fence after fault failed: {e:?}"))?;

        if dir.join(TC_META_TMP_NAME).exists() {
            return Err(format!(
                "{ctx}: stale {TC_META_TMP_NAME} remained after recovery"
            ));
        }
        if let Some(exp_id) = expected_tc_id
            && log.tc_id() != exp_id
        {
            return Err(format!(
                "{ctx}: tc_id changed across recovery (got {}, expected {exp_id})",
                log.tc_id()
            ));
        }

        let cur = log.current_lsn();
        if cur < min_lsn || cur > max_lsn {
            return Err(format!(
                "{ctx}: recovered LSN {cur} outside allowed [{min_lsn}, {max_lsn}]"
            ));
        }
        let gc_base = log.gc_base_lsn();
        if gc_base > cur || !allowed_gc_bases.contains(&gc_base) {
            return Err(format!(
                "{ctx}: recovered gc_base_lsn {gc_base} invalid for cur={cur} (allowed={allowed_gc_bases:?})"
            ));
        }

        let replayed = log
            .load_epochs_after(gc_base)
            .map_err(|e| format!("{ctx}: load_epochs_after({gc_base}) failed: {e:?}"))?;
        let expected: Vec<(u64, Vec<ShardWriteOp>)> = all_epochs
            .iter()
            .filter(|(lsn, _)| *lsn > gc_base && *lsn <= cur)
            .cloned()
            .collect();
        if replayed != expected {
            return Err(format!(
                "{ctx}: replayed epochs mismatch at cur={cur}, gc_base={gc_base} (got {} epochs, expected {})",
                replayed.len(),
                expected.len()
            ));
        }

        // Verify post-recovery append + reopen + replay + confirm_and_gc works cleanly.
        let stable_tc_id = log.tc_id();
        let next_lsn = cur + 1;
        let probe_ops = vec![ShardWriteOp::Put {
            key: b"__tc_post_fault__".to_vec(),
            value: format!("ok-{next_lsn}").into_bytes(),
        }];
        log.append_epoch(next_lsn, &probe_ops)
            .map_err(|e| format!("{ctx}: post-recovery append_epoch({next_lsn}) failed: {e:?}"))?;
        drop(log);

        let mut reopened = TcLog::open(dir, cfg, 4096, false)
            .map_err(|e| format!("{ctx}: second reopen failed: {e:?}"))?;
        if reopened.torn_tail_bytes_truncated != 0 || reopened.torn_tail_reason.is_some() {
            return Err(format!(
                "{ctx}: second reopen unexpectedly reported torn tail ({} bytes, {:?})",
                reopened.torn_tail_bytes_truncated, reopened.torn_tail_reason
            ));
        }
        if reopened.tc_id() != stable_tc_id {
            return Err(format!(
                "{ctx}: second reopen tc_id {} != {stable_tc_id}",
                reopened.tc_id()
            ));
        }
        reopened
            .finalize_after_fence()
            .map_err(|e| format!("{ctx}: second finalize failed: {e:?}"))?;
        if reopened.current_lsn() != next_lsn {
            return Err(format!(
                "{ctx}: second reopen LSN {} != {next_lsn}",
                reopened.current_lsn()
            ));
        }
        let tail = reopened
            .load_epochs_after(cur)
            .map_err(|e| format!("{ctx}: replay of post-recovery epoch failed: {e:?}"))?;
        if tail != vec![(next_lsn, probe_ops)] {
            return Err(format!("{ctx}: post-recovery epoch missing on reopen"));
        }
        reopened
            .confirm_and_gc(next_lsn)
            .map_err(|e| format!("{ctx}: post-recovery confirm_and_gc failed: {e:?}"))?;
        Ok(cur)
    }

    #[test]
    fn tc_log_fault_sweep_lifecycle_one_shot_and_persistent() {
        let guard = FaultGuard::disarmed();
        let cfg = test_cluster_cfg();
        let all_epochs: Vec<(u64, Vec<ShardWriteOp>)> =
            (1..=6u64).map(|lsn| (lsn, epoch_ops(lsn))).collect();

        #[derive(Clone, Copy)]
        struct Profile {
            name: &'static str,
            persistent: bool,
            partial_write_bytes: Option<usize>,
            kind: io::ErrorKind,
        }
        let profiles = [
            Profile {
                name: "one_shot_eio",
                persistent: false,
                partial_write_bytes: None,
                kind: io::ErrorKind::Other,
            },
            Profile {
                name: "persistent_eio",
                persistent: true,
                partial_write_bytes: None,
                kind: io::ErrorKind::Other,
            },
            Profile {
                name: "one_shot_enospc_partial_hdr",
                persistent: false,
                partial_write_bytes: Some(13),
                kind: io::ErrorKind::StorageFull,
            },
            Profile {
                name: "one_shot_enospc_partial_payload",
                persistent: false,
                partial_write_bytes: Some(40),
                kind: io::ErrorKind::StorageFull,
            },
        ];

        for profile in profiles {
            let mut fired_mask = 0u16;
            let mut skip = 0usize;
            loop {
                let dir = TempDirGuard(temp_log_dir("sweep-lifecycle"));
                guard.set(Some(FailNth {
                    skip,
                    persistent: profile.persistent,
                    partial_write_bytes: profile.partial_write_bytes,
                    kind: profile.kind,
                }));

                let mut min_lsn = 0u64;
                let mut max_lsn = 0u64;
                let mut allowed_gc_bases = vec![0u64];
                let mut persisted_tc_id: Option<u64> = None;
                let mut failed = false;

                'workload: {
                    let mut log = match TcLog::open(&dir.0, &cfg, 4096, false) {
                        Ok(l) => l,
                        Err(TxError::Storage(ramdb::Error::Io(_))) => {
                            failed = true;
                            break 'workload;
                        }
                        Err(e) => panic!(
                            "profile={} skip={skip}: unexpected open error: {e:?}",
                            profile.name
                        ),
                    };
                    match log.finalize_after_fence() {
                        Ok(()) => {
                            persisted_tc_id = Some(log.tc_id());
                        }
                        Err(TxError::Storage(ramdb::Error::Io(_))) => {
                            failed = true;
                            break 'workload;
                        }
                        Err(e) => panic!(
                            "profile={} skip={skip}: unexpected finalize error: {e:?}",
                            profile.name
                        ),
                    }

                    // Append 6 epochs across 2 segment rollovers (`0.tlog` and `3.tlog`), then
                    // run a single multi-segment `confirm_and_gc(6)` (`reclaimable == 2`) so the
                    // oldest-first unlink loop is fault-tested across multiple closed segments.
                    for &(lsn, ref ops) in &all_epochs {
                        max_lsn = lsn;
                        match log.append_epoch(lsn, ops) {
                            Ok(()) => {
                                min_lsn = lsn;
                            }
                            Err(_) => {
                                failed = true;
                                break 'workload;
                            }
                        }
                    }
                    assert_eq!(
                        log.closed_segments.len(),
                        2,
                        "expected 2 closed segments before multi-segment GC"
                    );
                    allowed_gc_bases = vec![0, 6];
                    match log.confirm_and_gc(6) {
                        Ok(()) => {
                            assert_eq!(log.gc_base_lsn(), 6);
                            assert!(log.closed_segments.is_empty());
                            allowed_gc_bases = vec![6];
                        }
                        Err(_) => {
                            failed = true;
                            break 'workload;
                        }
                    }
                }

                let fired = guard.fired_count();
                let first_op = guard.first_fired_op();
                if let Some(op) = first_op {
                    fired_mask |= op.bit();
                }
                guard.set(None);

                if fired > 0 {
                    assert!(
                        failed,
                        "profile={} skip={skip} op={first_op:?}: TcLog swallowed injected fault",
                        profile.name
                    );
                } else {
                    assert!(
                        !failed,
                        "profile={} skip={skip}: TcLog failed without injected fault",
                        profile.name
                    );
                }

                let ctx = format!(
                    "tc-lifecycle profile={} skip={skip} op={first_op:?}",
                    profile.name
                );
                verify_tc_log_recovery(
                    &dir.0,
                    &cfg,
                    min_lsn,
                    max_lsn,
                    &allowed_gc_bases,
                    persisted_tc_id,
                    &all_epochs,
                    &ctx,
                )
                .unwrap_or_else(|e| panic!("{e}"));

                if fired == 0 {
                    break;
                }
                skip += 1;
                assert!(skip < 512, "TcLog lifecycle sweep exceeded 512 ops");
            }

            for required in [
                TcFaultOp::Open,
                TcFaultOp::ReadDir,
                TcFaultOp::Write,
                TcFaultOp::SyncFile,
                TcFaultOp::SyncDir,
                TcFaultOp::Rename,
                TcFaultOp::RemoveFile,
            ] {
                assert!(
                    (fired_mask & required.bit()) != 0,
                    "profile={}: TcLog lifecycle sweep never injected fault on {required:?} (mask={fired_mask:#06x})",
                    profile.name
                );
            }
        }
    }

    #[test]
    fn tc_log_fault_sweep_recovery_and_replay_one_shot_and_persistent() {
        let guard = FaultGuard::disarmed();
        let cfg = test_cluster_cfg();
        let all_epochs: Vec<(u64, Vec<ShardWriteOp>)> =
            (1..=6u64).map(|lsn| (lsn, epoch_ops(lsn))).collect();

        // Build clean multi-segment fixture with advanced `gc_base_lsn`.
        let base_dir = TempDirGuard(temp_log_dir("sweep-rec-base"));
        let (expected_gc_base, expected_tc_id) = {
            let mut log = TcLog::open(&base_dir.0, &cfg, 4096, false).unwrap();
            log.finalize_after_fence().unwrap();
            for &(lsn, ref ops) in &all_epochs {
                log.append_epoch(lsn, ops).unwrap();
                if lsn == 3 {
                    log.confirm_and_gc(3).unwrap();
                }
            }
            assert_eq!(log.gc_base_lsn(), 3);
            (log.gc_base_lsn(), log.tc_id())
        };

        // Fixture A: >= 24-byte corrupt frame tail on final `.tlog` (so `scan_segment` enters
        // `contains_valid_frame_after` under fault injection) + leftover `TC_META.tmp`.
        let torn_tail = TempDirGuard(temp_log_dir("sweep-rec-tail"));
        copy_dir_files(&base_dir.0, &torn_tail.0);
        let mut segs: Vec<(u64, PathBuf)> = fs::read_dir(&torn_tail.0)
            .unwrap()
            .filter_map(|e| {
                let e = e.ok()?;
                let s = e.file_name().to_str()?.to_owned();
                Some((parse_tlog_filename(&s)?, e.path()))
            })
            .collect();
        segs.sort_by_key(|(lsn, _)| *lsn);
        let last_seg_path = segs.last().unwrap().1.clone();
        {
            let mut f = OpenOptions::new()
                .append(true)
                .open(&last_seg_path)
                .unwrap();
            f.write_all(&[0xB5; 48]).unwrap();
            f.sync_all().unwrap();
        }
        fs::write(torn_tail.0.join(TC_META_TMP_NAME), b"stale-tmp").unwrap();

        // Fixture B: 24-byte zero-filled trailing rollover `.tlog` (exercising the 24-byte
        // rollover header read path in `TcLog::open`) + leftover `TC_META.tmp`.
        let torn_rollover = TempDirGuard(temp_log_dir("sweep-rec-rollover"));
        copy_dir_files(&base_dir.0, &torn_rollover.0);
        fs::write(
            torn_rollover.0.join(tlog_filename(6)),
            [0u8; TLOG_HEADER_SIZE],
        )
        .unwrap();
        fs::write(torn_rollover.0.join(TC_META_TMP_NAME), b"stale-tmp-2").unwrap();

        for (label, fixture) in [("torn_tail", &torn_tail), ("torn_rollover", &torn_rollover)] {
            let before_tc_files = snapshot_tc_files(&fixture.0);
            for persistent in [false, true] {
                let mut pair_fired_mask = 0u16;
                let mut skip = 0usize;
                loop {
                    let work = TempDirGuard(temp_log_dir("sweep-rec-work"));
                    copy_dir_files(&fixture.0, &work.0);
                    guard.set(Some(FailNth {
                        skip,
                        persistent,
                        partial_write_bytes: None,
                        kind: io::ErrorKind::Other,
                    }));

                    let mut open_failed = false;
                    let res: Result<Vec<(u64, Vec<ShardWriteOp>)>> = (|| {
                        let mut log = match TcLog::open(&work.0, &cfg, 4096, false) {
                            Ok(l) => l,
                            Err(e) => {
                                open_failed = true;
                                return Err(e);
                            }
                        };
                        // Deferred-mutation contract: even on success, `TcLog::open` must not
                        // mutate `TC_META` or `.tlog` files before `finalize_after_fence`.
                        assert_eq!(
                            snapshot_tc_files(&work.0),
                            before_tc_files,
                            "successful TcLog::open mutated TC_META or .tlog files before finalize_after_fence (label={label} persistent={persistent} skip={skip})"
                        );
                        log.finalize_after_fence()?;
                        log.load_epochs_after(log.gc_base_lsn())
                    })();

                    let fired = guard.fired_count();
                    let first_op = guard.first_fired_op();
                    if let Some(op) = first_op {
                        pair_fired_mask |= op.bit();
                    }
                    guard.set(None);

                    if open_failed {
                        // Deferred-mutation contract: `TcLog::open` must not mutate `TC_META` or `.tlog`.
                        assert_eq!(
                            snapshot_tc_files(&work.0),
                            before_tc_files,
                            "TcLog::open mutated TC_META or .tlog files before finalize_after_fence (label={label} persistent={persistent} skip={skip})"
                        );
                    }

                    match res {
                        Ok(replayed) => {
                            assert_eq!(
                                fired, 0,
                                "TcLog recovery ({label}) swallowed injected fault (persistent={persistent} skip={skip} op={first_op:?})"
                            );
                            let expected: Vec<(u64, Vec<ShardWriteOp>)> = all_epochs
                                .iter()
                                .filter(|(lsn, _)| *lsn > expected_gc_base)
                                .cloned()
                                .collect();
                            assert_eq!(replayed, expected);
                        }
                        Err(TxError::Storage(ramdb::Error::Io(_))) => {
                            assert!(
                                fired > 0,
                                "TcLog recovery ({label}) returned Io without fault"
                            );
                        }
                        Err(e) => panic!(
                            "TcLog recovery ({label}) returned unexpected non-Io error (persistent={persistent} skip={skip} op={first_op:?}): {e:?}"
                        ),
                    }

                    let ctx = format!(
                        "tc-recovery label={label} persistent={persistent} skip={skip} op={first_op:?}"
                    );
                    verify_tc_log_recovery(
                        &work.0,
                        &cfg,
                        6,
                        6,
                        &[expected_gc_base],
                        Some(expected_tc_id),
                        &all_epochs,
                        &ctx,
                    )
                    .unwrap_or_else(|e| panic!("{e}"));

                    if fired == 0 {
                        break;
                    }
                    skip += 1;
                    assert!(skip < 512, "TcLog recovery sweep exceeded 512 ops");
                }

                for required in [
                    TcFaultOp::ReadDir,
                    TcFaultOp::Open,
                    TcFaultOp::Read,
                    TcFaultOp::SyncFile,
                    TcFaultOp::RemoveFile,
                    TcFaultOp::SyncDir,
                ] {
                    assert!(
                        (pair_fired_mask & required.bit()) != 0,
                        "TcLog recovery sweep ({label}, persistent={persistent}) never injected fault on {required:?} (mask={pair_fired_mask:#06x})"
                    );
                }
                if label == "torn_tail" {
                    assert!(
                        (pair_fired_mask & TcFaultOp::SetLen.bit()) != 0,
                        "TcLog torn_tail recovery sweep (persistent={persistent}) never injected SetLen fault"
                    );
                }
            }
        }
    }

    #[test]
    fn tc_log_fault_sweep_negative_control_catches_missing_acked_epoch() {
        let _io = io_test_lock();
        let cfg = test_cluster_cfg();
        let dir = TempDirGuard(temp_log_dir("sweep-negctrl"));
        let epochs = vec![(1u64, epoch_ops(1))];
        let tc_id = {
            let mut log = TcLog::open(&dir.0, &cfg, 4096, false).unwrap();
            log.finalize_after_fence().unwrap();
            log.append_epoch(1, &epochs[0].1).unwrap();
            log.tc_id()
        };

        let err_lsn = verify_tc_log_recovery(
            &dir.0,
            &cfg,
            2,
            2,
            &[0],
            Some(tc_id),
            &epochs,
            "negctrl-lsn",
        )
        .expect_err("oracle must reject recovered LSN below acked LSN");
        assert!(
            err_lsn.contains("outside allowed"),
            "unexpected error: {err_lsn}"
        );

        let wrong = vec![(1u64, epoch_ops(2))];
        let err_ops =
            verify_tc_log_recovery(&dir.0, &cfg, 1, 1, &[0], Some(tc_id), &wrong, "negctrl-ops")
                .expect_err("oracle must reject mismatched replayed ops");
        assert!(err_ops.contains("mismatch"), "unexpected error: {err_ops}");

        let err_id = verify_tc_log_recovery(
            &dir.0,
            &cfg,
            1,
            1,
            &[0],
            Some(tc_id.wrapping_add(1)),
            &epochs,
            "negctrl-tc-id",
        )
        .expect_err("oracle must reject changed tc_id");
        assert!(
            err_id.contains("tc_id changed"),
            "unexpected error: {err_id}"
        );
    }

    #[test]
    fn tc_log_forged_frame_in_value_does_not_block_torn_tail_recovery() {
        let _io = io_test_lock();
        let cfg = test_cluster_cfg();
        let dir = TempDirGuard(temp_log_dir("forged-frame"));

        let mut forged_val = Vec::new();
        for guessed_salt in [0u64, 1, 0xCAFE_BABE_DEAD_BEEF] {
            let mut f = Vec::new();
            encode_epoch_frame(&mut f, u64::MAX, guessed_salt, &[]).unwrap();
            forged_val.extend_from_slice(&f);
        }

        let lsn1_end;
        {
            let mut log = TcLog::open(&dir.0, &cfg, 1 << 20, false).unwrap();
            log.finalize_after_fence().unwrap();
            log.append_epoch(1, &epoch_ops(1)).unwrap();
            lsn1_end = fs::metadata(dir.0.join("0.tlog")).unwrap().len() as usize;
            let ops2 = vec![ShardWriteOp::Put {
                key: b"attacker".to_vec(),
                value: forged_val,
            }];
            log.append_epoch(2, &ops2).unwrap();
        }

        // Zero epoch 2's frame header (simulating a torn tail whose payload contains forged
        // TCEP frames). Recovery must truncate back to LSN 1 instead of returning Corruption.
        let tlog = dir.0.join("0.tlog");
        let mut raw = fs::read(&tlog).unwrap();
        assert!(raw.len() > lsn1_end + FRAME_HEADER_SIZE);
        raw[lsn1_end..lsn1_end + FRAME_HEADER_SIZE].fill(0);
        fs::write(&tlog, &raw).unwrap();

        let mut reopened = TcLog::open(&dir.0, &cfg, 1 << 20, false).unwrap();
        assert_eq!(reopened.current_lsn(), 1);
        assert_eq!(
            reopened.torn_tail_reason,
            Some(TornTailReason::CorruptZeroHeaderTail)
        );
        reopened.finalize_after_fence().unwrap();
        assert_eq!(fs::metadata(&tlog).unwrap().len() as usize, lsn1_end);
    }

    #[test]
    fn tc_log_rejects_unsupported_v1_header_in_primary_and_rollover_segments() {
        let _io = io_test_lock();
        let cfg = test_cluster_cfg();

        // 1. Primary 24-byte v1 `0.tlog` must fail with UnsupportedVersion { found: 1 }.
        {
            let dir = TempDirGuard(temp_log_dir("v1-primary"));
            {
                let mut log = TcLog::open(&dir.0, &cfg, 1 << 20, false).unwrap();
                log.finalize_after_fence().unwrap();
            }
            let mut v1_hdr = [0u8; 24];
            v1_hdr[0..8].copy_from_slice(&TLOG_MAGIC);
            v1_hdr[8..12].copy_from_slice(&1u32.to_le_bytes());
            fs::write(dir.0.join("0.tlog"), v1_hdr).unwrap();

            let err = TcLog::open(&dir.0, &cfg, 1 << 20, false)
                .err()
                .expect("v1 primary tlog must fail");
            assert!(
                matches!(
                    err,
                    TxError::Storage(ramdb::Error::UnsupportedVersion { found: 1 })
                ),
                "expected UnsupportedVersion(1), got {err:?}"
            );
        }

        // 2. Trailing 24-byte v1 rollover `1.tlog` must NOT be treated as a torn rollover.
        {
            let dir = TempDirGuard(temp_log_dir("v1-rollover"));
            {
                let mut log = TcLog::open(&dir.0, &cfg, 1 << 20, false).unwrap();
                log.finalize_after_fence().unwrap();
                log.append_epoch(1, &epoch_ops(1)).unwrap();
            }
            let mut v1_hdr = [0u8; 24];
            v1_hdr[0..8].copy_from_slice(&TLOG_MAGIC);
            v1_hdr[8..12].copy_from_slice(&1u32.to_le_bytes());
            v1_hdr[12..20].copy_from_slice(&1u64.to_le_bytes());
            fs::write(dir.0.join("1.tlog"), v1_hdr).unwrap();

            let err = TcLog::open(&dir.0, &cfg, 1 << 20, false)
                .err()
                .expect("v1 trailing rollover tlog must fail");
            assert!(
                matches!(
                    err,
                    TxError::Storage(ramdb::Error::UnsupportedVersion { found: 1 })
                ),
                "expected UnsupportedVersion(1), got {err:?}"
            );
            assert!(
                dir.0.join("1.tlog").exists(),
                "unsupported-version rollover file must not be deleted"
            );
        }

        // 3. Header-only v1 `0.tlog` with no `TC_META` must also return UnsupportedVersion
        //    instead of treating it as an interrupted v2 genesis and overwriting it.
        {
            let dir = TempDirGuard(temp_log_dir("v1-genesis-no-meta"));
            fs::create_dir_all(&dir.0).unwrap();
            let mut v1_hdr = [0u8; 24];
            v1_hdr[0..8].copy_from_slice(&TLOG_MAGIC);
            v1_hdr[8..12].copy_from_slice(&1u32.to_le_bytes());
            fs::write(dir.0.join("0.tlog"), v1_hdr).unwrap();

            let err = TcLog::open(&dir.0, &cfg, 1 << 20, false)
                .err()
                .expect("v1 genesis tlog without TC_META must fail");
            assert!(
                matches!(
                    err,
                    TxError::Storage(ramdb::Error::UnsupportedVersion { found: 1 })
                ),
                "expected UnsupportedVersion(1), got {err:?}"
            );
            assert_eq!(fs::read(dir.0.join("0.tlog")).unwrap(), v1_hdr);
        }
    }

    #[test]
    fn append_epoch_fsyncs_data_before_advancing_lsn() {
        let guard = FaultGuard::disarmed();
        let dir = TempDirGuard(temp_log_dir("append-epoch-fsync-guard"));
        let cfg = test_cluster_cfg();
        // Large segment threshold ensures `append_epoch` does NOT roll a segment, so the ONLY
        // `SyncFile` call in `append_epoch` is the epoch durability `sync_file_data` call.
        let mut log = TcLog::open(&dir.0, &cfg, 64 * 1024 * 1024, false).unwrap();
        log.finalize_after_fence().unwrap();
        assert_eq!(log.current_lsn(), 0);

        let ops = vec![ShardWriteOp::Put {
            key: b"durability-key".to_vec(),
            value: b"durability-val".to_vec(),
        }];

        // Arm fault on op #1 (skip op #0 = Write, fail op #1 = SyncFile).
        guard.set(Some(FailNth {
            skip: 1,
            kind: io::ErrorKind::Other,
            partial_write_bytes: None,
            persistent: false,
        }));
        let err = log
            .append_epoch(1, &ops)
            .expect_err("append_epoch must fail when data fsync fails");
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert_eq!(
            guard.fired_count(),
            1,
            "expected append_epoch to invoke SyncFile after Write"
        );
        assert_eq!(
            guard.first_fired_op(),
            Some(TcFaultOp::SyncFile),
            "op #1 in non-rolling append_epoch must be SyncFile"
        );
        assert_eq!(
            log.current_lsn(),
            0,
            "in-memory current_lsn must not advance when data fsync fails"
        );
    }
}
