//! Durable Transaction Coordinator (TC) redo log for disaggregated `ramdb-tx` mode.
//!
//! 100% safe Rust (`#![forbid(unsafe_code)]`) sequential CRC32C-framed epoch log:
//! - Exclusive directory lock (`TC_LOCK`) via `File::try_lock()`.
//! - Atomic, checksummed `TC_META` binding `(cluster_id, num_shards, topology_gen, partition,
//!   gc_base_lsn, tc_id)`.
//! - Contiguous segment files `{begin_lsn}.tlog`, each starting with a 24-byte checksummed header
//!   followed by checksummed epoch frames (`TCEP`).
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
use ramdb::crc32c::crc32c;
use ramdb_shard::{ClusterConfig, PartitionConfig, WriteOp as ShardWriteOp};

use crate::error::{Result, TxError};

const TC_LOCK_NAME: &str = "TC_LOCK";
const TC_META_NAME: &str = "TC_META";
const TC_META_TMP_NAME: &str = "TC_META.tmp";

const TC_META_MAGIC: [u8; 8] = *b"RMDBTCM1";
const TC_META_VERSION: u32 = 2;
const TC_META_SIZE: usize = 72;

const TLOG_MAGIC: [u8; 8] = *b"RMDBTLG1";
const TLOG_VERSION: u32 = 1;
const TLOG_HEADER_SIZE: usize = 24;

const FRAME_MAGIC: [u8; 4] = *b"TCEP";
const FRAME_HEADER_SIZE: usize = 24;

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Create `dir` and any missing ancestors, syncing each newly created directory and the
/// pre-existing parent directory so the directory path itself survives power loss.
fn create_dir_all_durable(dir: &Path) -> io::Result<PathBuf> {
    let abs = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };
    let mut missing = Vec::new();
    let mut cur = abs.as_path();
    while !cur.exists() {
        missing.push(cur.to_path_buf());
        cur = match cur.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => break,
        };
    }
    let existing_ancestor = cur.to_path_buf();
    for p in missing.iter().rev() {
        match fs::create_dir(p) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    }
    if !missing.is_empty() {
        for p in missing.iter().rev() {
            sync_dir(p)?;
        }
        if existing_ancestor.exists() {
            sync_dir(&existing_ancestor)?;
        }
    }
    fs::canonicalize(&abs)
}

fn sync_file_data(file: &File, full_fsync: bool) -> io::Result<()> {
    ramdb_shard::meta::sync_file(file, full_fsync)
}

fn sync_file_meta(file: &File, full_fsync: bool) -> io::Result<()> {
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
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_path)?;
        f.write_all(&bytes)?;
        sync_file_meta(&f, full_fsync)?;
        drop(f);
        fs::rename(&tmp_path, &final_path)?;
        sync_dir(dir)?;
        Ok(())
    }
}

fn encode_tlog_header(begin_lsn: u64) -> [u8; TLOG_HEADER_SIZE] {
    let mut buf = [0u8; TLOG_HEADER_SIZE];
    buf[0..8].copy_from_slice(&TLOG_MAGIC);
    buf[8..12].copy_from_slice(&TLOG_VERSION.to_le_bytes());
    buf[12..20].copy_from_slice(&begin_lsn.to_le_bytes());
    let crc = crc32c(&buf[0..20]);
    buf[20..24].copy_from_slice(&crc.to_le_bytes());
    buf
}

fn decode_tlog_header(buf: &[u8; TLOG_HEADER_SIZE]) -> std::result::Result<u64, &'static str> {
    if buf[0..8] != TLOG_MAGIC {
        return Err("invalid tlog magic");
    }
    let stored = u32::from_le_bytes(buf[20..24].try_into().unwrap());
    if stored != crc32c(&buf[0..20]) {
        return Err("tlog header CRC mismatch");
    }
    let version = u32::from_le_bytes(buf[8..12].try_into().unwrap());
    if version != TLOG_VERSION {
        return Err("unsupported tlog version");
    }
    Ok(u64::from_le_bytes(buf[12..20].try_into().unwrap()))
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

fn encode_epoch_frame(dst: &mut Vec<u8>, lsn: u64, ops: &[ShardWriteOp]) -> io::Result<()> {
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

    let payload_crc = crc32c(&dst[FRAME_HEADER_SIZE..]);
    dst[0..4].copy_from_slice(&FRAME_MAGIC);
    dst[4..8].copy_from_slice(&payload_len_u32.to_le_bytes());
    dst[8..16].copy_from_slice(&lsn.to_le_bytes());
    dst[16..20].copy_from_slice(&payload_crc.to_le_bytes());
    let hdr_crc = crc32c(&dst[0..20]);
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
        file.read_exact(&mut buf[..to_read])?;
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
        file.read_exact(&mut window[carry_len..carry_len + to_read])?;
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
            if stored_hdr_crc != crc32c(&hdr[0..20]) {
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
            file.read_exact(&mut tail)?;
            let stored_payload_crc = u32::from_le_bytes(hdr[16..20].try_into().unwrap());
            if stored_payload_crc == crc32c(&tail) && decode_epoch_payload(&tail).is_ok() {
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
    let mut file = File::open(path).map_err(storage_io)?;
    let file_len = file.metadata().map_err(storage_io)?.len();
    if file_len < TLOG_HEADER_SIZE as u64 {
        return Err(corruption(format!(
            "truncated TC log header in {} ({file_len} bytes)",
            path.display()
        )));
    }
    let mut hdr = [0u8; TLOG_HEADER_SIZE];
    file.read_exact(&mut hdr).map_err(storage_io)?;
    let begin_lsn = decode_tlog_header(&hdr)
        .map_err(|msg| corruption(format!("{msg} in {}", path.display())))?;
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
            file.read_exact(&mut frame_hdr).map_err(storage_io)?;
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
                if stored_hdr_crc != crc32c(&frame_hdr[0..20]) {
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
                        file.read_exact(&mut payload_buf).map_err(storage_io)?;
                        let stored_payload_crc =
                            u32::from_le_bytes(frame_hdr[16..20].try_into().unwrap());
                        if stored_payload_crc != crc32c(&payload_buf) {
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
                        && contains_valid_frame_after(&mut file, off + 1, file_len, cur_lsn)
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
    let mut file = File::open(&seg.path).map_err(storage_io)?;
    file.seek(SeekFrom::Start(TLOG_HEADER_SIZE as u64))
        .map_err(storage_io)?;
    let mut off = TLOG_HEADER_SIZE as u64;
    let mut frame_hdr = [0u8; FRAME_HEADER_SIZE];
    let mut payload_buf = Vec::new();

    while off < seg.valid_bytes {
        file.read_exact(&mut frame_hdr).map_err(storage_io)?;
        let payload_len = u32::from_le_bytes(frame_hdr[4..8].try_into().unwrap()) as usize;
        let frame_lsn = u64::from_le_bytes(frame_hdr[8..16].try_into().unwrap());
        let stored_payload_crc = u32::from_le_bytes(frame_hdr[16..20].try_into().unwrap());
        if frame_lsn <= from_lsn {
            off += FRAME_HEADER_SIZE as u64 + payload_len as u64;
            file.seek(SeekFrom::Start(off)).map_err(storage_io)?;
            continue;
        }
        payload_buf.resize(payload_len, 0);
        file.read_exact(&mut payload_buf).map_err(storage_io)?;
        if stored_payload_crc != crc32c(&payload_buf) {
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
        let lock_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(storage_io)?;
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
            fs::remove_file(&tmp_meta).map_err(storage_io)?;
            sync_dir(&canon_dir).map_err(storage_io)?;
        }

        let mut tlog_files: Vec<(u64, PathBuf)> = Vec::new();
        for entry in fs::read_dir(&canon_dir).map_err(storage_io)? {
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
            // (a single `0.tlog` with <= 24 bytes and zero committed epochs).
            let interrupted_empty_genesis = tlog_files.len() == 1
                && tlog_files[0].0 == 0
                && fs::metadata(&tlog_files[0].1).map_err(storage_io)?.len()
                    <= TLOG_HEADER_SIZE as u64;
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

        let raw_meta = fs::read(&meta_path).map_err(storage_io)?;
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

        // Detect an interrupted trailing rollover header (requires >= 2 files and <= 24 bytes
        // with a truncated, zero-filled, or CRC-corrupt header; a valid-CRC header with wrong
        // begin_lsn is fatal corruption, not a torn rollover).
        let mut torn_rollover_candidate: Option<(u64, PathBuf, u64, TornTailReason)> = None;
        if tlog_files.len() >= 2 {
            let (last_begin, ref last_path) = *tlog_files.last().unwrap();
            let last_len = fs::metadata(last_path).map_err(storage_io)?.len();
            if last_len <= TLOG_HEADER_SIZE as u64 {
                let header_torn = if last_len < TLOG_HEADER_SIZE as u64 {
                    Some(TornTailReason::TruncatedWalFileHeader)
                } else {
                    let mut f = File::open(last_path).map_err(storage_io)?;
                    let mut hdr = [0u8; TLOG_HEADER_SIZE];
                    f.read_exact(&mut hdr).map_err(storage_io)?;
                    if hdr == [0u8; TLOG_HEADER_SIZE] {
                        Some(TornTailReason::ZeroFilledWalFileHeader)
                    } else if decode_tlog_header(&hdr).is_err() {
                        Some(TornTailReason::CorruptFrameHeader)
                    } else {
                        None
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
            let seg_path = self.dir.join(tlog_filename(0));
            let mut f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&seg_path)
                .map_err(storage_io)?;
            f.write_all(&encode_tlog_header(0)).map_err(storage_io)?;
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
                path: seg_path,
            });
            self.active_file = Some(f);
            return Ok(());
        }

        if let Some(rollover_path) = self.pending_remove_rollover.take() {
            match fs::remove_file(&rollover_path) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(storage_io(e)),
            }
            sync_dir(&self.dir).map_err(storage_io)?;
        }

        if let Some((trunc_path, valid_bytes)) = self.pending_truncate.take() {
            let f = OpenOptions::new()
                .write(true)
                .open(&trunc_path)
                .map_err(storage_io)?;
            f.set_len(valid_bytes).map_err(storage_io)?;
            sync_file_meta(&f, self.full_fsync).map_err(storage_io)?;
        }

        let last_seg = self
            .active_segment
            .as_ref()
            .expect("initialized TC log must have active segment");
        let mut active_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&last_seg.path)
            .map_err(storage_io)?;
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
        encode_epoch_frame(&mut self.encode_buf, target_lsn, ops)?;

        let file = self
            .active_file
            .as_mut()
            .expect("TC redo log must be finalized before append");
        file.write_all(&self.encode_buf)?;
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
        let new_path = self.dir.join(tlog_filename(begin_lsn));
        let mut new_file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&new_path)?;
        new_file.write_all(&encode_tlog_header(begin_lsn))?;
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
            match fs::remove_file(&path) {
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

#[cfg(test)]
mod tests {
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

    #[test]
    fn tc_log_append_roll_gc_torn_tail_and_replay() {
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
            matches!(res, Err(TxError::Storage(ramdb::Error::Corruption(_)))),
            "expected fatal Corruption on interior damage"
        );
        // File length must remain untouched on disk.
        assert_eq!(fs::metadata(&seg_path).unwrap().len(), orig.len() as u64);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn tc_log_recovers_interrupted_empty_genesis_but_rejects_missing_meta_with_epochs() {
        let dir = temp_log_dir("genesis-resume");
        let cfg = test_cluster_cfg();
        fs::create_dir_all(&dir).unwrap();

        // Simulate crash after writing empty 0.tlog header and before creating TC_META.
        fs::write(dir.join("0.tlog"), encode_tlog_header(0)).unwrap();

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
            Err(TxError::Storage(ramdb::Error::Corruption(_)))
        ));

        let _ = fs::remove_dir_all(&dir);
    }
}
