//! Recovery, verification, rollback truncation, and WAL/snapshot cleanup.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

use crate::crc32c::crc32c;
use crate::error::{Error, Result};
use crate::format::{
    COMMIT_PAYLOAD_SIZE, ChunkSummary, CommitPayload, DbFileName, FILE_HEADER_SIZE, FILE_MAGIC,
    FILE_MAGIC_PREFIX, FRAME_HEADER_SIZE, FileHeader, FileKind, FrameHeader, FrameKind,
    MAX_CHUNK_BYTES, commit_payload_crc, decode_chunk_records, frame_header_crc,
};
use crate::map::ShardedMap;
use crate::os::{remove_file, set_len, sync_dir, sync_file, trace_file_opened};

/// Flush a wave at this payload size. Spill a pending WAL epoch if it exceeds this size.
const PARALLEL_WAVE_BYTES: usize = 32 * 1024 * 1024;
/// Flush a wave at this chunk count. The pending WAL epoch can add up to this many
/// chunks before spilling, so the buffer can hold up to 2 × 65,536 − 1 chunks.
const PARALLEL_WAVE_MAX_CHUNKS: usize = 65_536;

#[derive(Clone, Copy, Debug)]
pub(crate) enum ChunkMode {
    Apply { lsn: u64, allow_removes: bool },
    VerifyRecordsOnly { allow_removes: bool },
    VerifyCrcOnly,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct WaveChunk {
    pub start: usize,
    pub len: usize,
    pub file_offset: u64,
    pub expected_crc: u32,
    pub commit_lsn: u64,
    pub mode: ChunkMode,
    pub crc_verified: bool,
}

pub(crate) fn recovery_worker_count(
    chunk_count: usize,
    total_bytes: usize,
    num_shards: usize,
    max_threads: usize,
) -> usize {
    if max_threads == 1 || chunk_count <= 1 || total_bytes < 128 * 1024 || num_shards <= 1 {
        return 1;
    }
    let avail = thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let cap = if max_threads > 0 {
        max_threads.min(64)
    } else if total_bytes >= 2 * 1024 * 1024 {
        16
    } else {
        8
    };
    let limit = avail.min(cap).min(num_shards);
    if limit <= 1 {
        1
    } else {
        // Largest power of 2 <= limit so workers divide `num_shards` evenly.
        1usize << (usize::BITS - 1 - limit.leading_zeros())
    }
}

fn verify_recovery_wave(
    arena: &[u8],
    chunks: &[WaveChunk],
    max_item_bytes: usize,
    max_threads: usize,
    file_label: &str,
) -> Result<()> {
    if chunks.is_empty() {
        return Ok(());
    }
    let total_bytes: usize = chunks.iter().map(|c| c.len).sum();
    let workers = recovery_worker_count(chunks.len(), total_bytes, 64, max_threads);
    if workers <= 1 {
        for chunk in chunks {
            let payload = &arena[chunk.start..chunk.start + chunk.len];
            if !chunk.crc_verified && crc32c(payload) != chunk.expected_crc {
                return Err(Error::corruption(format!(
                    "payload CRC mismatch at offset {} in {file_label}",
                    chunk.file_offset
                )));
            }
            match chunk.mode {
                ChunkMode::VerifyCrcOnly => {}
                ChunkMode::VerifyRecordsOnly { allow_removes }
                | ChunkMode::Apply { allow_removes, .. } => {
                    decode_chunk_records(payload, max_item_bytes, allow_removes, |_| Ok(()))?;
                }
            }
        }
        return Ok(());
    }

    let stage_workers = workers.min(chunks.len());
    let per_worker = chunks.len().div_ceil(stage_workers);
    let num_slices = chunks.len().div_ceil(per_worker);
    let mut errors: Vec<Option<Error>> = (0..num_slices).map(|_| None).collect();
    let mut spawn_err: Option<std::io::Error> = None;
    thread::scope(|s| {
        for (c_slice, err_slot) in chunks.chunks(per_worker).zip(errors.iter_mut()) {
            if let Err(e) = thread::Builder::new().spawn_scoped(s, move || {
                for chunk in c_slice {
                    let payload = &arena[chunk.start..chunk.start + chunk.len];
                    if !chunk.crc_verified && crc32c(payload) != chunk.expected_crc {
                        *err_slot = Some(Error::corruption(format!(
                            "payload CRC mismatch at offset {} in {file_label}",
                            chunk.file_offset
                        )));
                        return;
                    }
                    let res = match chunk.mode {
                        ChunkMode::VerifyCrcOnly => Ok(()),
                        ChunkMode::VerifyRecordsOnly { allow_removes }
                        | ChunkMode::Apply { allow_removes, .. } => {
                            decode_chunk_records(payload, max_item_bytes, allow_removes, |_| Ok(()))
                        }
                    };
                    if let Err(e) = res {
                        *err_slot = Some(e);
                        return;
                    }
                }
            }) {
                spawn_err = Some(e);
                break;
            }
        }
    });
    if let Some(e) = spawn_err {
        return Err(Error::Io(e));
    }
    if let Some(err) = errors.into_iter().flatten().next() {
        return Err(err);
    }
    Ok(())
}

fn process_wave(
    map: &mut Option<&mut ShardedMap>,
    arena: &[u8],
    chunks: &[WaveChunk],
    is_snapshot: bool,
    max_item_bytes: usize,
    max_threads: usize,
    file_label: &str,
) -> Result<()> {
    match map {
        Some(m) => m.apply_recovery_wave(
            arena,
            chunks,
            is_snapshot,
            max_item_bytes,
            max_threads,
            file_label,
        ),
        None => verify_recovery_wave(arena, chunks, max_item_bytes, max_threads, file_label),
    }
}

/// Metadata for a canonical snapshot file (`{end_lsn}.snap`).
#[derive(Clone, Debug)]
pub struct SnapshotFile {
    /// Exclusive LSN represented by this snapshot.
    pub end_lsn: u64,
    /// Canonical filename inside the database directory.
    pub name: String,
    /// File length in bytes.
    pub bytes: u64,
}

/// Metadata for a canonical WAL file (`{begin_lsn}.log`).
#[derive(Clone, Debug)]
pub struct WalFile {
    /// First LSN recorded in this WAL file.
    pub begin_lsn: u64,
    /// Canonical filename inside the database directory.
    pub name: String,
    /// File length in bytes.
    pub bytes: u64,
}

/// Reason why trailing bytes in the final WAL file were classified as a torn or corrupt tail
/// during recovery or [`crate::Database::verify_recoverable`].
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TornTailReason {
    /// Partial WAL file header at EOF on a freshly rolled trailing WAL file.
    TruncatedWalFileHeader,
    /// All-zero WAL file header on a freshly rolled trailing WAL file.
    ZeroFilledWalFileHeader,
    /// Truncated frame header at EOF on the final WAL file.
    TruncatedFrameHeader,
    /// All-zero trailing bytes at EOF on the final WAL file.
    ZeroFilledTail,
    /// All-zero frame header followed by non-zero trailing bytes with no later valid commit.
    CorruptZeroHeaderTail,
    /// Corrupt frame header (bad kind, reserved bytes, length, or CRC) with no later valid commit.
    CorruptFrameHeader,
    /// Truncated `DataChunk` payload at EOF on the final WAL file.
    TruncatedDataChunkPayload,
    /// One or more complete `DataChunk` frames without a following `Commit` frame.
    ///
    /// Expected after a crash or a clean close when unsynced write-ahead chunks were already
    /// flushed to disk without a following `sync()`; does not indicate data corruption.
    UncommittedDataChunk,
    /// Corrupt uncommitted `DataChunk` payload (during spilled-batch verification) with no later valid commit.
    CorruptUncommittedDataChunk,
    /// `DataChunk` payload CRC mismatch with no later valid commit.
    DataChunkPayloadCrcMismatch,
    /// Truncated `Commit` frame payload at EOF on the final WAL file.
    TruncatedCommitPayload,
    /// `Commit` frame payload CRC mismatch with no later valid commit.
    CommitPayloadCrcMismatch,
    /// `Commit` frame chunk count mismatch with no later valid commit.
    CommitChunkCountMismatch,
    /// `Commit` frame `chunks_crc` mismatch with no later valid commit.
    CommitChunksCrcMismatch,
}

impl fmt::Display for TornTailReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::TruncatedWalFileHeader => "truncated WAL file header",
            Self::ZeroFilledWalFileHeader => "zero-filled WAL file header",
            Self::TruncatedFrameHeader => "truncated frame header",
            Self::ZeroFilledTail => "zero-filled tail",
            Self::CorruptZeroHeaderTail => "corrupt zero-header tail",
            Self::CorruptFrameHeader => "corrupt frame header",
            Self::TruncatedDataChunkPayload => "truncated data chunk payload",
            Self::UncommittedDataChunk => "uncommitted data chunk without commit",
            Self::CorruptUncommittedDataChunk => "corrupt uncommitted data chunk",
            Self::DataChunkPayloadCrcMismatch => "data chunk payload CRC mismatch",
            Self::TruncatedCommitPayload => "truncated commit payload",
            Self::CommitPayloadCrcMismatch => "commit payload CRC mismatch",
            Self::CommitChunkCountMismatch => "commit chunk count mismatch",
            Self::CommitChunksCrcMismatch => "commit chunks CRC mismatch",
        };
        f.write_str(s)
    }
}

/// Diagnostic report returned by [`crate::Database::verify_recoverable`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VerifyReport {
    /// Highest valid committed exclusive LSN recoverable from disk.
    pub loaded_lsn: u64,
    /// Trailing WAL bytes on the final WAL file that [`crate::Database::open`] would truncate
    /// (`0` if the database has no torn tail).
    pub torn_tail_bytes: u64,
    /// Reason the trailing WAL bytes would be truncated on [`crate::Database::open`], if any.
    pub torn_tail_reason: Option<TornTailReason>,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RecoveryInfo {
    pub loaded_lsn: u64,
    pub loaded_snapshot_lsn: Option<u64>,
    pub max_snapshot_end_lsn: u64,
    pub max_snapshot_bytes: u64,
    pub oldest_recoverable_lsn: u64,
    /// Exact uncovered on-disk WAL bytes remaining after recovery (excluding frames
    /// `< max_snapshot_end_lsn` inside a WAL file that straddles the snapshot boundary).
    pub uncovered_wal_bytes: u64,
    /// Trailing bytes detected (and truncated when `truncate_tail == true`) on the final WAL file.
    pub torn_tail_bytes: u64,
    /// Reason why the final WAL tail was classified as torn/corrupt, if any.
    pub torn_tail_reason: Option<TornTailReason>,
}

enum DeferredFinalWalAction {
    Truncate {
        file: File,
        new_len: u64,
        truncated: u64,
        wal_name: String,
        recovered_lsn: u64,
        reason: TornTailReason,
    },
    SyncCleanEof {
        file: File,
    },
}

struct WalLoadResult {
    end_lsn: u64,
    uncovered_bytes: u64,
    torn_tail_bytes: u64,
    torn_tail_reason: Option<TornTailReason>,
    deferred_action: Option<DeferredFinalWalAction>,
}

/// List all canonical snapshot and WAL files in `dir`, sorted ascending by LSN.
pub fn list_db_files(dir: &Path) -> Result<(Vec<SnapshotFile>, Vec<WalFile>)> {
    let mut snaps = Vec::new();
    let mut wals = Vec::new();

    #[cfg(test)]
    crate::os::fault::check_read_dir()?;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let Some(parsed) = DbFileName::parse(&name) else {
            continue;
        };
        let meta = entry.metadata()?;
        if !meta.is_file() {
            continue;
        }
        let bytes = meta.len();
        match parsed {
            DbFileName::Snapshot { end_lsn, name } => {
                snaps.push(SnapshotFile {
                    end_lsn,
                    name,
                    bytes,
                });
            }
            DbFileName::Wal { begin_lsn, name } => {
                wals.push(WalFile {
                    begin_lsn,
                    name,
                    bytes,
                });
            }
        }
    }

    snaps.sort_by_key(|s| s.end_lsn);
    wals.sort_by_key(|w| w.begin_lsn);
    Ok((snaps, wals))
}

pub(crate) fn total_wal_bytes(dir: &Path) -> u64 {
    match list_db_files(dir) {
        Ok((_, wals)) => wals.iter().map(|w| w.bytes).sum(),
        Err(_) => 0,
    }
}

/// Compute the lowest LSN still recoverable from the current snapshots and WALs.
///
/// If a WAL starting at LSN 0 is present, recovery from LSN 0 onward is possible.
/// Otherwise, recovery starts from the earliest surviving snapshot at or above the first
/// retained WAL (bounded by `durable_snap_end` when supplied), ignoring stale older snapshots
/// left behind by an interrupted cleanup, or falls back to the first WAL if no such snapshot
/// exists.
pub(crate) fn compute_oldest_recoverable_lsn(
    snaps: &[SnapshotFile],
    wals: &[WalFile],
    durable_snap_end: Option<u64>,
) -> u64 {
    if wals.first().is_some_and(|w| w.begin_lsn == 0) {
        0
    } else if let Some(s) = snaps.iter().find(|s| {
        durable_snap_end.is_none_or(|d| s.end_lsn <= d)
            && wals.first().is_none_or(|w| s.end_lsn >= w.begin_lsn)
    }) {
        s.end_lsn
    } else if let Some(s) = snaps
        .iter()
        .find(|s| durable_snap_end.is_none_or(|d| s.end_lsn <= d))
    {
        // No snapshot covers `first_wal.begin_lsn` (corrupt post-snapshot WAL gap):
        // preserve the earliest snapshot so `open_at_lsn`/`open_truncate` report
        // `Error::Corruption` instead of hiding the gap as `Error::LsnNotRecoverable`.
        s.end_lsn
    } else {
        wals.first().map_or(0, |w| w.begin_lsn)
    }
}

/// Returns `true` if `prefix` (`0 < prefix.len() < FILE_HEADER_SIZE`) is a structurally valid
/// torn write of the expected WAL file header (either all-zero or a valid v2 header prefix).
fn is_valid_partial_wal_file_header(prefix: &[u8], begin_lsn: u64) -> bool {
    if prefix.iter().all(|&b| b == 0) {
        return true;
    }
    let mut expected_prefix = [0u8; 20];
    expected_prefix[0..8].copy_from_slice(&FILE_MAGIC);
    expected_prefix[8] = FileKind::Wal as u8;
    // bytes 9..12 stay 0 (reserved)
    expected_prefix[12..20].copy_from_slice(&begin_lsn.to_le_bytes());
    let det_len = prefix.len().min(expected_prefix.len());
    if prefix[..det_len] != expected_prefix[..det_len] {
        return false;
    }
    // Bytes 20..28 hold the random per-file salt; bytes 28..32 hold CRC32C(0..28).
    if prefix.len() > 28 {
        let expected_crc = crc32c(&prefix[0..28]).to_le_bytes();
        let crc_bytes = prefix.len() - 28;
        if prefix[28..] != expected_crc[..crc_bytes] {
            return false;
        }
    }
    true
}

/// Returns `true` if `prefix` (`0 < prefix.len() < FRAME_HEADER_SIZE`) is a structurally
/// plausible torn write of a WAL frame header at EOF (either all-zero or matching valid
/// frame kind, zero reserved bytes, in-range payload length, and matching salted header CRC prefix).
fn is_valid_partial_frame_header(prefix: &[u8], file_salt: u64) -> bool {
    debug_assert!(!prefix.is_empty() && prefix.len() < FRAME_HEADER_SIZE);
    if prefix.iter().all(|&b| b == 0) {
        return true;
    }
    let Some(kind) = FrameKind::from_u8(prefix[0]) else {
        return false;
    };
    let reserved_end = prefix.len().min(4);
    if prefix[1..reserved_end].iter().any(|&b| b != 0) {
        return false;
    }
    if prefix.len() > 4 {
        match kind {
            FrameKind::Commit => {
                // Commit payload_len is always exact COMMIT_PAYLOAD_SIZE (16 LE).
                let want = (COMMIT_PAYLOAD_SIZE as u32).to_le_bytes();
                let len_end = prefix.len().min(8);
                if prefix[4..len_end] != want[..len_end - 4] {
                    return false;
                }
            }
            FrameKind::DataChunk => {
                // MAX_CHUNK_BYTES = 4 MiB = 0x0040_0000: at 7 bytes, only byte 7 == 0 can stay
                // <= MAX_CHUNK_BYTES (byte 7 >= 1 gives >= 16 MiB), so the 3 low bytes alone must
                // already form a length in 1..=MAX_CHUNK_BYTES.
                if prefix.len() == 7 {
                    let min_len = u32::from_le_bytes([prefix[4], prefix[5], prefix[6], 0]);
                    if min_len == 0 || (min_len as usize) > MAX_CHUNK_BYTES {
                        return false;
                    }
                }
                if prefix.len() >= 8 {
                    let payload_len = u32::from_le_bytes(prefix[4..8].try_into().unwrap());
                    if payload_len == 0 || (payload_len as usize) > MAX_CHUNK_BYTES {
                        return false;
                    }
                }
            }
        }
    }
    if prefix.len() > 12 {
        let expected_hcrc =
            frame_header_crc(prefix[0..12].try_into().unwrap(), file_salt).to_le_bytes();
        let crc_bytes = prefix.len() - 12;
        if prefix[12..] != expected_hcrc[..crc_bytes] {
            return false;
        }
    }
    true
}

fn attach_recoverable_lsn(err: Error, verified_lsn: u64, recoverable_floor: Option<u64>) -> Error {
    match (err, recoverable_floor) {
        (
            Error::Corruption {
                message,
                recoverable_lsn: None,
            },
            Some(floor),
        ) if verified_lsn >= floor => Error::Corruption {
            message,
            recoverable_lsn: Some(verified_lsn),
        },
        (other, _) => other,
    }
}

/// Cap any attached `recoverable_lsn` hint at `next_wal_begin_lsn` so an overlapping
/// subsequent WAL file cannot cause `open_truncate(hint)` to reject the advertised LSN.
fn cap_recoverable_lsn(
    err: Error,
    next_wal_begin_lsn: Option<u64>,
    recoverable_floor: Option<u64>,
) -> Error {
    let Some(cap) = next_wal_begin_lsn else {
        return err;
    };
    match err {
        Error::Corruption {
            message,
            recoverable_lsn: Some(hint),
        } if hint > cap => {
            let capped = recoverable_floor.filter(|&floor| cap >= floor).map(|_| cap);
            Error::Corruption {
                message,
                recoverable_lsn: capped,
            }
        }
        other => other,
    }
}

/// Walk buffered committed chunks in commit order to find the highest exclusive LSN whose
/// payloads and records all verify cleanly before an error point `up_to_lsn`.
fn highest_verified_lsn_before(
    arena: &[u8],
    committed_wave: &[WaveChunk],
    up_to_lsn: u64,
    max_item_bytes: usize,
) -> u64 {
    for chunk in committed_wave {
        let payload = &arena[chunk.start..chunk.start + chunk.len];
        if !chunk.crc_verified && crc32c(payload) != chunk.expected_crc {
            return chunk.commit_lsn;
        }
        match chunk.mode {
            ChunkMode::VerifyCrcOnly => {}
            ChunkMode::VerifyRecordsOnly { allow_removes }
            | ChunkMode::Apply { allow_removes, .. } => {
                if decode_chunk_records(payload, max_item_bytes, allow_removes, |_| Ok(())).is_err()
                {
                    return chunk.commit_lsn;
                }
            }
        }
    }
    up_to_lsn
}

fn read_exact_or_eof<R: Read>(r: &mut R, buf: &mut [u8]) -> std::io::Result<usize> {
    #[cfg(test)]
    crate::os::fault::check_read()?;
    let mut got = 0;
    while got < buf.len() {
        match r.read(&mut buf[got..]) {
            Ok(0) => break,
            Ok(n) => got += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(got)
}

fn rest_is_zero<R: Read>(r: &mut R) -> std::io::Result<bool> {
    #[cfg(test)]
    crate::os::fault::check_read()?;
    let mut buf = [0u8; 4096];
    loop {
        match r.read(&mut buf) {
            Ok(0) => return Ok(true),
            Ok(n) => {
                if buf[..n].iter().any(|&b| b != 0) {
                    return Ok(false);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
}

/// Recover or verify the database in `dir`.
///
/// - `target_lsn`: if `Some(t)`, stop cleanly once `cur_lsn == t` (failing with
///   [`Error::LsnNotRecoverable`] if the files on disk cannot reach `t`).
/// - `truncate_tail`: if `true`, truncates and syncs any uncommitted or tolerated torn/corrupt
///   tail on the last WAL file, and syncs the last recovered WAL file so prior commits are durable.
///   If `false` (`verify` / `verify_recoverable` / `open_at_lsn`), opens every file read-only.
/// - `verify_all`: if `true`, validates every snapshot and WAL file in `dir`, not just the active
///   recovery suffix.
/// - `tolerate_final_tail`: if `true`, treats a torn or corrupt tail on the final WAL file (with
///   no subsequent valid `Commit` frame) as recoverable instead of returning `Error::Corruption`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn recover(
    dir: &Path,
    target_lsn: Option<u64>,
    truncate_tail: bool,
    verify_all: bool,
    tolerate_final_tail: bool,
    max_item_bytes: usize,
    max_threads: usize,
    full_fsync: bool,
    mut map: Option<&mut ShardedMap>,
) -> Result<RecoveryInfo> {
    let (snaps, wals) = list_db_files(dir)?;

    let mut cur_lsn = 0u64;
    let mut max_snapshot_end_lsn = 0u64;
    let mut max_snapshot_bytes = 0u64;

    if verify_all {
        // Validate every snapshot file present in the directory.
        for snap in &snaps {
            load_snapshot_file(dir, snap, max_item_bytes, max_threads, &mut None)?;
        }
    }

    let oldest_recoverable_lsn = compute_oldest_recoverable_lsn(&snaps, &wals, None);

    // If the caller asked for a historical LSN older than our earliest recoverable snapshot
    // (because older WALs were legitimately compacted away, even if a stale snapshot survived
    // an interrupted cleanup), report LsnNotRecoverable rather than loading the stale snapshot or
    // mistaking expired history for missing WAL corruption.
    if let Some(target) = target_lsn
        && !snaps.is_empty()
        && target < oldest_recoverable_lsn
    {
        return Err(Error::LsnNotRecoverable {
            requested: target,
            oldest: oldest_recoverable_lsn,
            latest: None,
        });
    }

    // Step 1: Pick the newest full snapshot whose end_lsn <= target_lsn (if any).
    let chosen_snap = snaps
        .iter()
        .rev()
        .find(|s| target_lsn.is_none_or(|t| s.end_lsn <= t));

    if let Some(snap) = chosen_snap {
        // In verify-only mode, `verify_all` above already validated every snapshot.
        if !(verify_all && map.is_none()) {
            load_snapshot_file(dir, snap, max_item_bytes, max_threads, &mut map)?;
        }
        cur_lsn = snap.end_lsn;
        max_snapshot_end_lsn = snap.end_lsn;
        max_snapshot_bytes = snap.bytes;
    }

    // Step 2: Determine which WAL files are needed to advance from cur_lsn.
    let first_wal_idx = if verify_all {
        0
    } else {
        let mut idx = 0usize;
        while idx + 1 < wals.len() && wals[idx + 1].begin_lsn <= cur_lsn {
            idx += 1;
        }
        idx
    };

    let wal_slice = if first_wal_idx < wals.len() {
        &wals[first_wal_idx..]
    } else {
        &[]
    };

    // Only attach a `recoverable_lsn` hint when every earlier WAL and every below-snapshot
    // record that `discard_from` will validate during `open_truncate` has been checked.
    let recoverable_floor = if verify_all {
        Some(oldest_recoverable_lsn)
    } else if first_wal_idx == 0
        && (max_snapshot_end_lsn == 0
            || wal_slice
                .first()
                .is_none_or(|w| w.begin_lsn >= max_snapshot_end_lsn))
    {
        Some(oldest_recoverable_lsn.max(max_snapshot_end_lsn))
    } else {
        None
    };

    if verify_all && let Some(newest_snap) = snaps.last() {
        if let Some(first_wal) = wal_slice.first() {
            // An older snapshot with `end_lsn < first_wal.begin_lsn` can survive an
            // interrupted cleanup after superseded WALs were unlinked; it is not
            // corruption (ignored by `compute_oldest_recoverable_lsn` and removed by the
            // next cleanup). The newest snapshot must still be covered by the first WAL.
            if first_wal.begin_lsn > newest_snap.end_lsn {
                return Err(attach_recoverable_lsn(
                    Error::corruption(format!(
                        "missing WAL coverage between newest snapshot LSN {} and {}",
                        newest_snap.end_lsn, first_wal.name
                    )),
                    newest_snap.end_lsn,
                    recoverable_floor,
                ));
            }
        } else if snaps.len() > 1 {
            return Err(attach_recoverable_lsn(
                Error::corruption(format!(
                    "missing WAL coverage between snapshots {} and {}",
                    snaps.first().unwrap().name,
                    newest_snap.name
                )),
                newest_snap.end_lsn,
                recoverable_floor,
            ));
        }
    }

    let mut prev_wal_end_lsn: Option<u64> = None;
    let mut uncovered_wal_bytes = 0u64;
    let mut torn_tail_bytes = 0u64;
    let mut torn_tail_reason: Option<TornTailReason> = None;
    let mut pending_final_action: Option<DeferredFinalWalAction> = None;
    for (i, wal) in wal_slice.iter().enumerate() {
        if target_lsn.is_some_and(|t| cur_lsn >= t) {
            break;
        }
        // Every WAL file in the recovery chain must start at or before cur_lsn (no missing middle WAL).
        if wal.begin_lsn > cur_lsn {
            let safe_lsn = prev_wal_end_lsn.map_or(cur_lsn, |p| p.min(cur_lsn));
            return Err(attach_recoverable_lsn(
                Error::corruption(format!(
                    "missing WAL coverage between LSN {cur_lsn} and {}",
                    wal.name
                )),
                safe_lsn,
                recoverable_floor,
            ));
        }
        // Check for overlapping consecutive WALs in all modes (and strict gap-free
        // continuity below snapshots in full verification mode) so `open()` never emits a
        // `recoverable_lsn` hint past an earlier overlap that `discard_from` would reject.
        if let Some(prev_end) = prev_wal_end_lsn {
            if verify_all && wal.begin_lsn > prev_end {
                return Err(attach_recoverable_lsn(
                    Error::corruption(format!(
                        "missing WAL coverage between LSN {prev_end} and {}",
                        wal.name
                    )),
                    prev_end,
                    recoverable_floor,
                ));
            }
            if wal.begin_lsn < prev_end {
                return Err(attach_recoverable_lsn(
                    Error::corruption(format!(
                        "overlapping WAL coverage: previous WAL ended at LSN {prev_end}, but {} begins at {}",
                        wal.name, wal.begin_lsn
                    )),
                    wal.begin_lsn,
                    recoverable_floor,
                ));
            }
        }
        let is_last_file = i + 1 == wal_slice.len();
        let next_wal_begin_lsn = wal_slice.get(i + 1).map(|w| w.begin_lsn);
        let wal_res = load_wal_file(
            dir,
            wal,
            &mut cur_lsn,
            max_snapshot_end_lsn,
            recoverable_floor,
            target_lsn,
            is_last_file,
            truncate_tail,
            verify_all,
            tolerate_final_tail,
            max_item_bytes,
            max_threads,
            &mut map,
        )
        .map_err(|err| cap_recoverable_lsn(err, next_wal_begin_lsn, recoverable_floor))?;
        prev_wal_end_lsn = Some(wal_res.end_lsn);
        uncovered_wal_bytes = uncovered_wal_bytes.saturating_add(wal_res.uncovered_bytes);
        if wal_res.torn_tail_bytes > 0 {
            torn_tail_bytes = wal_res.torn_tail_bytes;
            torn_tail_reason = wal_res.torn_tail_reason;
        }
        if wal_res.deferred_action.is_some() {
            pending_final_action = wal_res.deferred_action;
        }
    }

    if target_lsn.is_none()
        && let Some(last_wal_end) = prev_wal_end_lsn
        && last_wal_end < max_snapshot_end_lsn
    {
        return Err(attach_recoverable_lsn(
            Error::corruption(format!(
                "WAL history ends at LSN {last_wal_end}, leaving a gap below snapshot LSN {max_snapshot_end_lsn}"
            )),
            last_wal_end,
            recoverable_floor,
        ));
    }

    if let Some(target) = target_lsn
        && cur_lsn != target
    {
        return Err(Error::LsnNotRecoverable {
            requested: target,
            oldest: oldest_recoverable_lsn,
            latest: Some(cur_lsn),
        });
    }

    // Only mutate or sync the final WAL file once all chain and target-LSN checks pass.
    if let Some(action) = pending_final_action {
        match action {
            DeferredFinalWalAction::Truncate {
                file,
                new_len,
                truncated,
                wal_name,
                recovered_lsn,
                reason,
            } => {
                let (actual_bytes, actual_reason) = truncate_and_sync_tail(
                    &file,
                    new_len,
                    truncated,
                    &wal_name,
                    recovered_lsn,
                    reason,
                    full_fsync,
                )?;
                torn_tail_bytes = actual_bytes;
                torn_tail_reason = actual_reason;
            }
            DeferredFinalWalAction::SyncCleanEof { file } => {
                sync_file(&file, full_fsync)?;
            }
        }
    }

    if let Some(m) = map {
        m.finish_recovery();
    }

    Ok(RecoveryInfo {
        loaded_lsn: cur_lsn,
        loaded_snapshot_lsn: chosen_snap.map(|s| s.end_lsn),
        max_snapshot_end_lsn,
        max_snapshot_bytes,
        oldest_recoverable_lsn,
        uncovered_wal_bytes,
        torn_tail_bytes,
        torn_tail_reason,
    })
}

fn load_snapshot_file(
    dir: &Path,
    snap: &SnapshotFile,
    max_item_bytes: usize,
    max_threads: usize,
    map: &mut Option<&mut ShardedMap>,
) -> Result<()> {
    if snap.end_lsn == 0 {
        return Err(Error::corruption(format!(
            "zero-ended snapshot file {}",
            snap.name
        )));
    }
    let path = dir.join(&snap.name);
    #[cfg(test)]
    crate::os::fault::check_open()?;
    let file = File::open(&path)?;
    let mut reader = BufReader::with_capacity(512 * 1024, file);

    let mut fhdr_raw = [0u8; FILE_HEADER_SIZE];
    let got = read_exact_or_eof(&mut reader, &mut fhdr_raw)?;
    if got != FILE_HEADER_SIZE {
        if got >= 8 && fhdr_raw[0..6] == FILE_MAGIC_PREFIX {
            FileHeader::check_magic_and_version(fhdr_raw[0..8].try_into().unwrap())?;
        }
        return Err(Error::corruption(format!(
            "truncated snapshot file header in {}",
            snap.name
        )));
    }
    let file_hdr = FileHeader::decode(&fhdr_raw)?;
    if file_hdr.kind != FileKind::Snapshot || file_hdr.begin_lsn != 0 {
        return Err(Error::corruption(format!(
            "invalid snapshot file header in {}",
            snap.name
        )));
    }
    let file_salt = file_hdr.file_salt;

    let mut pos: u64 = FILE_HEADER_SIZE as u64;
    let mut chunks = ChunkSummary::default();
    let mut saw_commit = false;
    let mut arena: Vec<u8> = Vec::with_capacity((snap.bytes as usize).min(PARALLEL_WAVE_BYTES));
    let mut wave: Vec<WaveChunk> = Vec::new();
    let item_lsn = snap.end_lsn.saturating_sub(1);
    let label = format!("snapshot {}", snap.name);

    loop {
        let mut raw_hdr = [0u8; FRAME_HEADER_SIZE];
        let got = read_exact_or_eof(&mut reader, &mut raw_hdr)?;
        if got == 0 {
            break;
        }
        if got != FRAME_HEADER_SIZE {
            return Err(Error::corruption(format!(
                "truncated frame header in snapshot {}",
                snap.name
            )));
        }
        if saw_commit {
            return Err(Error::corruption(format!(
                "trailing bytes after Commit frame in snapshot {}",
                snap.name
            )));
        }

        let fhdr = FrameHeader::decode(&raw_hdr, file_salt)?;
        let plen = fhdr.payload_len as usize;
        let frame_offset = pos;
        pos += (FRAME_HEADER_SIZE + plen) as u64;

        match fhdr.kind {
            FrameKind::DataChunk => {
                let start = arena.len();
                arena.resize(start + plen, 0);
                let pgot = read_exact_or_eof(&mut reader, &mut arena[start..start + plen])?;
                if pgot != plen {
                    return Err(Error::corruption(format!(
                        "truncated frame payload in snapshot {}",
                        snap.name
                    )));
                }
                chunks.push(fhdr.payload_crc);
                let mode = if map.is_some() {
                    ChunkMode::Apply {
                        lsn: item_lsn,
                        allow_removes: false,
                    }
                } else {
                    ChunkMode::VerifyRecordsOnly {
                        allow_removes: false,
                    }
                };
                wave.push(WaveChunk {
                    start,
                    len: plen,
                    file_offset: frame_offset,
                    expected_crc: fhdr.payload_crc,
                    commit_lsn: item_lsn,
                    mode,
                    crc_verified: false,
                });
                if arena.len() >= PARALLEL_WAVE_BYTES || wave.len() >= PARALLEL_WAVE_MAX_CHUNKS {
                    process_wave(
                        map,
                        &arena,
                        &wave,
                        true,
                        max_item_bytes,
                        max_threads,
                        &label,
                    )?;
                    arena.clear();
                    wave.clear();
                }
            }
            FrameKind::Commit => {
                let mut raw_commit = [0u8; COMMIT_PAYLOAD_SIZE];
                let pgot = read_exact_or_eof(&mut reader, &mut raw_commit)?;
                if pgot != COMMIT_PAYLOAD_SIZE {
                    return Err(Error::corruption(format!(
                        "truncated frame payload in snapshot {}",
                        snap.name
                    )));
                }
                let actual_crc = commit_payload_crc(&raw_commit, file_salt);
                if actual_crc != fhdr.payload_crc {
                    return Err(Error::corruption(format!(
                        "payload CRC mismatch in snapshot {}",
                        snap.name
                    )));
                }
                let commit = CommitPayload::decode(&raw_commit);
                if commit.lsn != snap.end_lsn {
                    return Err(Error::corruption(format!(
                        "snapshot {} commit LSN {} does not match filename {}",
                        snap.name, commit.lsn, snap.end_lsn
                    )));
                }
                if u64::from(commit.chunk_count) != chunks.count {
                    return Err(Error::corruption(format!(
                        "snapshot {} chunk count mismatch: commit {}, saw {}",
                        snap.name, commit.chunk_count, chunks.count
                    )));
                }
                if commit.chunks_crc != chunks.crc {
                    return Err(Error::corruption(format!(
                        "snapshot {} chunks_crc mismatch",
                        snap.name
                    )));
                }
                process_wave(
                    map,
                    &arena,
                    &wave,
                    true,
                    max_item_bytes,
                    max_threads,
                    &label,
                )?;
                arena.clear();
                wave.clear();
                saw_commit = true;
            }
        }
    }

    if !saw_commit {
        return Err(Error::corruption(format!(
            "snapshot {} missing Commit frame",
            snap.name
        )));
    }
    Ok(())
}

fn log_torn_tail_truncation(
    truncated: u64,
    wal_name: &str,
    offset: u64,
    recovered_lsn: u64,
    reason: TornTailReason,
) {
    use std::io::Write;
    let _ = writeln!(
        std::io::stderr(),
        "ramdb: truncated {truncated} bytes of torn WAL tail from {wal_name} at offset {offset} (recovered LSN {recovered_lsn}): {reason}"
    );
}

/// Truncate `file` to `new_len`, emit the best-effort stderr diagnostic as soon as the
/// truncation takes effect (even if the subsequent `sync_file` fails with `EIO`), and
/// return `(truncated, Some(reason))` when `truncated > 0`.
fn truncate_and_sync_tail(
    file: &File,
    new_len: u64,
    truncated: u64,
    wal_name: &str,
    recovered_lsn: u64,
    reason: TornTailReason,
    full_fsync: bool,
) -> Result<(u64, Option<TornTailReason>)> {
    set_len(file, new_len)?;
    if truncated > 0 {
        log_torn_tail_truncation(truncated, wal_name, new_len, recovered_lsn, reason);
    }
    sync_file(file, full_fsync)?;
    if truncated > 0 {
        Ok((truncated, Some(reason)))
    } else {
        Ok((0, None))
    }
}

#[allow(clippy::too_many_arguments)]
fn load_wal_file(
    dir: &Path,
    wal: &WalFile,
    cur_lsn: &mut u64,
    snap_end_lsn: u64,
    oldest_recoverable_lsn: Option<u64>,
    target_lsn: Option<u64>,
    is_last_file: bool,
    truncate_tail: bool,
    verify_all: bool,
    tolerate_final_tail: bool,
    max_item_bytes: usize,
    max_threads: usize,
    map: &mut Option<&mut ShardedMap>,
) -> Result<WalLoadResult> {
    let tolerate_corrupt_tail = is_last_file && tolerate_final_tail;
    let path = dir.join(&wal.name);
    #[cfg(test)]
    crate::os::fault::check_open()?;
    let file = if is_last_file && truncate_tail {
        let f = OpenOptions::new().read(true).write(true).open(&path)?;
        trace_file_opened(&path, &f);
        f
    } else {
        File::open(&path)?
    };
    let mut reader = BufReader::with_capacity(512 * 1024, file);

    let mut fhdr_raw = [0u8; FILE_HEADER_SIZE];
    let got = read_exact_or_eof(&mut reader, &mut fhdr_raw)?;
    if got < FILE_HEADER_SIZE {
        if got >= 8 && fhdr_raw[0..6] == FILE_MAGIC_PREFIX {
            FileHeader::check_magic_and_version(fhdr_raw[0..8].try_into().unwrap())?;
        }
        // A freshly created/rolled last WAL file interrupted mid-header write.
        if is_last_file
            && wal.begin_lsn == *cur_lsn
            && (got == 0 || is_valid_partial_wal_file_header(&fhdr_raw[..got], wal.begin_lsn))
        {
            let reason = TornTailReason::TruncatedWalFileHeader;
            let (torn_tail_bytes, torn_tail_reason, deferred_action) = if got == 0 {
                (0, None, None)
            } else {
                let deferred = truncate_tail.then(|| DeferredFinalWalAction::Truncate {
                    file: reader.into_inner(),
                    new_len: 0,
                    truncated: wal.bytes,
                    wal_name: wal.name.clone(),
                    recovered_lsn: *cur_lsn,
                    reason,
                });
                (wal.bytes, (wal.bytes > 0).then_some(reason), deferred)
            };
            return Ok(WalLoadResult {
                end_lsn: wal.begin_lsn,
                uncovered_bytes: 0,
                torn_tail_bytes,
                torn_tail_reason,
                deferred_action,
            });
        }
        return Err(attach_recoverable_lsn(
            Error::corruption(format!("truncated WAL file header in {}", wal.name)),
            wal.begin_lsn,
            oldest_recoverable_lsn,
        ));
    }
    // A freshly rolled trailing WAL whose i_size persisted before its header/data blocks on power loss.
    if is_last_file
        && wal.begin_lsn == *cur_lsn
        && fhdr_raw.iter().all(|&b| b == 0)
        && rest_is_zero(&mut reader)?
    {
        let reason = TornTailReason::ZeroFilledWalFileHeader;
        let deferred_action = truncate_tail.then(|| DeferredFinalWalAction::Truncate {
            file: reader.into_inner(),
            new_len: 0,
            truncated: wal.bytes,
            wal_name: wal.name.clone(),
            recovered_lsn: *cur_lsn,
            reason,
        });
        return Ok(WalLoadResult {
            end_lsn: wal.begin_lsn,
            uncovered_bytes: 0,
            torn_tail_bytes: wal.bytes,
            torn_tail_reason: (wal.bytes > 0).then_some(reason),
            deferred_action,
        });
    }
    let fhdr = FileHeader::decode(&fhdr_raw)
        .map_err(|e| attach_recoverable_lsn(e, wal.begin_lsn, oldest_recoverable_lsn))?;
    if fhdr.kind != FileKind::Wal || fhdr.begin_lsn != wal.begin_lsn {
        return Err(attach_recoverable_lsn(
            Error::corruption(format!(
                "WAL header mismatch in {}: got kind={:?}, begin_lsn={}",
                wal.name, fhdr.kind, fhdr.begin_lsn
            )),
            wal.begin_lsn,
            oldest_recoverable_lsn,
        ));
    }
    let file_salt = fhdr.file_salt;

    #[allow(clippy::too_many_arguments)]
    fn replay_spilled_chunks(
        reader: &mut BufReader<File>,
        mut offset: u64,
        file_salt: u64,
        commit: CommitPayload,
        mode: ChunkMode,
        resume_pos: u64,
        wal_name: &str,
        max_item_bytes: usize,
        max_threads: usize,
        map: &mut Option<&mut ShardedMap>,
        arena: &mut Vec<u8>,
        wave: &mut Vec<WaveChunk>,
    ) -> Result<()> {
        debug_assert!(arena.is_empty() && wave.is_empty());
        #[cfg(test)]
        crate::sync_point::hit(crate::sync_point::SyncPoint::BeforeSpilledReplay);
        reader.seek(SeekFrom::Start(offset))?;
        let commit_offset = resume_pos - (FRAME_HEADER_SIZE + COMMIT_PAYLOAD_SIZE) as u64;
        let mut chunks = ChunkSummary::default();
        for _ in 0..commit.chunk_count {
            let mut raw = [0; FRAME_HEADER_SIZE];
            if read_exact_or_eof(reader, &mut raw)? != raw.len() {
                return Err(Error::corruption(format!(
                    "short header replaying {wal_name} at {offset}"
                )));
            }
            let header = FrameHeader::decode(&raw, file_salt)?;
            let len = header.payload_len as usize;
            let next = offset + (FRAME_HEADER_SIZE + len) as u64;
            if header.kind != FrameKind::DataChunk || next > commit_offset {
                return Err(Error::corruption(format!(
                    "invalid chunk replaying {wal_name} at {offset}"
                )));
            }
            let start = arena.len();
            arena.resize(start + len, 0);
            if read_exact_or_eof(reader, &mut arena[start..])? != len {
                return Err(Error::corruption(format!(
                    "short chunk replaying {wal_name} at {offset}"
                )));
            }
            chunks.push(header.payload_crc);
            wave.push(WaveChunk {
                start,
                len,
                file_offset: offset,
                expected_crc: header.payload_crc,
                commit_lsn: commit.lsn,
                mode,
                crc_verified: false,
            });
            offset = next;
            if arena.len() >= PARALLEL_WAVE_BYTES || wave.len() >= PARALLEL_WAVE_MAX_CHUNKS {
                process_wave(
                    map,
                    arena,
                    wave,
                    false,
                    max_item_bytes,
                    max_threads,
                    wal_name,
                )?;
                arena.clear();
                wave.clear();
            }
        }
        // Rebind the reread headers to the original Commit. process_wave checks
        // each reread payload against its header before recovery can succeed.
        if offset != commit_offset || chunks.crc != commit.chunks_crc {
            return Err(Error::corruption(format!(
                "WAL {wal_name} changed replaying commit {}",
                commit.lsn
            )));
        }
        if !wave.is_empty() {
            process_wave(
                map,
                arena,
                wave,
                false,
                max_item_bytes,
                max_threads,
                wal_name,
            )?;
            arena.clear();
            wave.clear();
        }
        reader.seek(SeekFrom::Start(resume_pos))?;
        Ok(())
    }

    let mut pos: u64 = FILE_HEADER_SIZE as u64;
    let mut last_commit_off: u64 = FILE_HEADER_SIZE as u64;
    let mut covered_prefix_off: u64 = 0;
    let mut expected_file_lsn: u64 = wal.begin_lsn;
    let mut applied_commits = false;
    let mut uncommitted = false;
    let mut tail_reason: Option<TornTailReason> = None;
    let mut pending = ChunkSummary::default();
    let mut arena: Vec<u8> = Vec::with_capacity((wal.bytes as usize).min(PARALLEL_WAVE_BYTES));
    let mut wave: Vec<WaveChunk> = Vec::new();
    let mut pending_start_chunk: usize = 0;
    let mut pending_bytes: usize = 0;
    let mut spilled_scratch: Vec<u8> = Vec::new();
    let mut spilled = false;

    let fail_wal = |err: Error, arena: &[u8], committed_wave: &[WaveChunk], up_to_lsn: u64| {
        let verified =
            highest_verified_lsn_before(arena, committed_wave, up_to_lsn, max_item_bytes);
        attach_recoverable_lsn(err, verified, oldest_recoverable_lsn)
    };

    while target_lsn.is_none_or(|t| *cur_lsn < t) {
        let mut raw_hdr = [0u8; FRAME_HEADER_SIZE];
        let got = read_exact_or_eof(&mut reader, &mut raw_hdr)?;
        if got == 0 {
            break;
        }
        if got < FRAME_HEADER_SIZE {
            if tolerate_corrupt_tail
                || (is_last_file && is_valid_partial_frame_header(&raw_hdr[..got], file_salt))
            {
                uncommitted = true;
                tail_reason = Some(TornTailReason::TruncatedFrameHeader);
                break;
            }
            return Err(fail_wal(
                Error::corruption(format!(
                    "truncated frame header at offset {pos} in {}",
                    wal.name
                )),
                &arena,
                &wave[..pending_start_chunk],
                expected_file_lsn,
            ));
        }

        // Commits strictly below `*cur_lsn` are already covered by a durable snapshot,
        // so they were fsynced before that snapshot existed and can never be a torn tail.
        let can_tolerate_tail = tolerate_corrupt_tail && expected_file_lsn >= *cur_lsn;

        // All-zero frame header on the final WAL: candidate torn tail when the rest is zero
        // or corrupt tails are tolerated. The post-loop scan from `last_commit_off` still
        // rejects it if any earlier bytes in the tail contain a valid later Commit frame.
        if raw_hdr.iter().all(|&b| b == 0) {
            if is_last_file && expected_file_lsn >= *cur_lsn && rest_is_zero(&mut reader)? {
                uncommitted = true;
                tail_reason = Some(TornTailReason::ZeroFilledTail);
                break;
            }
            if can_tolerate_tail {
                uncommitted = true;
                tail_reason = Some(TornTailReason::CorruptZeroHeaderTail);
                break;
            }
            return Err(fail_wal(
                Error::corruption(format!(
                    "interior zero bytes at offset {pos} in {}",
                    wal.name
                )),
                &arena,
                &wave[..pending_start_chunk],
                expected_file_lsn,
            ));
        }

        let frame_hdr = match FrameHeader::decode(&raw_hdr, file_salt) {
            Ok(h) => h,
            Err(err) => {
                if can_tolerate_tail {
                    uncommitted = true;
                    tail_reason = Some(TornTailReason::CorruptFrameHeader);
                    break;
                }
                return Err(fail_wal(
                    err,
                    &arena,
                    &wave[..pending_start_chunk],
                    expected_file_lsn,
                ));
            }
        };
        let frame_offset = pos;
        let plen = frame_hdr.payload_len as usize;

        match frame_hdr.kind {
            FrameKind::DataChunk => {
                if !spilled
                    && pending_bytes.saturating_add(plen) <= PARALLEL_WAVE_BYTES
                    && pending.count < PARALLEL_WAVE_MAX_CHUNKS as u64
                {
                    let start = arena.len();
                    arena.resize(start + plen, 0);
                    let pgot = read_exact_or_eof(&mut reader, &mut arena[start..start + plen])?;
                    if pgot < plen {
                        arena.truncate(start);
                        if is_last_file {
                            uncommitted = true;
                            tail_reason = Some(TornTailReason::TruncatedDataChunkPayload);
                            break;
                        }
                        return Err(fail_wal(
                            Error::corruption(format!(
                                "truncated frame payload at offset {pos} in {}",
                                wal.name
                            )),
                            &arena,
                            &wave[..pending_start_chunk],
                            expected_file_lsn,
                        ));
                    }
                    pos += (FRAME_HEADER_SIZE + plen) as u64;
                    uncommitted = true;
                    tail_reason = Some(TornTailReason::UncommittedDataChunk);
                    pending_bytes += plen;
                    wave.push(WaveChunk {
                        start,
                        len: plen,
                        file_offset: frame_offset,
                        expected_crc: frame_hdr.payload_crc,
                        commit_lsn: expected_file_lsn,
                        mode: ChunkMode::VerifyCrcOnly,
                        crc_verified: false,
                    });
                } else {
                    spilled_scratch.resize(plen, 0);
                    let pgot = read_exact_or_eof(&mut reader, &mut spilled_scratch)?;
                    if pgot < plen {
                        if is_last_file {
                            uncommitted = true;
                            tail_reason = Some(TornTailReason::TruncatedDataChunkPayload);
                            break;
                        }
                        return Err(fail_wal(
                            Error::corruption(format!(
                                "truncated frame payload at offset {pos} in {}",
                                wal.name
                            )),
                            &arena,
                            &wave[..pending_start_chunk],
                            expected_file_lsn,
                        ));
                    }
                    pos += (FRAME_HEADER_SIZE + plen) as u64;
                    uncommitted = true;
                    tail_reason = Some(TornTailReason::UncommittedDataChunk);
                    if !spilled {
                        // Flush committed prefix and verify CRCs of already-buffered pending chunks
                        // before dropping their payloads to bound RAM on huge uncommitted epochs.
                        if pending_start_chunk > 0
                            && let Err(err) = process_wave(
                                map,
                                &arena,
                                &wave[..pending_start_chunk],
                                false,
                                max_item_bytes,
                                max_threads,
                                &wal.name,
                            )
                        {
                            return Err(fail_wal(
                                err,
                                &arena,
                                &wave[..pending_start_chunk],
                                expected_file_lsn,
                            ));
                        }
                        if pending_start_chunk < wave.len()
                            && let Err(err) = verify_recovery_wave(
                                &arena,
                                &wave[pending_start_chunk..],
                                max_item_bytes,
                                max_threads,
                                &wal.name,
                            )
                        {
                            if can_tolerate_tail && matches!(err, Error::Corruption { .. }) {
                                arena.clear();
                                wave.clear();
                                pending_start_chunk = 0;
                                uncommitted = true;
                                tail_reason = Some(TornTailReason::CorruptUncommittedDataChunk);
                                break;
                            }
                            return Err(attach_recoverable_lsn(
                                err,
                                expected_file_lsn,
                                oldest_recoverable_lsn,
                            ));
                        }
                        arena.clear();
                        wave.clear();
                        pending_start_chunk = 0;
                        pending_bytes = 0;
                        spilled = true;
                    }
                    if crc32c(&spilled_scratch) != frame_hdr.payload_crc {
                        if can_tolerate_tail {
                            uncommitted = true;
                            tail_reason = Some(TornTailReason::DataChunkPayloadCrcMismatch);
                            break;
                        }
                        return Err(attach_recoverable_lsn(
                            Error::corruption(format!(
                                "payload CRC mismatch at offset {} in {}",
                                frame_offset, wal.name
                            )),
                            expected_file_lsn,
                            oldest_recoverable_lsn,
                        ));
                    }
                }
                pending.push(frame_hdr.payload_crc);
            }
            FrameKind::Commit => {
                let mut raw_commit = [0u8; COMMIT_PAYLOAD_SIZE];
                let pgot = read_exact_or_eof(&mut reader, &mut raw_commit)?;
                if pgot < COMMIT_PAYLOAD_SIZE {
                    if is_last_file {
                        uncommitted = true;
                        tail_reason = Some(TornTailReason::TruncatedCommitPayload);
                        break;
                    }
                    return Err(fail_wal(
                        Error::corruption(format!(
                            "truncated frame payload at offset {pos} in {}",
                            wal.name
                        )),
                        &arena,
                        &wave[..pending_start_chunk],
                        expected_file_lsn,
                    ));
                }
                let actual_crc = commit_payload_crc(&raw_commit, file_salt);
                if actual_crc != frame_hdr.payload_crc {
                    if can_tolerate_tail {
                        uncommitted = true;
                        tail_reason = Some(TornTailReason::CommitPayloadCrcMismatch);
                        break;
                    }
                    return Err(fail_wal(
                        Error::corruption(format!(
                            "payload CRC mismatch at offset {pos} in {}",
                            wal.name
                        )),
                        &arena,
                        &wave[..pending_start_chunk],
                        expected_file_lsn,
                    ));
                }
                pos += (FRAME_HEADER_SIZE + COMMIT_PAYLOAD_SIZE) as u64;

                let commit = CommitPayload::decode(&raw_commit);

                // Validate commit LSN contiguity BEFORE any torn-tail tolerance branch (catches
                // duplicate, regressing, or skipped commits even below `cur_lsn`): a valid salted
                // Commit frame for a different LSN (for example a later committed epoch following
                // earlier file damage) is interior corruption, never a torn tail of
                // `expected_file_lsn`.
                if commit.lsn != expected_file_lsn {
                    return Err(fail_wal(
                        Error::corruption(format!(
                            "WAL {} non-contiguous commit LSN: expected {}, saw {}",
                            wal.name, expected_file_lsn, commit.lsn
                        )),
                        &arena,
                        &wave[..pending_start_chunk],
                        expected_file_lsn,
                    ));
                }

                if u64::from(commit.chunk_count) != pending.count {
                    if can_tolerate_tail {
                        uncommitted = true;
                        tail_reason = Some(TornTailReason::CommitChunkCountMismatch);
                        break;
                    }
                    return Err(fail_wal(
                        Error::corruption(format!(
                            "WAL {} commit LSN {} chunk count mismatch: expected {}, saw {}",
                            wal.name, commit.lsn, commit.chunk_count, pending.count
                        )),
                        &arena,
                        &wave[..pending_start_chunk],
                        expected_file_lsn,
                    ));
                }
                if commit.chunks_crc != pending.crc {
                    if can_tolerate_tail {
                        uncommitted = true;
                        tail_reason = Some(TornTailReason::CommitChunksCrcMismatch);
                        break;
                    }
                    return Err(fail_wal(
                        Error::corruption(format!(
                            "WAL {} commit LSN {} chunks_crc mismatch",
                            wal.name, commit.lsn
                        )),
                        &arena,
                        &wave[..pending_start_chunk],
                        expected_file_lsn,
                    ));
                }

                expected_file_lsn = expected_file_lsn
                    .checked_add(1)
                    .ok_or_else(|| Error::corruption("LSN overflow"))?;

                if commit.lsn < *cur_lsn {
                    // Only commits covered by a loaded snapshot may be skipped; an overlapping
                    // WAL file repeating a commit already applied from an earlier WAL is corrupt.
                    if commit.lsn >= snap_end_lsn {
                        return Err(fail_wal(
                            Error::corruption(format!(
                                "WAL {} overlaps earlier WAL at commit LSN {} (snap_end={snap_end_lsn}, cur_lsn={})",
                                wal.name, commit.lsn, *cur_lsn
                            )),
                            &arena,
                            &wave[..pending_start_chunk],
                            commit.lsn,
                        ));
                    }
                    let skip_mode = if verify_all {
                        ChunkMode::VerifyRecordsOnly {
                            allow_removes: true,
                        }
                    } else {
                        ChunkMode::VerifyCrcOnly
                    };
                    if spilled {
                        if verify_all
                            && let Err(err) = replay_spilled_chunks(
                                &mut reader,
                                last_commit_off,
                                file_salt,
                                commit,
                                skip_mode,
                                pos,
                                &wal.name,
                                max_item_bytes,
                                max_threads,
                                &mut None,
                                &mut arena,
                                &mut wave,
                            )
                        {
                            return Err(attach_recoverable_lsn(
                                err,
                                commit.lsn,
                                oldest_recoverable_lsn,
                            ));
                        }
                    } else {
                        for c in &mut wave[pending_start_chunk..] {
                            c.mode = skip_mode;
                            c.commit_lsn = commit.lsn;
                        }
                        pending_start_chunk = wave.len();
                        if arena.len() >= PARALLEL_WAVE_BYTES
                            || wave.len() >= PARALLEL_WAVE_MAX_CHUNKS
                        {
                            if let Err(err) = process_wave(
                                map,
                                &arena,
                                &wave,
                                false,
                                max_item_bytes,
                                max_threads,
                                &wal.name,
                            ) {
                                return Err(fail_wal(err, &arena, &wave, expected_file_lsn));
                            }
                            arena.clear();
                            wave.clear();
                            pending_start_chunk = 0;
                        }
                    }
                    pending = ChunkSummary::default();
                    pending_bytes = 0;
                    spilled = false;
                    uncommitted = false;
                    tail_reason = None;
                    last_commit_off = pos;
                    covered_prefix_off = pos;
                    continue;
                }

                if target_lsn.is_some_and(|t| commit.lsn >= t) {
                    // Reached point-in-time limit; drop chunks belonging to this unneeded
                    // future commit so an unsynced torn commit above `target_lsn` cannot
                    // fail historical recovery.
                    wave.truncate(pending_start_chunk);
                    uncommitted = false;
                    tail_reason = None;
                    expected_file_lsn = commit.lsn;
                    break;
                }

                if commit.lsn != *cur_lsn {
                    return Err(fail_wal(
                        Error::corruption(format!(
                            "WAL {} commit LSN {} out of sync with cur_lsn {}",
                            wal.name, commit.lsn, *cur_lsn
                        )),
                        &arena,
                        &wave[..pending_start_chunk],
                        *cur_lsn,
                    ));
                }

                let apply_mode = if map.is_some() {
                    ChunkMode::Apply {
                        lsn: commit.lsn,
                        allow_removes: true,
                    }
                } else {
                    ChunkMode::VerifyRecordsOnly {
                        allow_removes: true,
                    }
                };
                if spilled {
                    if let Err(err) = replay_spilled_chunks(
                        &mut reader,
                        last_commit_off,
                        file_salt,
                        commit,
                        apply_mode,
                        pos,
                        &wal.name,
                        max_item_bytes,
                        max_threads,
                        map,
                        &mut arena,
                        &mut wave,
                    ) {
                        return Err(attach_recoverable_lsn(
                            err,
                            commit.lsn,
                            oldest_recoverable_lsn,
                        ));
                    }
                } else {
                    // On the final WAL under torn-tail recovery, verify this commit's
                    // chunk payload CRCs (while mode is still VerifyCrcOnly) before
                    // accepting it: an un-fsynced `writev` can land a later sector
                    // containing `Commit(lsn)` while an earlier sector of the same
                    // commit's `DataChunk` payload stayed zeroed on power loss. Mark
                    // verified chunks so `process_wave` skips hashing them again.
                    if can_tolerate_tail && pending_start_chunk < wave.len() {
                        match verify_recovery_wave(
                            &arena,
                            &wave[pending_start_chunk..],
                            max_item_bytes,
                            max_threads,
                            &wal.name,
                        ) {
                            Ok(()) => {
                                for c in &mut wave[pending_start_chunk..] {
                                    c.crc_verified = true;
                                }
                            }
                            Err(err) => {
                                if matches!(err, Error::Corruption { .. }) {
                                    expected_file_lsn = commit.lsn;
                                    uncommitted = true;
                                    tail_reason = Some(TornTailReason::DataChunkPayloadCrcMismatch);
                                    break;
                                }
                                return Err(fail_wal(
                                    err,
                                    &arena,
                                    &wave[..pending_start_chunk],
                                    commit.lsn,
                                ));
                            }
                        }
                    }
                    for c in &mut wave[pending_start_chunk..] {
                        c.mode = apply_mode;
                        c.commit_lsn = commit.lsn;
                    }
                    pending_start_chunk = wave.len();
                    if arena.len() >= PARALLEL_WAVE_BYTES || wave.len() >= PARALLEL_WAVE_MAX_CHUNKS
                    {
                        if let Err(err) = process_wave(
                            map,
                            &arena,
                            &wave,
                            false,
                            max_item_bytes,
                            max_threads,
                            &wal.name,
                        ) {
                            return Err(fail_wal(err, &arena, &wave, expected_file_lsn));
                        }
                        arena.clear();
                        wave.clear();
                        pending_start_chunk = 0;
                    }
                }

                pending = ChunkSummary::default();
                pending_bytes = 0;
                spilled = false;
                *cur_lsn = commit.lsn + 1;
                applied_commits = true;
                uncommitted = false;
                tail_reason = None;
                last_commit_off = pos;
            }
        }
    }

    if uncommitted && !is_last_file {
        return Err(fail_wal(
            Error::corruption(format!(
                "uncommitted trailing records in non-last WAL file {}",
                wal.name
            )),
            &arena,
            &wave[..pending_start_chunk],
            expected_file_lsn,
        ));
    }

    // A deletion can shift a later commit into an earlier chunk's declared
    // payload. Scan the entire candidate tail, including bytes already read,
    // before accepting even an apparent clean EOF truncation.
    if uncommitted
        && contains_valid_commit_after(
            &mut reader,
            last_commit_off,
            expected_file_lsn.saturating_add(1),
            file_salt,
        )?
    {
        return Err(fail_wal(
            Error::corruption(format!(
                "WAL {} has a valid later commit in the tail starting at offset {last_commit_off} \
                 (expected LSN {expected_file_lsn}, {})",
                wal.name,
                tail_reason.unwrap_or(TornTailReason::UncommittedDataChunk)
            )),
            &arena,
            &wave[..pending_start_chunk],
            expected_file_lsn,
        ));
    }

    // Drop uncommitted tail chunks when tolerating a torn tail on open() so zero/stale
    // payload pages from an unsynced write-ahead chunk do not fail recovery.
    if uncommitted && tolerate_corrupt_tail {
        wave.truncate(pending_start_chunk);
    }

    if !wave.is_empty()
        && let Err(err) = process_wave(
            map,
            &arena,
            &wave,
            false,
            max_item_bytes,
            max_threads,
            &wal.name,
        )
    {
        return Err(fail_wal(err, &arena, &wave, expected_file_lsn));
    }

    let (torn_tail_bytes, torn_tail_reason, deferred_action) = if uncommitted {
        let truncated = wal.bytes.saturating_sub(last_commit_off);
        let reason = tail_reason.unwrap_or(TornTailReason::UncommittedDataChunk);
        let deferred = (is_last_file && truncate_tail).then(|| DeferredFinalWalAction::Truncate {
            file: reader.into_inner(),
            new_len: last_commit_off,
            truncated,
            wal_name: wal.name.clone(),
            recovered_lsn: *cur_lsn,
            reason,
        });
        (truncated, (truncated > 0).then_some(reason), deferred)
    } else {
        let deferred =
            if is_last_file && truncate_tail && (applied_commits || covered_prefix_off > 0) {
                // Ensure any complete commit accepted at clean EOF (e.g. crash after write
                // before fdatasync) or any prior unsynced best-effort truncation (even when
                // all surviving commits in this file are snapshot-covered) is durable before
                // a new WAL file is started.
                Some(DeferredFinalWalAction::SyncCleanEof {
                    file: reader.into_inner(),
                })
            } else {
                None
            };
        (0, None, deferred)
    };

    // Subtract already-covered prefix (commits < snap_end_lsn in a straddling WAL) from this
    // file's committed byte length so reopen matches in-process uncovered WAL tracking.
    // An empty trailing WAL file (`wal.begin_lsn == *cur_lsn`, no commits) is overwritten by
    // `WalWriter::start`, whose 32-byte FileHeader is accounted for once in `wal_bytes_at_open`.
    let file_uncovered_bytes =
        if !applied_commits && covered_prefix_off == 0 && wal.begin_lsn == *cur_lsn {
            0
        } else {
            last_commit_off.saturating_sub(covered_prefix_off)
        };
    Ok(WalLoadResult {
        end_lsn: expected_file_lsn,
        uncovered_bytes: file_uncovered_bytes,
        torn_tail_bytes,
        torn_tail_reason,
        deferred_action,
    })
}

/// Returns `true` if any valid salted `Commit` frame with `lsn >= min_lsn` appears at or after
/// `scan_off` in `reader`. Used before accepting any uncommitted or torn final WAL tail to
/// distinguish an interrupted tail from interior corruption preceding a later committed epoch.
fn contains_valid_commit_after<R: Read + Seek>(
    reader: &mut R,
    scan_off: u64,
    min_lsn: u64,
    file_salt: u64,
) -> Result<bool> {
    const COMMIT_FRAME_LEN: usize = FRAME_HEADER_SIZE + COMMIT_PAYLOAD_SIZE;
    const CHUNK: usize = 64 * 1024;
    reader.seek(SeekFrom::Start(scan_off))?;

    let mut buf = vec![0u8; CHUNK + COMMIT_FRAME_LEN];
    let mut valid = 0usize;
    loop {
        #[cfg(test)]
        crate::os::fault::check_read()?;
        let n = loop {
            match reader.read(&mut buf[valid..valid + CHUNK]) {
                Ok(n) => break n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(Error::Io(e)),
            }
        };
        if n == 0 {
            return Ok(false);
        }
        let end = valid + n;
        if end >= COMMIT_FRAME_LEN {
            let limit = end - COMMIT_FRAME_LEN + 1;
            let mut i = 0;
            while i < limit {
                if buf[i] == FrameKind::Commit as u8
                    && buf[i + 1] == 0
                    && buf[i + 2] == 0
                    && buf[i + 3] == 0
                    && u32::from_le_bytes(buf[i + 4..i + 8].try_into().unwrap())
                        == COMMIT_PAYLOAD_SIZE as u32
                {
                    let raw_hdr: [u8; FRAME_HEADER_SIZE] =
                        buf[i..i + FRAME_HEADER_SIZE].try_into().unwrap();
                    if let Ok(hdr) = FrameHeader::decode(&raw_hdr, file_salt) {
                        let raw_commit: [u8; COMMIT_PAYLOAD_SIZE] = buf
                            [i + FRAME_HEADER_SIZE..i + COMMIT_FRAME_LEN]
                            .try_into()
                            .unwrap();
                        if commit_payload_crc(&raw_commit, file_salt) == hdr.payload_crc {
                            let commit = CommitPayload::decode(&raw_commit);
                            if commit.lsn >= min_lsn {
                                return Ok(true);
                            }
                        }
                    }
                }
                i += 1;
            }
            let keep = COMMIT_FRAME_LEN - 1;
            buf.copy_within(end - keep..end, 0);
            valid = keep;
        } else {
            valid = end;
        }
    }
}

/// Remove any leftover temporary snapshot files (`__*.snap.tmp`) from an interrupted
/// prior snapshot on read-write open.
pub(crate) fn cleanup_stale_temp_files(dir: &Path, full_fsync: bool) -> Result<usize> {
    let mut removed = 0usize;
    #[cfg(test)]
    crate::os::fault::check_read_dir()?;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str.starts_with("__") && name_str.ends_with(".snap.tmp") {
            match remove_file(&entry.path()) {
                Ok(()) => removed += 1,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(Error::Io(e)),
            }
        }
    }
    if removed > 0 {
        sync_dir(dir, full_fsync)?;
    }
    Ok(removed)
}

/// Durably discard every commit at or after `target_lsn` from `dir` (for `open_truncate`).
///
/// Call after `recover` has loaded the newest snapshot at or below the target.
/// Validate the remaining retained history before deleting or truncating files.
pub(crate) fn discard_from(
    dir: &Path,
    target_lsn: u64,
    loaded_snapshot_lsn: Option<u64>,
    cfg: &crate::Config,
) -> Result<u64> {
    let full_fsync = cfg.full_fsync;
    let (snaps, wals) = list_db_files(dir)?;

    // Phase 1 (read-only): compute and validate truncation points and full WAL continuity
    // `< target_lsn` before deleting anything.
    // When rolling back to LSN 0 and `0.log` already exists, truncate `0.log` in-place to 0
    // bytes instead of unlinking and recreating it (`load_wal_file` recovers a 0-byte `0.log`
    // to LSN 0, and `WalWriter::start` rewrites the 32-byte header right after), so a crash
    // mid-`open_truncate(0)` never leaves an empty `db/` directory.
    let mut kept_wals: Vec<(std::path::PathBuf, u64, bool)> = Vec::new();
    let mut prev_wal_end_lsn: Option<u64> = None;
    for wal in &wals {
        if wal.begin_lsn == 0 && target_lsn == 0 {
            kept_wals.push((dir.join(&wal.name), 0, wal.bytes > 0));
            continue;
        }
        if wal.begin_lsn >= target_lsn {
            continue;
        }
        if let Some(prev_end) = prev_wal_end_lsn {
            if wal.begin_lsn > prev_end {
                return Err(Error::corruption(format!(
                    "missing WAL coverage between LSN {prev_end} and {} during open_truncate",
                    wal.name
                )));
            }
            if wal.begin_lsn < prev_end {
                return Err(Error::corruption(format!(
                    "overlapping WAL coverage: previous WAL ended at LSN {prev_end}, \
                     but {} begins at {} during open_truncate",
                    wal.name, wal.begin_lsn
                )));
            }
        }
        let path = dir.join(&wal.name);
        let (keep_bytes, end_lsn) = bytes_below_lsn(&path, wal.begin_lsn, target_lsn)?;
        prev_wal_end_lsn = Some(end_lsn);
        kept_wals.push((path, keep_bytes, keep_bytes < wal.bytes));
    }
    if target_lsn > 0
        && let Some(last_end) = prev_wal_end_lsn
        && last_end != target_lsn
    {
        return Err(Error::corruption(format!(
            "retained WAL history ends at LSN {last_end}, leaving a gap below \
             rollback target LSN {target_lsn}"
        )));
    }

    // Without a WAL below the target, only an exact snapshot can survive.
    let first_kept = wals
        .first()
        .map_or(target_lsn, |w| w.begin_lsn.min(target_lsn));
    let (surviving_snaps, obsolete_snaps): (Vec<_>, Vec<_>) = snaps
        .into_iter()
        .partition(|s| (first_kept..=target_lsn).contains(&s.end_lsn));

    // Recovery already checked the selected snapshot. Verify the others
    // without applying their records to the target map.
    for snap in &surviving_snaps {
        if loaded_snapshot_lsn != Some(snap.end_lsn) {
            load_snapshot_file(dir, snap, MAX_CHUNK_BYTES, cfg.recovery_threads, &mut None)?;
        }
    }

    // Flush any prior unsynced directory mutations (for example from an earlier interrupted
    // rollback or cleanup) before issuing new unlinks, so power loss cannot reorder a new
    // unlink ahead of an older unsynced unlink and create a middle WAL gap.
    sync_dir(dir, full_fsync)?;

    // Phase 2: delete snapshots ending past target_lsn (newest first), plus any stale older
    // snapshots not covered by a surviving WAL below `target_lsn` so unlinking WALs in Phase 3
    // cannot leave `{stale_snap, kept_snap}` with zero WALs across a crash window.
    for snap in obsolete_snaps.iter().rev() {
        remove_file(&dir.join(&snap.name))?;
        sync_dir(dir, full_fsync)?;
    }

    // Phase 3: delete WAL files starting at or after target_lsn (newest first), keeping `0.log`
    // when truncating to LSN 0 so it is truncated in-place in Phase 4 instead of unlinked.
    let mut surviving_wals = Vec::with_capacity(wals.len());
    for wal in wals.iter().rev() {
        if wal.begin_lsn >= target_lsn && !(target_lsn == 0 && wal.begin_lsn == 0) {
            remove_file(&dir.join(&wal.name))?;
            sync_dir(dir, full_fsync)?;
        } else {
            surviving_wals.push(wal.clone());
        }
    }
    surviving_wals.reverse();

    // Phase 4: truncate (if needed) and sync every kept WAL file so any commit recovered
    // before an earlier process's fdatasync is durable before new commits are accepted.
    for (path, keep_bytes, needs_truncate) in kept_wals {
        #[cfg(test)]
        crate::os::fault::check_open()?;
        let f = OpenOptions::new().read(true).write(true).open(&path)?;
        trace_file_opened(&path, &f);
        if needs_truncate {
            set_len(&f, keep_bytes)?;
        }
        sync_file(&f, full_fsync)?;
    }

    Ok(compute_oldest_recoverable_lsn(
        &surviving_snaps,
        &surviving_wals,
        None,
    ))
}

/// Scan and validate a retained WAL file up to `target_lsn`, returning `(keep_off, end_lsn)`.
///
/// Validates frame headers, payload CRCs, record encoding, commit contiguity, `chunk_count`,
/// and `chunks_crc` strictly for every commit `< target_lsn`, and stops immediately once
/// `commit.lsn + 1 == target_lsn` so torn or corrupt frames at or above `target_lsn` never
/// block rollback.
fn bytes_below_lsn(path: &Path, expected_begin_lsn: u64, target_lsn: u64) -> Result<(u64, u64)> {
    #[cfg(test)]
    crate::os::fault::check_open()?;
    let file = File::open(path)?;
    let mut reader = BufReader::with_capacity(256 * 1024, file);

    let mut fhdr_raw = [0u8; FILE_HEADER_SIZE];
    let got = read_exact_or_eof(&mut reader, &mut fhdr_raw)?;
    if got < FILE_HEADER_SIZE {
        if got >= 8 && fhdr_raw[0..6] == FILE_MAGIC_PREFIX {
            FileHeader::check_magic_and_version(fhdr_raw[0..8].try_into().unwrap())?;
        }
        return Err(Error::corruption(format!(
            "truncated WAL file header in {} during open_truncate",
            path.display()
        )));
    }
    let fhdr = FileHeader::decode(&fhdr_raw)?;
    if fhdr.kind != FileKind::Wal || fhdr.begin_lsn != expected_begin_lsn {
        return Err(Error::corruption(format!(
            "WAL header mismatch in {} during open_truncate",
            path.display()
        )));
    }
    let file_salt = fhdr.file_salt;

    let mut pos: u64 = FILE_HEADER_SIZE as u64;
    let mut keep_off: u64 = FILE_HEADER_SIZE as u64;
    let mut expected_file_lsn = expected_begin_lsn;
    let mut pending_chunk_count = 0u32;
    let mut pending_chunks_crc = 0u32;
    let mut payload = Vec::new();

    loop {
        let mut raw_hdr = [0u8; FRAME_HEADER_SIZE];
        let got = read_exact_or_eof(&mut reader, &mut raw_hdr)?;
        if got == 0 {
            if pending_chunk_count > 0 {
                return Err(Error::corruption(format!(
                    "uncommitted data chunks before EOF in {} during open_truncate",
                    path.display()
                )));
            }
            return Ok((keep_off, expected_file_lsn));
        }
        if got < FRAME_HEADER_SIZE {
            return Err(Error::corruption(format!(
                "truncated frame header in {} during open_truncate",
                path.display()
            )));
        }
        if raw_hdr.iter().all(|&b| b == 0) {
            return Err(Error::corruption(format!(
                "interior zero bytes in {} during open_truncate",
                path.display()
            )));
        }
        let frame_hdr = FrameHeader::decode(&raw_hdr, file_salt)?;
        payload.resize(frame_hdr.payload_len as usize, 0);
        let pgot = read_exact_or_eof(&mut reader, &mut payload)?;
        if pgot < payload.len() {
            return Err(Error::corruption(format!(
                "truncated frame payload in {} during open_truncate",
                path.display()
            )));
        }
        let crc_ok = match frame_hdr.kind {
            FrameKind::DataChunk => crc32c(&payload) == frame_hdr.payload_crc,
            FrameKind::Commit => {
                let raw_commit: [u8; COMMIT_PAYLOAD_SIZE] =
                    payload[..COMMIT_PAYLOAD_SIZE].try_into().unwrap();
                commit_payload_crc(&raw_commit, file_salt) == frame_hdr.payload_crc
            }
        };
        if !crc_ok {
            return Err(Error::corruption(format!(
                "CRC mismatch in {} during open_truncate scan",
                path.display()
            )));
        }
        pos += (FRAME_HEADER_SIZE + payload.len()) as u64;

        match frame_hdr.kind {
            FrameKind::DataChunk => {
                decode_chunk_records(&payload, MAX_CHUNK_BYTES, true, |_| Ok(()))?;
                pending_chunk_count = pending_chunk_count.checked_add(1).ok_or_else(|| {
                    Error::corruption(format!(
                        "chunk count overflow in {} during open_truncate",
                        path.display()
                    ))
                })?;
                pending_chunks_crc = crate::crc32c::crc32c_append(
                    pending_chunks_crc,
                    &frame_hdr.payload_crc.to_le_bytes(),
                );
            }
            FrameKind::Commit => {
                let raw_commit: [u8; COMMIT_PAYLOAD_SIZE] =
                    payload[..COMMIT_PAYLOAD_SIZE].try_into().unwrap();
                let commit = CommitPayload::decode(&raw_commit);
                if commit.lsn != expected_file_lsn {
                    return Err(Error::corruption(format!(
                        "non-contiguous commit LSN in {} during open_truncate: expected {}, saw {}",
                        path.display(),
                        expected_file_lsn,
                        commit.lsn
                    )));
                }
                if commit.chunk_count != pending_chunk_count {
                    return Err(Error::corruption(format!(
                        "commit LSN {} chunk count mismatch in {} during open_truncate: expected {}, saw {}",
                        commit.lsn,
                        path.display(),
                        commit.chunk_count,
                        pending_chunk_count
                    )));
                }
                if commit.chunks_crc != pending_chunks_crc {
                    return Err(Error::corruption(format!(
                        "commit LSN {} chunks_crc mismatch in {} during open_truncate",
                        commit.lsn,
                        path.display()
                    )));
                }
                pending_chunk_count = 0;
                pending_chunks_crc = 0;
                expected_file_lsn = expected_file_lsn
                    .checked_add(1)
                    .ok_or_else(|| Error::corruption("LSN overflow"))?;
                keep_off = pos;
                // Stop immediately after keeping `target_lsn - 1` so corrupt/torn frames
                // at or above `target_lsn` never block rollback.
                if expected_file_lsn == target_lsn {
                    return Ok((keep_off, expected_file_lsn));
                }
            }
        }
    }
}

/// Remove obsolete snapshots and WAL files that are no longer needed for recovery,
/// strictly bounded by `cleanup_upper_bound_lsn` (`min(durable_snapshot_end_lsn, min_retained_lsn)`).
///
/// Never deletes snapshots strictly above `cleanup_upper_bound_lsn` (preserving newer durable
/// snapshots for fast latest recovery) and keeps the newest snapshot `<= cleanup_upper_bound_lsn`
/// plus all WALs required to recover every LSN from that snapshot (or LSN 0 if none) onward.
#[cfg(test)]
pub(crate) fn cleanup(dir: &Path, cleanup_upper_bound_lsn: u64, full_fsync: bool) -> Result<usize> {
    cleanup_with_watermark(
        dir,
        cleanup_upper_bound_lsn,
        cleanup_upper_bound_lsn,
        full_fsync,
        None,
    )
}

/// After a failed `remove_file`, return `true` unless the directory entry is confirmed to
/// still exist on disk (so non-mutating errors such as `EACCES`/`ENOMEM` do not falsely
/// expire history, while disappeared or unreadable entries fail closed).
fn entry_gone_or_unreadable(path: &Path) -> bool {
    #[cfg(test)]
    if crate::os::fault::check_read_dir().is_err() {
        return true;
    }
    fs::symlink_metadata(path).is_err()
}

/// Remove obsolete snapshots and WAL files that are no longer needed for recovery,
/// strictly bounded by `cleanup_upper_bound_lsn` (`min(durable_snap_end, min_retained_lsn)`).
///
/// When `oldest_recoverable_lsn` is supplied, updates it via [`compute_oldest_recoverable_lsn`]
/// from the remaining sorted suffix immediately after every unlink (and fails closed if a
/// failed unlink leaves the entry missing or unreadable), without relying on a post-cleanup
/// `read_dir` that could fail.
pub(crate) fn cleanup_with_watermark(
    dir: &Path,
    durable_snap_end: u64,
    cleanup_upper_bound_lsn: u64,
    full_fsync: bool,
    oldest_recoverable_lsn: Option<&AtomicU64>,
) -> Result<usize> {
    let (snaps, wals) = list_db_files(dir)?;
    let mut snap_start = 0usize;
    let mut wal_start = 0usize;
    let refresh_wm = |snap_start: usize, wal_start: usize| {
        if let Some(wm) = oldest_recoverable_lsn {
            let oldest = compute_oldest_recoverable_lsn(
                &snaps[snap_start..],
                &wals[wal_start..],
                Some(durable_snap_end),
            );
            wm.store(oldest, Ordering::Relaxed);
        }
    };
    refresh_wm(snap_start, wal_start);

    let mut removed = 0usize;

    // `snaps` is sorted ascending by `end_lsn`, so snapshots `<= cleanup_upper_bound_lsn`
    // form a contiguous prefix `snaps[..durable_snap_count]`.
    let durable_snap_count = snaps.partition_point(|s| s.end_lsn <= cleanup_upper_bound_lsn);
    let retained_snap_end = if durable_snap_count > 0 {
        snaps[durable_snap_count - 1].end_lsn
    } else {
        0
    };

    // Phase 1: durably delete older snapshots strictly below `retained_snap_end` BEFORE
    // touching any WAL file, so an unlink failure or crash cannot delete WALs while an
    // obsolete snapshot survives.
    let mut snaps_removed = 0usize;
    if durable_snap_count > 1 {
        for snap in &snaps[..durable_snap_count - 1] {
            let path = dir.join(&snap.name);
            match remove_file(&path) {
                Ok(()) => {
                    snap_start += 1;
                    refresh_wm(snap_start, wal_start);
                    snaps_removed += 1;
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    snap_start += 1;
                    refresh_wm(snap_start, wal_start);
                }
                Err(e) => {
                    if entry_gone_or_unreadable(&path) {
                        snap_start += 1;
                        refresh_wm(snap_start, wal_start);
                    }
                    return Err(Error::Io(e));
                }
            }
        }
        if snaps_removed > 0 {
            sync_dir(dir, full_fsync)?;
        }
    }
    removed += snaps_removed;

    // Phase 2: delete superseded WAL files strictly oldest-first, syncing the directory
    // after each unlink so power loss can never persist a later WAL unlink (e.g. `1.log`)
    // without an earlier one (`0.log`) and create a middle gap in retained WAL history.
    let mut wals_removed = 0usize;
    if wals.len() > 1 {
        let mut keep_from = 0usize;
        while keep_from + 1 < wals.len() && wals[keep_from + 1].begin_lsn <= retained_snap_end {
            keep_from += 1;
        }
        for wal in &wals[..keep_from] {
            let path = dir.join(&wal.name);
            match remove_file(&path) {
                Ok(()) => {
                    wal_start += 1;
                    refresh_wm(snap_start, wal_start);
                    wals_removed += 1;
                    sync_dir(dir, full_fsync)?;
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    wal_start += 1;
                    refresh_wm(snap_start, wal_start);
                }
                Err(e) => {
                    if entry_gone_or_unreadable(&path) {
                        wal_start += 1;
                        refresh_wm(snap_start, wal_start);
                    }
                    return Err(Error::Io(e));
                }
            }
        }
    }
    removed += wals_removed;

    Ok(removed)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::os::fault::io_test_lock;
    use crate::{Config, Database};

    fn fresh_dir(name: &str) -> PathBuf {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "ramdb-recovery-fuzz-{name}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn spilled_replay_rechecks_headers_payloads_and_commit_crc() {
        use crate::format::{
            COMMIT_PAYLOAD_SIZE, FILE_HEADER_SIZE, FRAME_HEADER_SIZE, FileHeader, FrameHeader,
        };
        use crate::sync_point::{self, SyncPoint};
        use std::os::unix::fs::FileExt;

        let _io = io_test_lock();
        let dir = fresh_dir("spilled_replay");
        let cfg = Config {
            lock_shards: 4,
            write_heads: 1,
            wal_write_ahead_bytes: 1,
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg.clone()).unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        // Overflow the chunk limit well below the byte limit. Overwrite the same
        // keys across the wave boundary, then resume at a third commit.
        let n = super::PARALLEL_WAVE_MAX_CHUNKS as u32 + 17;
        for i in 0..n {
            db.put(&[i as u8], &i.to_le_bytes()).unwrap();
        }
        assert_eq!(db.sync().unwrap(), 2);
        db.put(b"after", b"done").unwrap();
        assert_eq!(db.sync().unwrap(), 3);
        drop(db);

        let db = Database::open_at_lsn(&dir, 3, cfg.clone()).unwrap();
        for i in n - 256..n {
            assert_eq!(db.get(&[i as u8]).unwrap(), i.to_le_bytes());
        }
        assert_eq!(db.get(b"after").unwrap(), b"done");
        drop(db);

        let path = dir.join("0.log");
        let wal = fs::read(&path).unwrap();
        let salt = FileHeader::decode(wal[..FILE_HEADER_SIZE].try_into().unwrap())
            .unwrap()
            .file_salt;
        let start = FILE_HEADER_SIZE + FRAME_HEADER_SIZE + COMMIT_PAYLOAD_SIZE;
        let payload = start + FRAME_HEADER_SIZE;
        let mut hdr = FrameHeader::decode(wal[start..payload].try_into().unwrap(), salt).unwrap();
        let original = &wal[start..payload + hdr.payload_len as usize];
        let file = fs::OpenOptions::new().write(true).open(path).unwrap();
        let check = |replacement: &[u8]| {
            std::thread::scope(|scope| {
                let gate = sync_point::arm(SyncPoint::BeforeSpilledReplay);
                let abort = gate.abort_guard();
                let dir = &dir;
                let worker = scope.spawn(move || {
                    let _abort = abort;
                    Database::verify(dir)
                });
                assert!(gate.wait_arrived());
                file.write_all_at(replacement, start as u64).unwrap();
                gate.release();
                assert!(matches!(
                    worker.join().unwrap(),
                    Err(crate::Error::Corruption { .. })
                ));
                file.write_all_at(original, start as u64).unwrap();
            });
        };

        let mut changed = original.to_vec();
        changed[0] ^= 1;
        check(&changed);
        changed[0] ^= 1;
        *changed.last_mut().unwrap() ^= 1;
        check(&changed);
        // A locally valid replacement must still match the first pass's Commit.
        hdr.payload_crc = crate::crc32c::crc32c(&changed[FRAME_HEADER_SIZE..]);
        changed[..FRAME_HEADER_SIZE].copy_from_slice(&hdr.encode(salt));
        check(&changed);
        fs::remove_dir_all(dir).unwrap();
    }

    fn next_u64(s: &mut u64) -> u64 {
        *s = s.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = *s;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    #[test]
    fn fuzz_wal_and_snapshot_mutations_never_panic_or_corrupt_state() {
        let _lock = io_test_lock();
        let seed_dir = fresh_dir("seed");
        let cfg = Config {
            lock_shards: 16,
            write_heads: 4,
            wal_write_ahead_bytes: 0,
            wal_file_threshold: 512,
            min_retained_lsn: Some(0),
            full_fsync: false,
            ..Config::default()
        };

        // Build a known multi-epoch history: LSN 1, LSN 2 (+ snapshot), LSN 3, LSN 4.
        let mut expected_by_lsn: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = Vec::new();
        expected_by_lsn.push(BTreeMap::new()); // LSN 0
        {
            let mut db = Database::open(&seed_dir, cfg.clone()).unwrap();
            let mut state = BTreeMap::new();
            for epoch_idx in 1u64..=4 {
                let epoch = db.begin_epoch();
                let mut w = epoch.writer();
                for k in 0u64..12 {
                    let key = format!("k{k:02}").into_bytes();
                    let val = format!("v-{epoch_idx}-{k}").into_bytes();
                    w.put(&key, &val).unwrap();
                    state.insert(key, val);
                }
                if epoch_idx >= 3 {
                    let rem = format!("k{:02}", epoch_idx).into_bytes();
                    w.remove(&rem).unwrap();
                    state.remove(&rem);
                }
                if epoch_idx == 2 {
                    let (lsn, snap) = epoch.sync_and_snapshot().unwrap();
                    assert_eq!(lsn, epoch_idx);
                    snap.wait().unwrap();
                } else {
                    assert_eq!(epoch.sync().unwrap(), epoch_idx);
                }
                expected_by_lsn.push(state.clone());
            }
        }

        // Capture all on-disk files from the valid seed directory.
        let mut seed_files: Vec<(String, Vec<u8>)> = fs::read_dir(&seed_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                if name == "LOCK" {
                    return None;
                }
                let data = fs::read(e.path()).ok()?;
                Some((name, data))
            })
            .collect();
        seed_files.sort_by(|a, b| a.0.cmp(&b.0));
        assert!(seed_files.len() >= 2);
        let _ = fs::remove_dir_all(&seed_dir);

        let work_dir = fresh_dir("mut");
        let mut rng: u64 = 0xD15C_C044_0971_0001;
        let mut open_ok = 0usize;
        let mut open_err = 0usize;

        for _ in 0..240 {
            let _ = fs::remove_dir_all(&work_dir);
            fs::create_dir_all(&work_dir).unwrap();

            let target = (next_u64(&mut rng) as usize) % seed_files.len();
            for (idx, (name, bytes)) in seed_files.iter().enumerate() {
                let mut data = bytes.clone();
                if idx == target {
                    match next_u64(&mut rng) % 6 {
                        0 => {
                            // Single random bit flip.
                            if !data.is_empty() {
                                let pos = (next_u64(&mut rng) as usize) % data.len();
                                data[pos] ^= 1u8 << ((next_u64(&mut rng) as usize) % 8);
                            }
                        }
                        1 => {
                            // Truncate at random offset.
                            if !data.is_empty() {
                                let cut = (next_u64(&mut rng) as usize) % data.len();
                                data.truncate(cut);
                            }
                        }
                        2 => {
                            // Zero-fill a random range.
                            if !data.is_empty() {
                                let start = (next_u64(&mut rng) as usize) % data.len();
                                let span = 1 + ((next_u64(&mut rng) as usize) % 64);
                                let end = (start + span).min(data.len());
                                data[start..end].fill(0);
                            }
                        }
                        3 => {
                            // Append random trailing garbage.
                            let extra = 1 + ((next_u64(&mut rng) as usize) % 48);
                            for _ in 0..extra {
                                data.push(next_u64(&mut rng) as u8);
                            }
                        }
                        4 => {
                            // Corrupt a u32 length-like field with u32::MAX.
                            if data.len() >= 4 {
                                let pos = (next_u64(&mut rng) as usize) % (data.len() - 3);
                                data[pos..pos + 4].copy_from_slice(&u32::MAX.to_le_bytes());
                            }
                        }
                        _ => {
                            // Multi-byte overwrite.
                            if !data.is_empty() {
                                for _ in 0..4 {
                                    let pos = (next_u64(&mut rng) as usize) % data.len();
                                    data[pos] = next_u64(&mut rng) as u8;
                                }
                            }
                        }
                    }
                }
                fs::write(work_dir.join(name), &data).unwrap();
            }

            // Neither verify nor open may ever panic on arbitrary mutated files.
            let _ = Database::verify(&work_dir);
            match Database::open(&work_dir, cfg.clone()) {
                Ok(db) => {
                    open_ok += 1;
                    let lsn = db.stats().current_lsn as usize;
                    assert!(
                        lsn < expected_by_lsn.len(),
                        "recovered impossible LSN {lsn}"
                    );
                    let mut actual = BTreeMap::new();
                    db.for_each(|k, v| {
                        actual.insert(k.to_vec(), v.to_vec());
                    });
                    assert_eq!(
                        actual, expected_by_lsn[lsn],
                        "recovered state diverged from exact committed prefix at LSN {lsn}"
                    );
                }
                Err(_) => {
                    open_err += 1;
                }
            }
        }
        let _ = fs::remove_dir_all(&work_dir);
        assert!(open_ok > 0 && open_err > 0);
    }

    #[test]
    fn cleanup_snapshot_unlink_and_sync_dir_failures_preserve_wals() {
        use crate::Error;
        use crate::os::fault::{FaultGuard, FaultSpec};

        let guard = FaultGuard::install(FaultSpec::ShortWrite {
            max_bytes_per_call: usize::MAX,
        });
        guard.set(None);

        let dir = fresh_dir("cleanup-unlink-fault");
        let cfg = Config {
            lock_shards: 16,
            write_heads: 4,
            wal_write_ahead_bytes: 0,
            wal_file_threshold: 64,
            min_retained_lsn: Some(0),
            full_fsync: false,
            ..Config::default()
        };

        let s1_lsn;
        let s2_lsn;
        {
            let mut db = Database::open(&dir, cfg.clone()).unwrap();
            db.put(b"k1", &[b'a'; 64]).unwrap();
            let (lsn1, snap1) = db.sync_and_snapshot().unwrap();
            s1_lsn = lsn1;
            snap1.wait().unwrap();

            db.put(b"k2", &[b'b'; 64]).unwrap();
            assert_eq!(db.sync().unwrap(), 2);

            db.put(b"k3", &[b'c'; 64]).unwrap();
            let (lsn3, snap2) = db.sync_and_snapshot().unwrap();
            s2_lsn = lsn3;
            snap2.wait().unwrap();

            db.put(b"k4", &[b'd'; 64]).unwrap();
            assert_eq!(db.sync().unwrap(), 4);
        }

        let (snaps_before, wals_before) = super::list_db_files(&dir).unwrap();
        assert_eq!(snaps_before.len(), 2);
        assert_eq!(snaps_before[0].end_lsn, s1_lsn);
        assert_eq!(snaps_before[1].end_lsn, s2_lsn);
        assert!(
            wals_before.len() >= 3,
            "expected >= 3 WAL files, got {}",
            wals_before.len()
        );
        let wal_names_before: Vec<String> = wals_before.iter().map(|w| w.name.clone()).collect();

        // 1. Snapshot unlink failure (EACCES) must abort cleanup before touching any WAL.
        guard.set(Some(FaultSpec::FailRemoveFile {
            skip: 0,
            raw_os_error: libc::EACCES,
        }));
        let err = super::cleanup(&dir, s2_lsn, false).unwrap_err();
        guard.set(None);
        match err {
            Error::Io(io_err) => assert_eq!(io_err.raw_os_error(), Some(libc::EACCES)),
            other => panic!("expected EACCES Io error, got {other:?}"),
        }
        let (snaps_after_err, wals_after_err) = super::list_db_files(&dir).unwrap();
        assert_eq!(snaps_after_err.len(), 2);
        assert_eq!(
            wals_after_err
                .iter()
                .map(|w| w.name.clone())
                .collect::<Vec<_>>(),
            wal_names_before,
            "snapshot unlink failure must not delete any WAL file"
        );

        // 2. sync_dir failure after snapshot unlink must also abort before deleting any WAL.
        guard.set(Some(FaultSpec::FailSyncDir {
            skip: 0,
            raw_os_error: libc::EIO,
        }));
        let err = super::cleanup(&dir, s2_lsn, false).unwrap_err();
        guard.set(None);
        match err {
            Error::Io(io_err) => assert_eq!(io_err.raw_os_error(), Some(libc::EIO)),
            other => panic!("expected EIO Io error, got {other:?}"),
        }
        let (snaps_after_sync_err, wals_after_sync_err) = super::list_db_files(&dir).unwrap();
        assert_eq!(snaps_after_sync_err.len(), 1);
        assert_eq!(snaps_after_sync_err[0].end_lsn, s2_lsn);
        assert_eq!(
            wals_after_sync_err
                .iter()
                .map(|w| w.name.clone())
                .collect::<Vec<_>>(),
            wal_names_before,
            "sync_dir failure after snapshot unlink must not delete any WAL file"
        );

        // 3. Subsequent clean cleanup removes superseded WALs and leaves a verifiable DB.
        let removed = super::cleanup(&dir, s2_lsn, false).unwrap();
        assert!(removed >= 1, "expected superseded WALs to be removed");
        assert_eq!(Database::verify(&dir).unwrap(), 4);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cleanup_phase2_wal_unlink_and_sync_dir_failures_keep_wals_contiguous() {
        use crate::Error;
        use crate::os::fault::{FaultGuard, FaultSpec};

        let guard = FaultGuard::install(FaultSpec::ShortWrite {
            max_bytes_per_call: usize::MAX,
        });
        guard.set(None);

        let dir = fresh_dir("cleanup-phase2-fault");
        let cfg = Config {
            lock_shards: 16,
            write_heads: 4,
            wal_write_ahead_bytes: 0,
            wal_file_threshold: 64,
            min_retained_lsn: Some(0),
            full_fsync: false,
            ..Config::default()
        };

        let snap_end;
        let latest_lsn = 6u64;
        {
            let mut db = Database::open(&dir, cfg.clone()).unwrap();
            for i in 1u64..=latest_lsn {
                db.put(format!("k{i}").as_bytes(), &[i as u8; 64]).unwrap();
                if i == 5 {
                    let (lsn, snap) = db.sync_and_snapshot().unwrap();
                    assert_eq!(lsn, 5);
                    snap.wait().unwrap();
                } else {
                    assert_eq!(db.sync().unwrap(), i);
                }
            }
            snap_end = 5;
        }

        let (snaps_before, wals_before) = super::list_db_files(&dir).unwrap();
        assert_eq!(snaps_before.len(), 1);
        assert_eq!(snaps_before[0].end_lsn, snap_end);
        let superseded_before = wals_before
            .iter()
            .filter(|w| w.begin_lsn < snap_end)
            .count();
        assert!(
            superseded_before >= 4,
            "expected >= 4 superseded WALs, got {superseded_before}"
        );
        let wal_names_before: Vec<String> = wals_before.iter().map(|w| w.name.clone()).collect();

        // 1. FailRemoveFile(skip=1): first WAL unlink + sync_dir succeed; second WAL unlink fails.
        guard.set(Some(FaultSpec::FailRemoveFile {
            skip: 1,
            raw_os_error: libc::EACCES,
        }));
        let err = super::cleanup(&dir, snap_end, false).unwrap_err();
        guard.set(None);
        match err {
            Error::Io(io_err) => assert_eq!(io_err.raw_os_error(), Some(libc::EACCES)),
            other => panic!("expected EACCES Io error, got {other:?}"),
        }

        let (_, wals_after_unlink_err) = super::list_db_files(&dir).unwrap();
        assert_eq!(
            wals_after_unlink_err
                .iter()
                .map(|w| w.name.clone())
                .collect::<Vec<_>>(),
            wal_names_before[1..],
            "remaining WALs must be an exact contiguous suffix after Phase 2 unlink error"
        );
        assert_eq!(Database::verify(&dir).unwrap(), latest_lsn);
        {
            let db = Database::open(&dir, cfg.clone()).unwrap();
            assert_eq!(db.stats().current_lsn, latest_lsn);
            assert_eq!(db.stats().oldest_recoverable_lsn, snap_end);
        }

        // Capture current WAL list before Part 2 (reopen ensures `{latest_lsn}.log` exists).
        let (_, wals_mid) = super::list_db_files(&dir).unwrap();
        let wal_names_mid: Vec<String> = wals_mid.iter().map(|w| w.name.clone()).collect();
        let superseded_mid = wals_mid.iter().filter(|w| w.begin_lsn < snap_end).count();
        assert!(
            superseded_mid >= 3,
            "expected >= 3 superseded WALs left for Part 2, got {superseded_mid}"
        );

        // 2. FailSyncDir(skip=1): first WAL unlink + sync_dir succeed; second WAL's sync_dir fails.
        guard.set(Some(FaultSpec::FailSyncDir {
            skip: 1,
            raw_os_error: libc::EIO,
        }));
        let err = super::cleanup(&dir, snap_end, false).unwrap_err();
        guard.set(None);
        match err {
            Error::Io(io_err) => assert_eq!(io_err.raw_os_error(), Some(libc::EIO)),
            other => panic!("expected EIO Io error, got {other:?}"),
        }

        let (_, wals_after_sync_err) = super::list_db_files(&dir).unwrap();
        assert_eq!(
            wals_after_sync_err
                .iter()
                .map(|w| w.name.clone())
                .collect::<Vec<_>>(),
            wal_names_mid[2..],
            "remaining WALs must stay a contiguous suffix after Phase 2 sync_dir error"
        );
        assert_eq!(Database::verify(&dir).unwrap(), latest_lsn);
        {
            let db = Database::open(&dir, cfg.clone()).unwrap();
            assert_eq!(db.stats().current_lsn, latest_lsn);
            assert_eq!(db.stats().oldest_recoverable_lsn, snap_end);
        }

        // 3. Clean cleanup removes the rest of the superseded WALs and verifies cleanly.
        let removed = super::cleanup(&dir, snap_end, false).unwrap();
        assert!(removed >= 1, "expected remaining superseded WALs removed");
        let (_, wals_final) = super::list_db_files(&dir).unwrap();
        assert!(
            wals_final.first().unwrap().begin_lsn == snap_end,
            "expected first retained WAL at {snap_end}, got {}",
            wals_final.first().unwrap().begin_lsn
        );
        assert_eq!(Database::verify(&dir).unwrap(), latest_lsn);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_open_gap_below_snapshot_does_not_truncate_or_sync_final_wal() {
        use std::io::Write;

        use crate::Error;
        use crate::os::trace::{TraceEvent, TraceGuard};

        for with_torn_tail in [false, true] {
            let dir = fresh_dir(if with_torn_tail {
                "gap-below-snap-torn"
            } else {
                "gap-below-snap-clean"
            });
            let cfg = Config {
                lock_shards: 16,
                write_heads: 2,
                wal_file_threshold: 256,
                wal_write_ahead_bytes: 0,
                full_fsync: false,
                min_retained_lsn: Some(0),
                ..Config::default()
            };
            let final_wal_path = dir.join("1.log");
            let wal_bytes_before = {
                let _lock = io_test_lock();
                {
                    let mut db = Database::open(&dir, cfg.clone()).unwrap();
                    for i in 0..3u64 {
                        db.put(format!("k{i}").as_bytes(), &[i as u8; 512]).unwrap();
                        if i == 2 {
                            let (_, h) = db.sync_and_snapshot().unwrap();
                            h.wait().unwrap();
                        } else {
                            db.sync().unwrap();
                        }
                    }
                }
                // Directory has 3.snap and WALs 0.log, 1.log, 2.log, 3.log. Remove WALs >= 2 so
                // the remaining final WAL (`1.log`, ending at LSN 2) leaves a gap below `3.snap`.
                let (_, wals) = super::list_db_files(&dir).unwrap();
                for w in &wals {
                    if w.begin_lsn >= 2 {
                        fs::remove_file(dir.join(&w.name)).unwrap();
                    }
                }
                if with_torn_tail {
                    // A short (< FRAME_HEADER_SIZE) trailing fragment sets `uncommitted = true`
                    // inside `load_wal_file` before the post-loop gap check runs.
                    let mut f = fs::OpenOptions::new()
                        .append(true)
                        .open(&final_wal_path)
                        .unwrap();
                    f.write_all(&[0xAAu8; 5]).unwrap();
                }
                fs::read(&final_wal_path).unwrap()
            };

            let trace = TraceGuard::start(&dir);
            let err = match Database::open(&dir, cfg) {
                Ok(_) => panic!("expected gap below snapshot error"),
                Err(e) => e,
            };
            let events = trace.finish();

            assert!(
                matches!(err, Error::Corruption { ref message, .. } if message.contains("gap below snapshot")),
                "expected gap-below-snapshot Corruption, got {err:?}"
            );
            assert_eq!(
                fs::read(&final_wal_path).unwrap(),
                wal_bytes_before,
                "failed open must not mutate final WAL (with_torn_tail={with_torn_tail})"
            );
            assert!(
                !events.iter().any(|e| matches!(
                    e,
                    TraceEvent::Truncate { .. } | TraceEvent::SyncFile { .. }
                )),
                "failed open must not truncate or sync final WAL; saw events: {events:?}"
            );

            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn damaged_epoch_before_valid_later_commit_returns_corruption() {
        use crate::Error;
        use crate::format::{
            COMMIT_PAYLOAD_SIZE, FILE_HEADER_SIZE, FRAME_HEADER_SIZE, FileHeader, FrameHeader,
            FrameKind,
        };

        let _lock = io_test_lock();
        let cfg = Config {
            lock_shards: 16,
            write_heads: 1,
            wal_file_threshold: u64::MAX,
            wal_write_ahead_bytes: 0,
            full_fsync: false,
            ..Config::default()
        };

        // Helper: locate byte ranges of every frame in `0.log`.
        let parse_frames = |bytes: &[u8]| -> Vec<(FrameKind, usize, usize)> {
            let fhdr = FileHeader::decode(bytes[..FILE_HEADER_SIZE].try_into().unwrap()).unwrap();
            let mut frames = Vec::new();
            let mut off = FILE_HEADER_SIZE;
            while off < bytes.len() {
                let hdr = FrameHeader::decode(
                    bytes[off..off + FRAME_HEADER_SIZE].try_into().unwrap(),
                    fhdr.file_salt,
                )
                .unwrap();
                let end = off + FRAME_HEADER_SIZE + hdr.payload_len as usize;
                frames.push((hdr.kind, off, end));
                off = end;
            }
            frames
        };

        for drop_chunk2 in [false, true] {
            let dir = fresh_dir(if drop_chunk2 {
                "later-commit-chunks-crc"
            } else {
                "later-commit-chunk-count"
            });
            {
                let mut db = Database::open(&dir, cfg.clone()).unwrap();
                for lsn in 0..3u64 {
                    db.put(
                        format!("k{lsn}").as_bytes(),
                        format!("val-{lsn}").as_bytes(),
                    )
                    .unwrap();
                    assert_eq!(db.sync().unwrap(), lsn + 1);
                }
            }

            let wal_path = dir.join("0.log");
            let raw = fs::read(&wal_path).unwrap();
            let frames = parse_frames(&raw);
            // Expected layout: [Chunk0, Commit0, Chunk1, Commit1, Chunk2, Commit2]
            assert_eq!(frames.len(), 6);
            assert_eq!(frames[3].0, FrameKind::Commit);
            assert_eq!(
                frames[3].2 - frames[3].1,
                FRAME_HEADER_SIZE + COMMIT_PAYLOAD_SIZE
            );
            assert_eq!(frames[5].0, FrameKind::Commit);

            // Excise Commit1 (and optionally Chunk2) so a valid salted Commit(2) arrives while
            // recovery expects LSN 1, triggering chunk_count mismatch (false) or chunks_crc
            // mismatch (true) before the LSN contiguity check if ordered wrong.
            let mut mutated = Vec::with_capacity(raw.len());
            mutated.extend_from_slice(&raw[..frames[3].1]);
            if drop_chunk2 {
                mutated.extend_from_slice(&raw[frames[5].1..]);
            } else {
                mutated.extend_from_slice(&raw[frames[4].1..]);
            }
            fs::write(&wal_path, &mutated).unwrap();

            let err_vr = Database::verify_recoverable(&dir, &cfg).unwrap_err();
            assert!(
                matches!(err_vr, Error::Corruption { .. }),
                "verify_recoverable must reject valid later Commit(2) after missing Commit(1) \
                 (drop_chunk2={drop_chunk2}), got {err_vr:?}"
            );

            let err_open = match Database::open(&dir, cfg.clone()) {
                Ok(db) => panic!(
                    "open must not silently discard valid Commit(2) (drop_chunk2={drop_chunk2}, \
                     recovered_lsn={})",
                    db.stats().current_lsn
                ),
                Err(e) => e,
            };
            assert!(
                matches!(err_open, Error::Corruption { .. }),
                "expected Corruption on open (drop_chunk2={drop_chunk2}), got {err_open:?}"
            );

            let _ = fs::remove_dir_all(&dir);
        }
    }

    fn check_hidden_wal_commit(spill: bool, short: bool, trailing: &[u8]) {
        use crate::Error;
        use crate::format::{COMMIT_PAYLOAD_SIZE, FRAME_HEADER_SIZE};

        let _lock = io_test_lock();
        let dir = fresh_dir("hidden-commit");
        let cfg = Config {
            lock_shards: 4,
            write_heads: 1,
            wal_write_ahead_bytes: 1,
            wal_file_threshold: u64::MAX,
            full_fsync: false,
            ..Config::default()
        };
        let path = dir.join("0.log");
        let mut db = Database::open(&dir, cfg.clone()).unwrap();
        db.put(b"safe", b"first").unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        if spill {
            for _ in 0..super::PARALLEL_WAVE_MAX_CHUNKS {
                db.put(b"k", b"v").unwrap();
            }
        }
        db.put(b"middle", &[42; 512]).unwrap();
        assert_eq!(db.sync().unwrap(), 2);
        let end = fs::metadata(&path).unwrap().len() as usize;
        db.put(b"later", b"last").unwrap();
        assert_eq!(db.sync().unwrap(), 3);
        drop(db);

        // Delete the end of the middle chunk and Commit(1). The intact next
        // epoch now fits inside the declared payload, ending at or before its end.
        let mut wal = fs::read(&path).unwrap();
        if spill {
            // Each one-byte put must seal its own chunk to reach the spill limit.
            let chunk_len = FRAME_HEADER_SIZE + 8 + 2;
            assert!(end > super::PARALLEL_WAVE_MAX_CHUNKS * chunk_len);
        }
        let later_len = wal.len() - end;
        let cut = end - (FRAME_HEADER_SIZE + COMMIT_PAYLOAD_SIZE) - later_len - usize::from(short);
        wal.drain(cut..end);
        wal.extend_from_slice(trailing);
        fs::write(&path, &wal).unwrap();

        for err in [
            Database::verify(&dir).unwrap_err(),
            Database::verify_recoverable(&dir, &cfg).unwrap_err(),
            Database::open(&dir, cfg.clone())
                .err()
                .expect("must reject interior corruption"),
        ] {
            assert!(matches!(err, Error::Corruption { .. }), "{err:?}");
            assert_eq!(err.recoverable_lsn(), Some(1));
        }
        assert_eq!(fs::read(&path).unwrap(), wal);
        let db = Database::open_truncate(&dir, 1, cfg).unwrap();
        assert_eq!(db.get(b"safe").as_deref(), Some(b"first".as_slice()));
        drop(db);
        assert_eq!(Database::verify(&dir).unwrap(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn hidden_commit_in_short_payload() {
        check_hidden_wal_commit(false, true, &[]);
    }

    #[test]
    fn hidden_commit_in_full_payload() {
        check_hidden_wal_commit(false, false, &[]);
    }

    #[test]
    fn hidden_commit_in_full_payload_before_zero_tail() {
        check_hidden_wal_commit(false, false, &[0u8; 32]);
    }

    #[test]
    fn hidden_commit_in_full_payload_before_corrupt_header() {
        check_hidden_wal_commit(false, false, &[0xffu8; 32]);
    }

    #[test]
    fn hidden_commit_in_short_spilled_payload() {
        check_hidden_wal_commit(true, true, &[]);
    }

    #[test]
    fn hidden_commit_in_full_spilled_payload() {
        check_hidden_wal_commit(true, false, &[]);
    }

    #[test]
    fn strict_verify_rejects_impossible_seven_byte_data_chunk_prefix() {
        use std::io::Write;

        use crate::Error;

        let _lock = io_test_lock();
        let cfg = Config {
            lock_shards: 16,
            write_heads: 1,
            wal_file_threshold: u64::MAX,
            wal_write_ahead_bytes: 0,
            full_fsync: false,
            ..Config::default()
        };

        // Impossible 7-byte DataChunk prefixes:
        // - [1, 0, 0, 0, 1, 0, 0x40] => min_len = 0x0040_0001 > MAX_CHUNK_BYTES (0x0040_0000)
        // - [1, 0, 0, 0, 0, 0, 0x00] => p7=0 gives len=0 (invalid), p7>=1 gives >= 16 MiB (invalid)
        let bad_prefixes: &[[u8; 7]] = &[
            [1, 0, 0, 0, 0x01, 0x00, 0x40],
            [1, 0, 0, 0, 0x00, 0x00, 0x00],
        ];
        for (idx, prefix) in bad_prefixes.iter().enumerate() {
            let dir = fresh_dir(&format!("bad-7b-prefix-{idx}"));
            {
                let mut db = Database::open(&dir, cfg.clone()).unwrap();
                db.put(b"k", b"v").unwrap();
                db.sync().unwrap();
            }
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(dir.join("0.log"))
                .unwrap();
            f.write_all(prefix).unwrap();
            drop(f);

            let err = Database::verify(&dir).unwrap_err();
            assert!(
                matches!(err, Error::Corruption { .. }),
                "verify must reject impossible 7-byte DataChunk prefix {prefix:02x?}, got {err:?}"
            );
            let _ = fs::remove_dir_all(&dir);
        }

        // Valid boundary 7-byte prefixes (4 MiB exact and 1 byte) remain accepted by verify.
        let good_prefixes: &[[u8; 7]] = &[
            [1, 0, 0, 0, 0x00, 0x00, 0x40],
            [1, 0, 0, 0, 0x01, 0x00, 0x00],
        ];
        for (idx, prefix) in good_prefixes.iter().enumerate() {
            let dir = fresh_dir(&format!("good-7b-prefix-{idx}"));
            {
                let mut db = Database::open(&dir, cfg.clone()).unwrap();
                db.put(b"k", b"v").unwrap();
                db.sync().unwrap();
            }
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(dir.join("0.log"))
                .unwrap();
            f.write_all(prefix).unwrap();
            drop(f);

            assert_eq!(Database::verify(&dir).unwrap(), 1);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn contains_valid_commit_after_retries_eintr() {
        use std::io::{self, Cursor, Read, Seek, SeekFrom};

        use crate::format::{CommitPayload, FrameHeader, FrameKind, commit_payload_crc};

        let _lock = io_test_lock();

        struct EintrReader {
            inner: Cursor<Vec<u8>>,
            interrupts_left: usize,
        }

        impl Read for EintrReader {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                if self.interrupts_left > 0 {
                    self.interrupts_left -= 1;
                    return Err(io::Error::from(io::ErrorKind::Interrupted));
                }
                self.inner.read(buf)
            }
        }

        impl Seek for EintrReader {
            fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
                self.inner.seek(pos)
            }
        }

        let file_salt = 0x1234_5678_9abc_def0;
        let commit_payload = CommitPayload {
            lsn: 7,
            chunk_count: 0,
            chunks_crc: 0,
        }
        .encode();
        let hdr = FrameHeader {
            kind: FrameKind::Commit,
            payload_len: commit_payload.len() as u32,
            payload_crc: commit_payload_crc(&commit_payload, file_salt),
        }
        .encode(file_salt);

        let mut bytes = vec![0u8; 64];
        bytes.extend_from_slice(&hdr);
        bytes.extend_from_slice(&commit_payload);

        let mut reader = EintrReader {
            inner: Cursor::new(bytes),
            interrupts_left: 3,
        };
        assert!(super::contains_valid_commit_after(&mut reader, 0, 7, file_salt).unwrap());
        assert_eq!(reader.interrupts_left, 0);
    }

    #[test]
    fn open_truncate_at_snapshot_lsn_rejects_gapped_or_corrupt_retained_wals() {
        use std::io::Write;

        use crate::Error;

        let _lock = io_test_lock();
        let cfg = Config {
            lock_shards: 16,
            write_heads: 1,
            wal_file_threshold: 256,
            wal_write_ahead_bytes: 0,
            min_retained_lsn: Some(0),
            full_fsync: false,
            ..Config::default()
        };

        // Case A: WAL gap below snapshot (`3.snap` + `0.log` ending cleanly at LSN 1).
        {
            let dir = fresh_dir("open-truncate-snap-gap");
            {
                let mut db = Database::open(&dir, cfg.clone()).unwrap();
                for i in 0..3u64 {
                    db.put(format!("g{i}").as_bytes(), &[i as u8; 512]).unwrap();
                    if i == 2 {
                        let (_, h) = db.sync_and_snapshot().unwrap();
                        h.wait().unwrap();
                    } else {
                        db.sync().unwrap();
                    }
                }
            }
            // Keep only `3.snap` and `0.log` (commits 0..1); remove `1.log`, `2.log`, `3.log`.
            for w in super::list_db_files(&dir).unwrap().1 {
                if w.begin_lsn >= 1 {
                    fs::remove_file(dir.join(&w.name)).unwrap();
                }
            }
            let err = match Database::open_truncate(&dir, 3, cfg.clone()) {
                Ok(_) => panic!("open_truncate(3) must reject WAL gap below 3.snap"),
                Err(e) => e,
            };
            assert!(
                matches!(err, Error::Corruption { .. }),
                "expected Corruption for WAL gap below snapshot, got {err:?}"
            );
            assert!(
                !dir.join("3.log").exists(),
                "rejected open_truncate must not create 3.log"
            );
            let _ = fs::remove_dir_all(&dir);
        }

        // Case B: full WAL coverage (`0.log`, `1.log`, `2.log`) below `3.snap`, with isolated
        // corruptions inside `1.log` so each `bytes_below_lsn` check is tested independently
        // (bad frame header, CRC-valid malformed record, bad commit LSN, bad chunk_count, bad
        // chunks_crc).
        for kind in [
            "bad-header",
            "bad-record",
            "bad-commit-lsn",
            "bad-chunk-count",
            "bad-chunks-crc",
        ] {
            use crate::format::{
                COMMIT_PAYLOAD_SIZE, CommitPayload, FILE_HEADER_SIZE, FRAME_HEADER_SIZE,
                FileHeader, FrameHeader, FrameKind, commit_payload_crc,
            };

            let dir = fresh_dir(&format!("open-truncate-snap-{kind}"));
            {
                let mut db = Database::open(&dir, cfg.clone()).unwrap();
                for i in 0..3u64 {
                    db.put(format!("c{i}").as_bytes(), &[i as u8; 512]).unwrap();
                    if i == 2 {
                        let (_, h) = db.sync_and_snapshot().unwrap();
                        h.wait().unwrap();
                    } else {
                        db.sync().unwrap();
                    }
                }
            }
            // Keep `3.snap`, `0.log`, `1.log`, and `2.log` intact (full 0..3 coverage).
            let wal1 = dir.join("1.log");
            let mut bytes = fs::read(&wal1).unwrap();
            let fhdr = FileHeader::decode(bytes[..FILE_HEADER_SIZE].try_into().unwrap()).unwrap();
            let salt = fhdr.file_salt;
            let chunk_hdr = FrameHeader::decode(
                bytes[FILE_HEADER_SIZE..FILE_HEADER_SIZE + FRAME_HEADER_SIZE]
                    .try_into()
                    .unwrap(),
                salt,
            )
            .unwrap();
            assert_eq!(chunk_hdr.kind, FrameKind::DataChunk);
            let chunk_pay_start = FILE_HEADER_SIZE + FRAME_HEADER_SIZE;
            let commit_off = chunk_pay_start + chunk_hdr.payload_len as usize;
            let commit_pay_start = commit_off + FRAME_HEADER_SIZE;
            let mut commit = CommitPayload::decode(
                bytes[commit_pay_start..commit_pay_start + COMMIT_PAYLOAD_SIZE]
                    .try_into()
                    .unwrap(),
            );

            match kind {
                "bad-header" => {
                    bytes[FILE_HEADER_SIZE] ^= 0xFF;
                }
                "bad-record" => {
                    // Rewrite DataChunk payload to an invalid record kind (0xFF) with valid
                    // frame/payload CRCs and updated commit chunks_crc so only record decoding
                    // can catch it.
                    bytes[chunk_pay_start] = 0xFF;
                    let new_crc = crate::crc32c::crc32c(&bytes[chunk_pay_start..commit_off]);
                    let new_hdr = FrameHeader {
                        kind: FrameKind::DataChunk,
                        payload_len: chunk_hdr.payload_len,
                        payload_crc: new_crc,
                    }
                    .encode(salt);
                    bytes[FILE_HEADER_SIZE..FILE_HEADER_SIZE + FRAME_HEADER_SIZE]
                        .copy_from_slice(&new_hdr);
                    commit.chunks_crc = crate::crc32c::crc32c(&new_crc.to_le_bytes());
                    let raw_c = commit.encode();
                    let new_chdr = FrameHeader {
                        kind: FrameKind::Commit,
                        payload_len: COMMIT_PAYLOAD_SIZE as u32,
                        payload_crc: commit_payload_crc(&raw_c, salt),
                    }
                    .encode(salt);
                    bytes[commit_off..commit_pay_start].copy_from_slice(&new_chdr);
                    bytes[commit_pay_start..commit_pay_start + COMMIT_PAYLOAD_SIZE]
                        .copy_from_slice(&raw_c);
                }
                "bad-commit-lsn" | "bad-chunk-count" | "bad-chunks-crc" => {
                    match kind {
                        "bad-commit-lsn" => commit.lsn += 1,
                        "bad-chunk-count" => commit.chunk_count += 1,
                        "bad-chunks-crc" => commit.chunks_crc ^= 1,
                        _ => unreachable!(),
                    }
                    let raw_c = commit.encode();
                    let new_chdr = FrameHeader {
                        kind: FrameKind::Commit,
                        payload_len: COMMIT_PAYLOAD_SIZE as u32,
                        payload_crc: commit_payload_crc(&raw_c, salt),
                    }
                    .encode(salt);
                    bytes[commit_off..commit_pay_start].copy_from_slice(&new_chdr);
                    bytes[commit_pay_start..commit_pay_start + COMMIT_PAYLOAD_SIZE]
                        .copy_from_slice(&raw_c);
                }
                _ => unreachable!(),
            }
            fs::write(&wal1, &bytes).unwrap();

            let err = match Database::open_truncate(&dir, 3, cfg.clone()) {
                Ok(_) => panic!("open_truncate(3) must reject {kind} in retained 1.log"),
                Err(e) => e,
            };
            assert!(
                matches!(err, Error::Corruption { .. }),
                "expected Corruption for {kind}, got {err:?}"
            );
            assert_eq!(
                fs::read(&wal1).unwrap(),
                bytes,
                "rejected open_truncate ({kind}) must not mutate 1.log"
            );
            let _ = fs::remove_dir_all(&dir);
        }

        // Case C: valid retained WALs reaching LSN 3 with a torn tail AT LSN 3 still succeed
        // and leave a directory that passes strict `Database::verify`.
        {
            let dir = fresh_dir("open-truncate-snap-torn-above-target");
            {
                let mut db = Database::open(&dir, cfg.clone()).unwrap();
                for i in 0..3u64 {
                    db.put(format!("v{i}").as_bytes(), &[i as u8; 512]).unwrap();
                    if i == 2 {
                        let (_, h) = db.sync_and_snapshot().unwrap();
                        h.wait().unwrap();
                    } else {
                        db.sync().unwrap();
                    }
                }
            }
            // Remove `3.log` and append torn garbage past commit 2 in `2.log`.
            let _ = fs::remove_file(dir.join("3.log"));
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(dir.join("2.log"))
                .unwrap();
            f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x42]).unwrap();
            drop(f);

            let db = Database::open_truncate(&dir, 3, cfg.clone()).unwrap();
            assert_eq!(db.stats().current_lsn, 3);
            drop(db);
            assert_eq!(Database::verify(&dir).unwrap(), 3);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn rollback_rejects_corrupt_retained_snapshot_before_mutating_history() {
        use crate::Error;
        use crate::os::trace::{TraceEvent, TraceGuard};

        let dir = fresh_dir("corrupt-retained-snapshot");
        let cfg = Config {
            lock_shards: 4,
            write_heads: 1,
            wal_file_threshold: u64::MAX,
            min_retained_lsn: Some(0),
            full_fsync: false,
            ..Config::default()
        };
        let old = dir.join("1.snap");
        let original = {
            let _lock = io_test_lock();
            let mut db = Database::open(&dir, cfg.clone()).unwrap();
            for i in 1..=3u8 {
                db.put(b"k", &[i]).unwrap();
                let (_, handle) = db.sync_and_snapshot().unwrap();
                handle.wait().unwrap();
            }
            drop(db);
            let original = fs::read(&old).unwrap();
            let mut damaged = original.clone();
            damaged[super::FILE_HEADER_SIZE + super::FRAME_HEADER_SIZE] ^= 1;
            fs::write(&old, damaged).unwrap();
            // A historical read needs only the selected snapshot.
            let view = Database::open_at_lsn(&dir, 2, cfg.clone()).unwrap();
            assert_eq!(view.get(b"k"), Some(vec![2]));
            original
        };

        let trace = TraceGuard::start(&dir);
        let result = Database::open_truncate(&dir, 2, cfg.clone());
        let events = trace.finish();
        assert!(matches!(result, Err(Error::Corruption { .. })));
        assert!(
            events.iter().all(|e| matches!(e, TraceEvent::SyncDir)),
            "{events:?}"
        );

        let _lock = io_test_lock();
        // Only retained snapshots must be valid. A damaged future snapshot
        // must not prevent an intentional rollback.
        fs::write(&old, original).unwrap();
        assert_eq!(Database::verify(&dir).unwrap(), 3);
        fs::write(dir.join("3.snap"), b"damaged").unwrap();
        let db = Database::open_truncate(&dir, 2, cfg.clone()).unwrap();
        assert_eq!(db.get(b"k"), Some(vec![2]));
        drop(db);
        assert_eq!(Database::verify(&dir).unwrap(), 2);
        let view = Database::open_at_lsn(&dir, 1, cfg).unwrap();
        assert_eq!(view.get(b"k"), Some(vec![1]));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn discard_from_removes_stale_snapshot_before_unlinking_post_gap_wal() {
        use crate::os::trace::{TraceEvent, TraceGuard};

        let dir = fresh_dir("discard-stale-snap-post-gap");
        let cfg = Config {
            lock_shards: 16,
            write_heads: 1,
            wal_file_threshold: 256,
            wal_write_ahead_bytes: 0,
            min_retained_lsn: Some(0),
            full_fsync: false,
            ..Config::default()
        };
        {
            let _lock = io_test_lock();
            {
                let mut db = Database::open(&dir, cfg.clone()).unwrap();
                for i in 0..6u64 {
                    db.put(format!("s{i}").as_bytes(), &[i as u8; 512]).unwrap();
                    if i == 1 || i == 3 {
                        let (_, h) = db.sync_and_snapshot().unwrap();
                        h.wait().unwrap();
                    } else {
                        db.sync().unwrap();
                    }
                }
            }
            // Construct `{2.snap, 4.snap, 5.log}` (post-snapshot WAL gap): `verify_recoverable`
            // hints `recoverable_lsn = Some(4)`.
            for w in super::list_db_files(&dir).unwrap().1 {
                if w.begin_lsn != 5 {
                    fs::remove_file(dir.join(&w.name)).unwrap();
                }
            }
            let err = Database::verify_recoverable(&dir, &cfg).unwrap_err();
            assert_eq!(err.recoverable_lsn(), Some(4));
            // Even a corrupt stale snapshot must not block rollback to the hint.
            fs::write(dir.join("2.snap"), b"damaged").unwrap();
        }

        // Exercise the full `Database::open_truncate` path on the original `{2.snap, 4.snap, 5.log}`
        // fixture under `TraceGuard` so both the Phase 2/3 ordering and `open_internal`'s updated
        // `oldest_recoverable_lsn` are verified directly.
        let trace = TraceGuard::start(&dir);
        let db = Database::open_truncate(&dir, 4, cfg.clone()).unwrap();
        let events = trace.finish();

        assert_eq!(db.stats().current_lsn, 4);
        assert_eq!(
            db.stats().oldest_recoverable_lsn,
            4,
            "open_truncate must update oldest_recoverable_lsn after deleting stale 2.snap"
        );
        drop(db);

        // Phase 2 must durably unlink stale `2.snap` BEFORE Phase 3 unlinks `5.log`, so a crash
        // right after `Unlink("5.log")` cannot leave `{2.snap, 4.snap}` with zero WALs.
        assert!(
            !dir.join("2.snap").exists(),
            "stale 2.snap must be deleted when no WAL below LSN 4 survives"
        );
        let unlink_snap2 = events
            .iter()
            .position(|e| matches!(e, TraceEvent::Unlink { name } if name == "2.snap"))
            .expect("2.snap unlink must be recorded");
        let unlink_wal5 = events
            .iter()
            .position(|e| matches!(e, TraceEvent::Unlink { name } if name == "5.log"))
            .expect("5.log unlink must be recorded");
        assert!(
            unlink_snap2 < unlink_wal5,
            "2.snap must be unlinked before 5.log: {events:?}"
        );
        assert!(
            events[unlink_snap2 + 1..unlink_wal5]
                .iter()
                .any(|e| matches!(e, TraceEvent::SyncDir)),
            "SyncDir must separate Unlink(2.snap) from Unlink(5.log): {events:?}"
        );
        {
            let _lock = io_test_lock();
            assert_eq!(Database::verify(&dir).unwrap(), 4);
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn recoverable_lsn_hint_is_capped_by_overlapping_next_wal() {
        use std::io::Write;

        use crate::format::{FileHeader, FileKind};

        let _lock = io_test_lock();
        let dir = fresh_dir("hint-capped-by-overlap");
        let cfg = Config {
            lock_shards: 4,
            write_heads: 1,
            wal_file_threshold: u64::MAX,
            wal_write_ahead_bytes: 0,
            full_fsync: false,
            ..Config::default()
        };
        {
            let mut db = Database::open(&dir, cfg.clone()).unwrap();
            for i in 0..2u64 {
                db.put(format!("k{i}").as_bytes(), b"v").unwrap();
                assert_eq!(db.sync().unwrap(), i + 1);
            }
        }
        // Append a truncated frame header to `0.log` (after commits 0 and 1) and add an
        // overlapping `1.log` so `0.log` fails at LSN 2 while `1.log` starts at LSN 1.
        fs::OpenOptions::new()
            .append(true)
            .open(dir.join("0.log"))
            .unwrap()
            .write_all(&[1])
            .unwrap();
        fs::write(
            dir.join("1.log"),
            FileHeader {
                kind: FileKind::Wal,
                begin_lsn: 1,
                file_salt: 88,
            }
            .encode(),
        )
        .unwrap();

        let err_vr = Database::verify_recoverable(&dir, &cfg).unwrap_err();
        assert_eq!(err_vr.recoverable_lsn(), Some(1));
        let err_open = match Database::open(&dir, cfg.clone()) {
            Ok(_) => panic!("expected Corruption on overlapping/truncated 0.log"),
            Err(e) => e,
        };
        assert_eq!(err_open.recoverable_lsn(), Some(1));

        // The advertised hint must be accepted by `open_truncate` and leave a verifiable DB.
        let db = Database::open_truncate(&dir, 1, cfg).unwrap();
        assert_eq!(db.stats().current_lsn, 1);
        drop(db);
        assert_eq!(Database::verify(&dir).unwrap(), 1);

        let _ = fs::remove_dir_all(&dir);
    }
}
