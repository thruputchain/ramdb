//! Online full-snapshot writer powered directly by MVCC `ReadView`.
//!
//! Because `ReadView` pins the exact committed state at `end_lsn`, snapshotting
//! needs no pre-mutation write hooks, no writer-side mutex contention, and no
//! drain barrier. Each shard is staged into an owned buffer under its read lock,
//! the read lock is released before any disk I/O, and the `ReadView` is dropped
//! as soon as scanning finishes (before `fdatasync` + atomic `rename` + `dir_sync`).

use std::fs::{self, OpenOptions};
use std::path::Path;

use crate::ReadView;
use crate::crc32c::crc32c;
use crate::error::Result;
use crate::format::{
    CommitPayload, DbFileName, FILE_HEADER_SIZE, FRAME_HEADER_SIZE, FileHeader, FileKind,
    FrameHeader, FrameKind, MAX_CHUNK_BYTES, RECORD_HEADER_SIZE,
};
use crate::map::ShardedMap;
use crate::os::{sync_dir, sync_file, write_all_vectored};

const SNAP_CHUNK_BYTES: usize = 256 * 1024;

/// Statistics returned by [`crate::SnapshotHandle::wait`] upon snapshot completion.
#[derive(Clone, Copy, Debug, Default)]
pub struct SnapshotStats {
    /// Exclusive committed LSN captured by the snapshot.
    pub end_lsn: u64,
    /// Number of live key-value items written to the snapshot.
    pub items: u64,
    /// Total bytes written to the snapshot file.
    pub bytes_written: u64,
}

/// Write a complete full snapshot for `view.lsn()` to `{end_lsn}.snap`.
///
/// Drops `view` immediately after scanning completes (before `sync_file` / `rename` /
/// `sync_dir`) so retained old versions can be reclaimed while disk flush finishes.
pub fn write_snapshot_from_view(
    dir: &Path,
    map: &ShardedMap,
    view: ReadView,
    full_fsync: bool,
) -> Result<SnapshotStats> {
    let end_lsn = view.lsn();
    let tmp_path = dir.join(DbFileName::snapshot_tmp_name(end_lsn));
    let final_path = dir.join(DbFileName::snapshot_name(end_lsn));

    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp_path)?;

    let res = stream_snapshot(&file, dir, &tmp_path, &final_path, map, view, full_fsync);
    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    res
}

fn stream_snapshot(
    file: &fs::File,
    dir: &Path,
    tmp_path: &Path,
    final_path: &Path,
    map: &ShardedMap,
    view: ReadView,
    full_fsync: bool,
) -> Result<SnapshotStats> {
    let end_lsn = view.lsn();

    let hdr = FileHeader {
        kind: FileKind::Snapshot,
        begin_lsn: 0,
    }
    .encode();
    write_all_vectored(file, &[&hdr])?;

    let mut bytes_written = FILE_HEADER_SIZE as u64;
    let mut total_items = 0u64;
    let mut chunk_crcs: Vec<u32> = Vec::with_capacity(64);
    let mut chunk_buf: Vec<u8> = Vec::with_capacity(SNAP_CHUNK_BYTES);
    let mut shard_staging: Vec<u8> = Vec::with_capacity(64 * 1024);

    for shard_idx in 0..map.shard_count() {
        shard_staging.clear();
        // Copy this shard's visible records under the shard read lock, then release
        // the lock immediately BEFORE doing any CRC or disk I/O!
        let n_items = map.stage_shard_for_snapshot(shard_idx, end_lsn, &mut shard_staging);
        total_items += n_items;
        if shard_staging.is_empty() {
            continue;
        }

        // Split `shard_staging` cleanly on record boundaries so every emitted chunk
        // stays within `SNAP_CHUNK_BYTES` (and <= `MAX_CHUNK_BYTES`).
        let mut off = 0usize;
        while off < shard_staging.len() {
            let key_len =
                u16::from_le_bytes([shard_staging[off + 2], shard_staging[off + 3]]) as usize;
            let val_len = u32::from_le_bytes([
                shard_staging[off + 4],
                shard_staging[off + 5],
                shard_staging[off + 6],
                shard_staging[off + 7],
            ]) as usize;
            let rec_len = RECORD_HEADER_SIZE + key_len + val_len;
            debug_assert!(rec_len <= MAX_CHUNK_BYTES);

            if !chunk_buf.is_empty()
                && (chunk_buf.len() + rec_len > SNAP_CHUNK_BYTES
                    || chunk_buf.len() + rec_len > MAX_CHUNK_BYTES)
            {
                bytes_written += flush_chunk(file, &mut chunk_buf, &mut chunk_crcs)?;
            }
            chunk_buf.extend_from_slice(&shard_staging[off..off + rec_len]);
            off += rec_len;
        }
    }

    // Scanning is done! Release the pinned MVCC view BEFORE flushing/syncing to disk.
    drop(view);

    if !chunk_buf.is_empty() {
        bytes_written += flush_chunk(file, &mut chunk_buf, &mut chunk_crcs)?;
    }

    let chunk_count = u32::try_from(chunk_crcs.len()).map_err(|_| {
        crate::error::Error::Io(std::io::Error::other(
            "snapshot chunk count exceeds u32::MAX",
        ))
    })?;
    let mut crc_bytes = Vec::with_capacity(chunk_crcs.len() * 4);
    for &c in &chunk_crcs {
        crc_bytes.extend_from_slice(&c.to_le_bytes());
    }
    let commit_frame = CommitPayload {
        lsn: end_lsn,
        chunk_count,
        chunks_crc: crc32c(&crc_bytes),
    }
    .encode_frame();
    write_all_vectored(file, &[&commit_frame])?;
    bytes_written += commit_frame.len() as u64;

    sync_file(file, full_fsync)?;
    fs::rename(tmp_path, final_path)?;
    sync_dir(dir, full_fsync)?;

    Ok(SnapshotStats {
        end_lsn,
        items: total_items,
        bytes_written,
    })
}

fn flush_chunk(file: &fs::File, chunk_buf: &mut Vec<u8>, chunk_crcs: &mut Vec<u32>) -> Result<u64> {
    let payload_crc = crc32c(chunk_buf);
    let fhdr = FrameHeader {
        kind: FrameKind::DataChunk,
        payload_len: chunk_buf.len() as u32,
        payload_crc,
    }
    .encode();
    write_all_vectored(file, &[&fhdr, chunk_buf])?;
    let written = (FRAME_HEADER_SIZE + chunk_buf.len()) as u64;
    chunk_crcs.push(payload_crc);
    chunk_buf.clear();
    Ok(written)
}
