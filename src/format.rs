//! Versioned on-disk binary format (v1) for WAL and Snapshot files.
//!
//! ```text
//! FileHeader (24 bytes):
//!   [0..8]   magic = b"RAMDB\0\x01\0" (6-byte tag + u16 LE version 1)
//!   [8]      file_kind (1 = WAL, 2 = Snapshot)
//!   [9..12]  reserved ([0, 0, 0])
//!   [12..20] begin_lsn (u64 LE; WAL: starting LSN == filename, Snapshot: 0)
//!   [20..24] header_crc (u32 LE CRC32C of bytes 0..20)
//!
//! FrameHeader (16 bytes, repeated):
//!   [0]      frame_kind (1 = DataChunk, 2 = Commit)
//!   [1..4]   reserved ([0, 0, 0])
//!   [4..8]   payload_len (u32 LE)
//!   [8..12]  payload_crc (u32 LE CRC32C of payload)
//!   [12..16] header_crc (u32 LE CRC32C of bytes 0..12)
//!
//! DataChunk payload: exact sequence of packed records (no padding):
//!   [0]      record_kind (1 = Put, 2 = Remove)
//!   [1]      tag (u8, caller-defined 1-byte record tag; 0 on plain `put`)
//!   [2..4]   key_len (u16 LE, >= 1)
//!   [4..8]   val_len (u32 LE; 0 for Remove)
//!   [8..]    key[key_len] || val[val_len]
//!
//! Commit payload (16 bytes):
//!   [0..8]   lsn (u64 LE; WAL: committed batch LSN, Snapshot: end_lsn)
//!   [8..12]  chunk_count (u32 LE)
//!   [12..16] chunks_crc (u32 LE CRC32C over LE u32 payload_crcs of all chunks in commit)
//! ```

use crate::crc32c::crc32c;
use crate::error::{Error, Result};

/// 8-byte file magic (`b"RAMDB\0"` + little-endian format version `1`).
pub const FILE_MAGIC: [u8; 8] = *b"RAMDB\0\x01\0";
/// Byte length of an encoded [`FileHeader`].
pub const FILE_HEADER_SIZE: usize = 24;
/// Byte length of an encoded [`FrameHeader`].
pub const FRAME_HEADER_SIZE: usize = 16;
/// Byte length of a packed record header inside a data chunk.
pub const RECORD_HEADER_SIZE: usize = 8;
/// Byte length of an encoded [`CommitPayload`].
pub const COMMIT_PAYLOAD_SIZE: usize = 16;
/// Maximum payload byte length of a single `DataChunk` frame (4 MiB).
pub const MAX_CHUNK_BYTES: usize = 4 * 1024 * 1024;
/// Default logical maximum item size (`24 + key_len + val_len <= 64 KiB`).
pub const DEFAULT_MAX_ITEM_BYTES: usize = 64 * 1024;

/// On-disk file kind stored in [`FileHeader`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum FileKind {
    /// Write-ahead log file (`{begin_lsn}.log`).
    Wal = 1,
    /// Full point-in-time snapshot file (`{end_lsn}.snap`).
    Snapshot = 2,
}

impl FileKind {
    /// Decode a wire discriminant into a [`FileKind`].
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Wal),
            2 => Some(Self::Snapshot),
            _ => None,
        }
    }
}

/// Frame discriminant stored in [`FrameHeader`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameKind {
    /// Checksummed batch of packed put/remove records.
    DataChunk = 1,
    /// Commit marker sealing the preceding data chunks for one LSN.
    Commit = 2,
}

impl FrameKind {
    /// Decode a wire discriminant into a [`FrameKind`].
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::DataChunk),
            2 => Some(Self::Commit),
            _ => None,
        }
    }
}

/// Record operation kind stored inside a `DataChunk` payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum RecordKind {
    /// Insert or overwrite a key-value pair.
    Put = 1,
    /// Delete a key.
    Remove = 2,
}

impl RecordKind {
    /// Decode a wire discriminant into a [`RecordKind`].
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Put),
            2 => Some(Self::Remove),
            _ => None,
        }
    }
}

/// 24-byte checksummed header at the start of every WAL and snapshot file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileHeader {
    /// File type (`Wal` or `Snapshot`).
    pub kind: FileKind,
    /// Starting LSN of a WAL file (matching its filename) or `0` for a snapshot.
    pub begin_lsn: u64,
}

impl FileHeader {
    /// Encode this header with its trailing CRC32C checksum.
    pub fn encode(&self) -> [u8; FILE_HEADER_SIZE] {
        let mut buf = [0u8; FILE_HEADER_SIZE];
        buf[0..8].copy_from_slice(&FILE_MAGIC);
        buf[8] = self.kind as u8;
        // bytes 9..12 stay 0 (reserved)
        buf[12..20].copy_from_slice(&self.begin_lsn.to_le_bytes());
        let crc = crc32c(&buf[0..20]);
        buf[20..24].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Decode and verify magic, reserved bytes, and header CRC32C.
    pub fn decode(buf: &[u8; FILE_HEADER_SIZE]) -> Result<Self> {
        if buf[0..8] != FILE_MAGIC {
            return Err(Error::corruption(
                "invalid file magic or unsupported format version",
            ));
        }
        let kind = FileKind::from_u8(buf[8])
            .ok_or_else(|| Error::corruption(format!("invalid file kind: {}", buf[8])))?;
        if buf[9..12] != [0, 0, 0] {
            return Err(Error::corruption("non-zero reserved bytes in file header"));
        }
        let expected_crc = u32::from_le_bytes(buf[20..24].try_into().unwrap());
        let actual_crc = crc32c(&buf[0..20]);
        if expected_crc != actual_crc {
            return Err(Error::corruption(format!(
                "file header CRC mismatch: expected {expected_crc:#010x}, got {actual_crc:#010x}"
            )));
        }
        let begin_lsn = u64::from_le_bytes(buf[12..20].try_into().unwrap());
        Ok(Self { kind, begin_lsn })
    }
}

/// 16-byte checksummed header preceding every `DataChunk` and `Commit` frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameHeader {
    /// Frame type (`DataChunk` or `Commit`).
    pub kind: FrameKind,
    /// Byte length of the payload immediately following this header.
    pub payload_len: u32,
    /// CRC32C checksum of the payload bytes.
    pub payload_crc: u32,
}

impl FrameHeader {
    /// Encode this frame header with its own CRC32C checksum over bytes `0..12`.
    pub fn encode(&self) -> [u8; FRAME_HEADER_SIZE] {
        let mut buf = [0u8; FRAME_HEADER_SIZE];
        buf[0] = self.kind as u8;
        // bytes 1..4 stay 0 (reserved)
        buf[4..8].copy_from_slice(&self.payload_len.to_le_bytes());
        buf[8..12].copy_from_slice(&self.payload_crc.to_le_bytes());
        let hcrc = crc32c(&buf[0..12]);
        buf[12..16].copy_from_slice(&hcrc.to_le_bytes());
        buf
    }

    /// Decode and verify the header CRC32C, reserved bytes, and payload length bounds.
    pub fn decode(buf: &[u8; FRAME_HEADER_SIZE]) -> Result<Self> {
        let expected_hcrc = u32::from_le_bytes(buf[12..16].try_into().unwrap());
        let actual_hcrc = crc32c(&buf[0..12]);
        if expected_hcrc != actual_hcrc {
            return Err(Error::corruption(format!(
                "frame header CRC mismatch: expected {expected_hcrc:#010x}, got {actual_hcrc:#010x}"
            )));
        }
        let kind = FrameKind::from_u8(buf[0])
            .ok_or_else(|| Error::corruption(format!("invalid frame kind: {}", buf[0])))?;
        if buf[1..4] != [0, 0, 0] {
            return Err(Error::corruption("non-zero reserved bytes in frame header"));
        }
        let payload_len = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        let payload_crc = u32::from_le_bytes(buf[8..12].try_into().unwrap());
        match kind {
            FrameKind::DataChunk => {
                if payload_len == 0 || (payload_len as usize) > MAX_CHUNK_BYTES {
                    return Err(Error::corruption(format!(
                        "invalid DataChunk payload_len: {payload_len}"
                    )));
                }
            }
            FrameKind::Commit => {
                if payload_len as usize != COMMIT_PAYLOAD_SIZE {
                    return Err(Error::corruption(format!(
                        "invalid Commit payload_len: {payload_len}"
                    )));
                }
            }
        }
        Ok(Self {
            kind,
            payload_len,
            payload_crc,
        })
    }
}

/// 16-byte payload carried by a [`FrameKind::Commit`] frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommitPayload {
    /// Committed batch LSN (WAL) or exclusive `end_lsn` (Snapshot).
    pub lsn: u64,
    /// Number of `DataChunk` frames belonging to this commit.
    pub chunk_count: u32,
    /// CRC32C over the little-endian `u32` `payload_crc` values of all chunks in this commit.
    pub chunks_crc: u32,
}

impl CommitPayload {
    /// Encode the 16-byte commit payload.
    pub fn encode(&self) -> [u8; COMMIT_PAYLOAD_SIZE] {
        let mut buf = [0u8; COMMIT_PAYLOAD_SIZE];
        buf[0..8].copy_from_slice(&self.lsn.to_le_bytes());
        buf[8..12].copy_from_slice(&self.chunk_count.to_le_bytes());
        buf[12..16].copy_from_slice(&self.chunks_crc.to_le_bytes());
        buf
    }

    /// Decode a 16-byte commit payload.
    pub fn decode(buf: &[u8; COMMIT_PAYLOAD_SIZE]) -> Self {
        Self {
            lsn: u64::from_le_bytes(buf[0..8].try_into().unwrap()),
            chunk_count: u32::from_le_bytes(buf[8..12].try_into().unwrap()),
            chunks_crc: u32::from_le_bytes(buf[12..16].try_into().unwrap()),
        }
    }

    /// Encode a complete Commit frame (16-byte header + 16-byte payload = 32 bytes).
    pub fn encode_frame(&self) -> [u8; FRAME_HEADER_SIZE + COMMIT_PAYLOAD_SIZE] {
        let payload = self.encode();
        let hdr = FrameHeader {
            kind: FrameKind::Commit,
            payload_len: COMMIT_PAYLOAD_SIZE as u32,
            payload_crc: crc32c(&payload),
        }
        .encode();
        let mut out = [0u8; FRAME_HEADER_SIZE + COMMIT_PAYLOAD_SIZE];
        out[..FRAME_HEADER_SIZE].copy_from_slice(&hdr);
        out[FRAME_HEADER_SIZE..].copy_from_slice(&payload);
        out
    }
}

/// Checks whether a key/value pair fits within the configured logical item size limit
/// (`24 + key_len + val_len <= max_item_bytes`) and physical chunk limit, rejecting empty keys.
#[inline]
pub const fn item_fits(key_len: usize, val_len: usize, max_item_bytes: usize) -> bool {
    const LOGICAL_HEADER_BYTES: usize = 24;
    if key_len == 0 || key_len > u16::MAX as usize || val_len > u32::MAX as usize {
        return false;
    }
    let physical = match RECORD_HEADER_SIZE.checked_add(key_len) {
        Some(n) => match n.checked_add(val_len) {
            Some(total) => total,
            None => return false,
        },
        None => return false,
    };
    if physical > MAX_CHUNK_BYTES {
        return false;
    }
    match LOGICAL_HEADER_BYTES.checked_add(key_len) {
        Some(n) => match n.checked_add(val_len) {
            Some(total) => total <= max_item_bytes,
            None => false,
        },
        None => false,
    }
}

/// Append a Put record into `dst`.
#[inline]
pub(crate) fn encode_put(dst: &mut Vec<u8>, tag: u8, key: &[u8], val: &[u8]) {
    debug_assert!(!key.is_empty() && key.len() <= u16::MAX as usize);
    debug_assert!(val.len() <= u32::MAX as usize);
    dst.reserve(RECORD_HEADER_SIZE + key.len() + val.len());
    dst.push(RecordKind::Put as u8);
    dst.push(tag);
    dst.extend_from_slice(&(key.len() as u16).to_le_bytes());
    dst.extend_from_slice(&(val.len() as u32).to_le_bytes());
    dst.extend_from_slice(key);
    dst.extend_from_slice(val);
}

/// Append a Remove record into `dst`.
#[inline]
pub(crate) fn encode_remove(dst: &mut Vec<u8>, key: &[u8]) {
    debug_assert!(!key.is_empty() && key.len() <= u16::MAX as usize);
    dst.reserve(RECORD_HEADER_SIZE + key.len());
    dst.push(RecordKind::Remove as u8);
    dst.push(0);
    dst.extend_from_slice(&(key.len() as u16).to_le_bytes());
    dst.extend_from_slice(&0u32.to_le_bytes());
    dst.extend_from_slice(key);
}

/// Borrowed view of one decoded record from a `DataChunk` payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedRecord<'a> {
    /// Record operation kind (`Put` or `Remove`).
    pub kind: RecordKind,
    /// Caller-defined 1-byte record tag (`0` on plain `put`, or the value passed to `put_tagged`).
    pub tag: u8,
    /// Non-empty key bytes.
    pub key: &'a [u8],
    /// Value bytes (empty for `Remove`).
    pub value: &'a [u8],
}

/// Decode all records in a verified `DataChunk` payload, invoking `f` for each record.
/// Fails with `Error::Corruption` if any record is malformed or trailing bytes remain.
pub fn decode_chunk_records<'a, F>(
    payload: &'a [u8],
    max_item_bytes: usize,
    allow_removes: bool,
    mut f: F,
) -> Result<()>
where
    F: FnMut(DecodedRecord<'a>) -> Result<()>,
{
    decode_chunk_records_with_offsets(payload, max_item_bytes, allow_removes, |_, rec| f(rec))
}

/// Like [`decode_chunk_records`], also passing the byte offset of each record within `payload`.
pub(crate) fn decode_chunk_records_with_offsets<'a, F>(
    payload: &'a [u8],
    max_item_bytes: usize,
    allow_removes: bool,
    mut f: F,
) -> Result<()>
where
    F: FnMut(usize, DecodedRecord<'a>) -> Result<()>,
{
    let mut off = 0usize;
    while off < payload.len() {
        let rec_off = off;
        if payload.len() - off < RECORD_HEADER_SIZE {
            return Err(Error::corruption("truncated record header in DataChunk"));
        }
        let kind = RecordKind::from_u8(payload[off])
            .ok_or_else(|| Error::corruption(format!("invalid record kind: {}", payload[off])))?;
        let tag = payload[off + 1];
        let key_len = u16::from_le_bytes([payload[off + 2], payload[off + 3]]) as usize;
        let val_len = u32::from_le_bytes([
            payload[off + 4],
            payload[off + 5],
            payload[off + 6],
            payload[off + 7],
        ]) as usize;
        off += RECORD_HEADER_SIZE;

        if key_len == 0 {
            return Err(Error::corruption("zero-length key in DataChunk"));
        }
        if kind == RecordKind::Remove {
            if !allow_removes {
                return Err(Error::corruption("Remove record in Snapshot DataChunk"));
            }
            if val_len != 0 {
                return Err(Error::corruption("non-zero value length in Remove record"));
            }
        }
        if !item_fits(key_len, val_len, max_item_bytes) {
            return Err(Error::corruption(format!(
                "record exceeds max_item_bytes: key_len={key_len}, val_len={val_len}"
            )));
        }
        let kv_len = key_len
            .checked_add(val_len)
            .ok_or_else(|| Error::corruption("record length overflow"))?;
        if payload.len() - off < kv_len {
            return Err(Error::corruption("truncated record payload in DataChunk"));
        }
        let key = &payload[off..off + key_len];
        let value = &payload[off + key_len..off + kv_len];
        off += kv_len;

        f(
            rec_off,
            DecodedRecord {
                kind,
                tag,
                key,
                value,
            },
        )?;
    }
    Ok(())
}

/// Re-read a record at `off` inside a `payload` already validated by
/// [`decode_chunk_records_with_offsets`].
#[inline]
pub(crate) fn decode_validated_record_at(payload: &[u8], off: usize) -> DecodedRecord<'_> {
    let kind = RecordKind::from_u8(payload[off]).expect("validated record kind");
    let tag = payload[off + 1];
    let key_len = u16::from_le_bytes([payload[off + 2], payload[off + 3]]) as usize;
    let val_len = u32::from_le_bytes([
        payload[off + 4],
        payload[off + 5],
        payload[off + 6],
        payload[off + 7],
    ]) as usize;
    let data_start = off + RECORD_HEADER_SIZE;
    let key = &payload[data_start..data_start + key_len];
    let value = &payload[data_start + key_len..data_start + key_len + val_len];
    DecodedRecord {
        kind,
        tag,
        key,
        value,
    }
}

/// Canonical filename descriptor for WAL and Snapshot files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DbFileName {
    /// Write-ahead log file (`{begin_lsn}.log`).
    Wal {
        /// Starting LSN encoded in the filename.
        begin_lsn: u64,
        /// Canonical filename string.
        name: String,
    },
    /// Full snapshot file (`{end_lsn}.snap`).
    Snapshot {
        /// Exclusive end LSN encoded in the filename.
        end_lsn: u64,
        /// Canonical filename string.
        name: String,
    },
}

impl DbFileName {
    /// Format the canonical WAL filename `{begin_lsn}.log`.
    pub fn wal_name(begin_lsn: u64) -> String {
        format!("{begin_lsn}.log")
    }

    /// Format the canonical snapshot filename `{end_lsn}.snap`.
    pub fn snapshot_name(end_lsn: u64) -> String {
        format!("{end_lsn}.snap")
    }

    /// Format the temporary staging snapshot filename `__{end_lsn}.snap.tmp`.
    pub fn snapshot_tmp_name(end_lsn: u64) -> String {
        format!("__{end_lsn}.snap.tmp")
    }

    /// Parse a filename, requiring exact canonical decimal spelling (rejecting leading-zero
    /// aliases such as `00.log` or `01.snap`).
    pub fn parse(name: &str) -> Option<Self> {
        if let Some(stem) = name.strip_suffix(".log") {
            let lsn = stem.parse::<u64>().ok()?;
            if Self::wal_name(lsn) != name {
                return None;
            }
            return Some(Self::Wal {
                begin_lsn: lsn,
                name: name.to_owned(),
            });
        }
        if let Some(stem) = name.strip_suffix(".snap") {
            let end_lsn = stem.parse::<u64>().ok()?;
            if Self::snapshot_name(end_lsn) != name {
                return None;
            }
            return Some(Self::Snapshot {
                end_lsn,
                name: name.to_owned(),
            });
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_header_roundtrip_and_corruption() {
        let hdr = FileHeader {
            kind: FileKind::Wal,
            begin_lsn: 42,
        };
        let mut raw = hdr.encode();
        assert_eq!(FileHeader::decode(&raw).unwrap(), hdr);

        // Flip 1 bit in begin_lsn -> header CRC catches it.
        raw[12] ^= 1;
        assert!(matches!(
            FileHeader::decode(&raw),
            Err(Error::Corruption(_))
        ));
    }

    #[test]
    fn frame_header_catches_length_bitflip() {
        let hdr = FrameHeader {
            kind: FrameKind::DataChunk,
            payload_len: 128,
            payload_crc: 0xDEAD_BEEF,
        };
        let mut raw = hdr.encode();
        assert_eq!(FrameHeader::decode(&raw).unwrap(), hdr);

        // Flip 1 bit in payload_len -> header CRC rejects immediately.
        raw[5] ^= 1;
        assert!(matches!(
            FrameHeader::decode(&raw),
            Err(Error::Corruption(_))
        ));
    }

    #[test]
    fn canonical_filenames() {
        assert_eq!(
            DbFileName::parse("0.log"),
            Some(DbFileName::Wal {
                begin_lsn: 0,
                name: "0.log".into()
            })
        );
        assert_eq!(
            DbFileName::parse("123.snap"),
            Some(DbFileName::Snapshot {
                end_lsn: 123,
                name: "123.snap".into()
            })
        );
        // Reject leading-zero aliases and temp files.
        assert_eq!(DbFileName::parse("00.log"), None);
        assert_eq!(DbFileName::parse("01.snap"), None);
        assert_eq!(DbFileName::parse("__10.snap.tmp"), None);
        assert_eq!(DbFileName::parse("LOCK"), None);
    }

    #[test]
    fn record_roundtrip_and_validation() {
        let mut buf = Vec::new();
        encode_put(&mut buf, 7, b"k1", b"hello");
        encode_remove(&mut buf, b"k2");

        let mut seen = Vec::new();
        decode_chunk_records(&buf, DEFAULT_MAX_ITEM_BYTES, true, |r| {
            seen.push((r.kind, r.tag, r.key.to_vec(), r.value.to_vec()));
            Ok(())
        })
        .unwrap();
        assert_eq!(
            seen,
            vec![
                (RecordKind::Put, 7, b"k1".to_vec(), b"hello".to_vec()),
                (RecordKind::Remove, 0, b"k2".to_vec(), Vec::new()),
            ]
        );

        // Snapshot chunks reject removes.
        assert!(matches!(
            decode_chunk_records(&buf, DEFAULT_MAX_ITEM_BYTES, false, |_| Ok(())),
            Err(Error::Corruption(_))
        ));

        // Empty key fails item_fits and decode.
        assert!(!item_fits(0, 10, DEFAULT_MAX_ITEM_BYTES));
        let mut bad = Vec::new();
        bad.extend_from_slice(&[RecordKind::Put as u8, 0, 0, 0, 0, 0, 0, 0]);
        assert!(matches!(
            decode_chunk_records(&bad, DEFAULT_MAX_ITEM_BYTES, true, |_| Ok(())),
            Err(Error::Corruption(_))
        ));
    }

    #[test]
    fn fuzz_decoders_never_panic() {
        let mut seed: u64 = 0x5EED_F022_C0DE_1234;
        let next = |s: &mut u64| -> u64 {
            *s = s.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = *s;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };

        let valid_fhdr = FileHeader {
            kind: FileKind::Wal,
            begin_lsn: 7,
        }
        .encode();
        let valid_frame = FrameHeader {
            kind: FrameKind::DataChunk,
            payload_len: 32,
            payload_crc: 0x1234_5678,
        }
        .encode();
        let valid_commit = CommitPayload {
            lsn: 9,
            chunk_count: 2,
            chunks_crc: 0xAABB_CCDD,
        }
        .encode_frame();
        let mut valid_chunk = Vec::new();
        encode_put(&mut valid_chunk, 1, b"alpha", b"beta");
        encode_remove(&mut valid_chunk, b"gamma");

        let mut buf = Vec::with_capacity(256);
        for iter in 0..20_000usize {
            buf.clear();
            let len = (next(&mut seed) as usize) % 96;
            if iter % 2 == 0 {
                // Mutate a valid encoded seed.
                match iter % 8 {
                    0 => buf.extend_from_slice(&valid_fhdr),
                    2 => buf.extend_from_slice(&valid_frame),
                    4 => buf.extend_from_slice(&valid_commit),
                    _ => buf.extend_from_slice(&valid_chunk),
                }
                let flips = 1 + ((next(&mut seed) as usize) % 4);
                for _ in 0..flips {
                    if !buf.is_empty() {
                        let idx = (next(&mut seed) as usize) % buf.len();
                        buf[idx] ^= (next(&mut seed) as u8).max(1);
                    }
                }
                if next(&mut seed) & 3 == 0 && !buf.is_empty() {
                    let cut = (next(&mut seed) as usize) % buf.len();
                    buf.truncate(cut);
                }
            } else {
                // Pure random bytes.
                for _ in 0..len {
                    buf.push(next(&mut seed) as u8);
                }
            }

            if buf.len() >= FILE_HEADER_SIZE {
                let raw: [u8; FILE_HEADER_SIZE] = buf[..FILE_HEADER_SIZE].try_into().unwrap();
                let _ = FileHeader::decode(&raw);
            }
            if buf.len() >= FRAME_HEADER_SIZE {
                let raw: [u8; FRAME_HEADER_SIZE] = buf[..FRAME_HEADER_SIZE].try_into().unwrap();
                let _ = FrameHeader::decode(&raw);
            }
            if buf.len() >= COMMIT_PAYLOAD_SIZE {
                let raw: [u8; COMMIT_PAYLOAD_SIZE] = buf[..COMMIT_PAYLOAD_SIZE].try_into().unwrap();
                let _ = CommitPayload::decode(&raw);
            }
            let _ = decode_chunk_records(&buf, DEFAULT_MAX_ITEM_BYTES, iter & 1 == 0, |rec| {
                assert!(!rec.key.is_empty());
                assert!(item_fits(
                    rec.key.len(),
                    rec.value.len(),
                    DEFAULT_MAX_ITEM_BYTES
                ));
                Ok(())
            });
            if let Ok(s) = std::str::from_utf8(&buf) {
                let _ = DbFileName::parse(s);
            }
        }
    }
}
