//! Minimal length-prefixed binary TCP framing for `ramdb-shard`.
//!
//! Frame format (little-endian):
//! - `[0..4]`: `body_len: u32` (byte length of `msg_type || payload`; must be in `1..=MAX_FRAME_BYTES`)
//! - `[4]`:    `msg_type: u8`
//! - `[5..]`:  message-specific payload
//!
//! All lengths and element counts are validated against remaining frame bytes BEFORE allocation.

use std::io::{self, Read, Write};

use crate::meta::{PartitionConfig, ShardMeta};

/// Shard TCP wire protocol version carried in `Hello` and `ShardStatus` (`ProbeOk`/`HelloOk`).
pub const WIRE_PROTOCOL_VERSION: u8 = 1;
/// Maximum encoded request or response frame body size (64 MiB).
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Maximum operations decoded from a single `ApplyBlock` frame (bounds decode memory amplification).
pub const MAX_APPLY_OPS: usize = 512_000;
/// Maximum keys decoded from a single `GetAt` request (and values in `GetAtOk`).
pub const MAX_GET_AT_KEYS: usize = 256_000;
/// Fixed wire body header bytes for an `ApplyBlock` frame (`msg_type + expected_lsn + force_snapshot + count`).
pub const APPLY_BLOCK_HEADER_BYTES: usize = 1 + 8 + 1 + 4;
/// Fixed wire body header bytes for a `GetAt` frame (`msg_type + lsn + count`).
pub const GET_AT_HEADER_BYTES: usize = 1 + 8 + 4;
/// Fixed wire body header bytes for a `GetAtFenced` frame (`msg_type + coordinator_epoch + lsn + count`).
pub const GET_AT_FENCED_HEADER_BYTES: usize = 1 + 8 + 8 + 4;

/// Exact encoded wire byte size of one `ApplyBlock` operation (`Some(val_len)` for Put, `None` for Remove).
#[inline]
pub const fn apply_op_encoded_bytes(key_len: usize, val_len: Option<usize>) -> usize {
    match val_len {
        Some(v) => 1 + 4 + key_len + 4 + v,
        None => 1 + 4 + key_len,
    }
}
/// Cap retained per-connection scratch buffer capacity after oversized frames (2 MiB).
pub(crate) const MAX_RETAINED_CONN_BUF: usize = 2 * 1024 * 1024;

#[inline]
pub(crate) fn trim_tx_buf(buf: &mut Vec<u8>) {
    buf.clear();
    if buf.capacity() > MAX_RETAINED_CONN_BUF {
        buf.shrink_to(MAX_RETAINED_CONN_BUF);
    }
}

/// Keep initialized receive-buffer length up to `MAX_RETAINED_CONN_BUF` so steady-state frames
/// avoid re-zeroing or reallocating, while shrinking oversized buffers immediately after use.
#[inline]
pub(crate) fn trim_rx_buf(buf: &mut Vec<u8>) {
    if buf.capacity() > MAX_RETAINED_CONN_BUF {
        buf.truncate(MAX_RETAINED_CONN_BUF);
        buf.shrink_to(MAX_RETAINED_CONN_BUF);
    }
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MsgType {
    // Requests
    Probe = 1,
    Hello = 2,
    ApplyBlock = 3,
    Truncate = 4,
    GetAt = 5,
    GetAtFenced = 6,
    // Responses
    ProbeOk = 129,
    HelloOk = 130,
    ApplyOk = 131,
    TruncateOk = 132,
    GetAtOk = 133,
    Err = 255,
}

/// Wire error codes returned by `shardd`.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorCode {
    Invalid = 1,
    Fenced = 2,
    LsnMismatch = 3,
    ViewExpired = 4,
    FutureLsn = 5,
    Unavailable = 6,
    IdentityMismatch = 7,
    ResponseTooLarge = 8,
}

impl ErrorCode {
    fn from_u8(v: u8) -> io::Result<Self> {
        match v {
            1 => Ok(Self::Invalid),
            2 => Ok(Self::Fenced),
            3 => Ok(Self::LsnMismatch),
            4 => Ok(Self::ViewExpired),
            5 => Ok(Self::FutureLsn),
            6 => Ok(Self::Unavailable),
            7 => Ok(Self::IdentityMismatch),
            8 => Ok(Self::ResponseTooLarge),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown ErrorCode {v}"),
            )),
        }
    }
}

/// One write operation inside a [`Request::ApplyBlock`] batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Remove { key: Vec<u8> },
}

/// Status snapshot returned by `Probe` and `Hello`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardStatus {
    pub meta: ShardMeta,
    pub current_lsn: u64,
    pub oldest_recoverable_lsn: u64,
    pub max_snapshot_end_lsn: u64,
    /// Shard's configured `ramdb::Config::max_item_bytes` write ceiling.
    pub max_item_bytes: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// Read-only status & topology probe (does not claim write ownership).
    Probe,
    /// Establish exclusive writer ownership on this TCP connection with a strictly higher epoch.
    Hello {
        cluster_id: u64,
        shard_id: u32,
        num_shards: u32,
        topology_gen: u64,
        partition: PartitionConfig,
        coordinator_epoch: u64,
        coordinator_id: u64,
    },
    /// Apply block `expected_lsn` (`expected_lsn` also serves as the cluster-confirmed
    /// `min_retained_lsn` floor because at most one block is in flight).
    ApplyBlock {
        expected_lsn: u64,
        force_snapshot: bool,
        ops: Vec<WriteOp>,
    },
    /// Roll back an ahead shard to `target_lsn` during recovery (must satisfy `current - target == 1`).
    Truncate { target_lsn: u64 },
    /// Consistent multi-key read at exact exclusive `lsn` from the shard's `ReadView` ring.
    GetAt { lsn: u64, keys: Vec<Vec<u8>> },
    /// Consistent multi-key read at `lsn`, rejected with [`ErrorCode::Fenced`] if the shard's
    /// persisted `coordinator_epoch` has advanced past `coordinator_epoch`.
    GetAtFenced {
        coordinator_epoch: u64,
        lsn: u64,
        keys: Vec<Vec<u8>>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Response {
    ProbeOk(ShardStatus),
    HelloOk(ShardStatus),
    ApplyOk {
        committed_lsn: u64,
    },
    TruncateOk {
        current_lsn: u64,
        oldest_recoverable_lsn: u64,
    },
    GetAtOk {
        values: Vec<Option<Vec<u8>>>,
    },
    Err {
        code: ErrorCode,
        message: String,
    },
}

pub(crate) fn encode_frame<W: Write>(w: &mut W, ty: MsgType, payload: &[u8]) -> io::Result<()> {
    let body_len = 1usize
        .checked_add(payload.len())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "frame length overflow"))?;
    if body_len > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("frame exceeds MAX_FRAME_BYTES ({body_len} > {MAX_FRAME_BYTES})"),
        ));
    }
    let mut hdr = [0u8; 5];
    hdr[0..4].copy_from_slice(&(body_len as u32).to_le_bytes());
    hdr[4] = ty as u8;
    w.write_all(&hdr)?;
    w.write_all(payload)?;
    w.flush()
}

/// Outcome of reading a framed message where an idle timeout before the first byte of
/// the next frame is distinct from a mid-frame timeout (which desyncs the stream).
#[derive(Debug)]
pub(crate) enum FrameRead<T> {
    Frame(T),
    Eof,
    /// `WouldBlock` / `TimedOut` before any byte of the next frame was consumed.
    /// The stream remains aligned on a frame boundary.
    IdleTimeout(io::Error),
}

/// Zero-copy write operation borrowing key/value slices directly from a frame payload buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BorrowedWriteOp<'a> {
    Put { key: &'a [u8], value: &'a [u8] },
    Remove { key: &'a [u8] },
}

/// Zero-copy decoded request borrowing variable-length payloads from the connection frame buffer.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BorrowedRequest<'a> {
    Probe,
    Hello {
        cluster_id: u64,
        shard_id: u32,
        num_shards: u32,
        topology_gen: u64,
        partition: PartitionConfig,
        coordinator_epoch: u64,
        coordinator_id: u64,
    },
    ApplyBlock {
        expected_lsn: u64,
        force_snapshot: bool,
        ops: Vec<BorrowedWriteOp<'a>>,
    },
    Truncate {
        target_lsn: u64,
    },
    GetAt {
        lsn: u64,
        keys: Vec<&'a [u8]>,
    },
    GetAtFenced {
        coordinator_epoch: u64,
        lsn: u64,
        keys: Vec<&'a [u8]>,
    },
}

impl BorrowedRequest<'_> {
    fn into_owned(self) -> Request {
        match self {
            Self::Probe => Request::Probe,
            Self::Hello {
                cluster_id,
                shard_id,
                num_shards,
                topology_gen,
                partition,
                coordinator_epoch,
                coordinator_id,
            } => Request::Hello {
                cluster_id,
                shard_id,
                num_shards,
                topology_gen,
                partition,
                coordinator_epoch,
                coordinator_id,
            },
            Self::ApplyBlock {
                expected_lsn,
                force_snapshot,
                ops,
            } => Request::ApplyBlock {
                expected_lsn,
                force_snapshot,
                ops: ops
                    .into_iter()
                    .map(|op| match op {
                        BorrowedWriteOp::Put { key, value } => WriteOp::Put {
                            key: key.to_vec(),
                            value: value.to_vec(),
                        },
                        BorrowedWriteOp::Remove { key } => WriteOp::Remove { key: key.to_vec() },
                    })
                    .collect(),
            },
            Self::Truncate { target_lsn } => Request::Truncate { target_lsn },
            Self::GetAt { lsn, keys } => Request::GetAt {
                lsn,
                keys: keys.into_iter().map(|k| k.to_vec()).collect(),
            },
            Self::GetAtFenced {
                coordinator_epoch,
                lsn,
                keys,
            } => Request::GetAtFenced {
                coordinator_epoch,
                lsn,
                keys: keys.into_iter().map(|k| k.to_vec()).collect(),
            },
        }
    }
}

fn read_frame_into<R: Read>(r: &mut R, buf: &mut Vec<u8>) -> io::Result<Option<(u8, usize)>> {
    match read_frame_into_checked(r, buf, |_, _| Ok(()))? {
        FrameRead::Frame(f) => Ok(Some(f)),
        FrameRead::Eof => Ok(None),
        FrameRead::IdleTimeout(e) => Err(e),
    }
}

fn read_frame_into_checked<R: Read, F: FnOnce(u8, usize) -> io::Result<()>>(
    r: &mut R,
    buf: &mut Vec<u8>,
    check_header: F,
) -> io::Result<FrameRead<(u8, usize)>> {
    let mut len_buf = [0u8; 4];
    let mut got = 0usize;
    while got < 4 {
        match r.read(&mut len_buf[got..]) {
            Ok(0) if got == 0 => return Ok(FrameRead::Eof),
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated frame length",
                ));
            }
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e)
                if got == 0
                    && (e.kind() == io::ErrorKind::WouldBlock
                        || e.kind() == io::ErrorKind::TimedOut) =>
            {
                return Ok(FrameRead::IdleTimeout(e));
            }
            Err(e) => return Err(e),
        }
    }
    let body_len = u32::from_le_bytes(len_buf) as usize;
    if body_len == 0 || body_len > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid frame body_len {body_len}"),
        ));
    }
    let mut ty_buf = [0u8; 1];
    r.read_exact(&mut ty_buf)?;
    check_header(ty_buf[0], body_len)?;
    let payload_len = body_len - 1;
    if payload_len > buf.capacity() {
        // Use `vec![0u8; n]` (`calloc` fast path) when growing capacity so large frames avoid
        // byte-by-byte zeroing in debug builds.
        *buf = vec![0u8; payload_len];
    } else if payload_len > buf.len() {
        buf.resize(payload_len, 0);
    }
    r.read_exact(&mut buf[..payload_len])?;
    Ok(FrameRead::Frame((ty_buf[0], payload_len)))
}

struct Cursor<'a> {
    buf: &'a [u8],
    off: usize,
}

impl<'a> Cursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, off: 0 }
    }

    fn rem(&self) -> usize {
        self.buf.len() - self.off
    }

    fn read_bytes(&mut self, n: usize) -> io::Result<&'a [u8]> {
        if self.rem() < n {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated frame payload",
            ));
        }
        let s = &self.buf[self.off..self.off + n];
        self.off += n;
        Ok(s)
    }

    fn read_u8(&mut self) -> io::Result<u8> {
        Ok(self.read_bytes(1)?[0])
    }

    fn read_u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(self.read_bytes(2)?.try_into().unwrap()))
    }

    fn read_u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.read_bytes(4)?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.read_bytes(8)?.try_into().unwrap()))
    }

    fn read_slice_u32(&mut self) -> io::Result<&'a [u8]> {
        let len = self.read_u32()? as usize;
        self.read_bytes(len)
    }

    fn read_vec_u32(&mut self) -> io::Result<Vec<u8>> {
        Ok(self.read_slice_u32()?.to_vec())
    }

    fn finish(&self) -> io::Result<()> {
        if self.rem() != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "trailing bytes in frame",
            ));
        }
        Ok(())
    }
}

fn push_status(dst: &mut Vec<u8>, st: &ShardStatus) {
    dst.push(WIRE_PROTOCOL_VERSION);
    dst.extend_from_slice(&st.meta.encode());
    dst.extend_from_slice(&st.current_lsn.to_le_bytes());
    dst.extend_from_slice(&st.oldest_recoverable_lsn.to_le_bytes());
    dst.extend_from_slice(&st.max_snapshot_end_lsn.to_le_bytes());
    dst.extend_from_slice(&st.max_item_bytes.to_le_bytes());
}

fn read_status(c: &mut Cursor<'_>) -> io::Result<ShardStatus> {
    let version = c.read_u8()?;
    if version != WIRE_PROTOCOL_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "unsupported shard wire protocol version {version} (expected {WIRE_PROTOCOL_VERSION})"
            ),
        ));
    }
    let raw_meta: [u8; ShardMeta::ENCODED_SIZE] =
        c.read_bytes(ShardMeta::ENCODED_SIZE)?.try_into().unwrap();
    let meta = ShardMeta::decode(&raw_meta)?;
    let current_lsn = c.read_u64()?;
    let oldest_recoverable_lsn = c.read_u64()?;
    let max_snapshot_end_lsn = c.read_u64()?;
    let max_item_bytes = c.read_u32()?;
    Ok(ShardStatus {
        meta,
        current_lsn,
        oldest_recoverable_lsn,
        max_snapshot_end_lsn,
        max_item_bytes,
    })
}

fn checked_payload_add(acc: usize, add: usize) -> io::Result<usize> {
    let next = acc
        .checked_add(add)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "frame length overflow"))?;
    if next > MAX_FRAME_BYTES - 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "frame exceeds MAX_FRAME_BYTES ({} > {MAX_FRAME_BYTES})",
                next + 1
            ),
        ));
    }
    Ok(next)
}

fn checked_u32_len(len: usize) -> io::Result<u32> {
    u32::try_from(len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "field length exceeds u32::MAX"))
}

/// Write and flush a framed `Request` (returns error if it exceeds `MAX_FRAME_BYTES`).
pub fn write_request<W: Write>(w: &mut W, req: &Request) -> io::Result<()> {
    let mut buf = Vec::new();
    let ty = encode_request_into(&mut buf, req)?;
    encode_frame(w, ty, &buf)
}

/// Encode a `Request` into `buf` and validate frame bounds without touching any socket.
pub(crate) fn encode_request_into(buf: &mut Vec<u8>, req: &Request) -> io::Result<MsgType> {
    match req {
        Request::ApplyBlock {
            expected_lsn,
            force_snapshot,
            ops,
        } => return encode_apply_block_iter(buf, *expected_lsn, *force_snapshot, ops.iter()),
        Request::GetAt { lsn, keys } => {
            return encode_get_at_iter(buf, None, *lsn, keys.iter().map(Vec::as_slice));
        }
        Request::GetAtFenced {
            coordinator_epoch,
            lsn,
            keys,
        } => {
            return encode_get_at_iter(
                buf,
                Some(*coordinator_epoch),
                *lsn,
                keys.iter().map(Vec::as_slice),
            );
        }
        _ => {}
    }
    let payload_len = match req {
        Request::Probe => 0usize,
        Request::Hello { .. } => 1 + 8 + 4 + 4 + 8 + 8 + 8 + 2 + 8 + 8,
        Request::Truncate { .. } => 8,
        Request::ApplyBlock { .. } | Request::GetAt { .. } | Request::GetAtFenced { .. } => {
            unreachable!()
        }
    };
    buf.clear();
    buf.reserve(payload_len);
    let ty = match req {
        Request::Probe => MsgType::Probe,
        Request::Hello {
            cluster_id,
            shard_id,
            num_shards,
            topology_gen,
            partition,
            coordinator_epoch,
            coordinator_id,
        } => {
            buf.push(WIRE_PROTOCOL_VERSION);
            buf.extend_from_slice(&cluster_id.to_le_bytes());
            buf.extend_from_slice(&shard_id.to_le_bytes());
            buf.extend_from_slice(&num_shards.to_le_bytes());
            buf.extend_from_slice(&topology_gen.to_le_bytes());
            buf.extend_from_slice(&partition.seed_k0.to_le_bytes());
            buf.extend_from_slice(&partition.seed_k1.to_le_bytes());
            buf.extend_from_slice(&partition.prefix_len.to_le_bytes());
            buf.extend_from_slice(&coordinator_epoch.to_le_bytes());
            buf.extend_from_slice(&coordinator_id.to_le_bytes());
            MsgType::Hello
        }
        Request::Truncate { target_lsn } => {
            buf.extend_from_slice(&target_lsn.to_le_bytes());
            MsgType::Truncate
        }
        Request::ApplyBlock { .. } | Request::GetAt { .. } | Request::GetAtFenced { .. } => {
            unreachable!()
        }
    };
    debug_assert_eq!(buf.len(), payload_len);
    Ok(ty)
}

fn encode_apply_block_iter<'a, I>(
    buf: &mut Vec<u8>,
    expected_lsn: u64,
    force_snapshot: bool,
    ops: I,
) -> io::Result<MsgType>
where
    I: ExactSizeIterator<Item = &'a WriteOp> + Clone,
{
    if ops.len() > MAX_APPLY_OPS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "ApplyBlock op count exceeds MAX_APPLY_OPS ({} > {MAX_APPLY_OPS})",
                ops.len()
            ),
        ));
    }
    let count = checked_u32_len(ops.len())?;
    let mut payload_len = 8 + 1 + 4;
    for op in ops.clone() {
        match op {
            WriteOp::Put { key, value } => {
                let _ = checked_u32_len(key.len())?;
                let _ = checked_u32_len(value.len())?;
                payload_len = checked_payload_add(payload_len, 1 + 4)?;
                payload_len = checked_payload_add(payload_len, key.len())?;
                payload_len = checked_payload_add(payload_len, 4)?;
                payload_len = checked_payload_add(payload_len, value.len())?;
            }
            WriteOp::Remove { key } => {
                let _ = checked_u32_len(key.len())?;
                payload_len = checked_payload_add(payload_len, 1 + 4)?;
                payload_len = checked_payload_add(payload_len, key.len())?;
            }
        }
    }
    buf.clear();
    buf.reserve(payload_len);
    buf.extend_from_slice(&expected_lsn.to_le_bytes());
    buf.push(u8::from(force_snapshot));
    buf.extend_from_slice(&count.to_le_bytes());
    for op in ops {
        match op {
            WriteOp::Put { key, value } => {
                buf.push(1);
                buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                buf.extend_from_slice(key);
                buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
                buf.extend_from_slice(value);
            }
            WriteOp::Remove { key } => {
                buf.push(2);
                buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                buf.extend_from_slice(key);
            }
        }
    }
    debug_assert_eq!(buf.len(), payload_len);
    Ok(MsgType::ApplyBlock)
}

fn encode_get_at_iter<'a, I>(
    buf: &mut Vec<u8>,
    fenced_epoch: Option<u64>,
    lsn: u64,
    keys: I,
) -> io::Result<MsgType>
where
    I: ExactSizeIterator<Item = &'a [u8]> + Clone,
{
    if keys.len() > MAX_GET_AT_KEYS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "GetAt key count exceeds MAX_GET_AT_KEYS ({} > {MAX_GET_AT_KEYS})",
                keys.len()
            ),
        ));
    }
    let count = checked_u32_len(keys.len())?;
    let mut payload_len = if fenced_epoch.is_some() {
        8 + 8 + 4
    } else {
        8 + 4
    };
    for k in keys.clone() {
        let _ = checked_u32_len(k.len())?;
        payload_len = checked_payload_add(payload_len, 4)?;
        payload_len = checked_payload_add(payload_len, k.len())?;
    }
    buf.clear();
    buf.reserve(payload_len);
    if let Some(epoch) = fenced_epoch {
        buf.extend_from_slice(&epoch.to_le_bytes());
    }
    buf.extend_from_slice(&lsn.to_le_bytes());
    buf.extend_from_slice(&count.to_le_bytes());
    for k in keys {
        buf.extend_from_slice(&(k.len() as u32).to_le_bytes());
        buf.extend_from_slice(k);
    }
    debug_assert_eq!(buf.len(), payload_len);
    Ok(if fenced_epoch.is_some() {
        MsgType::GetAtFenced
    } else {
        MsgType::GetAt
    })
}

/// Encode an `ApplyBlock` payload from borrowed `&WriteOp` references without touching a socket.
pub(crate) fn encode_apply_block_refs(
    buf: &mut Vec<u8>,
    expected_lsn: u64,
    force_snapshot: bool,
    ops: &[&WriteOp],
) -> io::Result<MsgType> {
    encode_apply_block_iter(buf, expected_lsn, force_snapshot, ops.iter().copied())
}

/// Encode a `GetAt` payload from borrowed key slices without touching a socket.
pub(crate) fn encode_get_at_refs(
    buf: &mut Vec<u8>,
    lsn: u64,
    keys: &[&[u8]],
) -> io::Result<MsgType> {
    encode_get_at_iter(buf, None, lsn, keys.iter().copied())
}

/// Encode a `GetAtFenced` payload from borrowed key slices without touching a socket.
pub(crate) fn encode_get_at_fenced_refs(
    buf: &mut Vec<u8>,
    coordinator_epoch: u64,
    lsn: u64,
    keys: &[&[u8]],
) -> io::Result<MsgType> {
    encode_get_at_iter(buf, Some(coordinator_epoch), lsn, keys.iter().copied())
}

/// Write and flush an `ApplyBlock` frame directly from borrowed `&WriteOp` references.
#[cfg(test)]
pub(crate) fn write_apply_block_refs<W: Write>(
    w: &mut W,
    buf: &mut Vec<u8>,
    expected_lsn: u64,
    force_snapshot: bool,
    ops: &[&WriteOp],
) -> io::Result<()> {
    let ty = encode_apply_block_refs(buf, expected_lsn, force_snapshot, ops)?;
    encode_frame(w, ty, buf)
}

/// Write and flush a `GetAt` frame directly from borrowed key slices.
#[cfg(test)]
pub(crate) fn write_get_at_refs<W: Write>(
    w: &mut W,
    buf: &mut Vec<u8>,
    lsn: u64,
    keys: &[&[u8]],
) -> io::Result<()> {
    let ty = encode_get_at_refs(buf, lsn, keys)?;
    encode_frame(w, ty, buf)
}

/// Read and decode one `Request` (`Ok(None)` on clean EOF).
pub fn read_request<R: Read>(r: &mut R) -> io::Result<Option<Request>> {
    let mut buf = Vec::new();
    match read_borrowed_request_checked(r, &mut buf, |_, _| Ok(()))? {
        FrameRead::Frame(req) => Ok(Some(req.into_owned())),
        FrameRead::Eof => Ok(None),
        FrameRead::IdleTimeout(e) => Err(e),
    }
}

/// Read and decode one `BorrowedRequest` into `buf`, invoking `check_header(msg_type, body_len)`
/// BEFORE resizing `buf` (for early rejection of oversized or unauthorized frames).
///
/// Returns `FrameRead::IdleTimeout` only when a read timeout occurs before any byte of the
/// next frame has been consumed; mid-frame timeouts always return `Err`.
pub(crate) fn read_borrowed_request_checked<'a, R: Read, F: FnOnce(u8, usize) -> io::Result<()>>(
    r: &mut R,
    buf: &'a mut Vec<u8>,
    check_header: F,
) -> io::Result<FrameRead<BorrowedRequest<'a>>> {
    let (ty, payload_len) = match read_frame_into_checked(r, buf, |ty, body_len| {
        // Validate known request types and minimum/exact frame sizes before resizing `buf`
        // or reading payload bytes from the socket.
        match ty {
            1 if body_len != 1 => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid Probe frame length",
                ));
            }
            2 if body_len != 1 + 1 + 8 + 4 + 4 + 8 + 8 + 8 + 2 + 8 + 8 => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid Hello frame length",
                ));
            }
            3 if body_len < APPLY_BLOCK_HEADER_BYTES => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid ApplyBlock frame length",
                ));
            }
            4 if body_len != 1 + 8 => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid Truncate frame length",
                ));
            }
            5 if body_len < GET_AT_HEADER_BYTES => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid GetAt frame length",
                ));
            }
            6 if body_len < GET_AT_FENCED_HEADER_BYTES => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid GetAtFenced frame length",
                ));
            }
            1..=6 => {}
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unknown Request msg_type {ty}"),
                ));
            }
        }
        check_header(ty, body_len)
    })? {
        FrameRead::Frame(f) => f,
        FrameRead::Eof => return Ok(FrameRead::Eof),
        FrameRead::IdleTimeout(e) => return Ok(FrameRead::IdleTimeout(e)),
    };
    let req = decode_borrowed_request(ty, &buf[..payload_len])?;
    Ok(FrameRead::Frame(req))
}

fn decode_borrowed_request<'a>(ty: u8, payload: &'a [u8]) -> io::Result<BorrowedRequest<'a>> {
    let mut c = Cursor::new(payload);
    let req = match ty {
        1 => BorrowedRequest::Probe,
        2 => {
            let version = c.read_u8()?;
            if version != WIRE_PROTOCOL_VERSION {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "unsupported shard wire protocol version {version} (expected {WIRE_PROTOCOL_VERSION})"
                    ),
                ));
            }
            BorrowedRequest::Hello {
                cluster_id: c.read_u64()?,
                shard_id: c.read_u32()?,
                num_shards: c.read_u32()?,
                topology_gen: c.read_u64()?,
                partition: PartitionConfig {
                    seed_k0: c.read_u64()?,
                    seed_k1: c.read_u64()?,
                    prefix_len: c.read_u16()?,
                },
                coordinator_epoch: c.read_u64()?,
                coordinator_id: c.read_u64()?,
            }
        }
        3 => {
            let expected_lsn = c.read_u64()?;
            let force_snapshot = match c.read_u8()? {
                0 => false,
                1 => true,
                v => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid bool {v}"),
                    ));
                }
            };
            let count = c.read_u32()? as usize;
            // Minimum encoded size per op is 5 bytes (1B kind + 4B key_len).
            if count > MAX_APPLY_OPS || count > c.rem() / 5 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "op count exceeds limit or remaining bytes",
                ));
            }
            let mut ops = Vec::with_capacity(count);
            for _ in 0..count {
                match c.read_u8()? {
                    1 => {
                        let key = c.read_slice_u32()?;
                        let value = c.read_slice_u32()?;
                        ops.push(BorrowedWriteOp::Put { key, value });
                    }
                    2 => {
                        let key = c.read_slice_u32()?;
                        ops.push(BorrowedWriteOp::Remove { key });
                    }
                    k => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("invalid WriteOp kind {k}"),
                        ));
                    }
                }
            }
            BorrowedRequest::ApplyBlock {
                expected_lsn,
                force_snapshot,
                ops,
            }
        }
        4 => BorrowedRequest::Truncate {
            target_lsn: c.read_u64()?,
        },
        5 => {
            let lsn = c.read_u64()?;
            let count = c.read_u32()? as usize;
            if count > MAX_GET_AT_KEYS || count > c.rem() / 4 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "key count exceeds limit or remaining bytes",
                ));
            }
            let mut keys = Vec::with_capacity(count);
            for _ in 0..count {
                keys.push(c.read_slice_u32()?);
            }
            BorrowedRequest::GetAt { lsn, keys }
        }
        6 => {
            let coordinator_epoch = c.read_u64()?;
            let lsn = c.read_u64()?;
            let count = c.read_u32()? as usize;
            if count > MAX_GET_AT_KEYS || count > c.rem() / 4 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "key count exceeds limit or remaining bytes",
                ));
            }
            let mut keys = Vec::with_capacity(count);
            for _ in 0..count {
                keys.push(c.read_slice_u32()?);
            }
            BorrowedRequest::GetAtFenced {
                coordinator_epoch,
                lsn,
                keys,
            }
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown Request msg_type {ty}"),
            ));
        }
    };
    c.finish()?;
    Ok(req)
}

/// Result of attempting to encode one present value without reallocating the response buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PushOutcome {
    Pushed,
    TooLarge,
    /// Caller must drop any shard read lock, call [`GetAtOkEncoder::reserve`], and retry.
    NeedReserve(usize),
}

/// Streaming encoder for `Response::GetAtOk` directly into a reusable payload buffer,
/// avoiding per-value `Vec<u8>` allocations and buffer reallocations under shard read locks
/// while enforcing `MAX_FRAME_BYTES`.
pub(crate) struct GetAtOkEncoder<'a> {
    buf: &'a mut Vec<u8>,
}

impl<'a> GetAtOkEncoder<'a> {
    const MAX_PAYLOAD_BYTES: usize = MAX_FRAME_BYTES - 1;

    pub(crate) fn new(buf: &'a mut Vec<u8>, count: usize) -> io::Result<Self> {
        let count_u32 = checked_u32_len(count)?;
        buf.clear();
        buf.reserve(4usize.saturating_add(count).min(Self::MAX_PAYLOAD_BYTES));
        buf.extend_from_slice(&count_u32.to_le_bytes());
        Ok(Self { buf })
    }

    #[inline]
    pub(crate) fn reserve(&mut self, additional: usize) {
        let target = self
            .buf
            .len()
            .saturating_add(additional)
            .min(Self::MAX_PAYLOAD_BYTES);
        if target > self.buf.capacity() {
            // Grow geometrically while capping capacity at `MAX_PAYLOAD_BYTES` (never doubling to 128 MiB).
            let doubled = self.buf.capacity().saturating_mul(2).max(target);
            let capped = doubled.min(Self::MAX_PAYLOAD_BYTES);
            self.buf.reserve_exact(capped - self.buf.len());
        }
    }

    #[inline]
    pub(crate) fn push_none(&mut self) -> bool {
        if self.buf.len() >= Self::MAX_PAYLOAD_BYTES {
            return false;
        }
        self.reserve(1);
        self.buf.push(0);
        true
    }

    /// Encode `Some(value)` if it fits within both `MAX_FRAME_BYTES` and `buf`'s existing spare
    /// capacity (never reallocating while the caller holds a shard read lock).
    #[inline]
    pub(crate) fn push_some_if_fits(&mut self, value: &[u8]) -> PushOutcome {
        let Ok(len_u32) = u32::try_from(value.len()) else {
            return PushOutcome::TooLarge;
        };
        let Some(needed) = 5usize.checked_add(value.len()) else {
            return PushOutcome::TooLarge;
        };
        let Some(next_len) = self.buf.len().checked_add(needed) else {
            return PushOutcome::TooLarge;
        };
        if next_len > Self::MAX_PAYLOAD_BYTES {
            return PushOutcome::TooLarge;
        }
        if self.buf.capacity() - self.buf.len() < needed {
            return PushOutcome::NeedReserve(needed);
        }
        self.buf.push(1);
        self.buf.extend_from_slice(&len_u32.to_le_bytes());
        self.buf.extend_from_slice(value);
        PushOutcome::Pushed
    }
}

/// Write and flush a pre-encoded `GetAtOk` payload built by [`GetAtOkEncoder`].
pub(crate) fn write_get_at_ok_payload<W: Write>(w: &mut W, payload: &[u8]) -> io::Result<()> {
    encode_frame(w, MsgType::GetAtOk, payload)
}

/// Write a `Response` frame (checks `MAX_FRAME_BYTES`).
pub fn write_response<W: Write>(w: &mut W, resp: &Response) -> io::Result<()> {
    let mut buf = Vec::new();
    write_response_into(w, &mut buf, resp)
}

/// Write a `Response` frame, reusing `buf` as scratch space.
pub(crate) fn write_response_into<W: Write>(
    w: &mut W,
    buf: &mut Vec<u8>,
    resp: &Response,
) -> io::Result<()> {
    let payload_len = match resp {
        Response::ProbeOk(_) | Response::HelloOk(_) => 1 + ShardMeta::ENCODED_SIZE + 8 + 8 + 8 + 4,
        Response::ApplyOk { .. } => 8,
        Response::TruncateOk { .. } => 16,
        Response::GetAtOk { values } => {
            let _ = checked_u32_len(values.len())?;
            let mut len = 4usize;
            for v in values {
                match v {
                    None => len = checked_payload_add(len, 1)?,
                    Some(bytes) => {
                        let _ = checked_u32_len(bytes.len())?;
                        len = checked_payload_add(len, 1 + 4)?;
                        len = checked_payload_add(len, bytes.len())?;
                    }
                }
            }
            len
        }
        Response::Err { message, .. } => {
            let _ = checked_u32_len(message.len())?;
            checked_payload_add(1 + 4, message.len())?
        }
    };
    buf.clear();
    buf.reserve(payload_len);
    let ty = match resp {
        Response::ProbeOk(st) => {
            push_status(buf, st);
            MsgType::ProbeOk
        }
        Response::HelloOk(st) => {
            push_status(buf, st);
            MsgType::HelloOk
        }
        Response::ApplyOk { committed_lsn } => {
            buf.extend_from_slice(&committed_lsn.to_le_bytes());
            MsgType::ApplyOk
        }
        Response::TruncateOk {
            current_lsn,
            oldest_recoverable_lsn,
        } => {
            buf.extend_from_slice(&current_lsn.to_le_bytes());
            buf.extend_from_slice(&oldest_recoverable_lsn.to_le_bytes());
            MsgType::TruncateOk
        }
        Response::GetAtOk { values } => {
            buf.extend_from_slice(&(values.len() as u32).to_le_bytes());
            for v in values {
                match v {
                    None => buf.push(0),
                    Some(bytes) => {
                        buf.push(1);
                        buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                        buf.extend_from_slice(bytes);
                    }
                }
            }
            MsgType::GetAtOk
        }
        Response::Err { code, message } => {
            buf.push(*code as u8);
            let b = message.as_bytes();
            buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
            buf.extend_from_slice(b);
            MsgType::Err
        }
    };
    debug_assert_eq!(buf.len(), payload_len);
    encode_frame(w, ty, buf)
}

/// Read and decode one `Response`.
pub fn read_response<R: Read>(r: &mut R) -> io::Result<Response> {
    let mut buf = Vec::new();
    read_response_into(r, &mut buf)
}

/// Read and decode one `Response`, reusing `buf` for the raw frame payload.
pub(crate) fn read_response_into<R: Read>(r: &mut R, buf: &mut Vec<u8>) -> io::Result<Response> {
    let Some((ty, payload_len)) = read_frame_into(r, buf)? else {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "connection closed awaiting response",
        ));
    };
    let mut c = Cursor::new(&buf[..payload_len]);
    let resp = match ty {
        129 => Response::ProbeOk(read_status(&mut c)?),
        130 => Response::HelloOk(read_status(&mut c)?),
        131 => Response::ApplyOk {
            committed_lsn: c.read_u64()?,
        },
        132 => Response::TruncateOk {
            current_lsn: c.read_u64()?,
            oldest_recoverable_lsn: c.read_u64()?,
        },
        133 => {
            let count = c.read_u32()? as usize;
            if count > MAX_GET_AT_KEYS || count > c.rem() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "value count exceeds limit or remaining bytes",
                ));
            }
            let mut values = Vec::with_capacity(count);
            for _ in 0..count {
                match c.read_u8()? {
                    0 => values.push(None),
                    1 => values.push(Some(c.read_vec_u32()?)),
                    v => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("invalid Option tag {v}"),
                        ));
                    }
                }
            }
            Response::GetAtOk { values }
        }
        255 => {
            let code = ErrorCode::from_u8(c.read_u8()?)?;
            let raw_msg = c.read_vec_u32()?;
            let message = String::from_utf8(raw_msg).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "non-UTF8 error message")
            })?;
            Response::Err { code, message }
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown Response msg_type {ty}"),
            ));
        }
    };
    c.finish()?;
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_meta() -> ShardMeta {
        ShardMeta {
            cluster_id: 0x1122_3344_5566_7788,
            shard_id: 2,
            num_shards: 4,
            topology_gen: 3,
            partition: PartitionConfig {
                seed_k0: 0xAAAA_BBBB_CCCC_DDDD,
                seed_k1: 0x0102_0304_0506_0708,
                prefix_len: 16,
            },
            coordinator_epoch: 9,
            last_writer_id: Some(0xDEAD_BEEF_CAFE_BABE),
        }
    }

    fn sample_status() -> ShardStatus {
        ShardStatus {
            meta: sample_meta(),
            current_lsn: 42,
            oldest_recoverable_lsn: 10,
            max_snapshot_end_lsn: 40,
            max_item_bytes: ramdb::DEFAULT_MAX_ITEM_BYTES as u32,
        }
    }

    #[test]
    fn roundtrip_all_requests_and_responses() {
        let reqs = vec![
            Request::Probe,
            Request::Hello {
                cluster_id: 7,
                shard_id: 1,
                num_shards: 4,
                topology_gen: 2,
                partition: sample_meta().partition,
                coordinator_epoch: 5,
                coordinator_id: 0x1234_5678,
            },
            Request::ApplyBlock {
                expected_lsn: 12,
                force_snapshot: true,
                ops: vec![
                    WriteOp::Put {
                        key: b"k1".to_vec(),
                        value: b"v1".to_vec(),
                    },
                    WriteOp::Remove {
                        key: b"k2".to_vec(),
                    },
                ],
            },
            Request::Truncate { target_lsn: 11 },
            Request::GetAt {
                lsn: 12,
                keys: vec![b"a".to_vec(), b"bb".to_vec()],
            },
            Request::GetAtFenced {
                coordinator_epoch: 5,
                lsn: 12,
                keys: vec![b"a".to_vec(), b"bb".to_vec()],
            },
        ];

        for req in reqs {
            let mut wire = Vec::new();
            write_request(&mut wire, &req).unwrap();
            let mut slice = wire.as_slice();
            assert_eq!(read_request(&mut slice).unwrap(), Some(req));
            assert_eq!(read_request(&mut slice).unwrap(), None);
        }

        let resps = vec![
            Response::ProbeOk(sample_status()),
            Response::HelloOk(sample_status()),
            Response::ApplyOk { committed_lsn: 13 },
            Response::TruncateOk {
                current_lsn: 11,
                oldest_recoverable_lsn: 0,
            },
            Response::GetAtOk {
                values: vec![Some(b"val".to_vec()), None, Some(Vec::new())],
            },
            Response::Err {
                code: ErrorCode::Fenced,
                message: "stale coordinator".into(),
            },
            Response::Err {
                code: ErrorCode::IdentityMismatch,
                message: String::new(),
            },
        ];

        for resp in resps {
            let mut wire = Vec::new();
            write_response(&mut wire, &resp).unwrap();
            let mut slice = wire.as_slice();
            assert_eq!(read_response(&mut slice).unwrap(), resp);
        }
    }

    #[test]
    fn reject_malicious_length_and_count_bombs() {
        // body_len = 0 and body_len = MAX_FRAME_BYTES + 1
        for bad_len in [0u32, (MAX_FRAME_BYTES as u32) + 1, u32::MAX] {
            let raw = bad_len.to_le_bytes();
            assert!(read_request(&mut raw.as_slice()).is_err());
            assert!(read_response(&mut raw.as_slice()).is_err());
        }

        // ApplyBlock with ops_count = u32::MAX inside a tiny frame (must reject before alloc).
        let mut payload = Vec::new();
        payload.extend_from_slice(&0u64.to_le_bytes()); // expected_lsn
        payload.push(0); // force_snapshot
        payload.extend_from_slice(&u32::MAX.to_le_bytes()); // ops_count bomb
        let mut wire = Vec::new();
        encode_frame(&mut wire, MsgType::ApplyBlock, &payload).unwrap();
        assert!(read_request(&mut wire.as_slice()).is_err());

        // GetAt with keys_count = u32::MAX.
        let mut payload = Vec::new();
        payload.extend_from_slice(&0u64.to_le_bytes());
        payload.extend_from_slice(&u32::MAX.to_le_bytes());
        let mut wire = Vec::new();
        encode_frame(&mut wire, MsgType::GetAt, &payload).unwrap();
        assert!(read_request(&mut wire.as_slice()).is_err());

        // GetAtOk with values_count = u32::MAX.
        let mut wire = Vec::new();
        encode_frame(&mut wire, MsgType::GetAtOk, &u32::MAX.to_le_bytes()).unwrap();
        assert!(read_response(&mut wire.as_slice()).is_err());

        // Err with invalid UTF-8 message.
        let mut payload = vec![ErrorCode::Invalid as u8];
        payload.extend_from_slice(&2u32.to_le_bytes());
        payload.extend_from_slice(&[0xFF, 0xFE]);
        let mut wire = Vec::new();
        encode_frame(&mut wire, MsgType::Err, &payload).unwrap();
        assert!(read_response(&mut wire.as_slice()).is_err());

        // Trailing bytes on Probe frame.
        let mut wire = Vec::new();
        encode_frame(&mut wire, MsgType::Probe, &[0x01]).unwrap();
        assert!(read_request(&mut wire.as_slice()).is_err());
    }

    #[test]
    fn fuzz_wire_decoders_never_panic() {
        let mut seed: u64 = 0xABCD_EF01_2345_6789;
        let next = |s: &mut u64| -> u64 {
            *s = s.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = *s;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };

        let mut seeds: Vec<Vec<u8>> = Vec::new();
        for req in [
            Request::Probe,
            Request::Hello {
                cluster_id: 1,
                shard_id: 0,
                num_shards: 2,
                topology_gen: 1,
                partition: sample_meta().partition,
                coordinator_epoch: 1,
                coordinator_id: 42,
            },
            Request::ApplyBlock {
                expected_lsn: 1,
                force_snapshot: false,
                ops: vec![
                    WriteOp::Put {
                        key: b"k".to_vec(),
                        value: b"v".to_vec(),
                    },
                    WriteOp::Remove { key: b"r".to_vec() },
                ],
            },
            Request::Truncate { target_lsn: 0 },
            Request::GetAt {
                lsn: 1,
                keys: vec![b"k".to_vec()],
            },
        ] {
            let mut w = Vec::new();
            write_request(&mut w, &req).unwrap();
            seeds.push(w);
        }
        for resp in [
            Response::ProbeOk(sample_status()),
            Response::ApplyOk { committed_lsn: 2 },
            Response::GetAtOk {
                values: vec![Some(b"v".to_vec()), None],
            },
            Response::Err {
                code: ErrorCode::Unavailable,
                message: "err".into(),
            },
        ] {
            let mut w = Vec::new();
            write_response(&mut w, &resp).unwrap();
            seeds.push(w);
        }

        let mut buf = Vec::with_capacity(256);
        for iter in 0..20_000usize {
            buf.clear();
            if iter % 3 != 0 {
                // Mutate a valid framed message (including header length/type/payload).
                let base = &seeds[iter % seeds.len()];
                buf.extend_from_slice(base);
                let flips = 1 + ((next(&mut seed) as usize) % 4);
                for _ in 0..flips {
                    let pos = (next(&mut seed) as usize) % buf.len();
                    buf[pos] ^= (next(&mut seed) as u8).max(1);
                }
                if next(&mut seed) & 3 == 0 && !buf.is_empty() {
                    let cut = (next(&mut seed) as usize) % buf.len();
                    buf.truncate(cut);
                }
            } else {
                // Pure random framed buffer with valid small body_len so parser reaches payload decode.
                let body_len = 1 + ((next(&mut seed) as usize) % 128);
                buf.extend_from_slice(&(body_len as u32).to_le_bytes());
                for _ in 0..body_len {
                    buf.push(next(&mut seed) as u8);
                }
            }
            let _ = read_request(&mut buf.as_slice());
            let _ = read_response(&mut buf.as_slice());
        }
    }

    #[test]
    fn read_request_checked_distinguishes_idle_and_mid_frame_timeouts() {
        use std::collections::VecDeque;
        use std::io::BufReader;

        enum Step {
            Bytes(Vec<u8>),
            Err(io::ErrorKind),
        }

        struct ScriptedReader {
            steps: VecDeque<Step>,
        }

        impl Read for ScriptedReader {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                match self.steps.pop_front() {
                    None => Ok(0),
                    Some(Step::Err(kind)) => Err(io::Error::new(kind, "scripted")),
                    Some(Step::Bytes(mut bytes)) => {
                        let n = bytes.len().min(buf.len());
                        buf[..n].copy_from_slice(&bytes[..n]);
                        if n < bytes.len() {
                            self.steps.push_front(Step::Bytes(bytes.split_off(n)));
                        }
                        Ok(n)
                    }
                }
            }
        }

        let mut probe_wire = Vec::new();
        write_request(&mut probe_wire, &Request::Probe).unwrap();
        let mut trunc_wire = Vec::new();
        write_request(&mut trunc_wire, &Request::Truncate { target_lsn: 7 }).unwrap();

        // 1. Timeout at byte 0 (after an EINTR) -> IdleTimeout, followed by clean Probe & EOF.
        let mut r = BufReader::new(ScriptedReader {
            steps: VecDeque::from([
                Step::Err(io::ErrorKind::Interrupted),
                Step::Err(io::ErrorKind::WouldBlock),
                Step::Bytes(probe_wire.clone()),
            ]),
        });
        let mut req_buf = Vec::new();
        assert!(matches!(
            read_borrowed_request_checked(&mut r, &mut req_buf, |_, _| Ok(())).unwrap(),
            FrameRead::IdleTimeout(e) if e.kind() == io::ErrorKind::WouldBlock
        ));
        assert!(matches!(
            read_borrowed_request_checked(&mut r, &mut req_buf, |_, _| Ok(())).unwrap(),
            FrameRead::Frame(BorrowedRequest::Probe)
        ));
        assert!(matches!(
            read_borrowed_request_checked(&mut r, &mut req_buf, |_, _| Ok(())).unwrap(),
            FrameRead::Eof
        ));

        // 2. Pipelined Frame1 + 2 length bytes of Frame2 in one BufReader fill, then WouldBlock -> Err.
        let mut pipelined = probe_wire.clone();
        pipelined.extend_from_slice(&trunc_wire[..2]);
        let mut r = BufReader::new(ScriptedReader {
            steps: VecDeque::from([Step::Bytes(pipelined), Step::Err(io::ErrorKind::WouldBlock)]),
        });
        assert!(matches!(
            read_borrowed_request_checked(&mut r, &mut req_buf, |_, _| Ok(())).unwrap(),
            FrameRead::Frame(BorrowedRequest::Probe)
        ));
        let err = read_borrowed_request_checked(&mut r, &mut req_buf, |_, _| Ok(())).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        // 3. Timeout after all 4 length bytes (before ty byte) -> Err, not IdleTimeout.
        let mut r = BufReader::new(ScriptedReader {
            steps: VecDeque::from([
                Step::Bytes(trunc_wire[..4].to_vec()),
                Step::Err(io::ErrorKind::TimedOut),
            ]),
        });
        let err = read_borrowed_request_checked(&mut r, &mut req_buf, |_, _| Ok(())).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);

        // 4. Timeout mid-payload (after length + ty + partial payload) -> Err, not IdleTimeout.
        let mut r = BufReader::new(ScriptedReader {
            steps: VecDeque::from([
                Step::Bytes(trunc_wire[..7].to_vec()),
                Step::Err(io::ErrorKind::TimedOut),
            ]),
        });
        let err = read_borrowed_request_checked(&mut r, &mut req_buf, |_, _| Ok(())).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn borrowed_refs_and_get_at_encoder_match_owned_wire_bytes() {
        let ops = vec![
            WriteOp::Put {
                key: b"k1".to_vec(),
                value: b"val1".to_vec(),
            },
            WriteOp::Remove {
                key: b"k2".to_vec(),
            },
        ];
        let op_refs: Vec<&WriteOp> = ops.iter().collect();

        let mut owned_wire = Vec::new();
        write_request(
            &mut owned_wire,
            &Request::ApplyBlock {
                expected_lsn: 9,
                force_snapshot: true,
                ops: ops.clone(),
            },
        )
        .unwrap();

        let mut scratch = Vec::new();
        let mut ref_wire = Vec::new();
        write_apply_block_refs(&mut ref_wire, &mut scratch, 9, true, &op_refs).unwrap();
        assert_eq!(owned_wire, ref_wire);

        let mut read_buf = Vec::new();
        let mut cursor = ref_wire.as_slice();
        match read_borrowed_request_checked(&mut cursor, &mut read_buf, |_, _| Ok(())).unwrap() {
            FrameRead::Frame(BorrowedRequest::ApplyBlock {
                expected_lsn,
                force_snapshot,
                ops: decoded,
            }) => {
                assert_eq!(expected_lsn, 9);
                assert!(force_snapshot);
                assert_eq!(
                    decoded,
                    vec![
                        BorrowedWriteOp::Put {
                            key: b"k1",
                            value: b"val1",
                        },
                        BorrowedWriteOp::Remove { key: b"k2" },
                    ]
                );
            }
            other => panic!("unexpected frame: {other:?}"),
        }

        // GetAt refs wire parity
        let keys = vec![b"a".to_vec(), b"bb".to_vec()];
        let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        owned_wire.clear();
        write_request(
            &mut owned_wire,
            &Request::GetAt {
                lsn: 5,
                keys: keys.clone(),
            },
        )
        .unwrap();
        ref_wire.clear();
        write_get_at_refs(&mut ref_wire, &mut scratch, 5, &key_refs).unwrap();
        assert_eq!(owned_wire, ref_wire);

        // GetAtOkEncoder wire parity and MAX_FRAME_BYTES enforcement
        let vals = vec![Some(b"hello".to_vec()), None, Some(b"".to_vec())];
        owned_wire.clear();
        write_response(
            &mut owned_wire,
            &Response::GetAtOk {
                values: vals.clone(),
            },
        )
        .unwrap();
        let mut enc_buf = Vec::new();
        let mut enc = GetAtOkEncoder::new(&mut enc_buf, vals.len()).unwrap();
        let push_val = |enc: &mut GetAtOkEncoder<'_>, v: &[u8]| match enc.push_some_if_fits(v) {
            PushOutcome::Pushed => true,
            PushOutcome::TooLarge => false,
            PushOutcome::NeedReserve(n) => {
                enc.reserve(n);
                enc.push_some_if_fits(v) == PushOutcome::Pushed
            }
        };
        assert!(push_val(&mut enc, b"hello"));
        assert!(enc.push_none());
        assert!(push_val(&mut enc, b""));
        ref_wire.clear();
        write_get_at_ok_payload(&mut ref_wire, &enc_buf).unwrap();
        assert_eq!(owned_wire, ref_wire);

        let mut rx_buf = Vec::new();
        let mut r = ref_wire.as_slice();
        assert_eq!(
            read_response_into(&mut r, &mut rx_buf).unwrap(),
            Response::GetAtOk { values: vals }
        );

        // Exceeding MAX_FRAME_BYTES returns TooLarge cleanly without growing past cap.
        let mut cap_buf = Vec::new();
        let mut enc = GetAtOkEncoder::new(&mut cap_buf, 64).unwrap();
        let chunk = vec![0xABu8; 4 * 1024 * 1024];
        let mut pushed = 0usize;
        while push_val(&mut enc, &chunk) {
            pushed += 1;
        }
        assert_eq!(pushed, 15);
        assert!(cap_buf.len() < MAX_FRAME_BYTES);
        assert!(
            cap_buf.capacity() <= MAX_FRAME_BYTES,
            "resp_buf capacity grew past MAX_FRAME_BYTES: {}",
            cap_buf.capacity()
        );

        // `push_none` at a capacity boundary above 32 MiB must also stay capped at MAX_FRAME_BYTES.
        let mut boundary_buf = Vec::with_capacity(40 * 1024 * 1024);
        let mut boundary_enc = GetAtOkEncoder::new(&mut boundary_buf, 1).unwrap();
        let fill = vec![0xCDu8; 40 * 1024 * 1024 - 9];
        assert!(push_val(&mut boundary_enc, &fill));
        assert_eq!(boundary_enc.buf.len(), boundary_enc.buf.capacity());
        assert!(boundary_enc.push_none());
        assert!(
            boundary_buf.capacity() <= MAX_FRAME_BYTES,
            "push_none grew resp_buf past MAX_FRAME_BYTES: {}",
            boundary_buf.capacity()
        );

        // Unknown request msg_type is rejected in check_header before reading any body bytes.
        let mut bad_hdr = Vec::new();
        bad_hdr.extend_from_slice(&(1_000_000u32).to_le_bytes());
        bad_hdr.push(99u8);
        let mut r = bad_hdr.as_slice();
        let mut scratch_rx = Vec::new();
        let err =
            read_borrowed_request_checked(&mut r, &mut scratch_rx, |_, _| Ok(())).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(scratch_rx.is_empty());

        // ErrorCode::ResponseTooLarge wire roundtrip.
        let mut resp_wire = Vec::new();
        write_response(
            &mut resp_wire,
            &Response::Err {
                code: ErrorCode::ResponseTooLarge,
                message: "too large".into(),
            },
        )
        .unwrap();
        let mut r = resp_wire.as_slice();
        assert_eq!(
            read_response(&mut r).unwrap(),
            Response::Err {
                code: ErrorCode::ResponseTooLarge,
                message: "too large".into(),
            }
        );

        // Oversized scratch buffers shrink back to MAX_RETAINED_CONN_BUF.
        let mut big_tx = Vec::with_capacity(MAX_RETAINED_CONN_BUF * 2);
        big_tx.extend_from_slice(&[1, 2, 3]);
        trim_tx_buf(&mut big_tx);
        assert!(big_tx.is_empty());
        assert!(big_tx.capacity() <= MAX_RETAINED_CONN_BUF);

        let mut big_rx = vec![0u8; MAX_RETAINED_CONN_BUF + 4096];
        trim_rx_buf(&mut big_rx);
        assert_eq!(big_rx.len(), MAX_RETAINED_CONN_BUF);
        assert!(big_rx.capacity() <= MAX_RETAINED_CONN_BUF);
    }

    #[test]
    fn wire_protocol_version_checked_in_hello_and_status() {
        let hello = Request::Hello {
            cluster_id: 7,
            shard_id: 1,
            num_shards: 4,
            topology_gen: 2,
            partition: PartitionConfig {
                seed_k0: 11,
                seed_k1: 22,
                prefix_len: 0,
            },
            coordinator_epoch: 5,
            coordinator_id: 99,
        };
        let mut wire = Vec::new();
        write_request(&mut wire, &hello).unwrap();
        assert_eq!(wire[4], MsgType::Hello as u8);
        assert_eq!(wire[5], WIRE_PROTOCOL_VERSION);

        for bad_ver in [0u8, WIRE_PROTOCOL_VERSION + 1, u8::MAX] {
            let mut mutated = wire.clone();
            mutated[5] = bad_ver;
            let mut r = mutated.as_slice();
            let err = read_request(&mut r).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert!(
                err.to_string()
                    .contains("unsupported shard wire protocol version")
            );
        }

        // Legacy unversioned Hello (1 byte shorter) must fail header length validation.
        let mut legacy = Vec::new();
        let legacy_body_len = (wire.len() - 4 - 1) as u32;
        legacy.extend_from_slice(&legacy_body_len.to_le_bytes());
        legacy.push(MsgType::Hello as u8);
        legacy.extend_from_slice(&wire[6..]);
        let mut r = legacy.as_slice();
        let err = read_request(&mut r).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        let st = ShardStatus {
            meta: ShardMeta {
                cluster_id: 7,
                shard_id: 1,
                num_shards: 4,
                topology_gen: 2,
                partition: PartitionConfig {
                    seed_k0: 11,
                    seed_k1: 22,
                    prefix_len: 0,
                },
                coordinator_epoch: 5,
                last_writer_id: None,
            },
            current_lsn: 10,
            oldest_recoverable_lsn: 3,
            max_snapshot_end_lsn: 8,
            max_item_bytes: 65_536,
        };
        for resp in [Response::ProbeOk(st), Response::HelloOk(st)] {
            let mut rwire = Vec::new();
            write_response(&mut rwire, &resp).unwrap();
            assert_eq!(rwire[5], WIRE_PROTOCOL_VERSION);
            for bad_ver in [0u8, WIRE_PROTOCOL_VERSION + 1] {
                let mut mutated = rwire.clone();
                mutated[5] = bad_ver;
                let mut r = mutated.as_slice();
                let err = read_response(&mut r).unwrap_err();
                assert_eq!(err.kind(), io::ErrorKind::InvalidData);
                assert!(
                    err.to_string()
                        .contains("unsupported shard wire protocol version")
                );
            }
        }
    }
}
