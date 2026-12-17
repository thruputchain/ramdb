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

/// Maximum encoded request or response frame body size (64 MiB).
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Maximum operations decoded from a single `ApplyBlock` frame (bounds decode memory amplification).
pub const MAX_APPLY_OPS: usize = 512_000;
/// Maximum keys decoded from a single `GetAt` request (and values in `GetAtOk`).
pub const MAX_GET_AT_KEYS: usize = 256_000;

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MsgType {
    // Requests
    Probe = 1,
    Hello = 2,
    ApplyBlock = 3,
    Truncate = 4,
    GetAt = 5,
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
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown ErrorCode {v}"),
            )),
        }
    }
}

/// One write operation inside an [`Request::ApplyBlock`] batch.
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

fn encode_frame<W: Write>(w: &mut W, ty: MsgType, payload: &[u8]) -> io::Result<()> {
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

fn read_frame<R: Read>(r: &mut R) -> io::Result<Option<(u8, Vec<u8>)>> {
    match read_frame_checked(r, |_, _| Ok(()))? {
        FrameRead::Frame(f) => Ok(Some(f)),
        FrameRead::Eof => Ok(None),
        FrameRead::IdleTimeout(e) => Err(e),
    }
}

fn read_frame_checked<R: Read, F: FnOnce(u8, usize) -> io::Result<()>>(
    r: &mut R,
    check_header: F,
) -> io::Result<FrameRead<(u8, Vec<u8>)>> {
    let mut len_buf = [0u8; 4];
    let mut got = 0usize;
    while got < 4 {
        match r.read(&mut len_buf[got..]) {
            Ok(0) if got == 0 => return Ok(FrameRead::Eof), // clean EOF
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
    let mut payload = vec![0u8; body_len - 1];
    r.read_exact(&mut payload)?;
    Ok(FrameRead::Frame((ty_buf[0], payload)))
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

    fn read_vec_u32(&mut self) -> io::Result<Vec<u8>> {
        let len = self.read_u32()? as usize;
        Ok(self.read_bytes(len)?.to_vec())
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
    dst.extend_from_slice(&st.meta.encode());
    dst.extend_from_slice(&st.current_lsn.to_le_bytes());
    dst.extend_from_slice(&st.oldest_recoverable_lsn.to_le_bytes());
    dst.extend_from_slice(&st.max_snapshot_end_lsn.to_le_bytes());
}

fn read_status(c: &mut Cursor<'_>) -> io::Result<ShardStatus> {
    let raw_meta: [u8; 64] = c.read_bytes(64)?.try_into().unwrap();
    let meta = ShardMeta::decode(&raw_meta)?;
    let current_lsn = c.read_u64()?;
    let oldest_recoverable_lsn = c.read_u64()?;
    let max_snapshot_end_lsn = c.read_u64()?;
    Ok(ShardStatus {
        meta,
        current_lsn,
        oldest_recoverable_lsn,
        max_snapshot_end_lsn,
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

/// Encode a `Request` to bytes (returns error if it exceeds `MAX_FRAME_BYTES`).
pub fn write_request<W: Write>(w: &mut W, req: &Request) -> io::Result<()> {
    let payload_len = match req {
        Request::Probe => 0usize,
        Request::Hello { .. } => 8 + 4 + 4 + 8 + 8 + 8 + 2 + 8,
        Request::ApplyBlock { ops, .. } => {
            let _ = checked_u32_len(ops.len())?;
            let mut len = 8 + 1 + 4;
            for op in ops {
                match op {
                    WriteOp::Put { key, value } => {
                        let _ = checked_u32_len(key.len())?;
                        let _ = checked_u32_len(value.len())?;
                        len = checked_payload_add(len, 1 + 4)?;
                        len = checked_payload_add(len, key.len())?;
                        len = checked_payload_add(len, 4)?;
                        len = checked_payload_add(len, value.len())?;
                    }
                    WriteOp::Remove { key } => {
                        let _ = checked_u32_len(key.len())?;
                        len = checked_payload_add(len, 1 + 4)?;
                        len = checked_payload_add(len, key.len())?;
                    }
                }
            }
            len
        }
        Request::Truncate { .. } => 8,
        Request::GetAt { keys, .. } => {
            let _ = checked_u32_len(keys.len())?;
            let mut len = 8 + 4;
            for k in keys {
                let _ = checked_u32_len(k.len())?;
                len = checked_payload_add(len, 4)?;
                len = checked_payload_add(len, k.len())?;
            }
            len
        }
    };
    let mut buf = Vec::with_capacity(payload_len);
    let ty = match req {
        Request::Probe => MsgType::Probe,
        Request::Hello {
            cluster_id,
            shard_id,
            num_shards,
            topology_gen,
            partition,
            coordinator_epoch,
        } => {
            buf.extend_from_slice(&cluster_id.to_le_bytes());
            buf.extend_from_slice(&shard_id.to_le_bytes());
            buf.extend_from_slice(&num_shards.to_le_bytes());
            buf.extend_from_slice(&topology_gen.to_le_bytes());
            buf.extend_from_slice(&partition.seed_k0.to_le_bytes());
            buf.extend_from_slice(&partition.seed_k1.to_le_bytes());
            buf.extend_from_slice(&partition.prefix_len.to_le_bytes());
            buf.extend_from_slice(&coordinator_epoch.to_le_bytes());
            MsgType::Hello
        }
        Request::ApplyBlock {
            expected_lsn,
            force_snapshot,
            ops,
        } => {
            buf.extend_from_slice(&expected_lsn.to_le_bytes());
            buf.push(u8::from(*force_snapshot));
            buf.extend_from_slice(&(ops.len() as u32).to_le_bytes());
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
            MsgType::ApplyBlock
        }
        Request::Truncate { target_lsn } => {
            buf.extend_from_slice(&target_lsn.to_le_bytes());
            MsgType::Truncate
        }
        Request::GetAt { lsn, keys } => {
            buf.extend_from_slice(&lsn.to_le_bytes());
            buf.extend_from_slice(&(keys.len() as u32).to_le_bytes());
            for k in keys {
                buf.extend_from_slice(&(k.len() as u32).to_le_bytes());
                buf.extend_from_slice(k);
            }
            MsgType::GetAt
        }
    };
    debug_assert_eq!(buf.len(), payload_len);
    encode_frame(w, ty, &buf)
}

/// Read and decode one `Request` (`Ok(None)` on clean EOF).
pub fn read_request<R: Read>(r: &mut R) -> io::Result<Option<Request>> {
    match read_request_checked(r, |_, _| Ok(()))? {
        FrameRead::Frame(req) => Ok(Some(req)),
        FrameRead::Eof => Ok(None),
        FrameRead::IdleTimeout(e) => Err(e),
    }
}

/// Read and decode one `Request`, invoking `check_header(msg_type, body_len)` BEFORE
/// allocating the payload buffer (for early rejection of oversized or unauthorized frames).
///
/// Returns `FrameRead::IdleTimeout` only when a read timeout occurs before any byte of the
/// next frame has been consumed; mid-frame timeouts always return `Err`.
pub(crate) fn read_request_checked<R: Read, F: FnOnce(u8, usize) -> io::Result<()>>(
    r: &mut R,
    check_header: F,
) -> io::Result<FrameRead<Request>> {
    let (ty, payload) = match read_frame_checked(r, |ty, body_len| {
        // Validate exact sizes of fixed-length requests before allocating any payload buffer.
        match ty {
            1 if body_len != 1 => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid Probe frame length",
                ));
            }
            2 if body_len != 1 + 8 + 4 + 4 + 8 + 8 + 8 + 2 + 8 => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid Hello frame length",
                ));
            }
            4 if body_len != 1 + 8 => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid Truncate frame length",
                ));
            }
            _ => {}
        }
        check_header(ty, body_len)
    })? {
        FrameRead::Frame(f) => f,
        FrameRead::Eof => return Ok(FrameRead::Eof),
        FrameRead::IdleTimeout(e) => return Ok(FrameRead::IdleTimeout(e)),
    };
    let mut c = Cursor::new(&payload);
    let req = match ty {
        1 => Request::Probe,
        2 => Request::Hello {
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
        },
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
                        let key = c.read_vec_u32()?;
                        let value = c.read_vec_u32()?;
                        ops.push(WriteOp::Put { key, value });
                    }
                    2 => {
                        let key = c.read_vec_u32()?;
                        ops.push(WriteOp::Remove { key });
                    }
                    k => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("invalid WriteOp kind {k}"),
                        ));
                    }
                }
            }
            Request::ApplyBlock {
                expected_lsn,
                force_snapshot,
                ops,
            }
        }
        4 => Request::Truncate {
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
                keys.push(c.read_vec_u32()?);
            }
            Request::GetAt { lsn, keys }
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown Request msg_type {ty}"),
            ));
        }
    };
    c.finish()?;
    Ok(FrameRead::Frame(req))
}

/// Write a `Response` frame (checks `MAX_FRAME_BYTES`).
pub fn write_response<W: Write>(w: &mut W, resp: &Response) -> io::Result<()> {
    let payload_len = match resp {
        Response::ProbeOk(_) | Response::HelloOk(_) => 64 + 8 + 8 + 8,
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
    let mut buf = Vec::with_capacity(payload_len);
    let ty = match resp {
        Response::ProbeOk(st) => {
            push_status(&mut buf, st);
            MsgType::ProbeOk
        }
        Response::HelloOk(st) => {
            push_status(&mut buf, st);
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
    encode_frame(w, ty, &buf)
}

/// Read and decode one `Response`.
pub fn read_response<R: Read>(r: &mut R) -> io::Result<Response> {
    let Some((ty, payload)) = read_frame(r)? else {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "connection closed awaiting response",
        ));
    };
    let mut c = Cursor::new(&payload);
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
        }
    }

    fn sample_status() -> ShardStatus {
        ShardStatus {
            meta: sample_meta(),
            current_lsn: 42,
            oldest_recoverable_lsn: 10,
            max_snapshot_end_lsn: 40,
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
        assert!(matches!(
            read_request_checked(&mut r, |_, _| Ok(())).unwrap(),
            FrameRead::IdleTimeout(e) if e.kind() == io::ErrorKind::WouldBlock
        ));
        assert!(matches!(
            read_request_checked(&mut r, |_, _| Ok(())).unwrap(),
            FrameRead::Frame(Request::Probe)
        ));
        assert!(matches!(
            read_request_checked(&mut r, |_, _| Ok(())).unwrap(),
            FrameRead::Eof
        ));

        // 2. Pipelined Frame1 + 2 length bytes of Frame2 in one BufReader fill, then WouldBlock -> Err.
        let mut pipelined = probe_wire.clone();
        pipelined.extend_from_slice(&trunc_wire[..2]);
        let mut r = BufReader::new(ScriptedReader {
            steps: VecDeque::from([Step::Bytes(pipelined), Step::Err(io::ErrorKind::WouldBlock)]),
        });
        assert!(matches!(
            read_request_checked(&mut r, |_, _| Ok(())).unwrap(),
            FrameRead::Frame(Request::Probe)
        ));
        let err = read_request_checked(&mut r, |_, _| Ok(())).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        // 3. Timeout after all 4 length bytes (before ty byte) -> Err, not IdleTimeout.
        let mut r = BufReader::new(ScriptedReader {
            steps: VecDeque::from([
                Step::Bytes(trunc_wire[..4].to_vec()),
                Step::Err(io::ErrorKind::TimedOut),
            ]),
        });
        let err = read_request_checked(&mut r, |_, _| Ok(())).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);

        // 4. Timeout mid-payload (after length + ty + partial payload) -> Err, not IdleTimeout.
        let mut r = BufReader::new(ScriptedReader {
            steps: VecDeque::from([
                Step::Bytes(trunc_wire[..7].to_vec()),
                Step::Err(io::ErrorKind::TimedOut),
            ]),
        });
        let err = read_request_checked(&mut r, |_, _| Ok(())).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }
}
