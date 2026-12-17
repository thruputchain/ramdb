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

fn read_frame<R: Read>(r: &mut R) -> io::Result<Option<(u8, Vec<u8>)>> {
    let mut len_buf = [0u8; 4];
    let mut got = 0usize;
    while got < 4 {
        match r.read(&mut len_buf[got..]) {
            Ok(0) if got == 0 => return Ok(None), // clean EOF
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated frame length",
                ));
            }
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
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
    let mut payload = vec![0u8; body_len - 1];
    r.read_exact(&mut payload)?;
    Ok(Some((ty_buf[0], payload)))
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
    let Some((ty, payload)) = read_frame(r)? else {
        return Ok(None);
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
            if count > c.rem() / 5 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "op count exceeds remaining bytes",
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
            if count > c.rem() / 4 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "key count exceeds remaining bytes",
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
    Ok(Some(req))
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
            if count > c.rem() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "value count exceeds remaining bytes",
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
