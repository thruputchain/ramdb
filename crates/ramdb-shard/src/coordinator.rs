//! Zero-2PC sharded cluster coordinator.
//!
//! Responsibilities:
//! - Connects to all `N` configured shard endpoints (all shards must be reachable).
//! - Probes every shard, verifies `(cluster_id, shard_id, num_shards, topology_gen, partition)`,
//!   fences all shards with `coordinator_epoch = max_seen + 1`, validates height skew `<= 1`
//!   and rollback floor `oldest_recoverable_lsn <= common_lsn`, and rolls back ahead shards
//!   via `Truncate`.
//! - Commits deterministic blocks in 1 RTT + 1 local fsync per shard (no 2PC).
//!   Callers MUST persist the block to their durable consensus/block log BEFORE calling
//!   [`Coordinator::commit_block`].
//! - Serves globally consistent cross-shard reads at `lsn <= confirmed_lsn` via `GetAt`.

use std::fmt;
use std::io::{self, BufReader, BufWriter};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use crate::meta::{PartitionConfig, ShardMeta};
use crate::proto::{
    APPLY_BLOCK_HEADER_BYTES, ErrorCode, GET_AT_FENCED_HEADER_BYTES, GET_AT_HEADER_BYTES,
    MAX_APPLY_OPS, MAX_FRAME_BYTES, MAX_GET_AT_KEYS, MsgType, Request, Response, ShardStatus,
    WriteOp, apply_op_encoded_bytes, encode_apply_block_refs, encode_frame,
    encode_get_at_fenced_refs, encode_get_at_refs, encode_request_into, read_response_into,
    trim_rx_buf, trim_tx_buf,
};
use crate::server::MAX_EPOCH_JUMP;

/// Cluster topology and endpoint configuration for a [`Coordinator`].
#[derive(Clone, Debug)]
pub struct ClusterConfig {
    pub cluster_id: u64,
    pub topology_gen: u64,
    pub partition: PartitionConfig,
    /// Ordered endpoints for shards `0..N`.
    pub endpoints: Vec<SocketAddr>,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
}

struct ShardConn {
    shard_id: u32,
    reader: BufReader<TcpStream>,
    writer: BufWriter<TcpStream>,
    tx_buf: Vec<u8>,
    rx_buf: Vec<u8>,
    poisoned: bool,
}

impl ShardConn {
    fn connect(
        shard_id: u32,
        addr: SocketAddr,
        connect_timeout: Duration,
        io_timeout: Duration,
    ) -> io::Result<Self> {
        let stream = TcpStream::connect_timeout(&addr, connect_timeout)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(io_timeout))?;
        stream.set_write_timeout(Some(io_timeout))?;
        let r = stream.try_clone()?;
        Ok(Self {
            shard_id,
            reader: BufReader::with_capacity(64 * 1024, r),
            writer: BufWriter::with_capacity(64 * 1024, stream),
            tx_buf: Vec::new(),
            rx_buf: Vec::new(),
            poisoned: false,
        })
    }

    fn send_and_recv<F>(&mut self, encode: F) -> io::Result<Response>
    where
        F: FnOnce(&mut Vec<u8>) -> io::Result<MsgType>,
    {
        if self.poisoned {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                format!(
                    "shard {} connection poisoned by earlier transport error",
                    self.shard_id
                ),
            ));
        }
        // Encode and validate frame bounds BEFORE touching the socket so encode-side
        // `InvalidInput` errors leave the connection unpoisoned.
        let ty = match encode(&mut self.tx_buf) {
            Ok(ty) => ty,
            Err(e) => {
                trim_tx_buf(&mut self.tx_buf);
                return Err(e);
            }
        };
        let write_res = encode_frame(&mut self.writer, ty, &self.tx_buf);
        trim_tx_buf(&mut self.tx_buf);
        if let Err(e) = write_res {
            self.poisoned = true;
            return Err(e);
        }
        let read_res = read_response_into(&mut self.reader, &mut self.rx_buf);
        trim_rx_buf(&mut self.rx_buf);
        match read_res {
            Ok(resp) => Ok(resp),
            Err(e) => {
                self.poisoned = true;
                Err(e)
            }
        }
    }

    fn rpc(&mut self, req: &Request) -> io::Result<Response> {
        self.send_and_recv(|buf| encode_request_into(buf, req))
    }

    fn rpc_apply_block(
        &mut self,
        expected_lsn: u64,
        force_snapshot: bool,
        ops: &[&WriteOp],
    ) -> io::Result<Response> {
        self.send_and_recv(|buf| encode_apply_block_refs(buf, expected_lsn, force_snapshot, ops))
    }

    fn rpc_get_at(&mut self, lsn: u64, keys: &[&[u8]]) -> io::Result<Response> {
        self.send_and_recv(|buf| encode_get_at_refs(buf, lsn, keys))
    }

    fn rpc_get_at_fenced(
        &mut self,
        coordinator_epoch: u64,
        lsn: u64,
        keys: &[&[u8]],
    ) -> io::Result<Response> {
        self.send_and_recv(|buf| encode_get_at_fenced_refs(buf, coordinator_epoch, lsn, keys))
    }

    fn send_get_at_only(
        &mut self,
        fenced_epoch: Option<u64>,
        lsn: u64,
        keys: &[&[u8]],
    ) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                format!(
                    "shard {} connection poisoned by earlier transport error",
                    self.shard_id
                ),
            ));
        }
        let ty = match match fenced_epoch {
            Some(epoch) => encode_get_at_fenced_refs(&mut self.tx_buf, epoch, lsn, keys),
            None => encode_get_at_refs(&mut self.tx_buf, lsn, keys),
        } {
            Ok(ty) => ty,
            Err(e) => {
                trim_tx_buf(&mut self.tx_buf);
                return Err(e);
            }
        };
        // Mark poisoned only once bytes reach the socket until the matching response is fully
        // consumed, so an early transport error never returns a socket with an unread response.
        self.poisoned = true;
        let write_res = encode_frame(&mut self.writer, ty, &self.tx_buf);
        trim_tx_buf(&mut self.tx_buf);
        write_res
    }

    fn recv_response_after_send(&mut self) -> io::Result<Response> {
        let read_res = read_response_into(&mut self.reader, &mut self.rx_buf);
        trim_rx_buf(&mut self.rx_buf);
        match read_res {
            Ok(resp) => {
                self.poisoned = false;
                Ok(resp)
            }
            Err(e) => {
                self.poisoned = true;
                Err(e)
            }
        }
    }
}

/// Run `f(conn, arg)` across all shard connections in parallel using scoped threads, falling
/// back to inline execution on the caller thread for any worker whose OS thread spawn fails.
fn fanout_conns<A, R, F>(conns: &mut [ShardConn], args: Vec<A>, f: F) -> Vec<R>
where
    A: Send,
    R: Send,
    F: Fn(&mut ShardConn, A) -> R + Sync,
{
    debug_assert_eq!(conns.len(), args.len());
    let mut arg_slots: Vec<Option<A>> = args.into_iter().map(Some).collect();
    let mut results: Vec<Option<R>> = (0..conns.len()).map(|_| None).collect();
    let f_ref = &f;
    thread::scope(|s| {
        for ((conn, arg_slot), slot) in conns
            .iter_mut()
            .zip(arg_slots.iter_mut())
            .zip(results.iter_mut())
        {
            let _ = thread::Builder::new().spawn_scoped(s, move || {
                let arg = arg_slot.take().unwrap();
                *slot = Some(f_ref(conn, arg));
            });
        }
    });
    for ((conn, arg_slot), slot) in conns
        .iter_mut()
        .zip(arg_slots.iter_mut())
        .zip(results.iter_mut())
    {
        if slot.is_none() {
            let arg = arg_slot.take().unwrap();
            *slot = Some(f(conn, arg));
        }
    }
    results.into_iter().map(Option::unwrap).collect()
}

/// Active coordinator holding exclusive fenced writer sessions across all `N` shards.
pub struct Coordinator {
    cfg: ClusterConfig,
    conns: Vec<ShardConn>,
    coordinator_epoch: u64,
    confirmed_lsn: Arc<AtomicU64>,
    max_item_bytes: usize,
    tainted: bool,
}

impl Coordinator {
    /// Connect to all `N` shards, verify cluster topology, fence with `max_epoch + 1`,
    /// validate height skew (`<= 1`) and rollback floor, and truncate any 1-block-ahead
    /// shards to `common_lsn = min(shard_lsns)`.
    ///
    /// Returns a coordinator aligned at `confirmed_lsn() == common_lsn`. Callers should
    /// deterministically replay any committed consensus blocks from `common_lsn` onward.
    pub fn connect_and_recover(cfg: ClusterConfig) -> io::Result<Self> {
        Self::connect_and_recover_with_check(cfg, |_| Ok(()))
    }

    /// Like [`Coordinator::connect_and_recover`], but invokes `pre_truncate` after all `N`
    /// shards have been fenced with `Hello` and checked for height skew and rollback floor,
    /// and strictly BEFORE any ahead shard is truncated.
    ///
    /// Returning `Err` from `pre_truncate` aborts recovery before any `Truncate` RPC is sent
    /// (`Hello` has already persisted the new coordinator epoch on each shard).
    pub fn connect_and_recover_with_check<F>(
        cfg: ClusterConfig,
        pre_truncate: F,
    ) -> io::Result<Self>
    where
        F: FnOnce(&[ShardStatus]) -> io::Result<()>,
    {
        Self::connect_and_recover_with_hooks(cfg, 0, |_, _| Ok(()), pre_truncate)
    }

    /// Like [`Coordinator::connect_and_recover_with_check`], additionally identifying this
    /// coordinator with `coordinator_id` in `Hello` (persisted as `SHARD_META.last_writer_id` on
    /// the session's first `ApplyBlock` or `Truncate`) and invoking `pre_hello` with
    /// `(probed_statuses, new_epoch)` after read-only `Probe` verification across all `N` shards
    /// and strictly BEFORE sending `Hello(new_epoch)`.
    ///
    /// If no valid next epoch fits every probed shard's jump limit, recovery stops
    /// before calling `pre_hello` or sending `Hello`.
    /// Returning `Err` from `pre_hello` aborts recovery without modifying any shard.
    pub fn connect_and_recover_with_hooks<F1, F2>(
        cfg: ClusterConfig,
        coordinator_id: u64,
        pre_hello: F1,
        pre_truncate: F2,
    ) -> io::Result<Self>
    where
        F1: FnOnce(&[ShardStatus], u64) -> io::Result<()>,
        F2: FnOnce(&[ShardStatus]) -> io::Result<()>,
    {
        let num_shards = u32::try_from(cfg.endpoints.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many shards"))?;
        if num_shards == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cluster must have at least 1 shard",
            ));
        }

        let mut conns = Vec::with_capacity(cfg.endpoints.len());
        for (i, &addr) in cfg.endpoints.iter().enumerate() {
            conns.push(ShardConn::connect(
                i as u32,
                addr,
                cfg.connect_timeout,
                cfg.io_timeout,
            )?);
        }

        // Phase 1: Read-only Probe across all N shards to verify identity and find max epoch.
        let probed = fanout_conns(
            &mut conns,
            vec![(); cfg.endpoints.len()],
            |conn, ()| match conn.rpc(&Request::Probe) {
                Ok(Response::ProbeOk(st)) => Ok(st),
                Ok(Response::Err { code, message }) => Err(io::Error::other(format!(
                    "shard {} Probe error ({code:?}): {message}",
                    conn.shard_id
                ))),
                Ok(other) => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected Probe response: {other:?}"),
                )),
                Err(e) => Err(e),
            },
        );

        let mut probed_statuses = Vec::with_capacity(conns.len());
        let mut min_epoch = u64::MAX;
        let mut max_epoch = 0u64;
        for (idx, res) in probed.into_iter().enumerate() {
            let st = res?;
            let expected = ShardMeta {
                cluster_id: cfg.cluster_id,
                shard_id: idx as u32,
                num_shards,
                topology_gen: cfg.topology_gen,
                partition: cfg.partition,
                coordinator_epoch: 0,
                last_writer_id: None,
            };
            if !st.meta.matches_topology(&expected) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "shard {idx} topology mismatch: got {:?}, expected {:?}",
                        st.meta, expected
                    ),
                ));
            }
            min_epoch = min_epoch.min(st.meta.coordinator_epoch);
            max_epoch = max_epoch.max(st.meta.coordinator_epoch);
            probed_statuses.push(st);
        }

        // Phase 2: Fence ALL N shards with `new_epoch = max_epoch + 1` in parallel.
        // Because Hello serializes behind any in-flight ApplyBlock on each shard, the
        // returned `current_lsn` is final for every shard once all N HelloOk responses arrive.
        let new_epoch = max_epoch
            .checked_add(1)
            .filter(|&epoch| epoch != u64::MAX)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "coordinator epoch exhausted")
            })?;
        // A partial Hello would advance the highest epoch and widen the gap on every retry.
        if new_epoch - min_epoch > MAX_EPOCH_JUMP {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "coordinator epoch {new_epoch} exceeds the maximum jump of {MAX_EPOCH_JUMP} from the lowest shard epoch {min_epoch}"
                ),
            ));
        }
        pre_hello(&probed_statuses, new_epoch)?;
        let fenced = fanout_conns(&mut conns, vec![(); cfg.endpoints.len()], |conn, ()| {
            let req = Request::Hello {
                cluster_id: cfg.cluster_id,
                shard_id: conn.shard_id,
                num_shards,
                topology_gen: cfg.topology_gen,
                partition: cfg.partition,
                coordinator_epoch: new_epoch,
                coordinator_id,
            };
            match conn.rpc(&req) {
                Ok(Response::HelloOk(st)) => Ok(st),
                Ok(Response::Err { code, message }) => Err(io::Error::other(format!(
                    "shard {} Hello error ({code:?}): {message}",
                    conn.shard_id
                ))),
                Ok(other) => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected Hello response: {other:?}"),
                )),
                Err(e) => Err(e),
            }
        });

        let mut statuses = Vec::with_capacity(conns.len());
        for res in fenced {
            statuses.push(res?);
        }

        // Phase 3: Check height skew <= 1 and verify rollback floor on every ahead shard.
        let common_lsn = statuses.iter().map(|s| s.current_lsn).min().unwrap_or(0);
        let max_lsn = statuses.iter().map(|s| s.current_lsn).max().unwrap_or(0);
        if max_lsn - common_lsn > 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "shard height skew exceeds 1 block (min={common_lsn}, max={max_lsn}); refusing to truncate"
                ),
            ));
        }
        for st in &statuses {
            if st.current_lsn > common_lsn && st.oldest_recoverable_lsn > common_lsn {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "shard {} cannot roll back to {common_lsn}: oldest_recoverable_lsn={}",
                        st.meta.shard_id, st.oldest_recoverable_lsn
                    ),
                ));
            }
        }

        // Caller-supplied recovery precondition check (after fencing, before any truncation).
        pre_truncate(&statuses)?;

        // Phase 4: Truncate any 1-block-ahead shards in parallel to `common_lsn`.
        let needs_trunc: Vec<bool> = statuses
            .iter()
            .map(|s| s.current_lsn > common_lsn)
            .collect();
        let trunc_results = fanout_conns(&mut conns, needs_trunc, |conn, should_trunc| {
            if !should_trunc {
                return Ok(());
            }
            match conn.rpc(&Request::Truncate {
                target_lsn: common_lsn,
            }) {
                Ok(Response::TruncateOk { current_lsn, .. }) if current_lsn == common_lsn => Ok(()),
                Ok(Response::TruncateOk { current_lsn, .. }) => Err(io::Error::other(format!(
                    "shard {} truncated to unexpected lsn {current_lsn}",
                    conn.shard_id
                ))),
                Ok(Response::Err { code, message }) => Err(io::Error::other(format!(
                    "shard {} Truncate error ({code:?}): {message}",
                    conn.shard_id
                ))),
                Ok(other) => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected Truncate response: {other:?}"),
                )),
                Err(e) => Err(e),
            }
        });
        for res in trunc_results {
            res?;
        }

        let max_item_bytes = statuses
            .iter()
            .map(|s| s.max_item_bytes as usize)
            .min()
            .unwrap_or(ramdb::DEFAULT_MAX_ITEM_BYTES);

        Ok(Self {
            cfg,
            conns,
            coordinator_epoch: new_epoch,
            confirmed_lsn: Arc::new(AtomicU64::new(common_lsn)),
            max_item_bytes,
            tainted: false,
        })
    }

    /// Cluster-wide maximum logical item size (`min(shard.max_item_bytes)` observed in `HelloOk`).
    ///
    /// [`Coordinator::validate_block`] and [`Coordinator::commit_block`] enforce this ceiling
    /// across all shards before dispatching any RPC so a single shard's limit cannot cause a
    /// partial commit. When raising or lowering `Config::max_item_bytes` across a cluster, ensure
    /// every shard supports all outstanding logged blocks before replay.
    pub fn max_item_bytes(&self) -> usize {
        self.max_item_bytes
    }

    /// Cluster-wide confirmed exclusive LSN (safe upper bound for `get_multi_at`).
    pub fn confirmed_lsn(&self) -> u64 {
        self.confirmed_lsn.load(Ordering::Acquire)
    }

    /// Shared atomic handle mirroring [`Coordinator::confirmed_lsn`], suitable for bounding a
    /// [`ShardReadPool`] via [`ShardReadPool::with_confirmed_lsn`].
    pub fn confirmed_lsn_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.confirmed_lsn)
    }

    /// Active fencing epoch held by this coordinator.
    pub fn coordinator_epoch(&self) -> u64 {
        self.coordinator_epoch
    }

    /// Validate and partition `ops` against empty keys, [`Coordinator::max_item_bytes`],
    /// `MAX_APPLY_OPS`, and `MAX_FRAME_BYTES` without sending any RPC or tainting the coordinator.
    ///
    /// Call this **before** appending a block to your durable consensus/block log so an invalid
    /// block is never logged and later replayed in a loop.
    pub fn validate_block(&self, ops: &[WriteOp]) -> io::Result<()> {
        let _ = self.prepare_block_ops(ops)?;
        Ok(())
    }

    fn prepare_block_ops<'a>(&self, ops: &'a [WriteOp]) -> io::Result<Vec<Vec<&'a WriteOp>>> {
        let num_shards = self.conns.len() as u32;
        let mut per_shard: Vec<Vec<&'a WriteOp>> = vec![Vec::new(); self.conns.len()];
        let mut per_shard_bytes: Vec<usize> = vec![APPLY_BLOCK_HEADER_BYTES; self.conns.len()];
        for op in ops {
            let (k, val_len) = match op {
                WriteOp::Put { key, value } => (key.as_slice(), Some(value.len())),
                WriteOp::Remove { key } => (key.as_slice(), None),
            };
            if k.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "ApplyBlock key must be non-empty",
                ));
            }
            if !ramdb::format::item_fits(k.len(), val_len.unwrap_or(0), self.max_item_bytes) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "ApplyBlock item exceeds cluster max_item_bytes (key_len={}, val_len={}, max_item_bytes={})",
                        k.len(),
                        val_len.unwrap_or(0),
                        self.max_item_bytes
                    ),
                ));
            }
            let sid = self.cfg.partition.shard_for(k, num_shards) as usize;
            per_shard[sid].push(op);
            if per_shard[sid].len() > MAX_APPLY_OPS {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "shard {sid} ApplyBlock op count exceeds MAX_APPLY_OPS ({MAX_APPLY_OPS})"
                    ),
                ));
            }
            let op_bytes = apply_op_encoded_bytes(k.len(), val_len);
            let next_bytes = per_shard_bytes[sid].saturating_add(op_bytes);
            if next_bytes > MAX_FRAME_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "shard {sid} ApplyBlock frame exceeds MAX_FRAME_BYTES ({next_bytes} > {MAX_FRAME_BYTES})"
                    ),
                ));
            }
            per_shard_bytes[sid] = next_bytes;
        }
        Ok(per_shard)
    }

    /// Commit one deterministic block across all `N` shards in parallel (1 RTT + 1 fsync, no 2PC).
    ///
    /// Precondition: the caller has already validated the block (via [`Coordinator::validate_block`])
    /// and durably persisted its deterministic replay input in the consensus/block log before
    /// invoking `commit_block`.
    ///
    /// Local pre-dispatch validation errors (`io::ErrorKind::InvalidInput` for empty keys,
    /// items exceeding [`Coordinator::max_item_bytes`], or per-shard frame/op caps) are rejected
    /// before touching any socket and do **not** taint the coordinator. On any post-dispatch error
    /// (including a lost `ApplyOk`), the commit outcome is uncertain, the coordinator is tainted,
    /// and the caller MUST drop this coordinator and run [`Coordinator::connect_and_recover`] to
    /// reconcile heights before attempting another block.
    pub fn commit_block(&mut self, ops: &[WriteOp], force_snapshot: bool) -> io::Result<u64> {
        if self.tainted || self.conns.iter().any(|c| c.poisoned) {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "coordinator tainted or connection poisoned; drop and run connect_and_recover",
            ));
        }
        let expected_lsn = self.confirmed_lsn.load(Ordering::Relaxed);
        let target_lsn = expected_lsn
            .checked_add(1)
            .ok_or_else(|| io::Error::other("LSN overflow"))?;

        let per_shard = self.prepare_block_ops(ops)?;

        // Mark tainted before dispatching ApplyBlock; clear only once all N shards confirm
        // `target_lsn` so a partial failure can never lead to a second divergent commit.
        self.tainted = true;

        let results = fanout_conns(&mut self.conns, per_shard, |conn, shard_ops| {
            match conn.rpc_apply_block(expected_lsn, force_snapshot, &shard_ops) {
                Ok(Response::ApplyOk { committed_lsn }) => Ok(committed_lsn),
                Ok(Response::Err { code, message }) => Err(io::Error::other(format!(
                    "shard {} ApplyBlock error ({code:?}): {message}",
                    conn.shard_id
                ))),
                Ok(other) => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected ApplyBlock response: {other:?}"),
                )),
                Err(e) => Err(e),
            }
        });

        for (idx, res) in results.into_iter().enumerate() {
            let lsn = res?;
            if lsn != target_lsn {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("shard {idx} returned committed_lsn {lsn}, expected {target_lsn}"),
                ));
            }
        }

        self.confirmed_lsn.store(target_lsn, Ordering::Release);
        self.tainted = false;
        Ok(target_lsn)
    }

    /// Perform a globally consistent cross-shard read of `keys` at exact exclusive `lsn`.
    ///
    /// Rejects `lsn > self.confirmed_lsn()` so readers can never observe an unconfirmed
    /// ahead-shard write that might later be rolled back. Large per-shard key batches are
    /// automatically chunked within `MAX_GET_AT_KEYS` and `MAX_FRAME_BYTES`, and bisected
    /// if a response exceeds `MAX_FRAME_BYTES`.
    pub fn get_multi_at(&mut self, lsn: u64, keys: &[Vec<u8>]) -> io::Result<Vec<Option<Vec<u8>>>> {
        if self.tainted || self.conns.iter().any(|c| c.poisoned) {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "coordinator tainted or connection poisoned; drop and run connect_and_recover",
            ));
        }
        let confirmed = self.confirmed_lsn.load(Ordering::Acquire);
        if lsn > confirmed {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("requested read lsn {lsn} exceeds confirmed_lsn {confirmed}"),
            ));
        }
        if keys.is_empty() {
            return Ok(Vec::new());
        }

        let num_shards = self.conns.len() as u32;
        let mut orig_indices_by_shard: Vec<Vec<usize>> = vec![Vec::new(); self.conns.len()];
        let mut keys_by_shard: Vec<Vec<&[u8]>> = vec![Vec::new(); self.conns.len()];
        for (orig_idx, key) in keys.iter().enumerate() {
            let Some(key_wire) = key.len().checked_add(4) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "key length overflow",
                ));
            };
            if GET_AT_HEADER_BYTES.saturating_add(key_wire) > MAX_FRAME_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("single GetAt key exceeds MAX_FRAME_BYTES ({MAX_FRAME_BYTES})"),
                ));
            }
            let sid = self.cfg.partition.shard_for(key, num_shards) as usize;
            orig_indices_by_shard[sid].push(orig_idx);
            keys_by_shard[sid].push(key.as_slice());
        }

        fn query_conn_chunk(
            conn: &mut ShardConn,
            lsn: u64,
            chunk: &[&[u8]],
        ) -> io::Result<Vec<Option<Vec<u8>>>> {
            match conn.rpc_get_at(lsn, chunk) {
                Ok(Response::GetAtOk { values }) => {
                    if values.len() != chunk.len() {
                        conn.poisoned = true;
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "shard {} GetAt value count mismatch (got {}, expected {})",
                                conn.shard_id,
                                values.len(),
                                chunk.len()
                            ),
                        ));
                    }
                    Ok(values)
                }
                Ok(Response::Err {
                    code: ErrorCode::ViewExpired,
                    message,
                }) => Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("shard {} view expired: {message}", conn.shard_id),
                )),
                Ok(Response::Err {
                    code: ErrorCode::ResponseTooLarge,
                    ..
                }) if chunk.len() > 1 => {
                    let mid = chunk.len() / 2;
                    let mut left = query_conn_chunk(conn, lsn, &chunk[..mid])?;
                    let right = query_conn_chunk(conn, lsn, &chunk[mid..])?;
                    left.extend(right);
                    Ok(left)
                }
                Ok(Response::Err { code, message }) => Err(io::Error::other(format!(
                    "shard {} GetAt error ({code:?}): {message}",
                    conn.shard_id
                ))),
                Ok(other) => {
                    conn.poisoned = true;
                    Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unexpected GetAt response: {other:?}"),
                    ))
                }
                Err(e) => Err(e),
            }
        }

        let results = fanout_conns(
            &mut self.conns,
            keys_by_shard,
            |conn, shard_keys| -> io::Result<Vec<Option<Vec<u8>>>> {
                if shard_keys.is_empty() {
                    return Ok(Vec::new());
                }
                let mut shard_out = Vec::with_capacity(shard_keys.len());
                let mut start = 0usize;
                while start < shard_keys.len() {
                    let mut end = start;
                    let mut frame_bytes = GET_AT_HEADER_BYTES;
                    while end < shard_keys.len() && (end - start) < MAX_GET_AT_KEYS {
                        let key_wire = shard_keys[end].len() + 4;
                        if frame_bytes.saturating_add(key_wire) > MAX_FRAME_BYTES {
                            break;
                        }
                        frame_bytes += key_wire;
                        end += 1;
                    }
                    let vals = query_conn_chunk(conn, lsn, &shard_keys[start..end])?;
                    shard_out.extend(vals);
                    start = end;
                }
                Ok(shard_out)
            },
        );

        let mut out: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
        for (orig_indices, res) in orig_indices_by_shard.into_iter().zip(results) {
            let vals = res?;
            if vals.len() != orig_indices.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "GetAt value count mismatch",
                ));
            }
            for (orig_idx, val) in orig_indices.into_iter().zip(vals) {
                out[orig_idx] = val;
            }
        }
        Ok(out)
    }
}

/// Errors returned by [`ShardReadPool`] point-in-time reads.
#[derive(Debug)]
pub enum ReadAtError {
    /// One or more shards already evicted `lsn` from their `ReadView` ring.
    ViewExpired(String),
    /// Requested `lsn` exceeds a shard's current committed LSN.
    FutureLsn(String),
    /// The shard's persisted `coordinator_epoch` advanced past this read pool's fencing epoch.
    Fenced(String),
    /// Transport, framing, or unexpected shard RPC failure.
    Io(io::Error),
}

impl fmt::Display for ReadAtError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ViewExpired(msg) => write!(f, "shard view expired: {msg}"),
            Self::FutureLsn(msg) => write!(f, "requested future LSN: {msg}"),
            Self::Fenced(msg) => write!(f, "shard read fenced: {msg}"),
            Self::Io(e) => write!(f, "shard read I/O error: {e}"),
        }
    }
}

impl std::error::Error for ReadAtError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for ReadAtError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

fn is_closed_socket_error(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::UnexpectedEof
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
    )
}

struct PoolSlot {
    idle: Vec<ShardConn>,
    total_open: usize,
    max_conns: usize,
}

struct ShardPool {
    expected_meta: ShardMeta,
    fenced_epoch: Option<u64>,
    addr: SocketAddr,
    connect_timeout: Duration,
    io_timeout: Duration,
    mu: Mutex<PoolSlot>,
    cv: Condvar,
}

struct PooledConn<'a> {
    pool: &'a ShardPool,
    conn: Option<ShardConn>,
    was_idle: bool,
}

impl Drop for PooledConn<'_> {
    fn drop(&mut self) {
        let mut slot = self.pool.mu.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(conn) = self.conn.take()
            && !conn.poisoned
        {
            slot.idle.push(conn);
        } else {
            slot.total_open = slot.total_open.saturating_sub(1);
        }
        self.pool.cv.notify_one();
    }
}

impl ShardPool {
    fn connect_verified(&self) -> io::Result<ShardConn> {
        let mut conn = ShardConn::connect(
            self.expected_meta.shard_id,
            self.addr,
            self.connect_timeout,
            self.io_timeout,
        )?;
        match conn.rpc(&Request::Probe)? {
            Response::ProbeOk(st) => {
                if !st.meta.matches_topology(&self.expected_meta) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "shard {} read-pool topology mismatch: got {:?}, expected {:?}",
                            self.expected_meta.shard_id, st.meta, self.expected_meta
                        ),
                    ));
                }
                Ok(conn)
            }
            Response::Err { code, message } => Err(io::Error::other(format!(
                "shard {} read-pool Probe error ({code:?}): {message}",
                self.expected_meta.shard_id
            ))),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected read-pool Probe response: {other:?}"),
            )),
        }
    }

    fn checkout(&self) -> io::Result<PooledConn<'_>> {
        {
            let mut slot = self.mu.lock().unwrap();
            loop {
                if let Some(conn) = slot.idle.pop() {
                    return Ok(PooledConn {
                        pool: self,
                        conn: Some(conn),
                        was_idle: true,
                    });
                }
                if slot.total_open < slot.max_conns {
                    slot.total_open += 1;
                    break;
                }
                slot = self.cv.wait(slot).unwrap();
            }
        }

        // Connect and verify shard identity outside the pool lock.
        match self.connect_verified() {
            Ok(conn) => Ok(PooledConn {
                pool: self,
                conn: Some(conn),
                was_idle: false,
            }),
            Err(e) => {
                let mut slot = self.mu.lock().unwrap_or_else(|e| e.into_inner());
                slot.total_open = slot.total_open.saturating_sub(1);
                self.cv.notify_one();
                Err(e)
            }
        }
    }

    /// Bypass idle sockets (evicting stale LIFO idle entries since the newest idle socket was
    /// already closed by the peer) and open a fresh identity-verified socket under `max_conns`.
    fn checkout_fresh(&self) -> io::Result<PooledConn<'_>> {
        let stale: Vec<ShardConn> = {
            let mut slot = self.mu.lock().unwrap();
            let drained = std::mem::take(&mut slot.idle);
            slot.total_open = slot.total_open.saturating_sub(drained.len());
            if !drained.is_empty() {
                self.cv.notify_all();
            }
            while slot.total_open >= slot.max_conns {
                if let Some(evicted) = slot.idle.pop() {
                    slot.total_open = slot.total_open.saturating_sub(1);
                    drop(evicted);
                    break;
                }
                slot = self.cv.wait(slot).unwrap();
            }
            slot.total_open += 1;
            drained
        };
        drop(stale);

        match self.connect_verified() {
            Ok(conn) => Ok(PooledConn {
                pool: self,
                conn: Some(conn),
                was_idle: false,
            }),
            Err(e) => {
                let mut slot = self.mu.lock().unwrap_or_else(|e| e.into_inner());
                slot.total_open = slot.total_open.saturating_sub(1);
                self.cv.notify_one();
                Err(e)
            }
        }
    }

    fn query_chunk(
        &self,
        lsn: u64,
        keys: &[&[u8]],
        start_fresh: bool,
    ) -> Result<Vec<Option<Vec<u8>>>, ReadAtError> {
        let mut use_fresh = start_fresh;
        loop {
            let mut pooled = if use_fresh {
                self.checkout_fresh()?
            } else {
                self.checkout()?
            };
            let was_idle = pooled.was_idle;
            let conn = pooled.conn.as_mut().unwrap();
            let resp = match self.fenced_epoch {
                Some(epoch) => conn.rpc_get_at_fenced(epoch, lsn, keys),
                None => conn.rpc_get_at(lsn, keys),
            };
            match resp {
                Ok(Response::GetAtOk { values }) => {
                    if values.len() != keys.len() {
                        pooled.conn.as_mut().unwrap().poisoned = true;
                        return Err(ReadAtError::Io(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "shard {} GetAt value count mismatch (got {}, expected {})",
                                self.expected_meta.shard_id,
                                values.len(),
                                keys.len()
                            ),
                        )));
                    }
                    return Ok(values);
                }
                Ok(Response::Err {
                    code: ErrorCode::ViewExpired,
                    message,
                }) => {
                    return Err(ReadAtError::ViewExpired(format!(
                        "shard {}: {message}",
                        self.expected_meta.shard_id
                    )));
                }
                Ok(Response::Err {
                    code: ErrorCode::FutureLsn,
                    message,
                }) => {
                    return Err(ReadAtError::FutureLsn(format!(
                        "shard {}: {message}",
                        self.expected_meta.shard_id
                    )));
                }
                Ok(Response::Err {
                    code: ErrorCode::Fenced,
                    message,
                }) => {
                    return Err(ReadAtError::Fenced(format!(
                        "shard {}: {message}",
                        self.expected_meta.shard_id
                    )));
                }
                Ok(Response::Err {
                    code: ErrorCode::ResponseTooLarge,
                    ..
                }) if keys.len() > 1 => {
                    // Response exceeded MAX_FRAME_BYTES: bisect at the exact same pinned LSN.
                    drop(pooled);
                    let mid = keys.len() / 2;
                    let mut left = self.query_chunk(lsn, &keys[..mid], false)?;
                    let right = self.query_chunk(lsn, &keys[mid..], false)?;
                    left.extend(right);
                    return Ok(left);
                }
                Ok(Response::Err { code, message }) => {
                    return Err(ReadAtError::Io(io::Error::other(format!(
                        "shard {} GetAt error ({code:?}): {message}",
                        self.expected_meta.shard_id
                    ))));
                }
                Ok(other) => {
                    pooled.conn.as_mut().unwrap().poisoned = true;
                    return Err(ReadAtError::Io(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unexpected GetAt response: {other:?}"),
                    )));
                }
                Err(e) => {
                    drop(pooled);
                    if was_idle && !use_fresh && is_closed_socket_error(&e) {
                        use_fresh = true;
                        continue;
                    }
                    return Err(ReadAtError::Io(e));
                }
            }
        }
    }

    fn query_keys(&self, lsn: u64, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, ReadAtError> {
        self.query_keys_with_fresh(lsn, keys, false)
    }

    fn query_keys_with_fresh(
        &self,
        lsn: u64,
        keys: &[&[u8]],
        start_fresh: bool,
    ) -> Result<Vec<Option<Vec<u8>>>, ReadAtError> {
        let header_bytes = if self.fenced_epoch.is_some() {
            GET_AT_FENCED_HEADER_BYTES
        } else {
            GET_AT_HEADER_BYTES
        };
        let mut out = Vec::with_capacity(keys.len());
        let mut start = 0usize;
        let mut fresh = start_fresh;
        while start < keys.len() {
            let mut end = start;
            let mut frame_bytes = header_bytes;
            while end < keys.len() && (end - start) < MAX_GET_AT_KEYS {
                let Some(key_wire) = keys[end].len().checked_add(4) else {
                    return Err(ReadAtError::Io(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "key length overflow",
                    )));
                };
                if frame_bytes.saturating_add(key_wire) > MAX_FRAME_BYTES {
                    if end == start {
                        return Err(ReadAtError::Io(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            format!("single GetAt key exceeds MAX_FRAME_BYTES ({MAX_FRAME_BYTES})"),
                        )));
                    }
                    break;
                }
                frame_bytes += key_wire;
                end += 1;
            }
            let chunk_vals = self.query_chunk(lsn, &keys[start..end], fresh)?;
            fresh = false;
            out.extend(chunk_vals);
            start = end;
        }
        Ok(out)
    }
}

/// Concurrent sessionless read connection pool (`Send + Sync`) for point-in-time `GetAt` reads
/// across all `N` shards without blocking on [`Coordinator`]'s writer mutex.
///
/// Single-shard reads execute inline on the caller thread with zero thread spawns; multi-shard
/// reads run the first shard inline and fan out remaining shards on scoped helper threads.
///
/// Call [`ShardReadPool::with_confirmed_lsn`] with [`Coordinator::confirmed_lsn_handle`] (or an
/// equivalent shared bound) to reject `lsn > confirmed_lsn` locally with
/// [`ReadAtError::FutureLsn`] before hitting the network; without a bound, callers must only
/// request LSNs confirmed across all shards so they never observe an unconfirmed ahead-shard
/// write that might later be rolled back.
pub struct ShardReadPool {
    cfg: ClusterConfig,
    pools: Vec<ShardPool>,
    confirmed_lsn: Option<Arc<AtomicU64>>,
}

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ShardReadPool>();
};

impl ShardReadPool {
    /// Create a lazy read connection pool capped at `max_conns_per_shard` concurrent TCP
    /// connections per shard.
    pub fn new(cfg: ClusterConfig, max_conns_per_shard: usize) -> io::Result<Self> {
        Self::new_internal(cfg, max_conns_per_shard, None)
    }

    /// Create a lazy read connection pool whose reads are fenced at `coordinator_epoch`
    /// (`GetAtFenced`). A read returns [`ReadAtError::Fenced`] if a shard it contacts
    /// reports an active epoch greater than `coordinator_epoch`.
    pub fn new_fenced(
        cfg: ClusterConfig,
        max_conns_per_shard: usize,
        coordinator_epoch: u64,
    ) -> io::Result<Self> {
        Self::new_internal(cfg, max_conns_per_shard, Some(coordinator_epoch))
    }

    /// Attach a shared `confirmed_lsn` upper bound (typically from
    /// [`Coordinator::confirmed_lsn_handle`]) so any read with `lsn > bound` is rejected locally
    /// with [`ReadAtError::FutureLsn`] before contacting any shard.
    pub fn with_confirmed_lsn(mut self, bound: Arc<AtomicU64>) -> Self {
        self.confirmed_lsn = Some(bound);
        self
    }

    #[inline]
    fn check_confirmed_lsn(&self, lsn: u64) -> Result<(), ReadAtError> {
        if let Some(ref bound) = self.confirmed_lsn {
            let confirmed = bound.load(Ordering::Acquire);
            if lsn > confirmed {
                return Err(ReadAtError::FutureLsn(format!(
                    "requested read lsn {lsn} exceeds confirmed_lsn {confirmed}"
                )));
            }
        }
        Ok(())
    }

    fn new_internal(
        cfg: ClusterConfig,
        max_conns_per_shard: usize,
        fenced_epoch: Option<u64>,
    ) -> io::Result<Self> {
        let num_shards = u32::try_from(cfg.endpoints.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many shards"))?;
        if num_shards == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cluster must have at least 1 shard",
            ));
        }
        if max_conns_per_shard == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_conns_per_shard must be >= 1",
            ));
        }
        let pools = cfg
            .endpoints
            .iter()
            .enumerate()
            .map(|(i, &addr)| ShardPool {
                expected_meta: ShardMeta {
                    cluster_id: cfg.cluster_id,
                    shard_id: i as u32,
                    num_shards,
                    topology_gen: cfg.topology_gen,
                    partition: cfg.partition,
                    coordinator_epoch: 0,
                    last_writer_id: None,
                },
                fenced_epoch,
                addr,
                connect_timeout: cfg.connect_timeout,
                io_timeout: cfg.io_timeout,
                mu: Mutex::new(PoolSlot {
                    idle: Vec::new(),
                    total_open: 0,
                    max_conns: max_conns_per_shard,
                }),
                cv: Condvar::new(),
            })
            .collect();
        Ok(Self {
            cfg,
            pools,
            confirmed_lsn: None,
        })
    }

    /// Read a single `key` at exact exclusive `lsn` inline on the caller thread (zero thread spawns).
    pub fn get_at(&self, lsn: u64, key: &[u8]) -> Result<Option<Vec<u8>>, ReadAtError> {
        self.check_confirmed_lsn(lsn)?;
        let sid = self.cfg.partition.shard_for(key, self.pools.len() as u32) as usize;
        let mut vals = self.pools[sid].query_keys(lsn, &[key])?;
        Ok(vals.pop().flatten())
    }

    /// Read `keys` at exact exclusive `lsn`, preserving input order.
    ///
    /// Executes inline when all keys map to a single shard; fans out across scoped helper threads
    /// only for the remaining shards when multiple shards are touched.
    pub fn get_multi_at(
        &self,
        lsn: u64,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<Vec<u8>>>, ReadAtError> {
        self.check_confirmed_lsn(lsn)?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        if keys.len() == 1 {
            return Ok(vec![self.get_at(lsn, keys[0])?]);
        }

        let num_shards = self.pools.len() as u32;
        let mut orig_indices_by_shard: Vec<Vec<usize>> = vec![Vec::new(); self.pools.len()];
        let mut keys_by_shard: Vec<Vec<&[u8]>> = vec![Vec::new(); self.pools.len()];
        for (orig_idx, &key) in keys.iter().enumerate() {
            let sid = self.cfg.partition.shard_for(key, num_shards) as usize;
            orig_indices_by_shard[sid].push(orig_idx);
            keys_by_shard[sid].push(key);
        }

        let active_shards: Vec<usize> = keys_by_shard
            .iter()
            .enumerate()
            .filter_map(|(sid, ks)| (!ks.is_empty()).then_some(sid))
            .collect();

        let mut out: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
        if active_shards.len() == 1 {
            let sid = active_shards[0];
            let vals = self.pools[sid].query_keys(lsn, &keys_by_shard[sid])?;
            for (&orig_idx, val) in orig_indices_by_shard[sid].iter().zip(vals) {
                out[orig_idx] = val;
            }
            return Ok(out);
        }

        // Fast pipelined path for small multi-shard requests: check out connections in strictly
        // ascending shard order (deadlock-free), write all K requests before reading responses
        // so all K shards execute in parallel with zero OS thread spawns.
        const PIPELINE_MAX_REQ_BYTES: usize = 32 * 1024;
        let header_bytes = if self.pools[0].fenced_epoch.is_some() {
            GET_AT_FENCED_HEADER_BYTES
        } else {
            GET_AT_HEADER_BYTES
        };
        let can_pipeline = active_shards.iter().all(|&sid| {
            let ks = &keys_by_shard[sid];
            if ks.len() > MAX_GET_AT_KEYS {
                return false;
            }
            let mut bytes = header_bytes;
            for &k in ks {
                bytes = bytes.saturating_add(4).saturating_add(k.len());
                if bytes > PIPELINE_MAX_REQ_BYTES {
                    return false;
                }
            }
            true
        });

        if can_pipeline {
            return self.get_multi_at_pipelined(
                lsn,
                &active_shards,
                &keys_by_shard,
                &orig_indices_by_shard,
                out,
            );
        }

        type ShardReadResult = Result<Vec<Option<Vec<u8>>>, ReadAtError>;
        let mut results: Vec<Option<ShardReadResult>> =
            (0..active_shards.len()).map(|_| None).collect();
        let mut unspawned: Vec<usize> = Vec::new();

        thread::scope(|s| {
            let (first_res, rest_res) = results.split_first_mut().unwrap();
            for (offset, (&sid, slot)) in active_shards[1..]
                .iter()
                .zip(rest_res.iter_mut())
                .enumerate()
            {
                let pool = &self.pools[sid];
                let shard_keys = &keys_by_shard[sid];
                if thread::Builder::new()
                    .name("ramdb-shard-read".into())
                    .spawn_scoped(s, move || {
                        *slot = Some(pool.query_keys(lsn, shard_keys));
                    })
                    .is_err()
                {
                    unspawned.push(offset + 1);
                }
            }
            let first_sid = active_shards[0];
            *first_res = Some(self.pools[first_sid].query_keys(lsn, &keys_by_shard[first_sid]));
        });

        for idx in unspawned {
            let sid = active_shards[idx];
            results[idx] = Some(self.pools[sid].query_keys(lsn, &keys_by_shard[sid]));
        }

        for (&sid, res_opt) in active_shards.iter().zip(results) {
            let vals = res_opt.unwrap()?;
            for (&orig_idx, val) in orig_indices_by_shard[sid].iter().zip(vals) {
                out[orig_idx] = val;
            }
        }
        Ok(out)
    }

    fn get_multi_at_pipelined(
        &self,
        lsn: u64,
        active_shards: &[usize],
        keys_by_shard: &[Vec<&[u8]>],
        orig_indices_by_shard: &[Vec<usize>],
        mut out: Vec<Option<Vec<u8>>>,
    ) -> Result<Vec<Option<Vec<u8>>>, ReadAtError> {
        // `active_shards` is strictly ascending (`0 < 1 < ... < N-1`), eliminating circular wait
        // across concurrent callers checking out connections from multiple shard pools.
        let mut conns: Vec<Option<PooledConn<'_>>> = Vec::with_capacity(active_shards.len());
        for &sid in active_shards {
            conns.push(Some(self.pools[sid].checkout()?));
        }

        let mut sent = vec![false; active_shards.len()];
        let mut fallback_shards: Vec<(usize, bool)> = Vec::new();
        for (i, &sid) in active_shards.iter().enumerate() {
            let fenced_epoch = self.pools[sid].fenced_epoch;
            let pooled = conns[i].as_mut().unwrap();
            let was_idle = pooled.was_idle;
            let conn = pooled.conn.as_mut().unwrap();
            match conn.send_get_at_only(fenced_epoch, lsn, &keys_by_shard[sid]) {
                Ok(()) => sent[i] = true,
                Err(e) => {
                    conns[i] = None;
                    if was_idle && is_closed_socket_error(&e) {
                        fallback_shards.push((sid, true));
                    } else {
                        return Err(ReadAtError::Io(e));
                    }
                }
            }
        }

        for (i, &sid) in active_shards.iter().enumerate() {
            if !sent[i] {
                continue;
            }
            let pooled = conns[i].as_mut().unwrap();
            let was_idle = pooled.was_idle;
            let resp = pooled.conn.as_mut().unwrap().recv_response_after_send();
            match resp {
                Ok(Response::GetAtOk { values }) => {
                    if values.len() != keys_by_shard[sid].len() {
                        pooled.conn.as_mut().unwrap().poisoned = true;
                        return Err(ReadAtError::Io(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "shard {sid} GetAt value count mismatch (got {}, expected {})",
                                values.len(),
                                keys_by_shard[sid].len()
                            ),
                        )));
                    }
                    for (&orig_idx, val) in orig_indices_by_shard[sid].iter().zip(values) {
                        out[orig_idx] = val;
                    }
                }
                Ok(Response::Err {
                    code: ErrorCode::ViewExpired,
                    message,
                }) => {
                    return Err(ReadAtError::ViewExpired(format!("shard {sid}: {message}")));
                }
                Ok(Response::Err {
                    code: ErrorCode::FutureLsn,
                    message,
                }) => {
                    return Err(ReadAtError::FutureLsn(format!("shard {sid}: {message}")));
                }
                Ok(Response::Err {
                    code: ErrorCode::Fenced,
                    message,
                }) => {
                    return Err(ReadAtError::Fenced(format!("shard {sid}: {message}")));
                }
                Ok(Response::Err {
                    code: ErrorCode::ResponseTooLarge,
                    ..
                }) if keys_by_shard[sid].len() > 1 => {
                    conns[i] = None;
                    fallback_shards.push((sid, false));
                }
                Ok(Response::Err { code, message }) => {
                    return Err(ReadAtError::Io(io::Error::other(format!(
                        "shard {sid} GetAt error ({code:?}): {message}"
                    ))));
                }
                Ok(other) => {
                    pooled.conn.as_mut().unwrap().poisoned = true;
                    return Err(ReadAtError::Io(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unexpected GetAt response: {other:?}"),
                    )));
                }
                Err(e) => {
                    conns[i] = None;
                    if was_idle && is_closed_socket_error(&e) {
                        fallback_shards.push((sid, true));
                    } else {
                        return Err(ReadAtError::Io(e));
                    }
                }
            }
        }
        drop(conns);

        for (sid, start_fresh) in fallback_shards {
            let vals =
                self.pools[sid].query_keys_with_fresh(lsn, &keys_by_shard[sid], start_fresh)?;
            for (&orig_idx, val) in orig_indices_by_shard[sid].iter().zip(vals) {
                out[orig_idx] = val;
            }
        }
        Ok(out)
    }
}
