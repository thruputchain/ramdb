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

use std::io::{self, BufReader, BufWriter};
use std::net::{SocketAddr, TcpStream};
use std::thread;
use std::time::Duration;

use crate::meta::{PartitionConfig, ShardMeta};
use crate::proto::{
    ErrorCode, Request, Response, WriteOp, read_response_into, trim_rx_buf, trim_tx_buf,
    write_apply_block_refs, write_get_at_refs, write_request_into,
};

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

    fn send_and_recv<F>(&mut self, send: F) -> io::Result<Response>
    where
        F: FnOnce(&mut BufWriter<TcpStream>, &mut Vec<u8>) -> io::Result<()>,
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
        let write_res = send(&mut self.writer, &mut self.tx_buf);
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
        self.send_and_recv(|w, buf| write_request_into(w, buf, req))
    }

    fn rpc_apply_block(
        &mut self,
        expected_lsn: u64,
        force_snapshot: bool,
        ops: &[&WriteOp],
    ) -> io::Result<Response> {
        self.send_and_recv(|w, buf| {
            write_apply_block_refs(w, buf, expected_lsn, force_snapshot, ops)
        })
    }

    fn rpc_get_at(&mut self, lsn: u64, keys: &[&[u8]]) -> io::Result<Response> {
        self.send_and_recv(|w, buf| write_get_at_refs(w, buf, lsn, keys))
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
    confirmed_lsn: u64,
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
            max_epoch = max_epoch.max(st.meta.coordinator_epoch);
        }

        // Phase 2: Fence ALL N shards with `new_epoch = max_epoch + 1` in parallel.
        // Because Hello serializes behind any in-flight ApplyBlock on each shard, the
        // returned `current_lsn` is final for every shard once all N HelloOk responses arrive.
        let new_epoch = max_epoch
            .checked_add(1)
            .ok_or_else(|| io::Error::other("coordinator_epoch overflow"))?;
        let fenced = fanout_conns(&mut conns, vec![(); cfg.endpoints.len()], |conn, ()| {
            let req = Request::Hello {
                cluster_id: cfg.cluster_id,
                shard_id: conn.shard_id,
                num_shards,
                topology_gen: cfg.topology_gen,
                partition: cfg.partition,
                coordinator_epoch: new_epoch,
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

        Ok(Self {
            cfg,
            conns,
            coordinator_epoch: new_epoch,
            confirmed_lsn: common_lsn,
            tainted: false,
        })
    }

    /// Cluster-wide confirmed exclusive LSN (safe upper bound for `get_multi_at`).
    pub fn confirmed_lsn(&self) -> u64 {
        self.confirmed_lsn
    }

    /// Active fencing epoch held by this coordinator.
    pub fn coordinator_epoch(&self) -> u64 {
        self.coordinator_epoch
    }

    /// Commit one deterministic block across all `N` shards in parallel (1 RTT + 1 fsync, no 2PC).
    ///
    /// Precondition: the caller has already durably persisted this block's deterministic replay
    /// input in the consensus/block log before invoking `commit_block`.
    ///
    /// On any error (including a lost `ApplyOk`), the commit outcome is uncertain and the
    /// caller MUST drop this coordinator and run [`Coordinator::connect_and_recover`] to
    /// reconcile heights before attempting another block.
    pub fn commit_block(&mut self, ops: &[WriteOp], force_snapshot: bool) -> io::Result<u64> {
        if self.tainted {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "coordinator tainted after failed commit_block; drop and run connect_and_recover",
            ));
        }
        let num_shards = self.conns.len() as u32;
        let expected_lsn = self.confirmed_lsn;
        let target_lsn = expected_lsn
            .checked_add(1)
            .ok_or_else(|| io::Error::other("LSN overflow"))?;

        let mut per_shard: Vec<Vec<&WriteOp>> = vec![Vec::new(); self.conns.len()];
        for op in ops {
            let k = match op {
                WriteOp::Put { key, .. } | WriteOp::Remove { key } => key.as_slice(),
            };
            let sid = self.cfg.partition.shard_for(k, num_shards) as usize;
            per_shard[sid].push(op);
        }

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

        self.confirmed_lsn = target_lsn;
        self.tainted = false;
        Ok(target_lsn)
    }

    /// Perform a globally consistent cross-shard read of `keys` at exact exclusive `lsn`.
    ///
    /// Rejects `lsn > self.confirmed_lsn()` so readers can never observe an unconfirmed
    /// ahead-shard write that might later be rolled back.
    pub fn get_multi_at(&mut self, lsn: u64, keys: &[Vec<u8>]) -> io::Result<Vec<Option<Vec<u8>>>> {
        if lsn > self.confirmed_lsn {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "requested read lsn {lsn} exceeds confirmed_lsn {}",
                    self.confirmed_lsn
                ),
            ));
        }
        if keys.is_empty() {
            return Ok(Vec::new());
        }

        let num_shards = self.conns.len() as u32;
        let mut orig_indices_by_shard: Vec<Vec<usize>> = vec![Vec::new(); self.conns.len()];
        let mut keys_by_shard: Vec<Vec<&[u8]>> = vec![Vec::new(); self.conns.len()];
        for (orig_idx, key) in keys.iter().enumerate() {
            let sid = self.cfg.partition.shard_for(key, num_shards) as usize;
            orig_indices_by_shard[sid].push(orig_idx);
            keys_by_shard[sid].push(key.as_slice());
        }

        let results = fanout_conns(&mut self.conns, keys_by_shard, |conn, shard_keys| {
            if shard_keys.is_empty() {
                return Ok(Vec::new());
            }
            match conn.rpc_get_at(lsn, &shard_keys) {
                Ok(Response::GetAtOk { values }) => Ok(values),
                Ok(Response::Err {
                    code: ErrorCode::ViewExpired,
                    message,
                }) => Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("shard {} view expired: {message}", conn.shard_id),
                )),
                Ok(Response::Err { code, message }) => Err(io::Error::other(format!(
                    "shard {} GetAt error ({code:?}): {message}",
                    conn.shard_id
                ))),
                Ok(other) => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected GetAt response: {other:?}"),
                )),
                Err(e) => Err(e),
            }
        });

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
