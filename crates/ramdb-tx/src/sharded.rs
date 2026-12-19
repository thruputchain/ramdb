//! Disaggregated sharded backend (`ShardedBackend`) backed by a `ramdb-shard` cluster,
//! the TC durable redo log (`tc_log`), and an optional pipelined async redo shipper +
//! short-horizon MVCC overlay (`overlay`).

use std::collections::{HashMap, VecDeque};
use std::io::{self, Write as _};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::{self, JoinHandle};

use ramdb::TornTailReason;
use ramdb::format::MAX_CHUNK_BYTES;
use ramdb_shard::proto::{
    APPLY_BLOCK_HEADER_BYTES, MAX_APPLY_OPS, MAX_FRAME_BYTES, apply_op_encoded_bytes,
};
use ramdb_shard::{
    ClusterConfig, Coordinator, PartitionConfig, ReadAtError, ShardReadPool,
    WriteOp as ShardWriteOp,
};

use crate::commit::{BatchExecution, CommitQueue, PendingCommit, ReplySlot, TxDecision};
use crate::conflict::ConflictTable;
use crate::error::{Result, TxError};
use crate::overlay::{OverlaySnapshot, TcOverlay};
use crate::tc_log::TcLog;

/// Default maximum in-flight epochs buffered between TC redo-log persistence and shard
/// confirmation in pipelined async shipping mode.
pub const DEFAULT_MAX_INFLIGHT_EPOCHS: usize = 64;
/// Upper bound enforced by [`ShardedTxConfig::validate`] on
/// [`ShardedTxConfig::read_pool_conns_per_shard`] (`DEFAULT_MAX_CONNECTIONS / 2` = `128`),
/// leaving connection headroom on each shard for the active writer session, a takeover TC's
/// `Probe`/`Hello`, and operator tools.
pub const MAX_READ_POOL_CONNS_PER_SHARD: usize = ramdb_shard::server::DEFAULT_MAX_CONNECTIONS / 2;

/// Configuration for opening a disaggregated [`crate::TxEngine`] backed by a `ramdb-shard`
/// cluster and a local TC durable redo log.
#[derive(Clone, Debug)]
pub struct ShardedTxConfig {
    /// Target `ramdb-shard` cluster topology, partition function, endpoints, and timeouts.
    pub cluster: ClusterConfig,
    /// Maximum logical item size enforced on `Tx::put`/`Tx::remove` (`24 + key_len + val_len`).
    /// Must be in `25..=ramdb::format::MAX_CHUNK_BYTES` and should not exceed the
    /// `ramdb::Config::max_item_bytes` configured on the shard servers.
    pub max_item_bytes: usize,
    /// Maximum concurrent TCP read connections pooled per shard (default `32`; must be in
    /// `1..=MAX_READ_POOL_CONNS_PER_SHARD`, i.e., `1..=128`, leaving headroom under
    /// `ramdb_shard::server::DEFAULT_MAX_CONNECTIONS` for the active writer session and a
    /// takeover TC's `Probe`/`Hello`).
    ///
    /// Note: [`ShardedTxConfig::validate`] checks against `DEFAULT_MAX_CONNECTIONS`, not each
    /// shard server's runtime-configured `max_connections`. If shard servers are started with a
    /// smaller `max_connections` via `ShardServer::start_with_limits`, lower this setting to match.
    pub read_pool_conns_per_shard: usize,
    /// Roll over the TC redo log to a new `.tlog` segment after this many bytes (default `64 MiB`).
    pub tc_log_segment_bytes: u64,
    /// On macOS: `true` (default) uses `F_FULLFSYNC` (`File::sync_all`) for the TC redo log;
    /// `false` uses `fsync` (`File::sync_data`). On Linux, `fdatasync` is used for appends.
    pub full_fsync: bool,
    /// Maximum epochs allowed to be TC-durable in the short-horizon MVCC overlay while awaiting
    /// asynchronous shard confirmation (default `0`, synchronous shard-fenced mode).
    ///
    /// - `0` (default): wait synchronously for `Coordinator::commit_block` on every group-commit
    ///   batch and serve all non-write-set reads via fenced shard `GetAtFenced` RPCs.
    /// - `> 0` (for example [`DEFAULT_MAX_INFLIGHT_EPOCHS`]): enable Deuteronomy pipelined async
    ///   redo shipping. Commits acknowledge once durable in the TC redo log, in-flight keys are
    ///   served from the TC MVCC overlay, and a background thread ships epochs to all shards in
    ///   LSN order.
    ///
    /// **Operational requirements for `max_inflight_epochs > 0`:**
    /// 1. Single-TC exclusivity must be enforced above the TC redo log (for example via single-host
    ///    `TC_LOCK`, an external lease, or a replicated TC log). Because async commits acknowledge
    ///    on local `TcLog` sync and hot reads hit the TC overlay without contacting shards, a
    ///    second TC that fences the shards using a different `tc_wal_dir` will not fence this TC
    ///    until the background shipper observes `ErrorCode::Fenced`.
    /// 2. Configure shard servers with `ring_capacity > max_inflight_epochs` so readers pinned at
    ///    `dc_base` do not observe spurious [`TxError::SnapshotExpired`] while the pipeline drains.
    /// 3. Memory scales roughly with `max_inflight_epochs × avg_epoch_bytes × 2` (in-flight
    ///    overlay entries plus cloned shipping payloads queued for the background shipper, plus
    ///    any epochs pinned by long-lived open transactions).
    pub max_inflight_epochs: usize,
}

impl ShardedTxConfig {
    /// Build a [`ShardedTxConfig`] with sensible defaults for `cluster` (synchronous shard-fenced
    /// mode, `max_inflight_epochs = 0`).
    pub fn new(cluster: ClusterConfig) -> Self {
        Self {
            cluster,
            max_item_bytes: ramdb::DEFAULT_MAX_ITEM_BYTES,
            read_pool_conns_per_shard: 32,
            tc_log_segment_bytes: 64 * 1024 * 1024,
            full_fsync: true,
            max_inflight_epochs: 0,
        }
    }

    /// Validate sharded configuration parameters.
    pub fn validate(&self) -> Result<()> {
        if self.cluster.endpoints.is_empty() {
            return Err(TxError::InvalidArgument(
                "cluster must have at least 1 shard endpoint".into(),
            ));
        }
        if u32::try_from(self.cluster.endpoints.len()).is_err() {
            return Err(TxError::InvalidArgument("too many shard endpoints".into()));
        }
        if self.read_pool_conns_per_shard == 0
            || self.read_pool_conns_per_shard > MAX_READ_POOL_CONNS_PER_SHARD
        {
            return Err(TxError::InvalidArgument(format!(
                "read_pool_conns_per_shard must be in 1..={MAX_READ_POOL_CONNS_PER_SHARD}"
            )));
        }
        if self.tc_log_segment_bytes < 4096 {
            return Err(TxError::InvalidArgument(
                "tc_log_segment_bytes must be >= 4096".into(),
            ));
        }
        if self.max_item_bytes < 25 || self.max_item_bytes > MAX_CHUNK_BYTES {
            return Err(TxError::InvalidArgument(format!(
                "max_item_bytes must be in 25..={MAX_CHUNK_BYTES}"
            )));
        }
        Ok(())
    }
}

struct ShipJob {
    target_lsn: u64,
    ops: Vec<ShardWriteOp>,
}

struct ShipQueue {
    jobs: VecDeque<ShipJob>,
    stop_and_drain: bool,
}

struct AsyncShipper {
    queue: Arc<(Mutex<ShipQueue>, Condvar)>,
    join: JoinHandle<()>,
}

pub(crate) struct ShardedState {
    /// Owned inline when `max_inflight_epochs == 0` (sync mode); moved into the background
    /// shipper thread by `start_shipper` when `max_inflight_epochs > 0`.
    pub(crate) coordinator: Option<Coordinator>,
    pub(crate) tc_log: TcLog,
    pub(crate) conflict_table: ConflictTable,
    pub(crate) current_lsn: u64,
    pub(crate) tc_gc_failures: u64,
    pub(crate) last_tc_gc_error: Option<String>,
}

pub(crate) struct ShardedBackend {
    pub(crate) num_shards: u32,
    pub(crate) partition: PartitionConfig,
    pub(crate) max_inflight_epochs: usize,
    pub(crate) overlay: Arc<TcOverlay>,
    pub(crate) read_pool: ShardReadPool,
    pub(crate) state: Mutex<ShardedState>,
    shipper: OnceLock<AsyncShipper>,
    pub(crate) torn_tail_bytes_truncated: u64,
    pub(crate) torn_tail_reason: Option<TornTailReason>,
}

impl Drop for ShardedBackend {
    fn drop(&mut self) {
        if let Some(sh) = self.shipper.take() {
            {
                let (mu, cv) = &*sh.queue;
                let mut q = mu.lock().unwrap_or_else(|e| e.into_inner());
                q.stop_and_drain = true;
                cv.notify_all();
            }
            let _ = sh.join.join();
            // Run one final opportunistic TC redo-log GC up to the last shard-confirmed LSN.
            let confirmed = self.overlay.dc_confirmed_lsn();
            if let Ok(mut st) = self.state.lock() {
                match st.tc_log.confirm_and_gc(confirmed) {
                    Ok(_) => st.last_tc_gc_error = None,
                    Err(e) => {
                        st.tc_gc_failures += 1;
                        st.last_tc_gc_error = Some(e.to_string());
                        log_tc_gc_error(&e);
                    }
                }
            }
        }
    }
}

/// Publish fail-stop poison from the background shipper into `commit_mu` and `poisoned` strictly
/// BEFORE waking any backpressured leader waiting on `TcOverlay`, preserving the first poison
/// reason recorded on the engine.
fn poison_from_shipper(
    commit_mu: &Mutex<CommitQueue>,
    poisoned: &AtomicBool,
    overlay: &TcOverlay,
    reason: &str,
) {
    let msg = {
        let mut q = commit_mu.lock().unwrap_or_else(|e| e.into_inner());
        if q.poisoned.is_none() {
            q.poisoned = Some(reason.to_string());
        }
        poisoned.store(true, Ordering::Release);
        q.poisoned.clone().unwrap()
    };
    overlay.mark_poisoned(&msg);
}

impl ShardedBackend {
    pub(crate) fn open(
        tc_wal_dir: &Path,
        sharded_cfg: ShardedTxConfig,
        conflict_table: ConflictTable,
    ) -> Result<Self> {
        sharded_cfg.validate()?;
        let num_shards = u32::try_from(sharded_cfg.cluster.endpoints.len()).unwrap();
        let partition = sharded_cfg.cluster.partition;
        let max_inflight_epochs = sharded_cfg.max_inflight_epochs;

        let mut tc_log = TcLog::open(
            tc_wal_dir,
            &sharded_cfg.cluster,
            sharded_cfg.tc_log_segment_bytes,
            sharded_cfg.full_fsync,
        )?;
        let tc_wal_lsn = tc_log.current_lsn();
        let tc_gc_base = tc_log.gc_base_lsn();
        let tc_id = tc_log.tc_id();
        let tc_meta_persisted = tc_log.meta_persisted();
        let torn_tail_bytes_truncated = tc_log.torn_tail_bytes_truncated;
        let torn_tail_reason = tc_log.torn_tail_reason;

        // Check shard max_item_bytes, probed LSN bounds, and last-writer continuity BEFORE Hello
        // (read-only Probe) so a misconfigured or stale TC fails without fencing anyone. Then
        // fence all N shards with `tc_id` and re-check exact post-Hello LSN bounds and
        // `last_writer_id` strictly BEFORE any ahead shard is truncated and BEFORE any deferred
        // TC log mutation hits disk.
        let check_last_writer = |statuses: &[ramdb_shard::ShardStatus]| -> io::Result<()> {
            if tc_meta_persisted
                && let Some(s) = statuses
                    .iter()
                    .find(|s| matches!(s.meta.last_writer_id, Some(w) if w != tc_id))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "shard {} history was modified by a different coordinator (shard last_writer_id={:?}, TC_META tc_id={:#018x}, shard lsn={}); refusing to reopen stale TC log",
                        s.meta.shard_id, s.meta.last_writer_id, tc_id, s.current_lsn
                    ),
                ));
            }
            Ok(())
        };
        let tc_max_item_bytes = sharded_cfg.max_item_bytes;
        let mut invalid_arg: Option<String> = None;
        let coord_res = Coordinator::connect_and_recover_with_hooks(
            sharded_cfg.cluster.clone(),
            tc_id,
            |probed, _new_epoch| {
                let min_shard_max = probed
                    .iter()
                    .map(|s| s.max_item_bytes as usize)
                    .min()
                    .unwrap_or(0);
                if tc_max_item_bytes > min_shard_max {
                    let msg = format!(
                        "ShardedTxConfig::max_item_bytes ({tc_max_item_bytes}) exceeds minimum shard max_item_bytes ({min_shard_max})"
                    );
                    invalid_arg = Some(msg.clone());
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, msg));
                }
                let probe_max_lsn = probed.iter().map(|s| s.current_lsn).max().unwrap_or(0);
                if probe_max_lsn > tc_wal_lsn {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "cluster shard height ({probe_max_lsn}) exceeds TC redo log LSN ({tc_wal_lsn}); refusing to fence cluster"
                        ),
                    ));
                }
                let probe_common_lsn = probed.iter().map(|s| s.current_lsn).min().unwrap_or(0);
                // At most one block can be in flight, so if even `probe_common_lsn + 1 < tc_gc_base`
                // the cluster cannot possibly reach `tc_gc_base` by the time Hello runs.
                if probe_common_lsn.saturating_add(1) < tc_gc_base {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "cluster common_lsn ({probe_common_lsn}) is below TC redo log gc_base_lsn ({tc_gc_base}); refusing to fence cluster"
                        ),
                    ));
                }
                check_last_writer(probed)?;
                Ok(())
            },
            |statuses| {
                check_last_writer(statuses)?;
                let common_lsn = statuses.iter().map(|s| s.current_lsn).min().unwrap_or(0);
                let max_lsn = statuses.iter().map(|s| s.current_lsn).max().unwrap_or(0);
                if max_lsn > tc_wal_lsn {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "cluster shard height ({max_lsn}) exceeds TC redo log LSN ({tc_wal_lsn}); refusing to truncate"
                        ),
                    ));
                }
                if common_lsn < tc_gc_base {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "cluster common_lsn ({common_lsn}) is below TC redo log gc_base_lsn ({tc_gc_base}); refusing to truncate"
                        ),
                    ));
                }
                Ok(())
            },
        );
        let mut coordinator = match coord_res {
            Ok(c) => c,
            Err(e) => {
                if let Some(msg) = invalid_arg {
                    return Err(TxError::InvalidArgument(msg));
                }
                return Err(TxError::Storage(ramdb::Error::Io(e)));
            }
        };

        // Apply any deferred TC log mutations (including genesis TC_META creation) and fsync
        // recovered segments BEFORE shard replay.
        tc_log.finalize_after_fence()?;

        let common_lsn = coordinator.confirmed_lsn();
        assert!(common_lsn >= tc_gc_base && common_lsn <= tc_wal_lsn);

        // Deterministically replay any epochs committed to the TC redo log that had not yet been
        // confirmed across all shards before the crash.
        if common_lsn < tc_wal_lsn {
            let replay_epochs = tc_log.load_epochs_after(common_lsn)?;
            for (expected_target_lsn, ops) in replay_epochs {
                let committed = coordinator
                    .commit_block(&ops, false)
                    .map_err(|e| TxError::Storage(ramdb::Error::Io(e)))?;
                assert_eq!(
                    committed, expected_target_lsn,
                    "TC replay committed unexpected LSN {committed}, expected {expected_target_lsn}"
                );
            }
        }

        let current_lsn = coordinator.confirmed_lsn();
        assert_eq!(current_lsn, tc_wal_lsn);

        // Opportunistic GC of any closed segments already confirmed by all shards.
        let mut init_tc_gc_failures = 0u64;
        let mut init_last_tc_gc_error = None;
        if let Err(e) = tc_log.confirm_and_gc(current_lsn) {
            init_tc_gc_failures = 1;
            init_last_tc_gc_error = Some(e.to_string());
            log_tc_gc_error(&e);
        }

        let read_pool = ShardReadPool::new_fenced(
            sharded_cfg.cluster,
            sharded_cfg.read_pool_conns_per_shard,
            coordinator.coordinator_epoch(),
        )
        .map_err(|e| TxError::Storage(ramdb::Error::Io(e)))?
        .with_confirmed_lsn(coordinator.confirmed_lsn_handle());

        Ok(Self {
            num_shards,
            partition,
            max_inflight_epochs,
            overlay: Arc::new(TcOverlay::new(current_lsn, max_inflight_epochs)),
            read_pool,
            state: Mutex::new(ShardedState {
                coordinator: Some(coordinator),
                tc_log,
                conflict_table,
                current_lsn,
                tc_gc_failures: init_tc_gc_failures,
                last_tc_gc_error: init_last_tc_gc_error,
            }),
            shipper: OnceLock::new(),
            torn_tail_bytes_truncated,
            torn_tail_reason,
        })
    }

    /// Launch the background redo shipper thread when `max_inflight_epochs > 0`.
    /// Must be called once during `TxEngine::open_sharded` before returning the engine to callers.
    pub(crate) fn start_shipper(
        &self,
        commit_mu: Arc<Mutex<CommitQueue>>,
        poisoned: Arc<AtomicBool>,
    ) -> Result<()> {
        if self.max_inflight_epochs == 0 {
            return Ok(());
        }
        let mut coordinator = self
            .state
            .lock()
            .unwrap()
            .coordinator
            .take()
            .expect("coordinator must be present before starting shipper");

        let queue = Arc::new((
            Mutex::new(ShipQueue {
                jobs: VecDeque::new(),
                stop_and_drain: false,
            }),
            Condvar::new(),
        ));
        let q_worker = Arc::clone(&queue);
        let overlay = Arc::clone(&self.overlay);

        let join = thread::Builder::new()
            .name("ramdb-tx-ship".into())
            .spawn(move || {
                // RAII guard ensures any unexpected unwind poisons both the engine and the overlay
                // (unblocking any backpressured commit leader) without holding an Arc<EngineInner>.
                struct ShipperGuard {
                    commit_mu: Arc<Mutex<CommitQueue>>,
                    poisoned: Arc<AtomicBool>,
                    overlay: Arc<TcOverlay>,
                    disarmed: bool,
                }
                impl Drop for ShipperGuard {
                    fn drop(&mut self) {
                        if !self.disarmed {
                            poison_from_shipper(
                                &self.commit_mu,
                                &self.poisoned,
                                &self.overlay,
                                "async redo shipper panicked",
                            );
                        }
                    }
                }
                let mut guard = ShipperGuard {
                    commit_mu: Arc::clone(&commit_mu),
                    poisoned: Arc::clone(&poisoned),
                    overlay: Arc::clone(&overlay),
                    disarmed: false,
                };

                loop {
                    let job = {
                        let (mu, cv) = &*q_worker;
                        let mut q = mu.lock().unwrap();
                        loop {
                            if let Some(j) = q.jobs.pop_front() {
                                break Some(j);
                            }
                            if q.stop_and_drain {
                                break None;
                            }
                            q = cv.wait(q).unwrap();
                        }
                    };
                    let Some(job) = job else {
                        break;
                    };

                    match coordinator.commit_block(&job.ops, false) {
                        Ok(committed_lsn) => {
                            assert_eq!(
                                committed_lsn, job.target_lsn,
                                "async shipper committed unexpected LSN"
                            );
                            overlay.confirm_dc_epoch(committed_lsn);
                        }
                        Err(e) => {
                            let reason = format!(
                                "async shard commit_block failed at LSN {}: {e}",
                                job.target_lsn
                            );
                            poison_from_shipper(&commit_mu, &poisoned, &overlay, &reason);
                            break;
                        }
                    }
                }

                guard.disarmed = true;
            })
            .map_err(|e| TxError::Storage(ramdb::Error::Io(e)))?;

        self.shipper
            .set(AsyncShipper { queue, join })
            .ok()
            .expect("async shipper already started");
        Ok(())
    }

    #[inline]
    pub(crate) fn snapshot(&self) -> Arc<OverlaySnapshot> {
        self.overlay.snapshot()
    }

    #[inline]
    pub(crate) fn lsns(&self) -> (u64, u64) {
        self.overlay.lsns()
    }

    pub(crate) fn tc_gc_status(&self) -> (u64, Option<String>) {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        (st.tc_gc_failures, st.last_tc_gc_error.clone())
    }

    pub(crate) fn mark_poisoned(&self, reason: &str) {
        self.overlay.mark_poisoned(reason);
    }

    /// Validate that a single transaction's write set fits within per-shard wire limits
    /// (`MAX_APPLY_OPS`, `MAX_FRAME_BYTES`) and the TC redo log frame cap. Called at the
    /// `Tx::commit` boundary before enqueuing so oversized transactions fail immediately without
    /// consuming queue capacity or being masked by retryable OCC conflicts.
    pub(crate) fn check_tx_limits(&self, writes: &[(Vec<u8>, Option<Vec<u8>>)]) -> Result<()> {
        check_single_tx_shard_limits(writes, self.partition, self.num_shards)
            .map_err(TxError::LimitExceeded)
    }

    pub(crate) fn get_at(
        &self,
        lsn: u64,
        key: &[u8],
    ) -> std::result::Result<Option<Vec<u8>>, ReadAtError> {
        self.read_pool.get_at(lsn, key)
    }

    pub(crate) fn get_multi_at(
        &self,
        lsn: u64,
        keys: &[&[u8]],
    ) -> std::result::Result<Vec<Option<Vec<u8>>>, ReadAtError> {
        self.read_pool.get_multi_at(lsn, keys)
    }

    pub(crate) fn execute_batch(
        &self,
        batch: Vec<PendingCommit>,
        tx_committed: &AtomicU64,
        tx_conflicts: &AtomicU64,
        batches_committed: &AtomicU64,
    ) -> BatchExecution {
        let mut st = self.state.lock().unwrap();

        // In async shipping mode, apply backpressure BEFORE OCC validation so we fail fast if
        // the background shipper poisoned the engine and never stamp ConflictTable on a blocked
        // or failed batch.
        if self.max_inflight_epochs > 0
            && let Err(reason) = self.overlay.wait_for_inflight_room()
        {
            let replies = batch
                .into_iter()
                .map(|i| (i.reply, TxDecision::Committed))
                .collect();
            return BatchExecution::Fatal {
                replies,
                deferred: Vec::new(),
                reason,
                uncertain: false,
            };
        }

        let Some(target_lsn) = st.current_lsn.checked_add(1) else {
            let replies = batch
                .into_iter()
                .map(|i| (i.reply, TxDecision::Committed))
                .collect();
            return BatchExecution::Fatal {
                replies,
                deferred: Vec::new(),
                reason: "LSN overflow".to_string(),
                uncertain: false,
            };
        };

        let nshards = self.num_shards as usize;
        let partition = self.partition;
        let mut shard_ops = vec![0usize; nshards];
        let mut shard_bytes = vec![APPLY_BLOCK_HEADER_BYTES; nshards];
        let mut scratch_ops = vec![0usize; nshards];
        let mut scratch_bytes = vec![0usize; nshards];
        let mut replies: Vec<(Option<Arc<ReplySlot>>, TxDecision)> =
            Vec::with_capacity(batch.len());
        let mut deferred: Vec<PendingCommit> = Vec::new();
        let mut coalesced: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::new();
        let mut validated_count = 0u64;
        let mut conflict_count = 0u64;

        let mut iter = batch.into_iter();
        while let Some(item) = iter.next() {
            let mut conflict = false;
            for &h in &item.read_hashes {
                if st.conflict_table.get(h) > item.read_ts {
                    conflict = true;
                    break;
                }
            }
            if conflict {
                conflict_count += 1;
                replies.push((item.reply, TxDecision::Conflict));
                continue;
            }

            if validated_count > 0
                && !fits_in_batch_shard_limits(
                    &item.writes,
                    &coalesced,
                    &shard_ops,
                    &shard_bytes,
                    partition,
                    self.num_shards,
                    &mut scratch_ops,
                    &mut scratch_bytes,
                )
            {
                // Leader is always index 0 (`validated_count == 0` when processed), so only
                // follower requests can be deferred, preserving FIFO arrival order.
                debug_assert!(item.reply.is_some());
                deferred.push(item);
                deferred.extend(iter);
                break;
            }

            for &h in &item.write_hashes {
                st.conflict_table.stamp(h, target_lsn);
            }
            for (k, v) in item.writes {
                let sid = partition.shard_for(&k, self.num_shards) as usize;
                let klen = k.len();
                let new_sz = apply_op_encoded_bytes(klen, v.as_ref().map(Vec::len));
                if let Some(prev) = coalesced.insert(k, v) {
                    let old_sz = apply_op_encoded_bytes(klen, prev.as_ref().map(Vec::len));
                    shard_bytes[sid] = shard_bytes[sid] - old_sz + new_sz;
                } else {
                    shard_ops[sid] += 1;
                    shard_bytes[sid] += new_sz;
                }
            }
            validated_count += 1;
            replies.push((item.reply, TxDecision::Committed));
        }

        if conflict_count > 0 {
            tx_conflicts.fetch_add(conflict_count, Ordering::Relaxed);
        }

        if validated_count == 0 {
            return BatchExecution::Success {
                committed_lsn: None,
                replies,
                deferred,
            };
        }

        let is_async = self.max_inflight_epochs > 0;
        let (ops, overlay_writes) = if is_async {
            let ops: Vec<ShardWriteOp> = coalesced
                .iter()
                .map(|(key, val)| match val {
                    Some(value) => ShardWriteOp::Put {
                        key: key.clone(),
                        value: value.clone(),
                    },
                    None => ShardWriteOp::Remove { key: key.clone() },
                })
                .collect();
            (ops, Some(coalesced))
        } else {
            let ops: Vec<ShardWriteOp> = coalesced
                .into_iter()
                .map(|(key, val)| match val {
                    Some(value) => ShardWriteOp::Put { key, value },
                    None => ShardWriteOp::Remove { key },
                })
                .collect();
            (ops, None)
        };

        // Step 1: Durably persist the deterministic epoch to the TC redo log BEFORE shipping to
        // any shard (zero-2PC durability point).
        if let Err(e) = st.tc_log.append_epoch(target_lsn, &ops) {
            return BatchExecution::Fatal {
                replies,
                deferred,
                reason: format!("TC redo log append failed: {e}"),
                uncertain: true,
            };
        }

        if let Some(overlay_writes) = overlay_writes {
            // Step 2 (Async Deuteronomy path): install epoch into the short-horizon MVCC overlay
            // BEFORE waking committed callers, enqueue async shard shipping, and GC TC redo log
            // ONLY up to the last shard-confirmed LSN.
            st.current_lsn = target_lsn;
            self.overlay.publish_tc_epoch(target_lsn, overlay_writes);
            {
                let sh = self.shipper.get().expect("async shipper must be started");
                let (mu, cv) = &*sh.queue;
                let mut q = mu.lock().unwrap();
                q.jobs.push_back(ShipJob { target_lsn, ops });
                cv.notify_one();
            }

            let confirmed = self.overlay.dc_confirmed_lsn();
            match st.tc_log.confirm_and_gc(confirmed) {
                Ok(_) => st.last_tc_gc_error = None,
                Err(e) => {
                    st.tc_gc_failures += 1;
                    st.last_tc_gc_error = Some(e.to_string());
                    log_tc_gc_error(&e);
                }
            }

            tx_committed.fetch_add(validated_count, Ordering::Relaxed);
            batches_committed.fetch_add(1, Ordering::Relaxed);

            return BatchExecution::Success {
                committed_lsn: Some(target_lsn),
                replies,
                deferred,
            };
        }

        // Step 2 (Sync path): ship epoch to all N shards inline before waking callers.
        match st
            .coordinator
            .as_mut()
            .expect("sync mode owns coordinator inline")
            .commit_block(&ops, false)
        {
            Ok(committed_lsn) => {
                debug_assert_eq!(committed_lsn, target_lsn);
                st.current_lsn = committed_lsn;
                self.overlay.advance_sync_lsn(committed_lsn);

                match st.tc_log.confirm_and_gc(committed_lsn) {
                    Ok(_) => st.last_tc_gc_error = None,
                    Err(e) => {
                        st.tc_gc_failures += 1;
                        st.last_tc_gc_error = Some(e.to_string());
                        log_tc_gc_error(&e);
                    }
                }

                tx_committed.fetch_add(validated_count, Ordering::Relaxed);
                batches_committed.fetch_add(1, Ordering::Relaxed);

                BatchExecution::Success {
                    committed_lsn: Some(committed_lsn),
                    replies,
                    deferred,
                }
            }
            Err(e) => BatchExecution::Fatal {
                replies,
                deferred,
                reason: format!("shard commit_block failed: {e}"),
                uncertain: true,
            },
        }
    }
}

fn check_single_tx_shard_limits(
    writes: &[(Vec<u8>, Option<Vec<u8>>)],
    partition: PartitionConfig,
    num_shards: u32,
) -> std::result::Result<(), String> {
    let mut ops_per_shard = vec![0usize; num_shards as usize];
    let mut bytes_per_shard = vec![APPLY_BLOCK_HEADER_BYTES; num_shards as usize];
    let mut total_payload_bytes = 4u64;
    for (k, v) in writes {
        let sid = partition.shard_for(k, num_shards) as usize;
        ops_per_shard[sid] += 1;
        if ops_per_shard[sid] > MAX_APPLY_OPS {
            return Err(format!(
                "single transaction exceeds MAX_APPLY_OPS ({MAX_APPLY_OPS}) on shard {sid}"
            ));
        }
        let op_sz = apply_op_encoded_bytes(k.len(), v.as_ref().map(Vec::len));
        bytes_per_shard[sid] = bytes_per_shard[sid].saturating_add(op_sz);
        if bytes_per_shard[sid] > MAX_FRAME_BYTES {
            return Err(format!(
                "single transaction exceeds MAX_FRAME_BYTES ({MAX_FRAME_BYTES}) on shard {sid}"
            ));
        }
        total_payload_bytes = total_payload_bytes.saturating_add(op_sz as u64);
        if total_payload_bytes > u32::MAX as u64 {
            return Err("single transaction exceeds TC redo log frame size limit".into());
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) struct TestBatchFrameLimitGuard(());

#[cfg(test)]
static TEST_BATCH_FRAME_LIMIT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
#[cfg(test)]
static TEST_MAX_BATCH_FRAME_BYTES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
pub(crate) fn set_test_batch_frame_limit(
    limit: usize,
) -> (std::sync::MutexGuard<'static, ()>, TestBatchFrameLimitGuard) {
    let lock = TEST_BATCH_FRAME_LIMIT_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    TEST_MAX_BATCH_FRAME_BYTES.store(limit, Ordering::Release);
    (lock, TestBatchFrameLimitGuard(()))
}

#[cfg(test)]
impl Drop for TestBatchFrameLimitGuard {
    fn drop(&mut self) {
        TEST_MAX_BATCH_FRAME_BYTES.store(0, Ordering::Release);
    }
}

#[inline]
fn effective_batch_frame_limit() -> usize {
    #[cfg(test)]
    {
        let override_limit = TEST_MAX_BATCH_FRAME_BYTES.load(Ordering::Acquire);
        if override_limit > 0 {
            return override_limit;
        }
    }
    MAX_FRAME_BYTES
}

#[allow(clippy::too_many_arguments)]
fn fits_in_batch_shard_limits(
    writes: &[(Vec<u8>, Option<Vec<u8>>)],
    coalesced: &HashMap<Vec<u8>, Option<Vec<u8>>>,
    shard_ops: &[usize],
    shard_bytes: &[usize],
    partition: PartitionConfig,
    num_shards: u32,
    next_ops: &mut [usize],
    next_bytes: &mut [usize],
) -> bool {
    next_ops.copy_from_slice(shard_ops);
    next_bytes.copy_from_slice(shard_bytes);
    for (k, v) in writes {
        let sid = partition.shard_for(k, num_shards) as usize;
        let new_sz = apply_op_encoded_bytes(k.len(), v.as_ref().map(Vec::len));
        if let Some(prev) = coalesced.get(k) {
            let old_sz = apply_op_encoded_bytes(k.len(), prev.as_ref().map(Vec::len));
            next_bytes[sid] = next_bytes[sid]
                .saturating_sub(old_sz)
                .saturating_add(new_sz);
        } else {
            next_ops[sid] += 1;
            next_bytes[sid] = next_bytes[sid].saturating_add(new_sz);
        }
        let max_frame = effective_batch_frame_limit();
        if next_ops[sid] > MAX_APPLY_OPS || next_bytes[sid] > max_frame {
            return false;
        }
    }
    let total_payload: u64 = next_bytes.iter().fold(4u64, |acc, &b| {
        acc.saturating_add(b.saturating_sub(APPLY_BLOCK_HEADER_BYTES) as u64)
    });
    total_payload <= u32::MAX as u64
}

fn log_tc_gc_error(e: &io::Error) {
    let _ = writeln!(std::io::stderr(), "ramdb-tx TC redo log GC failed: {e}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_shard_limit_checks_handle_overwrites_and_overflow() {
        let part = PartitionConfig {
            seed_k0: 1,
            seed_k1: 2,
            prefix_len: 0,
        };
        let mut scratch_ops = vec![0usize; 1];
        let mut scratch_bytes = vec![0usize; 1];

        // A single transaction whose payload exceeds MAX_FRAME_BYTES is rejected.
        let big_val = vec![0u8; 1024 * 1024];
        let mut huge_tx = Vec::new();
        for i in 0..65u32 {
            huge_tx.push((format!("big-{i}").into_bytes(), Some(big_val.clone())));
        }
        assert!(check_single_tx_shard_limits(&huge_tx, part, 1).is_err());

        // Merging a second tx that pushes past MAX_FRAME_BYTES returns false (triggering deferral),
        // while overwriting an existing key with the same size still fits.
        let mut coalesced = HashMap::new();
        let mut shard_ops = vec![0usize; 1];
        let mut shard_bytes = vec![APPLY_BLOCK_HEADER_BYTES; 1];
        for i in 0..63u32 {
            let k = format!("k-{i:02}").into_bytes();
            let sz = apply_op_encoded_bytes(k.len(), Some(big_val.len()));
            coalesced.insert(k, Some(big_val.clone()));
            shard_ops[0] += 1;
            shard_bytes[0] += sz;
        }
        let overwrite_tx = vec![(b"k-00".to_vec(), Some(big_val.clone()))];
        assert!(fits_in_batch_shard_limits(
            &overwrite_tx,
            &coalesced,
            &shard_ops,
            &shard_bytes,
            part,
            1,
            &mut scratch_ops,
            &mut scratch_bytes
        ));

        let overflow_tx = vec![
            (b"new-1".to_vec(), Some(big_val.clone())),
            (b"new-2".to_vec(), Some(big_val)),
        ];
        assert!(!fits_in_batch_shard_limits(
            &overflow_tx,
            &coalesced,
            &shard_ops,
            &shard_bytes,
            part,
            1,
            &mut scratch_ops,
            &mut scratch_bytes
        ));
    }
}
