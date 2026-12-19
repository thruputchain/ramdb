//! `ramdb-tx`: Deuteronomy-style strictly serializable transaction layer built on [`ramdb`].
//!
//! Separates transaction concurrency control (TC) from the underlying RAM-resident key-value
//! record store (DC):
//! - **Strict serializability** via optimistic concurrency control (OCC) against a monotonic
//!   direct-mapped conflict timestamp table and serial group-commit validation.
//! - **Read-only fast path:** read-only transactions read from a pinned consistent snapshot
//!   and commit without conflict validation or a disk sync.
//! - **Flat-combining group commit:** concurrent read-write committers batch into a single
//!   durable epoch with single-batch baton-passing leadership, coalescing validated writes in
//!   serial order so blind writes stay strictly serializable under parallel apply.
//! - **Zero extra dependencies and 100% safe Rust** (`#![forbid(unsafe_code)]`).

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod commit;
mod conflict;
mod error;
mod local;
mod overlay;
mod sharded;
mod tc_log;

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, VecDeque};
use std::hash::BuildHasher;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use ramdb::format::item_fits;
use ramdb::{Config, Database, ReadView, TornTailReason};
use ramdb_shard::ReadAtError;

use crate::commit::{
    BatchExecution, CommitQueue, PendingCommit, ReplySlot, SlotOutcome, TxDecision,
    deliver_batch_failure,
};
use crate::conflict::ConflictTable;
use crate::local::{CachePadded, LocalBackend};
use crate::overlay::OverlaySnapshot;
use crate::sharded::ShardedBackend;

pub use crate::error::{Result, TxError};
pub use crate::sharded::{
    DEFAULT_MAX_INFLIGHT_EPOCHS, MAX_READ_POOL_CONNS_PER_SHARD, ShardedTxConfig,
};

/// Configuration for [`TxEngine`].
#[derive(Clone, Debug)]
pub struct TxConfig {
    /// Direct-mapped conflict timestamp table size in `u64` slots (power of 2; default `1 << 20` = 8 MiB).
    ///
    /// Larger tables reduce false-positive hash-collision aborts under high concurrent write volume.
    pub conflict_table_slots: usize,
    /// Maximum number of read-write commits queued behind an active group-commit leader.
    pub max_queued_commits: usize,
    /// Maximum number of validated/attempted read-write transactions drained per group-commit batch.
    pub max_batch_txns: usize,
    /// Maximum automatic retry attempts performed by [`TxEngine::transact`] on retryable errors.
    pub max_retries: usize,
    /// Automatically trigger an online background snapshot when `Database::snapshot_recommended()`
    /// is true (local mode only).
    pub auto_snapshot: bool,
}

impl Default for TxConfig {
    fn default() -> Self {
        Self {
            conflict_table_slots: 1 << 20,
            max_queued_commits: 4096,
            max_batch_txns: 4096,
            max_retries: 32,
            auto_snapshot: true,
        }
    }
}

impl TxConfig {
    /// Validate configuration parameters.
    pub fn validate(&self) -> Result<()> {
        if self.conflict_table_slots < 64
            || self.conflict_table_slots > (1 << 28)
            || !self.conflict_table_slots.is_power_of_two()
        {
            return Err(TxError::InvalidArgument(
                "conflict_table_slots must be a power of 2 in 64..=(1 << 28)".into(),
            ));
        }
        if self.max_queued_commits == 0 {
            return Err(TxError::InvalidArgument(
                "max_queued_commits must be >= 1".into(),
            ));
        }
        if self.max_batch_txns == 0 {
            return Err(TxError::InvalidArgument(
                "max_batch_txns must be >= 1".into(),
            ));
        }
        Ok(())
    }
}

/// Point-in-time metrics for [`TxEngine`].
#[derive(Clone, Debug)]
pub struct TxStats {
    /// Current durable exclusive LSN visible to new transactions.
    pub current_lsn: u64,
    /// Highest exclusive LSN durably confirmed across all storage shards (equals `current_lsn` in
    /// local mode and in synchronous sharded mode; lags `current_lsn` by at most
    /// `max_inflight_epochs` during pipelined async shipping).
    pub dc_confirmed_lsn: u64,
    /// Total read-write transactions durably committed since open.
    pub tx_committed: u64,
    /// Total read-only transactions committed via the zero-fsync fast path since open.
    pub tx_read_only_committed: u64,
    /// Total transactions aborted due to OCC validation conflicts since open.
    pub tx_conflicts: u64,
    /// Total durable group-commit batches synced since open.
    pub batches_committed: u64,
    /// Whether the engine has fail-stopped after an uncertain or fatal storage error.
    pub poisoned: bool,
    /// Last non-fatal background snapshot error observed, if any.
    pub last_snapshot_error: Option<String>,
    /// Cumulative number of non-fatal TC redo-log GC failures since open (`0` in local mode).
    pub tc_gc_failures: u64,
    /// Diagnostic message from the most recent TC redo-log GC failure (cleared on the next
    /// successful GC; always `None` in local mode).
    pub last_tc_gc_error: Option<String>,
    /// Trailing WAL bytes truncated as a torn tail when this engine opened (`0` on clean open).
    pub torn_tail_bytes_truncated: u64,
    /// Reason a torn WAL tail was truncated on open, if [`TxStats::torn_tail_bytes_truncated`] > 0.
    pub torn_tail_reason: Option<TornTailReason>,
}

#[allow(clippy::large_enum_variant)]
enum Backend {
    Local(LocalBackend),
    Sharded(ShardedBackend),
}

enum TxSnapshot {
    Local(Arc<ReadView>),
    Sharded(Arc<OverlaySnapshot>),
}

struct EngineInner {
    cfg: TxConfig,
    max_item_bytes: usize,
    key_hasher: RandomState,
    torn_tail_bytes_truncated: u64,
    torn_tail_reason: Option<TornTailReason>,
    /// Mirrors `commit_mu.poisoned.is_some()` for lock-free `begin()` checks.
    poisoned: Arc<AtomicBool>,
    /// Lock hierarchy (outer -> inner; locks on separate branches are never nested):
    /// - Local: `backend.state` -> `latest_view`; `backend.state` -> `inflight_snap` -> `snapshot_state`
    /// - Sharded: `backend.state` -> `overlay.mu` -> `overlay.latest`; `backend.state` -> `shipper.queue`
    /// - `commit_mu` (never nested with backend locks, `overlay.mu`, or `ReplySlot.mu`)
    /// - `ReplySlot.mu` (leaf lock)
    commit_mu: Arc<Mutex<CommitQueue>>,
    backend: Backend,
    tx_committed: AtomicU64,
    tx_read_only_committed: CachePadded<AtomicU64>,
    tx_conflicts: AtomicU64,
    batches_committed: AtomicU64,
    retry_jitter: AtomicU64,
}

/// RAII guard for the active group-commit leader (`leader_active == true`).
/// If the leader unwinds before finishing or handing off leadership, poisons the engine and
/// wakes all in-flight and stranded followers so no thread can hang in `ReplySlot::wait()`.
struct LeaderGuard<'a> {
    inner: &'a EngineInner,
    in_flight_replies: Vec<Arc<ReplySlot>>,
    disarmed: bool,
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        let msg = "commit leader panicked".to_string();
        let (reason, stranded) = self.inner.poison_queue_and_drain(&msg);
        for slot in self.in_flight_replies.drain(..) {
            slot.complete(Err(TxError::EnginePoisoned(reason.clone())));
        }
        for item in stranded {
            if let Some(slot) = item.reply {
                slot.complete(Err(TxError::EnginePoisoned(reason.clone())));
            }
        }
    }
}

impl EngineInner {
    #[inline]
    fn hash_key(&self, key: &[u8]) -> u64 {
        self.key_hasher.hash_one(key)
    }

    fn check_not_poisoned(&self) -> Result<()> {
        if !self.poisoned.load(Ordering::Acquire) {
            return Ok(());
        }
        let q = self.commit_mu.lock().unwrap();
        if let Some(ref msg) = q.poisoned {
            return Err(TxError::EnginePoisoned(msg.clone()));
        }
        Ok(())
    }

    fn poison_queue_and_drain(&self, reason: &str) -> (String, VecDeque<PendingCommit>) {
        let mut q = self.commit_mu.lock().unwrap_or_else(|e| e.into_inner());
        if q.poisoned.is_none() {
            q.poisoned = Some(reason.to_string());
        }
        self.poisoned.store(true, Ordering::Release);
        let msg = q.poisoned.clone().unwrap();
        q.leader_active = false;
        q.in_flight_followers = 0;
        let stranded = std::mem::take(&mut q.pending);
        (msg, stranded)
    }

    /// Record fail-stop poison observed on a non-leader path (such as `ReadAtError::Fenced`)
    /// without disturbing an active leader's ownership of `leader_active`, preserving the first
    /// poison reason recorded on the engine.
    fn poison_from_reader(&self, reason: &str) {
        let msg = {
            let mut q = self.commit_mu.lock().unwrap_or_else(|e| e.into_inner());
            if q.poisoned.is_none() {
                q.poisoned = Some(reason.to_string());
            }
            self.poisoned.store(true, Ordering::Release);
            q.poisoned.clone().unwrap()
        };
        if let Backend::Sharded(ref sharded) = self.backend {
            sharded.mark_poisoned(&msg);
        }
    }

    fn map_sharded_read_err(&self, err: ReadAtError) -> TxError {
        match err {
            ReadAtError::ViewExpired(_) => TxError::SnapshotExpired,
            ReadAtError::FutureLsn(msg) => TxError::ReadIo(std::io::Error::other(msg)),
            ReadAtError::Fenced(msg) => {
                self.poison_from_reader(&msg);
                TxError::EnginePoisoned(msg)
            }
            ReadAtError::Io(e) => TxError::ReadIo(e),
        }
    }

    fn submit_commit(&self, req: PendingCommit) -> Result<u64> {
        enum EnqueueResult {
            BecomeLeader(PendingCommit),
            Wait(Arc<ReplySlot>),
        }

        let enqueue = {
            let mut q = self.commit_mu.lock().unwrap();
            if let Some(ref msg) = q.poisoned {
                return Err(TxError::EnginePoisoned(msg.clone()));
            }
            if !q.leader_active {
                q.leader_active = true;
                EnqueueResult::BecomeLeader(req)
            } else {
                if q.pending.len().saturating_add(q.in_flight_followers)
                    >= self.cfg.max_queued_commits
                {
                    return Err(TxError::Overloaded(format!(
                        "commit queue full ({} queued)",
                        self.cfg.max_queued_commits
                    )));
                }
                let slot = Arc::new(ReplySlot::new());
                let mut follower_req = req;
                follower_req.reply = Some(Arc::clone(&slot));
                q.pending.push_back(follower_req);
                EnqueueResult::Wait(slot)
            }
        };

        let leader_req = match enqueue {
            EnqueueResult::Wait(slot) => match slot.wait() {
                SlotOutcome::Done(res) => return res,
                SlotOutcome::PromoteToLeader(own_req) => own_req,
            },
            EnqueueResult::BecomeLeader(req) => req,
        };

        self.run_as_leader(leader_req)
    }

    /// Execute a single group-commit batch owning `leader_req`, then hand off leadership to
    /// the oldest waiting follower (if any) so no committer can starve under sustained traffic.
    fn run_as_leader(&self, leader_req: PendingCommit) -> Result<u64> {
        let mut guard = LeaderGuard {
            inner: self,
            in_flight_replies: Vec::new(),
            disarmed: false,
        };

        let mut batch = Vec::with_capacity(self.cfg.max_batch_txns.clamp(1, 64));
        batch.push(leader_req);

        let taken_followers = {
            let mut q = self.commit_mu.lock().unwrap();
            if let Some(ref msg) = q.poisoned {
                let err_msg = msg.clone();
                q.leader_active = false;
                q.in_flight_followers = 0;
                let stranded = std::mem::take(&mut q.pending);
                drop(q);
                for item in stranded {
                    if let Some(slot) = item.reply {
                        slot.complete(Err(TxError::EnginePoisoned(err_msg.clone())));
                    }
                }
                guard.disarmed = true;
                return Err(TxError::EnginePoisoned(err_msg));
            }
            let room = self.cfg.max_batch_txns.saturating_sub(batch.len());
            let take = room.min(q.pending.len());
            batch.reserve(take);
            guard.in_flight_replies.reserve(take);
            for _ in 0..take {
                let item = q.pending.pop_front().unwrap();
                if let Some(ref slot) = item.reply {
                    guard.in_flight_replies.push(Arc::clone(slot));
                }
                batch.push(item);
            }
            q.in_flight_followers = take;
            take
        };

        let exec = match self.backend {
            Backend::Local(ref local) => local.execute_batch(
                batch,
                &self.tx_committed,
                &self.tx_conflicts,
                &self.batches_committed,
            ),
            Backend::Sharded(ref sharded) => sharded.execute_batch(
                batch,
                &self.tx_committed,
                &self.tx_conflicts,
                &self.batches_committed,
            ),
        };

        match exec {
            BatchExecution::Success {
                committed_lsn,
                replies,
                deferred,
            } => {
                // Re-queue any deferred follower items at the front in arrival order, then hand
                // off leadership (or release it) before waking this batch's followers.
                let (next_leader, poison_stranded) = {
                    let mut q = self.commit_mu.lock().unwrap();
                    q.in_flight_followers = q.in_flight_followers.saturating_sub(taken_followers);
                    if let Some(ref msg) = q.poisoned {
                        let reason = msg.clone();
                        q.leader_active = false;
                        q.in_flight_followers = 0;
                        let mut stranded = std::mem::take(&mut q.pending);
                        for item in deferred.into_iter().rev() {
                            stranded.push_front(item);
                        }
                        (None, Some((reason, stranded)))
                    } else {
                        for item in deferred.into_iter().rev() {
                            q.pending.push_front(item);
                        }
                        if let Some(next) = q.pending.pop_front() {
                            if let Some(ref slot) = next.reply {
                                guard.in_flight_replies.push(Arc::clone(slot));
                            }
                            (Some(next), None)
                        } else {
                            q.leader_active = false;
                            (None, None)
                        }
                    }
                };

                if let Some(mut next) = next_leader {
                    let next_slot = next
                        .reply
                        .take()
                        .expect("queued follower must have reply slot");
                    next_slot.promote(next);
                }

                let mut leader_result = None;
                for (slot_opt, decision) in replies {
                    let res = match (decision, committed_lsn) {
                        (TxDecision::Committed, Some(lsn)) => Ok(lsn),
                        _ => Err(TxError::Conflict),
                    };
                    if let Some(slot) = slot_opt {
                        slot.complete(res);
                    } else {
                        leader_result = Some(res);
                    }
                }

                if let Some((reason, stranded)) = poison_stranded {
                    for item in stranded {
                        if let Some(slot) = item.reply {
                            slot.complete(Err(TxError::EnginePoisoned(reason.clone())));
                        }
                    }
                }

                guard.disarmed = true;
                leader_result.expect("leader request missing from batch replies")
            }
            BatchExecution::Fatal {
                replies,
                deferred,
                reason,
                uncertain,
            } => {
                // Publish poison BEFORE waking any failed follower so subsequent begin()/stats()
                // calls strictly observe the fail-stop state.
                let (poison_msg, stranded) = self.poison_queue_and_drain(&reason);
                let leader_result = deliver_batch_failure(replies, &poison_msg, uncertain);
                for item in deferred {
                    if let Some(slot) = item.reply {
                        slot.complete(Err(TxError::EnginePoisoned(poison_msg.clone())));
                    }
                }
                for item in stranded {
                    if let Some(slot) = item.reply {
                        slot.complete(Err(TxError::EnginePoisoned(poison_msg.clone())));
                    }
                }
                guard.disarmed = true;
                leader_result.expect("leader request missing from batch replies")
            }
        }
    }
}

/// Strictly serializable transaction engine (`Clone + Send + Sync`).
///
/// Cloning `TxEngine` is cheap (increments an `Arc` refcount) and shares the same underlying
/// storage backend and group-commit coordinator across worker threads.
#[derive(Clone)]
pub struct TxEngine {
    inner: Arc<EngineInner>,
}

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TxEngine>();
};

impl TxEngine {
    /// Open a fused in-process transaction engine backed directly by a local [`ramdb::Database`].
    ///
    /// Uses `ramdb`'s WAL as the sole commit log (one `fdatasync` per group-commit batch) and
    /// publishes one shared [`ReadView`] per committed epoch.
    pub fn open_local(dir: impl AsRef<Path>, db_cfg: Config, tx_cfg: TxConfig) -> Result<Self> {
        tx_cfg.validate()?;
        let max_item_bytes = db_cfg.max_item_bytes;
        let db = Database::open(dir, db_cfg)?;
        let db_stats = db.stats();
        let current_lsn = db_stats.current_lsn;
        let initial_view = Arc::new(db.snapshot());
        debug_assert_eq!(initial_view.lsn(), current_lsn);
        let conflict_table = ConflictTable::new(tx_cfg.conflict_table_slots);
        let auto_snapshot = tx_cfg.auto_snapshot;

        let inner = Arc::new(EngineInner {
            cfg: tx_cfg,
            max_item_bytes,
            key_hasher: RandomState::new(),
            torn_tail_bytes_truncated: db_stats.torn_tail_bytes_truncated,
            torn_tail_reason: db_stats.torn_tail_reason,
            poisoned: Arc::new(AtomicBool::new(false)),
            commit_mu: Arc::new(Mutex::new(CommitQueue {
                leader_active: false,
                in_flight_followers: 0,
                pending: VecDeque::new(),
                poisoned: None,
            })),
            backend: Backend::Local(LocalBackend::new(
                db,
                current_lsn,
                initial_view,
                conflict_table,
                auto_snapshot,
            )),
            tx_committed: AtomicU64::new(0),
            tx_read_only_committed: CachePadded(AtomicU64::new(0)),
            tx_conflicts: AtomicU64::new(0),
            batches_committed: AtomicU64::new(0),
            retry_jitter: AtomicU64::new(1),
        });

        Ok(Self { inner })
    }

    /// Open a disaggregated transaction engine backed by a `ramdb-shard` cluster and a local
    /// TC durable redo log in `tc_wal_dir`.
    ///
    /// Recovery checks shard `max_item_bytes`, probed heights, and `SHARD_META.last_writer_id` on
    /// read-only `Probe` before sending `Hello`, then fences all shards, re-checks exact post-`Hello`
    /// bounds and `last_writer_id` strictly before any shard is truncated, and deterministically
    /// replays any epochs logged in `tc_wal_dir` beyond the cluster's common LSN before accepting
    /// new transactions.
    ///
    /// Operator actions that only read (`Probe`, `ShardReadPool`, or a read-only
    /// `Coordinator::connect_and_recover` that executes neither `Truncate` nor `ApplyBlock`) do not
    /// modify `last_writer_id` and leave the TC free to reopen. Any foreign `ApplyBlock` or
    /// `Truncate` modifies `last_writer_id` and causes this TC's reopen to fail closed.
    ///
    /// By default (`ShardedTxConfig::max_inflight_epochs == 0`), commits wait synchronously for
    /// shard confirmation and reads are shard-fenced. Setting `max_inflight_epochs > 0` enables
    /// pipelined async redo shipping + short-horizon TC MVCC overlay; see
    /// [`ShardedTxConfig::max_inflight_epochs`] for single-TC exclusivity and shard ring sizing
    /// requirements.
    pub fn open_sharded(
        tc_wal_dir: impl AsRef<Path>,
        sharded_cfg: ShardedTxConfig,
        tx_cfg: TxConfig,
    ) -> Result<Self> {
        tx_cfg.validate()?;
        let max_item_bytes = sharded_cfg.max_item_bytes;
        let conflict_table = ConflictTable::new(tx_cfg.conflict_table_slots);
        let backend = ShardedBackend::open(tc_wal_dir.as_ref(), sharded_cfg, conflict_table)?;
        let torn_tail_bytes_truncated = backend.torn_tail_bytes_truncated;
        let torn_tail_reason = backend.torn_tail_reason;

        let commit_mu = Arc::new(Mutex::new(CommitQueue {
            leader_active: false,
            in_flight_followers: 0,
            pending: VecDeque::new(),
            poisoned: None,
        }));
        let poisoned = Arc::new(AtomicBool::new(false));
        backend.start_shipper(Arc::clone(&commit_mu), Arc::clone(&poisoned))?;

        let inner = Arc::new(EngineInner {
            cfg: tx_cfg,
            max_item_bytes,
            key_hasher: RandomState::new(),
            torn_tail_bytes_truncated,
            torn_tail_reason,
            poisoned,
            commit_mu,
            backend: Backend::Sharded(backend),
            tx_committed: AtomicU64::new(0),
            tx_read_only_committed: CachePadded(AtomicU64::new(0)),
            tx_conflicts: AtomicU64::new(0),
            batches_committed: AtomicU64::new(0),
            retry_jitter: AtomicU64::new(1),
        });

        Ok(Self { inner })
    }

    /// Begin a new strictly serializable transaction pinned at the latest durably committed LSN.
    ///
    /// In disaggregated sharded mode with async shipping, atomically pins `(read_ts, dc_base)`
    /// together with the short-horizon MVCC overlay covering `(dc_base, read_ts]`. Read-only
    /// transactions have zero OCC conflicts, but keys absent from the overlay are served from
    /// shard `ReadView`s at `dc_base` and return [`TxError::SnapshotExpired`] if the shard ring
    /// evicts `dc_base` while the transaction stays open.
    pub fn begin(&self) -> Result<Tx> {
        self.inner.check_not_poisoned()?;
        let snapshot = match self.inner.backend {
            Backend::Local(ref local) => TxSnapshot::Local(local.snapshot_view()),
            Backend::Sharded(ref sharded) => TxSnapshot::Sharded(sharded.snapshot()),
        };
        Ok(Tx {
            engine: Arc::clone(&self.inner),
            snapshot: Some(snapshot),
            read_hashes: Vec::new(),
            write_set: HashMap::new(),
            poisoned: false,
            _not_sync: PhantomData,
        })
    }

    /// Execute `f` inside a strictly serializable transaction, automatically retrying on
    /// [`TxError::Conflict`], [`TxError::SnapshotExpired`], or [`TxError::Overloaded`] up to
    /// [`TxConfig::max_retries`].
    ///
    /// Because `f` may execute more than once, it must not perform irreversible external side
    /// effects before `transact` returns `Ok`.
    pub fn transact<R, F>(&self, mut f: F) -> Result<R>
    where
        F: FnMut(&mut Tx) -> Result<R>,
    {
        let mut attempts = 0usize;
        loop {
            let mut tx = self.begin()?;
            match f(&mut tx) {
                Ok(out) => match tx.commit() {
                    Ok(_) => return Ok(out),
                    Err(e) if e.is_retryable() && attempts < self.inner.cfg.max_retries => {
                        attempts += 1;
                        self.backoff(attempts);
                    }
                    Err(e) => return Err(e),
                },
                Err(e) if e.is_retryable() && attempts < self.inner.cfg.max_retries => {
                    drop(tx);
                    attempts += 1;
                    self.backoff(attempts);
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn backoff(&self, attempt: usize) {
        let j = self.inner.retry_jitter.fetch_add(1, Ordering::Relaxed);
        if attempt <= 2 {
            thread::yield_now();
        } else {
            let base_us = (1u64 << attempt.min(10)) * 5;
            let jitter_us = (j.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 54) % (base_us + 1);
            thread::sleep(Duration::from_micros((base_us + jitter_us).min(10_000)));
        }
    }

    /// Return a point-in-time snapshot of transaction engine statistics.
    pub fn stats(&self) -> TxStats {
        let (current_lsn, dc_confirmed_lsn, last_snapshot_error, tc_gc_failures, last_tc_gc_error) =
            match self.inner.backend {
                Backend::Local(ref local) => {
                    let lsn = local.latest_lsn();
                    (lsn, lsn, local.last_snapshot_error(), 0, None)
                }
                Backend::Sharded(ref sharded) => {
                    let (cur, dc) = sharded.lsns();
                    let (gc_failures, gc_err) = sharded.tc_gc_status();
                    (cur, dc, None, gc_failures, gc_err)
                }
            };
        let poisoned = self.inner.poisoned.load(Ordering::Acquire);
        TxStats {
            current_lsn,
            dc_confirmed_lsn,
            tx_committed: self.inner.tx_committed.load(Ordering::Relaxed),
            tx_read_only_committed: self.inner.tx_read_only_committed.0.load(Ordering::Relaxed),
            tx_conflicts: self.inner.tx_conflicts.load(Ordering::Relaxed),
            batches_committed: self.inner.batches_committed.load(Ordering::Relaxed),
            poisoned,
            last_snapshot_error,
            tc_gc_failures,
            last_tc_gc_error,
            torn_tail_bytes_truncated: self.inner.torn_tail_bytes_truncated,
            torn_tail_reason: self.inner.torn_tail_reason,
        }
    }
}

/// Owned strictly serializable transaction (`Send`, `!Sync`).
///
/// Dropping a `Tx` without calling [`Tx::commit`] aborts it with zero side effects.
/// Any method returning `Err` poisons this `Tx` so callers cannot ignore a failed read or write
/// and commit partial or non-serializable state.
pub struct Tx {
    engine: Arc<EngineInner>,
    snapshot: Option<TxSnapshot>,
    read_hashes: Vec<u64>,
    write_set: HashMap<Vec<u8>, Option<Vec<u8>>>,
    poisoned: bool,
    _not_sync: PhantomData<std::cell::Cell<()>>,
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<Tx>();
};

impl Tx {
    /// Exclusive durable LSN at which this transaction's snapshot is pinned.
    #[inline]
    pub fn read_lsn(&self) -> u64 {
        match self.snapshot {
            Some(TxSnapshot::Local(ref v)) => v.lsn(),
            Some(TxSnapshot::Sharded(ref snap)) => snap.read_ts,
            None => 0,
        }
    }

    /// Read `key` at this transaction's snapshot (observing prior writes in this transaction).
    ///
    /// Records the read dependency (including `None` misses) for serializable validation.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if self.poisoned {
            return Err(TxError::TxPoisoned);
        }
        if key.is_empty() {
            self.poisoned = true;
            return Err(TxError::InvalidArgument("key must not be empty".into()));
        }
        if let Some(entry) = self.write_set.get(key) {
            return Ok(entry.clone());
        }
        let h = self.engine.hash_key(key);
        self.read_hashes.push(h);
        match self.snapshot.as_ref().unwrap() {
            TxSnapshot::Local(view) => Ok(view.get(key)),
            TxSnapshot::Sharded(snap) => {
                if let Some(ov_entry) = snap.lookup(key) {
                    return Ok(ov_entry.map(|s| s.to_vec()));
                }
                let Backend::Sharded(ref sharded) = self.engine.backend else {
                    unreachable!();
                };
                match sharded.get_at(snap.dc_base, key) {
                    Ok(v) => Ok(v),
                    Err(e) => {
                        self.poisoned = true;
                        Err(self.engine.map_sharded_read_err(e))
                    }
                }
            }
        }
    }

    /// Zero-copy read of `key` via callback `f` (observing prior writes in this transaction).
    ///
    /// In local mode, `f` runs while holding a shard read lock for keys not in the local write
    /// set; `f` must remain short and must not call back into the same engine (including
    /// read-only calls through another handle or transaction), because a nested read can
    /// deadlock once a writer queues on the shard.
    pub fn get_with<R>(&mut self, key: &[u8], f: impl FnOnce(Option<&[u8]>) -> R) -> Result<R> {
        if self.poisoned {
            return Err(TxError::TxPoisoned);
        }
        if key.is_empty() {
            self.poisoned = true;
            return Err(TxError::InvalidArgument("key must not be empty".into()));
        }
        if let Some(entry) = self.write_set.get(key) {
            return Ok(f(entry.as_deref()));
        }
        let h = self.engine.hash_key(key);
        self.read_hashes.push(h);
        match self.snapshot.as_ref().unwrap() {
            TxSnapshot::Local(view) => {
                let mut cb = Some(f);
                if let Some(out) = view.get_with(key, |v| cb.take().unwrap()(Some(v))) {
                    Ok(out)
                } else {
                    Ok(cb.take().unwrap()(None))
                }
            }
            TxSnapshot::Sharded(snap) => {
                if let Some(ov_entry) = snap.lookup(key) {
                    return Ok(f(ov_entry));
                }
                let Backend::Sharded(ref sharded) = self.engine.backend else {
                    unreachable!();
                };
                match sharded.get_at(snap.dc_base, key) {
                    Ok(val) => Ok(f(val.as_deref())),
                    Err(e) => {
                        self.poisoned = true;
                        Err(self.engine.map_sharded_read_err(e))
                    }
                }
            }
        }
    }

    /// Read multiple keys at this transaction's snapshot in order.
    ///
    /// In sharded mode, keys not satisfied from the local write set or short-horizon TC overlay
    /// are fetched in a single pipelined cross-shard `GetAtFenced` round trip at `dc_base`.
    pub fn get_many(&mut self, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>> {
        if self.poisoned {
            return Err(TxError::TxPoisoned);
        }
        for &k in keys {
            if k.is_empty() {
                self.poisoned = true;
                return Err(TxError::InvalidArgument("key must not be empty".into()));
            }
        }
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        match self.snapshot.as_ref().unwrap() {
            TxSnapshot::Local(view) => {
                let mut out = Vec::with_capacity(keys.len());
                if self.write_set.is_empty() {
                    self.read_hashes.reserve(keys.len());
                    for &k in keys {
                        self.read_hashes.push(self.engine.hash_key(k));
                        out.push(view.get(k));
                    }
                } else {
                    for &k in keys {
                        if let Some(entry) = self.write_set.get(k) {
                            out.push(entry.clone());
                        } else {
                            self.read_hashes.push(self.engine.hash_key(k));
                            out.push(view.get(k));
                        }
                    }
                }
                Ok(out)
            }
            TxSnapshot::Sharded(snap) => {
                let Backend::Sharded(ref sharded) = self.engine.backend else {
                    unreachable!();
                };
                let mut out: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
                let mut remote_indices = Vec::new();
                let mut remote_keys = Vec::new();
                for (idx, &k) in keys.iter().enumerate() {
                    if let Some(entry) = self.write_set.get(k) {
                        out[idx] = entry.clone();
                    } else {
                        self.read_hashes.push(self.engine.hash_key(k));
                        if let Some(ov_entry) = snap.lookup(k) {
                            out[idx] = ov_entry.map(|s| s.to_vec());
                        } else {
                            remote_indices.push(idx);
                            remote_keys.push(k);
                        }
                    }
                }
                if !remote_keys.is_empty() {
                    let vals = match sharded.get_multi_at(snap.dc_base, &remote_keys) {
                        Ok(v) => v,
                        Err(e) => {
                            self.poisoned = true;
                            return Err(self.engine.map_sharded_read_err(e));
                        }
                    };
                    for (idx, val) in remote_indices.into_iter().zip(vals) {
                        out[idx] = val;
                    }
                }
                Ok(out)
            }
        }
    }

    /// Buffer an insert or overwrite of `key` with `value` in this transaction's write set.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        if self.poisoned {
            return Err(TxError::TxPoisoned);
        }
        if key.is_empty() {
            self.poisoned = true;
            return Err(TxError::InvalidArgument("key must not be empty".into()));
        }
        if !item_fits(key.len(), value.len(), self.engine.max_item_bytes) {
            self.poisoned = true;
            return Err(TxError::LimitExceeded(format!(
                "item exceeds max_item_bytes (key_len={}, val_len={}, max={})",
                key.len(),
                value.len(),
                self.engine.max_item_bytes
            )));
        }
        self.write_set.insert(key.to_vec(), Some(value.to_vec()));
        Ok(())
    }

    /// Buffer a deletion of `key` in this transaction's write set.
    pub fn remove(&mut self, key: &[u8]) -> Result<()> {
        if self.poisoned {
            return Err(TxError::TxPoisoned);
        }
        if key.is_empty() {
            self.poisoned = true;
            return Err(TxError::InvalidArgument("key must not be empty".into()));
        }
        if !item_fits(key.len(), 0, self.engine.max_item_bytes) {
            self.poisoned = true;
            return Err(TxError::LimitExceeded(format!(
                "key exceeds max_item_bytes (key_len={}, max={})",
                key.len(),
                self.engine.max_item_bytes
            )));
        }
        self.write_set.insert(key.to_vec(), None);
        Ok(())
    }

    /// Validate and durably commit this transaction, returning the committed batch's exclusive LSN.
    ///
    /// Read-only transactions (empty write set) linearize at [`Tx::read_lsn`] and skip
    /// conflict validation and disk sync.
    ///
    /// Multiple non-conflicting read-write transactions committed in the same group-commit batch
    /// share the returned batch LSN (the durable commit boundary, not a unique per-transaction
    /// serialization rank).
    pub fn commit(mut self) -> Result<u64> {
        if self.poisoned {
            return Err(TxError::TxPoisoned);
        }
        let read_ts = self.read_lsn();
        if self.write_set.is_empty() {
            self.engine
                .tx_read_only_committed
                .0
                .fetch_add(1, Ordering::Relaxed);
            return Ok(read_ts);
        }

        // Release pinned snapshot before blocking on group commit / fdatasync.
        drop(self.snapshot.take());

        let mut writes = Vec::with_capacity(self.write_set.len());
        let mut write_hashes = Vec::with_capacity(self.write_set.len());
        for (k, v) in self.write_set.drain() {
            write_hashes.push(self.engine.hash_key(&k));
            writes.push((k, v));
        }

        if let Backend::Sharded(ref sharded) = self.engine.backend {
            sharded.check_tx_limits(&writes)?;
        }

        self.engine.submit_commit(PendingCommit {
            read_ts,
            read_hashes: self.read_hashes,
            write_hashes,
            writes,
            reply: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Barrier;

    fn temp_unit_dir(name: &str) -> std::path::PathBuf {
        static N: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "ramdb-tx-unit-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn config_validation_rejects_invalid_values() {
        let bad_slots = TxConfig {
            conflict_table_slots: 100,
            ..TxConfig::default()
        };
        assert!(matches!(
            bad_slots.validate(),
            Err(TxError::InvalidArgument(_))
        ));

        let zero_queue = TxConfig {
            max_queued_commits: 0,
            ..TxConfig::default()
        };
        assert!(matches!(
            zero_queue.validate(),
            Err(TxError::InvalidArgument(_))
        ));

        let zero_batch = TxConfig {
            max_batch_txns: 0,
            ..TxConfig::default()
        };
        assert!(matches!(
            zero_batch.validate(),
            Err(TxError::InvalidArgument(_))
        ));
    }

    #[test]
    fn queue_cap_and_engine_poison_fail_stop() {
        let dir = temp_unit_dir("queue");
        let db_cfg = Config {
            lock_shards: 16,
            full_fsync: false,
            ..Config::default()
        };
        let tx_cfg = TxConfig {
            max_queued_commits: 1,
            ..TxConfig::default()
        };
        let engine = TxEngine::open_local(&dir, db_cfg, tx_cfg).unwrap();

        // Hold an artificial leader_active slot to verify backpressure at max_queued_commits == 1.
        {
            let mut q = engine.inner.commit_mu.lock().unwrap();
            q.leader_active = true;
            q.pending.push_back(PendingCommit {
                read_ts: 0,
                read_hashes: Vec::new(),
                write_hashes: Vec::new(),
                writes: Vec::new(),
                reply: None,
            });
        }

        let mut tx = engine.begin().unwrap();
        tx.put(b"k", b"v").unwrap();
        assert!(matches!(tx.commit(), Err(TxError::Overloaded(_))));

        // Begin a dirty tx before poisoning, then poison the engine and verify both begin()
        // and the pre-existing dirty tx's commit() fail with EnginePoisoned.
        let mut pre_poison_tx = engine.begin().unwrap();
        pre_poison_tx.put(b"k2", b"v2").unwrap();

        let _ = engine.inner.poison_queue_and_drain("injected failure");

        assert!(engine.stats().poisoned);
        assert!(matches!(engine.begin(), Err(TxError::EnginePoisoned(_))));
        assert!(matches!(
            pre_poison_tx.commit(),
            Err(TxError::EnginePoisoned(_))
        ));

        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn leader_guard_unwind_poisons_and_wakes_in_flight_and_stranded_followers() {
        let dir = temp_unit_dir("guard-unwind");
        let db_cfg = Config {
            lock_shards: 16,
            full_fsync: false,
            ..Config::default()
        };
        let engine = TxEngine::open_local(&dir, db_cfg, TxConfig::default()).unwrap();

        let in_flight_slot = Arc::new(ReplySlot::new());
        let stranded_slot = Arc::new(ReplySlot::new());
        {
            let mut q = engine.inner.commit_mu.lock().unwrap();
            q.leader_active = true;
            q.pending.push_back(PendingCommit {
                read_ts: 0,
                read_hashes: Vec::new(),
                write_hashes: Vec::new(),
                writes: Vec::new(),
                reply: Some(Arc::clone(&stranded_slot)),
            });
        }

        let bar = Arc::new(Barrier::new(3));
        let b1 = Arc::clone(&bar);
        let s1 = Arc::clone(&in_flight_slot);
        let h1 = thread::spawn(move || {
            b1.wait();
            s1.wait()
        });
        let b2 = Arc::clone(&bar);
        let s2 = Arc::clone(&stranded_slot);
        let h2 = thread::spawn(move || {
            b2.wait();
            s2.wait()
        });

        bar.wait();
        let inner = Arc::clone(&engine.inner);
        let slot_for_guard = Arc::clone(&in_flight_slot);
        let panicked = catch_unwind(AssertUnwindSafe(move || {
            let _guard = LeaderGuard {
                inner: &inner,
                in_flight_replies: vec![slot_for_guard],
                disarmed: false,
            };
            panic!("simulated leader unwind");
        }));
        assert!(panicked.is_err());

        assert!(matches!(
            h1.join().unwrap(),
            SlotOutcome::Done(Err(TxError::EnginePoisoned(_)))
        ));
        assert!(matches!(
            h2.join().unwrap(),
            SlotOutcome::Done(Err(TxError::EnginePoisoned(_)))
        ));
        assert!(engine.stats().poisoned);
        assert!(matches!(engine.begin(), Err(TxError::EnginePoisoned(_))));

        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn fatal_batch_publishes_poison_before_waking_followers() {
        let dir = temp_unit_dir("poison-order");
        let db_cfg = Config {
            lock_shards: 16,
            full_fsync: false,
            ..Config::default()
        };
        let engine = TxEngine::open_local(&dir, db_cfg, TxConfig::default()).unwrap();

        // Force LSN overflow on the next commit to trigger a deterministic BatchExecution::Fatal
        // through the full run_as_leader path with multiple concurrent followers.
        {
            let Backend::Local(ref local) = engine.inner.backend else {
                unreachable!();
            };
            local.state.lock().unwrap().current_lsn = u64::MAX;
        }

        let threads = 16usize;
        let bar = Arc::new(Barrier::new(threads));
        let mut handles = Vec::with_capacity(threads);
        for i in 0..threads {
            let eng = engine.clone();
            let b = Arc::clone(&bar);
            handles.push(thread::spawn(move || {
                let mut tx = eng.begin().unwrap();
                tx.put(format!("k-{i}").as_bytes(), b"v").unwrap();
                b.wait();
                let res = tx.commit();
                assert!(
                    matches!(res, Err(TxError::EnginePoisoned(_))),
                    "expected EnginePoisoned, got {res:?}"
                );
                // Immediately after waking with failure, poison MUST already be published.
                assert!(eng.stats().poisoned);
                assert!(matches!(eng.begin(), Err(TxError::EnginePoisoned(_))));
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sharded_batch_deferral_preserves_fifo_order_and_commits_every_acked_tx() {
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};
        use std::sync::mpsc;
        use std::time::Duration;

        use ramdb_shard::{ClusterConfig, PartitionConfig, ShardMeta, ShardServer, init_shard};

        // Serialize against `tc_log::tests` fault-injection tests because `tc_fault` is
        // process-global within the `ramdb-tx` unit test binary.
        let _tc_io_lock = tc_log::tc_fault::io_test_lock();

        let root = temp_unit_dir("sharded-deferral");
        let shard_dir = root.join("shard-0");
        let tc_dir = root.join("tc-wal");
        let db_cfg = Config {
            lock_shards: 16,
            full_fsync: false,
            ..Config::default()
        };
        let part = PartitionConfig {
            seed_k0: 1,
            seed_k1: 2,
            prefix_len: 0,
        };
        init_shard(
            &shard_dir,
            ShardMeta {
                cluster_id: 98,
                shard_id: 0,
                num_shards: 1,
                topology_gen: 1,
                partition: part,
                coordinator_epoch: 0,
                last_writer_id: None,
            },
            db_cfg.clone(),
        )
        .unwrap();
        let srv = ShardServer::start(
            &shard_dir,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            db_cfg,
            16,
        )
        .unwrap();
        let cluster_cfg = ClusterConfig {
            cluster_id: 98,
            topology_gen: 1,
            partition: part,
            endpoints: vec![srv.local_addr()],
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(10),
        };
        let mut scfg = ShardedTxConfig::new(cluster_cfg.clone());
        scfg.full_fsync = false;
        let engine = TxEngine::open_sharded(&tc_dir, scfg.clone(), TxConfig::default()).unwrap();

        // Cap per-batch frame bytes to 256 B on this backend instance: each tx writes a 128 B
        // value (~142 B encoded + 14 B header = 156 B), so 1 tx fits per batch while any 2nd tx
        // (~298 B > 256 B) MUST defer.
        if let Backend::Sharded(ref sharded) = engine.inner.backend {
            sharded.set_test_max_batch_frame_bytes(256);
        } else {
            unreachable!();
        }

        // Hold `leader_active` so followers f1, f2, f3 deterministically enqueue in strict FIFO
        // order before the leader batch starts draining `q.pending`.
        {
            let mut q = engine.inner.commit_mu.lock().unwrap();
            q.leader_active = true;
        }

        let (done_tx, done_rx) = mpsc::channel::<(usize, Result<u64>)>();
        let mut follower_handles = Vec::new();
        for idx in 1..=3usize {
            let eng = engine.clone();
            let tx_ch = done_tx.clone();
            follower_handles.push(thread::spawn(move || {
                let mut tx = eng.begin().unwrap();
                let k = format!("defer-k-{idx}");
                let v = vec![(0xA0 + idx) as u8; 128];
                tx.put(k.as_bytes(), &v).unwrap();
                let res = tx.commit();
                let _ = tx_ch.send((idx, res));
            }));
            // Wait until this follower is sitting in `q.pending` before spawning the next,
            // guaranteeing FIFO arrival order [f1, f2, f3].
            let wait_deadline = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                let pending = engine.inner.commit_mu.lock().unwrap().pending.len();
                if pending >= idx {
                    break;
                }
                assert!(
                    std::time::Instant::now() < wait_deadline,
                    "timed out waiting for follower {idx} to enqueue"
                );
                thread::sleep(Duration::from_millis(1));
            }
        }

        // Execute leader `l0` directly through `run_as_leader`, which drains [f1, f2, f3],
        // commits `l0`, defers [f1, f2, f3], and promotes them in FIFO order across 4 batches.
        let l0_key = b"defer-k-0".to_vec();
        let l0_hash = engine.inner.hash_key(&l0_key);
        let l0_req = PendingCommit {
            read_ts: 0,
            read_hashes: Vec::new(),
            write_hashes: vec![l0_hash],
            writes: vec![(l0_key, Some(vec![0xA0u8; 128]))],
            reply: None,
        };
        let l0_lsn = engine
            .inner
            .run_as_leader(l0_req)
            .expect("leader l0 must commit");
        assert_eq!(l0_lsn, 1);

        // Collect all 3 follower completions with a bounded timeout so a stranded follower
        // fails fast instead of hanging the test suite.
        let mut lsns = [0u64; 4];
        lsns[0] = l0_lsn;
        for _ in 0..3 {
            let (idx, res) = done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("deferred follower timed out (stranded without promotion or reply)");
            lsns[idx] = res.unwrap_or_else(|e| panic!("follower {idx} failed: {e:?}"));
        }
        for h in follower_handles {
            h.join().unwrap();
        }

        // Strict FIFO batch-by-batch deferral: l0=1, f1=2, f2=3, f3=4.
        assert_eq!(
            lsns,
            [1, 2, 3, 4],
            "expected strict FIFO deferral across 4 batches, got {lsns:?}"
        );
        let st = engine.stats();
        assert_eq!(st.tx_committed, 4);
        assert_eq!(
            st.batches_committed, 4,
            "expected 4 separate batches due to deferral, got {}",
            st.batches_committed
        );

        // Verify all 4 acked values both before close and after reopening the sharded engine.
        {
            let mut ro = engine.begin().unwrap();
            for idx in 0..4usize {
                let k = format!("defer-k-{idx}");
                let got = ro
                    .get(k.as_bytes())
                    .unwrap()
                    .unwrap_or_else(|| panic!("acked key {k} missing before reopen"));
                assert_eq!(got, vec![(0xA0 + idx) as u8; 128]);
            }
            ro.commit().unwrap();
        }
        drop(engine);

        let reopened = TxEngine::open_sharded(&tc_dir, scfg, TxConfig::default()).unwrap();
        assert_eq!(reopened.stats().current_lsn, 4);
        {
            let mut ro = reopened.begin().unwrap();
            for idx in 0..4usize {
                let k = format!("defer-k-{idx}");
                let got = ro
                    .get(k.as_bytes())
                    .unwrap()
                    .unwrap_or_else(|| panic!("acked key {k} missing after reopen"));
                assert_eq!(got, vec![(0xA0 + idx) as u8; 128]);
            }
            ro.commit().unwrap();
        }
        drop(reopened);
        srv.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    }
}

// Run the published quick start as a doctest.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;
