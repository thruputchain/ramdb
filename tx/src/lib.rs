//! `ramdb-tx`: Deuteronomy-style strictly serializable transaction layer built on [`ramdb`].
//!
//! Separates transaction concurrency control (TC) from the underlying RAM-resident key-value
//! record store (DC):
//! - **Strict serializability** via optimistic concurrency control (OCC) against a monotonic
//!   direct-mapped conflict timestamp table and serial group-commit validation.
//! - **Read-only fast path:** read-only transactions read from a shared per-epoch pinned
//!   [`ReadView`] and commit with zero validation, zero locking, and zero `fdatasync`.
//! - **Flat-combining group commit:** concurrent read-write committers batch into a single
//!   durable `ramdb` epoch (one `fdatasync` per batch) with single-batch baton-passing leadership,
//!   coalescing validated writes in serial order so blind writes stay strictly serializable under
//!   parallel `Writer` apply.
//! - **Zero extra dependencies and 100% safe Rust** (`#![forbid(unsafe_code)]`).

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::hash::BuildHasher;
use std::io::Write as _;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use ramdb::format::item_fits;
use ramdb::{Config, Database, ReadView, SnapshotHandle, TornTailReason};

const PARALLEL_APPLY_MIN_OPS: usize = 512;
const SNAPSHOT_ERROR_COOLDOWN: Duration = Duration::from_secs(30);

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
    /// is true (local mode).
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

/// Errors returned by [`TxEngine`] and [`Tx`].
#[derive(Debug)]
pub enum TxError {
    /// Optimistic validation failed due to a concurrent write (or conflict-table hash collision).
    /// Safe to retry with a fresh transaction.
    Conflict,
    /// The pinned snapshot is no longer available on the storage backend.
    /// Safe to retry with a fresh transaction.
    SnapshotExpired,
    /// Invalid key or configuration parameter (for example, an empty key). Do not retry.
    InvalidArgument(String),
    /// Key/value exceeded backend item limits or commit queue capacity was reached.
    LimitExceeded(String),
    /// Caller attempted to use or commit a transaction after a prior operation returned an error.
    TxPoisoned,
    /// Transient read I/O failure; this transaction is aborted while the engine stays healthy.
    ReadIo(std::io::Error),
    /// Commit durability is uncertain (for example, WAL `sync()` returned an I/O error).
    /// Do NOT blindly retry; reopen the database and inspect committed state.
    CommitUnknown(String),
    /// Engine fail-stopped after a fatal or uncertain storage error. Drop and reopen to recover.
    EnginePoisoned(String),
    /// Error opening or recovering the underlying storage engine.
    Storage(ramdb::Error),
}

impl TxError {
    /// Returns `true` when retrying the transaction from a fresh [`TxEngine::begin`] is safe.
    #[inline]
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Conflict | Self::SnapshotExpired)
    }
}

impl fmt::Display for TxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict => write!(f, "transaction conflict"),
            Self::SnapshotExpired => write!(f, "transaction snapshot expired"),
            Self::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Self::LimitExceeded(msg) => write!(f, "limit exceeded: {msg}"),
            Self::TxPoisoned => write!(f, "transaction poisoned by an earlier error"),
            Self::ReadIo(e) => write!(f, "read I/O error: {e}"),
            Self::CommitUnknown(msg) => write!(f, "commit durability uncertain: {msg}"),
            Self::EnginePoisoned(msg) => write!(f, "transaction engine poisoned: {msg}"),
            Self::Storage(e) => write!(f, "storage error: {e}"),
        }
    }
}

impl std::error::Error for TxError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ReadIo(e) => Some(e),
            Self::Storage(e) => Some(e),
            _ => None,
        }
    }
}

impl From<ramdb::Error> for TxError {
    fn from(err: ramdb::Error) -> Self {
        Self::Storage(err)
    }
}

/// Convenience result alias for `ramdb-tx`.
pub type Result<T> = std::result::Result<T, TxError>;

/// Point-in-time metrics for [`TxEngine`].
#[derive(Clone, Debug)]
pub struct TxStats {
    /// Current durable exclusive LSN visible to new transactions.
    pub current_lsn: u64,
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
    /// Trailing WAL bytes truncated as a torn tail when this engine opened (`0` on clean open).
    pub torn_tail_bytes_truncated: u64,
    /// Reason a torn WAL tail was truncated on open, if [`TxStats::torn_tail_bytes_truncated`] > 0.
    pub torn_tail_reason: Option<TornTailReason>,
}

/// Leader-owned direct-mapped monotonic conflict timestamp table.
///
/// Invariant: for every key `k` committed since open at post-commit LSN `last_lsn(k) > open_lsn`,
/// `slots[hash(k) & mask] >= last_lsn(k)`. Every `Tx` created on this engine has
/// `read_ts >= open_lsn`, so zero-initialized slots never miss a conflict for post-open writes.
/// Because slots only ever increase, hash collisions can cause conservative false aborts but
/// never a false commit, with fixed O(1) memory and zero GC.
struct ConflictTable {
    slots: Box<[u64]>,
    mask: usize,
}

impl ConflictTable {
    fn new(slots: usize) -> Self {
        debug_assert!(slots.is_power_of_two());
        Self {
            slots: vec![0u64; slots].into_boxed_slice(),
            mask: slots - 1,
        }
    }

    #[inline]
    fn get(&self, hash: u64) -> u64 {
        self.slots[(hash as usize) & self.mask]
    }

    #[inline]
    fn stamp(&mut self, hash: u64, commit_lsn: u64) {
        let idx = (hash as usize) & self.mask;
        debug_assert!(commit_lsn >= self.slots[idx]);
        self.slots[idx] = commit_lsn;
    }
}

type WriteOp = (Vec<u8>, Option<Vec<u8>>);

enum SlotState {
    Waiting,
    PromoteToLeader(PendingCommit),
    Done(Result<u64>),
}

enum SlotOutcome {
    PromoteToLeader(PendingCommit),
    Done(Result<u64>),
}

struct ReplySlot {
    mu: Mutex<SlotState>,
    cv: Condvar,
}

impl ReplySlot {
    fn new() -> Self {
        Self {
            mu: Mutex::new(SlotState::Waiting),
            cv: Condvar::new(),
        }
    }

    fn complete(&self, res: Result<u64>) {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(*g, SlotState::Waiting) {
            *g = SlotState::Done(res);
            self.cv.notify_one();
        }
    }

    fn promote(&self, req: PendingCommit) {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(*g, SlotState::Waiting) {
            *g = SlotState::PromoteToLeader(req);
            self.cv.notify_one();
        }
    }

    fn wait(&self) -> SlotOutcome {
        let mut g = self.mu.lock().unwrap();
        while matches!(*g, SlotState::Waiting) {
            g = self.cv.wait(g).unwrap();
        }
        match std::mem::replace(&mut *g, SlotState::Waiting) {
            SlotState::PromoteToLeader(req) => SlotOutcome::PromoteToLeader(req),
            SlotState::Done(res) => SlotOutcome::Done(res),
            SlotState::Waiting => unreachable!(),
        }
    }
}

struct PendingCommit {
    read_ts: u64,
    read_hashes: Vec<u64>,
    write_hashes: Vec<u64>,
    writes: Vec<WriteOp>,
    reply: Option<Arc<ReplySlot>>,
}

struct CommitQueue {
    leader_active: bool,
    pending: VecDeque<PendingCommit>,
    poisoned: Option<String>,
}

struct SnapshotTracking {
    last_error: Option<String>,
    retry_after: Option<Instant>,
}

struct LocalBackend {
    db: Database,
    current_lsn: u64,
    conflict_table: ConflictTable,
}

enum Backend {
    Local(Mutex<LocalBackend>),
}

enum BatchExecution {
    Success {
        committed_lsn: Option<u64>,
        replies: Vec<(Option<Arc<ReplySlot>>, bool)>,
    },
    Fatal {
        replies: Vec<(Option<Arc<ReplySlot>>, bool)>,
        reason: String,
        uncertain: bool,
    },
}

fn log_snapshot_error(msg: &str) {
    let _ = writeln!(
        std::io::stderr(),
        "ramdb-tx background snapshot failed: {msg}"
    );
}

struct EngineInner {
    cfg: TxConfig,
    max_item_bytes: usize,
    key_hasher: RandomState,
    torn_tail_bytes_truncated: u64,
    torn_tail_reason: Option<TornTailReason>,
    /// Shared pinned snapshot for the latest durably committed epoch.
    /// Updated BEFORE waking committed callers so subsequent `begin()` calls linearize after them.
    latest_view: RwLock<Arc<ReadView>>,
    /// Mirrors `commit_mu.poisoned.is_some()` for lock-free `begin()` checks.
    poisoned: AtomicBool,
    /// Lock hierarchy (outer -> inner; locks on separate branches are never nested):
    /// - `backend` -> `latest_view`
    /// - `backend` -> `inflight_snap` -> `snapshot_state`
    /// - `commit_mu` (leaf lock; never nested with `backend`, `latest_view`, or `ReplySlot.mu`)
    /// - `ReplySlot.mu` (leaf lock)
    commit_mu: Mutex<CommitQueue>,
    inflight_snap: Mutex<Option<SnapshotHandle>>,
    snapshot_state: Mutex<SnapshotTracking>,
    backend: Backend,
    tx_committed: AtomicU64,
    tx_read_only_committed: AtomicU64,
    tx_conflicts: AtomicU64,
    batches_committed: AtomicU64,
    retry_jitter: AtomicU64,
}

impl Drop for EngineInner {
    fn drop(&mut self) {
        let handle = self
            .inflight_snap
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(h) = handle {
            let _ = h.wait();
        }
    }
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
        let stranded = std::mem::take(&mut q.pending);
        (msg, stranded)
    }

    /// Reap a finished background snapshot without blocking. Holds `inflight_snap` across
    /// the instant `wait()` and `snapshot_state` update so a newly launched snapshot cannot
    /// race with recording the previous snapshot's error and retry cooldown.
    fn reap_finished_snapshot(&self) {
        let mut slot = self.inflight_snap.lock().unwrap();
        if slot.as_ref().is_some_and(SnapshotHandle::is_finished) {
            let handle = slot.take().unwrap();
            match handle.wait() {
                Ok(_) => {
                    let mut st = self.snapshot_state.lock().unwrap();
                    st.last_error = None;
                    st.retry_after = None;
                }
                Err(ramdb::Error::Busy) => {}
                Err(e) => {
                    let msg = format!("{e}");
                    log_snapshot_error(&msg);
                    let mut st = self.snapshot_state.lock().unwrap();
                    st.last_error = Some(msg);
                    st.retry_after = Some(Instant::now() + SNAPSHOT_ERROR_COOLDOWN);
                }
            }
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
                if q.pending.len() >= self.cfg.max_queued_commits {
                    return Err(TxError::LimitExceeded(format!(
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

        {
            let mut q = self.commit_mu.lock().unwrap();
            if let Some(ref msg) = q.poisoned {
                let err_msg = msg.clone();
                q.leader_active = false;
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
        }

        match self.execute_local_batch(batch) {
            BatchExecution::Success {
                committed_lsn,
                replies,
            } => {
                // Hand off leadership (or release it) before waking this batch's followers.
                let (next_leader, poison_stranded) = {
                    let mut q = self.commit_mu.lock().unwrap();
                    if let Some(ref msg) = q.poisoned {
                        let reason = msg.clone();
                        q.leader_active = false;
                        let stranded = std::mem::take(&mut q.pending);
                        (None, Some((reason, stranded)))
                    } else if let Some(next) = q.pending.pop_front() {
                        if let Some(ref slot) = next.reply {
                            guard.in_flight_replies.push(Arc::clone(slot));
                        }
                        (Some(next), None)
                    } else {
                        q.leader_active = false;
                        (None, None)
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
                for (slot_opt, passed) in replies {
                    let res = match (passed, committed_lsn) {
                        (true, Some(lsn)) => Ok(lsn),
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
                reason,
                uncertain,
            } => {
                // Publish poison BEFORE waking any failed follower so subsequent begin()/stats()
                // calls strictly observe the fail-stop state.
                let (poison_msg, stranded) = self.poison_queue_and_drain(&reason);
                let leader_result = deliver_batch_failure(replies, &poison_msg, uncertain);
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

    fn execute_local_batch(&self, batch: Vec<PendingCommit>) -> BatchExecution {
        let Backend::Local(ref local_mu) = self.backend;
        let mut local = local_mu.lock().unwrap();

        let Some(target_lsn) = local.current_lsn.checked_add(1) else {
            let replies = batch.into_iter().map(|i| (i.reply, true)).collect();
            return BatchExecution::Fatal {
                replies,
                reason: "LSN overflow".to_string(),
                uncertain: false,
            };
        };

        // Validate transactions sequentially in arrival order and coalesce validated write sets
        // in serial order (last writer wins per key for blind writes).
        let mut replies: Vec<(Option<Arc<ReplySlot>>, bool)> = Vec::with_capacity(batch.len());
        let mut coalesced: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::new();
        let mut validated_count = 0u64;
        let mut conflict_count = 0u64;

        for item in batch {
            let mut conflict = false;
            for &h in &item.read_hashes {
                if local.conflict_table.get(h) > item.read_ts {
                    conflict = true;
                    break;
                }
            }
            if conflict {
                conflict_count += 1;
                replies.push((item.reply, false));
                continue;
            }
            for &h in &item.write_hashes {
                local.conflict_table.stamp(h, target_lsn);
            }
            for (k, v) in item.writes {
                coalesced.insert(k, v);
            }
            validated_count += 1;
            replies.push((item.reply, true));
        }

        if conflict_count > 0 {
            self.tx_conflicts
                .fetch_add(conflict_count, Ordering::Relaxed);
        }

        if validated_count == 0 {
            return BatchExecution::Success {
                committed_lsn: None,
                replies,
            };
        }

        self.reap_finished_snapshot();
        let want_snap = self.cfg.auto_snapshot
            && self.inflight_snap.lock().unwrap().is_none()
            && self
                .snapshot_state
                .lock()
                .unwrap()
                .retry_after
                .is_none_or(|t| Instant::now() >= t)
            && local.db.snapshot_recommended()
            && !local.db.stats().snapshot_in_progress;

        let ops: Vec<WriteOp> = coalesced.into_iter().collect();
        let epoch = local.db.begin_epoch();
        let apply_err = apply_unique_ops(&epoch, &ops);
        if let Some(e) = apply_err {
            drop(epoch);
            return BatchExecution::Fatal {
                replies,
                reason: format!("epoch apply failed: {e}"),
                uncertain: false,
            };
        }

        let sync_res = if want_snap {
            epoch.sync_and_snapshot().map(|(lsn, handle)| {
                *self.inflight_snap.lock().unwrap() = Some(handle);
                lsn
            })
        } else {
            epoch.sync()
        };

        match sync_res {
            Ok(committed_lsn) => {
                debug_assert_eq!(committed_lsn, target_lsn);
                local.current_lsn = committed_lsn;
                let new_view = Arc::new(local.db.snapshot());
                debug_assert_eq!(new_view.lsn(), committed_lsn);
                // Publish new ReadView BEFORE returning/waking committed callers for linearizability,
                // and drop the previous ReadView outside the write lock so unpinning does not block readers.
                let old_view = std::mem::replace(&mut *self.latest_view.write().unwrap(), new_view);
                drop(old_view);

                self.tx_committed
                    .fetch_add(validated_count, Ordering::Relaxed);
                self.batches_committed.fetch_add(1, Ordering::Relaxed);

                BatchExecution::Success {
                    committed_lsn: Some(committed_lsn),
                    replies,
                }
            }
            Err(e) => BatchExecution::Fatal {
                replies,
                reason: format!("WAL sync failed: {e}"),
                uncertain: true,
            },
        }
    }
}

fn deliver_batch_failure(
    replies: Vec<(Option<Arc<ReplySlot>>, bool)>,
    reason: &str,
    uncertain: bool,
) -> Option<Result<u64>> {
    let mut leader_result = None;
    for (slot_opt, passed) in replies {
        let err = if !passed {
            TxError::Conflict
        } else if uncertain {
            TxError::CommitUnknown(reason.to_string())
        } else {
            TxError::EnginePoisoned(reason.to_string())
        };
        if let Some(slot) = slot_opt {
            slot.complete(Err(err));
        } else {
            leader_result = Some(Err(err));
        }
    }
    leader_result
}

fn apply_worker_count() -> usize {
    static WORKERS: OnceLock<usize> = OnceLock::new();
    *WORKERS.get_or_init(|| {
        thread::available_parallelism()
            .map(|n| n.get().clamp(1, 8))
            .unwrap_or(1)
    })
}

fn apply_chunk(epoch: &ramdb::Epoch<'_>, chunk: &[WriteOp]) -> Option<ramdb::Error> {
    let mut writer = epoch.writer();
    for (k, v) in chunk {
        let res = match v {
            Some(val) => writer.put(k, val),
            None => writer.remove(k),
        };
        if let Err(e) = res {
            return Some(e);
        }
    }
    None
}

/// Apply a slice of **key-unique** operations into `epoch`, running chunk 0 inline on the
/// leader and spawning `workers - 1` scoped helpers for large batches (falling back inline
/// if thread spawning fails).
fn apply_unique_ops(epoch: &ramdb::Epoch<'_>, ops: &[WriteOp]) -> Option<ramdb::Error> {
    let workers = apply_worker_count().min(ops.len());
    if ops.len() < PARALLEL_APPLY_MIN_OPS || workers <= 1 {
        return apply_chunk(epoch, ops);
    }

    let chunk_size = ops.len().div_ceil(workers);
    let chunks: Vec<&[WriteOp]> = ops.chunks(chunk_size).collect();
    let mut errs: Vec<Option<ramdb::Error>> = (0..chunks.len()).map(|_| None).collect();
    let mut unspawned: Vec<usize> = Vec::new();

    thread::scope(|s| {
        let (first_err, rest_errs) = errs.split_first_mut().unwrap();
        for (offset, (&chunk, err_slot)) in chunks[1..].iter().zip(rest_errs.iter_mut()).enumerate()
        {
            if thread::Builder::new()
                .name("ramdb-tx-apply".into())
                .spawn_scoped(s, move || {
                    *err_slot = apply_chunk(epoch, chunk);
                })
                .is_err()
            {
                unspawned.push(offset + 1);
            }
        }
        *first_err = apply_chunk(epoch, chunks[0]);
    });

    if errs.iter().any(Option::is_some) {
        return errs.into_iter().flatten().next();
    }

    for idx in unspawned {
        if let Some(e) = apply_chunk(epoch, chunks[idx]) {
            return Some(e);
        }
    }
    None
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

        let inner = Arc::new(EngineInner {
            cfg: tx_cfg,
            max_item_bytes,
            key_hasher: RandomState::new(),
            torn_tail_bytes_truncated: db_stats.torn_tail_bytes_truncated,
            torn_tail_reason: db_stats.torn_tail_reason,
            latest_view: RwLock::new(initial_view),
            poisoned: AtomicBool::new(false),
            commit_mu: Mutex::new(CommitQueue {
                leader_active: false,
                pending: VecDeque::new(),
                poisoned: None,
            }),
            inflight_snap: Mutex::new(None),
            snapshot_state: Mutex::new(SnapshotTracking {
                last_error: None,
                retry_after: None,
            }),
            backend: Backend::Local(Mutex::new(LocalBackend {
                db,
                current_lsn,
                conflict_table,
            })),
            tx_committed: AtomicU64::new(0),
            tx_read_only_committed: AtomicU64::new(0),
            tx_conflicts: AtomicU64::new(0),
            batches_committed: AtomicU64::new(0),
            retry_jitter: AtomicU64::new(1),
        });

        Ok(Self { inner })
    }

    /// Begin a new strictly serializable transaction pinned at the latest durably committed LSN.
    pub fn begin(&self) -> Result<Tx> {
        self.inner.check_not_poisoned()?;
        let view = Arc::clone(&self.inner.latest_view.read().unwrap());
        Ok(Tx {
            engine: Arc::clone(&self.inner),
            view: Some(view),
            read_hashes: Vec::new(),
            write_set: HashMap::new(),
            poisoned: false,
            _not_sync: PhantomData,
        })
    }

    /// Execute `f` inside a strictly serializable transaction, automatically retrying on
    /// [`TxError::Conflict`] or [`TxError::SnapshotExpired`] up to [`TxConfig::max_retries`].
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
        self.inner.reap_finished_snapshot();
        let current_lsn = self.inner.latest_view.read().unwrap().lsn();
        let poisoned = self.inner.poisoned.load(Ordering::Acquire);
        let last_snapshot_error = self.inner.snapshot_state.lock().unwrap().last_error.clone();
        TxStats {
            current_lsn,
            tx_committed: self.inner.tx_committed.load(Ordering::Relaxed),
            tx_read_only_committed: self.inner.tx_read_only_committed.load(Ordering::Relaxed),
            tx_conflicts: self.inner.tx_conflicts.load(Ordering::Relaxed),
            batches_committed: self.inner.batches_committed.load(Ordering::Relaxed),
            poisoned,
            last_snapshot_error,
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
    view: Option<Arc<ReadView>>,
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
        self.view.as_ref().map(|v| v.lsn()).unwrap_or(0)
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
        Ok(self.view.as_ref().unwrap().get(key))
    }

    /// Zero-copy read of `key` via callback `f` (observing prior writes in this transaction).
    ///
    /// In local mode, `f` runs while holding a shard read lock for keys not in the local write
    /// set; `f` must remain short and must not re-enter the engine.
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
        let mut cb = Some(f);
        if let Some(out) = self
            .view
            .as_ref()
            .unwrap()
            .get_with(key, |v| cb.take().unwrap()(Some(v)))
        {
            Ok(out)
        } else {
            Ok(cb.take().unwrap()(None))
        }
    }

    /// Read multiple keys at this transaction's snapshot in order.
    pub fn get_many(&mut self, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>> {
        if self.poisoned {
            return Err(TxError::TxPoisoned);
        }
        let mut out = Vec::with_capacity(keys.len());
        for &k in keys {
            out.push(self.get(k)?);
        }
        Ok(out)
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
    /// Read-only transactions (empty write set) linearize at [`Tx::read_lsn`] with zero
    /// validation, zero locking, and zero `fdatasync`.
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
                .fetch_add(1, Ordering::Relaxed);
            return Ok(read_ts);
        }

        // Release pinned ReadView before blocking on group commit / fdatasync.
        drop(self.view.take());

        let mut writes = Vec::with_capacity(self.write_set.len());
        let mut write_hashes = Vec::with_capacity(self.write_set.len());
        for (k, v) in self.write_set.drain() {
            write_hashes.push(self.engine.hash_key(&k));
            writes.push((k, v));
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
    fn conflict_table_is_monotonic_and_preserves_older_writes_on_collision() {
        let mut ct = ConflictTable::new(64);
        assert_eq!(ct.get(7), 0);
        ct.stamp(7, 3);
        assert_eq!(ct.get(7), 3);
        // Hash 7 + 64 collides in slot 7; monotonic overwrite preserves >= 3 for both keys.
        ct.stamp(7 + 64, 5);
        assert_eq!(ct.get(7), 5);
        assert_eq!(ct.get(7 + 64), 5);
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
        assert!(matches!(tx.commit(), Err(TxError::LimitExceeded(_))));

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
    fn deliver_batch_failure_preserves_conflict_vs_commit_unknown() {
        let conflict_slot = Arc::new(ReplySlot::new());
        let validated_slot = Arc::new(ReplySlot::new());
        let replies = vec![
            (None, true),
            (Some(Arc::clone(&conflict_slot)), false),
            (Some(Arc::clone(&validated_slot)), true),
        ];

        let leader_res = deliver_batch_failure(replies, "WAL sync failed: EIO", true);
        assert!(matches!(leader_res, Some(Err(TxError::CommitUnknown(_)))));
        assert!(matches!(
            conflict_slot.wait(),
            SlotOutcome::Done(Err(TxError::Conflict))
        ));
        assert!(matches!(
            validated_slot.wait(),
            SlotOutcome::Done(Err(TxError::CommitUnknown(_)))
        ));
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
            let Backend::Local(ref mu) = engine.inner.backend;
            mu.lock().unwrap().current_lsn = u64::MAX;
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
}
