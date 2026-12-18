use std::collections::HashMap;
use std::io::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use ramdb::{Database, ReadView, SnapshotHandle};

use crate::commit::{BatchExecution, PendingCommit, ReplySlot, TxDecision, WriteOp};
use crate::conflict::ConflictTable;

const PARALLEL_APPLY_MIN_OPS: usize = 512;
const SNAPSHOT_ERROR_COOLDOWN: Duration = Duration::from_secs(30);

pub(crate) struct SnapshotTracking {
    pub(crate) last_error: Option<String>,
    pub(crate) retry_after: Option<Instant>,
}

pub(crate) struct LocalState {
    pub(crate) db: Database,
    pub(crate) current_lsn: u64,
    pub(crate) conflict_table: ConflictTable,
}

#[repr(align(128))]
pub(crate) struct CachePadded<T>(pub(crate) T);

pub(crate) struct LocalBackend {
    /// Shared pinned snapshot for the latest durably committed epoch.
    /// Updated BEFORE waking committed callers so subsequent `begin()` calls linearize after them.
    pub(crate) latest_view: CachePadded<RwLock<Arc<ReadView>>>,
    pub(crate) inflight_snap: Mutex<Option<SnapshotHandle>>,
    pub(crate) snapshot_state: Mutex<SnapshotTracking>,
    pub(crate) state: Mutex<LocalState>,
    pub(crate) auto_snapshot: bool,
}

impl Drop for LocalBackend {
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

impl LocalBackend {
    pub(crate) fn new(
        db: Database,
        current_lsn: u64,
        initial_view: Arc<ReadView>,
        conflict_table: ConflictTable,
        auto_snapshot: bool,
    ) -> Self {
        Self {
            latest_view: CachePadded(RwLock::new(initial_view)),
            inflight_snap: Mutex::new(None),
            snapshot_state: Mutex::new(SnapshotTracking {
                last_error: None,
                retry_after: None,
            }),
            state: Mutex::new(LocalState {
                db,
                current_lsn,
                conflict_table,
            }),
            auto_snapshot,
        }
    }

    #[inline]
    pub(crate) fn latest_lsn(&self) -> u64 {
        self.latest_view.0.read().unwrap().lsn()
    }

    #[inline]
    pub(crate) fn snapshot_view(&self) -> Arc<ReadView> {
        Arc::clone(&self.latest_view.0.read().unwrap())
    }

    /// Reap a finished background snapshot without blocking. Holds `inflight_snap` across
    /// the instant `wait()` and `snapshot_state` update so a newly launched snapshot cannot
    /// race with recording the previous snapshot's error and retry cooldown.
    pub(crate) fn reap_finished_snapshot(&self) {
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

    pub(crate) fn last_snapshot_error(&self) -> Option<String> {
        self.reap_finished_snapshot();
        self.snapshot_state.lock().unwrap().last_error.clone()
    }

    pub(crate) fn execute_batch(
        &self,
        batch: Vec<PendingCommit>,
        tx_committed: &AtomicU64,
        tx_conflicts: &AtomicU64,
        batches_committed: &AtomicU64,
    ) -> BatchExecution {
        let mut local = self.state.lock().unwrap();

        let Some(target_lsn) = local.current_lsn.checked_add(1) else {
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

        // Validate transactions sequentially in arrival order and coalesce validated write sets
        // in serial order (last writer wins per key for blind writes).
        let mut replies: Vec<(Option<Arc<ReplySlot>>, TxDecision)> =
            Vec::with_capacity(batch.len());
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
                replies.push((item.reply, TxDecision::Conflict));
                continue;
            }
            for &h in &item.write_hashes {
                local.conflict_table.stamp(h, target_lsn);
            }
            for (k, v) in item.writes {
                coalesced.insert(k, v);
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
                deferred: Vec::new(),
            };
        }

        self.reap_finished_snapshot();
        let want_snap = self.auto_snapshot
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
                deferred: Vec::new(),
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
                let old_view =
                    std::mem::replace(&mut *self.latest_view.0.write().unwrap(), new_view);
                drop(old_view);

                tx_committed.fetch_add(validated_count, Ordering::Relaxed);
                batches_committed.fetch_add(1, Ordering::Relaxed);

                BatchExecution::Success {
                    committed_lsn: Some(committed_lsn),
                    replies,
                    deferred: Vec::new(),
                }
            }
            Err(e) => BatchExecution::Fatal {
                replies,
                deferred: Vec::new(),
                reason: format!("WAL sync failed: {e}"),
                uncertain: true,
            },
        }
    }
}

fn log_snapshot_error(msg: &str) {
    let _ = writeln!(
        std::io::stderr(),
        "ramdb-tx background snapshot failed: {msg}"
    );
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
