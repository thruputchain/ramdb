use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};

use crate::error::{Result, TxError};

pub(crate) type WriteOp = (Vec<u8>, Option<Vec<u8>>);

enum SlotState {
    Waiting,
    PromoteToLeader(PendingCommit),
    Done(Result<u64>),
}

pub(crate) enum SlotOutcome {
    PromoteToLeader(PendingCommit),
    Done(Result<u64>),
}

pub(crate) struct ReplySlot {
    mu: Mutex<SlotState>,
    cv: Condvar,
}

impl ReplySlot {
    pub(crate) fn new() -> Self {
        Self {
            mu: Mutex::new(SlotState::Waiting),
            cv: Condvar::new(),
        }
    }

    pub(crate) fn complete(&self, res: Result<u64>) {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(*g, SlotState::Waiting) {
            *g = SlotState::Done(res);
            self.cv.notify_one();
        }
    }

    pub(crate) fn promote(&self, req: PendingCommit) {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(*g, SlotState::Waiting) {
            *g = SlotState::PromoteToLeader(req);
            self.cv.notify_one();
        }
    }

    pub(crate) fn wait(&self) -> SlotOutcome {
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

pub(crate) struct PendingCommit {
    pub(crate) read_ts: u64,
    pub(crate) read_hashes: Vec<u64>,
    pub(crate) write_hashes: Vec<u64>,
    pub(crate) writes: Vec<WriteOp>,
    pub(crate) reply: Option<Arc<ReplySlot>>,
}

pub(crate) struct CommitQueue {
    pub(crate) leader_active: bool,
    /// Followers currently drained into the active batch (may be re-queued if deferred by shard
    /// wire limits). Counted toward `max_queued_commits` so deferrals cannot breach the cap.
    pub(crate) in_flight_followers: usize,
    pub(crate) pending: VecDeque<PendingCommit>,
    pub(crate) poisoned: Option<String>,
}

/// Per-transaction decision within a group-commit batch.
pub(crate) enum TxDecision {
    Committed,
    Conflict,
}

pub(crate) enum BatchExecution {
    Success {
        committed_lsn: Option<u64>,
        replies: Vec<(Option<Arc<ReplySlot>>, TxDecision)>,
        /// Transactions deferred to the next batch (for example when adding them would exceed a
        /// shard's wire frame or op-count limit). Re-queued at the front in arrival order.
        deferred: Vec<PendingCommit>,
    },
    Fatal {
        replies: Vec<(Option<Arc<ReplySlot>>, TxDecision)>,
        deferred: Vec<PendingCommit>,
        reason: String,
        uncertain: bool,
    },
}

pub(crate) fn deliver_batch_failure(
    replies: Vec<(Option<Arc<ReplySlot>>, TxDecision)>,
    reason: &str,
    uncertain: bool,
) -> Option<Result<u64>> {
    let mut leader_result = None;
    for (slot_opt, decision) in replies {
        let err = match decision {
            TxDecision::Conflict => TxError::Conflict,
            TxDecision::Committed => {
                if uncertain {
                    TxError::CommitUnknown(reason.to_string())
                } else {
                    TxError::EnginePoisoned(reason.to_string())
                }
            }
        };
        if let Some(slot) = slot_opt {
            slot.complete(Err(err));
        } else {
            leader_result = Some(Err(err));
        }
    }
    leader_result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deliver_batch_failure_preserves_conflict_and_commit_unknown() {
        let conflict_slot = Arc::new(ReplySlot::new());
        let validated_slot = Arc::new(ReplySlot::new());
        let replies = vec![
            (None, TxDecision::Committed),
            (Some(Arc::clone(&conflict_slot)), TxDecision::Conflict),
            (Some(Arc::clone(&validated_slot)), TxDecision::Committed),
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
}
