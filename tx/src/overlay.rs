//! Short-horizon MVCC overlay for disaggregated async redo shipping.
//!
//! Holds immutable `Arc<EpochDelta>` write sets for epochs `(dc_confirmed_lsn, tc_durable_lsn]`
//! that have been durably persisted in the TC redo log (`TcLog`) but not yet confirmed across all
//! `N` shards.
//!
//! `begin()` atomically clones a single `Arc<OverlaySnapshot>` capturing `(read_ts, dc_base,
//! epochs)` from a cache-line-padded `RwLock`, preventing timestamp/base straddling with zero
//! per-transaction pin/unpin locking and automatic reclamation when the `Tx` drops.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex, RwLock};

use crate::local::CachePadded;

/// Immutable write set for one epoch `lsn` committed to the TC redo log.
pub(crate) struct EpochDelta {
    pub(crate) lsn: u64,
    pub(crate) writes: HashMap<Vec<u8>, Option<Vec<u8>>>,
}

/// Atomic point-in-time snapshot pinned by a sharded transaction on `begin()`.
pub(crate) struct OverlaySnapshot {
    /// Exclusive durable TC redo-log LSN at which this transaction linearizes (`read_ts`).
    pub(crate) read_ts: u64,
    /// Exclusive cluster-wide confirmed LSN on the shards (`dc_base <= read_ts`).
    /// Keys not found in `epochs` are read from `ShardReadPool` at this exact `dc_base`.
    pub(crate) dc_base: u64,
    /// Immutable ascending epochs covering `(dc_base, read_ts]`. Empty when caught up.
    pub(crate) epochs: Vec<Arc<EpochDelta>>,
}

impl OverlaySnapshot {
    /// Look up `key` in `(dc_base, read_ts]` from newest epoch to oldest.
    ///
    /// Returns `Some(Some(val))` for a Put, `Some(None)` for a Remove tombstone (stopping fallback
    /// to DC), or `None` if no in-flight epoch in `(dc_base, read_ts]` touched `key`.
    #[inline]
    pub(crate) fn lookup(&self, key: &[u8]) -> Option<Option<&[u8]>> {
        for epoch in self.epochs.iter().rev() {
            if let Some(entry) = epoch.writes.get(key) {
                return Some(entry.as_deref());
            }
        }
        None
    }
}

struct OverlayInner {
    tc_durable_lsn: u64,
    dc_confirmed_lsn: u64,
    epochs: VecDeque<Arc<EpochDelta>>,
    poisoned: Option<String>,
}

/// Coordinates the short-horizon MVCC overlay between the commit leader (producer) and the
/// background redo shipper thread (consumer), enforcing bounded in-flight lag `max_inflight`.
pub(crate) struct TcOverlay {
    max_inflight: usize,
    latest: CachePadded<RwLock<Arc<OverlaySnapshot>>>,
    mu: Mutex<OverlayInner>,
    cv: Condvar,
}

impl TcOverlay {
    pub(crate) fn new(initial_lsn: u64, max_inflight: usize) -> Self {
        let initial = Arc::new(OverlaySnapshot {
            read_ts: initial_lsn,
            dc_base: initial_lsn,
            epochs: Vec::new(),
        });
        Self {
            max_inflight,
            latest: CachePadded(RwLock::new(initial)),
            mu: Mutex::new(OverlayInner {
                tc_durable_lsn: initial_lsn,
                dc_confirmed_lsn: initial_lsn,
                epochs: VecDeque::new(),
                poisoned: None,
            }),
            cv: Condvar::new(),
        }
    }

    #[inline]
    pub(crate) fn snapshot(&self) -> Arc<OverlaySnapshot> {
        Arc::clone(&self.latest.0.read().unwrap())
    }

    #[inline]
    pub(crate) fn lsns(&self) -> (u64, u64) {
        let snap = self.latest.0.read().unwrap();
        (snap.read_ts, snap.dc_base)
    }

    #[inline]
    pub(crate) fn dc_confirmed_lsn(&self) -> u64 {
        self.latest.0.read().unwrap().dc_base
    }

    /// Block the commit leader if `tc_durable_lsn - dc_confirmed_lsn >= max_inflight`, waking as
    /// soon as the background shipper confirms an epoch or the engine poisons.
    ///
    /// Returns `Err(reason)` if the shipper poisoned the engine while waiting.
    pub(crate) fn wait_for_inflight_room(&self) -> std::result::Result<(), String> {
        if self.max_inflight == 0 {
            return Ok(());
        }
        let mut g = self.mu.lock().unwrap();
        loop {
            if let Some(ref msg) = g.poisoned {
                return Err(msg.clone());
            }
            assert!(
                g.dc_confirmed_lsn <= g.tc_durable_lsn,
                "dc_confirmed_lsn ({}) exceeded tc_durable_lsn ({})",
                g.dc_confirmed_lsn,
                g.tc_durable_lsn
            );
            if g.tc_durable_lsn - g.dc_confirmed_lsn < self.max_inflight as u64 {
                return Ok(());
            }
            g = self.cv.wait(g).unwrap();
        }
    }

    /// Publish a newly TC-durable epoch `lsn` (`== tc_durable_lsn + 1`) into the overlay and
    /// update `latest` BEFORE waking committed callers.
    ///
    /// Lock order: `mu` -> `latest.write()` (strictly one-way; readers only acquire `latest.read()`),
    /// ensuring `latest` snapshots can never be overwritten out of order by concurrent producer/consumer
    /// updates. Old `Arc<OverlaySnapshot>` is dropped after releasing both locks.
    pub(crate) fn publish_tc_epoch(&self, lsn: u64, writes: HashMap<Vec<u8>, Option<Vec<u8>>>) {
        assert!(
            self.max_inflight > 0,
            "publish_tc_epoch called in sync mode"
        );
        let delta = Arc::new(EpochDelta { lsn, writes });
        let old = {
            let mut g = self.mu.lock().unwrap();
            assert_eq!(
                lsn,
                g.tc_durable_lsn + 1,
                "TC overlay LSN must advance by 1"
            );
            g.tc_durable_lsn = lsn;
            g.epochs.push_back(delta);
            let new_snap = Arc::new(OverlaySnapshot {
                read_ts: g.tc_durable_lsn,
                dc_base: g.dc_confirmed_lsn,
                epochs: g.epochs.iter().cloned().collect(),
            });
            std::mem::replace(&mut *self.latest.0.write().unwrap(), new_snap)
        };
        drop(old);
    }

    /// Advance `dc_confirmed_lsn` in sync mode (where no overlay delta is retained).
    pub(crate) fn advance_sync_lsn(&self, lsn: u64) {
        let old = {
            let mut g = self.mu.lock().unwrap();
            assert_eq!(lsn, g.tc_durable_lsn + 1, "sync LSN must advance by 1");
            assert!(
                g.epochs.is_empty(),
                "sync mode must not hold overlay deltas"
            );
            g.tc_durable_lsn = lsn;
            g.dc_confirmed_lsn = lsn;
            let new_snap = Arc::new(OverlaySnapshot {
                read_ts: lsn,
                dc_base: lsn,
                epochs: Vec::new(),
            });
            std::mem::replace(&mut *self.latest.0.write().unwrap(), new_snap)
        };
        drop(old);
    }

    /// Called by the background shipper AFTER `Coordinator::commit_block` confirms `confirmed_lsn`
    /// across all `N` shards. Drops the covered overlay delta, publishes the updated snapshot, and
    /// wakes any backpressured commit leader.
    pub(crate) fn confirm_dc_epoch(&self, confirmed_lsn: u64) {
        let (old, evicted) = {
            let mut g = self.mu.lock().unwrap();
            assert_eq!(
                confirmed_lsn,
                g.dc_confirmed_lsn + 1,
                "DC confirmed LSN must advance by 1"
            );
            assert!(
                confirmed_lsn <= g.tc_durable_lsn,
                "DC confirmed LSN ({confirmed_lsn}) exceeded TC durable LSN ({})",
                g.tc_durable_lsn
            );
            g.dc_confirmed_lsn = confirmed_lsn;
            let evicted = g
                .epochs
                .pop_front()
                .expect("confirmed epoch missing from overlay");
            assert_eq!(
                evicted.lsn, confirmed_lsn,
                "overlay front epoch LSN mismatch"
            );
            let new_snap = Arc::new(OverlaySnapshot {
                read_ts: g.tc_durable_lsn,
                dc_base: g.dc_confirmed_lsn,
                epochs: g.epochs.iter().cloned().collect(),
            });
            let prev = std::mem::replace(&mut *self.latest.0.write().unwrap(), new_snap);
            self.cv.notify_all();
            (prev, evicted)
        };
        drop(old);
        drop(evicted);
    }

    /// Mark the overlay poisoned and wake any leader blocked on backpressure.
    pub(crate) fn mark_poisoned(&self, reason: &str) {
        let mut g = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if g.poisoned.is_none() {
            g.poisoned = Some(reason.to_string());
        }
        self.cv.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlay_lookup_prefers_newest_epoch_respects_tombstones_and_evicts_on_confirm() {
        let ov = TcOverlay::new(10, 4);
        assert_eq!(ov.snapshot().read_ts, 10);
        assert_eq!(ov.snapshot().dc_base, 10);

        let mut w11 = HashMap::new();
        w11.insert(b"a".to_vec(), Some(b"v11".to_vec()));
        w11.insert(b"b".to_vec(), Some(b"b11".to_vec()));
        ov.publish_tc_epoch(11, w11);

        let snap11 = ov.snapshot();
        assert_eq!(snap11.read_ts, 11);
        assert_eq!(snap11.dc_base, 10);
        assert_eq!(snap11.lookup(b"a"), Some(Some(b"v11".as_slice())));
        assert_eq!(snap11.lookup(b"missing"), None);

        let mut w12 = HashMap::new();
        w12.insert(b"a".to_vec(), None); // tombstone
        w12.insert(b"b".to_vec(), Some(b"b12".to_vec()));
        ov.publish_tc_epoch(12, w12);

        let snap12 = ov.snapshot();
        assert_eq!(snap12.lookup(b"a"), Some(None));
        assert_eq!(snap12.lookup(b"b"), Some(Some(b"b12".as_slice())));

        // Confirming epoch 11 and 12 evicts them from future snapshots while preserving snap11/12.
        ov.confirm_dc_epoch(11);
        ov.confirm_dc_epoch(12);
        let snap_clean = ov.snapshot();
        assert_eq!(snap_clean.read_ts, 12);
        assert_eq!(snap_clean.dc_base, 12);
        assert!(snap_clean.epochs.is_empty());

        // Old pinned snapshot still retains its exact Arc<EpochDelta> view.
        assert_eq!(snap11.lookup(b"a"), Some(Some(b"v11".as_slice())));
        assert_eq!(snap12.lookup(b"a"), Some(None));
    }

    #[test]
    fn wait_for_inflight_room_wakes_on_confirm_and_on_poison() {
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;

        let ov = Arc::new(TcOverlay::new(0, 2));
        ov.publish_tc_epoch(1, HashMap::new());
        ov.publish_tc_epoch(2, HashMap::new());
        assert_eq!(ov.dc_confirmed_lsn(), 0);

        // At capacity (2 == 2): waiter must block until confirm_dc_epoch frees a slot.
        let (tx1, rx1) = mpsc::channel();
        let ov1 = Arc::clone(&ov);
        let h1 = thread::spawn(move || {
            let res = ov1.wait_for_inflight_room();
            tx1.send(res).unwrap();
        });
        assert!(rx1.recv_timeout(Duration::from_millis(50)).is_err());
        ov.confirm_dc_epoch(1);
        assert_eq!(ov.dc_confirmed_lsn(), 1);
        assert_eq!(rx1.recv_timeout(Duration::from_secs(2)).unwrap(), Ok(()));
        h1.join().unwrap();

        // Fill back to capacity (lsn 3, inflight = 2), then poison and verify waiter wakes with Err.
        ov.publish_tc_epoch(3, HashMap::new());
        let (tx2, rx2) = mpsc::channel();
        let ov2 = Arc::clone(&ov);
        let h2 = thread::spawn(move || {
            let res = ov2.wait_for_inflight_room();
            tx2.send(res).unwrap();
        });
        assert!(rx2.recv_timeout(Duration::from_millis(50)).is_err());
        ov.mark_poisoned("shipper failed");
        assert_eq!(
            rx2.recv_timeout(Duration::from_secs(2)).unwrap(),
            Err("shipper failed".to_string())
        );
        h2.join().unwrap();
    }
}
