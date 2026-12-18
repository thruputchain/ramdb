//! Linearized tracking of `committed_lsn` and active pinned `ReadView`s.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

struct ViewsState {
    committed_lsn: u64,
    /// Refcounted map of pinned `view_lsn -> count`, sorted ascending by LSN.
    active: BTreeMap<u64, usize>,
    total_views: usize,
}

impl ViewsState {
    fn fast_gc_safe(&self) -> u64 {
        match self.active.keys().next().copied() {
            Some(oldest) => oldest.min(self.committed_lsn),
            None => self.committed_lsn,
        }
    }

    #[inline]
    fn debug_assert_invariants(&self) {
        debug_assert_eq!(self.active.is_empty(), self.total_views == 0);
        debug_assert!(self.active.len() <= self.total_views);
        #[cfg(test)]
        {
            debug_assert_eq!(self.total_views, self.active.values().sum::<usize>());
            debug_assert!(self.active.values().all(|&cnt| cnt > 0));
            debug_assert!(self.active.keys().all(|&lsn| lsn <= self.committed_lsn));
        }
    }
}

pub struct VersionTracker {
    /// Atomic mirror of `ViewsState::committed_lsn` for global-mutex-free single-key `Reader::get`.
    committed_lsn: AtomicU64,
    /// Monotonic lower bound on all active and future view LSNs (`min(committed_lsn, oldest_active)`).
    /// Any entry whose head has `entry.lsn < fast_gc_safe_lsn` has dead `prev` history.
    fast_gc_safe_lsn: AtomicU64,
    mu: Mutex<ViewsState>,
    gc_notify: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl VersionTracker {
    pub fn new(initial_committed_lsn: u64, gc_notify: Option<Arc<dyn Fn() + Send + Sync>>) -> Self {
        Self {
            committed_lsn: AtomicU64::new(initial_committed_lsn),
            fast_gc_safe_lsn: AtomicU64::new(initial_committed_lsn),
            mu: Mutex::new(ViewsState {
                committed_lsn: initial_committed_lsn,
                active: BTreeMap::new(),
                total_views: 0,
            }),
            gc_notify,
        }
    }

    /// Read current `committed_lsn`. Callers relying on GC protection MUST call this while
    /// holding the target shard's read lock (blocking shard GC while `Acquire` pairs with
    /// `advance_committed`'s `Release`).
    #[inline]
    pub fn committed_lsn(&self) -> u64 {
        self.committed_lsn.load(Ordering::Acquire)
    }

    /// Monotonically non-decreasing safe-reuse bound (`min(committed_lsn, oldest_active)`).
    /// Safe to load before or under a shard write lock (an earlier load is strictly conservative).
    /// Strict `<` check only: if `entry.lsn < fast_gc_safe_lsn()`, `entry.prev` is dead.
    #[inline]
    pub fn fast_gc_safe_lsn(&self) -> u64 {
        self.fast_gc_safe_lsn.load(Ordering::Acquire)
    }

    /// Atomically publish a newly durable commit LSN and update the GC safe bound.
    pub fn advance_committed(&self, new_lsn: u64) {
        #[cfg(test)]
        crate::sync_point::hit(crate::sync_point::SyncPoint::PublishBeforeCommitted);
        {
            let mut st = self.mu.lock().unwrap();
            debug_assert!(new_lsn >= st.committed_lsn);
            st.committed_lsn = new_lsn;
            // `committed_lsn` MUST be published before `fast_gc_safe_lsn` so no writer can
            // prune `entry.prev` before a reader acquiring the shard read lock sees `new_lsn`.
            self.committed_lsn.store(new_lsn, Ordering::Release);
            #[cfg(test)]
            crate::sync_point::hit(crate::sync_point::SyncPoint::PublishAfterCommittedBeforeFastGc);
            let next_safe = st.fast_gc_safe();
            debug_assert!(next_safe >= self.fast_gc_safe_lsn.load(Ordering::Relaxed));
            st.debug_assert_invariants();
            self.fast_gc_safe_lsn.store(next_safe, Ordering::Release);
        }
        if let Some(ref cb) = self.gc_notify {
            cb();
        }
    }

    /// Pin a new `ReadView` at the current `committed_lsn`.
    pub fn pin_view(&self) -> u64 {
        let mut st = self.mu.lock().unwrap();
        let lsn = st.committed_lsn;
        *st.active.entry(lsn).or_insert(0) += 1;
        st.total_views += 1;
        st.debug_assert_invariants();
        // `lsn == st.committed_lsn`, so `fast_gc_safe` does not decrease.
        lsn
    }

    /// Increment the pin count for an already-pinned `lsn` (used by `ReadView::clone`).
    pub fn clone_pin(&self, lsn: u64) {
        let mut st = self.mu.lock().unwrap();
        let entry = st
            .active
            .get_mut(&lsn)
            .expect("clone_pin called for unpinned LSN");
        *entry += 1;
        st.total_views += 1;
        st.debug_assert_invariants();
    }

    /// Release one pin on `lsn`. Notifies GC whenever the last reference to ANY pinned LSN
    /// disappears (even a non-oldest pin can free intermediate versions).
    pub fn unpin_view(&self, lsn: u64) {
        let lsn_removed = {
            let mut st = self.mu.lock().unwrap();
            let mut removed = false;
            if let Some(cnt) = st.active.get_mut(&lsn) {
                *cnt -= 1;
                if *cnt == 0 {
                    st.active.remove(&lsn);
                    removed = true;
                }
                st.total_views -= 1;
            }
            if removed {
                let next_safe = st.fast_gc_safe();
                debug_assert!(next_safe >= self.fast_gc_safe_lsn.load(Ordering::Relaxed));
                self.fast_gc_safe_lsn.store(next_safe, Ordering::Release);
            }
            st.debug_assert_invariants();
            removed
        };
        if lsn_removed {
            #[cfg(test)]
            crate::sync_point::hit(crate::sync_point::SyncPoint::UnpinAfterFastGcBeforeNotify);
            if let Some(ref cb) = self.gc_notify {
                cb();
            }
        }
    }

    /// Capture a consistent `(gc_committed, active_views_sorted)` watermark for background GC.
    pub fn gc_watermark(&self) -> (u64, Vec<u64>) {
        let st = self.mu.lock().unwrap();
        (st.committed_lsn, st.active.keys().copied().collect())
    }

    /// Return `(active_read_views, oldest_active_view_lsn)`.
    pub fn stats(&self) -> (usize, Option<u64>) {
        let st = self.mu.lock().unwrap();
        (st.total_views, st.active.keys().next().copied())
    }
}

/// Returns `true` if `active_views` (sorted ascending) contains any `view_lsn` in `(older_lsn, newer_lsn]`.
#[inline]
pub fn any_view_in_range(active_views: &[u64], older_lsn: u64, newer_lsn: u64) -> bool {
    if active_views.is_empty() || older_lsn >= newer_lsn {
        return false;
    }
    let idx = active_views.partition_point(|&v| v <= older_lsn);
    idx < active_views.len() && active_views[idx] <= newer_lsn
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_check_boundaries() {
        let views = vec![5, 10, 20];
        assert!(!any_view_in_range(&views, 0, 4));
        assert!(any_view_in_range(&views, 0, 5)); // 5 in (0, 5]
        assert!(!any_view_in_range(&views, 5, 9)); // 5 excluded
        assert!(any_view_in_range(&views, 5, 10)); // 10 included
        assert!(any_view_in_range(&views, 10, 25)); // 20 included
        assert!(!any_view_in_range(&views, 20, 30));
        assert!(!any_view_in_range(&[], 0, 100));
    }
}
