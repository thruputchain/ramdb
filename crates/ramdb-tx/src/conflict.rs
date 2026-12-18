/// Leader-owned direct-mapped monotonic conflict timestamp table.
///
/// Invariant: for every key `k` committed since open at post-commit LSN `last_lsn(k) > open_lsn`,
/// `slots[hash(k) & mask] >= last_lsn(k)`. Every `Tx` created on this engine has
/// `read_ts >= open_lsn`, so zero-initialized slots never miss a conflict for post-open writes.
/// Because slots only ever increase, hash collisions can cause conservative false aborts but
/// never a false commit, with fixed O(1) memory and zero GC.
pub(crate) struct ConflictTable {
    slots: Box<[u64]>,
    mask: usize,
}

impl ConflictTable {
    pub(crate) fn new(slots: usize) -> Self {
        debug_assert!(slots.is_power_of_two());
        Self {
            slots: vec![0u64; slots].into_boxed_slice(),
            mask: slots - 1,
        }
    }

    #[inline]
    pub(crate) fn get(&self, hash: u64) -> u64 {
        self.slots[(hash as usize) & self.mask]
    }

    #[inline]
    pub(crate) fn stamp(&mut self, hash: u64, commit_lsn: u64) {
        let idx = (hash as usize) & self.mask;
        debug_assert!(commit_lsn >= self.slots[idx]);
        self.slots[idx] = commit_lsn;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
