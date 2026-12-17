//! Safe, per-shard independently resizable MVCC hash map.
//!
//! Design:
//! - 100% safe Rust (zero `unsafe`).
//! - Precomputed SipHash-2-4 `u64` hash routes once: low bits pick the shard,
//!   middle bits (`hash >> shard_shift`) index the open-addressed table, and the
//!   top 7 bits form a 1-byte `ctrl` fingerprint (64 slots per cache line).
//! - Each entry holds the latest version inline (`kv: Box<[u8]>` storing `key || value`)
//!   plus a descending-LSN chain of `OldVersion`s for committed/pinned reads.
//! - Same-epoch updates overwrite in place with zero version growth.
//! - Cross-epoch updates reuse dead `OldVersion` buffers when `entry.lsn < fast_gc_safe_lsn`.
//! - Background GC sweeps only shards marked in `dirty_shards`, reclaiming dead history
//!   and committed tombstones without blocking readers or `sync()`.

use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::thread;

use crate::crc32c::crc32c;
use crate::error::{Error, Result};
use crate::format::{
    RecordKind, decode_chunk_records, decode_chunk_records_with_offsets,
    decode_validated_record_at, encode_put,
};
use crate::recovery::{ChunkMode, WaveChunk, recovery_worker_count};
use crate::siphash::SipHasher24;
use crate::version::{VersionTracker, any_view_in_range};

const CTRL_EMPTY: u8 = 0x00;
const CTRL_TOMBSTONE: u8 = 0x01;
const MIN_SHARD_CAP: usize = 16;
const NO_OLD_VERSION: u32 = u32::MAX;
/// Sentinel `OldVersion::lsn` marking a slot currently sitting in `ShardTable::free_old`.
const OLD_SLOT_FREE_LSN: u64 = u64::MAX;
/// Historical values up to this byte length live inline in `OldVersion` with zero heap allocation.
/// Covers 8-byte counters, 16-byte balances, and 32-byte hashes/addresses.
const INLINE_OLD_VAL_BYTES: usize = 32;
const MAX_RECYCLED_VAL_CAP: usize = 4096;
/// Per-shard warm retention bounds for pooled `OldVersion` slots across background GC sweeps.
const MIN_WARM_OLD_VERSIONS_PER_SHARD: usize = 16;
const MAX_WARM_OLD_VERSIONS_PER_SHARD: usize = 2048;
/// Maximum pooled `OldValue::Heap(Vec<u8>)` capacity retained per shard across GC sweeps.
const MAX_POOLED_HEAP_BYTES_PER_SHARD: usize = 16 * 1024;

const _: () = assert!(INLINE_OLD_VAL_BYTES <= u8::MAX as usize);
const _: () = assert!(MAX_WARM_OLD_VERSIONS_PER_SHARD < NO_OLD_VERSION as usize);

#[inline(always)]
fn h2_tag(hash: u64) -> u8 {
    // High bit always set (0x80..=0xFF), never colliding with EMPTY (0) or TOMBSTONE (1).
    0x80 | ((hash >> 57) as u8)
}

enum OldValue {
    /// Historical removal tombstone (or empty pooled slot).
    Tombstone,
    /// Small historical value stored inline (zero heap allocation).
    Inline {
        len: u8,
        buf: [u8; INLINE_OLD_VAL_BYTES],
    },
    /// Larger historical value stored in a reusable heap buffer.
    Heap(Vec<u8>),
}

impl OldValue {
    #[inline(always)]
    fn as_slice(&self) -> Option<&[u8]> {
        match self {
            Self::Tombstone => None,
            Self::Inline { len, buf } => Some(&buf[..usize::from(*len)]),
            Self::Heap(v) => Some(v.as_slice()),
        }
    }

    #[inline]
    fn set_from_slice(&mut self, src: &[u8]) {
        if src.len() <= INLINE_OLD_VAL_BYTES {
            let mut buf = [0u8; INLINE_OLD_VAL_BYTES];
            buf[..src.len()].copy_from_slice(src);
            *self = Self::Inline {
                len: src.len() as u8,
                buf,
            };
        } else if let Self::Heap(dst) = self {
            dst.clear();
            dst.extend_from_slice(src);
        } else {
            *self = Self::Heap(src.to_vec());
        }
    }
}

struct OldVersion {
    lsn: u64,
    prev: u32,
    tag: u8,
    value: OldValue,
}

const ENTRY_FLAG_REMOVED: u8 = 1 << 0;
const ENTRY_FLAG_IN_DIRTY_LIST: u8 = 1 << 1;

struct Entry {
    hash: u64,
    lsn: u64,
    /// Contiguous `[key (0..key_len) | latest_value (key_len..)]`. When `ENTRY_FLAG_REMOVED` is
    /// set, holds `[key]` (value bytes stripped).
    kv: Box<[u8]>,
    /// Index into `ShardTable::old_versions` for the strictly descending-LSN chain
    /// (`prev.lsn < self.lsn`), or `NO_OLD_VERSION` if none.
    prev: u32,
    key_len: u16,
    tag: u8,
    /// Bitflags (`ENTRY_FLAG_REMOVED`, `ENTRY_FLAG_IN_DIRTY_LIST`).
    flags: u8,
}

impl Entry {
    #[inline]
    fn new(hash: u64, lsn: u64, tag: u8, key: &[u8], val: &[u8]) -> Self {
        assert!(key.len() <= u16::MAX as usize, "key_len exceeds u16::MAX");
        let mut buf = Vec::with_capacity(key.len() + val.len());
        buf.extend_from_slice(key);
        buf.extend_from_slice(val);
        Self {
            hash,
            lsn,
            kv: buf.into_boxed_slice(),
            prev: NO_OLD_VERSION,
            key_len: key.len() as u16,
            tag,
            flags: 0,
        }
    }

    #[inline(always)]
    fn is_removed(&self) -> bool {
        (self.flags & ENTRY_FLAG_REMOVED) != 0
    }

    #[inline(always)]
    fn set_removed(&mut self, v: bool) {
        if v {
            self.flags |= ENTRY_FLAG_REMOVED;
        } else {
            self.flags &= !ENTRY_FLAG_REMOVED;
        }
    }

    #[inline(always)]
    fn is_in_dirty_list(&self) -> bool {
        (self.flags & ENTRY_FLAG_IN_DIRTY_LIST) != 0
    }

    #[inline(always)]
    fn set_in_dirty_list(&mut self, v: bool) {
        if v {
            self.flags |= ENTRY_FLAG_IN_DIRTY_LIST;
        } else {
            self.flags &= !ENTRY_FLAG_IN_DIRTY_LIST;
        }
    }

    #[inline(always)]
    fn key(&self) -> &[u8] {
        &self.kv[..self.key_len as usize]
    }

    #[inline(always)]
    fn latest_tagged(&self) -> Option<(u8, &[u8])> {
        if self.is_removed() {
            None
        } else {
            Some((self.tag, &self.kv[self.key_len as usize..]))
        }
    }

    #[inline]
    fn set_kv_value(&mut self, val: &[u8]) {
        let klen = self.key_len as usize;
        if !self.is_removed() && self.kv.len() - klen == val.len() {
            self.kv[klen..].copy_from_slice(val);
        } else {
            let mut buf = Vec::with_capacity(klen + val.len());
            buf.extend_from_slice(&self.kv[..klen]);
            buf.extend_from_slice(val);
            self.kv = buf.into_boxed_slice();
        }
        self.set_removed(false);
    }

    #[inline]
    fn strip_value_to_key(&mut self) {
        let klen = self.key_len as usize;
        if self.kv.len() > klen {
            self.kv = self.kv[..klen].to_vec().into_boxed_slice();
        }
        self.tag = 0;
        self.set_removed(true);
    }

    #[inline]
    fn needs_gc(&self) -> bool {
        self.is_removed() || self.prev != NO_OLD_VERSION
    }
}

struct ShardTable {
    ctrl: Vec<u8>,
    slots: Vec<Option<Entry>>,
    /// Total occupied slots (`Some(Entry)` — live entries + tombstone entries).
    occupied: usize,
    /// `occupied` + `CTRL_TOMBSTONE` slots (for open-addressing load-factor rehash).
    used: usize,
    /// Uncommitted live key count (`!entry.is_removed()`).
    live_len: usize,
    /// Count of retained `OldVersion` nodes + retained `removed` tombstone heads in this shard.
    retained_count: usize,
    shard_shift: u32,
    dirty_hashes: Vec<u64>,
    /// Minimum head LSN among entries currently queued in `dirty_hashes` (`u64::MAX` if empty).
    oldest_dirty_lsn: u64,
    /// Per-shard contiguous slab of `OldVersion` nodes indexed by `Entry::prev` / `OldVersion::prev`.
    old_versions: Vec<OldVersion>,
    /// Freelist of recycled indices into `old_versions`.
    free_old: Vec<u32>,
    /// Total `Vec<u8>` heap capacity currently retained inside `free_old` slots.
    pooled_heap_bytes: usize,
}

impl ShardTable {
    fn with_capacity(target_items: usize, shard_shift: u32) -> Self {
        let min_slots = target_items
            .checked_mul(8)
            .and_then(|n| (n / 7).checked_add(1))
            .expect("shard table capacity overflow");
        let cap = min_slots
            .max(MIN_SHARD_CAP)
            .checked_next_power_of_two()
            .expect("shard table power-of-two capacity overflow");
        Self {
            ctrl: vec![CTRL_EMPTY; cap],
            slots: (0..cap).map(|_| None).collect(),
            occupied: 0,
            used: 0,
            live_len: 0,
            retained_count: 0,
            shard_shift,
            dirty_hashes: Vec::new(),
            oldest_dirty_lsn: u64::MAX,
            old_versions: Vec::new(),
            free_old: Vec::new(),
            pooled_heap_bytes: 0,
        }
    }

    /// Return `(tag, value_slice)` for the newest version with `version.lsn < view_lsn`,
    /// or `None` if absent or removed at `view_lsn`.
    #[inline]
    fn version_at<'a>(&'a self, e: &'a Entry, view_lsn: u64) -> Option<(u8, &'a [u8])> {
        if e.lsn < view_lsn {
            return if e.is_removed() {
                None
            } else {
                Some((e.tag, &e.kv[e.key_len as usize..]))
            };
        }
        let mut cur = e.prev;
        while cur != NO_OLD_VERSION {
            let node = &self.old_versions[cur as usize];
            if node.lsn < view_lsn {
                return node.value.as_slice().map(|v| (node.tag, v));
            }
            cur = node.prev;
        }
        None
    }

    #[cfg(test)]
    fn old_version_count(&self, e: &Entry) -> usize {
        let mut n = 0;
        let mut cur = e.prev;
        while cur != NO_OLD_VERSION {
            n += 1;
            cur = self.old_versions[cur as usize].prev;
        }
        n
    }

    /// Pop a recycled `OldVersion` slot (preserving any pooled `Vec<u8>` buffer) or extend the slab.
    #[inline]
    fn alloc_old_version(&mut self, lsn: u64, tag: u8, prev: u32) -> u32 {
        debug_assert_ne!(lsn, OLD_SLOT_FREE_LSN);
        if let Some(slot_idx) = self.free_old.pop() {
            let node = &mut self.old_versions[slot_idx as usize];
            debug_assert_eq!(node.lsn, OLD_SLOT_FREE_LSN);
            if let OldValue::Heap(ref v) = node.value {
                self.pooled_heap_bytes -= v.capacity();
            }
            node.lsn = lsn;
            node.tag = tag;
            node.prev = prev;
            slot_idx
        } else {
            let idx = self.old_versions.len();
            assert!(idx < NO_OLD_VERSION as usize, "old_versions slab overflow");
            self.old_versions.push(OldVersion {
                lsn,
                prev,
                tag,
                value: OldValue::Tombstone,
            });
            idx as u32
        }
    }

    #[inline]
    fn recycle_old_version(&mut self, slot_idx: u32) {
        recycle_old_slot(
            &mut self.old_versions,
            &mut self.free_old,
            &mut self.pooled_heap_bytes,
            slot_idx,
        );
    }

    #[inline(always)]
    fn start_idx(&self, hash: u64) -> usize {
        ((hash >> self.shard_shift) as usize) & (self.ctrl.len() - 1)
    }

    #[inline]
    fn find_slot(&self, hash: u64, key: &[u8]) -> Option<usize> {
        let mask = self.ctrl.len() - 1;
        let h2 = h2_tag(hash);
        let mut idx = self.start_idx(hash);

        loop {
            let c = self.ctrl[idx];
            if c == CTRL_EMPTY {
                return None;
            }
            if c == h2
                && let Some(ref e) = self.slots[idx]
                && e.hash == hash
                && e.key() == key
            {
                return Some(idx);
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline]
    fn get_entry(&self, hash: u64, key: &[u8]) -> Option<&Entry> {
        self.find_slot(hash, key)
            .and_then(|idx| self.slots[idx].as_ref())
    }

    fn reserve_for_recovery(&mut self, additional: usize) {
        if additional == 0 {
            return;
        }
        let needed_used = self.used.saturating_add(additional);
        let cap = self.ctrl.len();
        if needed_used.saturating_mul(8) < cap.saturating_mul(7) {
            return;
        }
        let needed_occ = self.occupied.saturating_add(additional);
        let min_cap = (needed_occ.saturating_mul(8) / 7)
            .saturating_add(1)
            .max(MIN_SHARD_CAP);
        let new_cap = min_cap.next_power_of_two();
        if new_cap > cap {
            self.rehash_to(new_cap);
        }
    }

    fn maybe_rehash(&mut self) {
        let cap = self.ctrl.len();
        if (self.used + 1) * 8 < cap * 7 {
            return;
        }
        let new_cap = if self.occupied * 2 >= cap {
            cap.checked_mul(2).expect("shard table capacity overflow")
        } else {
            cap
        };
        self.rehash_to(new_cap);
    }

    fn rehash_to(&mut self, new_cap: usize) {
        let mut new_ctrl = vec![CTRL_EMPTY; new_cap];
        let mut new_slots: Vec<Option<Entry>> = (0..new_cap).map(|_| None).collect();
        let mask = new_cap - 1;

        for entry in self.slots.drain(..).flatten() {
            let h2 = h2_tag(entry.hash);
            let mut idx = ((entry.hash >> self.shard_shift) as usize) & mask;
            while new_ctrl[idx] != CTRL_EMPTY {
                idx = (idx + 1) & mask;
            }
            new_ctrl[idx] = h2;
            new_slots[idx] = Some(entry);
        }

        self.ctrl = new_ctrl;
        self.slots = new_slots;
        self.used = self.occupied;
    }

    /// Insert or update a key at `write_lsn`.
    ///
    /// Returns `true` if `dirty_hashes` transitioned from empty to non-empty (caller must
    /// set this shard's bit in `dirty_shards`).
    #[allow(clippy::too_many_arguments)]
    fn put(
        &mut self,
        hash: u64,
        tag: u8,
        key: &[u8],
        val: &[u8],
        write_lsn: u64,
        fast_gc_safe_lsn: u64,
        recovery_mode: bool,
    ) -> bool {
        self.maybe_rehash();

        let mask = self.ctrl.len() - 1;
        let h2 = h2_tag(hash);
        let mut idx = self.start_idx(hash);
        let mut first_tombstone: Option<usize> = None;

        loop {
            let c = self.ctrl[idx];
            if c == CTRL_EMPTY {
                let target = first_tombstone.unwrap_or(idx);
                if first_tombstone.is_none() {
                    self.used += 1;
                }
                self.ctrl[target] = h2;
                self.slots[target] = Some(Entry::new(hash, write_lsn, tag, key, val));
                self.occupied += 1;
                self.live_len += 1;
                return false;
            }
            if c == CTRL_TOMBSTONE {
                if first_tombstone.is_none() {
                    first_tombstone = Some(idx);
                }
            } else if c == h2
                && let Some(ref e) = self.slots[idx]
                && e.hash == hash
                && e.key() == key
            {
                let was_removed = e.is_removed();
                if was_removed {
                    self.live_len += 1;
                    self.retained_count -= 1;
                }

                // Recovery or same-epoch overwrite: mutate head in place without pushing history.
                if recovery_mode || e.lsn == write_lsn {
                    let e = self.slots[idx].as_mut().unwrap();
                    e.lsn = write_lsn;
                    e.tag = tag;
                    e.set_kv_value(val);
                    return false;
                }

                // Cross-epoch overwrite (`e.lsn < write_lsn`): preserve previous committed head in `prev`.
                // Fast in-place reuse: if `e.lsn < fast_gc_safe_lsn` (strict `<`), every active
                // and future view stops at `e`, so `e.prev` is guaranteed dead and reusable!
                let prev_idx = self.slots[idx].as_ref().unwrap().prev;
                let can_reuse_prev = self.slots[idx].as_ref().unwrap().lsn < fast_gc_safe_lsn
                    && prev_idx != NO_OLD_VERSION;

                if can_reuse_prev {
                    let mut cur = self.old_versions[prev_idx as usize].prev;
                    self.old_versions[prev_idx as usize].prev = NO_OLD_VERSION;
                    while cur != NO_OLD_VERSION {
                        let next = self.old_versions[cur as usize].prev;
                        self.retained_count -= 1;
                        self.recycle_old_version(cur);
                        cur = next;
                    }

                    let e = self.slots[idx].as_mut().unwrap();
                    let dead_prev = &mut self.old_versions[prev_idx as usize];
                    dead_prev.lsn = e.lsn;
                    dead_prev.tag = if was_removed { 0 } else { e.tag };
                    if was_removed {
                        dead_prev.value = OldValue::Tombstone;
                    } else {
                        dead_prev.value.set_from_slice(&e.kv[e.key_len as usize..]);
                    }
                    e.set_kv_value(val);
                    e.lsn = write_lsn;
                    e.tag = tag;
                } else {
                    let (old_lsn, old_tag, old_prev) = {
                        let e = self.slots[idx].as_ref().unwrap();
                        (e.lsn, if was_removed { 0 } else { e.tag }, e.prev)
                    };
                    let new_prev_idx = self.alloc_old_version(old_lsn, old_tag, old_prev);
                    let e = self.slots[idx].as_mut().unwrap();
                    let node = &mut self.old_versions[new_prev_idx as usize];
                    if was_removed {
                        node.value = OldValue::Tombstone;
                    } else {
                        node.value.set_from_slice(&e.kv[e.key_len as usize..]);
                    }
                    e.prev = new_prev_idx;
                    e.set_kv_value(val);
                    e.lsn = write_lsn;
                    e.tag = tag;
                    self.retained_count += 1;
                }

                let was_empty = self.dirty_hashes.is_empty();
                let e = self.slots[idx].as_mut().unwrap();
                if !e.is_in_dirty_list() {
                    e.set_in_dirty_list(true);
                    self.dirty_hashes.push(hash);
                }
                if write_lsn < self.oldest_dirty_lsn {
                    self.oldest_dirty_lsn = write_lsn;
                }
                return was_empty && !self.dirty_hashes.is_empty();
            }
            idx = (idx + 1) & mask;
        }
    }

    /// Remove a key at `write_lsn`.
    ///
    /// Returns `true` if `dirty_hashes` transitioned from empty to non-empty.
    fn remove(&mut self, hash: u64, key: &[u8], write_lsn: u64, recovery_mode: bool) -> bool {
        let Some(idx) = self.find_slot(hash, key) else {
            return false;
        };

        if recovery_mode {
            if let Some(old) = self.slots[idx].take() {
                self.ctrl[idx] = CTRL_TOMBSTONE;
                self.occupied -= 1;
                if !old.is_removed() {
                    self.live_len -= 1;
                }
            }
            return false;
        }

        let erase_immediately = {
            let e = self.slots[idx].as_ref().unwrap();
            if e.is_removed() {
                return false;
            }
            e.lsn == write_lsn && e.prev == NO_OLD_VERSION
        };

        if erase_immediately {
            self.slots[idx] = None;
            self.ctrl[idx] = CTRL_TOMBSTONE;
            self.occupied -= 1;
            self.live_len -= 1;
            return false;
        }

        self.live_len -= 1;
        self.retained_count += 1; // head becomes a retained tombstone

        let same_epoch = self.slots[idx].as_ref().unwrap().lsn == write_lsn;
        if same_epoch {
            self.slots[idx].as_mut().unwrap().strip_value_to_key();
        } else {
            let (old_lsn, old_tag, old_prev) = {
                let e = self.slots[idx].as_ref().unwrap();
                (e.lsn, e.tag, e.prev)
            };
            let new_prev_idx = self.alloc_old_version(old_lsn, old_tag, old_prev);
            let e = self.slots[idx].as_mut().unwrap();
            self.old_versions[new_prev_idx as usize]
                .value
                .set_from_slice(&e.kv[e.key_len as usize..]);
            e.prev = new_prev_idx;
            e.lsn = write_lsn;
            e.strip_value_to_key();
            self.retained_count += 1;
        }

        let was_empty = self.dirty_hashes.is_empty();
        let e = self.slots[idx].as_mut().unwrap();
        if !e.is_in_dirty_list() {
            e.set_in_dirty_list(true);
            self.dirty_hashes.push(hash);
        }
        if write_lsn < self.oldest_dirty_lsn {
            self.oldest_dirty_lsn = write_lsn;
        }
        was_empty && !self.dirty_hashes.is_empty()
    }

    /// Prune dead `OldVersion` nodes and dead committed tombstones for all queued `dirty_hashes`.
    ///
    /// Pruned `OldVersion` slots are returned to `self.free_old` for zero-alloc reuse. When
    /// `is_background` is true (background GC), excess slab/buffer capacity above the shard's
    /// warm budget is trimmed once all `OldVersion` slots in the shard are free (and empty shards
    /// release all pooled memory).
    ///
    /// Returns `(retained_removed, still_dirty)`.
    fn prune_dirty(
        &mut self,
        gc_committed: u64,
        active_views: &[u64],
        is_background: bool,
    ) -> (usize, bool) {
        if self.dirty_hashes.is_empty() {
            if is_background {
                self.trim_pools_if_idle();
            }
            return (0, false);
        }

        let mut retained_removed = 0usize;
        let mut next_oldest = u64::MAX;
        let mask = self.ctrl.len() - 1;
        let mut write = 0usize;

        for read in 0..self.dirty_hashes.len() {
            let hash = self.dirty_hashes[read];
            let h2 = h2_tag(hash);
            let mut idx = self.start_idx(hash);
            let mut hash_still_dirty = false;

            loop {
                let c = self.ctrl[idx];
                if c == CTRL_EMPTY {
                    break;
                }
                if c == h2 && self.slots[idx].as_ref().is_some_and(|e| e.hash == hash) {
                    let e = self.slots[idx].as_mut().unwrap();
                    let dropped = prune_chain(
                        &mut e.prev,
                        e.lsn,
                        gc_committed,
                        active_views,
                        &mut self.old_versions,
                        &mut self.free_old,
                        &mut self.pooled_heap_bytes,
                    );
                    retained_removed += dropped;
                    self.retained_count -= dropped;

                    if e.is_removed() && e.prev == NO_OLD_VERSION && e.lsn < gc_committed {
                        self.slots[idx] = None;
                        self.ctrl[idx] = CTRL_TOMBSTONE;
                        self.occupied -= 1;
                        self.retained_count -= 1;
                        retained_removed += 1;
                    } else if e.needs_gc() {
                        e.set_in_dirty_list(true);
                        hash_still_dirty = true;
                        if e.lsn < next_oldest {
                            next_oldest = e.lsn;
                        }
                    } else {
                        e.set_in_dirty_list(false);
                    }
                }
                idx = (idx + 1) & mask;
            }

            if hash_still_dirty {
                self.dirty_hashes[write] = hash;
                write += 1;
            }
        }

        self.dirty_hashes.truncate(write);
        self.oldest_dirty_lsn = next_oldest;
        if is_background {
            self.trim_pools_if_idle();
        }
        let still_dirty = !self.dirty_hashes.is_empty();
        (retained_removed, still_dirty)
    }

    fn trim_pools_if_idle(&mut self) {
        if self.live_len == 0 && self.dirty_hashes.is_empty() {
            debug_assert_eq!(self.free_old.len(), self.old_versions.len());
            self.old_versions.clear();
            self.old_versions.shrink_to(0);
            self.free_old.clear();
            self.free_old.shrink_to(0);
            self.dirty_hashes.shrink_to(0);
            self.pooled_heap_bytes = 0;
            return;
        }

        let warm_cap = self.live_len.clamp(
            MIN_WARM_OLD_VERSIONS_PER_SHARD,
            MAX_WARM_OLD_VERSIONS_PER_SHARD,
        );
        if self.free_old.len() == self.old_versions.len() && self.old_versions.len() > warm_cap {
            for node in self.old_versions.drain(warm_cap..) {
                if let OldValue::Heap(v) = node.value {
                    self.pooled_heap_bytes -= v.capacity();
                }
            }
            self.old_versions.shrink_to(warm_cap);
            self.free_old.clear();
            self.free_old.extend(0..warm_cap as u32);
            self.free_old.shrink_to(warm_cap);
        } else if self.old_versions.len() > warm_cap {
            let orig_len = self.old_versions.len();
            while self.old_versions.len() > warm_cap
                && self
                    .old_versions
                    .last()
                    .is_some_and(|n| n.lsn == OLD_SLOT_FREE_LSN)
            {
                if let Some(node) = self.old_versions.pop()
                    && let OldValue::Heap(v) = node.value
                {
                    self.pooled_heap_bytes -= v.capacity();
                }
            }
            let new_len = self.old_versions.len();
            if new_len < orig_len {
                self.old_versions.shrink_to(new_len);
                self.free_old.retain(|&idx| (idx as usize) < new_len);
                self.free_old.shrink_to(self.free_old.len().max(warm_cap));
            }
            if self.free_old.len() > warm_cap && self.pooled_heap_bytes > 0 {
                for &idx in &self.free_old {
                    let node = &mut self.old_versions[idx as usize];
                    if let OldValue::Heap(ref v) = node.value {
                        self.pooled_heap_bytes -= v.capacity();
                        node.value = OldValue::Tombstone;
                    }
                }
            }
        }
        if self.dirty_hashes.len() <= warm_cap
            && self.dirty_hashes.capacity() > warm_cap.saturating_mul(2)
        {
            self.dirty_hashes.shrink_to(warm_cap);
        }
    }

    fn iter_latest_tagged(&self) -> impl Iterator<Item = (&[u8], u8, &[u8])> {
        self.slots
            .iter()
            .filter_map(|s| s.as_ref())
            .filter_map(|e| e.latest_tagged().map(|(tag, val)| (e.key(), tag, val)))
    }

    fn iter_at(&self, view_lsn: u64) -> impl Iterator<Item = (&[u8], u8, &[u8])> {
        self.slots
            .iter()
            .filter_map(|s| s.as_ref())
            .filter_map(move |e| {
                self.version_at(e, view_lsn)
                    .map(|(tag, val)| (e.key(), tag, val))
            })
    }
}

#[inline]
fn recycle_old_slot(
    old_versions: &mut [OldVersion],
    free_old: &mut Vec<u32>,
    pooled_heap_bytes: &mut usize,
    slot_idx: u32,
) {
    let node = &mut old_versions[slot_idx as usize];
    debug_assert_ne!(node.lsn, OLD_SLOT_FREE_LSN);
    node.lsn = OLD_SLOT_FREE_LSN;
    node.prev = NO_OLD_VERSION;
    match &mut node.value {
        OldValue::Heap(v) => {
            let cap = v.capacity();
            if cap <= MAX_RECYCLED_VAL_CAP
                && pooled_heap_bytes.saturating_add(cap) <= MAX_POOLED_HEAP_BYTES_PER_SHARD
            {
                v.clear();
                *pooled_heap_bytes += cap;
            } else {
                node.value = OldValue::Tombstone;
            }
        }
        OldValue::Inline { .. } | OldValue::Tombstone => {
            node.value = OldValue::Tombstone;
        }
    }
    free_old.push(slot_idx);
}

/// Prune dead nodes from `head_prev` where `newer_lsn` is the LSN of the immediately newer
/// version in the chain. Returns the number of dropped `OldVersion` nodes.
fn prune_chain(
    head_prev: &mut u32,
    mut newer_lsn: u64,
    gc_committed: u64,
    active_views: &[u64],
    old_versions: &mut [OldVersion],
    free_old: &mut Vec<u32>,
    pooled_heap_bytes: &mut usize,
) -> usize {
    let mut dropped = 0usize;
    let mut prev_link_idx: Option<u32> = None;
    let mut cur = *head_prev;

    while cur != NO_OLD_VERSION {
        let node_lsn = old_versions[cur as usize].lsn;
        let next = old_versions[cur as usize].prev;
        let needed =
            newer_lsn >= gc_committed || any_view_in_range(active_views, node_lsn, newer_lsn);
        if needed {
            newer_lsn = node_lsn;
            prev_link_idx = Some(cur);
            cur = next;
        } else {
            match prev_link_idx {
                None => *head_prev = next,
                Some(p) => old_versions[p as usize].prev = next,
            }
            recycle_old_slot(old_versions, free_old, pooled_heap_bytes, cur);
            dropped += 1;
            cur = next;
        }
    }

    dropped
}

#[repr(align(128))]
struct ShardSlot {
    lock: RwLock<ShardTable>,
    /// Per-shard mirrors updated via plain `Relaxed` stores under `lock.write()`,
    /// eliminating global atomic cache-line bouncing across CPU chiplets.
    live_len: AtomicUsize,
    retained: AtomicUsize,
}

pub struct ShardedMap {
    hasher: SipHasher24,
    shards: Vec<ShardSlot>,
    dirty_shards: Vec<AtomicU64>,
}

impl ShardedMap {
    pub fn new(lock_shards: usize, initial_buckets: usize) -> Result<Self> {
        assert!(lock_shards.is_power_of_two() && lock_shards > 0);
        let hasher = SipHasher24::new_random()?;
        let shard_shift = lock_shards.trailing_zeros();
        let per_shard_items = initial_buckets / lock_shards;

        let mut shards = Vec::with_capacity(lock_shards);
        for _ in 0..lock_shards {
            shards.push(ShardSlot {
                lock: RwLock::new(ShardTable::with_capacity(per_shard_items, shard_shift)),
                live_len: AtomicUsize::new(0),
                retained: AtomicUsize::new(0),
            });
        }

        let words = lock_shards.div_ceil(64);
        let dirty_shards = (0..words).map(|_| AtomicU64::new(0)).collect();

        Ok(Self {
            hasher,
            shards,
            dirty_shards,
        })
    }

    #[inline]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    #[inline]
    pub fn hash_key(&self, key: &[u8]) -> u64 {
        self.hasher.hash(key)
    }

    #[inline]
    pub fn shard_index(&self, hash: u64) -> usize {
        (hash as usize) & (self.shards.len() - 1)
    }

    pub fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.live_len.load(Ordering::Relaxed))
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn retained_old_versions(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.retained.load(Ordering::Relaxed))
            .sum()
    }

    #[inline]
    fn mark_shard_dirty(&self, shard_idx: usize) {
        let word = shard_idx / 64;
        let bit = 1u64 << (shard_idx % 64);
        self.dirty_shards[word].fetch_or(bit, Ordering::Release);
    }

    // --- Latest (uncommitted-inclusive) reads for Database ---

    #[inline]
    pub fn get_latest(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.get_latest_tagged(key).map(|(_, v)| v)
    }

    #[inline]
    pub fn get_latest_tagged(&self, key: &[u8]) -> Option<(u8, Vec<u8>)> {
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        table
            .get_entry(hash, key)
            .and_then(|e| e.latest_tagged().map(|(t, v)| (t, v.to_vec())))
    }

    #[inline]
    pub fn get_latest_into(&self, key: &[u8], out: &mut Vec<u8>) -> bool {
        self.get_latest_tagged_into(key, out).is_some()
    }

    #[inline]
    pub fn get_latest_tagged_into(&self, key: &[u8], out: &mut Vec<u8>) -> Option<u8> {
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        if let Some((tag, val)) = table.get_entry(hash, key).and_then(|e| e.latest_tagged()) {
            out.clear();
            out.extend_from_slice(val);
            Some(tag)
        } else {
            None
        }
    }

    #[inline]
    pub fn get_latest_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        self.get_latest_tagged_with(key, |_, v| f(v))
    }

    #[inline]
    pub fn get_latest_tagged_with<R>(
        &self,
        key: &[u8],
        f: impl FnOnce(u8, &[u8]) -> R,
    ) -> Option<R> {
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        table
            .get_entry(hash, key)
            .and_then(|e| e.latest_tagged().map(|(t, v)| f(t, v)))
    }

    #[inline]
    pub fn get_latest_size(&self, key: &[u8]) -> Option<usize> {
        self.get_latest_tagged_with(key, |_, v| v.len())
    }

    pub fn for_each_latest(&self, mut f: impl FnMut(&[u8], &[u8])) {
        self.for_each_latest_tagged(|k, _, v| f(k, v));
    }

    pub fn for_each_latest_tagged(&self, mut f: impl FnMut(&[u8], u8, &[u8])) {
        for slot in &self.shards {
            let table = slot.lock.read().unwrap();
            for (k, tag, v) in table.iter_latest_tagged() {
                f(k, tag, v);
            }
        }
    }

    pub fn for_each_shard_latest_tagged(
        &self,
        shard_idx: usize,
        mut f: impl FnMut(&[u8], u8, &[u8]),
    ) {
        let table = self.shards[shard_idx].lock.read().unwrap();
        for (k, tag, v) in table.iter_latest_tagged() {
            f(k, tag, v);
        }
    }

    // --- Global-mutex-free committed single-key reads for Reader ---

    #[inline]
    pub fn get_committed(&self, key: &[u8], tracker: &VersionTracker) -> Option<Vec<u8>> {
        self.get_committed_tagged(key, tracker).map(|(_, v)| v)
    }

    #[inline]
    pub fn get_committed_tagged(
        &self,
        key: &[u8],
        tracker: &VersionTracker,
    ) -> Option<(u8, Vec<u8>)> {
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        let view_lsn = tracker.committed_lsn();
        table
            .get_entry(hash, key)
            .and_then(|e| table.version_at(e, view_lsn).map(|(t, v)| (t, v.to_vec())))
    }

    #[inline]
    pub fn get_committed_into(
        &self,
        key: &[u8],
        tracker: &VersionTracker,
        out: &mut Vec<u8>,
    ) -> bool {
        self.get_committed_tagged_into(key, tracker, out).is_some()
    }

    #[inline]
    pub fn get_committed_tagged_into(
        &self,
        key: &[u8],
        tracker: &VersionTracker,
        out: &mut Vec<u8>,
    ) -> Option<u8> {
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        let view_lsn = tracker.committed_lsn();
        if let Some((tag, val)) = table
            .get_entry(hash, key)
            .and_then(|e| table.version_at(e, view_lsn))
        {
            out.clear();
            out.extend_from_slice(val);
            Some(tag)
        } else {
            None
        }
    }

    #[inline]
    pub fn get_committed_with<R>(
        &self,
        key: &[u8],
        tracker: &VersionTracker,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Option<R> {
        self.get_committed_tagged_with(key, tracker, |_, v| f(v))
    }

    #[inline]
    pub fn get_committed_tagged_with<R>(
        &self,
        key: &[u8],
        tracker: &VersionTracker,
        f: impl FnOnce(u8, &[u8]) -> R,
    ) -> Option<R> {
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        let view_lsn = tracker.committed_lsn();
        table
            .get_entry(hash, key)
            .and_then(|e| table.version_at(e, view_lsn).map(|(t, v)| f(t, v)))
    }

    #[inline]
    pub fn get_committed_size(&self, key: &[u8], tracker: &VersionTracker) -> Option<usize> {
        self.get_committed_tagged_with(key, tracker, |_, v| v.len())
    }

    // --- Pinned point-in-time reads for ReadView & Disk Snapshots ---

    #[inline]
    pub fn get_at(&self, key: &[u8], view_lsn: u64) -> Option<Vec<u8>> {
        self.get_at_tagged(key, view_lsn).map(|(_, v)| v)
    }

    #[inline]
    pub fn get_at_tagged(&self, key: &[u8], view_lsn: u64) -> Option<(u8, Vec<u8>)> {
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        table
            .get_entry(hash, key)
            .and_then(|e| table.version_at(e, view_lsn).map(|(t, v)| (t, v.to_vec())))
    }

    #[inline]
    pub fn get_at_into(&self, key: &[u8], view_lsn: u64, out: &mut Vec<u8>) -> bool {
        self.get_at_tagged_into(key, view_lsn, out).is_some()
    }

    #[inline]
    pub fn get_at_tagged_into(&self, key: &[u8], view_lsn: u64, out: &mut Vec<u8>) -> Option<u8> {
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        if let Some((tag, val)) = table
            .get_entry(hash, key)
            .and_then(|e| table.version_at(e, view_lsn))
        {
            out.clear();
            out.extend_from_slice(val);
            Some(tag)
        } else {
            None
        }
    }

    #[inline]
    pub fn get_at_with<R>(
        &self,
        key: &[u8],
        view_lsn: u64,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Option<R> {
        self.get_at_tagged_with(key, view_lsn, |_, v| f(v))
    }

    #[inline]
    pub fn get_at_tagged_with<R>(
        &self,
        key: &[u8],
        view_lsn: u64,
        f: impl FnOnce(u8, &[u8]) -> R,
    ) -> Option<R> {
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        table
            .get_entry(hash, key)
            .and_then(|e| table.version_at(e, view_lsn).map(|(t, v)| f(t, v)))
    }

    #[inline]
    pub fn get_at_size(&self, key: &[u8], view_lsn: u64) -> Option<usize> {
        self.get_at_tagged_with(key, view_lsn, |_, v| v.len())
    }

    pub fn for_each_at(&self, view_lsn: u64, mut f: impl FnMut(&[u8], &[u8])) {
        self.for_each_at_tagged(view_lsn, |k, _, v| f(k, v));
    }

    pub fn for_each_at_tagged(&self, view_lsn: u64, mut f: impl FnMut(&[u8], u8, &[u8])) {
        for slot in &self.shards {
            let table = slot.lock.read().unwrap();
            for (k, tag, v) in table.iter_at(view_lsn) {
                f(k, tag, v);
            }
        }
    }

    pub fn stage_shard_for_snapshot(
        &self,
        shard_idx: usize,
        view_lsn: u64,
        staging: &mut Vec<u8>,
    ) -> u64 {
        let table = self.shards[shard_idx].lock.read().unwrap();
        let mut items = 0u64;
        for (k, tag, v) in table.iter_at(view_lsn) {
            encode_put(staging, tag, k, v);
            items += 1;
        }
        items
    }

    // --- Write path & recovery ---

    #[inline]
    pub fn lock_shard_write(&self, hash: u64) -> ShardWriteGuard<'_> {
        let idx = self.shard_index(hash);
        let guard = self.shards[idx].lock.write().unwrap();
        ShardWriteGuard {
            map: self,
            shard_idx: idx,
            hash,
            guard,
        }
    }

    /// Lock-free put during single-threaded recovery on an unpublished map.
    #[inline]
    pub fn apply_put_mut(&mut self, tag: u8, key: &[u8], val: &[u8], lsn: u64) {
        let hash = self.hasher.hash(key);
        let idx = (hash as usize) & (self.shards.len() - 1);
        let slot = &mut self.shards[idx];
        let table = slot.lock.get_mut().unwrap();
        table.put(hash, tag, key, val, lsn, 0, true);
        *slot.live_len.get_mut() = table.live_len;
    }

    /// Lock-free remove during single-threaded recovery on an unpublished map.
    #[inline]
    pub fn apply_remove_mut(&mut self, key: &[u8]) {
        let hash = self.hasher.hash(key);
        let idx = (hash as usize) & (self.shards.len() - 1);
        let slot = &mut self.shards[idx];
        let table = slot.lock.get_mut().unwrap();
        table.remove(hash, key, 0, true);
        *slot.live_len.get_mut() = table.live_len;
    }

    /// Validate CRCs, decode records, and apply a wave of recovery chunks backed by a single
    /// contiguous `arena` buffer in parallel while preserving exact sequential per-key ordering
    /// across all chunks and records.
    ///
    /// Stage 1 splits `chunks` into `S` contiguous slices across up to 16 workers. Each worker
    /// verifies chunk CRCs, validates record framing, hashes keys, and appends compact 16-byte
    /// `RecordRef` entries into `W` flat worker-partitioned vectors (`S * W <= 256` vectors total).
    /// Because each Stage 1 worker processes its contiguous chunk slice in ascending order,
    /// iterating `t = 0..S` in Stage 2 preserves exact global ascending chunk and offset order.
    /// Stage 2 splits `self.shards` via `chunks_mut` (zero locks, zero atomics) and applies
    /// every record belonging to each worker's disjoint shard slice.
    pub(crate) fn apply_recovery_wave(
        &mut self,
        arena: &[u8],
        chunks: &[WaveChunk],
        is_snapshot: bool,
        max_item_bytes: usize,
        max_threads: usize,
        file_label: &str,
    ) -> Result<()> {
        if chunks.is_empty() {
            return Ok(());
        }
        assert!(
            arena.len() <= u32::MAX as usize && chunks.len() <= u32::MAX as usize,
            "recovery wave exceeds u32 index bounds"
        );
        let total_bytes: usize = chunks.iter().map(|c| c.len).sum();
        let workers =
            recovery_worker_count(chunks.len(), total_bytes, self.shards.len(), max_threads);
        if workers <= 1 {
            return self.apply_recovery_wave_inline(arena, chunks, max_item_bytes, file_label);
        }

        #[derive(Clone, Copy)]
        struct RecordRef {
            chunk_idx: u32,
            arena_off: u32,
            hash: u64,
        }

        let num_shards = self.shards.len();
        let shard_mask = num_shards - 1;
        let shards_per_worker = num_shards / workers;
        let spw_shift = shards_per_worker.trailing_zeros();
        let spw_mask = shards_per_worker - 1;
        let hasher = &self.hasher;

        // Stage 1: parallel CRC32C, record validation, SipHash, and flat per-worker bucketing.
        let stage1_workers = workers.min(chunks.len());
        let chunks_per_slot = chunks.len().div_ceil(stage1_workers);
        let num_slices = chunks.len().div_ceil(chunks_per_slot);
        let mut slice_buckets: Vec<Vec<Vec<RecordRef>>> = (0..num_slices)
            .map(|_| (0..workers).map(|_| Vec::new()).collect())
            .collect();
        let mut slice_errors: Vec<Option<Error>> = (0..num_slices).map(|_| None).collect();

        let mut spawn_err: Option<std::io::Error> = None;
        thread::scope(|s| {
            for (slice_idx, ((c_slice, buckets), err_slot)) in chunks
                .chunks(chunks_per_slot)
                .zip(slice_buckets.iter_mut())
                .zip(slice_errors.iter_mut())
                .enumerate()
            {
                let base_chunk_idx = slice_idx * chunks_per_slot;
                if let Err(e) = thread::Builder::new().spawn_scoped(s, move || {
                    for (local_i, chunk) in c_slice.iter().enumerate() {
                        let payload = &arena[chunk.start..chunk.start + chunk.len];
                        if !chunk.crc_verified && crc32c(payload) != chunk.expected_crc {
                            *err_slot = Some(Error::corruption(format!(
                                "payload CRC mismatch at offset {} in {file_label}",
                                chunk.file_offset
                            )));
                            return;
                        }
                        let chunk_idx = (base_chunk_idx + local_i) as u32;
                        let chunk_start = chunk.start;
                        let res = match chunk.mode {
                            ChunkMode::VerifyCrcOnly => Ok(()),
                            ChunkMode::VerifyRecordsOnly { allow_removes } => {
                                decode_chunk_records(payload, max_item_bytes, allow_removes, |_| {
                                    Ok(())
                                })
                            }
                            ChunkMode::Apply { allow_removes, .. } => {
                                decode_chunk_records_with_offsets(
                                    payload,
                                    max_item_bytes,
                                    allow_removes,
                                    |rec_off, rec| {
                                        let hash = hasher.hash(rec.key);
                                        let shard_idx = (hash as usize) & shard_mask;
                                        let w = shard_idx >> spw_shift;
                                        buckets[w].push(RecordRef {
                                            chunk_idx,
                                            arena_off: (chunk_start + rec_off) as u32,
                                            hash,
                                        });
                                        Ok(())
                                    },
                                )
                            }
                        };
                        if let Err(e) = res {
                            *err_slot = Some(e);
                            return;
                        }
                    }
                }) {
                    spawn_err = Some(e);
                    break;
                }
            }
        });

        if let Some(e) = spawn_err {
            return Err(Error::Io(e));
        }
        if let Some(err) = slice_errors.into_iter().flatten().next() {
            return Err(err);
        }

        // Stage 2: lock-free parallel shard insertion in exact ascending chunk & record order.
        let buckets_ref = &slice_buckets;
        let mut spawn_err: Option<std::io::Error> = None;
        thread::scope(|s| {
            for (w, shard_slice) in self.shards.chunks_mut(shards_per_worker).enumerate() {
                if let Err(e) = thread::Builder::new().spawn_scoped(s, move || {
                    if is_snapshot {
                        let mut counts = vec![0usize; shard_slice.len()];
                        for s_buckets in buckets_ref {
                            for r in &s_buckets[w] {
                                let local = ((r.hash as usize) & shard_mask) & spw_mask;
                                counts[local] += 1;
                            }
                        }
                        for (slot, &cnt) in shard_slice.iter_mut().zip(counts.iter()) {
                            if cnt > 0 {
                                slot.lock.get_mut().unwrap().reserve_for_recovery(cnt);
                            }
                        }
                    }

                    for s_buckets in buckets_ref {
                        for r in &s_buckets[w] {
                            let ChunkMode::Apply { lsn, .. } = chunks[r.chunk_idx as usize].mode
                            else {
                                continue;
                            };
                            let rec = decode_validated_record_at(arena, r.arena_off as usize);
                            let local = ((r.hash as usize) & shard_mask) & spw_mask;
                            let table = shard_slice[local].lock.get_mut().unwrap();
                            match rec.kind {
                                RecordKind::Put => {
                                    table.put(r.hash, rec.tag, rec.key, rec.value, lsn, 0, true);
                                }
                                RecordKind::Remove => {
                                    table.remove(r.hash, rec.key, 0, true);
                                }
                            }
                        }
                    }

                    for slot in shard_slice.iter_mut() {
                        let len = slot.lock.get_mut().unwrap().live_len;
                        *slot.live_len.get_mut() = len;
                    }
                }) {
                    spawn_err = Some(e);
                    break;
                }
            }
        });

        if let Some(e) = spawn_err {
            return Err(Error::Io(e));
        }

        Ok(())
    }

    fn apply_recovery_wave_inline(
        &mut self,
        arena: &[u8],
        chunks: &[WaveChunk],
        max_item_bytes: usize,
        file_label: &str,
    ) -> Result<()> {
        for chunk in chunks {
            let payload = &arena[chunk.start..chunk.start + chunk.len];
            if !chunk.crc_verified && crc32c(payload) != chunk.expected_crc {
                return Err(Error::corruption(format!(
                    "payload CRC mismatch at offset {} in {file_label}",
                    chunk.file_offset
                )));
            }
            match chunk.mode {
                ChunkMode::VerifyCrcOnly => {}
                ChunkMode::VerifyRecordsOnly { allow_removes } => {
                    decode_chunk_records(payload, max_item_bytes, allow_removes, |_| Ok(()))?;
                }
                ChunkMode::Apply { lsn, allow_removes } => {
                    decode_chunk_records(payload, max_item_bytes, allow_removes, |rec| {
                        match rec.kind {
                            RecordKind::Put => {
                                self.apply_put_mut(rec.tag, rec.key, rec.value, lsn);
                            }
                            RecordKind::Remove => {
                                self.apply_remove_mut(rec.key);
                            }
                        }
                        Ok(())
                    })?;
                }
            }
        }
        Ok(())
    }

    // --- Background MVCC garbage collection ---

    /// Sweep all dirty shards and prune dead `OldVersion` nodes and dead committed tombstones
    /// under `(gc_committed, active_views)`. Caller must serialize concurrent sweeps.
    pub fn gc_dirty_shards(&self, gc_committed: u64, active_views: &[u64]) -> usize {
        let mut total_reclaimed = 0usize;

        for (word_idx, word) in self.dirty_shards.iter().enumerate() {
            let mut bits = word.swap(0, Ordering::AcqRel);
            while bits != 0 {
                let tz = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let shard_idx = word_idx * 64 + tz;
                if shard_idx >= self.shards.len() {
                    break;
                }
                let slot = &self.shards[shard_idx];
                let (reclaimed, still_dirty) = {
                    let mut table = slot.lock.write().unwrap();
                    let res = table.prune_dirty(gc_committed, active_views, true);
                    slot.retained.store(table.retained_count, Ordering::Relaxed);
                    res
                };
                total_reclaimed += reclaimed;
                if still_dirty {
                    self.mark_shard_dirty(shard_idx);
                }
            }
        }

        total_reclaimed
    }

    #[cfg(test)]
    #[allow(dead_code)]
    fn debug_total_old_versions(&self) -> usize {
        self.shards
            .iter()
            .map(|s| {
                let t = s.lock.read().unwrap();
                t.slots
                    .iter()
                    .filter_map(|e| e.as_ref())
                    .map(|e| t.old_version_count(e) + usize::from(e.is_removed()))
                    .sum::<usize>()
            })
            .sum()
    }
}

pub struct ShardWriteGuard<'a> {
    map: &'a ShardedMap,
    shard_idx: usize,
    hash: u64,
    guard: std::sync::RwLockWriteGuard<'a, ShardTable>,
}

impl<'a> ShardWriteGuard<'a> {
    #[inline]
    fn maybe_piggyback_gc(&mut self, fast_gc_safe_lsn: u64) {
        if self.guard.oldest_dirty_lsn < fast_gc_safe_lsn {
            let _ = self.guard.prune_dirty(fast_gc_safe_lsn, &[], false);
        }
    }

    #[inline]
    pub fn put(&mut self, tag: u8, key: &[u8], val: &[u8], write_lsn: u64, fast_gc_safe_lsn: u64) {
        // Run `put` FIRST so same-key buffer reuse hits when `e.lsn < fast_gc_safe_lsn`,
        // then piggyback-prune any other committed dirty entries in this shard into the
        // local `free_old` recycle pool.
        let became_dirty =
            self.guard
                .put(self.hash, tag, key, val, write_lsn, fast_gc_safe_lsn, false);
        self.maybe_piggyback_gc(fast_gc_safe_lsn);
        let slot = &self.map.shards[self.shard_idx];
        slot.live_len.store(self.guard.live_len, Ordering::Relaxed);
        slot.retained
            .store(self.guard.retained_count, Ordering::Relaxed);
        if became_dirty {
            self.map.mark_shard_dirty(self.shard_idx);
        }
    }

    #[inline]
    pub fn remove(&mut self, key: &[u8], write_lsn: u64, fast_gc_safe_lsn: u64) {
        let became_dirty = self.guard.remove(self.hash, key, write_lsn, false);
        self.maybe_piggyback_gc(fast_gc_safe_lsn);
        let slot = &self.map.shards[self.shard_idx];
        slot.live_len.store(self.guard.live_len, Ordering::Relaxed);
        slot.retained
            .store(self.guard.retained_count, Ordering::Relaxed);
        if became_dirty {
            self.map.mark_shard_dirty(self.shard_idx);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn free_versions_reuses_value_buffer_pointer() {
        let mut shard = ShardTable::with_capacity(16, 0);
        let h1 = 0x1111_2222_3333_4444u64;
        let h2 = 0x5555_6666_7777_8888u64;
        let v1 = vec![0xAAu8; 128];
        let v2 = vec![0xBBu8; 128];

        // Epoch 0 -> 1 overwrite creates an OldVersion holding heap-backed `v1` (> INLINE_OLD_VAL_BYTES).
        shard.put(h1, 0, b"k1", &v1, 0, 0, false);
        shard.put(h1, 0, b"k1", &v2, 1, 1, false);
        let idx1 = shard.find_slot(h1, b"k1").unwrap();
        let prev_idx = shard.slots[idx1].as_ref().unwrap().prev;
        let orig_ptr = match &shard.old_versions[prev_idx as usize].value {
            OldValue::Heap(v) => v.as_ptr(),
            _ => panic!("expected heap OldValue for 128-byte value"),
        };

        // Background GC (`is_background = true`) retains the warm slot and its pooled Vec buffer.
        let (reclaimed, _) = shard.prune_dirty(2, &[], true);
        assert_eq!(reclaimed, 1);
        assert_eq!(shard.free_old.len(), 1);
        assert!(shard.pooled_heap_bytes >= 128);
        let pooled_idx = shard.free_old[0] as usize;
        match &shard.old_versions[pooled_idx].value {
            OldValue::Heap(v) => assert_eq!(v.as_ptr(), orig_ptr),
            _ => panic!("expected pooled heap Vec to remain intact"),
        }

        // Next cross-epoch overwrite on a different key pops and reuses that exact Vec buffer.
        shard.put(h2, 0, b"k2", &v1, 2, 2, false);
        shard.put(h2, 0, b"k2", &v2, 3, 3, false);
        assert!(shard.free_old.is_empty());
        assert_eq!(shard.pooled_heap_bytes, 0);
        let idx2 = shard.find_slot(h2, b"k2").unwrap();
        let reused_idx = shard.slots[idx2].as_ref().unwrap().prev as usize;
        match &shard.old_versions[reused_idx].value {
            OldValue::Heap(v) => {
                assert_eq!(v.as_ptr(), orig_ptr);
                assert_eq!(v.as_slice(), v1.as_slice());
            }
            _ => panic!("expected reused heap OldValue"),
        }
    }

    #[test]
    fn small_old_values_store_inline_and_idle_trim_reclaims_excess_and_empty_shards() {
        assert!(std::mem::size_of::<Option<Entry>>() <= 40);
        assert!(std::mem::size_of::<OldVersion>() <= 64);

        let mut shard = ShardTable::with_capacity(16, 0);
        // 16-byte balance value lives inline in OldVersion (zero Vec heap alloc).
        let bal1 = [0x11u8; 16];
        let bal2 = [0x22u8; 16];
        let h1 = 0x1001u64;
        shard.put(h1, 1, b"acct1", &bal1, 0, 0, false);
        shard.put(h1, 1, b"acct1", &bal2, 1, 0, false);
        let idx1 = shard.find_slot(h1, b"acct1").unwrap();
        let prev_idx = shard.slots[idx1].as_ref().unwrap().prev as usize;
        assert!(matches!(
            shard.old_versions[prev_idx].value,
            OldValue::Inline { len: 16, .. }
        ));
        assert_eq!(shard.pooled_heap_bytes, 0);

        // Spike 200 historical versions on a 1-key shard, then background-prune with no views.
        // Slab must shrink back down to MIN_WARM_OLD_VERSIONS_PER_SHARD (64).
        for lsn in 2..202u64 {
            shard.put(h1, 1, b"acct1", &bal1, lsn, 0, false);
        }
        assert!(shard.old_versions.len() > MIN_WARM_OLD_VERSIONS_PER_SHARD);
        let (reclaimed, still_dirty) = shard.prune_dirty(300, &[], true);
        assert_eq!(reclaimed, 201);
        assert!(!still_dirty);
        assert_eq!(shard.old_versions.len(), MIN_WARM_OLD_VERSIONS_PER_SHARD);
        assert_eq!(shard.free_old.len(), MIN_WARM_OLD_VERSIONS_PER_SHARD);

        // Deleting the last key and background-pruning releases all pooled memory.
        shard.remove(h1, b"acct1", 300, false);
        let (_, still_dirty) = shard.prune_dirty(301, &[], true);
        assert!(!still_dirty);
        assert_eq!(shard.live_len, 0);
        assert!(shard.old_versions.is_empty());
        assert_eq!(shard.old_versions.capacity(), 0);
        assert!(shard.free_old.is_empty());
        assert_eq!(shard.pooled_heap_bytes, 0);
    }

    #[test]
    fn version_reuse_and_free_versions_overwrite_stale_tags() {
        let mut shard = ShardTable::with_capacity(16, 0);
        let h1 = 0x1111_2222_3333_4444u64;
        let h2 = 0x5555_6666_7777_8888u64;
        let h3 = 0x9999_AAAA_BBBB_CCCCu64;

        // 1. `can_reuse_prev` path: build a 2-node prev chain on k1 (tags 11, 22, head 33),
        //    then overwrite at write_lsn=3 with fast_gc_safe_lsn=3 (> head lsn 2).
        //    `dead_prev` must adopt head's old tag (33) and recycle the tail node (tag 11).
        shard.put(h1, 11, b"k1", b"v0", 0, 0, false);
        shard.put(h1, 22, b"k1", b"v1", 1, 0, false);
        shard.put(h1, 33, b"k1", b"v2", 2, 0, false);
        shard.put(h1, 44, b"k1", b"v3", 3, 3, false);

        assert_eq!(shard.free_old.len(), 1);
        let idx1 = shard.find_slot(h1, b"k1").unwrap();
        let e1 = shard.slots[idx1].as_ref().unwrap();
        assert_eq!(e1.latest_tagged(), Some((44, b"v3".as_slice())));
        assert_eq!(shard.version_at(e1, 3), Some((33, b"v2".as_slice())));
        assert_eq!(shard.old_versions[e1.prev as usize].prev, NO_OLD_VERSION);

        // 2. Popping from `free_old` (which held stale tag 11) must overwrite tag with 0 on an
        //    untagged overwrite.
        shard.put(h2, 0, b"k2", b"plain-v0", 2, 0, false);
        shard.put(h2, 77, b"k2", b"tagged-v1", 3, 0, false);
        assert!(shard.free_old.is_empty());
        let idx2 = shard.find_slot(h2, b"k2").unwrap();
        let e2 = shard.slots[idx2].as_ref().unwrap();
        assert_eq!(e2.latest_tagged(), Some((77, b"tagged-v1".as_slice())));
        assert_eq!(shard.version_at(e2, 3), Some((0, b"plain-v0".as_slice())));

        // 3. Recycle a non-zero tagged OldVersion into `free_old`, then verify
        //    tombstone reuse clears its tag and value when k3 is deleted and reinserted.
        shard.put(h3, 99, b"k3", b"live", 0, 0, false);
        shard.put(h3, 88, b"k3", b"live2", 1, 0, false);
        let (reclaimed, _) = shard.prune_dirty(2, &[], false);
        assert!(reclaimed >= 1);
        assert!(!shard.free_old.is_empty());

        // Cross-epoch remove on k3 pushes head (tag 88), then reinsert at LSN 3 pushes a
        // tombstone popped from `free_old` (must read as None at LSN 3, tag=0).
        shard.remove(h3, b"k3", 2, false);
        shard.put(h3, 55, b"k3", b"reborn", 3, 0, false);
        let idx3 = shard.find_slot(h3, b"k3").unwrap();
        let e3 = shard.slots[idx3].as_ref().unwrap();
        assert_eq!(e3.latest_tagged(), Some((55, b"reborn".as_slice())));
        assert_eq!(shard.version_at(e3, 3), None);
        assert_eq!(shard.old_versions[e3.prev as usize].tag, 0);
        assert_eq!(shard.version_at(e3, 2), Some((88, b"live2".as_slice())));
    }

    #[test]
    fn drop_deep_old_version_chain_on_small_stack() {
        let handle = std::thread::Builder::new()
            .stack_size(128 * 1024)
            .spawn(|| {
                let mut shard = ShardTable::with_capacity(16, 0);
                let h = 0xDEAD_BEEF_u64;
                shard.put(h, 0, b"deep", &[0u8; 16], 0, 0, false);
                for lsn in 1..8_000u64 {
                    shard.put(h, 0, b"deep", &[lsn as u8; 16], lsn, 0, false);
                }
                drop(shard);
            })
            .unwrap();
        handle.join().unwrap();
    }

    fn actual_pooled_heap_bytes(shard: &ShardTable) -> usize {
        shard
            .free_old
            .iter()
            .map(|&idx| match &shard.old_versions[idx as usize].value {
                OldValue::Heap(v) => v.capacity(),
                _ => 0,
            })
            .sum()
    }

    #[test]
    fn old_value_boundaries_heap_caps_and_transitions_track_pooled_bytes() {
        let mut shard = ShardTable::with_capacity(16, 0);
        let h1 = 0x1010u64;
        let h2 = 0x2020u64;

        // 0-byte value (Inline len 0, distinct from Tombstone None), 32-byte Inline, 33-byte Heap.
        let empty = b"";
        let exact32 = [0x32u8; INLINE_OLD_VAL_BYTES];
        let over33 = [0x33u8; INLINE_OLD_VAL_BYTES + 1];
        let oversized = vec![0x99u8; MAX_RECYCLED_VAL_CAP + 1];

        shard.put(h1, 1, b"k", empty, 0, 0, false);
        shard.put(h1, 2, b"k", &exact32, 1, 0, false);
        shard.put(h1, 3, b"k", &over33, 2, 0, false);
        shard.put(h1, 4, b"k", &oversized, 3, 0, false);
        shard.put(h1, 5, b"k", b"final", 4, 0, false);

        let idx = shard.find_slot(h1, b"k").unwrap();
        let e = shard.slots[idx].as_ref().unwrap();
        assert_eq!(shard.version_at(e, 1), Some((1, empty.as_slice())));
        assert_eq!(shard.version_at(e, 2), Some((2, exact32.as_slice())));
        assert_eq!(shard.version_at(e, 3), Some((3, over33.as_slice())));
        assert_eq!(shard.version_at(e, 4), Some((4, oversized.as_slice())));
        assert_eq!(shard.version_at(e, 5), Some((5, b"final".as_slice())));

        // Verify Inline vs Heap storage for 0/32/33-byte versions.
        let n3 = e.prev as usize;
        let n2 = shard.old_versions[n3].prev as usize;
        let n1 = shard.old_versions[n2].prev as usize;
        let n0 = shard.old_versions[n1].prev as usize;
        assert!(matches!(
            shard.old_versions[n0].value,
            OldValue::Inline { len: 0, .. }
        ));
        assert!(matches!(
            shard.old_versions[n1].value,
            OldValue::Inline { len: 32, .. }
        ));
        assert!(matches!(shard.old_versions[n2].value, OldValue::Heap(_)));
        assert!(matches!(shard.old_versions[n3].value, OldValue::Heap(_)));

        // Pruning drops the >MAX_RECYCLED_VAL_CAP buffer immediately, keeps the 33B Heap buffer.
        let (reclaimed, still_dirty) = shard.prune_dirty(5, &[], false);
        assert_eq!(reclaimed, 4);
        assert!(!still_dirty);
        assert_eq!(shard.pooled_heap_bytes, actual_pooled_heap_bytes(&shard));
        assert!(shard.pooled_heap_bytes > INLINE_OLD_VAL_BYTES);
        assert!(shard.pooled_heap_bytes < MAX_RECYCLED_VAL_CAP);

        // Popping Heap-bearing slots and overwriting with Inline and Tombstone decrements
        // pooled_heap_bytes cleanly to 0.
        shard.put(h2, 1, b"k2", b"small", 5, 0, false);
        for lsn in 6..12u64 {
            shard.put(h2, 1, b"k2", b"small2", lsn, 0, false);
        }
        assert_eq!(shard.pooled_heap_bytes, actual_pooled_heap_bytes(&shard));
        assert_eq!(shard.pooled_heap_bytes, 0);

        // Enforce MAX_POOLED_HEAP_BYTES_PER_SHARD ceiling when recycling many 1 KiB buffers.
        let buf1k = vec![0x42u8; 1024];
        for lsn in 20..80u64 {
            shard.put(h2, 1, b"k2", &buf1k, lsn, 0, false);
        }
        let _ = shard.prune_dirty(100, &[], false);
        assert_eq!(shard.pooled_heap_bytes, actual_pooled_heap_bytes(&shard));
        assert!(shard.pooled_heap_bytes <= MAX_POOLED_HEAP_BYTES_PER_SHARD);

        // Background trim draining excess Heap slots preserves exact pooled_heap_bytes accounting.
        let _ = shard.prune_dirty(100, &[], true);
        assert_eq!(shard.old_versions.len(), MIN_WARM_OLD_VERSIONS_PER_SHARD);
        assert_eq!(shard.pooled_heap_bytes, actual_pooled_heap_bytes(&shard));
    }

    #[test]
    fn prune_dirty_in_place_compaction_selective_views_and_suffix_trim() {
        let mut shard = ShardTable::with_capacity(16, 0);
        let h_pinned = 0xAAA1u64;
        let h_spike = 0xBBB2u64;
        let buf512 = vec![0x77u8; 512];

        // Pin an early OldVersion at slot 0 on h_pinned (LSNs 0, 1, 2, 3 -> view at LSN 2 needs LSN 1).
        shard.put(h_pinned, 1, b"pin", b"p0", 0, 0, false);
        shard.put(h_pinned, 2, b"pin", b"p1", 1, 0, false);
        shard.put(h_pinned, 3, b"pin", b"p2", 2, 0, false);
        shard.put(h_pinned, 4, b"pin", b"p3", 3, 0, false);

        // Spike 80 OldVersions on h_spike (higher slab indices, all above view 2) with 512B Heap values.
        shard.put(h_spike, 1, b"spike", &buf512, 10, 0, false);
        for lsn in 11..=90u64 {
            shard.put(h_spike, 1, b"spike", &buf512, lsn, 0, false);
        }
        assert!(shard.old_versions.len() > 80);

        // Also fill dirty_hashes with > 2*warm_cap entries (all above view 2) so we exercise dirty_hashes shrink.
        for i in 0..80u64 {
            let h = 0xC000 + i;
            let k = format!("d-{i}");
            shard.put(h, 0, k.as_bytes(), b"a", 10, 0, false);
            shard.put(h, 0, k.as_bytes(), b"b", 11, 0, false);
        }
        assert!(shard.dirty_hashes.capacity() > MIN_WARM_OLD_VERSIONS_PER_SHARD * 2);

        // Selective prune with active_views = &[2]:
        // - h_pinned keeps LSN 1 (for view 2) and prunes LSN 0 (tail) and LSN 2 (head prev -> prev_link_idx == None).
        // - h_spike and d-* are fully pruned; trailing free suffix trims old_versions back down
        //   even though h_pinned still holds a live OldVersion at a low index!
        let (reclaimed, still_dirty) = shard.prune_dirty(100, &[2], true);
        assert!(reclaimed >= 80);
        assert!(still_dirty);
        assert_eq!(shard.dirty_hashes, vec![h_pinned]);
        assert!(
            shard.old_versions.len()
                <= shard.live_len.clamp(
                    MIN_WARM_OLD_VERSIONS_PER_SHARD,
                    MAX_WARM_OLD_VERSIONS_PER_SHARD
                )
        );
        assert_eq!(shard.pooled_heap_bytes, actual_pooled_heap_bytes(&shard));

        let idx_pin = shard.find_slot(h_pinned, b"pin").unwrap();
        let e_pin = shard.slots[idx_pin].as_ref().unwrap();
        assert_eq!(shard.old_version_count(e_pin), 1);
        assert_eq!(shard.version_at(e_pin, 2), Some((2, b"p1".as_slice())));
        assert_eq!(shard.version_at(e_pin, 100), Some((4, b"p3".as_slice())));

        // Once view 2 releases, h_pinned drains completely and dirty_hashes becomes empty.
        let (reclaimed2, still_dirty2) = shard.prune_dirty(100, &[], true);
        assert_eq!(reclaimed2, 1);
        assert!(!still_dirty2);
        assert!(shard.dirty_hashes.is_empty());
        assert_eq!(shard.free_old.len(), shard.old_versions.len());
        assert_eq!(shard.pooled_heap_bytes, actual_pooled_heap_bytes(&shard));
    }
}
