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
const MAX_RECYCLED_VERSIONS_PER_SHARD: usize = 16;
const MAX_RECYCLED_VAL_CAP: usize = 4096;

#[inline(always)]
fn h2_tag(hash: u64) -> u8 {
    // High bit always set (0x80..=0xFF), never colliding with EMPTY (0) or TOMBSTONE (1).
    0x80 | ((hash >> 57) as u8)
}

struct OldVersion {
    lsn: u64,
    tag: u8,
    /// `None` represents a historical removal tombstone at `lsn`.
    /// Stored as `Vec<u8>` so recycled `OldVersion` nodes reuse their value buffer with zero mallocs.
    value: Option<Vec<u8>>,
    prev: Option<Box<OldVersion>>,
}

impl Drop for OldVersion {
    fn drop(&mut self) {
        // Iteratively dismantle predecessor chains so dropping long version histories
        // never overflows the stack.
        let mut cur = self.prev.take();
        while let Some(mut node) = cur {
            cur = node.prev.take();
        }
    }
}

struct Entry {
    hash: u64,
    lsn: u64,
    key_len: u16,
    tag: u8,
    /// True if the latest version at `lsn` is a removal tombstone.
    removed: bool,
    /// True if this entry's hash is queued in `ShardTable::dirty_hashes` for GC.
    in_dirty_list: bool,
    /// Contiguous `[key (0..key_len) | latest_value (key_len..)]`. When `removed` is true,
    /// holds `[key]` (value bytes stripped).
    kv: Box<[u8]>,
    /// Strictly descending-LSN chain (`prev.lsn < self.lsn`).
    prev: Option<Box<OldVersion>>,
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
            key_len: key.len() as u16,
            tag,
            removed: false,
            in_dirty_list: false,
            kv: buf.into_boxed_slice(),
            prev: None,
        }
    }

    #[inline(always)]
    fn key(&self) -> &[u8] {
        &self.kv[..self.key_len as usize]
    }

    #[inline(always)]
    fn latest_tagged(&self) -> Option<(u8, &[u8])> {
        if self.removed {
            None
        } else {
            Some((self.tag, &self.kv[self.key_len as usize..]))
        }
    }

    /// Return `(tag, value_slice)` for the newest version with `version.lsn < view_lsn`,
    /// or `None` if absent or removed at `view_lsn`.
    #[inline]
    fn version_at(&self, view_lsn: u64) -> Option<(u8, &[u8])> {
        if self.lsn < view_lsn {
            return if self.removed {
                None
            } else {
                Some((self.tag, &self.kv[self.key_len as usize..]))
            };
        }
        let mut cur = self.prev.as_deref();
        while let Some(node) = cur {
            if node.lsn < view_lsn {
                return node.value.as_deref().map(|v| (node.tag, v));
            }
            cur = node.prev.as_deref();
        }
        None
    }

    #[inline]
    fn set_kv_value(&mut self, val: &[u8]) {
        let klen = self.key_len as usize;
        if !self.removed && self.kv.len() - klen == val.len() {
            self.kv[klen..].copy_from_slice(val);
        } else {
            let mut buf = Vec::with_capacity(klen + val.len());
            buf.extend_from_slice(&self.kv[..klen]);
            buf.extend_from_slice(val);
            self.kv = buf.into_boxed_slice();
        }
        self.removed = false;
    }

    #[inline]
    fn strip_value_to_key(&mut self) {
        let klen = self.key_len as usize;
        if self.kv.len() > klen {
            self.kv = self.kv[..klen].to_vec().into_boxed_slice();
        }
        self.tag = 0;
        self.removed = true;
    }

    /// Count how many `OldVersion` nodes are chained below `self`.
    #[cfg(test)]
    fn old_version_count(&self) -> usize {
        let mut n = 0;
        let mut cur = self.prev.as_deref();
        while let Some(node) = cur {
            n += 1;
            cur = node.prev.as_deref();
        }
        n
    }

    #[inline]
    fn needs_gc(&self) -> bool {
        self.removed || self.prev.is_some()
    }
}

struct ShardTable {
    ctrl: Vec<u8>,
    slots: Vec<Option<Entry>>,
    /// Total occupied slots (`Some(Entry)` — live entries + tombstone entries).
    occupied: usize,
    /// `occupied` + `CTRL_TOMBSTONE` slots (for open-addressing load-factor rehash).
    used: usize,
    /// Uncommitted live key count (`!entry.removed`).
    live_len: usize,
    /// Count of retained `OldVersion` nodes + retained `removed` tombstone heads in this shard.
    retained_count: usize,
    shard_shift: u32,
    dirty_hashes: Vec<u64>,
    /// Minimum head LSN among entries currently queued in `dirty_hashes` (`u64::MAX` if empty).
    oldest_dirty_lsn: u64,
    /// Small per-shard pool of freed `Box<OldVersion>` allocations (kept boxed so popping
    /// reuses the existing heap allocation directly into `Entry::prev`).
    #[allow(clippy::vec_box)]
    free_versions: Vec<Box<OldVersion>>,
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
            free_versions: Vec::new(),
        }
    }

    /// Pop a recycled `OldVersion` node preserving any pooled `Vec<u8>` value buffer for reuse.
    #[inline]
    fn take_old_version_for_value(
        &mut self,
        lsn: u64,
        tag: u8,
        prev: Option<Box<OldVersion>>,
    ) -> Box<OldVersion> {
        if let Some(mut node) = self.free_versions.pop() {
            node.lsn = lsn;
            node.tag = tag;
            node.prev = prev;
            node
        } else {
            Box::new(OldVersion {
                lsn,
                tag,
                value: None,
                prev,
            })
        }
    }

    /// Pop (or allocate) an `OldVersion` node representing a historical removal tombstone.
    #[inline]
    fn take_tombstone_version(
        &mut self,
        lsn: u64,
        prev: Option<Box<OldVersion>>,
    ) -> Box<OldVersion> {
        if let Some(mut node) = self.free_versions.pop() {
            node.lsn = lsn;
            node.tag = 0;
            node.value = None;
            node.prev = prev;
            node
        } else {
            Box::new(OldVersion {
                lsn,
                tag: 0,
                value: None,
                prev,
            })
        }
    }

    #[inline]
    fn recycle_old_version(&mut self, mut node: Box<OldVersion>) {
        node.prev = None;
        if self.free_versions.len() < MAX_RECYCLED_VERSIONS_PER_SHARD {
            if let Some(ref mut v) = node.value {
                if v.capacity() > MAX_RECYCLED_VAL_CAP {
                    node.value = None;
                } else {
                    v.clear();
                }
            }
            self.free_versions.push(node);
        }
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
                let was_removed = e.removed;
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
                let can_reuse_prev = {
                    let e = self.slots[idx].as_ref().unwrap();
                    e.lsn < fast_gc_safe_lsn && e.prev.is_some()
                };

                if can_reuse_prev {
                    let mut dead_prev = self.slots[idx].as_mut().unwrap().prev.take().unwrap();
                    let mut cur = dead_prev.prev.take();
                    while let Some(mut n) = cur {
                        cur = n.prev.take();
                        self.retained_count -= 1;
                        self.recycle_old_version(n);
                    }

                    let e = self.slots[idx].as_mut().unwrap();
                    let klen = e.key_len as usize;
                    dead_prev.lsn = e.lsn;
                    dead_prev.tag = e.tag;
                    if was_removed {
                        dead_prev.value = None;
                    } else if let Some(ref mut prev_val) = dead_prev.value {
                        prev_val.clear();
                        prev_val.extend_from_slice(&e.kv[klen..]);
                    } else {
                        dead_prev.value = Some(e.kv[klen..].to_vec());
                    }
                    e.prev = Some(dead_prev);
                    e.set_kv_value(val);
                    e.lsn = write_lsn;
                    e.tag = tag;
                } else {
                    // Allocate (or recycle from shard pool) an OldVersion before mutating `e`.
                    let (old_lsn, old_tag, old_prev, old_val_present) = {
                        let e = self.slots[idx].as_mut().unwrap();
                        (e.lsn, e.tag, e.prev.take(), !was_removed)
                    };
                    let old_node = if old_val_present {
                        // Borrow recycled box (preserving its pooled Vec buffer), then copy old value slice from `e.kv`.
                        let mut node = self.take_old_version_for_value(old_lsn, old_tag, old_prev);
                        let e = self.slots[idx].as_ref().unwrap();
                        let old_slice = &e.kv[e.key_len as usize..];
                        match node.value.as_mut() {
                            Some(dst) => {
                                dst.clear();
                                dst.extend_from_slice(old_slice);
                            }
                            None => node.value = Some(old_slice.to_vec()),
                        }
                        node
                    } else {
                        self.take_tombstone_version(old_lsn, old_prev)
                    };

                    let e = self.slots[idx].as_mut().unwrap();
                    e.prev = Some(old_node);
                    e.set_kv_value(val);
                    e.lsn = write_lsn;
                    e.tag = tag;
                    self.retained_count += 1;
                }

                let was_empty = self.dirty_hashes.is_empty();
                let e = self.slots[idx].as_mut().unwrap();
                if !e.in_dirty_list {
                    e.in_dirty_list = true;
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
                if !old.removed {
                    self.live_len -= 1;
                }
            }
            return false;
        }

        let erase_immediately = {
            let e = self.slots[idx].as_ref().unwrap();
            if e.removed {
                return false;
            }
            e.lsn == write_lsn && e.prev.is_none()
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
                let e = self.slots[idx].as_mut().unwrap();
                (e.lsn, e.tag, e.prev.take())
            };
            let mut old_node = self.take_old_version_for_value(old_lsn, old_tag, old_prev);
            {
                let e = self.slots[idx].as_ref().unwrap();
                let old_slice = &e.kv[e.key_len as usize..];
                match old_node.value.as_mut() {
                    Some(dst) => {
                        dst.clear();
                        dst.extend_from_slice(old_slice);
                    }
                    None => old_node.value = Some(old_slice.to_vec()),
                }
            }
            let e = self.slots[idx].as_mut().unwrap();
            e.prev = Some(old_node);
            e.lsn = write_lsn;
            e.strip_value_to_key();
            self.retained_count += 1;
        }

        let was_empty = self.dirty_hashes.is_empty();
        let e = self.slots[idx].as_mut().unwrap();
        if !e.in_dirty_list {
            e.in_dirty_list = true;
            self.dirty_hashes.push(hash);
        }
        if write_lsn < self.oldest_dirty_lsn {
            self.oldest_dirty_lsn = write_lsn;
        }
        was_empty && !self.dirty_hashes.is_empty()
    }

    /// Prune dead `OldVersion` nodes and dead committed tombstones for all queued `dirty_hashes`.
    ///
    /// When `recycle_nodes` is true (inline writer piggyback GC), freed `OldVersion` boxes are
    /// cached in `self.free_versions` for zero-alloc reuse; when false (background GC), the
    /// recycle cache is also drained so idle memory returns to the OS/allocator.
    ///
    /// Returns `(retained_removed, still_dirty)`.
    fn prune_dirty(
        &mut self,
        gc_committed: u64,
        active_views: &[u64],
        recycle_nodes: bool,
    ) -> (usize, bool) {
        if self.dirty_hashes.is_empty() {
            if !recycle_nodes {
                self.free_versions.clear();
            }
            return (0, false);
        }

        let hashes = std::mem::take(&mut self.dirty_hashes);
        let mut retained_removed = 0usize;
        let mut remaining_hashes = Vec::new();
        let mut next_oldest = u64::MAX;
        let mask = self.ctrl.len() - 1;

        for hash in hashes {
            let h2 = h2_tag(hash);
            let mut idx = self.start_idx(hash);
            let mut hash_still_dirty = false;

            loop {
                let c = self.ctrl[idx];
                if c == CTRL_EMPTY {
                    break;
                }
                if c == h2 && self.slots[idx].as_ref().is_some_and(|e| e.hash == hash) {
                    let (e_lsn, mut prev) = {
                        let e = self.slots[idx].as_mut().unwrap();
                        (e.lsn, e.prev.take())
                    };
                    let dropped = prune_chain(
                        &mut prev,
                        e_lsn,
                        gc_committed,
                        active_views,
                        if recycle_nodes {
                            Some(&mut self.free_versions)
                        } else {
                            None
                        },
                    );
                    retained_removed += dropped;
                    self.retained_count -= dropped;

                    let e = self.slots[idx].as_mut().unwrap();
                    e.prev = prev;

                    if e.removed && e.prev.is_none() && e.lsn < gc_committed {
                        self.slots[idx] = None;
                        self.ctrl[idx] = CTRL_TOMBSTONE;
                        self.occupied -= 1;
                        self.retained_count -= 1;
                        retained_removed += 1;
                    } else if e.needs_gc() {
                        e.in_dirty_list = true;
                        hash_still_dirty = true;
                        if e.lsn < next_oldest {
                            next_oldest = e.lsn;
                        }
                    } else {
                        e.in_dirty_list = false;
                    }
                }
                idx = (idx + 1) & mask;
            }

            if hash_still_dirty {
                remaining_hashes.push(hash);
            }
        }

        self.dirty_hashes = remaining_hashes;
        self.oldest_dirty_lsn = next_oldest;
        if !recycle_nodes && self.dirty_hashes.is_empty() {
            self.free_versions.clear();
        }
        let still_dirty = !self.dirty_hashes.is_empty();
        (retained_removed, still_dirty)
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
            .filter_map(move |e| e.version_at(view_lsn).map(|(tag, val)| (e.key(), tag, val)))
    }
}

/// Prune dead nodes from `head_prev` where `newer_lsn` is the LSN of the immediately newer
/// version in the chain. Returns the number of dropped `OldVersion` nodes.
#[allow(clippy::vec_box)]
fn prune_chain(
    head_prev: &mut Option<Box<OldVersion>>,
    mut newer_lsn: u64,
    gc_committed: u64,
    active_views: &[u64],
    mut recycle_pool: Option<&mut Vec<Box<OldVersion>>>,
) -> usize {
    let mut dropped = 0usize;
    let mut link = head_prev;

    while let Some(node) = link.as_mut() {
        let node_lsn = node.lsn;
        let needed =
            newer_lsn >= gc_committed || any_view_in_range(active_views, node_lsn, newer_lsn);
        if needed {
            newer_lsn = node_lsn;
            link = &mut link.as_mut().unwrap().prev;
        } else {
            let mut dead = link.take().unwrap();
            let next = dead.prev.take();
            *link = next;
            if let Some(pool) = recycle_pool.as_deref_mut()
                && pool.len() < MAX_RECYCLED_VERSIONS_PER_SHARD
            {
                if let Some(ref mut v) = dead.value {
                    if v.capacity() > MAX_RECYCLED_VAL_CAP {
                        dead.value = None;
                    } else {
                        v.clear();
                    }
                }
                pool.push(dead);
            }
            dropped += 1;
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
            .and_then(|e| e.version_at(view_lsn).map(|(t, v)| (t, v.to_vec())))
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
            .and_then(|e| e.version_at(view_lsn))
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
            .and_then(|e| e.version_at(view_lsn).map(|(t, v)| f(t, v)))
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
            .and_then(|e| e.version_at(view_lsn).map(|(t, v)| (t, v.to_vec())))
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
            .and_then(|e| e.version_at(view_lsn))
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
            .and_then(|e| e.version_at(view_lsn).map(|(t, v)| f(t, v)))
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
                    let res = table.prune_dirty(gc_committed, active_views, false);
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
                    .map(|e| e.old_version_count() + usize::from(e.removed))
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
            let _ = self.guard.prune_dirty(fast_gc_safe_lsn, &[], true);
        }
    }

    #[inline]
    pub fn put(&mut self, tag: u8, key: &[u8], val: &[u8], write_lsn: u64, fast_gc_safe_lsn: u64) {
        // Run `put` FIRST so same-key buffer reuse hits when `e.lsn < fast_gc_safe_lsn`,
        // then piggyback-prune any other committed dirty entries in this shard into the
        // local `free_versions` recycle pool.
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

        // Epoch 0 -> 1 overwrite creates an OldVersion holding `v1`.
        shard.put(h1, 0, b"k1", &v1, 0, 0, false);
        shard.put(h1, 0, b"k1", &v2, 1, 1, false);
        let idx1 = shard.find_slot(h1, b"k1").unwrap();
        let orig_ptr = shard.slots[idx1]
            .as_ref()
            .unwrap()
            .prev
            .as_ref()
            .unwrap()
            .value
            .as_ref()
            .unwrap()
            .as_ptr();

        // Piggyback GC (`recycle_freed = true`) recycles the OldVersion (with its 128-byte
        // Vec allocation intact) into `free_versions`.
        let (reclaimed, _) = shard.prune_dirty(2, &[], true);
        assert_eq!(reclaimed, 1);
        assert_eq!(shard.free_versions.len(), 1);
        assert_eq!(
            shard.free_versions[0].value.as_ref().unwrap().as_ptr(),
            orig_ptr
        );

        // Next cross-epoch overwrite on a different key must pop and reuse that exact Vec buffer.
        shard.put(h2, 0, b"k2", &v1, 2, 2, false);
        shard.put(h2, 0, b"k2", &v2, 3, 3, false);
        assert!(shard.free_versions.is_empty());
        let idx2 = shard.find_slot(h2, b"k2").unwrap();
        let reused_val = shard.slots[idx2]
            .as_ref()
            .unwrap()
            .prev
            .as_ref()
            .unwrap()
            .value
            .as_ref()
            .unwrap();
        assert_eq!(reused_val.as_ptr(), orig_ptr);
        assert_eq!(reused_val.as_slice(), v1.as_slice());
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

        assert_eq!(shard.free_versions.len(), 1);
        let idx1 = shard.find_slot(h1, b"k1").unwrap();
        let e1 = shard.slots[idx1].as_ref().unwrap();
        assert_eq!(e1.latest_tagged(), Some((44, b"v3".as_slice())));
        assert_eq!(e1.version_at(3), Some((33, b"v2".as_slice())));
        assert!(e1.prev.as_ref().unwrap().prev.is_none());

        // 2. `take_old_version_for_value` popping from `free_versions` (which holds stale tag 11)
        //    must overwrite the popped node's tag with 0 on an untagged overwrite.
        shard.put(h2, 0, b"k2", b"plain-v0", 2, 0, false);
        shard.put(h2, 77, b"k2", b"tagged-v1", 3, 0, false);
        assert!(shard.free_versions.is_empty());
        let idx2 = shard.find_slot(h2, b"k2").unwrap();
        let e2 = shard.slots[idx2].as_ref().unwrap();
        assert_eq!(e2.latest_tagged(), Some((77, b"tagged-v1".as_slice())));
        assert_eq!(e2.version_at(3), Some((0, b"plain-v0".as_slice())));

        // 3. Recycle a non-zero tagged OldVersion into `free_versions`, then verify
        //    `take_tombstone_version` clears its tag and value when k3 is deleted and reinserted.
        shard.put(h3, 99, b"k3", b"live", 0, 0, false);
        shard.put(h3, 88, b"k3", b"live2", 1, 0, false);
        let (reclaimed, _) = shard.prune_dirty(2, &[], true);
        assert!(reclaimed >= 1);
        assert!(!shard.free_versions.is_empty());

        // Cross-epoch remove on k3 pushes head (tag 88), then reinsert at LSN 3 pushes a
        // tombstone popped via `take_tombstone_version` (must read as None at LSN 3, tag=0).
        shard.remove(h3, b"k3", 2, false);
        shard.put(h3, 55, b"k3", b"reborn", 3, 0, false);
        let idx3 = shard.find_slot(h3, b"k3").unwrap();
        let e3 = shard.slots[idx3].as_ref().unwrap();
        assert_eq!(e3.latest_tagged(), Some((55, b"reborn".as_slice())));
        assert_eq!(e3.version_at(3), None);
        assert_eq!(e3.prev.as_ref().unwrap().tag, 0);
        assert_eq!(e3.version_at(2), Some((88, b"live2".as_slice())));
    }

    #[test]
    fn drop_deep_old_version_chain_on_small_stack() {
        let handle = std::thread::Builder::new()
            .stack_size(128 * 1024)
            .spawn(|| {
                let mut head: Option<Box<OldVersion>> = None;
                for lsn in 0..8_000u64 {
                    head = Some(Box::new(OldVersion {
                        lsn,
                        tag: 0,
                        value: Some(vec![0u8; 16]),
                        prev: head,
                    }));
                }
                drop(head);
            })
            .unwrap();
        handle.join().unwrap();
    }
}
