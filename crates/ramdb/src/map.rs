#![forbid(unsafe_code)]

//! Safe, per-shard independently resizable MVCC hash map backed by shard-owned 64 KiB segments.
//!
//! Design:
//! - 100% safe Rust (zero `unsafe`; `mmap`/`madvise` OS calls live exclusively in `crate::arena`).
//! - Precomputed SipHash-2-4 `u64` hash routes once: low bits pick the shard,
//!   middle bits (`hash >> shard_shift`) index the open-addressed table, and the
//!   top 7 bits form a 1-byte `ctrl` fingerprint (64 slots per cache line).
//! - Each `Entry` is 32 bytes (`Option<Entry>` = 32 bytes via `NonZeroU32` niche) and points into
//!   a shard-owned 64 KiB `Segment` leased lazily from the shared `SegmentPool`.
//! - Same-size overwrites copy in place inside the segment with zero allocation and zero cleaner
//!   traffic. Variable-size writes bump-allocate into `fresh_head`; the cost-benefit cleaner
//!   rescues survivors into `survivor_head` to reinforce a bimodal segment utilization distribution.
//! - Historical values `<= 32` bytes live inline in `OldVersion`; larger historical values use the
//!   same `ShardArena` segments (bypassing the system allocator for all `<= 32 KiB` aligned records).
//! - Background GC sweeps only shards marked in `dirty_shards`, reclaiming dead history,
//!   compacting fragmented segments, and returning empty segments to `SegmentPool` (`madvise`).

use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::thread;

#[cfg(debug_assertions)]
mod reentry_guard {
    use std::cell::RefCell;

    thread_local! {
        static ACTIVE_MAPS: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
    }

    pub(super) struct Guard {
        map_addr: usize,
    }

    impl Guard {
        #[inline]
        pub(super) fn enter(map_addr: usize) -> Self {
            ACTIVE_MAPS.with(|stack| stack.borrow_mut().push(map_addr));
            Self { map_addr }
        }
    }

    impl Drop for Guard {
        #[inline]
        fn drop(&mut self) {
            ACTIVE_MAPS.with(|stack| {
                let popped = stack.borrow_mut().pop();
                debug_assert_eq!(popped, Some(self.map_addr));
            });
        }
    }

    #[inline]
    pub(super) fn assert_not_in_callback(map_addr: usize) {
        ACTIVE_MAPS.with(|stack| {
            debug_assert!(
                !stack.borrow().contains(&map_addr),
                "ramdb callback re-entered the same database while holding a shard read lock; \
                 nested reads or writes can deadlock once a writer queues on the shard"
            );
        });
    }
}

use crate::arena::{CHUNK_BYTES, MAX_SEGMENT_RECORD_BYTES, SEGMENT_BYTES, Segment, SegmentPool};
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
/// Historical values up to this byte length live inline in `OldVersion` with zero arena allocation.
/// Covers 8-byte counters, 16-byte balances, and 32-byte hashes/addresses.
const INLINE_OLD_VAL_BYTES: usize = 32;
/// Per-shard warm retention bounds for pooled `OldVersion` slots across background GC sweeps.
const MIN_WARM_OLD_VERSIONS_PER_SHARD: usize = 16;
const MAX_WARM_OLD_VERSIONS_PER_SHARD: usize = 2048;
/// Maximum closed victim segments relocated during a single background shard write-lock hold.
/// At the 65% live threshold, each victim holds at most ~42 KiB of live records (~333 KiB max
/// relocated per hold), bounding reader/writer stall duration while `ramdb-bg` re-sweeps until done.
const BG_CLEAN_MAX_VICTIMS_PER_HOLD: usize = 8;

/// Outcome of a bounded `clean_fragmented_segments` pass under a shard write lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CleanOutcome {
    Complete,
    BudgetExhausted,
    Oom,
}

/// Result of a single shard `prune_dirty` call.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct PruneResult {
    reclaimed: usize,
    still_dirty: bool,
    more_clean_work: bool,
    clean_oom: bool,
}

/// Result of a `ShardedMap::gc_dirty_shards` sweep.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GcSweepResult {
    /// Number of dead `OldVersion` nodes and committed tombstones reclaimed.
    pub reclaimed: usize,
    /// True if at least one shard hit its per-hold background cleaning victim cap and needs
    /// another sweep even with no new writes or view unpins.
    pub more_clean_work: bool,
    /// True if any shard skipped segment cleaning due to segment allocation failure (OOM).
    pub hit_oom: bool,
}

/// 12-byte self-describing segment record header:
/// `[0..4] owner: u32 | [4..6] key_len: u16 | [6..8] reserved: u16 | [8..12] val_len: u32`
///
/// `owner` back-pointer encoding for O(1) cleaner relocation:
/// - `owner < OWNER_OLD_BIT`: `ShardTable::slots[owner]` (updated on `rehash_to`).
/// - `(owner & OWNER_OLD_BIT) != 0 && owner != OWNER_DEAD`: `ShardTable::old_versions[owner & !OWNER_OLD_BIT]` (`key_len == 0`).
/// - `OWNER_DEAD`: freed record skipped by the cleaner.
const REC_HEADER_BYTES: usize = 12;
const OWNER_DEAD: u32 = u32::MAX;
const OWNER_OLD_BIT: u32 = 1 << 31;
/// 1-based `seg_id` sentinel indicating fallback storage in `ShardArena::large_items` (> 32 KiB).
const LARGE_SEG_ID: u32 = u32::MAX;

const _: () = assert!(INLINE_OLD_VAL_BYTES <= u8::MAX as usize);
const _: () = assert!(MAX_WARM_OLD_VERSIONS_PER_SHARD < NO_OLD_VERSION as usize);
const _: () = assert!(MAX_SEGMENT_RECORD_BYTES <= SEGMENT_BYTES / 2);

#[inline(always)]
const fn align4(n: usize) -> usize {
    (n + 3) & !3
}

#[inline(always)]
const fn large_seg_id() -> NonZeroU32 {
    NonZeroU32::new(LARGE_SEG_ID).unwrap()
}

#[inline(always)]
fn h2_tag(hash: u64) -> u8 {
    // High bit always set (0x80..=0xFF), never colliding with EMPTY (0) or TOMBSTONE (1).
    0x80 | ((hash >> 57) as u8)
}

#[inline(always)]
fn read_u32_le(buf: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(buf[off..off + 4].try_into().unwrap())
}

#[inline(always)]
fn read_u16_le(buf: &[u8], off: usize) -> u16 {
    u16::from_le_bytes(buf[off..off + 2].try_into().unwrap())
}

#[inline(always)]
fn write_u32_le(buf: &mut [u8], off: usize, v: u32) {
    buf[off..off + 4].copy_from_slice(&v.to_le_bytes());
}

#[inline(always)]
fn write_rec_header(buf: &mut [u8], off: usize, owner: u32, key_len: u16, val_len: u32) {
    buf[off..off + 4].copy_from_slice(&owner.to_le_bytes());
    buf[off + 4..off + 6].copy_from_slice(&key_len.to_le_bytes());
    buf[off + 6..off + 8].copy_from_slice(&0u16.to_le_bytes());
    buf[off + 8..off + 12].copy_from_slice(&val_len.to_le_bytes());
}

struct ShardSegment {
    seg: Segment,
    write_off: u32,
    live_bytes: u32,
    created_seq: u64,
    is_survivor: bool,
}

/// Per-shard bump-allocated segmented payload arena with two-head bimodal regrouping
/// (`fresh_head` for new/mutated writes, `survivor_head` for cleaner-rescued survivors).
struct ShardArena {
    pool: Arc<SegmentPool>,
    segments: Vec<Option<ShardSegment>>,
    free_seg_ids: Vec<u32>,
    fresh_head: Option<u32>,
    survivor_head: Option<u32>,
    seq: u64,
    total_live_bytes: usize,
    total_used_bytes: usize,
    seg_count: usize,
    /// Set to `true` when `fresh_head` rolls over to a new segment, hinting the caller to run
    /// one bounded incremental cleaning step once `Entry`/`OldVersion` pointers are consistent.
    clean_hint: bool,
    /// Fallback storage for records > `MAX_SEGMENT_RECORD_BYTES` (live: `key || val`; old: `val`).
    large_items: Vec<Option<Box<[u8]>>>,
    free_large_ids: Vec<u32>,
    large_items_bytes: usize,
    /// Bytes held by `OldValue::Arena` historical payloads across arena segments (aligned stride)
    /// and `large_items` (exact boxed slice length).
    old_payload_bytes: usize,
    relocated_bytes: u64,
    #[cfg(test)]
    oom_skipped_victims: u64,
}

impl ShardArena {
    fn new(pool: Arc<SegmentPool>) -> Self {
        Self {
            pool,
            segments: Vec::new(),
            free_seg_ids: Vec::new(),
            fresh_head: None,
            survivor_head: None,
            seq: 0,
            total_live_bytes: 0,
            total_used_bytes: 0,
            seg_count: 0,
            clean_hint: false,
            large_items: Vec::new(),
            free_large_ids: Vec::new(),
            large_items_bytes: 0,
            old_payload_bytes: 0,
            relocated_bytes: 0,
            #[cfg(test)]
            oom_skipped_victims: 0,
        }
    }

    #[inline(always)]
    fn take_clean_hint(&mut self) -> bool {
        let h = self.clean_hint;
        self.clean_hint = false;
        h
    }

    #[inline(always)]
    fn get_kv_slice(&self, seg_id: NonZeroU32, off: u32, key_len: u16) -> &[u8] {
        if seg_id.get() == LARGE_SEG_ID {
            return self.large_items[off as usize].as_deref().unwrap();
        }
        let s = &self.segments[(seg_id.get() - 1) as usize]
            .as_ref()
            .unwrap()
            .seg;
        let o = off as usize;
        let val_len = read_u32_le(s, o + 8) as usize;
        &s[o + REC_HEADER_BYTES..o + REC_HEADER_BYTES + usize::from(key_len) + val_len]
    }

    #[inline(always)]
    fn get_key_slice(&self, seg_id: NonZeroU32, off: u32, key_len: u16) -> &[u8] {
        if seg_id.get() == LARGE_SEG_ID {
            let b = self.large_items[off as usize].as_deref().unwrap();
            return &b[..usize::from(key_len)];
        }
        let s = &self.segments[(seg_id.get() - 1) as usize]
            .as_ref()
            .unwrap()
            .seg;
        let o = off as usize;
        &s[o + REC_HEADER_BYTES..o + REC_HEADER_BYTES + usize::from(key_len)]
    }

    #[inline(always)]
    fn get_val_slice(&self, seg_id: NonZeroU32, off: u32, key_len: u16) -> &[u8] {
        let kv = self.get_kv_slice(seg_id, off, key_len);
        &kv[usize::from(key_len)..]
    }

    #[inline(always)]
    fn get_val_len(&self, seg_id: NonZeroU32, off: u32, key_len: u16) -> usize {
        if seg_id.get() == LARGE_SEG_ID {
            let b = self.large_items[off as usize].as_deref().unwrap();
            return b.len() - usize::from(key_len);
        }
        let s = &self.segments[(seg_id.get() - 1) as usize]
            .as_ref()
            .unwrap()
            .seg;
        read_u32_le(s, off as usize + 8) as usize
    }

    #[inline(always)]
    fn get_old_slice(&self, seg_id: NonZeroU32, off: u32, len: u32) -> &[u8] {
        if seg_id.get() == LARGE_SEG_ID {
            return self.large_items[off as usize].as_deref().unwrap();
        }
        let s = &self.segments[(seg_id.get() - 1) as usize]
            .as_ref()
            .unwrap()
            .seg;
        let start = off as usize + REC_HEADER_BYTES;
        &s[start..start + len as usize]
    }

    #[inline]
    fn overwrite_in_place(
        &mut self,
        seg_id: NonZeroU32,
        off: u32,
        key_len: u16,
        val: &[u8],
    ) -> bool {
        let klen = usize::from(key_len);
        if seg_id.get() == LARGE_SEG_ID {
            let b = self.large_items[off as usize].as_deref_mut().unwrap();
            if b.len() - klen == val.len() {
                b[klen..].copy_from_slice(val);
                return true;
            }
            return false;
        }
        let s = &mut self.segments[(seg_id.get() - 1) as usize]
            .as_mut()
            .unwrap()
            .seg;
        let o = off as usize;
        let cur_val_len = read_u32_le(s, o + 8) as usize;
        if cur_val_len == val.len() {
            let vstart = o + REC_HEADER_BYTES + klen;
            s[vstart..vstart + cur_val_len].copy_from_slice(val);
            true
        } else {
            false
        }
    }

    #[inline]
    fn set_owner(&mut self, seg_id: NonZeroU32, off: u32, new_owner: u32) {
        if seg_id.get() == LARGE_SEG_ID {
            return;
        }
        let s = &mut self.segments[(seg_id.get() - 1) as usize]
            .as_mut()
            .unwrap()
            .seg;
        write_u32_le(s, off as usize, new_owner);
    }

    fn alloc_large(&mut self, key: &[u8], val: &[u8]) -> (NonZeroU32, u32) {
        let mut buf = Vec::with_capacity(key.len() + val.len());
        buf.extend_from_slice(key);
        buf.extend_from_slice(val);
        let boxed = buf.into_boxed_slice();
        self.large_items_bytes += boxed.len();
        let idx = if let Some(id) = self.free_large_ids.pop() {
            self.large_items[id as usize] = Some(boxed);
            id
        } else {
            let id = u32::try_from(self.large_items.len()).expect("large_items overflow");
            self.large_items.push(Some(boxed));
            id
        };
        (large_seg_id(), idx)
    }

    /// Check segment table capacity and, if the current head segment cannot fit `needed_bytes`,
    /// pre-allocate one fresh 64 KiB segment from `SegmentPool` before any shard mutation.
    ///
    /// Note: `Inner::{put_internal, remove_internal}` call into `ShardTable` after appending to
    /// the uncommitted WAL head. Reserving here after the WAL append is safe only because an
    /// `Error::NoMemory` return leaves the shard table untouched and poisons the epoch so the
    /// uncommitted WAL epoch can never commit.
    ///
    /// Precondition: `needed_bytes <= SEGMENT_BYTES`. Because a rollover opens a fresh 64 KiB
    /// segment, at most one segment is needed for up to two records whose combined aligned
    /// stride fits in `SEGMENT_BYTES` (each segment record is `<= MAX_SEGMENT_RECORD_BYTES` =
    /// 32 KiB) or for relocating a single victim segment (`victim.live_bytes <= SEGMENT_BYTES`).
    fn reserve_segment(&self, needed_bytes: usize, into_survivor: bool) -> Result<Option<Segment>> {
        if needed_bytes == 0 {
            return Ok(None);
        }
        debug_assert!(needed_bytes <= SEGMENT_BYTES);
        let cur_head = if into_survivor {
            self.survivor_head
        } else {
            self.fresh_head
        };
        if let Some(seg_idx) = cur_head {
            let s = self.segments[seg_idx as usize].as_ref().unwrap();
            if SEGMENT_BYTES - s.write_off as usize >= needed_bytes {
                return Ok(None);
            }
        }
        if self.free_seg_ids.is_empty() && self.segments.len() >= (LARGE_SEG_ID - 1) as usize {
            return Err(Error::NoMemory);
        }
        Ok(Some(self.pool.alloc()?))
    }

    fn ensure_head(
        &mut self,
        stride: usize,
        into_survivor: bool,
        spare: &mut Option<Segment>,
    ) -> Result<u32> {
        let cur_head = if into_survivor {
            self.survivor_head
        } else {
            self.fresh_head
        };
        if let Some(seg_idx) = cur_head {
            let s = self.segments[seg_idx as usize].as_ref().unwrap();
            if SEGMENT_BYTES - s.write_off as usize >= stride {
                return Ok(seg_idx);
            }
        }

        // Acquire the new segment before closing `cur_head` so allocation failure leaves the
        // arena untouched.
        let seg = match spare.take() {
            Some(seg) => seg,
            None => {
                if self.free_seg_ids.is_empty()
                    && self.segments.len() >= (LARGE_SEG_ID - 1) as usize
                {
                    return Err(Error::NoMemory);
                }
                self.pool.alloc()?
            }
        };

        if let Some(seg_idx) = cur_head {
            // Close old head; if it happened to be empty, return it immediately.
            let was_empty = self.segments[seg_idx as usize].as_ref().unwrap().live_bytes == 0;
            if into_survivor {
                self.survivor_head = None;
            } else {
                self.fresh_head = None;
                self.clean_hint = true;
            }
            if was_empty {
                self.drop_segment(seg_idx);
            }
        }

        let created_seq = self.seq;
        self.seq = self.seq.wrapping_add(1);
        let sh_seg = ShardSegment {
            seg,
            write_off: 0,
            live_bytes: 0,
            created_seq,
            is_survivor: into_survivor,
        };
        let seg_idx = if let Some(id) = self.free_seg_ids.pop() {
            self.segments[id as usize] = Some(sh_seg);
            id
        } else {
            let id = self.segments.len();
            debug_assert!(id < (LARGE_SEG_ID - 1) as usize, "segment table overflow");
            self.segments.push(Some(sh_seg));
            id as u32
        };
        self.seg_count += 1;
        if into_survivor {
            self.survivor_head = Some(seg_idx);
        } else {
            self.fresh_head = Some(seg_idx);
        }
        Ok(seg_idx)
    }

    #[inline]
    fn alloc_record(
        &mut self,
        owner: u32,
        key: &[u8],
        val: &[u8],
        into_survivor: bool,
        spare: &mut Option<Segment>,
    ) -> Result<(NonZeroU32, u32)> {
        let stride = align4(REC_HEADER_BYTES + key.len() + val.len());
        if stride > MAX_SEGMENT_RECORD_BYTES {
            return Ok(self.alloc_large(key, val));
        }
        let seg_idx = self.ensure_head(stride, into_survivor, spare)?;
        let s = self.segments[seg_idx as usize].as_mut().unwrap();
        let off = s.write_off as usize;
        write_rec_header(&mut s.seg, off, owner, key.len() as u16, val.len() as u32);
        let kstart = off + REC_HEADER_BYTES;
        s.seg[kstart..kstart + key.len()].copy_from_slice(key);
        let vstart = kstart + key.len();
        s.seg[vstart..vstart + val.len()].copy_from_slice(val);
        s.write_off += stride as u32;
        s.live_bytes += stride as u32;
        self.total_live_bytes += stride;
        self.total_used_bytes += stride;
        Ok((NonZeroU32::new(seg_idx + 1).unwrap(), off as u32))
    }

    /// Copy an existing Entry's value bytes into a newly allocated `OldValue::Arena` record
    /// without any temporary heap buffer (using `copy_within` or `split_at_mut`).
    fn alloc_old_from_existing(
        &mut self,
        owner: u32,
        src_seg_id: NonZeroU32,
        src_off: u32,
        src_key_len: u16,
        spare: &mut Option<Segment>,
    ) -> Result<(NonZeroU32, u32, u32)> {
        let klen = usize::from(src_key_len);
        if src_seg_id.get() == LARGE_SEG_ID {
            let val_len = self.large_items[src_off as usize].as_deref().unwrap().len() - klen;
            let stride = align4(REC_HEADER_BYTES + val_len);
            if stride > MAX_SEGMENT_RECORD_BYTES {
                let val_copy = self.large_items[src_off as usize].as_deref().unwrap()[klen..]
                    .to_vec()
                    .into_boxed_slice();
                self.large_items_bytes += val_copy.len();
                self.old_payload_bytes += val_copy.len();
                let idx = if let Some(id) = self.free_large_ids.pop() {
                    self.large_items[id as usize] = Some(val_copy);
                    id
                } else {
                    let id = u32::try_from(self.large_items.len()).expect("large_items overflow");
                    self.large_items.push(Some(val_copy));
                    id
                };
                return Ok((large_seg_id(), idx, val_len as u32));
            }
            let seg_idx = self.ensure_head(stride, false, spare)?;
            let src = &self.large_items[src_off as usize].as_deref().unwrap()[klen..];
            let dst = self.segments[seg_idx as usize].as_mut().unwrap();
            let dst_off = dst.write_off as usize;
            write_rec_header(&mut dst.seg, dst_off, owner, 0, val_len as u32);
            dst.seg[dst_off + REC_HEADER_BYTES..dst_off + REC_HEADER_BYTES + val_len]
                .copy_from_slice(src);
            dst.write_off += stride as u32;
            dst.live_bytes += stride as u32;
            self.total_live_bytes += stride;
            self.total_used_bytes += stride;
            self.old_payload_bytes += stride;
            return Ok((
                NonZeroU32::new(seg_idx + 1).unwrap(),
                dst_off as u32,
                val_len as u32,
            ));
        }

        let src_seg_idx = (src_seg_id.get() - 1) as usize;
        let val_len = read_u32_le(
            &self.segments[src_seg_idx].as_ref().unwrap().seg,
            src_off as usize + 8,
        ) as usize;
        let src_vstart = src_off as usize + REC_HEADER_BYTES + klen;
        let stride = align4(REC_HEADER_BYTES + val_len);
        debug_assert!(stride <= MAX_SEGMENT_RECORD_BYTES);

        let dst_seg_idx = self.ensure_head(stride, false, spare)? as usize;
        let dst_off = self.segments[dst_seg_idx].as_ref().unwrap().write_off as usize;
        if src_seg_idx == dst_seg_idx {
            let s = self.segments[dst_seg_idx].as_mut().unwrap();
            write_rec_header(&mut s.seg, dst_off, owner, 0, val_len as u32);
            s.seg
                .copy_within(src_vstart..src_vstart + val_len, dst_off + REC_HEADER_BYTES);
            s.write_off += stride as u32;
            s.live_bytes += stride as u32;
        } else if src_seg_idx < dst_seg_idx {
            let (left, right) = self.segments.split_at_mut(dst_seg_idx);
            let src_s = left[src_seg_idx].as_ref().unwrap();
            let dst_s = right[0].as_mut().unwrap();
            write_rec_header(&mut dst_s.seg, dst_off, owner, 0, val_len as u32);
            dst_s.seg[dst_off + REC_HEADER_BYTES..dst_off + REC_HEADER_BYTES + val_len]
                .copy_from_slice(&src_s.seg[src_vstart..src_vstart + val_len]);
            dst_s.write_off += stride as u32;
            dst_s.live_bytes += stride as u32;
        } else {
            let (left, right) = self.segments.split_at_mut(src_seg_idx);
            let dst_s = left[dst_seg_idx].as_mut().unwrap();
            let src_s = right[0].as_ref().unwrap();
            write_rec_header(&mut dst_s.seg, dst_off, owner, 0, val_len as u32);
            dst_s.seg[dst_off + REC_HEADER_BYTES..dst_off + REC_HEADER_BYTES + val_len]
                .copy_from_slice(&src_s.seg[src_vstart..src_vstart + val_len]);
            dst_s.write_off += stride as u32;
            dst_s.live_bytes += stride as u32;
        }
        self.total_live_bytes += stride;
        self.total_used_bytes += stride;
        self.old_payload_bytes += stride;
        Ok((
            NonZeroU32::new((dst_seg_idx as u32) + 1).unwrap(),
            dst_off as u32,
            val_len as u32,
        ))
    }

    /// Overwrite an existing same-length `OldValue::Arena` slot in place from an Entry's value.
    fn overwrite_old_in_place_from_existing(
        &mut self,
        dst_seg_id: NonZeroU32,
        dst_off: u32,
        src_seg_id: NonZeroU32,
        src_off: u32,
        src_key_len: u16,
        len: usize,
    ) -> bool {
        if dst_seg_id.get() == LARGE_SEG_ID || src_seg_id.get() == LARGE_SEG_ID {
            return false;
        }
        let src_seg_idx = (src_seg_id.get() - 1) as usize;
        let dst_seg_idx = (dst_seg_id.get() - 1) as usize;
        let src_vstart = src_off as usize + REC_HEADER_BYTES + usize::from(src_key_len);
        let dst_vstart = dst_off as usize + REC_HEADER_BYTES;
        if src_seg_idx == dst_seg_idx {
            let s = &mut self.segments[dst_seg_idx].as_mut().unwrap().seg;
            s.copy_within(src_vstart..src_vstart + len, dst_vstart);
        } else if src_seg_idx < dst_seg_idx {
            let (left, right) = self.segments.split_at_mut(dst_seg_idx);
            let src_s = &left[src_seg_idx].as_ref().unwrap().seg;
            let dst_s = &mut right[0].as_mut().unwrap().seg;
            dst_s[dst_vstart..dst_vstart + len]
                .copy_from_slice(&src_s[src_vstart..src_vstart + len]);
        } else {
            let (left, right) = self.segments.split_at_mut(src_seg_idx);
            let dst_s = &mut left[dst_seg_idx].as_mut().unwrap().seg;
            let src_s = &right[0].as_ref().unwrap().seg;
            dst_s[dst_vstart..dst_vstart + len]
                .copy_from_slice(&src_s[src_vstart..src_vstart + len]);
        }
        true
    }

    #[inline]
    fn free_old_record(&mut self, seg_id: NonZeroU32, off: u32, len: u32) {
        let bytes = if seg_id.get() == LARGE_SEG_ID {
            len as usize
        } else {
            align4(REC_HEADER_BYTES + len as usize)
        };
        self.old_payload_bytes -= bytes;
        self.free_record(seg_id, off);
    }

    #[inline]
    fn free_record(&mut self, seg_id: NonZeroU32, off: u32) {
        if seg_id.get() == LARGE_SEG_ID {
            let old = self.large_items[off as usize].take();
            debug_assert!(old.is_some(), "double free of large_items slot {off}");
            if let Some(b) = old {
                self.large_items_bytes -= b.len();
            }
            self.free_large_ids.push(off);
            return;
        }
        let seg_idx = seg_id.get() - 1;
        let o = off as usize;
        let (stride, became_empty) = {
            let s = self.segments[seg_idx as usize].as_mut().unwrap();
            debug_assert_ne!(read_u32_le(&s.seg, o), OWNER_DEAD);
            let klen = read_u16_le(&s.seg, o + 4) as usize;
            let vlen = read_u32_le(&s.seg, o + 8) as usize;
            let stride = align4(REC_HEADER_BYTES + klen + vlen);
            write_u32_le(&mut s.seg, o, OWNER_DEAD);
            s.live_bytes -= stride as u32;
            (stride, s.live_bytes == 0)
        };
        self.total_live_bytes -= stride;

        if became_empty {
            if self.fresh_head == Some(seg_idx) {
                // Active fresh head is completely empty: rewind write_off to 0 for instant reuse.
                let s = self.segments[seg_idx as usize].as_mut().unwrap();
                self.total_used_bytes -= s.write_off as usize;
                s.write_off = 0;
            } else if self.survivor_head == Some(seg_idx) {
                // Drop empty survivor head immediately so idle survivor segments never stay pinned.
                self.survivor_head = None;
                self.drop_segment(seg_idx);
            } else {
                self.drop_segment(seg_idx);
            }
        }
    }

    fn drop_segment(&mut self, seg_idx: u32) {
        if let Some(s) = self.segments[seg_idx as usize].take() {
            debug_assert_eq!(s.live_bytes, 0);
            self.total_used_bytes -= s.write_off as usize;
            self.seg_count -= 1;
            self.free_seg_ids.push(seg_idx);
            // `s.seg` drops here, returning the 64 KiB segment to `SegmentPool`.
        }
    }

    fn take_victim_segment(&mut self, seg_idx: u32) -> ShardSegment {
        debug_assert_ne!(self.fresh_head, Some(seg_idx));
        debug_assert_ne!(self.survivor_head, Some(seg_idx));
        let s = self.segments[seg_idx as usize].take().unwrap();
        self.total_used_bytes -= s.write_off as usize;
        self.total_live_bytes -= s.live_bytes as usize;
        self.seg_count -= 1;
        self.free_seg_ids.push(seg_idx);
        s
    }

    #[inline]
    fn score_closed_segment(&self, idx: u32, s: &ShardSegment, max_live_pct: u64) -> Option<u64> {
        if self.fresh_head == Some(idx) || self.survivor_head == Some(idx) || s.write_off == 0 {
            return None;
        }
        if (s.live_bytes as u64) * 100 >= (s.write_off as u64) * max_live_pct {
            return None;
        }
        let dead = (s.write_off - s.live_bytes) as u64;
        let age = self.seq.saturating_sub(s.created_seq).max(1);
        let age_weight = if s.is_survivor {
            age
        } else {
            age.saturating_mul(2)
        };
        let score =
            dead.saturating_mul(age_weight).saturating_mul(1024) / (s.live_bytes as u64 + 4096);
        (score > 0).then_some(score)
    }

    /// Pick the highest cost-benefit closed segment under the per-segment live threshold
    /// (no shard-wide gate, so dense cold survivors never block cleaning dead fresh segments).
    fn pick_victim_segment(&self, background: bool) -> Option<u32> {
        let active_heads =
            usize::from(self.fresh_head.is_some()) + usize::from(self.survivor_head.is_some());
        if self.seg_count <= active_heads {
            return None;
        }
        // Every closed segment has `write_off >= SEGMENT_BYTES / 2` (both `ensure_head` rollovers
        // and `maybe_close_sparse_heads` enforce this), so qualifying `< max_live_pct` requires
        // strictly more than `(SEGMENT_BYTES / 2) * (100 - max_live_pct) / 100` dead bytes in
        // that segment alone. Short-circuit in O(1) during dense bulk loads to avoid O(S^2) scans.
        let max_live_pct: u64 = if background { 65 } else { 50 };
        let min_dead_bytes = (SEGMENT_BYTES / 2) * (100 - max_live_pct as usize) / 100;
        if self.total_used_bytes.saturating_sub(self.total_live_bytes) <= min_dead_bytes {
            return None;
        }

        let mut best_idx: Option<u32> = None;
        let mut best_score = 0u64;
        for (i, slot) in self.segments.iter().enumerate() {
            let Some(s) = slot.as_ref() else {
                continue;
            };
            let idx = i as u32;
            if let Some(score) = self.score_closed_segment(idx, s, max_live_pct)
                && score > best_score
            {
                best_score = score;
                best_idx = Some(idx);
            }
        }
        best_idx
    }

    /// Collect eligible closed victim segments in one O(N) pass, selecting and sorting
    /// at most `max_victims` highest-scoring victims descending by score.
    ///
    /// Returns `(top_victims, has_more)` where `has_more` is `true` if strictly more than
    /// `max_victims` closed segments were eligible.
    fn collect_victim_segments(
        &self,
        background: bool,
        max_victims: usize,
    ) -> (Vec<(u64, u32)>, bool) {
        let active_heads =
            usize::from(self.fresh_head.is_some()) + usize::from(self.survivor_head.is_some());
        if self.seg_count <= active_heads || max_victims == 0 {
            return (Vec::new(), false);
        }
        let max_live_pct: u64 = if background { 65 } else { 50 };
        let min_dead_bytes = (SEGMENT_BYTES / 2) * (100 - max_live_pct as usize) / 100;
        if self.total_used_bytes.saturating_sub(self.total_live_bytes) <= min_dead_bytes {
            return (Vec::new(), false);
        }

        let mut victims = Vec::new();
        for (i, slot) in self.segments.iter().enumerate() {
            let Some(s) = slot.as_ref() else {
                continue;
            };
            let idx = i as u32;
            if let Some(score) = self.score_closed_segment(idx, s, max_live_pct) {
                victims.push((score, idx));
            }
        }
        let cmp = |a: &(u64, u32), b: &(u64, u32)| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1));
        let has_more = victims.len() > max_victims;
        if has_more {
            victims.select_nth_unstable_by(max_victims, cmp);
            victims.truncate(max_victims);
        }
        victims.sort_unstable_by(cmp);
        (victims, has_more)
    }

    /// Drop empty active heads and close sparse half-written active heads during background GC
    /// so the cleaner can rescue their survivors and return the segments.
    fn maybe_close_sparse_heads(&mut self) {
        if let Some(idx) = self.fresh_head {
            let (live, woff) = {
                let s = self.segments[idx as usize].as_ref().unwrap();
                (s.live_bytes, s.write_off)
            };
            if live == 0 {
                self.fresh_head = None;
                self.drop_segment(idx);
            } else if woff >= (SEGMENT_BYTES / 2) as u32 && live.saturating_mul(4) < woff {
                self.fresh_head = None;
            }
        }
        if let Some(idx) = self.survivor_head {
            let (live, woff) = {
                let s = self.segments[idx as usize].as_ref().unwrap();
                (s.live_bytes, s.write_off)
            };
            if live == 0 {
                self.survivor_head = None;
                self.drop_segment(idx);
            } else if woff >= (SEGMENT_BYTES / 2) as u32 && live.saturating_mul(4) < woff {
                self.survivor_head = None;
            }
        }
    }

    /// Release all empty segments and shrink metadata vectors when no live bytes remain.
    fn release_if_empty(&mut self) {
        debug_assert_eq!(self.total_live_bytes, 0);
        debug_assert_eq!(self.large_items_bytes, 0);
        debug_assert_eq!(self.old_payload_bytes, 0);
        if let Some(idx) = self.fresh_head.take() {
            self.drop_segment(idx);
        }
        if let Some(idx) = self.survivor_head.take() {
            self.drop_segment(idx);
        }
        debug_assert_eq!(self.seg_count, 0);
        self.segments.clear();
        self.segments.shrink_to(0);
        self.free_seg_ids.clear();
        self.free_seg_ids.shrink_to(0);
        self.large_items.clear();
        self.large_items.shrink_to(0);
        self.free_large_ids.clear();
        self.free_large_ids.shrink_to(0);
    }
}

enum OldValue {
    /// Historical removal tombstone (or empty pooled slot).
    Tombstone,
    /// Small historical value stored inline (zero arena/heap allocation).
    Inline {
        len: u8,
        buf: [u8; INLINE_OLD_VAL_BYTES],
    },
    /// Medium/large historical value stored in `ShardArena` (or `large_items` if `LARGE_SEG_ID`).
    Arena {
        seg_id: NonZeroU32,
        off: u32,
        len: u32,
    },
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
    /// Index into `ShardTable::old_versions` for the strictly descending-LSN chain
    /// (`prev.lsn < self.lsn`), or `NO_OLD_VERSION` if none.
    prev: u32,
    /// 1-based segment index in `ShardArena::segments` (or `LARGE_SEG_ID`).
    seg_id: NonZeroU32,
    /// Byte offset inside the segment (or index into `ShardArena::large_items`).
    off: u32,
    key_len: u16,
    tag: u8,
    /// Bitflags (`ENTRY_FLAG_REMOVED`, `ENTRY_FLAG_IN_DIRTY_LIST`).
    flags: u8,
}

impl Entry {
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
    /// Latest live key count including uncommitted writes (`!entry.is_removed()`).
    live_len: usize,
    /// Count of retained `OldVersion` nodes + retained `removed` tombstone heads in this shard.
    retained_count: usize,
    shard_shift: u32,
    /// Key hashes with pending MVCC history or tombstones (deduplicated via `ENTRY_FLAG_IN_DIRTY_LIST`).
    dirty_hashes: Vec<u64>,
    /// Conservative lower bound on head LSNs queued in `dirty_hashes` (`u64::MAX` if empty).
    oldest_dirty_lsn: u64,
    /// Per-shard contiguous slab of `OldVersion` nodes indexed by `Entry::prev` / `OldVersion::prev`.
    old_versions: Vec<OldVersion>,
    /// Freelist of recycled indices into `old_versions`.
    free_old: Vec<u32>,
    /// Per-shard 64 KiB segmented payload arena (live entries + >32B historical values).
    arena: ShardArena,
}

impl ShardTable {
    fn with_capacity(target_items: usize, shard_shift: u32, pool: Arc<SegmentPool>) -> Self {
        let min_slots = target_items
            .checked_mul(8)
            .and_then(|n| (n / 7).checked_add(1))
            .expect("shard table capacity overflow");
        let cap = min_slots
            .max(MIN_SHARD_CAP)
            .checked_next_power_of_two()
            .expect("shard table power-of-two capacity overflow");
        assert!(cap < (OWNER_OLD_BIT as usize), "shard slot index overflow");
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
            arena: ShardArena::new(pool),
        }
    }

    #[inline(always)]
    fn entry_key<'a>(&'a self, e: &Entry) -> &'a [u8] {
        self.arena.get_key_slice(e.seg_id, e.off, e.key_len)
    }

    #[inline(always)]
    fn latest_tagged<'a>(&'a self, e: &Entry) -> Option<(u8, &'a [u8])> {
        if e.is_removed() {
            None
        } else {
            Some((e.tag, self.arena.get_val_slice(e.seg_id, e.off, e.key_len)))
        }
    }

    /// Return `(tag, value_slice)` for the newest version with `version.lsn < view_lsn`,
    /// or `None` if absent or removed at `view_lsn`.
    #[inline]
    fn version_at<'a>(&'a self, e: &Entry, view_lsn: u64) -> Option<(u8, &'a [u8])> {
        if e.lsn < view_lsn {
            return if e.is_removed() {
                None
            } else {
                Some((e.tag, self.arena.get_val_slice(e.seg_id, e.off, e.key_len)))
            };
        }
        let mut cur = e.prev;
        let mut parent_lsn = e.lsn;
        while cur != NO_OLD_VERSION {
            let node = &self.old_versions[cur as usize];
            debug_assert!(node.lsn < parent_lsn);
            if node.lsn < view_lsn {
                return match &node.value {
                    OldValue::Tombstone => None,
                    OldValue::Inline { len, buf } => Some((node.tag, &buf[..usize::from(*len)])),
                    OldValue::Arena { seg_id, off, len } => {
                        Some((node.tag, self.arena.get_old_slice(*seg_id, *off, *len)))
                    }
                };
            }
            parent_lsn = node.lsn;
            cur = node.prev;
        }
        None
    }

    #[inline]
    fn debug_assert_counts(&self) {
        debug_assert!(self.free_old.len() <= self.old_versions.len());
        debug_assert!(self.live_len <= self.occupied);
        debug_assert!(self.occupied <= self.used);
        debug_assert!(self.used <= self.ctrl.len());
        debug_assert_eq!(
            self.retained_count,
            (self.old_versions.len() - self.free_old.len()) + (self.occupied - self.live_len)
        );
        debug_assert!(self.arena.total_live_bytes <= self.arena.total_used_bytes);
        debug_assert!(
            self.arena.old_payload_bytes
                <= self
                    .arena
                    .total_live_bytes
                    .saturating_add(self.arena.large_items_bytes)
        );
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

    #[inline]
    fn alloc_old_version(&mut self, lsn: u64, tag: u8, prev: u32) -> u32 {
        debug_assert_ne!(lsn, OLD_SLOT_FREE_LSN);
        if let Some(slot_idx) = self.free_old.pop() {
            let node = &mut self.old_versions[slot_idx as usize];
            debug_assert_eq!(node.lsn, OLD_SLOT_FREE_LSN);
            debug_assert!(matches!(node.value, OldValue::Tombstone));
            node.lsn = lsn;
            node.tag = tag;
            node.prev = prev;
            slot_idx
        } else {
            let idx = self.old_versions.len();
            assert!(
                idx < (OWNER_OLD_BIT - 1) as usize,
                "old_versions slab overflow"
            );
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
            &mut self.arena,
            slot_idx,
        );
    }

    /// Snapshot an entry's current value into `self.old_versions[old_idx].value` (either inline
    /// for `<= 32B` or in `self.arena` for `> 32B`), freeing any replaced arena buffer on `old_idx`.
    fn store_entry_val_into_old_version(
        &mut self,
        old_idx: u32,
        src_seg_id: NonZeroU32,
        src_off: u32,
        src_key_len: u16,
        spare: &mut Option<Segment>,
    ) -> Result<()> {
        let val_len = self.arena.get_val_len(src_seg_id, src_off, src_key_len);
        if val_len <= INLINE_OLD_VAL_BYTES {
            let old_val = std::mem::replace(
                &mut self.old_versions[old_idx as usize].value,
                OldValue::Tombstone,
            );
            if let OldValue::Arena { seg_id, off, len } = old_val {
                self.arena.free_old_record(seg_id, off, len);
            }
            let mut buf = [0u8; INLINE_OLD_VAL_BYTES];
            let src = self.arena.get_val_slice(src_seg_id, src_off, src_key_len);
            buf[..val_len].copy_from_slice(src);
            self.old_versions[old_idx as usize].value = OldValue::Inline {
                len: val_len as u8,
                buf,
            };
            return Ok(());
        }

        // Fast path: reuse existing same-length Arena OldValue in place.
        if let OldValue::Arena { seg_id, off, len } = self.old_versions[old_idx as usize].value
            && len as usize == val_len
            && self.arena.overwrite_old_in_place_from_existing(
                seg_id,
                off,
                src_seg_id,
                src_off,
                src_key_len,
                val_len,
            )
        {
            return Ok(());
        }

        let prev_val = std::mem::replace(
            &mut self.old_versions[old_idx as usize].value,
            OldValue::Tombstone,
        );
        if let OldValue::Arena { seg_id, off, len } = prev_val {
            self.arena.free_old_record(seg_id, off, len);
        }
        let (new_seg_id, new_off, new_len) = self.arena.alloc_old_from_existing(
            OWNER_OLD_BIT | old_idx,
            src_seg_id,
            src_off,
            src_key_len,
            spare,
        )?;
        self.old_versions[old_idx as usize].value = OldValue::Arena {
            seg_id: new_seg_id,
            off: new_off,
            len: new_len,
        };
        Ok(())
    }

    /// Clean up to `max_victims` fragmented closed segments under the shard write lock,
    /// copying surviving records into `survivor_head` and returning empty segments to `SegmentPool`.
    fn clean_fragmented_segments(&mut self, max_victims: usize, background: bool) -> CleanOutcome {
        if max_victims == 0 {
            return CleanOutcome::Complete;
        }
        if max_victims == 1 {
            if let Some(victim_idx) = self.arena.pick_victim_segment(background) {
                return if self.clean_one_victim(victim_idx) {
                    CleanOutcome::Complete
                } else {
                    CleanOutcome::Oom
                };
            }
            return CleanOutcome::Complete;
        }
        // Single O(N) scan + O(N) partial selection avoids O(N^2) rescanning and O(N log N)
        // full sorting on heavily skewed shards.
        // Only a pre-existing `survivor_head` with prior dead bytes can roll over into a newly
        // eligible closed segment during the sweep; newly created survivor heads are 100% live.
        let initial_survivor_head = self.arena.survivor_head;
        let max_live_pct: u64 = if background { 65 } else { 50 };
        let (victims, has_more) = self.arena.collect_victim_segments(background, max_victims);
        let mut cleaned = 0usize;
        for (_, victim_idx) in victims {
            if self.arena.segments[victim_idx as usize].is_some()
                && self.arena.fresh_head != Some(victim_idx)
                && self.arena.survivor_head != Some(victim_idx)
            {
                if !self.clean_one_victim(victim_idx) {
                    return CleanOutcome::Oom;
                }
                cleaned += 1;
            }
        }
        if has_more {
            return CleanOutcome::BudgetExhausted;
        }
        if let Some(old_surv) = initial_survivor_head
            && self.arena.survivor_head != Some(old_surv)
            && self.arena.fresh_head != Some(old_surv)
            && let Some(s) = self.arena.segments[old_surv as usize].as_ref()
            && self
                .arena
                .score_closed_segment(old_surv, s, max_live_pct)
                .is_some()
        {
            if cleaned >= max_victims {
                return CleanOutcome::BudgetExhausted;
            }
            if !self.clean_one_victim(old_surv) {
                return CleanOutcome::Oom;
            }
        }
        CleanOutcome::Complete
    }

    /// Relocate live records from `victim_idx` into `survivor_head`.
    ///
    /// Returns `false` (leaving `victim_idx` untouched) if reserving a survivor segment fails.
    fn clean_one_victim(&mut self, victim_idx: u32) -> bool {
        let live_bytes = self.arena.segments[victim_idx as usize]
            .as_ref()
            .unwrap()
            .live_bytes as usize;
        let Ok(mut spare) = self.arena.reserve_segment(live_bytes, true) else {
            #[cfg(test)]
            {
                self.arena.oom_skipped_victims += 1;
            }
            return false;
        };

        let victim = self.arena.take_victim_segment(victim_idx);
        let victim_seg_id = victim_idx + 1;
        let limit = victim.write_off as usize;
        let mut off = 0usize;
        let mut copied_bytes = 0u32;

        while off < limit {
            let owner = read_u32_le(&victim.seg, off);
            let klen = read_u16_le(&victim.seg, off + 4) as usize;
            let vlen = read_u32_le(&victim.seg, off + 8) as usize;
            let stride = align4(REC_HEADER_BYTES + klen + vlen);

            if owner != OWNER_DEAD {
                let kstart = off + REC_HEADER_BYTES;
                let vstart = kstart + klen;
                let key_slice = &victim.seg[kstart..vstart];
                let val_slice = &victim.seg[vstart..vstart + vlen];
                let (new_seg_id, new_off) = self
                    .arena
                    .alloc_record(owner, key_slice, val_slice, true, &mut spare)
                    .expect("reserved survivor segment must cover victim.live_bytes");

                if (owner & OWNER_OLD_BIT) == 0 {
                    let e = self.slots[owner as usize].as_mut().unwrap();
                    debug_assert_eq!(e.seg_id.get(), victim_seg_id);
                    debug_assert_eq!(e.off, off as u32);
                    e.seg_id = new_seg_id;
                    e.off = new_off;
                } else {
                    let old_idx = (owner & !OWNER_OLD_BIT) as usize;
                    let node = &mut self.old_versions[old_idx];
                    debug_assert!(matches!(
                        node.value,
                        OldValue::Arena { seg_id, off: o, .. }
                            if seg_id.get() == victim_seg_id && o == off as u32
                    ));
                    node.value = OldValue::Arena {
                        seg_id: new_seg_id,
                        off: new_off,
                        len: vlen as u32,
                    };
                }
                copied_bytes += stride as u32;
                self.arena.relocated_bytes += stride as u64;
            }
            off += stride;
        }
        debug_assert_eq!(copied_bytes, victim.live_bytes);
        true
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
                && self.entry_key(e) == key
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
        assert!(
            new_cap < (OWNER_OLD_BIT as usize),
            "shard slot index overflow"
        );
        let mut new_ctrl = vec![CTRL_EMPTY; new_cap];
        let mut new_slots: Vec<Option<Entry>> = (0..new_cap).map(|_| None).collect();
        let mask = new_cap - 1;

        for entry in self.slots.drain(..).flatten() {
            let h2 = h2_tag(entry.hash);
            let mut idx = ((entry.hash >> self.shard_shift) as usize) & mask;
            while new_ctrl[idx] != CTRL_EMPTY {
                idx = (idx + 1) & mask;
            }
            // Keep segment record back-pointers in sync with the new slot index.
            self.arena.set_owner(entry.seg_id, entry.off, idx as u32);
            new_ctrl[idx] = h2;
            new_slots[idx] = Some(entry);
        }

        self.ctrl = new_ctrl;
        self.slots = new_slots;
        self.used = self.occupied;
        self.debug_assert_counts();
    }

    /// Update an entry's payload in place (when `!was_removed` and value length matches) or
    /// allocate a new segment record and free the old one.
    #[inline]
    fn set_entry_value(
        &mut self,
        slot_idx: usize,
        key: &[u8],
        val: &[u8],
        spare: &mut Option<Segment>,
    ) -> Result<()> {
        let (old_seg_id, old_off, key_len, was_removed) = {
            let e = self.slots[slot_idx].as_ref().unwrap();
            (e.seg_id, e.off, e.key_len, e.is_removed())
        };
        if !was_removed
            && self
                .arena
                .overwrite_in_place(old_seg_id, old_off, key_len, val)
        {
            return Ok(());
        }
        let (new_seg_id, new_off) =
            self.arena
                .alloc_record(slot_idx as u32, key, val, false, spare)?;
        self.arena.free_record(old_seg_id, old_off);
        let e = self.slots[slot_idx].as_mut().unwrap();
        e.seg_id = new_seg_id;
        e.off = new_off;
        e.set_removed(false);
        Ok(())
    }

    /// Replace an entry's payload with a key-only tombstone record.
    #[inline]
    fn strip_entry_to_tombstone(
        &mut self,
        slot_idx: usize,
        key: &[u8],
        spare: &mut Option<Segment>,
    ) -> Result<()> {
        let (old_seg_id, old_off, key_len) = {
            let e = self.slots[slot_idx].as_ref().unwrap();
            (e.seg_id, e.off, e.key_len)
        };
        if self.arena.get_val_len(old_seg_id, old_off, key_len) > 0 {
            let (new_seg_id, new_off) =
                self.arena
                    .alloc_record(slot_idx as u32, key, &[], false, spare)?;
            self.arena.free_record(old_seg_id, old_off);
            let e = self.slots[slot_idx].as_mut().unwrap();
            e.seg_id = new_seg_id;
            e.off = new_off;
        }
        let e = self.slots[slot_idx].as_mut().unwrap();
        e.tag = 0;
        e.set_removed(true);
        Ok(())
    }

    // Without dirty history, GC needs an explicit signal to release an empty
    // shard's head or compact segments fragmented within the active epoch.
    fn same_epoch_needs_bg_clean(&self) -> bool {
        self.dirty_hashes.is_empty() && self.arena.seg_count > usize::from(self.live_len > 0)
    }

    /// Insert or update a key at `write_lsn`.
    ///
    /// Returns `Ok(true)` when the caller must mark this shard dirty for GC.
    /// On `Err(Error::NoMemory)`, leaves the shard table's logical state unmodified.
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
    ) -> Result<bool> {
        assert!(key.len() <= u16::MAX as usize, "key_len exceeds u16::MAX");
        self.maybe_rehash();

        let mask = self.ctrl.len() - 1;
        let h2 = h2_tag(hash);
        let mut idx = self.start_idx(hash);
        let mut first_tombstone: Option<usize> = None;

        loop {
            let c = self.ctrl[idx];
            if c == CTRL_EMPTY {
                let target = first_tombstone.unwrap_or(idx);
                let mut spare = None;
                let (seg_id, off) =
                    self.arena
                        .alloc_record(target as u32, key, val, false, &mut spare)?;
                if first_tombstone.is_none() {
                    self.used += 1;
                }
                self.ctrl[target] = h2;
                self.slots[target] = Some(Entry {
                    hash,
                    lsn: write_lsn,
                    prev: NO_OLD_VERSION,
                    seg_id,
                    off,
                    key_len: key.len() as u16,
                    tag,
                    flags: 0,
                });
                self.occupied += 1;
                self.live_len += 1;
                if self.arena.take_clean_hint() {
                    let _ = self.clean_fragmented_segments(1, false);
                }
                self.debug_assert_counts();
                return Ok(false);
            }
            if c == CTRL_TOMBSTONE {
                if first_tombstone.is_none() {
                    first_tombstone = Some(idx);
                }
            } else if c == h2
                && let Some(ref e) = self.slots[idx]
                && e.hash == hash
                && self.entry_key(e) == key
            {
                let (was_removed, old_lsn, old_tag, old_prev, old_seg_id, old_off, old_key_len) = (
                    e.is_removed(),
                    e.lsn,
                    e.tag,
                    e.prev,
                    e.seg_id,
                    e.off,
                    e.key_len,
                );
                let old_val_len = if was_removed {
                    0
                } else {
                    self.arena.get_val_len(old_seg_id, old_off, old_key_len)
                };
                let new_rec_stride = align4(REC_HEADER_BYTES + key.len() + val.len());
                let replaces_record = was_removed || old_val_len != val.len();
                let new_stride = if replaces_record && new_rec_stride <= MAX_SEGMENT_RECORD_BYTES {
                    new_rec_stride
                } else {
                    0
                };

                // Recovery or same-epoch overwrite: mutate head in place without pushing history.
                if recovery_mode || old_lsn == write_lsn {
                    let mut spare = self.arena.reserve_segment(new_stride, false)?;
                    self.set_entry_value(idx, key, val, &mut spare)?;
                    if was_removed {
                        self.live_len += 1;
                        self.retained_count -= 1;
                    }
                    let e = self.slots[idx].as_mut().unwrap();
                    e.lsn = write_lsn;
                    e.tag = tag;
                    if self.arena.take_clean_hint() {
                        let _ = self.clean_fragmented_segments(1, false);
                    }
                    self.debug_assert_counts();
                    return Ok(!recovery_mode
                        && replaces_record
                        && self.same_epoch_needs_bg_clean());
                }

                // Cross-epoch overwrite (`e.lsn < write_lsn`): preserve previous committed head in `prev`.
                debug_assert!(old_lsn < write_lsn);
                // With strict `old_lsn < fast_gc_safe_lsn`, every active and future reader has
                // `view_lsn > old_lsn` and stops at `old_lsn`, so `old_prev` and its tail are dead.
                let can_reuse_prev = old_lsn < fast_gc_safe_lsn && old_prev != NO_OLD_VERSION;
                let old_stride = if !was_removed && old_val_len > INLINE_OLD_VAL_BYTES {
                    let s = align4(REC_HEADER_BYTES + old_val_len);
                    let reuse_old_in_place = can_reuse_prev
                        && old_seg_id.get() != LARGE_SEG_ID
                        && matches!(
                            self.old_versions[old_prev as usize].value,
                            OldValue::Arena { seg_id, len, .. }
                                if seg_id.get() != LARGE_SEG_ID && len as usize == old_val_len
                        );
                    if !reuse_old_in_place && s <= MAX_SEGMENT_RECORD_BYTES {
                        s
                    } else {
                        0
                    }
                } else {
                    0
                };

                // Reserve any needed segment headroom BEFORE mutating `live_len`, `old_versions`,
                // or `slots[idx]` so OOM leaves the shard completely intact.
                let mut spare = self.arena.reserve_segment(old_stride + new_stride, false)?;

                if was_removed {
                    self.live_len += 1;
                    self.retained_count -= 1;
                }

                if can_reuse_prev {
                    let mut cur = self.old_versions[old_prev as usize].prev;
                    self.old_versions[old_prev as usize].prev = NO_OLD_VERSION;
                    while cur != NO_OLD_VERSION {
                        let next = self.old_versions[cur as usize].prev;
                        self.retained_count -= 1;
                        self.recycle_old_version(cur);
                        cur = next;
                    }

                    let dead_prev = &mut self.old_versions[old_prev as usize];
                    dead_prev.lsn = old_lsn;
                    dead_prev.tag = if was_removed { 0 } else { old_tag };
                    if was_removed {
                        let prev_val = std::mem::replace(&mut dead_prev.value, OldValue::Tombstone);
                        if let OldValue::Arena { seg_id, off, len } = prev_val {
                            self.arena.free_old_record(seg_id, off, len);
                        }
                    } else {
                        self.store_entry_val_into_old_version(
                            old_prev,
                            old_seg_id,
                            old_off,
                            old_key_len,
                            &mut spare,
                        )
                        .expect("reserved segment must cover old value record");
                    }
                    self.set_entry_value(idx, key, val, &mut spare)
                        .expect("reserved segment must cover updated head record");
                    let e = self.slots[idx].as_mut().unwrap();
                    e.lsn = write_lsn;
                    e.tag = tag;
                } else {
                    let eff_tag = if was_removed { 0 } else { old_tag };
                    let new_prev_idx = self.alloc_old_version(old_lsn, eff_tag, old_prev);
                    if !was_removed {
                        self.store_entry_val_into_old_version(
                            new_prev_idx,
                            old_seg_id,
                            old_off,
                            old_key_len,
                            &mut spare,
                        )
                        .expect("reserved segment must cover old value record");
                    }
                    self.set_entry_value(idx, key, val, &mut spare)
                        .expect("reserved segment must cover updated head record");
                    let e = self.slots[idx].as_mut().unwrap();
                    e.prev = new_prev_idx;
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
                if self.arena.take_clean_hint() {
                    let _ = self.clean_fragmented_segments(1, false);
                }
                self.debug_assert_counts();
                return Ok(was_empty && !self.dirty_hashes.is_empty());
            }
            idx = (idx + 1) & mask;
        }
    }

    /// Remove a key at `write_lsn`.
    ///
    /// Returns `Ok(true)` when the caller must mark this shard dirty for GC.
    /// On `Err(Error::NoMemory)`, leaves the shard table's logical state unmodified.
    fn remove(
        &mut self,
        hash: u64,
        key: &[u8],
        write_lsn: u64,
        recovery_mode: bool,
    ) -> Result<bool> {
        let Some(idx) = self.find_slot(hash, key) else {
            return Ok(false);
        };

        if recovery_mode {
            if let Some(old) = self.slots[idx].take() {
                self.arena.free_record(old.seg_id, old.off);
                self.ctrl[idx] = CTRL_TOMBSTONE;
                self.occupied -= 1;
                if !old.is_removed() {
                    self.live_len -= 1;
                }
            }
            return Ok(false);
        }

        let (old_lsn, old_tag, old_prev, old_seg_id, old_off, old_key_len, erase_immediately) = {
            let e = self.slots[idx].as_ref().unwrap();
            if e.is_removed() {
                return Ok(false);
            }
            // Inserted in this uncommitted epoch with no history: invisible to all committed readers.
            let erase_immediately = e.lsn == write_lsn && e.prev == NO_OLD_VERSION;
            (
                e.lsn,
                e.tag,
                e.prev,
                e.seg_id,
                e.off,
                e.key_len,
                erase_immediately,
            )
        };

        if erase_immediately {
            let old = self.slots[idx].take().unwrap();
            self.arena.free_record(old.seg_id, old.off);
            self.ctrl[idx] = CTRL_TOMBSTONE;
            self.occupied -= 1;
            self.live_len -= 1;
            self.debug_assert_counts();
            return Ok(self.same_epoch_needs_bg_clean());
        }

        let same_epoch = old_lsn == write_lsn;
        let old_val_len = self.arena.get_val_len(old_seg_id, old_off, old_key_len);
        let tomb_rec_stride = align4(REC_HEADER_BYTES + key.len());
        let tomb_stride = if old_val_len > 0 && tomb_rec_stride <= MAX_SEGMENT_RECORD_BYTES {
            tomb_rec_stride
        } else {
            0
        };
        let old_stride = if !same_epoch && old_val_len > INLINE_OLD_VAL_BYTES {
            let s = align4(REC_HEADER_BYTES + old_val_len);
            if s <= MAX_SEGMENT_RECORD_BYTES { s } else { 0 }
        } else {
            0
        };

        let mut spare = self
            .arena
            .reserve_segment(old_stride + tomb_stride, false)?;

        self.live_len -= 1;
        self.retained_count += 1; // head becomes a retained tombstone

        if same_epoch {
            self.strip_entry_to_tombstone(idx, key, &mut spare)
                .expect("reserved segment must cover tombstone record");
        } else {
            debug_assert!(old_lsn < write_lsn);
            let new_prev_idx = self.alloc_old_version(old_lsn, old_tag, old_prev);
            self.store_entry_val_into_old_version(
                new_prev_idx,
                old_seg_id,
                old_off,
                old_key_len,
                &mut spare,
            )
            .expect("reserved segment must cover old value record");
            self.strip_entry_to_tombstone(idx, key, &mut spare)
                .expect("reserved segment must cover tombstone record");
            let e = self.slots[idx].as_mut().unwrap();
            e.prev = new_prev_idx;
            e.lsn = write_lsn;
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
        if self.arena.take_clean_hint() {
            let _ = self.clean_fragmented_segments(1, false);
        }
        self.debug_assert_counts();
        Ok(was_empty && !self.dirty_hashes.is_empty())
    }

    /// Prune dead `OldVersion` nodes and dead committed tombstones for all queued `dirty_hashes`.
    fn prune_dirty(
        &mut self,
        gc_committed: u64,
        active_views: &[u64],
        is_background: bool,
    ) -> PruneResult {
        if self.dirty_hashes.is_empty() {
            if is_background {
                self.arena.maybe_close_sparse_heads();
                let outcome = self.clean_fragmented_segments(BG_CLEAN_MAX_VICTIMS_PER_HOLD, true);
                self.trim_pools_if_idle();
                let more_clean_work = outcome == CleanOutcome::BudgetExhausted;
                let clean_oom = outcome == CleanOutcome::Oom;
                return PruneResult {
                    reclaimed: 0,
                    still_dirty: more_clean_work || clean_oom,
                    more_clean_work,
                    clean_oom,
                };
            }
            return PruneResult::default();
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
                        &mut self.arena,
                    );
                    retained_removed += dropped;
                    self.retained_count -= dropped;

                    if e.is_removed() && e.prev == NO_OLD_VERSION && e.lsn < gc_committed {
                        let old = self.slots[idx].take().unwrap();
                        self.arena.free_record(old.seg_id, old.off);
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
        let mut outcome = CleanOutcome::Complete;
        if is_background {
            self.arena.maybe_close_sparse_heads();
            outcome = self.clean_fragmented_segments(BG_CLEAN_MAX_VICTIMS_PER_HOLD, true);
            self.trim_pools_if_idle();
        }
        let more_clean_work = outcome == CleanOutcome::BudgetExhausted;
        let clean_oom = outcome == CleanOutcome::Oom;
        let still_dirty = !self.dirty_hashes.is_empty() || more_clean_work || clean_oom;
        self.debug_assert_counts();
        PruneResult {
            reclaimed: retained_removed,
            still_dirty,
            more_clean_work,
            clean_oom,
        }
    }

    fn trim_pools_if_idle(&mut self) {
        if self.live_len == 0 && self.dirty_hashes.is_empty() {
            debug_assert_eq!(self.free_old.len(), self.old_versions.len());
            self.old_versions.clear();
            self.old_versions.shrink_to(0);
            self.free_old.clear();
            self.free_old.shrink_to(0);
            self.dirty_hashes.shrink_to(0);
            self.arena.release_if_empty();
            return;
        }

        let warm_cap = self.live_len.clamp(
            MIN_WARM_OLD_VERSIONS_PER_SHARD,
            MAX_WARM_OLD_VERSIONS_PER_SHARD,
        );
        if self.free_old.len() == self.old_versions.len() && self.old_versions.len() > warm_cap {
            self.old_versions.truncate(warm_cap);
            self.old_versions.shrink_to(warm_cap);
            self.free_old.clear();
            self.free_old.extend(0..warm_cap as u32);
            self.free_old.shrink_to(warm_cap);
        } else if self.old_versions.len() > warm_cap {
            // Live `prev` links index `old_versions` directly, so only trailing free slots can pop.
            let orig_len = self.old_versions.len();
            while self.old_versions.len() > warm_cap
                && self
                    .old_versions
                    .last()
                    .is_some_and(|n| n.lsn == OLD_SLOT_FREE_LSN)
            {
                self.old_versions.pop();
            }
            let new_len = self.old_versions.len();
            if new_len < orig_len {
                self.old_versions.shrink_to(new_len);
                self.free_old.retain(|&idx| (idx as usize) < new_len);
                self.free_old.shrink_to(self.free_old.len().max(warm_cap));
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
            .filter_map(|e| {
                self.latest_tagged(e)
                    .map(|(tag, val)| (self.entry_key(e), tag, val))
            })
    }

    fn iter_at(&self, view_lsn: u64) -> impl Iterator<Item = (&[u8], u8, &[u8])> {
        self.slots
            .iter()
            .filter_map(|s| s.as_ref())
            .filter_map(move |e| {
                self.version_at(e, view_lsn)
                    .map(|(tag, val)| (self.entry_key(e), tag, val))
            })
    }
}

#[inline]
fn recycle_old_slot(
    old_versions: &mut [OldVersion],
    free_old: &mut Vec<u32>,
    arena: &mut ShardArena,
    slot_idx: u32,
) {
    let node = &mut old_versions[slot_idx as usize];
    debug_assert_ne!(node.lsn, OLD_SLOT_FREE_LSN);
    node.lsn = OLD_SLOT_FREE_LSN;
    node.prev = NO_OLD_VERSION;
    let prev_val = std::mem::replace(&mut node.value, OldValue::Tombstone);
    if let OldValue::Arena { seg_id, off, len } = prev_val {
        arena.free_old_record(seg_id, off, len);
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
    arena: &mut ShardArena,
) -> usize {
    let mut dropped = 0usize;
    let mut prev_link_idx: Option<u32> = None;
    let mut cur = *head_prev;

    while cur != NO_OLD_VERSION {
        let node_lsn = old_versions[cur as usize].lsn;
        debug_assert!(node_lsn < newer_lsn);
        let next = old_versions[cur as usize].prev;
        // A shadowed version at `node_lsn` is visible to view `v` iff `v in (node_lsn, newer_lsn]`.
        // Unregistered/future readers have `v >= gc_committed`; pinned views are checked directly.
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
            recycle_old_slot(old_versions, free_old, arena, cur);
            dropped += 1;
            cur = next;
        }
    }

    dropped
}

// Pad to 128 bytes to avoid false sharing across 64B/128B cache lines and adjacent prefetchers.
#[repr(align(128))]
struct ShardSlot {
    lock: RwLock<ShardTable>,
    /// Per-shard mirrors updated via plain `Relaxed` stores under `lock.write()`,
    /// eliminating global atomic cache-line bouncing across CPU chiplets.
    live_len: AtomicUsize,
    retained: AtomicUsize,
}

/// Point-in-time memory and arena breakdown returned by [`crate::Database::memory_stats`]
/// and [`crate::ReadOnlyDatabase::memory_stats`].
///
/// On a live [`crate::Database`], shards are read sequentially without a global stop-the-world
/// lock, so totals represent an approximate point-in-time snapshot when writes run concurrently.
///
/// Note on overlapping counters:
/// - `arena_live_bytes <= arena_used_bytes <= arena_checked_out_bytes <= arena_mapped_bytes`
///   (modulo concurrent writes).
/// - `retained_version_bytes` includes per-shard `OldVersion` slabs plus `> 32 B` historical
///   value payloads, which are also included in `arena_live_bytes` or `large_items_bytes`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryStats {
    /// Live aligned record bytes stored inside 64 KiB arena segments (current keys/values
    /// plus `> 32 B` retained MVCC history stored in segments).
    pub arena_live_bytes: u64,
    /// Bump-allocated bytes across active and closed 64 KiB arena segments
    /// (`arena_live_bytes` plus unreclaimed holes awaiting cleaning).
    pub arena_used_bytes: u64,
    /// Total capacity of 64 KiB arena segments currently checked out to shards
    /// (`checked_out_segments * 64 KiB`).
    pub arena_checked_out_bytes: u64,
    /// Total virtual bytes currently `mmap`-mapped by the shared segment pool
    /// (`mapped_chunks * 4 MiB`, including warm and cold free segments).
    pub arena_mapped_bytes: u64,
    /// Heap bytes held by oversized fallback records (`> 32 KiB`) in `large_items`
    /// (current oversized items plus retained oversized MVCC history).
    pub large_items_bytes: u64,
    /// Total open-addressed hash table slot capacity across all shards.
    pub table_capacity: usize,
    /// Heap bytes allocated for hash table slot and control arrays across all shards.
    pub table_bytes: u64,
    /// Bytes retained for historical MVCC versions: per-shard `OldVersion` slabs plus
    /// `> 32 B` historical value payloads held in arena segments or `large_items`.
    ///
    /// Note that non-empty shards keep a warm pool of recycled `OldVersion` slab slots
    /// between writes, so this remains non-zero while keys are live even when
    /// `DbStats::retained_old_versions == 0`; empty shards drop their slabs to 0 after GC.
    pub retained_version_bytes: u64,
    /// Cumulative live record bytes relocated by the foreground and background segment cleaners.
    pub cleaner_bytes_relocated: u64,
}

pub struct ShardedMap {
    hasher: SipHasher24,
    shards: Vec<ShardSlot>,
    dirty_shards: Vec<AtomicU64>,
    pool: Arc<SegmentPool>,
}

impl ShardedMap {
    pub fn new(lock_shards: usize, initial_buckets: usize) -> Result<Self> {
        assert!(lock_shards.is_power_of_two() && lock_shards > 0);
        let hasher = SipHasher24::new_random()?;
        let pool = SegmentPool::new();
        let shard_shift = lock_shards.trailing_zeros();
        let per_shard_items = initial_buckets / lock_shards;

        let mut shards = Vec::with_capacity(lock_shards);
        for _ in 0..lock_shards {
            shards.push(ShardSlot {
                lock: RwLock::new(ShardTable::with_capacity(
                    per_shard_items,
                    shard_shift,
                    Arc::clone(&pool),
                )),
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
            pool,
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
        self.shard_items().sum()
    }

    pub fn shard_items(&self) -> impl ExactSizeIterator<Item = usize> {
        self.shards
            .iter()
            .map(|s| s.live_len.load(Ordering::Relaxed))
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
    // --- Latest (uncommitted-inclusive) reads for Database, ReadOnlyDatabase, and LatestReader ---

    #[inline]
    pub(crate) fn assert_not_in_callback(&self) {
        #[cfg(debug_assertions)]
        reentry_guard::assert_not_in_callback(std::ptr::from_ref(self) as usize);
    }

    #[inline]
    #[cfg(debug_assertions)]
    fn enter_callback(&self) -> reentry_guard::Guard {
        reentry_guard::Guard::enter(std::ptr::from_ref(self) as usize)
    }

    #[inline]
    pub fn get_latest(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.get_latest_tagged(key).map(|(_, v)| v)
    }

    #[inline]
    pub fn get_latest_tagged(&self, key: &[u8]) -> Option<(u8, Vec<u8>)> {
        self.assert_not_in_callback();
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        table
            .get_entry(hash, key)
            .and_then(|e| table.latest_tagged(e).map(|(t, v)| (t, v.to_vec())))
    }

    #[inline]
    pub fn get_latest_into(&self, key: &[u8], out: &mut Vec<u8>) -> bool {
        self.get_latest_tagged_into(key, out).is_some()
    }

    #[inline]
    pub fn get_latest_tagged_into(&self, key: &[u8], out: &mut Vec<u8>) -> Option<u8> {
        self.assert_not_in_callback();
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        if let Some((tag, val)) = table
            .get_entry(hash, key)
            .and_then(|e| table.latest_tagged(e))
        {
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
        self.assert_not_in_callback();
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        table.get_entry(hash, key).and_then(|e| {
            table.latest_tagged(e).map(|(t, v)| {
                #[cfg(debug_assertions)]
                let _cb = self.enter_callback();
                f(t, v)
            })
        })
    }

    #[inline]
    pub fn get_latest_size(&self, key: &[u8]) -> Option<usize> {
        self.get_latest_tagged_with(key, |_, v| v.len())
    }

    pub fn for_each_latest(&self, mut f: impl FnMut(&[u8], &[u8])) {
        self.for_each_latest_tagged(|k, _, v| f(k, v));
    }

    pub fn for_each_latest_tagged(&self, mut f: impl FnMut(&[u8], u8, &[u8])) {
        self.assert_not_in_callback();
        for slot in &self.shards {
            let table = slot.lock.read().unwrap();
            #[cfg(debug_assertions)]
            let _cb = self.enter_callback();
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
        self.assert_not_in_callback();
        let table = self.shards[shard_idx].lock.read().unwrap();
        #[cfg(debug_assertions)]
        let _cb = self.enter_callback();
        for (k, tag, v) in table.iter_latest_tagged() {
            f(k, tag, v);
        }
    }

    // --- Global-mutex-free committed single-key reads for Reader ---
    // Invariant: `tracker.committed_lsn()` must be loaded AFTER acquiring `shards[idx].lock.read()`
    // so GC cannot prune versions visible to `view_lsn` before the read lock is held.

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
        self.assert_not_in_callback();
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        #[cfg(test)]
        crate::sync_point::hit(crate::sync_point::SyncPoint::ReaderAfterShardLockBeforeLsn);
        let view_lsn = tracker.committed_lsn();
        #[cfg(test)]
        crate::sync_point::hit(crate::sync_point::SyncPoint::ReaderAfterLsnBeforeLookup);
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
        self.assert_not_in_callback();
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        #[cfg(test)]
        crate::sync_point::hit(crate::sync_point::SyncPoint::ReaderAfterShardLockBeforeLsn);
        let view_lsn = tracker.committed_lsn();
        #[cfg(test)]
        crate::sync_point::hit(crate::sync_point::SyncPoint::ReaderAfterLsnBeforeLookup);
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
        self.assert_not_in_callback();
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        #[cfg(test)]
        crate::sync_point::hit(crate::sync_point::SyncPoint::ReaderAfterShardLockBeforeLsn);
        let view_lsn = tracker.committed_lsn();
        #[cfg(test)]
        crate::sync_point::hit(crate::sync_point::SyncPoint::ReaderAfterLsnBeforeLookup);
        table.get_entry(hash, key).and_then(|e| {
            table.version_at(e, view_lsn).map(|(t, v)| {
                #[cfg(debug_assertions)]
                let _cb = self.enter_callback();
                f(t, v)
            })
        })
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
        self.assert_not_in_callback();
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
        self.assert_not_in_callback();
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
        self.assert_not_in_callback();
        let hash = self.hash_key(key);
        let idx = self.shard_index(hash);
        let table = self.shards[idx].lock.read().unwrap();
        table.get_entry(hash, key).and_then(|e| {
            table.version_at(e, view_lsn).map(|(t, v)| {
                #[cfg(debug_assertions)]
                let _cb = self.enter_callback();
                f(t, v)
            })
        })
    }

    #[inline]
    pub fn get_at_size(&self, key: &[u8], view_lsn: u64) -> Option<usize> {
        self.get_at_tagged_with(key, view_lsn, |_, v| v.len())
    }

    pub fn for_each_at(&self, view_lsn: u64, mut f: impl FnMut(&[u8], &[u8])) {
        self.for_each_at_tagged(view_lsn, |k, _, v| f(k, v));
    }

    pub fn for_each_at_tagged(&self, view_lsn: u64, mut f: impl FnMut(&[u8], u8, &[u8])) {
        for index in 0..self.shard_count() {
            self.for_each_shard_at_tagged(index, view_lsn, &mut f);
        }
    }

    pub fn for_each_shard_at_tagged(
        &self,
        index: usize,
        view_lsn: u64,
        mut f: impl FnMut(&[u8], u8, &[u8]),
    ) {
        self.assert_not_in_callback();
        let table = self.shards[index].lock.read().unwrap();
        #[cfg(debug_assertions)]
        let _cb = self.enter_callback();
        for (k, tag, v) in table.iter_at(view_lsn) {
            f(k, tag, v);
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

    /// Callers must check callback re-entry before acquiring the preceding write head.
    #[inline]
    pub fn lock_shard_write(&self, hash: u64) -> ShardWriteGuard<'_> {
        #[cfg(test)]
        crate::sync_point::hit(crate::sync_point::SyncPoint::ShardWriteLockBeforeAcquire);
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
    pub fn apply_put_mut(&mut self, tag: u8, key: &[u8], val: &[u8], lsn: u64) -> Result<()> {
        let hash = self.hasher.hash(key);
        let idx = (hash as usize) & (self.shards.len() - 1);
        let slot = &mut self.shards[idx];
        let table = slot.lock.get_mut().unwrap();
        table.put(hash, tag, key, val, lsn, 0, true)?;
        *slot.live_len.get_mut() = table.live_len;
        Ok(())
    }

    /// Lock-free remove during single-threaded recovery on an unpublished map.
    #[inline]
    pub fn apply_remove_mut(&mut self, key: &[u8]) -> Result<()> {
        let hash = self.hasher.hash(key);
        let idx = (hash as usize) & (self.shards.len() - 1);
        let slot = &mut self.shards[idx];
        let table = slot.lock.get_mut().unwrap();
        table.remove(hash, key, 0, true)?;
        *slot.live_len.get_mut() = table.live_len;
        Ok(())
    }

    /// Validate CRCs, decode records, and apply a wave of recovery chunks backed by a single
    /// contiguous `arena` buffer in parallel while preserving exact sequential per-key ordering
    /// across all chunks and records.
    ///
    /// Stage 1 splits `chunks` into contiguous slices across `W` workers (`recovery_worker_count`).
    /// Each worker verifies chunk CRCs, validates record framing, hashes keys, and appends compact
    /// `RecordRef` entries into `W` flat worker-partitioned vectors. Because each Stage 1 worker
    /// processes its slice in ascending order, Stage 2 preserves exact global ascending chunk and
    /// offset order while applying disjoint shard slices via `chunks_mut` (zero locks).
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
        let mut worker_errors: Vec<Option<Error>> = (0..workers).map(|_| None).collect();
        let mut spawn_err: Option<std::io::Error> = None;
        thread::scope(|s| {
            for (w, (shard_slice, err_slot)) in self
                .shards
                .chunks_mut(shards_per_worker)
                .zip(worker_errors.iter_mut())
                .enumerate()
            {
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

                    'apply: for s_buckets in buckets_ref {
                        for r in &s_buckets[w] {
                            let ChunkMode::Apply { lsn, .. } = chunks[r.chunk_idx as usize].mode
                            else {
                                continue;
                            };
                            let rec = decode_validated_record_at(arena, r.arena_off as usize);
                            let local = ((r.hash as usize) & shard_mask) & spw_mask;
                            let table = shard_slice[local].lock.get_mut().unwrap();
                            let res = match rec.kind {
                                RecordKind::Put => {
                                    table.put(r.hash, rec.tag, rec.key, rec.value, lsn, 0, true)
                                }
                                RecordKind::Remove => table.remove(r.hash, rec.key, 0, true),
                            };
                            if let Err(err) = res {
                                *err_slot = Some(err);
                                break 'apply;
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
        if let Some(err) = worker_errors.into_iter().flatten().next() {
            return Err(err);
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
                                self.apply_put_mut(rec.tag, rec.key, rec.value, lsn)?;
                            }
                            RecordKind::Remove => {
                                self.apply_remove_mut(rec.key)?;
                            }
                        }
                        Ok(())
                    })?;
                }
            }
        }
        Ok(())
    }

    /// Release empty-shard segments and compact any recovery-fragmented shards once replay finishes.
    pub(crate) fn finish_recovery(&mut self) {
        for slot in &mut self.shards {
            let table = slot.lock.get_mut().unwrap();
            if table.live_len == 0 && table.dirty_hashes.is_empty() {
                if table.arena.seg_count > 0 {
                    table.trim_pools_if_idle();
                }
            } else if table.arena.seg_count > 0 {
                table.arena.maybe_close_sparse_heads();
                table.clean_fragmented_segments(usize::MAX, true);
            }
        }
    }

    // --- Background MVCC garbage collection ---

    /// Sweep all dirty shards and prune dead `OldVersion` nodes and dead committed tombstones
    /// under `(gc_committed, active_views)`. Caller must serialize concurrent sweeps.
    pub fn gc_dirty_shards(&self, gc_committed: u64, active_views: &[u64]) -> GcSweepResult {
        self.assert_not_in_callback();
        let mut total_reclaimed = 0usize;
        let mut any_more_work = false;
        let mut any_oom = false;

        // `swap(0, AcqRel)` runs before `slot.lock.write()`, pairing with writers' `fetch_or(Release)`
        // under `slot.lock.write()`: any concurrent write either precedes `swap(0)` (seen under the
        // lock) or follows it (leaves the bit set for the next sweep).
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
                #[cfg(test)]
                crate::sync_point::hit(
                    crate::sync_point::SyncPoint::GcAfterDirtySwapBeforeShardLock,
                );
                let res = {
                    let mut table = slot.lock.write().unwrap();
                    let res = table.prune_dirty(gc_committed, active_views, true);
                    slot.retained.store(table.retained_count, Ordering::Relaxed);
                    res
                };
                total_reclaimed += res.reclaimed;
                any_more_work |= res.more_clean_work;
                any_oom |= res.clean_oom;
                if res.still_dirty {
                    self.mark_shard_dirty(shard_idx);
                }
            }
        }

        GcSweepResult {
            reclaimed: total_reclaimed,
            more_clean_work: any_more_work,
            hit_oom: any_oom,
        }
    }

    #[cfg(test)]
    pub(crate) fn debug_assert_invariants(&self) {
        for slot in &self.shards {
            let t = slot.lock.read().unwrap();
            t.debug_assert_counts();
            assert_eq!(
                slot.live_len.load(Ordering::Relaxed),
                t.live_len,
                "shard live_len mirror drift"
            );
            assert_eq!(
                slot.retained.load(Ordering::Relaxed),
                t.retained_count,
                "shard retained mirror drift"
            );

            // 1. Audit hash table slot counts, ctrl tags, head owner back-pointers, and prev chains.
            let mut seen_old = vec![false; t.old_versions.len()];
            let mut occupied = 0usize;
            let mut used = 0usize;
            let mut live_len = 0usize;
            let mut head_tombstones = 0usize;

            for (slot_idx, (&c, opt_e)) in t.ctrl.iter().zip(t.slots.iter()).enumerate() {
                match c {
                    CTRL_EMPTY => assert!(opt_e.is_none(), "CTRL_EMPTY has Some(Entry)"),
                    CTRL_TOMBSTONE => {
                        assert!(opt_e.is_none(), "CTRL_TOMBSTONE has Some(Entry)");
                        used += 1;
                    }
                    tag => {
                        let e = opt_e.as_ref().expect("occupied ctrl slot missing Entry");
                        assert_eq!(tag, h2_tag(e.hash), "ctrl fingerprint mismatch");
                        occupied += 1;
                        used += 1;
                        if e.is_removed() {
                            head_tombstones += 1;
                        } else {
                            live_len += 1;
                        }

                        // Verify head segment back-pointer.
                        if e.seg_id.get() == LARGE_SEG_ID {
                            assert!(
                                t.arena.large_items[e.off as usize].is_some(),
                                "live entry points to freed large_item"
                            );
                        } else {
                            let s = t.arena.segments[(e.seg_id.get() - 1) as usize]
                                .as_ref()
                                .expect("live entry points to dropped segment");
                            assert_eq!(
                                read_u32_le(&s.seg, e.off as usize),
                                slot_idx as u32,
                                "segment record owner back-pointer mismatch for head entry"
                            );
                        }

                        // Verify strictly descending LSN and unique slab ownership on prev chain.
                        let mut cur = e.prev;
                        let mut parent_lsn = e.lsn;
                        while cur != NO_OLD_VERSION {
                            let idx = cur as usize;
                            assert!(!seen_old[idx], "cycle or aliased OldVersion slot {idx}");
                            seen_old[idx] = true;
                            let node = &t.old_versions[idx];
                            assert_ne!(node.lsn, OLD_SLOT_FREE_LSN, "live chain hit free slot");
                            assert!(
                                node.lsn < parent_lsn,
                                "non-monotonic prev chain: node.lsn={} >= parent_lsn={parent_lsn}",
                                node.lsn
                            );
                            if let OldValue::Arena { seg_id, off, len } = node.value {
                                if seg_id.get() == LARGE_SEG_ID {
                                    let b = t.arena.large_items[off as usize]
                                        .as_deref()
                                        .expect("OldVersion points to freed large_item");
                                    assert_eq!(b.len(), len as usize, "OldVersion large_item len");
                                } else {
                                    let s = t.arena.segments[(seg_id.get() - 1) as usize]
                                        .as_ref()
                                        .expect("OldVersion points to dropped segment");
                                    assert_eq!(
                                        read_u32_le(&s.seg, off as usize),
                                        OWNER_OLD_BIT | cur,
                                        "segment record owner back-pointer mismatch for OldVersion"
                                    );
                                }
                            }
                            parent_lsn = node.lsn;
                            cur = node.prev;
                        }
                    }
                }
            }
            assert_eq!(occupied, t.occupied, "occupied count mismatch");
            assert_eq!(used, t.used, "used count mismatch");
            assert_eq!(live_len, t.live_len, "live_len count mismatch");

            // 2. Audit free_old vs seen_old: every slot in `old_versions` is either reachable from
            //    exactly one Entry or present exactly once in `free_old`.
            let mut in_free = vec![false; t.old_versions.len()];
            for &free_idx in &t.free_old {
                let idx = free_idx as usize;
                assert!(!in_free[idx], "duplicate slot {idx} in free_old");
                assert!(!seen_old[idx], "slot {idx} is both live and in free_old");
                in_free[idx] = true;
                let node = &t.old_versions[idx];
                assert_eq!(
                    node.lsn, OLD_SLOT_FREE_LSN,
                    "free slot missing sentinel LSN"
                );
                assert!(
                    matches!(node.value, OldValue::Tombstone),
                    "free slot retained non-tombstone OldValue"
                );
            }
            for idx in 0..t.old_versions.len() {
                assert!(
                    seen_old[idx] ^ in_free[idx],
                    "OldVersion slot {idx} leaked (seen={}, free={})",
                    seen_old[idx],
                    in_free[idx]
                );
            }
            let live_old = t.old_versions.len() - t.free_old.len();
            assert_eq!(
                t.retained_count,
                live_old + head_tombstones,
                "retained_count mismatch"
            );

            // 3. Audit every segment's live_bytes, write_off, seg_count, total_live_bytes, and total_used_bytes.
            let mut sum_live = 0usize;
            let mut sum_used = 0usize;
            let mut seg_count = 0usize;
            for seg_opt in &t.arena.segments {
                let Some(s) = seg_opt else { continue };
                seg_count += 1;
                let limit = s.write_off as usize;
                assert!(limit <= SEGMENT_BYTES, "segment write_off overflow");
                let mut off = 0usize;
                let mut seg_live = 0u32;
                while off < limit {
                    let owner = read_u32_le(&s.seg, off);
                    let klen = read_u16_le(&s.seg, off + 4) as usize;
                    let vlen = read_u32_le(&s.seg, off + 8) as usize;
                    let stride = align4(REC_HEADER_BYTES + klen + vlen);
                    assert!(off + stride <= limit, "segment record overflows write_off");
                    if owner != OWNER_DEAD {
                        seg_live += stride as u32;
                    }
                    off += stride;
                }
                assert_eq!(
                    seg_live, s.live_bytes,
                    "segment live_bytes accounting drift"
                );
                sum_live += seg_live as usize;
                sum_used += limit;
            }
            assert_eq!(seg_count, t.arena.seg_count, "arena seg_count mismatch");
            assert_eq!(
                sum_live, t.arena.total_live_bytes,
                "arena total_live_bytes mismatch"
            );
            assert_eq!(
                sum_used, t.arena.total_used_bytes,
                "arena total_used_bytes mismatch"
            );
            let sum_large: usize = t
                .arena
                .large_items
                .iter()
                .filter_map(|opt| opt.as_deref().map(<[u8]>::len))
                .sum();
            assert_eq!(
                sum_large, t.arena.large_items_bytes,
                "arena large_items_bytes mismatch"
            );
            let sum_old_payload: usize = t
                .old_versions
                .iter()
                .map(|node| match node.value {
                    OldValue::Arena { seg_id, len, .. } => {
                        if seg_id.get() == LARGE_SEG_ID {
                            len as usize
                        } else {
                            align4(REC_HEADER_BYTES + len as usize)
                        }
                    }
                    _ => 0,
                })
                .sum();
            assert_eq!(
                sum_old_payload, t.arena.old_payload_bytes,
                "arena old_payload_bytes mismatch"
            );
        }
    }

    /// Collect point-in-time memory and arena metrics across all shards and the shared segment pool.
    pub fn memory_stats(&self) -> MemoryStats {
        self.assert_not_in_callback();
        let mut arena_live_bytes = 0u64;
        let mut arena_used_bytes = 0u64;
        let mut large_items_bytes = 0u64;
        let mut table_capacity = 0usize;
        let mut table_bytes = 0u64;
        let mut retained_version_bytes = 0u64;
        let mut cleaner_bytes_relocated = 0u64;
        for slot in &self.shards {
            let t = slot.lock.read().unwrap();
            arena_live_bytes += t.arena.total_live_bytes as u64;
            arena_used_bytes += t.arena.total_used_bytes as u64;
            large_items_bytes += t.arena.large_items_bytes as u64;
            table_capacity += t.slots.len();
            table_bytes += (t.slots.capacity() as u64)
                * (std::mem::size_of::<Option<Entry>>() as u64)
                + (t.ctrl.capacity() as u64);
            retained_version_bytes += (t.old_versions.capacity() as u64)
                * (std::mem::size_of::<OldVersion>() as u64)
                + (t.arena.old_payload_bytes as u64);
            cleaner_bytes_relocated += t.arena.relocated_bytes;
        }
        MemoryStats {
            arena_live_bytes,
            arena_used_bytes,
            arena_checked_out_bytes: (self.pool.checked_out_segments() as u64)
                * (SEGMENT_BYTES as u64),
            arena_mapped_bytes: (self.pool.mapped_chunks() as u64) * (CHUNK_BYTES as u64),
            large_items_bytes,
            table_capacity,
            table_bytes,
            retained_version_bytes,
            cleaner_bytes_relocated,
        }
    }

    #[cfg(test)]
    pub(crate) fn segment_pool(&self) -> Arc<SegmentPool> {
        Arc::clone(&self.pool)
    }

    #[cfg(test)]
    pub(crate) fn oom_skipped_victims(&self) -> u64 {
        self.shards
            .iter()
            .map(|slot| slot.lock.read().unwrap().arena.oom_skipped_victims)
            .sum()
    }

    /// Arena observability for tests:
    /// `(checked_out_segments, mapped_chunks, total_live_bytes, total_used_bytes, relocated_bytes)`.
    #[cfg(test)]
    #[allow(dead_code)]
    pub fn arena_stats(&self) -> (usize, usize, usize, usize, u64) {
        let m = self.memory_stats();
        (
            (m.arena_checked_out_bytes / SEGMENT_BYTES as u64) as usize,
            (m.arena_mapped_bytes / CHUNK_BYTES as u64) as usize,
            m.arena_live_bytes as usize,
            m.arena_used_bytes as usize,
            m.cleaner_bytes_relocated,
        )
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
    pub fn put(
        &mut self,
        tag: u8,
        key: &[u8],
        val: &[u8],
        write_lsn: u64,
        fast_gc_safe_lsn: u64,
    ) -> Result<()> {
        // Run `put` FIRST so same-key buffer reuse hits when `e.lsn < fast_gc_safe_lsn`,
        // then piggyback-prune any other committed dirty entries in this shard into the
        // local `free_old` recycle pool.
        let became_dirty =
            self.guard
                .put(self.hash, tag, key, val, write_lsn, fast_gc_safe_lsn, false)?;
        self.maybe_piggyback_gc(fast_gc_safe_lsn);
        let slot = &self.map.shards[self.shard_idx];
        slot.live_len.store(self.guard.live_len, Ordering::Relaxed);
        slot.retained
            .store(self.guard.retained_count, Ordering::Relaxed);
        if became_dirty {
            self.map.mark_shard_dirty(self.shard_idx);
        }
        Ok(())
    }

    #[inline]
    pub fn remove(&mut self, key: &[u8], write_lsn: u64, fast_gc_safe_lsn: u64) -> Result<()> {
        let became_dirty = self.guard.remove(self.hash, key, write_lsn, false)?;
        self.maybe_piggyback_gc(fast_gc_safe_lsn);
        let slot = &self.map.shards[self.shard_idx];
        slot.live_len.store(self.guard.live_len, Ordering::Relaxed);
        slot.retained
            .store(self.guard.retained_count, Ordering::Relaxed);
        if became_dirty {
            self.map.mark_shard_dirty(self.shard_idx);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_shard() -> ShardTable {
        ShardTable::with_capacity(16, 0, SegmentPool::new())
    }

    #[test]
    fn entry_and_old_version_layout_sizes() {
        assert_eq!(std::mem::size_of::<Option<Entry>>(), 32);
        assert!(std::mem::size_of::<OldVersion>() <= 56);
    }

    #[test]
    fn same_size_overwrite_updates_in_place_without_segment_growth() {
        let mut shard = test_shard();
        let h1 = 0x1111_2222_3333_4444u64;
        let bal1 = [0xAAu8; 16];
        let bal2 = [0xBBu8; 16];
        shard.put(h1, 1, b"acct", &bal1, 0, 0, false).unwrap();
        let used_after_insert = shard.arena.total_used_bytes;
        let idx = shard.find_slot(h1, b"acct").unwrap();
        let (seg0, off0) = {
            let e = shard.slots[idx].as_ref().unwrap();
            (e.seg_id, e.off)
        };

        // Cross-epoch same-size overwrite keeps 16B history inline and updates Entry in place.
        shard.put(h1, 2, b"acct", &bal2, 1, 0, false).unwrap();
        assert_eq!(shard.arena.total_used_bytes, used_after_insert);
        let e = shard.slots[idx].as_ref().unwrap();
        assert_eq!((e.seg_id, e.off), (seg0, off0));
        assert_eq!(shard.latest_tagged(e), Some((2, bal2.as_slice())));
        assert_eq!(shard.version_at(e, 1), Some((1, bal1.as_slice())));

        // >32B same-size `can_reuse_prev` fast path overwrites OldValue::Arena in place.
        let h2 = 0x5555_6666_7777_8888u64;
        let big1 = [0x11u8; 64];
        let big2 = [0x22u8; 64];
        let big3 = [0x33u8; 64];
        shard.put(h2, 1, b"wide", &big1, 0, 0, false).unwrap();
        shard.put(h2, 2, b"wide", &big2, 1, 0, false).unwrap();
        let used_after_lsn1 = shard.arena.total_used_bytes;
        shard.put(h2, 3, b"wide", &big3, 2, 2, false).unwrap();
        assert_eq!(shard.arena.total_used_bytes, used_after_lsn1);
        let idx2 = shard.find_slot(h2, b"wide").unwrap();
        let e2 = shard.slots[idx2].as_ref().unwrap();
        assert_eq!(shard.latest_tagged(e2), Some((3, big3.as_slice())));
        assert_eq!(shard.version_at(e2, 2), Some((2, big2.as_slice())));
    }

    #[test]
    fn small_old_values_store_inline_and_idle_trim_reclaims_segments() {
        let pool = SegmentPool::new();
        let mut shard = ShardTable::with_capacity(16, 0, Arc::clone(&pool));
        let bal1 = [0x11u8; 16];
        let bal2 = [0x22u8; 16];
        let h1 = 0x1001u64;
        shard.put(h1, 1, b"acct1", &bal1, 0, 0, false).unwrap();
        shard.put(h1, 1, b"acct1", &bal2, 1, 0, false).unwrap();
        let idx1 = shard.find_slot(h1, b"acct1").unwrap();
        let prev_idx = shard.slots[idx1].as_ref().unwrap().prev as usize;
        assert!(matches!(
            shard.old_versions[prev_idx].value,
            OldValue::Inline { len: 16, .. }
        ));

        for lsn in 2..202u64 {
            shard.put(h1, 1, b"acct1", &bal1, lsn, 0, false).unwrap();
        }
        assert!(shard.old_versions.len() > MIN_WARM_OLD_VERSIONS_PER_SHARD);
        let res = shard.prune_dirty(300, &[], true);
        assert_eq!(res.reclaimed, 201);
        assert!(!res.still_dirty);
        assert_eq!(shard.old_versions.len(), MIN_WARM_OLD_VERSIONS_PER_SHARD);
        assert_eq!(shard.free_old.len(), MIN_WARM_OLD_VERSIONS_PER_SHARD);

        // Deleting the last key and background-pruning releases all segments back to SegmentPool.
        shard.remove(h1, b"acct1", 300, false).unwrap();
        let res = shard.prune_dirty(301, &[], true);
        assert!(!res.still_dirty);
        assert_eq!(shard.live_len, 0);
        assert_eq!(shard.arena.seg_count, 0);
        assert_eq!(pool.checked_out_segments(), 0);
        assert!(shard.old_versions.is_empty());
        assert!(shard.free_old.is_empty());
    }

    #[test]
    fn bimodal_cleaner_compacts_fragmented_segments_and_updates_entries_and_old_versions() {
        let pool = SegmentPool::new();
        let mut shard = ShardTable::with_capacity(64, 0, Arc::clone(&pool));

        // Fill ~8 segments (512 KiB) with 1 KiB values across 480 keys, leaving a pinned OldVersion
        // on key 0 so we also test relocating an Arena OldVersion!
        let val_a = vec![0x41u8; 1024];
        let val_b = vec![0x42u8; 1024];
        for i in 0..480u64 {
            let k = format!("key-{i:04}");
            shard
                .put(0x1000 + i, 1, k.as_bytes(), &val_a, 0, 0, false)
                .unwrap();
        }
        // Overwrite key-0000 at LSN 2 so its LSN 0 1 KiB value lives in OldValue::Arena for view 2.
        // Delete 90% of keys at LSN 1 (before view 2) so they are fully dead and erased under
        // gc_committed = 3, active_views = &[2], leaving fragmented segments.
        for i in 0..480u64 {
            if i % 10 != 0 {
                let k = format!("key-{i:04}");
                shard.remove(0x1000 + i, k.as_bytes(), 1, false).unwrap();
            }
        }
        shard
            .put(0x1000, 2, b"key-0000", &val_b, 2, 0, false)
            .unwrap();
        assert!(shard.arena.seg_count >= 4);

        let segs_before = shard.arena.seg_count;
        // Prune with active view at LSN 2 so key-0000's Arena OldVersion stays live across cleaning!
        let _ = shard.prune_dirty(3, &[2], true);

        assert!(shard.arena.seg_count < segs_before);
        assert!(shard.arena.relocated_bytes > 0);
        assert!(shard.arena.survivor_head.is_some());

        // Verify every surviving key and the pinned Arena OldVersion survived relocation intact.
        for i in 0..480u64 {
            let k = format!("key-{i:04}");
            let slot = shard.find_slot(0x1000 + i, k.as_bytes());
            if i % 10 == 0 {
                let e = shard.slots[slot.unwrap()].as_ref().unwrap();
                if i == 0 {
                    assert_eq!(shard.latest_tagged(e), Some((2, val_b.as_slice())));
                    assert_eq!(shard.version_at(e, 2), Some((1, val_a.as_slice())));
                } else {
                    assert_eq!(shard.latest_tagged(e), Some((1, val_a.as_slice())));
                }
            } else {
                assert!(slot.is_none());
            }
        }
    }

    #[test]
    fn large_items_above_32kib_use_fallback_and_free_cleanly() {
        let mut shard = test_shard();
        let big1 = vec![0x55u8; MAX_SEGMENT_RECORD_BYTES + 1024];
        let big2 = vec![0x66u8; MAX_SEGMENT_RECORD_BYTES + 2048];
        let h = 0x7777u64;

        shard.put(h, 9, b"big-key", &big1, 0, 0, false).unwrap();
        shard.put(h, 10, b"big-key", &big2, 1, 0, false).unwrap();
        let idx = shard.find_slot(h, b"big-key").unwrap();
        let e = shard.slots[idx].as_ref().unwrap();
        assert_eq!(e.seg_id.get(), LARGE_SEG_ID);
        assert_eq!(shard.latest_tagged(e), Some((10, big2.as_slice())));
        assert_eq!(shard.version_at(e, 1), Some((9, big1.as_slice())));

        let _ = shard.prune_dirty(2, &[], true);
        shard.remove(h, b"big-key", 2, false).unwrap();
        let _ = shard.prune_dirty(3, &[], true);
        assert_eq!(shard.live_len, 0);
        assert!(shard.arena.large_items.is_empty());
    }

    #[test]
    fn version_reuse_and_free_versions_overwrite_stale_tags() {
        let mut shard = test_shard();
        let h1 = 0x1111_2222_3333_4444u64;
        let h2 = 0x5555_6666_7777_8888u64;
        let h3 = 0x9999_AAAA_BBBB_CCCCu64;

        shard.put(h1, 11, b"k1", b"v0", 0, 0, false).unwrap();
        shard.put(h1, 22, b"k1", b"v1", 1, 0, false).unwrap();
        shard.put(h1, 33, b"k1", b"v2", 2, 0, false).unwrap();
        shard.put(h1, 44, b"k1", b"v3", 3, 3, false).unwrap();

        assert_eq!(shard.free_old.len(), 1);
        let idx1 = shard.find_slot(h1, b"k1").unwrap();
        let e1 = shard.slots[idx1].as_ref().unwrap();
        assert_eq!(shard.latest_tagged(e1), Some((44, b"v3".as_slice())));
        assert_eq!(shard.version_at(e1, 3), Some((33, b"v2".as_slice())));
        assert_eq!(shard.old_versions[e1.prev as usize].prev, NO_OLD_VERSION);

        shard.put(h2, 0, b"k2", b"plain-v0", 2, 0, false).unwrap();
        shard.put(h2, 77, b"k2", b"tagged-v1", 3, 0, false).unwrap();
        assert!(shard.free_old.is_empty());
        let idx2 = shard.find_slot(h2, b"k2").unwrap();
        let e2 = shard.slots[idx2].as_ref().unwrap();
        assert_eq!(shard.latest_tagged(e2), Some((77, b"tagged-v1".as_slice())));
        assert_eq!(shard.version_at(e2, 3), Some((0, b"plain-v0".as_slice())));

        shard.put(h3, 99, b"k3", b"live", 0, 0, false).unwrap();
        shard.put(h3, 88, b"k3", b"live2", 1, 0, false).unwrap();
        let res = shard.prune_dirty(2, &[], false);
        assert!(res.reclaimed >= 1);
        assert!(!shard.free_old.is_empty());

        shard.remove(h3, b"k3", 2, false).unwrap();
        shard.put(h3, 55, b"k3", b"reborn", 3, 0, false).unwrap();
        let idx3 = shard.find_slot(h3, b"k3").unwrap();
        let e3 = shard.slots[idx3].as_ref().unwrap();
        assert_eq!(shard.latest_tagged(e3), Some((55, b"reborn".as_slice())));
        assert_eq!(shard.version_at(e3, 3), None);
        assert_eq!(shard.old_versions[e3.prev as usize].tag, 0);
        assert_eq!(shard.version_at(e3, 2), Some((88, b"live2".as_slice())));
    }

    #[test]
    fn drop_deep_old_version_chain_on_small_stack() {
        let handle = std::thread::Builder::new()
            .stack_size(128 * 1024)
            .spawn(|| {
                let mut shard = test_shard();
                let h = 0xDEAD_BEEF_u64;
                shard.put(h, 0, b"deep", &[0u8; 16], 0, 0, false).unwrap();
                for lsn in 1..8_000u64 {
                    shard
                        .put(h, 0, b"deep", &[lsn as u8; 16], lsn, 0, false)
                        .unwrap();
                }
                drop(shard);
            })
            .unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn old_value_boundaries_and_rehash_preserve_arena_owners() {
        let mut shard = test_shard();
        let empty = b"";
        let exact32 = [0x32u8; INLINE_OLD_VAL_BYTES];
        let over33 = [0x33u8; INLINE_OLD_VAL_BYTES + 1];

        let h1 = 0x1010u64;
        shard.put(h1, 1, b"k", empty, 0, 0, false).unwrap();
        shard.put(h1, 2, b"k", &exact32, 1, 0, false).unwrap();
        shard.put(h1, 3, b"k", &over33, 2, 0, false).unwrap();
        shard.put(h1, 4, b"k", b"final", 3, 0, false).unwrap();

        // Trigger multiple rehashes while keys and Arena OldVersions are live, then delete
        // most keys and clean so `rehash_to`'s `set_owner` updates are verified under relocation.
        let pad1k = vec![0x61u8; 1024];
        for i in 0..120u64 {
            let k = format!("rehash-{i}");
            shard
                .put(0x5000 + i, 1, k.as_bytes(), &pad1k, 4, 0, false)
                .unwrap();
        }
        for i in 0..100u64 {
            let k = format!("rehash-{i}");
            shard.remove(0x5000 + i, k.as_bytes(), 5, false).unwrap();
        }
        let res = shard.prune_dirty(6, &[], true);
        assert!(res.reclaimed >= 3);
        assert!(!res.still_dirty);
        assert!(shard.arena.relocated_bytes > 0);

        let idx = shard.find_slot(h1, b"k").unwrap();
        let e = shard.slots[idx].as_ref().unwrap();
        assert_eq!(shard.latest_tagged(e), Some((4, b"final".as_slice())));
        for i in 100..120u64 {
            let k = format!("rehash-{i}");
            let s = shard.find_slot(0x5000 + i, k.as_bytes()).unwrap();
            let entry = shard.slots[s].as_ref().unwrap();
            assert_eq!(shard.latest_tagged(entry), Some((1, pad1k.as_slice())));
        }
    }

    #[test]
    fn prune_dirty_in_place_compaction_selective_views_and_suffix_trim() {
        let mut shard = test_shard();
        let h_pinned = 0xAAA1u64;
        let h_spike = 0xBBB2u64;
        let buf512 = vec![0x77u8; 512];

        shard.put(h_pinned, 1, b"pin", b"p0", 0, 0, false).unwrap();
        shard.put(h_pinned, 2, b"pin", b"p1", 1, 0, false).unwrap();
        shard.put(h_pinned, 3, b"pin", b"p2", 2, 0, false).unwrap();
        shard.put(h_pinned, 4, b"pin", b"p3", 3, 0, false).unwrap();

        shard
            .put(h_spike, 1, b"spike", &buf512, 10, 0, false)
            .unwrap();
        for lsn in 11..=90u64 {
            shard
                .put(h_spike, 1, b"spike", &buf512, lsn, 0, false)
                .unwrap();
        }

        for i in 0..80u64 {
            let h = 0xC000 + i;
            let k = format!("d-{i}");
            shard.put(h, 0, k.as_bytes(), b"a", 10, 0, false).unwrap();
            shard.put(h, 0, k.as_bytes(), b"b", 11, 0, false).unwrap();
        }

        let res = shard.prune_dirty(100, &[2], true);
        assert!(res.reclaimed >= 80);
        assert!(res.still_dirty);
        assert!(!res.more_clean_work);
        assert_eq!(shard.dirty_hashes, vec![h_pinned]);
        assert!(
            shard.old_versions.len()
                <= shard.live_len.clamp(
                    MIN_WARM_OLD_VERSIONS_PER_SHARD,
                    MAX_WARM_OLD_VERSIONS_PER_SHARD
                )
        );

        let idx_pin = shard.find_slot(h_pinned, b"pin").unwrap();
        let e_pin = shard.slots[idx_pin].as_ref().unwrap();
        assert_eq!(shard.old_version_count(e_pin), 1);
        assert_eq!(shard.version_at(e_pin, 2), Some((2, b"p1".as_slice())));
        assert_eq!(shard.version_at(e_pin, 100), Some((4, b"p3".as_slice())));

        let res2 = shard.prune_dirty(100, &[], true);
        assert_eq!(res2.reclaimed, 1);
        assert!(!res2.still_dirty);
        assert!(!res2.more_clean_work);
        assert!(shard.dirty_hashes.is_empty());
        assert_eq!(shard.free_old.len(), shard.old_versions.len());
    }

    #[test]
    fn background_gc_bounds_victims_per_hold_and_finishes_across_sweeps() {
        let pool = SegmentPool::new();
        let mut shard = ShardTable::with_capacity(512, 0, Arc::clone(&pool));
        let val = vec![0x33u8; 4064];

        // Fill ~22 segments (64 KiB each, 16 x 4 KiB records per segment) across 352 keys.
        for i in 0..352u64 {
            let k = format!("seg-{i:04}");
            shard
                .put(0x2000 + i, 1, k.as_bytes(), &val, 0, 0, false)
                .unwrap();
        }
        assert!(shard.arena.seg_count >= 22);

        // Delete 7 of every 16 keys (~44% dead, ~56% live per segment): stays above the 50%
        // foreground cleaning threshold so all ~22 segments remain closed victims for background GC
        // (< 65% live threshold), well above `BG_CLEAN_MAX_VICTIMS_PER_HOLD` (8).
        for i in 0..352u64 {
            if i % 16 < 7 {
                let k = format!("seg-{i:04}");
                shard.remove(0x2000 + i, k.as_bytes(), 1, false).unwrap();
            }
        }
        // First pass prunes dead tombstones/history and cleans only `BG_CLEAN_MAX_VICTIMS_PER_HOLD`
        // closed victims, leaving remaining fragmented segments for subsequent passes.
        let first = shard.prune_dirty(2, &[], true);
        assert!(first.still_dirty);
        assert!(first.more_clean_work);
        assert!(!first.clean_oom);
        assert!(shard.arena.pick_victim_segment(true).is_some());
        let segs_after_first = shard.arena.seg_count;

        // Subsequent bounded calls with empty `dirty_hashes` finish cleaning all remaining victims.
        let mut passes = 1usize;
        let mut last = first;
        while last.more_clean_work {
            assert!(passes < 16, "too many cleaning passes");
            last = shard.prune_dirty(2, &[], true);
            passes += 1;
        }
        assert!(!last.still_dirty);
        assert!(!last.clean_oom);
        assert!(
            passes >= 2,
            "expected multiple bounded passes, got {passes}"
        );
        assert!(shard.arena.seg_count < segs_after_first);
        assert!(shard.arena.pick_victim_segment(true).is_none());

        for i in 0..352u64 {
            let k = format!("seg-{i:04}");
            let slot = shard.find_slot(0x2000 + i, k.as_bytes());
            if i % 16 >= 7 {
                let e = shard.slots[slot.unwrap()].as_ref().unwrap();
                assert_eq!(shard.latest_tagged(e), Some((1, val.as_slice())));
            } else {
                assert!(slot.is_none());
            }
        }
    }

    #[test]
    fn bimodal_cold_survivors_do_not_block_cleaning_dead_fresh_segments_or_sparse_survivor_head() {
        let pool = SegmentPool::new();
        let mut shard = ShardTable::with_capacity(64, 0, Arc::clone(&pool));
        let cold_val = vec![0x11u8; 4096];
        let hot_val = vec![0x22u8; 4096];

        // Build ~10 densely packed cold segments (150 x 4 KiB = ~600 KiB live).
        for i in 0..150u64 {
            let k = format!("cold-{i:04}");
            shard
                .put(0x3000 + i, 1, k.as_bytes(), &cold_val, 0, 0, false)
                .unwrap();
        }
        // Add 2 segments of hot keys (30 x 4 KiB) then delete 28 of them so those fresh
        // segments are >90% dead even though shard-wide live ratio stays >85%.
        for i in 0..30u64 {
            let k = format!("hot-{i:04}");
            shard
                .put(0x4000 + i, 2, k.as_bytes(), &hot_val, 1, 0, false)
                .unwrap();
        }
        for i in 0..28u64 {
            let k = format!("hot-{i:04}");
            shard.remove(0x4000 + i, k.as_bytes(), 2, false).unwrap();
        }
        let segs_before = shard.arena.seg_count;
        let _ = shard.prune_dirty(3, &[], true);
        // Dead fresh segments are cleaned even with 85%+ shard-wide cold utilization.
        assert!(shard.arena.seg_count < segs_before);
        assert!(shard.arena.pick_victim_segment(true).is_none());

        // Sparse `survivor_head`: put 45 x 4 KiB records across ~3 segments, delete 2 of every 3
        // keys so the cleaner rescues 15 survivors into `survivor_head`, then delete 13 of them so
        // `survivor_head` closes and compacts on the next background GC pass.
        let mut shard2 = ShardTable::with_capacity(64, 0, Arc::clone(&pool));
        for i in 0..45u64 {
            let k = format!("s-{i:04}");
            shard2
                .put(0x5000 + i, 1, k.as_bytes(), &hot_val, 0, 0, false)
                .unwrap();
        }
        for i in 0..45u64 {
            if i % 3 != 0 {
                let k = format!("s-{i:04}");
                shard2.remove(0x5000 + i, k.as_bytes(), 1, false).unwrap();
            }
        }
        let _ = shard2.prune_dirty(2, &[], true);
        assert!(shard2.arena.survivor_head.is_some());

        // Delete 13 of the 15 surviving keys -> sparse survivor_head (<25% live, write_off >= 32 KiB).
        for i in (0..39u64).step_by(3) {
            let k = format!("s-{i:04}");
            shard2.remove(0x5000 + i, k.as_bytes(), 2, false).unwrap();
        }
        let _ = shard2.prune_dirty(3, &[], true);
        assert_eq!(shard2.arena.seg_count, 1);
        for &keep in &[39u64, 42u64] {
            let k = format!("s-{keep:04}");
            let idx = shard2.find_slot(0x5000 + keep, k.as_bytes()).unwrap();
            let e = shard2.slots[idx].as_ref().unwrap();
            assert_eq!(shard2.latest_tagged(e), Some((1, hot_val.as_slice())));
        }
    }

    #[test]
    fn empty_shards_release_arena_segments_after_wal_replay_and_same_epoch_delete() {
        use std::sync::atomic::AtomicU64;
        // Serialize with fault-injecting and power-loss trace tests: both observe all
        // `crate::os` file I/O in the process.
        let _io_lock = crate::os::fault::io_test_lock();
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "ramdb-empty-shard-reclaim-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);

        let cfg = crate::Config {
            lock_shards: 256,
            write_heads: 4,
            initial_buckets: 4096,
            full_fsync: false,
            ..crate::Config::default()
        };

        // 1. Cross-epoch insert -> commit -> delete -> commit across 256 shards.
        {
            let mut db = crate::Database::open(&dir, cfg.clone()).unwrap();
            let epoch = db.begin_epoch();
            for i in 0..4096u64 {
                epoch.put(&i.to_le_bytes(), &[0xABu8; 64]).unwrap();
            }
            assert_eq!(epoch.sync().unwrap(), 1);
            assert!(db.checked_out_segments() > 0);

            let epoch = db.begin_epoch();
            for i in 0..4096u64 {
                epoch.remove(&i.to_le_bytes()).unwrap();
            }
            assert_eq!(epoch.sync().unwrap(), 2);
            db.collect_garbage();
            assert_eq!(db.stats().items, 0);
            assert_eq!(db.checked_out_segments(), 0);
        }

        // Reopen (WAL replay of inserts + deletes): empty shards must hold 0 checked-out segments.
        {
            let ro = crate::Database::open_at_lsn(&dir, 2, cfg.clone()).unwrap();
            assert_eq!(ro.len(), 0);
            assert_eq!(ro.checked_out_segments(), 0);
        }
        {
            let mut db = crate::Database::open(&dir, cfg.clone()).unwrap();
            assert_eq!(db.stats().items, 0);
            assert_eq!(db.checked_out_segments(), 0);

            // 2. Same-epoch insert + delete (erase_immediately path) must also release segments on GC.
            let epoch = db.begin_epoch();
            for i in 0..4096u64 {
                epoch.put(&i.to_le_bytes(), &[0xCDu8; 64]).unwrap();
            }
            for i in 0..4096u64 {
                epoch.remove(&i.to_le_bytes()).unwrap();
            }
            assert_eq!(epoch.sync().unwrap(), 3);
            db.collect_garbage();
            assert_eq!(db.stats().items, 0);
            assert_eq!(db.checked_out_segments(), 0);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn background_cleaner_handles_many_fragmented_segments_incrementally() {
        let pool = SegmentPool::new();
        let mut shard = ShardTable::with_capacity(4096, 0, Arc::clone(&pool));
        // ~4 KiB records -> 16 records per 64 KiB segment; 1,024 keys span 64 closed segments.
        let val = vec![0x77u8; 4064];
        for i in 0..1024u64 {
            let k = format!("skew-{i:05}");
            shard
                .put(0x9000 + i, (i % 7) as u8, k.as_bytes(), &val, 0, 0, false)
                .unwrap();
        }
        assert!(shard.arena.seg_count >= 64);

        // Delete 7 of every 16 keys (~56% live per closed segment -> above 50% foreground cap,
        // below 65% background cap) so all 64 segments become background victims.
        for i in 0..1024u64 {
            if i % 16 < 7 {
                let k = format!("skew-{i:05}");
                shard.remove(0x9000 + i, k.as_bytes(), 1, false).unwrap();
            }
        }
        let first = shard.prune_dirty(2, &[], true);
        assert!(first.more_clean_work);
        assert!(first.still_dirty);
        assert!(shard.arena.pick_victim_segment(true).is_some());
        let segs_after_first = shard.arena.seg_count;

        let mut passes = 1usize;
        let mut res = first;
        while res.more_clean_work {
            assert!(passes < 64, "bounded cleaner did not converge");
            res = shard.prune_dirty(2, &[], true);
            passes += 1;
        }
        assert!(!res.still_dirty);
        assert!(!res.clean_oom);
        assert!(
            passes >= 8,
            "expected >= 8 bounded passes for 64 victims, got {passes}"
        );

        assert!(shard.arena.pick_victim_segment(true).is_none());
        assert!(
            shard.arena.seg_count < segs_after_first,
            "expected further segment reduction after first bounded pass: after_first={segs_after_first}, final={}",
            shard.arena.seg_count
        );
        for i in 0..1024u64 {
            if i % 16 >= 7 {
                let k = format!("skew-{i:05}");
                let idx = shard.find_slot(0x9000 + i, k.as_bytes()).unwrap();
                let e = shard.slots[idx].as_ref().unwrap();
                assert_eq!(
                    shard.latest_tagged(e),
                    Some(((i % 7) as u8, val.as_slice()))
                );
            }
        }

        // Pre-existing partially-dead `survivor_head` (25..65% live) rolling over during a sweep
        // must also be cleaned in the same sweep rather than left behind.
        let mut shard2 = ShardTable::with_capacity(256, 0, Arc::clone(&pool));
        let v4k = vec![0x42u8; 4064];
        for i in 0..36u64 {
            let k = format!("surv-{i:03}");
            shard2
                .put(0xA000 + i, 0, k.as_bytes(), &v4k, 0, 0, false)
                .unwrap();
        }
        // Leave 1 of every 3 keys alive (~33% live per segment) -> cleaner packs 12 keys (~48 KiB) into survivor_head.
        for i in 0..36u64 {
            if i % 3 != 0 {
                let k = format!("surv-{i:03}");
                shard2.remove(0xA000 + i, k.as_bytes(), 1, false).unwrap();
            }
        }
        let _ = shard2.prune_dirty(2, &[], true);
        let initial_surv = shard2.arena.survivor_head.expect("expected survivor_head");

        // Delete 7 of the 12 keys in survivor_head -> 5/12 (~41% live, above 25% sparse-close
        // threshold so it stays open, below 65% closed-victim threshold if rolled over).
        for i in (0..21u64).step_by(3) {
            let k = format!("surv-{i:03}");
            shard2.remove(0xA000 + i, k.as_bytes(), 2, false).unwrap();
        }
        // Create fragmented fresh segments whose survivors overflow `initial_surv` (~32 KiB > ~16 KiB free).
        for i in 100..124u64 {
            let k = format!("fresh-{i:03}");
            shard2
                .put(0xB000 + i, 0, k.as_bytes(), &v4k, 2, 2, false)
                .unwrap();
        }
        for i in 100..124u64 {
            if i % 3 != 0 {
                let k = format!("fresh-{i:03}");
                shard2.remove(0xB000 + i, k.as_bytes(), 3, false).unwrap();
            }
        }
        let _ = shard2.prune_dirty(4, &[], true);
        assert_ne!(shard2.arena.survivor_head, Some(initial_surv));
        assert!(shard2.arena.pick_victim_segment(true).is_none());
    }

    #[test]
    fn shard_oom_leaves_table_and_history_unmodified() {
        let pool = SegmentPool::new();
        let mut shard = ShardTable::with_capacity(64, 0, Arc::clone(&pool));

        // Fill one 64 KiB segment nearly full (~60 KiB) with 15 x 4 KiB records.
        let v4k = vec![0x21u8; 4000];
        for i in 0..15u64 {
            let k = format!("oom-{i:02}");
            shard
                .put(0xF000 + i, 1, k.as_bytes(), &v4k, 0, 0, false)
                .unwrap();
        }
        assert_eq!(shard.arena.seg_count, 1);

        // With alloc failing, a cross-epoch overwrite that requires > remaining headroom
        // must fail cleanly with NoMemory without mutating live_len, retained_count, or value.
        let v8k = vec![0x99u8; 8000];
        let live_before = shard.live_len;
        let retained_before = shard.retained_count;
        let old_len_before = shard.old_versions.len();

        pool.set_fail_alloc(true);
        assert!(matches!(
            shard.put(0xF000, 2, b"oom-00", &v8k, 1, 0, false),
            Err(Error::NoMemory)
        ));
        assert_eq!(shard.live_len, live_before);
        assert_eq!(shard.retained_count, retained_before);
        assert_eq!(shard.old_versions.len(), old_len_before);
        let idx = shard.find_slot(0xF000, b"oom-00").unwrap();
        let e = shard.slots[idx].as_ref().unwrap();
        assert_eq!(shard.latest_tagged(e), Some((1, v4k.as_slice())));
        assert_eq!(e.prev, NO_OLD_VERSION);

        // Cross-epoch remove needing > remaining headroom must also fail cleanly without mutating.
        // Fill the remaining ~4 KiB first so the next remove needs a rollover.
        pool.set_fail_alloc(false);
        let v3k = vec![0x33u8; 3200];
        shard.put(0xF100, 1, b"pad", &v3k, 0, 0, false).unwrap();
        assert_eq!(shard.arena.seg_count, 1);
        let live_before_rm = shard.live_len;
        let retained_before_rm = shard.retained_count;
        pool.set_fail_alloc(true);
        assert!(matches!(
            shard.remove(0xF000, b"oom-00", 1, false),
            Err(Error::NoMemory)
        ));
        assert_eq!(shard.live_len, live_before_rm);
        assert_eq!(shard.retained_count, retained_before_rm);
        let e = shard.slots[idx].as_ref().unwrap();
        assert_eq!(shard.latest_tagged(e), Some((1, v4k.as_slice())));
    }

    #[test]
    fn dense_bulk_load_short_circuits_victim_selection_without_missing_boundary_victims() {
        let pool = SegmentPool::new();
        let mut shard = ShardTable::with_capacity(256, 0, Arc::clone(&pool));
        // Bulk load 64 dense segments with zero dead bytes.
        let v4k = vec![0x12u8; 4064];
        for i in 0..1024u64 {
            let k = format!("bulk-{i:04}");
            shard
                .put(0xD000 + i, 0, k.as_bytes(), &v4k, 0, 0, false)
                .unwrap();
        }
        assert!(shard.arena.seg_count >= 64);
        assert_eq!(shard.arena.total_used_bytes, shard.arena.total_live_bytes);
        assert!(shard.arena.pick_victim_segment(false).is_none());
        assert!(shard.arena.pick_victim_segment(true).is_none());

        // Delete 9 of the 16 keys in the first closed segment (~36 KiB dead > 16 KiB floor)
        // and verify foreground victim selection still finds it.
        for i in 0..9u64 {
            let k = format!("bulk-{i:04}");
            shard.remove(0xD000 + i, k.as_bytes(), 0, true).unwrap();
        }
        assert!(shard.arena.pick_victim_segment(false).is_some());
    }
}
