//! `mmap`-backed 64 KiB segment pool for shard-owned payload arenas.
//!
//! Design:
//! - Allocates virtual memory in 4 MiB chunks (64 x 64 KiB segments) so even a 100 GiB
//!   database stays well below Linux's default `vm.max_map_count` (65,530).
//! - Sets `MADV_NOHUGEPAGE` on Linux so small shards fault only the 4 KiB pages they write
//!   rather than triggering 2 MiB Transparent Huge Page fault amplification.
//! - Returned segments bypass the system allocator: up to `MAX_WARM_SEGMENTS` stay warm for
//!   zero-syscall reuse, excess segments release physical pages back to the OS via `madvise`
//!   (`MADV_DONTNEED` on Linux, `MADV_FREE` on macOS) outside the pool lock, and fully cold
//!   4 MiB chunks above `MIN_RETAINED_CHUNKS` are unmapped in O(1) time via `munmap`.
//! - All arena `unsafe` memory/OS calls are isolated in this leaf module; `src/map.rs` stays 100% safe Rust.

use std::ops::{Deref, DerefMut};
use std::ptr::NonNull;
#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::error::{Error, Result};

/// Fixed size of each payload segment leased to a shard (64 KiB).
pub const SEGMENT_BYTES: usize = 64 * 1024;
/// Maximum single aligned record size stored inside a 64 KiB segment (32 KiB).
/// Larger records (up to `format::MAX_CHUNK_BYTES`, 4 MiB) use a fallback allocation.
pub const MAX_SEGMENT_RECORD_BYTES: usize = 32 * 1024;

#[cfg(not(miri))]
const SEGS_PER_CHUNK: usize = 64;
#[cfg(not(miri))]
const CHUNK_BYTES: usize = SEGS_PER_CHUNK * SEGMENT_BYTES;
/// Warm segment cache kept faulted across the whole database (128 * 64 KiB = 8 MiB max).
#[cfg(not(miri))]
const MAX_WARM_SEGMENTS: usize = 128;
/// Keep at least this many total 4 MiB chunks mapped before unmapping a fully cold chunk.
#[cfg(not(miri))]
const MIN_RETAINED_CHUNKS: usize = 1;

#[cfg(not(miri))]
#[derive(Clone, Copy, Debug)]
struct SegRef {
    chunk_id: u32,
    slot: u8,
}

/// Every slot `0..64` is in exactly one state: checked out, warm (`warm_mask`), or cold
/// (`cold_mask`), with `(warm_mask & cold_mask) == 0` and
/// `checked_out + warm_mask.count_ones() + cold_mask.count_ones() == 64`.
#[cfg(not(miri))]
struct Chunk {
    base: NonNull<u8>,
    checked_out: u8,
    warm_mask: u64,
    cold_mask: u64,
    in_cold_list: bool,
}

// SAFETY: `Chunk::base` points to an anonymous `mmap` region owned exclusively by `SegmentPool`
// and accessed only under `PoolState` synchronization or via exclusively-owned `Segment` handles.
#[cfg(not(miri))]
unsafe impl Send for Chunk {}

#[cfg(not(miri))]
struct PoolState {
    chunks: Vec<Option<Chunk>>,
    free_chunk_ids: Vec<u32>,
    live_chunks: usize,
    warm_free: Vec<SegRef>,
    /// Chunk IDs that may have `cold_mask != 0`. Unmapped chunks are skipped lazily in O(1)
    /// when popped, avoiding O(N^2) linear scans under the pool mutex.
    cold_chunks: Vec<u32>,
}

/// Shared pool of fungible 64 KiB [`Segment`]s shared by all shards in a `ShardedMap`.
pub struct SegmentPool {
    #[cfg(not(miri))]
    state: Mutex<PoolState>,
    checked_out: AtomicUsize,
    mapped_chunks: AtomicUsize,
    madvise_count: AtomicU64,
    #[cfg(test)]
    fail_alloc: AtomicBool,
}

impl SegmentPool {
    /// Create an empty segment pool (allocates zero memory until the first shard writes).
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            #[cfg(not(miri))]
            state: Mutex::new(PoolState {
                chunks: Vec::new(),
                free_chunk_ids: Vec::new(),
                live_chunks: 0,
                warm_free: Vec::new(),
                cold_chunks: Vec::new(),
            }),
            checked_out: AtomicUsize::new(0),
            mapped_chunks: AtomicUsize::new(0),
            madvise_count: AtomicU64::new(0),
            #[cfg(test)]
            fail_alloc: AtomicBool::new(false),
        })
    }

    #[cfg(test)]
    pub(crate) fn set_fail_alloc(&self, fail: bool) {
        self.fail_alloc.store(fail, Ordering::Release);
    }

    /// Number of 64 KiB segments currently checked out to shards.
    #[inline]
    #[allow(dead_code)]
    pub fn checked_out_segments(&self) -> usize {
        self.checked_out.load(Ordering::Relaxed)
    }

    /// Number of 4 MiB `mmap` chunks currently mapped.
    #[inline]
    #[allow(dead_code)]
    pub fn mapped_chunks(&self) -> usize {
        self.mapped_chunks.load(Ordering::Relaxed)
    }

    /// Total `madvise` page-release calls issued when returning segments to the OS.
    #[inline]
    #[allow(dead_code)]
    pub fn madvise_count(&self) -> u64 {
        self.madvise_count.load(Ordering::Relaxed)
    }

    /// Lease one 64 KiB [`Segment`].
    #[cfg(miri)]
    pub fn alloc(self: &Arc<Self>) -> Result<Segment> {
        #[cfg(test)]
        if self.fail_alloc.load(Ordering::Acquire) {
            return Err(Error::NoMemory);
        }
        self.checked_out.fetch_add(1, Ordering::Relaxed);
        Ok(Segment {
            pool: Arc::clone(self),
            buf: vec![0u8; SEGMENT_BYTES].into_boxed_slice(),
        })
    }

    /// Lease one 64 KiB [`Segment`].
    #[cfg(not(miri))]
    pub fn alloc(self: &Arc<Self>) -> Result<Segment> {
        #[cfg(test)]
        if self.fail_alloc.load(Ordering::Acquire) {
            return Err(Error::NoMemory);
        }
        // Fast path: pop a warm or cold segment from existing mapped chunks.
        {
            let mut st = self.state.lock().unwrap();
            if let Some(sr) = st.warm_free.pop() {
                let c = st.chunks[sr.chunk_id as usize].as_mut().unwrap();
                let bit = 1u64 << sr.slot;
                debug_assert_ne!(c.warm_mask & bit, 0);
                c.warm_mask &= !bit;
                c.checked_out += 1;
                // SAFETY: `sr.slot < SEGS_PER_CHUNK`, so `[ptr, ptr + SEGMENT_BYTES)` stays
                // within the live `CHUNK_BYTES` mapping; incrementing `checked_out` transfers
                // exclusive ownership of this slot and pins the chunk against `munmap`.
                let ptr = unsafe {
                    NonNull::new_unchecked(
                        c.base.as_ptr().add(usize::from(sr.slot) * SEGMENT_BYTES),
                    )
                };
                self.checked_out.fetch_add(1, Ordering::Relaxed);
                return Ok(Segment {
                    pool: Arc::clone(self),
                    ptr,
                    chunk_id: sr.chunk_id,
                    slot: sr.slot,
                });
            }
            while let Some(&chunk_id) = st.cold_chunks.last() {
                let Some(c) = st.chunks[chunk_id as usize].as_mut() else {
                    // Chunk was unmapped lazily.
                    st.cold_chunks.pop();
                    continue;
                };
                if c.cold_mask == 0 {
                    c.in_cold_list = false;
                    st.cold_chunks.pop();
                    continue;
                }
                let slot = c.cold_mask.trailing_zeros() as u8;
                let bit = 1u64 << slot;
                c.cold_mask &= !bit;
                c.checked_out += 1;
                // SAFETY: `slot < SEGS_PER_CHUNK`, so `[ptr, ptr + SEGMENT_BYTES)` stays within
                // the live `CHUNK_BYTES` mapping; incrementing `checked_out` transfers exclusive
                // ownership of this slot and pins the chunk against `munmap`.
                let ptr = unsafe {
                    NonNull::new_unchecked(c.base.as_ptr().add(usize::from(slot) * SEGMENT_BYTES))
                };
                if c.cold_mask == 0 {
                    c.in_cold_list = false;
                    st.cold_chunks.pop();
                }
                self.checked_out.fetch_add(1, Ordering::Relaxed);
                return Ok(Segment {
                    pool: Arc::clone(self),
                    ptr,
                    chunk_id,
                    slot,
                });
            }
        }

        // Slow path: `mmap` a new 4 MiB chunk outside the pool mutex.
        let base = mmap_anon(CHUNK_BYTES)?;
        let (chunk_id, ptr) = {
            let mut st = self.state.lock().unwrap();
            let chunk_id = if let Some(id) = st.free_chunk_ids.pop() {
                id
            } else {
                let Ok(id) = u32::try_from(st.chunks.len()) else {
                    drop(st);
                    munmap_anon(base, CHUNK_BYTES);
                    return Err(Error::NoMemory);
                };
                st.chunks.push(None);
                id
            };
            // Slot 0 is checked out immediately; slots 1..64 start cold (untouched virtual pages).
            st.chunks[chunk_id as usize] = Some(Chunk {
                base,
                checked_out: 1,
                warm_mask: 0,
                cold_mask: !1u64,
                in_cold_list: true,
            });
            st.live_chunks += 1;
            st.cold_chunks.push(chunk_id);
            self.mapped_chunks.fetch_add(1, Ordering::Relaxed);
            self.checked_out.fetch_add(1, Ordering::Relaxed);
            (chunk_id, base)
        };

        Ok(Segment {
            pool: Arc::clone(self),
            ptr,
            chunk_id,
            slot: 0,
        })
    }

    #[cfg(not(miri))]
    fn release(&self, ptr: NonNull<u8>, chunk_id: u32, slot: u8) {
        let bit = 1u64 << slot;
        // Try fast warm-cache return without any syscall.
        {
            // Return cleanly on poisoned mutex so `Segment::drop` never double-panics.
            let Ok(mut st) = self.state.lock() else {
                return;
            };
            if st.warm_free.len() < MAX_WARM_SEGMENTS {
                let c = st.chunks[chunk_id as usize].as_mut().unwrap();
                debug_assert_eq!(c.warm_mask & bit, 0);
                debug_assert_eq!(c.cold_mask & bit, 0);
                c.checked_out -= 1;
                c.warm_mask |= bit;
                st.warm_free.push(SegRef { chunk_id, slot });
                self.checked_out.fetch_sub(1, Ordering::Relaxed);
                return;
            }
        }

        // Release physical pages back to OS outside the mutex while `checked_out` still pins
        // the chunk and prevents reuse of this slot.
        madvise_release(ptr, SEGMENT_BYTES);
        self.madvise_count.fetch_add(1, Ordering::Relaxed);

        let mut unmap_base: Option<NonNull<u8>> = None;
        {
            // Return cleanly on poisoned mutex so `Segment::drop` never double-panics.
            let Ok(mut st) = self.state.lock() else {
                return;
            };
            let live_chunks = st.live_chunks;
            let (will_unmap, need_push_cold) = {
                let c = st.chunks[chunk_id as usize].as_mut().unwrap();
                debug_assert_eq!(c.warm_mask & bit, 0);
                debug_assert_eq!(c.cold_mask & bit, 0);
                c.checked_out -= 1;
                c.cold_mask |= bit;
                let can_unmap = c.checked_out == 0 && c.warm_mask == 0 && c.cold_mask == u64::MAX;
                let will_unmap = can_unmap && live_chunks > MIN_RETAINED_CHUNKS;
                let push_cold = !will_unmap && !c.in_cold_list;
                if push_cold {
                    c.in_cold_list = true;
                }
                (will_unmap, push_cold)
            };
            self.checked_out.fetch_sub(1, Ordering::Relaxed);

            if will_unmap {
                let chunk = st.chunks[chunk_id as usize].take().unwrap();
                st.live_chunks -= 1;
                st.free_chunk_ids.push(chunk_id);
                self.mapped_chunks.fetch_sub(1, Ordering::Relaxed);
                unmap_base = Some(chunk.base);
            } else if need_push_cold {
                st.cold_chunks.push(chunk_id);
            }
        }

        if let Some(base) = unmap_base {
            munmap_anon(base, CHUNK_BYTES);
        }
    }
}

#[cfg(not(miri))]
impl Drop for SegmentPool {
    fn drop(&mut self) {
        let poisoned = self.state.is_poisoned();
        let st = self.state.get_mut().unwrap_or_else(|e| e.into_inner());
        for chunk in st.chunks.drain(..).flatten() {
            debug_assert!(poisoned || chunk.checked_out == 0);
            munmap_anon(chunk.base, CHUNK_BYTES);
        }
    }
}

/// Exclusively-owned 64 KiB payload segment leased from [`SegmentPool`].
///
/// Automatically returns its memory to the pool on drop.
pub struct Segment {
    pool: Arc<SegmentPool>,
    #[cfg(miri)]
    buf: Box<[u8]>,
    #[cfg(not(miri))]
    ptr: NonNull<u8>,
    #[cfg(not(miri))]
    chunk_id: u32,
    #[cfg(not(miri))]
    slot: u8,
}

// SAFETY: A `Segment` holds exclusive ownership of its disjoint 64 KiB slice until `Drop`.
#[cfg(not(miri))]
unsafe impl Send for Segment {}
// SAFETY: Shared references `&Segment` only yield `&[u8]` (no interior mutability).
#[cfg(not(miri))]
unsafe impl Sync for Segment {}

impl Deref for Segment {
    type Target = [u8];

    #[inline(always)]
    fn deref(&self) -> &[u8] {
        #[cfg(miri)]
        {
            &self.buf
        }
        #[cfg(not(miri))]
        {
            // SAFETY: `self.ptr` points to an exclusively-owned, OS-initialized (anonymous `mmap` /
            // `madvise`) `SEGMENT_BYTES` mapping kept alive by `self.pool` and `checked_out > 0`.
            unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), SEGMENT_BYTES) }
        }
    }
}

impl DerefMut for Segment {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut [u8] {
        #[cfg(miri)]
        {
            &mut self.buf
        }
        #[cfg(not(miri))]
        {
            // SAFETY: `&mut self` guarantees exclusive access to this OS-initialized `SEGMENT_BYTES` mapping.
            unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), SEGMENT_BYTES) }
        }
    }
}

impl Drop for Segment {
    fn drop(&mut self) {
        #[cfg(miri)]
        {
            self.pool.checked_out.fetch_sub(1, Ordering::Relaxed);
        }
        #[cfg(not(miri))]
        {
            self.pool.release(self.ptr, self.chunk_id, self.slot);
        }
    }
}

#[cfg(not(miri))]
fn mmap_anon(len: usize) -> Result<NonNull<u8>> {
    // SAFETY: Standard anonymous private `mmap` requesting `len` bytes with no file descriptor.
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    if ptr == libc::MAP_FAILED {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ENOMEM) {
            return Err(Error::NoMemory);
        }
        return Err(Error::Io(err));
    }
    #[cfg(target_os = "linux")]
    {
        // Prevent 2 MiB Transparent Huge Page fault amplification on small/partially-filled shards.
        // SAFETY: `ptr..ptr+len` is the live page-aligned mapping returned by `mmap`.
        let _ = unsafe { libc::madvise(ptr, len, libc::MADV_NOHUGEPAGE) };
    }
    NonNull::new(ptr.cast::<u8>()).ok_or(Error::NoMemory)
}

#[cfg(not(miri))]
fn munmap_anon(base: NonNull<u8>, len: usize) {
    // SAFETY: `base` and `len` were returned by `mmap_anon` and no live `Segment` references them.
    let rc = unsafe { libc::munmap(base.as_ptr().cast(), len) };
    debug_assert_eq!(rc, 0, "munmap failed");
}

#[cfg(not(miri))]
fn madvise_release(ptr: NonNull<u8>, len: usize) {
    #[cfg(target_os = "linux")]
    let advice = libc::MADV_DONTNEED;
    #[cfg(target_os = "macos")]
    let advice = libc::MADV_FREE;
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let advice = libc::MADV_DONTNEED;

    // SAFETY: `ptr..ptr+len` is page-aligned (`SEGMENT_BYTES` = 64 KiB) within a live `mmap`
    // chunk and exclusively owned by the caller while `checked_out > 0`.
    let _ = unsafe { libc::madvise(ptr.as_ptr().cast(), len, advice) };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_pool_alloc_recycle_madvise_and_chunk_unmap() {
        let pool = SegmentPool::new();
        assert_eq!(pool.checked_out_segments(), 0);
        assert_eq!(pool.mapped_chunks(), 0);

        // Allocate 192 segments (3 chunks of 64), write distinct patterns to each.
        let mut segs = Vec::with_capacity(192);
        for i in 0..192usize {
            let mut seg = pool.alloc().unwrap();
            assert_eq!(seg.len(), SEGMENT_BYTES);
            seg[0] = i as u8;
            seg[SEGMENT_BYTES - 1] = (i as u8).wrapping_mul(3);
            segs.push(seg);
        }
        assert_eq!(pool.checked_out_segments(), 192);
        #[cfg(not(miri))]
        assert_eq!(pool.mapped_chunks(), 3);

        for (i, seg) in segs.iter().enumerate() {
            assert_eq!(seg[0], i as u8);
            assert_eq!(seg[SEGMENT_BYTES - 1], (i as u8).wrapping_mul(3));
        }

        // Dropping all 192 keeps MAX_WARM_SEGMENTS (128) warm and releases the rest via madvise.
        drop(segs);
        assert_eq!(pool.checked_out_segments(), 0);
        #[cfg(not(miri))]
        assert!(pool.madvise_count() >= 64);

        // Allocate 256 segments (4 chunks), then drop to exercise O(1) cold_chunks unmapping.
        let mut segs2 = Vec::with_capacity(256);
        for _ in 0..256 {
            segs2.push(pool.alloc().unwrap());
        }
        assert_eq!(pool.checked_out_segments(), 256);
        drop(segs2);
        assert_eq!(pool.checked_out_segments(), 0);
        #[cfg(not(miri))]
        assert!(pool.mapped_chunks() <= 3);
    }

    #[test]
    fn segment_pool_concurrent_stress() {
        let pool = SegmentPool::new();
        let barrier = std::sync::Barrier::new(8);
        std::thread::scope(|s| {
            for t in 0..8usize {
                let p = Arc::clone(&pool);
                let b = &barrier;
                s.spawn(move || {
                    // Synchronize all 8 threads while each holds 32 segments (256 total >
                    // MAX_WARM_SEGMENTS = 128) so concurrent madvise_release, cold_chunks
                    // reuse, and chunk munmap deterministically run every round.
                    for round in 0..8usize {
                        let mut held = Vec::with_capacity(32);
                        for j in 0..32usize {
                            let mut seg = p.alloc().unwrap();
                            let marker = ((t * 31) ^ (round * 17) ^ j) as u8;
                            seg[0] = marker;
                            seg[4096] = marker.wrapping_add(1);
                            held.push((seg, marker));
                        }
                        b.wait();
                        for (seg, marker) in &held {
                            assert_eq!(seg[0], *marker);
                            assert_eq!(seg[4096], marker.wrapping_add(1));
                        }
                        drop(held);
                    }
                });
            }
        });
        assert_eq!(pool.checked_out_segments(), 0);
        #[cfg(not(miri))]
        assert!(pool.madvise_count() > 0);
    }
}
