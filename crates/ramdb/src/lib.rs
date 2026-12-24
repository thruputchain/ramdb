//! `ramdb`: Embedded, persistent, RAM-resident hash key-value store with batched
//! durable WAL writes, consistent committed-version reads, and online full snapshots.
//!
//! # Concurrency Model
//! - Single write coordinator owning `&mut Database`.
//! - Parallel writes inside a scoped [`Epoch`] via per-worker [`Writer`] handles (`Send`, `!Sync`).
//! - Concurrent reads without a global mutex via [`Reader`] (latest committed state) or pinned
//!   [`ReadView`] (consistent multi-key point-in-time snapshot at an exact committed LSN).
//! - Online full snapshots via [`Database::sync_and_snapshot`] backed directly by [`ReadView`].
//!
//! # Quick Start
//!
//! ```
//! use std::thread;
//! use ramdb::{Config, Database};
//!
//! # fn main() -> ramdb::Result<()> {
//! # let dir = std::env::temp_dir().join(format!("ramdb-doctest-{}", std::process::id()));
//! # std::fs::create_dir(&dir)?;
//! let mut db = Database::open(&dir, Config::default())?;
//! let reader = db.reader();
//!
//! let epoch = db.begin_epoch();
//! thread::scope(|s| {
//!     for shard in 0..4u64 {
//!         let mut writer = epoch.writer();
//!         s.spawn(move || {
//!             for i in 0..100u64 {
//!                 let k = (shard * 100 + i).to_le_bytes();
//!                 writer.put(&k, b"value").unwrap();
//!             }
//!         });
//!     }
//! });
//!
//! // Uncommitted writes are invisible to `reader` until `sync()` completes.
//! assert_eq!(reader.get(&0u64.to_le_bytes()), None);
//!
//! let (lsn, snap) = epoch.sync_and_snapshot()?;
//! assert_eq!(lsn, 1);
//!
//! // Pin a consistent multi-key view at the committed LSN.
//! let view = reader.snapshot();
//! assert_eq!(view.lsn(), 1);
//! assert_eq!(view.get(&0u64.to_le_bytes()).as_deref(), Some(b"value".as_slice()));
//!
//! let stats = snap.wait()?;
//! assert_eq!(stats.end_lsn, 1);
//! assert_eq!(stats.items, 400);
//! # drop(view);
//! # drop(reader);
//! # drop(db);
//! # let _ = std::fs::remove_dir_all(&dir);
//! # Ok(())
//! # }
//! ```

#![warn(missing_docs)]

pub(crate) mod arena;
#[cfg(test)]
mod crash_sim;
pub mod crc32c;
pub mod error;
#[cfg(test)]
mod fault_sweep;
pub mod format;
pub mod live;
pub(crate) mod map;
#[cfg(test)]
mod model_fuzz;
pub(crate) mod os;
pub mod recovery;
#[cfg(test)]
mod sched_fuzz;
pub(crate) mod siphash;
pub(crate) mod snapshot;
#[cfg(test)]
pub(crate) mod sync_point;
pub(crate) mod version;
pub(crate) mod wal;

use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub use error::{Error, Result};
pub use format::DEFAULT_MAX_ITEM_BYTES;
pub use map::MemoryStats;
pub use recovery::{TornTailReason, VerifyReport};
pub use snapshot::{SnapshotStats, SnapshotWriter};
pub use wal::SyncStats;

use map::ShardedMap;
use os::{DirLock, create_dir_all_durable};
use snapshot::write_snapshot_from_view;
use version::VersionTracker;
use wal::WalWriter;

const DEFAULT_WAL_FILE_THRESHOLD: u64 = 128 * 1024 * 1024;
const WAL_CLEANUP_RATIO: u64 = 4;
const PARALLEL_APPLY_MIN_OPS: usize = 64;
const MAX_APPLY_WORKERS: usize = 32;
const GC_OOM_RETRY_INITIAL: Duration = Duration::from_millis(50);
const GC_OOM_RETRY_MAX: Duration = Duration::from_secs(5);

/// Configuration for opening a `Database`.
#[derive(Clone, Debug)]
pub struct Config {
    /// Initial total item capacity hint distributed across `lock_shards` (rounded up per shard
    /// to a power-of-two slot table sized for 7/8 max load; max `2^32`).
    pub initial_buckets: usize,
    /// Number of lock shards (must be a power of 2 up to 65,536; default `(cores * 16).next_power_of_two().clamp(256, 1024)`).
    ///
    /// Each populated shard leases at least one 64 KiB `fresh_head` segment (and up to a second
    /// 64 KiB `survivor_head` after cleaning), creating a post-churn allocation floor of roughly
    /// `lock_shards * 64..=128 KiB` regardless of live dataset size. Small embedded databases can
    /// set a lower value (e.g. `64`); large high-core workloads can set `2048` or `4096`.
    pub lock_shards: usize,
    /// Number of WAL write heads (must be a power of 2 up to 65,536; default 8..=64).
    pub write_heads: usize,
    /// Roll over to a new `.log` file after reaching this many bytes.
    pub wal_file_threshold: u64,
    /// Flush a write head's records to the WAL thread once it accumulates this many bytes
    /// (0 disables write-ahead and buffers up to the default chunk size or `sync()`).
    pub wal_write_ahead_bytes: usize,
    /// On Linux, start disk writeback of WAL bytes written ahead of `sync()` once this many are
    /// pending (`sync_file_range(SYNC_FILE_RANGE_WRITE)`), so the device transfer overlaps the
    /// put phase. Applies to every chunk the WAL thread writes before the commit frame, including
    /// the 256 KiB chunks sealed when `wal_write_ahead_bytes` is 0. Durability still comes from
    /// the commit's `fdatasync`. The calls run on their own thread (`ramdb-wal-wb`), so the WAL
    /// thread never waits for a call that blocks while the device queue is full.
    /// Opening the database makes one call first and fails if it does, for example with
    /// `ENOSYS`/`EPERM` from a sandbox that denies it: leave it at 0 there. After that, a
    /// failed call is counted in [`DbStats::wal_writeback_errors`] and skipped. It only loses
    /// the head start: the commit's `fdatasync` writes the same bytes and reports any
    /// writeback error the filesystem recorded.
    /// No effect on other platforms. 0 (the default) disables and starts no thread.
    ///
    /// Off by default: on a bandwidth-bound device it lowers the median commit, but commits
    /// that run beside a full snapshot had a slightly slower tail with it on. See
    /// `docs/benchmarks.md#block-commits-beside-snapshots`. 1 MiB is the value measured there.
    pub wal_writeback_bytes: usize,
    /// Collect per-phase [`SyncStats`] and keep the last 128 samples in memory.
    pub collect_sync_stats: bool,
    /// On macOS: `true` (default) uses `fcntl(F_FULLFSYNC)` for power-loss durability;
    /// `false` uses `fsync(2)` (useful for benchmarks without power-loss durability).
    /// Ignored on Linux (`fdatasync(2)`) and other Unix platforms (`fsync(2)`).
    pub full_fsync: bool,
    /// Write-path logical maximum item size enforced on `put`, `put_tagged`,
    /// `SnapshotWriter::put`, and `SnapshotWriter::put_tagged`
    /// (`24 + key_len + val_len <= max_item_bytes`). Recovery and `verify()` accept any valid
    /// on-disk record up to the hard format ceiling (`format::MAX_CHUNK_BYTES`).
    pub max_item_bytes: usize,
    /// Optional minimum LSN that background and post-snapshot cleanup must keep recoverable
    /// via [`Database::open_at_lsn`] or [`Database::open_truncate`] (`None` disables the floor).
    pub min_retained_lsn: Option<u64>,
    /// Maximum worker threads used during parallel recovery and verification (`0` = auto up to 16;
    /// `1` forces single-threaded inline recovery/verification; non-zero values are capped at 64
    /// and rounded down to a power of 2).
    pub recovery_threads: usize,
}

impl Default for Config {
    fn default() -> Self {
        let cores = thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        let lock_shards = (cores * 16).next_power_of_two().clamp(256, 1024);
        let write_heads = (cores * 2).next_power_of_two().clamp(8, 64);
        Self {
            initial_buckets: 1 << 16,
            lock_shards,
            write_heads,
            wal_file_threshold: DEFAULT_WAL_FILE_THRESHOLD,
            wal_write_ahead_bytes: 16 * 1024,
            wal_writeback_bytes: 0,
            collect_sync_stats: false,
            full_fsync: true,
            max_item_bytes: DEFAULT_MAX_ITEM_BYTES,
            min_retained_lsn: None,
            recovery_threads: 0,
        }
    }
}

impl Config {
    /// Returns `true` if a non-empty key (`<= u16::MAX` bytes) and value fit within
    /// `self.max_item_bytes`.
    pub const fn item_fits(&self, key_len: usize, val_len: usize) -> bool {
        format::item_fits(key_len, val_len, self.max_item_bytes)
    }

    fn validate(&self) -> Result<()> {
        const MAX_PARTITIONS: usize = 65_536;
        for (name, count) in [
            ("lock_shards", self.lock_shards),
            ("write_heads", self.write_heads),
        ] {
            if !count.is_power_of_two() || count > MAX_PARTITIONS {
                return Err(Error::invalid(format!(
                    "{name} must be a power of 2 in 1..={MAX_PARTITIONS}"
                )));
            }
        }
        if self.wal_file_threshold == 0 {
            return Err(Error::invalid("wal_file_threshold must be > 0"));
        }
        if self.initial_buckets > (1usize << 32) {
            return Err(Error::invalid(
                "initial_buckets exceeds supported limit (2^32)",
            ));
        }
        let per_shard_items = self.initial_buckets / self.lock_shards;
        let per_shard_slots = per_shard_items
            .checked_mul(8)
            .and_then(|n| (n / 7).checked_add(1))
            .and_then(|n| n.max(16).checked_next_power_of_two());
        if per_shard_slots.is_none_or(|cap| cap >= (1usize << 31)) {
            return Err(Error::invalid(
                "initial_buckets / lock_shards exceeds per-shard slot limit",
            ));
        }
        if self.max_item_bytes <= 24 || self.max_item_bytes > format::MAX_CHUNK_BYTES {
            return Err(Error::invalid(format!(
                "max_item_bytes must be in 25..={}",
                format::MAX_CHUNK_BYTES
            )));
        }
        Ok(())
    }
}

/// Independent samples of the segment arenas, hash shards and database directory.
#[derive(Debug)]
pub struct StorageStats {
    /// Memory use across shards and the shared pool.
    pub memory: MemoryStats,
    /// Live item counts in shard order, including pending writes.
    pub shard_items: Vec<usize>,
    /// Snapshot files present on disk in ascending end LSN order.
    pub snapshots: Vec<recovery::SnapshotFile>,
    /// WAL files in ascending start LSN order.
    pub wals: Vec<recovery::WalFile>,
}

/// Snapshot of runtime statistics exposed by [`Database::stats`].
#[derive(Clone, Debug, Default)]
pub struct DbStats {
    /// Number of currently live key-value items (including uncommitted epoch writes).
    pub items: usize,
    /// Latest durably committed exclusive LSN.
    pub current_lsn: u64,
    /// Highest exclusive LSN durably covered by a completed full snapshot (`0` if none).
    pub max_snapshot_end_lsn: u64,
    /// Lowest LSN still recoverable via [`Database::open_at_lsn`] or [`Database::open_truncate`].
    pub oldest_recoverable_lsn: u64,
    /// Minimum LSN currently pinned against cleanup via [`Config::min_retained_lsn`] or
    /// [`Database::set_min_retained_lsn`], if any.
    pub min_retained_lsn: Option<u64>,
    /// Total payload bytes written to WAL files since this database handle was opened.
    pub wal_bytes_written: u64,
    /// Payload bytes currently queued for the background WAL writer thread.
    pub wal_bytes_queued: usize,
    /// Early-writeback calls ([`Config::wal_writeback_bytes`]) that failed since open. They do
    /// not fail a commit: its `fdatasync` reports any writeback error the filesystem recorded.
    pub wal_writeback_errors: u64,
    /// Total bytes written across completed snapshots since open.
    pub snapshot_bytes_written: u64,
    /// Whether an asynchronous full snapshot is currently running.
    pub snapshot_in_progress: bool,
    /// Total number of failed background snapshot attempts since open (excludes
    /// [`Error::Busy`] when a snapshot was already running).
    pub snapshot_failures: u64,
    /// Error message from the most recent snapshot attempt if it failed (excluding
    /// [`Error::Busy`]); cleared to `None` when a subsequent snapshot succeeds.
    pub last_snapshot_error: Option<String>,
    /// Number of active pinned [`ReadView`] handles (including an in-flight snapshot view).
    pub active_read_views: usize,
    /// Lowest committed LSN pinned by any active [`ReadView`], if any.
    pub oldest_active_view_lsn: Option<u64>,
    /// Number of historical MVCC version nodes and retained tombstone heads in memory.
    pub retained_old_versions: usize,
    /// Trailing WAL bytes truncated from a torn or corrupt final tail during [`Database::open`]
    /// (`0` after a clean open or [`Database::open_truncate`]).
    pub torn_tail_bytes_truncated: u64,
    /// Reason why trailing WAL bytes were truncated during [`Database::open`],
    /// or `None` when recovery did not truncate a tail.
    pub torn_tail_reason: Option<TornTailReason>,
}

struct BgState {
    cleanup_requested: bool,
    force_cleanup_requested: bool,
    gc_requested: bool,
    #[cfg(test)]
    gc_paused: bool,
    stop: bool,
    #[cfg(test)]
    busy: bool,
    #[cfg(test)]
    exited: bool,
}

struct RetentionState {
    max_snapshot_end_lsn: u64,
    min_retained_lsn: Option<u64>,
}

impl RetentionState {
    #[inline]
    fn effective_cleanup_bound(&self) -> u64 {
        match self.min_retained_lsn {
            Some(pin) => self.max_snapshot_end_lsn.min(pin),
            None => self.max_snapshot_end_lsn,
        }
    }
}

struct SnapshotFailureState {
    failures: u64,
    last_error: Option<String>,
}

#[cfg(test)]
pub(crate) type SnapshotGate = Arc<(Mutex<(bool, bool)>, Condvar)>;

pub(crate) struct Inner {
    dir: PathBuf,
    cfg: Config,
    map: Arc<ShardedMap>,
    tracker: Arc<VersionTracker>,
    wal: WalWriter,

    snapshot_running: AtomicBool,
    /// Guarded by `cleanup_mu`; set after a failed cleanup so the next pass syncs the directory
    /// before unlinking additional files.
    cleanup_dir_sync_dirty: AtomicBool,
    /// Lock order: `cleanup_mu -> retention`.
    retention: Mutex<RetentionState>,
    oldest_recoverable_lsn: AtomicU64,
    wal_bytes_at_open: u64,
    covered_wal_bytes: AtomicU64,
    last_snapshot_bytes: AtomicU64,
    snap_bytes_out: AtomicU64,
    consecutive_snapshot_failures: AtomicU64,
    last_snapshot_failed_wal_bytes: AtomicU64,
    snapshot_failure_state: Mutex<SnapshotFailureState>,
    torn_tail_bytes_truncated: u64,
    torn_tail_reason: Option<TornTailReason>,
    /// Set to `true` by `begin_epoch` and cleared by `Epoch::sync`, `Epoch::sync_and_snapshot`,
    /// or `Epoch::drop`. If still `true` when `&mut Database` is re-acquired, an `Epoch` was
    /// leaked via `mem::forget`.
    epoch_open: AtomicBool,
    /// Set to `true` once a mutation enters a WAL head/shard; reset by `Database::begin_epoch`
    /// and `Database::sync`, and swapped/restored around `Database::apply_parallel`.
    epoch_mutated: AtomicBool,
    /// Set to `true` if a dirty [`Epoch`] is dropped/forgotten or a mutating
    /// [`Database::apply_parallel`] (including [`Database::apply_partitions`]) call aborts early
    /// (sticky fail-stop).
    epoch_poisoned: AtomicBool,

    bg_wakeup: Arc<(Mutex<BgState>, Condvar)>,
    /// Serializes GC sweeps between `ramdb-bg` and manual `Database::collect_garbage()` so a
    /// stale watermark sweep cannot race a fresh unpin notification and swallow a dirty bit.
    gc_sweep_mu: Mutex<()>,
    /// Serializes obsolete WAL/snapshot cleanup and `oldest_recoverable_lsn` updates between
    /// the snapshot thread and `ramdb-bg`.
    cleanup_mu: Mutex<()>,
    #[cfg(test)]
    pub(crate) snapshot_gate: Mutex<Option<SnapshotGate>>,
}

/// A successful WAL append must reach the shard before this epoch can commit.
/// Poison on error or unwind. The shard can unlock first because sync needs
/// exclusive access to the database after all writers have finished.
#[must_use]
struct PostWalMutateGuard<'a> {
    poisoned: &'a AtomicBool,
    armed: bool,
}

impl Drop for PostWalMutateGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.poisoned.store(true, Ordering::Release);
        }
    }
}

impl Inner {
    fn record_snapshot_failure(&self, err_msg: String) {
        let total_wal = self.wal_bytes_at_open + self.wal.disk_bytes_out();
        self.last_snapshot_failed_wal_bytes
            .store(total_wal, Ordering::Relaxed);
        self.consecutive_snapshot_failures
            .fetch_add(1, Ordering::Relaxed);
        let mut st = self
            .snapshot_failure_state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        st.failures += 1;
        st.last_error = Some(err_msg);
    }

    fn record_snapshot_success(&self) {
        self.consecutive_snapshot_failures
            .store(0, Ordering::Relaxed);
        let mut st = self
            .snapshot_failure_state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        st.last_error = None;
    }

    fn request_gc(&self) {
        let (mu, cv) = &*self.bg_wakeup;
        let mut st = mu.lock().unwrap();
        st.gc_requested = true;
        cv.notify_one();
    }

    fn stats(&self, current_lsn: u64) -> DbStats {
        let snapshot_in_progress = self.snapshot_running.load(Ordering::Acquire);
        let (active_read_views, oldest_active_view_lsn) = self.tracker.stats();
        let (max_snapshot_end_lsn, min_retained_lsn) = {
            let r = self.retention.lock().unwrap();
            (r.max_snapshot_end_lsn, r.min_retained_lsn)
        };
        let (snapshot_failures, last_snapshot_error) = {
            let st = self
                .snapshot_failure_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (st.failures, st.last_error.clone())
        };
        DbStats {
            items: self.map.len(),
            current_lsn,
            max_snapshot_end_lsn,
            oldest_recoverable_lsn: self.oldest_recoverable_lsn.load(Ordering::Relaxed),
            min_retained_lsn,
            wal_bytes_written: self.wal.bytes_out(),
            wal_bytes_queued: self.wal.bytes_queued(),
            snapshot_bytes_written: self.snap_bytes_out.load(Ordering::Relaxed),
            wal_writeback_errors: self.wal.writeback_errors(),
            snapshot_in_progress,
            snapshot_failures,
            last_snapshot_error,
            active_read_views,
            oldest_active_view_lsn,
            retained_old_versions: self.map.retained_old_versions(),
            torn_tail_bytes_truncated: self.torn_tail_bytes_truncated,
            torn_tail_reason: self.torn_tail_reason,
        }
    }

    fn request_cleanup(&self) {
        let (mu, cv) = &*self.bg_wakeup;
        let mut st = mu.lock().unwrap();
        st.cleanup_requested = true;
        cv.notify_one();
    }

    fn request_force_cleanup(&self) {
        let (mu, cv) = &*self.bg_wakeup;
        let mut st = mu.lock().unwrap();
        st.force_cleanup_requested = true;
        cv.notify_one();
    }

    fn cleanup_and_refresh_oldest(&self) {
        #[cfg(test)]
        let _best_effort = os::fault::enter_best_effort_cleanup();
        let _guard = self.cleanup_mu.lock().unwrap();
        if self.cleanup_dir_sync_dirty.load(Ordering::Acquire) {
            if os::sync_dir(&self.dir, self.cfg.full_fsync).is_err() {
                return;
            }
            self.cleanup_dir_sync_dirty.store(false, Ordering::Release);
        }
        let (snap_end, cleanup_bound) = {
            let r = self.retention.lock().unwrap();
            (r.max_snapshot_end_lsn, r.effective_cleanup_bound())
        };
        if recovery::cleanup_with_watermark(
            &self.dir,
            snap_end,
            cleanup_bound,
            self.cfg.full_fsync,
            Some(&self.oldest_recoverable_lsn),
        )
        .is_err()
        {
            // A failed cleanup may have unlinked a file before `sync_dir` failed; flush
            // the directory before any subsequent cleanup unlinks additional files.
            self.cleanup_dir_sync_dirty.store(true, Ordering::Release);
        }
    }

    fn validate_key_val(&self, key: &[u8], val: &[u8]) -> Result<()> {
        if key.is_empty() {
            return Err(Error::invalid("key must not be empty"));
        }
        if !format::item_fits(key.len(), val.len(), self.cfg.max_item_bytes) {
            return Err(Error::TooBig {
                key_len: key.len(),
                val_len: val.len(),
                max_bytes: self.cfg.max_item_bytes,
            });
        }
        Ok(())
    }

    fn validate_key(&self, key: &[u8]) -> Result<()> {
        if key.is_empty() {
            return Err(Error::invalid("key must not be empty"));
        }
        if !format::item_fits(key.len(), 0, self.cfg.max_item_bytes) {
            return Err(Error::TooBig {
                key_len: key.len(),
                val_len: 0,
                max_bytes: self.cfg.max_item_bytes,
            });
        }
        Ok(())
    }

    #[inline]
    fn check_not_poisoned(&self) -> Result<()> {
        if self.epoch_poisoned.load(Ordering::Acquire) {
            // Preserve any underlying WAL storage error instead of masking it as Epoch poison.
            self.wal.check_poisoned()?;
            return Err(Error::Poisoned);
        }
        Ok(())
    }

    #[inline]
    fn mark_epoch_mutated(&self) -> PostWalMutateGuard<'_> {
        // Avoid dirtying the cache line after the first write; Release pairs with Acquire in drop/reap.
        if !self.epoch_mutated.load(Ordering::Relaxed) {
            self.epoch_mutated.store(true, Ordering::Release);
        }
        PostWalMutateGuard {
            poisoned: &self.epoch_poisoned,
            armed: true,
        }
    }

    #[cfg(test)]
    pub(crate) fn is_write_head_locked(&self, key: &[u8]) -> bool {
        let hash = self.map.hash_key(key);
        self.wal.is_head_locked(hash)
    }

    fn put_internal(&self, tag: u8, key: &[u8], val: &[u8]) -> Result<()> {
        self.map.assert_not_in_callback();
        self.check_not_poisoned()?;
        self.validate_key_val(key, val)?;
        let write_lsn = self.wal.writable_lsn()?;
        let hash = self.map.hash_key(key);

        // Lock coupling (`WriteHead -> ShardWriteLock`): concurrent writers to the same key share
        // both locks, so WAL append order and shard mutation order always match. Drop `WriteHead`
        // before mutating the shard.
        let mut head = self.wal.lock_head(hash);
        head.append_put(tag, key, val)?;
        let mut mutation = self.mark_epoch_mutated();
        let fast_gc_safe = self.tracker.fast_gc_safe_lsn();
        #[cfg(test)]
        sync_point::hit(sync_point::SyncPoint::WriteAfterWalAppendBeforeShardLock);
        let mut shard = self.map.lock_shard_write(hash);
        drop(head);
        #[cfg(test)]
        sync_point::hit(sync_point::SyncPoint::WriteAfterHeadDropBeforeShardMutate);

        shard.put(tag, key, val, write_lsn, fast_gc_safe)?;
        mutation.armed = false;
        Ok(())
    }

    fn remove_internal(&self, key: &[u8]) -> Result<()> {
        self.map.assert_not_in_callback();
        self.check_not_poisoned()?;
        self.validate_key(key)?;
        let write_lsn = self.wal.writable_lsn()?;
        let hash = self.map.hash_key(key);

        // Same `WriteHead -> ShardWriteLock` lock coupling as `put_internal`.
        let mut head = self.wal.lock_head(hash);
        head.append_remove(key)?;
        let mut mutation = self.mark_epoch_mutated();
        let fast_gc_safe = self.tracker.fast_gc_safe_lsn();
        #[cfg(test)]
        sync_point::hit(sync_point::SyncPoint::WriteAfterWalAppendBeforeShardLock);
        let mut shard = self.map.lock_shard_write(hash);
        drop(head);
        #[cfg(test)]
        sync_point::hit(sync_point::SyncPoint::WriteAfterHeadDropBeforeShardMutate);

        shard.remove(key, write_lsn, fast_gc_safe)?;
        mutation.armed = false;
        Ok(())
    }
}

/// Primary handle owning the write/coordinator lifecycle of a `ramdb` instance.
///
/// Direct read methods on `Database` (`get`, `get_tagged`, `get_into`, `get_tagged_into`,
/// `get_with`, `get_tagged_with`, `get_size`, `for_each`, `for_each_tagged`)
/// return the **latest state including uncommitted writes** in the current epoch (read-your-own-writes).
/// Use [`Database::snapshot`] or a [`Reader`] for strictly committed, non-torn reads.
pub struct Database {
    inner: Arc<Inner>,
    _lock: DirLock,
    bg_thread: Option<JoinHandle<()>>,
    snapshot_thread: Option<JoinHandle<()>>,
}

/// Read-only handle returned by `Database::open_at_lsn`. Cannot mutate state or files.
pub struct ReadOnlyDatabase {
    map: ShardedMap,
    loaded_lsn: u64,
}

impl ReadOnlyDatabase {
    /// Exclusive LSN loaded into this read-only handle.
    pub fn loaded_lsn(&self) -> u64 {
        self.loaded_lsn
    }

    /// Number of live items loaded.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Returns `true` if the loaded state contains no live items.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Return a copy of the value for `key`, if present.
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.map.get_latest(key)
    }

    /// Return the 1-byte record tag and a copy of the value for `key`, if present.
    pub fn get_tagged(&self, key: &[u8]) -> Option<(u8, Vec<u8>)> {
        self.map.get_latest_tagged(key)
    }

    /// Copy the value for `key` into `out`, returning `true` if found.
    pub fn get_into(&self, key: &[u8], out: &mut Vec<u8>) -> bool {
        self.map.get_latest_into(key, out)
    }

    /// Copy the value for `key` into `out`, returning `Some(tag)` if found (leaving `out`
    /// untouched when absent).
    pub fn get_tagged_into(&self, key: &[u8], out: &mut Vec<u8>) -> Option<u8> {
        self.map.get_latest_tagged_into(key, out)
    }

    /// Calls `f` with a shared borrow of the value while holding the shard read lock.
    ///
    /// The callback must not call back into the same database — including read-only calls
    /// through any handle (`ReadOnlyDatabase`, `Database`, `Reader`, `ReadView`, `LatestReader`,
    /// `memory_stats`, `collect_garbage`) — because re-entry can deadlock once a writer queues
    /// on the same shard (caught by a debug assertion in debug builds).
    pub fn get_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        self.map.get_latest_with(key, f)
    }

    /// Calls `f` with the 1-byte record tag and a shared borrow of the value while holding
    /// the shard read lock.
    ///
    /// The callback must not call back into the same database (including read-only calls
    /// through any handle), because re-entry can deadlock once a writer queues on the shard.
    pub fn get_tagged_with<R>(&self, key: &[u8], f: impl FnOnce(u8, &[u8]) -> R) -> Option<R> {
        self.map.get_latest_tagged_with(key, f)
    }

    /// Return the value byte length for `key`, if present.
    pub fn get_size(&self, key: &[u8]) -> Option<usize> {
        self.map.get_latest_size(key)
    }

    /// Visits every live item. The callback runs under each shard read lock and must not
    /// call back into the same database (including read-only calls through any handle).
    pub fn for_each(&self, f: impl FnMut(&[u8], &[u8])) {
        self.map.for_each_latest(f);
    }

    /// Visits every live item with its 1-byte record tag. The callback runs under each shard
    /// read lock and must not call back into the same database (including read-only calls
    /// through any handle).
    pub fn for_each_tagged(&self, f: impl FnMut(&[u8], u8, &[u8])) {
        self.map.for_each_latest_tagged(f);
    }

    /// Return a point-in-time memory and arena breakdown for this read-only database.
    pub fn memory_stats(&self) -> MemoryStats {
        self.map.memory_stats()
    }

    #[cfg(test)]
    pub(crate) fn checked_out_segments(&self) -> usize {
        self.map.arena_stats().0
    }

    #[cfg(test)]
    pub(crate) fn debug_assert_invariants(&self) {
        self.map.debug_assert_invariants();
    }
}

/// Pinned, consistent point-in-time read view at an exact committed LSN (`Clone + Send + Sync`).
///
/// Every lookup and `for_each` on a `ReadView` sees the exact committed state as of [`ReadView::lsn`],
/// completely isolated from concurrent epoch writes and subsequent `sync()` calls.
///
/// Holds only references to the in-memory map and version tracker (not `WalWriter` or `LOCK`),
/// so a surviving `ReadView` never delays WAL shutdown or `LOCK` release when `Database` is dropped.
pub struct ReadView {
    map: Arc<ShardedMap>,
    tracker: Arc<VersionTracker>,
    view_lsn: u64,
}

impl Clone for ReadView {
    fn clone(&self) -> Self {
        self.tracker.clone_pin(self.view_lsn);
        Self {
            map: Arc::clone(&self.map),
            tracker: Arc::clone(&self.tracker),
            view_lsn: self.view_lsn,
        }
    }
}

impl Drop for ReadView {
    fn drop(&mut self) {
        self.tracker.unpin_view(self.view_lsn);
    }
}

impl ReadView {
    /// The exclusive committed LSN this view is pinned to.
    #[inline]
    pub fn lsn(&self) -> u64 {
        self.view_lsn
    }

    /// Return a copy of the value for `key` as of [`ReadView::lsn`], if present.
    #[inline]
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.map.get_at(key, self.view_lsn)
    }

    /// Return the 1-byte record tag and a copy of the value for `key` as of [`ReadView::lsn`],
    /// if present. Both are read from the same version under one shard read lock.
    #[inline]
    pub fn get_tagged(&self, key: &[u8]) -> Option<(u8, Vec<u8>)> {
        self.map.get_at_tagged(key, self.view_lsn)
    }

    /// Copy the value for `key` as of [`ReadView::lsn`] into `out`, returning `true` if found.
    #[inline]
    pub fn get_into(&self, key: &[u8], out: &mut Vec<u8>) -> bool {
        self.map.get_at_into(key, self.view_lsn, out)
    }

    /// Copy the value for `key` as of [`ReadView::lsn`] into `out`, returning `Some(tag)` if
    /// found (leaving `out` untouched when absent).
    #[inline]
    pub fn get_tagged_into(&self, key: &[u8], out: &mut Vec<u8>) -> Option<u8> {
        self.map.get_at_tagged_into(key, self.view_lsn, out)
    }

    /// Calls `f` while holding the shard read lock.
    ///
    /// The callback must not call back into the same database — including read-only calls
    /// through any handle (`Reader`, `ReadView`, `Database`, `LatestReader`) — because a nested
    /// read deadlocks once a writer queues on the same shard.
    #[inline]
    pub fn get_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        self.map.get_at_with(key, self.view_lsn, f)
    }

    /// Calls `f` with the 1-byte record tag and value while holding the shard read lock.
    ///
    /// The callback must not call back into the same database (including read-only calls
    /// through any handle), because a nested read deadlocks once a writer queues on the shard.
    #[inline]
    pub fn get_tagged_with<R>(&self, key: &[u8], f: impl FnOnce(u8, &[u8]) -> R) -> Option<R> {
        self.map.get_at_tagged_with(key, self.view_lsn, f)
    }

    /// Return the byte length of the value for `key` as of [`ReadView::lsn`], if present.
    #[inline]
    pub fn get_size(&self, key: &[u8]) -> Option<usize> {
        self.map.get_at_size(key, self.view_lsn)
    }

    /// Visits every item live at [`ReadView::lsn`]. Callback runs under each shard read lock
    /// and must not call back into the same database (including read-only calls through any
    /// handle), or it can deadlock once a writer queues on the shard.
    pub fn for_each(&self, f: impl FnMut(&[u8], &[u8])) {
        self.map.for_each_at(self.view_lsn, f);
    }

    /// Visits every item live at [`ReadView::lsn`] with its 1-byte record tag. Callback runs
    /// under each shard read lock and must not call back into the same database (including
    /// read-only calls through any handle), or it can deadlock once a writer queues on the shard.
    pub fn for_each_tagged(&self, f: impl FnMut(&[u8], u8, &[u8])) {
        self.map.for_each_at_tagged(self.view_lsn, f);
    }

    /// Number of disjoint partitions covering all records in this view.
    pub fn scan_partition_count(&self) -> usize {
        self.map.shard_count()
    }

    /// Visit one partition at this view's committed LSN, in unspecified order.
    /// The callback runs under a shard read lock and must not re-enter the database.
    ///
    /// # Panics
    /// Panics if `partition >= self.scan_partition_count()`.
    pub fn scan_partition_tagged(&self, partition: usize, f: impl FnMut(&[u8], u8, &[u8])) {
        assert!(
            partition < self.map.shard_count(),
            "scan partition {partition} out of bounds (count {})",
            self.map.shard_count()
        );
        self.map
            .for_each_shard_at_tagged(partition, self.view_lsn, f);
    }
}

/// Cloneable, thread-safe read handle (`Send + Sync`) usable concurrently with writes and `sync()`.
///
/// Single-key reads (`get`, `get_tagged`, `get_into`, `get_tagged_into`, `get_with`,
/// `get_tagged_with`, `get_size`) always observe the latest
/// **durable committed** state without touching any global mutex. For multi-key atomic
/// consistency across calls, pin a [`ReadView`] via [`Reader::snapshot`].
///
/// Only the map and version tracker stay alive after the database closes.
/// A surviving reader does not delay WAL shutdown or directory lock release.
#[derive(Clone)]
pub struct Reader {
    map: Arc<ShardedMap>,
    tracker: Arc<VersionTracker>,
    database: Weak<Inner>,
}

impl Reader {
    /// Return up to 128 published syncs in commit order since open.
    /// Returns `None` after close or when [`Config::collect_sync_stats`] is disabled.
    pub fn recent_syncs(&self) -> Option<Vec<SyncStats>> {
        let inner = self.open_database()?;
        if !inner.cfg.collect_sync_stats {
            return None;
        }
        Some(inner.wal.recent_syncs(&self.tracker))
    }

    fn open_database(&self) -> Option<Arc<Inner>> {
        let inner = self.database.upgrade()?;
        if inner.bg_wakeup.0.lock().unwrap().stop {
            return None;
        }
        Some(inner)
    }

    /// Sample each shard under a short read lock and list file metadata.
    /// Returns `None` after close. Concurrent file cleanup can cause an I/O error.
    pub fn storage_stats(&self) -> Result<Option<StorageStats>> {
        let Some(inner) = self.open_database() else {
            return Ok(None);
        };
        let (snapshots, wals) = recovery::list_db_files(&inner.dir)?;
        let memory = self.map.memory_stats();
        if inner.bg_wakeup.0.lock().unwrap().stop {
            return Ok(None);
        }
        Ok(Some(StorageStats {
            memory,
            shard_items: self.map.shard_items().collect(),
            snapshots,
            wals,
        }))
    }

    /// Sample runtime counters while the database is open. Fields can change independently.
    /// As with [`Database::stats`], the item count includes pending writes.
    pub fn stats(&self) -> Option<DbStats> {
        Some(self.open_database()?.stats(self.tracker.committed_lsn()))
    }

    /// Pin a consistent multi-key [`ReadView`] at the current committed LSN.
    pub fn snapshot(&self) -> ReadView {
        let view_lsn = self.tracker.pin_view();
        ReadView {
            map: Arc::clone(&self.map),
            tracker: Arc::clone(&self.tracker),
            view_lsn,
        }
    }

    /// Committed single-key read at the latest durable LSN.
    #[inline]
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.map.get_committed(key, &self.tracker)
    }

    /// Committed single-key read returning the 1-byte record tag and value at the latest
    /// durable LSN. Both are read from the same version under one shard read lock.
    #[inline]
    pub fn get_tagged(&self, key: &[u8]) -> Option<(u8, Vec<u8>)> {
        self.map.get_committed_tagged(key, &self.tracker)
    }

    /// Committed single-key read into `out` at the latest durable LSN.
    #[inline]
    pub fn get_into(&self, key: &[u8], out: &mut Vec<u8>) -> bool {
        self.map.get_committed_into(key, &self.tracker, out)
    }

    /// Committed single-key read into `out` at the latest durable LSN, returning `Some(tag)`
    /// if found (leaving `out` untouched when absent).
    #[inline]
    pub fn get_tagged_into(&self, key: &[u8], out: &mut Vec<u8>) -> Option<u8> {
        self.map.get_committed_tagged_into(key, &self.tracker, out)
    }

    /// Committed single-key read calling `f` under the shard read lock.
    ///
    /// The callback must not call back into the same database — including read-only calls
    /// through any handle (`Reader`, `ReadView`, `Database`, `LatestReader`) — because a nested
    /// read deadlocks once a writer queues on the same shard.
    #[inline]
    pub fn get_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        self.map.get_committed_with(key, &self.tracker, f)
    }

    /// Committed single-key read calling `f` with the 1-byte record tag and value under the
    /// shard read lock.
    ///
    /// The callback must not call back into the same database (including read-only calls
    /// through any handle), because a nested read deadlocks once a writer queues on the shard.
    #[inline]
    pub fn get_tagged_with<R>(&self, key: &[u8], f: impl FnOnce(u8, &[u8]) -> R) -> Option<R> {
        self.map.get_committed_tagged_with(key, &self.tracker, f)
    }

    /// Committed single-key value size at the latest durable LSN.
    #[inline]
    pub fn get_size(&self, key: &[u8]) -> Option<usize> {
        self.map.get_committed_size(key, &self.tracker)
    }

    /// Consistent committed scan across all shards (internally pins a [`ReadView`]).
    /// Callback runs under each shard read lock and must not call back into the same database
    /// (including read-only calls through any handle), or it can deadlock once a writer queues
    /// on the shard.
    pub fn for_each(&self, f: impl FnMut(&[u8], &[u8])) {
        let view = self.snapshot();
        view.for_each(f);
    }

    /// Consistent committed tagged scan across all shards (internally pins a [`ReadView`]).
    /// Callback runs under each shard read lock and must not call back into the same database
    /// (including read-only calls through any handle), or it can deadlock once a writer queues
    /// on the shard.
    pub fn for_each_tagged(&self, f: impl FnMut(&[u8], u8, &[u8])) {
        let view = self.snapshot();
        view.for_each_tagged(f);
    }
}

/// Scoped write epoch borrowing `&mut Database`.
///
/// Spawn one `Writer` per worker thread via [`Epoch::writer`]. Consuming the `Epoch`
/// with [`Epoch::sync`] or [`Epoch::sync_and_snapshot`] statically guarantees that all
/// worker borrows have ended before the WAL heads are drained.
///
/// **Drop semantics (poison-on-dirty-drop):** Dropping (or forgetting via `mem::forget`) an
/// `Epoch` without calling `sync()` or `sync_and_snapshot()` does not roll back in-memory
/// mutations. Instead, if at least one mutation entered the epoch before it ended (for example
/// after an early `?` or worker panic), the parent [`Database`] is permanently poisoned
/// (`Error::Poisoned`) so partially applied mutations can never commit under a later LSN.
/// Committed [`Reader`] and [`ReadView`] handles never observe the dropped epoch's writes
/// (read-your-own-writes `Database::get*`/`for_each` still reflect in-memory state until the
/// handle is dropped); drop and reopen the [`Database`] to recover cleanly to the last committed
/// LSN. Dropping an untouched `Epoch` (zero applied mutations) does not poison the database.
///
/// If two concurrent [`Writer`] handles mutate the **same key** within one epoch, the final
/// winner is nondeterministic (though in-memory state and WAL replay always agree on the
/// winner). Deterministic state machines should partition keys across writers or serialize
/// conflicting keys before applying to `Epoch`.
#[must_use = "an Epoch must be committed with sync() or sync_and_snapshot()"]
pub struct Epoch<'db> {
    db: &'db mut Database,
    committed: bool,
}

impl<'db> Epoch<'db> {
    /// Obtain a single-thread write handle (`Send`, `!Sync`) scoped to this epoch.
    pub fn writer(&self) -> Writer<'_> {
        Writer {
            inner: &self.db.inner,
            _not_sync: PhantomData,
        }
    }

    /// Insert or overwrite `key` with `value` (tag `0`) inside this epoch.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.db.inner.put_internal(0, key, value)
    }

    /// Insert or overwrite `key` with a 1-byte `tag` and `value` inside this epoch.
    ///
    /// The tag is stored alongside the value without changing key identity or item-size budget.
    pub fn put_tagged(&self, key: &[u8], tag: u8, value: &[u8]) -> Result<()> {
        self.db.inner.put_internal(tag, key, value)
    }

    /// Delete `key` inside this epoch.
    pub fn remove(&self, key: &[u8]) -> Result<()> {
        self.db.inner.remove_internal(key)
    }

    /// Durably commit all pending writes in this epoch and return the new exclusive LSN.
    /// See [`Database::sync`] for the behavior at `u64::MAX`.
    pub fn sync(mut self) -> Result<u64> {
        self.committed = true;
        self.db.inner.epoch_open.store(false, Ordering::Release);
        self.db.sync()
    }

    /// Durably commit this epoch and launch an asynchronous full snapshot up to the
    /// returned exclusive LSN.
    pub fn sync_and_snapshot(mut self) -> Result<(u64, SnapshotHandle)> {
        self.committed = true;
        self.db.inner.epoch_open.store(false, Ordering::Release);
        self.db.sync_and_snapshot()
    }

    /// Waits until the WAL thread has written every chunk queued so far.
    #[cfg(test)]
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) fn wait_for_wal_idle(&self) {
        self.db.inner.wal.wait_for_idle();
    }

    #[cfg(test)]
    pub(crate) fn is_wal_poisoned(&self) -> bool {
        self.db.inner.wal.check_poisoned().is_err()
    }

    #[cfg(test)]
    pub(crate) fn is_write_head_locked(&self, key: &[u8]) -> bool {
        self.db.inner.is_write_head_locked(key)
    }
}

impl Drop for Epoch<'_> {
    fn drop(&mut self) {
        self.db.inner.epoch_open.store(false, Ordering::Release);
        if !self.committed && self.db.inner.epoch_mutated.load(Ordering::Acquire) {
            self.db.inner.epoch_poisoned.store(true, Ordering::Release);
        }
    }
}

/// Per-worker write handle (`Send`, `!Sync`) scoped to an [`Epoch`].
pub struct Writer<'epoch> {
    inner: &'epoch Inner,
    _not_sync: PhantomData<std::cell::Cell<()>>,
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<Writer<'_>>();
};

impl<'epoch> Writer<'epoch> {
    /// Insert or overwrite `key` with `value` (tag `0`) inside the parent [`Epoch`].
    #[inline]
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.inner.put_internal(0, key, value)
    }

    /// Insert or overwrite `key` with a 1-byte `tag` and `value` inside the parent [`Epoch`].
    ///
    /// The tag is stored alongside the value without changing key identity or item-size budget.
    #[inline]
    pub fn put_tagged(&mut self, key: &[u8], tag: u8, value: &[u8]) -> Result<()> {
        self.inner.put_internal(tag, key, value)
    }

    /// Delete `key` inside the parent [`Epoch`].
    #[inline]
    pub fn remove(&mut self, key: &[u8]) -> Result<()> {
        self.inner.remove_internal(key)
    }
}

struct SnapshotResultSlot {
    result: Mutex<Option<Result<SnapshotStats>>>,
    cv: Condvar,
}

/// Handle returned by `sync_and_snapshot()` to await snapshot completion and inspect stats.
#[must_use = "await the snapshot with wait() to observe snapshot errors"]
pub struct SnapshotHandle {
    slot: Arc<SnapshotResultSlot>,
}

impl SnapshotHandle {
    /// Returns `true` if the background snapshot has completed and [`SnapshotHandle::wait`]
    /// will return immediately without blocking.
    pub fn is_finished(&self) -> bool {
        self.slot.result.lock().unwrap().is_some()
    }

    /// Block until the background snapshot finishes and return its result.
    pub fn wait(self) -> Result<SnapshotStats> {
        let mut guard = self.slot.result.lock().unwrap();
        while guard.is_none() {
            guard = self.slot.cv.wait(guard).unwrap();
        }
        guard.take().unwrap()
    }

    fn ready(res: Result<SnapshotStats>) -> Self {
        Self {
            slot: Arc::new(SnapshotResultSlot {
                result: Mutex::new(Some(res)),
                cv: Condvar::new(),
            }),
        }
    }
}

impl Database {
    /// Open or create a database in `dir`, recovering up to the latest committed LSN.
    ///
    /// Writable opens (including [`Self::open_truncate`]) sync the parent of the
    /// deepest existing directory in the path. This requires read access to that parent.
    pub fn open(dir: impl AsRef<Path>, cfg: Config) -> Result<Self> {
        Self::open_internal(dir.as_ref(), None, false, cfg)
    }

    /// Open a database read-only at an exact historical LSN without modifying files on disk.
    ///
    /// Does not acquire the directory `LOCK`; callers should ensure no concurrent writer or
    /// `open_truncate` is actively modifying or cleaning up files in `dir`.
    pub fn open_at_lsn(dir: impl AsRef<Path>, lsn: u64, cfg: Config) -> Result<ReadOnlyDatabase> {
        cfg.validate()?;
        let dir = dir.as_ref();
        let mut map = ShardedMap::new(cfg.lock_shards, cfg.initial_buckets)?;
        let info = recovery::recover(
            dir,
            Some(lsn),
            false,
            false,
            true,
            format::MAX_CHUNK_BYTES,
            cfg.recovery_threads,
            cfg.full_fsync,
            Some(&mut map),
        )?;
        Ok(ReadOnlyDatabase {
            map,
            loaded_lsn: info.loaded_lsn,
        })
    }

    /// Recover the database up to `lsn` and durably delete every later commit from disk
    /// before accepting new writes. Before deleting or truncating files, validate
    /// the WAL history and all snapshots that will remain, including older
    /// snapshots kept for historical reads. Any corruption in a retained
    /// snapshot returns [`Error::Corruption`] and leaves the history intact.
    pub fn open_truncate(dir: impl AsRef<Path>, lsn: u64, cfg: Config) -> Result<Self> {
        Self::open_internal(dir.as_ref(), Some(lsn), true, cfg)
    }

    /// Verify the integrity of all database files on disk without mutating or truncating them.
    /// Returns the highest valid committed LSN.
    ///
    /// Fails closed with [`Error::Io`] if `dir` does not exist (unlike [`Database::open`],
    /// verification never treats a missing directory as an empty LSN-0 database).
    ///
    /// Uses the hard on-disk format record ceiling (`format::MAX_CHUNK_BYTES`) so databases
    /// written with a custom `Config::max_item_bytes` verify cleanly.
    pub fn verify(dir: impl AsRef<Path>) -> Result<u64> {
        Self::verify_with_config(dir, &Config::default())
    }

    /// Verify the integrity of all database files using `cfg.recovery_threads`.
    ///
    /// Fails closed with [`Error::Io`] if `dir` does not exist.
    ///
    /// Strict mode: rejects any non-zero trailing garbage or bad header/payload/commit CRC on
    /// the final WAL file with [`Error::Corruption`]. Use [`Database::verify_recoverable`] for
    /// a read-only post-crash health check that applies the same final-WAL torn-tail rules as
    /// [`Database::open`].
    pub fn verify_with_config(dir: impl AsRef<Path>, cfg: &Config) -> Result<u64> {
        cfg.validate()?;
        let info = recovery::recover(
            dir.as_ref(),
            None,
            false,
            true,
            false,
            format::MAX_CHUNK_BYTES,
            cfg.recovery_threads,
            false,
            None,
        )?;
        Ok(info.loaded_lsn)
    }

    /// Read-only recovery check using the same final-WAL torn-tail rules as [`Database::open`].
    ///
    /// Fails closed with [`Error::Io`] if `dir` does not exist.
    ///
    /// Validates every snapshot, every non-final WAL file, below-snapshot WAL continuity, and
    /// all committed frames strictly without modifying files on disk. If the final WAL file ends
    /// with a torn or corrupt uncommitted tail (with no subsequent valid `Commit` frame), returns
    /// `Ok(VerifyReport)` with the recoverable `loaded_lsn`, `torn_tail_bytes`, and
    /// `torn_tail_reason` so callers can inspect or archive the directory before [`Database::open`]
    /// truncates the tail.
    pub fn verify_recoverable(dir: impl AsRef<Path>, cfg: &Config) -> Result<VerifyReport> {
        cfg.validate()?;
        let info = recovery::recover(
            dir.as_ref(),
            None,
            false,
            true,
            true,
            format::MAX_CHUNK_BYTES,
            cfg.recovery_threads,
            false,
            None,
        )?;
        Ok(VerifyReport {
            loaded_lsn: info.loaded_lsn,
            torn_tail_bytes: info.torn_tail_bytes,
            torn_tail_reason: info.torn_tail_reason,
        })
    }

    fn open_internal(
        dir: &Path,
        target_lsn: Option<u64>,
        truncate: bool,
        cfg: Config,
    ) -> Result<Self> {
        cfg.validate()?;
        let dir = create_dir_all_durable(dir, cfg.full_fsync)?;
        let lock = DirLock::acquire(&dir)?;
        if cfg.wal_writeback_bytes != 0 {
            lock.check_writeback()?;
        }

        let mut map = ShardedMap::new(cfg.lock_shards, cfg.initial_buckets)?;
        let mut info = recovery::recover(
            &dir,
            target_lsn,
            !truncate,
            false,
            true,
            format::MAX_CHUNK_BYTES,
            cfg.recovery_threads,
            cfg.full_fsync,
            Some(&mut map),
        )?;
        let map = Arc::new(map);

        if truncate {
            let lsn = target_lsn.expect("truncate requires target_lsn");
            info.oldest_recoverable_lsn =
                recovery::discard_from(&dir, lsn, info.loaded_snapshot_lsn, &cfg)?;
        }
        let _ = recovery::cleanup_stale_temp_files(&dir, cfg.full_fsync)?;

        let bg_wakeup: Arc<(Mutex<BgState>, Condvar)> = Arc::new((
            Mutex::new(BgState {
                cleanup_requested: false,
                force_cleanup_requested: false,
                gc_requested: false,
                #[cfg(test)]
                gc_paused: false,
                stop: false,
                #[cfg(test)]
                busy: false,
                #[cfg(test)]
                exited: false,
            }),
            Condvar::new(),
        ));

        let wakeup_wal = Arc::clone(&bg_wakeup);
        let wal_grew_cb: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            let (mu, cv) = &*wakeup_wal;
            let mut st = mu.lock().unwrap();
            st.cleanup_requested = true;
            cv.notify_one();
        });

        let wakeup_gc = Arc::clone(&bg_wakeup);
        let gc_cb: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            let (mu, cv) = &*wakeup_gc;
            let mut st = mu.lock().unwrap();
            st.gc_requested = true;
            cv.notify_one();
        });

        let tracker = Arc::new(VersionTracker::new(info.loaded_lsn, Some(gc_cb)));

        let wal = WalWriter::start(
            &dir,
            info.loaded_lsn,
            cfg.write_heads,
            cfg.wal_file_threshold,
            cfg.wal_write_ahead_bytes,
            cfg.wal_writeback_bytes,
            cfg.collect_sync_stats,
            cfg.full_fsync,
            Some(wal_grew_cb),
        )?;

        // Recovery already computed the exact uncovered on-disk WAL bytes across the recovery
        // chain (excluding frames `< max_snapshot_end_lsn` in a straddling WAL). Add the 32-byte
        // FileHeader of the newly opened `{loaded_lsn}.log` active WAL file.
        let wal_bytes_at_open = info
            .uncovered_wal_bytes
            .saturating_add(format::FILE_HEADER_SIZE as u64);

        let (torn_tail_bytes_truncated, torn_tail_reason) = if truncate {
            (0, None)
        } else {
            (info.torn_tail_bytes, info.torn_tail_reason)
        };
        let min_retained_lsn = cfg.min_retained_lsn;
        let inner = Arc::new(Inner {
            dir,
            cfg,
            map,
            tracker,
            wal,
            snapshot_running: AtomicBool::new(false),
            cleanup_dir_sync_dirty: AtomicBool::new(false),
            retention: Mutex::new(RetentionState {
                max_snapshot_end_lsn: info.max_snapshot_end_lsn,
                min_retained_lsn,
            }),
            oldest_recoverable_lsn: AtomicU64::new(info.oldest_recoverable_lsn),
            wal_bytes_at_open,
            covered_wal_bytes: AtomicU64::new(0),
            last_snapshot_bytes: AtomicU64::new(info.max_snapshot_bytes),
            snap_bytes_out: AtomicU64::new(0),
            consecutive_snapshot_failures: AtomicU64::new(0),
            last_snapshot_failed_wal_bytes: AtomicU64::new(0),
            snapshot_failure_state: Mutex::new(SnapshotFailureState {
                failures: 0,
                last_error: None,
            }),
            torn_tail_bytes_truncated,
            torn_tail_reason,
            epoch_open: AtomicBool::new(false),
            epoch_mutated: AtomicBool::new(false),
            epoch_poisoned: AtomicBool::new(false),
            bg_wakeup: Arc::clone(&bg_wakeup),
            gc_sweep_mu: Mutex::new(()),
            cleanup_mu: Mutex::new(()),
            #[cfg(test)]
            snapshot_gate: Mutex::new(None),
        });

        let bg_inner = Arc::clone(&inner);
        let bg_thread = thread::Builder::new()
            .name("ramdb-bg".into())
            .spawn(move || background_loop(bg_inner))
            .map_err(Error::Io)?;

        Ok(Self {
            inner,
            _lock: lock,
            bg_thread: Some(bg_thread),
            snapshot_thread: None,
        })
    }

    /// Returns `true` if a non-empty key (`<= u16::MAX` bytes) and value fit within this
    /// database's configured [`Config::max_item_bytes`].
    ///
    /// Use [`Config::item_fits`] or [`format::item_fits`] when validating before opening a
    /// `Database`.
    pub fn item_fits(&self, key_len: usize, val_len: usize) -> bool {
        format::item_fits(key_len, val_len, self.inner.cfg.max_item_bytes)
    }

    /// Returns `true` if this `Database` handle is poisoned and must be dropped and reopened
    /// before accepting further writes.
    ///
    /// Covers sticky epoch poisoning (dropped or forgotten dirty [`Epoch`], failed/unwound
    /// mutating [`Database::apply_parallel`] / [`Database::apply_partitions`], an error or
    /// unwind during shard mutation after WAL append, or unexpected background thread exit)
    /// as well as WAL I/O or WAL worker failure.
    /// Snapshot failures (`SnapshotHandle::wait()`) do not poison the database.
    ///
    /// Point-in-time observation: an asynchronous WAL rollover failure can poison the WAL
    /// after a prior `sync()` returned `Ok`.
    pub fn is_poisoned(&self) -> bool {
        self.inner.epoch_poisoned.load(Ordering::Acquire)
            || (self.inner.epoch_open.load(Ordering::Acquire)
                && self.inner.epoch_mutated.load(Ordering::Acquire))
            || self.inner.wal.is_poisoned()
    }

    /// Create a cloneable [`Reader`] that observes strictly committed state.
    pub fn reader(&self) -> Reader {
        Reader {
            map: Arc::clone(&self.inner.map),
            tracker: Arc::clone(&self.inner.tracker),
            database: Arc::downgrade(&self.inner),
        }
    }

    /// Create an opt-in cloneable [`live::LatestReader`] that observes the latest in-memory
    /// state, **including uncommitted writes** in the current epoch.
    ///
    /// Most applications should use [`Database::reader`] or [`Database::snapshot`] instead.
    /// See [`live::LatestReader`] for visibility, poison, and synchronization semantics.
    pub fn latest_reader(&self) -> live::LatestReader {
        live::LatestReader::new(Arc::clone(&self.inner.map))
    }

    /// Pin a consistent multi-key [`ReadView`] at the current durable committed LSN.
    pub fn snapshot(&self) -> ReadView {
        let view_lsn = self.inner.tracker.pin_view();
        ReadView {
            map: Arc::clone(&self.inner.map),
            tracker: Arc::clone(&self.inner.tracker),
            view_lsn,
        }
    }

    /// If a previous `Epoch` was leaked via `mem::forget` while dirty, poison the database now
    /// that `&mut self` proves no `Epoch` can still be borrowed.
    #[inline]
    fn reap_forgotten_epoch(&mut self) {
        if self.inner.epoch_open.swap(false, Ordering::AcqRel)
            && self.inner.epoch_mutated.load(Ordering::Acquire)
        {
            self.inner.epoch_poisoned.store(true, Ordering::Release);
        }
    }

    /// Begin a scoped write epoch that can spawn parallel per-worker [`Writer`] handles.
    pub fn begin_epoch(&mut self) -> Epoch<'_> {
        self.reap_forgotten_epoch();
        self.inner.epoch_mutated.store(false, Ordering::Release);
        self.inner.epoch_open.store(true, Ordering::Release);
        Epoch {
            db: self,
            committed: false,
        }
    }

    /// Read latest value (including uncommitted writes in the current epoch).
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.inner.map.get_latest(key)
    }

    /// Read latest 1-byte record tag and value (including uncommitted writes in the current epoch).
    pub fn get_tagged(&self, key: &[u8]) -> Option<(u8, Vec<u8>)> {
        self.inner.map.get_latest_tagged(key)
    }

    /// Read latest value into `out` (including uncommitted writes in the current epoch).
    pub fn get_into(&self, key: &[u8], out: &mut Vec<u8>) -> bool {
        self.inner.map.get_latest_into(key, out)
    }

    /// Read latest value into `out`, returning `Some(tag)` if found (including uncommitted
    /// writes in the current epoch, leaving `out` untouched when absent).
    pub fn get_tagged_into(&self, key: &[u8], out: &mut Vec<u8>) -> Option<u8> {
        self.inner.map.get_latest_tagged_into(key, out)
    }

    /// Read latest value via callback (including uncommitted writes).
    ///
    /// Runs under the shard read lock. The callback must not call back into the same database —
    /// including read-only calls through any handle (`Database`, `Reader`, `ReadView`,
    /// `LatestReader`, `memory_stats`, `collect_garbage`) — because a nested read deadlocks once
    /// a writer queues on the shard.
    pub fn get_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        self.inner.map.get_latest_with(key, f)
    }

    /// Read latest 1-byte record tag and value via callback (including uncommitted writes).
    ///
    /// Runs under the shard read lock. The callback must not call back into the same database
    /// (including read-only calls through any handle), because a nested read deadlocks once a
    /// writer queues on the shard.
    pub fn get_tagged_with<R>(&self, key: &[u8], f: impl FnOnce(u8, &[u8]) -> R) -> Option<R> {
        self.inner.map.get_latest_tagged_with(key, f)
    }

    /// Read latest value size (including uncommitted writes).
    pub fn get_size(&self, key: &[u8]) -> Option<usize> {
        self.inner.map.get_latest_size(key)
    }

    /// Visit all latest live items (including uncommitted writes).
    ///
    /// Runs under each shard read lock. The callback must not call back into the same database
    /// (including read-only calls through any handle), or it can deadlock once a writer queues
    /// on the shard.
    pub fn for_each(&self, f: impl FnMut(&[u8], &[u8])) {
        self.inner.map.for_each_latest(f);
    }

    /// Visit all latest live items with their 1-byte record tags (including uncommitted writes).
    ///
    /// Runs under each shard read lock. The callback must not call back into the same database
    /// (including read-only calls through any handle), or it can deadlock once a writer queues
    /// on the shard.
    pub fn for_each_tagged(&self, f: impl FnMut(&[u8], u8, &[u8])) {
        self.inner.map.for_each_latest_tagged(f);
    }

    /// Insert or overwrite `key` with `value` (tag `0`) in the current uncommitted epoch.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.reap_forgotten_epoch();
        self.inner.put_internal(0, key, value)
    }

    /// Insert or overwrite `key` with a 1-byte `tag` and `value` in the current uncommitted epoch.
    ///
    /// The tag is stored alongside the value without changing key identity or item-size budget.
    pub fn put_tagged(&mut self, key: &[u8], tag: u8, value: &[u8]) -> Result<()> {
        self.reap_forgotten_epoch();
        self.inner.put_internal(tag, key, value)
    }

    /// Delete `key` in the current uncommitted epoch.
    pub fn remove(&mut self, key: &[u8]) -> Result<()> {
        self.reap_forgotten_epoch();
        self.inner.remove_internal(key)
    }

    /// Execute a caller-driven parallel write closure against the current uncommitted epoch
    /// using a scoped [`live::ParallelWriter`] (`Send + Sync`).
    ///
    /// Unlike [`Database::apply_partitions`], this lets an embedder drive writes directly from
    /// its own warm worker pool without copying operation descriptors or spawning extra threads.
    /// Callers should partition keys disjointly across concurrent threads; if two threads mutate
    /// the same key concurrently, the final winner is nondeterministic, though in-memory state
    /// and WAL replay always agree.
    ///
    /// If the database or WAL is already poisoned, this returns `Err(Error::Poisoned)` or
    /// `Err(Error::Io)` immediately without invoking `f`.
    ///
    /// If `f` returns `Err` or unwinds after at least one mutation from this call entered the
    /// WAL/map, the [`Database`] is permanently poisoned (`Error::Poisoned`) so partial writes
    /// can never commit under a later LSN: committed [`Reader`] and [`ReadView`] handles never
    /// observe those partial writes, while `Database::get*` and any [`live::LatestReader`]
    /// created from this [`Database`] remain bound to its in-memory map until dropped. Drop the
    /// poisoned [`Database`] and all reader handles created from it before reopening and creating
    /// fresh handles. If `f` fails or unwinds before mutating anything, the database is not
    /// poisoned.
    pub fn apply_parallel<R>(
        &mut self,
        f: impl FnOnce(&live::ParallelWriter<'_>) -> Result<R>,
    ) -> Result<R> {
        self.reap_forgotten_epoch();
        self.inner.check_not_poisoned()?;
        self.inner.wal.check_poisoned()?;

        struct ApplyBatchGuard<'a> {
            inner: &'a Inner,
            had_prior_mutations: bool,
            succeeded: bool,
        }

        impl Drop for ApplyBatchGuard<'_> {
            fn drop(&mut self) {
                let batch_mutated = self.inner.epoch_mutated.load(Ordering::Acquire);
                if self.had_prior_mutations {
                    self.inner.epoch_mutated.store(true, Ordering::Release);
                }
                if !self.succeeded && batch_mutated {
                    self.inner.epoch_poisoned.store(true, Ordering::Release);
                }
            }
        }

        // Isolate `epoch_mutated` across `f` so an early failure before `f` writes does not
        // poison the DB due to earlier uncommitted writes in the same epoch.
        let had_prior_mutations = self.inner.epoch_mutated.swap(false, Ordering::AcqRel);
        let mut guard = ApplyBatchGuard {
            inner: &self.inner,
            had_prior_mutations,
            succeeded: false,
        };

        let writer = live::ParallelWriter::new(&self.inner);
        let out = f(&writer)?;
        guard.succeeded = true;
        Ok(out)
    }

    /// Apply pre-partitioned, ordered write batches into the current uncommitted epoch.
    ///
    /// Operations within each partition execute strictly in slice order. Independent non-empty
    /// partitions may execute in parallel across scoped worker threads (small batches run inline
    /// on the calling thread without spawning threads). Callers should ensure keys are disjoint
    /// across partitions; if two partitions write the same key, the final winner is
    /// nondeterministic (though in-memory state and WAL replay always agree).
    ///
    /// All worker threads are joined before this method returns, including on error or panic.
    /// All operation keys and sizes are validated before any mutation is applied, so invalid
    /// input (`Error::InvalidArgument`, `Error::TooBig`) returns an error without mutating or
    /// poisoning the database. If an I/O, out-of-memory, or panic failure occurs after at least
    /// one mutation from this batch has entered the WAL/map, the [`Database`] is permanently
    /// poisoned (`Error::Poisoned`) so partial batch writes can never commit under a later LSN.
    pub fn apply_partitions(&mut self, partitions: &[&[live::PartitionOp<'_>]]) -> Result<()> {
        self.reap_forgotten_epoch();
        self.inner.check_not_poisoned()?;
        self.inner.wal.check_poisoned()?;

        let mut non_empty_count = 0usize;
        let mut total_ops = 0usize;
        for part in partitions {
            if !part.is_empty() {
                non_empty_count += 1;
                total_ops = total_ops.saturating_add(part.len());
                for op in *part {
                    match *op {
                        live::PartitionOp::Put { key, value, .. } => {
                            self.inner.validate_key_val(key, value)?;
                        }
                        live::PartitionOp::Remove { key } => {
                            self.inner.validate_key(key)?;
                        }
                    }
                }
            }
        }

        self.apply_parallel(|writer| {
            if non_empty_count == 0 {
                return Ok(());
            }

            let apply_op = |op: &live::PartitionOp<'_>| match *op {
                live::PartitionOp::Put { key, tag, value } => writer.put_tagged(key, tag, value),
                live::PartitionOp::Remove { key } => writer.remove(key),
            };

            if non_empty_count <= 1 || total_ops < PARALLEL_APPLY_MIN_OPS {
                for part in partitions {
                    for op in *part {
                        apply_op(op)?;
                    }
                }
                return Ok(());
            }

            static CACHED_MAX_WORKERS: OnceLock<usize> = OnceLock::new();
            let max_workers = *CACHED_MAX_WORKERS.get_or_init(|| {
                thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(1)
                    .clamp(1, MAX_APPLY_WORKERS)
            });
            let workers = max_workers.min(non_empty_count);

            if workers <= 1 {
                for part in partitions {
                    for op in *part {
                        apply_op(op)?;
                    }
                }
                return Ok(());
            }

            let next_part = AtomicUsize::new(0);
            let abort = AtomicBool::new(false);
            let first_err: Mutex<Option<Error>> = Mutex::new(None);

            let run_worker = || {
                struct WorkerPanicGuard<'a> {
                    abort: &'a AtomicBool,
                    clean: bool,
                }
                impl Drop for WorkerPanicGuard<'_> {
                    fn drop(&mut self) {
                        if !self.clean {
                            self.abort.store(true, Ordering::Release);
                        }
                    }
                }

                let mut panic_guard = WorkerPanicGuard {
                    abort: &abort,
                    clean: false,
                };

                loop {
                    if abort.load(Ordering::Acquire) {
                        break;
                    }
                    let idx = next_part.fetch_add(1, Ordering::Relaxed);
                    if idx >= partitions.len() {
                        break;
                    }
                    let part = partitions[idx];
                    if part.is_empty() {
                        continue;
                    }
                    for op in part {
                        if abort.load(Ordering::Relaxed) {
                            panic_guard.clean = true;
                            return;
                        }
                        if let Err(e) = apply_op(op) {
                            abort.store(true, Ordering::Release);
                            let mut slot = first_err.lock().unwrap_or_else(|p| p.into_inner());
                            if slot.is_none() {
                                *slot = Some(e);
                            }
                            panic_guard.clean = true;
                            return;
                        }
                    }
                }
                panic_guard.clean = true;
            };

            thread::scope(|s| {
                for _ in 1..workers {
                    // If the OS refuses to spawn a helper thread, stop spawning and let the
                    // calling thread + already-spawned workers drain all remaining partitions.
                    if thread::Builder::new()
                        .name("ramdb-apply".into())
                        .spawn_scoped(s, run_worker)
                        .is_err()
                    {
                        break;
                    }
                }
                run_worker();
            });

            if let Some(err) = first_err.into_inner().unwrap_or_else(|p| p.into_inner()) {
                return Err(err);
            }
            Ok(())
        })
    }

    /// Durably flush all pending writes to the WAL, atomically publish them to committed
    /// readers, and return the new exclusive LSN.
    ///
    /// Once this returns `u64::MAX`, the database remains readable. Further writes
    /// and syncs return [`Error::InvalidArgument`] without poisoning the database.
    pub fn sync(&mut self) -> Result<u64> {
        self.reap_forgotten_epoch();
        self.inner.check_not_poisoned()?;
        let new_lsn = self.inner.wal.sync()?;
        self.inner.epoch_mutated.store(false, Ordering::Release);
        self.inner.tracker.advance_committed(new_lsn);
        Ok(new_lsn)
    }

    /// Durably sync the current epoch and launch a background full snapshot up to `end_lsn`.
    ///
    /// Always commits the current epoch first so an already-running snapshot never leaves an
    /// epoch uncommitted or breaks block-to-LSN alignment. If another snapshot is already
    /// running (or spawning the snapshot thread fails), returns `Ok((end_lsn, handle))` where
    /// `handle.wait()` yields `Err(Error::Busy)` (or `Err(Error::Io)`).
    /// The final commit can reach `u64::MAX`, which is outside the snapshot range.
    /// If the snapshot worker starts at that LSN, the handle returns [`Error::InvalidArgument`].
    pub fn sync_and_snapshot(&mut self) -> Result<(u64, SnapshotHandle)> {
        let end_lsn = self.sync()?;

        if self
            .inner
            .snapshot_running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok((end_lsn, SnapshotHandle::ready(Err(Error::Busy))));
        }

        // Reap the previous snapshot thread handle (`snapshot_running` cleared before thread exit).
        if let Some(prev) = self.snapshot_thread.take() {
            let _ = prev.join();
        }

        // Pin our MVCC ReadView at `end_lsn` while `&mut self` prevents newer epochs
        // from committing in between.
        let view = self.snapshot();
        debug_assert_eq!(view.lsn(), end_lsn);

        let wal_bytes_at_sync = self.inner.wal_bytes_at_open + self.inner.wal.synced_disk_bytes();

        let slot = Arc::new(SnapshotResultSlot {
            result: Mutex::new(None),
            cv: Condvar::new(),
        });
        let thread_slot = Arc::clone(&slot);
        let thread_inner = Arc::clone(&self.inner);

        struct SnapshotFinishGuard {
            inner: Arc<Inner>,
            slot: Arc<SnapshotResultSlot>,
            finished: bool,
        }

        impl Drop for SnapshotFinishGuard {
            fn drop(&mut self) {
                if !self.finished {
                    self.inner
                        .record_snapshot_failure("snapshot worker panicked".into());
                    self.inner.snapshot_running.store(false, Ordering::Release);
                    let mut g = self.slot.result.lock().unwrap_or_else(|e| e.into_inner());
                    if g.is_none() {
                        *g = Some(Err(Error::Io(std::io::Error::other(
                            "snapshot worker panicked",
                        ))));
                    }
                    self.slot.cv.notify_all();
                }
            }
        }

        let scan_handle = match thread::Builder::new()
            .name("ramdb-snap".into())
            .spawn(move || {
                let mut finish_guard = SnapshotFinishGuard {
                    inner: Arc::clone(&thread_inner),
                    slot: Arc::clone(&thread_slot),
                    finished: false,
                };
                #[cfg(test)]
                if let Some(gate) = thread_inner.snapshot_gate.lock().unwrap().clone() {
                    let (mu, cv) = &*gate;
                    let mut st = mu.lock().unwrap();
                    st.0 = true;
                    cv.notify_all();
                    while !st.1 {
                        st = cv.wait(st).unwrap();
                    }
                }
                let res = write_snapshot_from_view(
                    &thread_inner.dir,
                    &thread_inner.map,
                    view,
                    thread_inner.cfg.max_item_bytes,
                    thread_inner.cfg.full_fsync,
                );

                let final_res = match res {
                    Ok(stats) => {
                        thread_inner
                            .snap_bytes_out
                            .fetch_add(stats.bytes_written, Ordering::Relaxed);
                        {
                            let mut r = thread_inner.retention.lock().unwrap();
                            r.max_snapshot_end_lsn = r.max_snapshot_end_lsn.max(end_lsn);
                        }
                        // Published to `snapshot_recommended()` via `snapshot_running` Release/Acquire.
                        thread_inner
                            .covered_wal_bytes
                            .store(wal_bytes_at_sync, Ordering::Relaxed);
                        thread_inner
                            .last_snapshot_bytes
                            .store(stats.bytes_written, Ordering::Relaxed);
                        thread_inner.record_snapshot_success();

                        thread_inner.cleanup_and_refresh_oldest();
                        Ok(stats)
                    }
                    Err(e) => {
                        thread_inner.record_snapshot_failure(e.to_string());
                        Err(e)
                    }
                };

                // Clear flag BEFORE publishing result so callers waking from `wait()` can
                // immediately start the next snapshot.
                thread_inner
                    .snapshot_running
                    .store(false, Ordering::Release);
                {
                    let mut g = thread_slot.result.lock().unwrap();
                    *g = Some(final_res);
                    thread_slot.cv.notify_all();
                }
                finish_guard.finished = true;
            }) {
            Ok(h) => h,
            Err(e) => {
                // `sync()` already succeeded durably; report the thread-spawn failure via
                // `SnapshotHandle` so the caller still receives `end_lsn`.
                let err = Error::Io(e);
                self.inner.record_snapshot_failure(err.to_string());
                self.inner.snapshot_running.store(false, Ordering::Release);
                return Ok((end_lsn, SnapshotHandle::ready(Err(err))));
            }
        };

        self.snapshot_thread = Some(scan_handle);
        Ok((end_lsn, SnapshotHandle { slot }))
    }

    /// Returns `true` when uncovered on-disk WAL bytes (including commit frames and rolled
    /// WAL headers, even for empty epochs) have grown large enough to recommend a full snapshot.
    ///
    /// After a failed snapshot attempt, recommendations back off exponentially in WAL bytes
    /// written since the failure (from `1 * wal_file_threshold` up to the normal snapshot
    /// threshold) so persistent snapshot errors do not trigger a full-DB scan on every commit.
    pub fn snapshot_recommended(&self) -> bool {
        if self.inner.snapshot_running.load(Ordering::Acquire) {
            return false;
        }
        let total = self.inner.wal_bytes_at_open + self.inner.wal.disk_bytes_out();
        let covered = self.inner.covered_wal_bytes.load(Ordering::Relaxed);
        let uncovered = total.saturating_sub(covered);
        let threshold = WAL_CLEANUP_RATIO
            .saturating_mul(self.inner.wal.file_size_threshold())
            .max(self.inner.last_snapshot_bytes.load(Ordering::Relaxed));
        if uncovered < threshold {
            return false;
        }
        let consecutive = self
            .inner
            .consecutive_snapshot_failures
            .load(Ordering::Relaxed);
        if consecutive > 0 {
            let failed_at = self
                .inner
                .last_snapshot_failed_wal_bytes
                .load(Ordering::Relaxed);
            let shift = (consecutive - 1).min(63) as u32;
            let backoff = self
                .inner
                .wal
                .file_size_threshold()
                .saturating_mul(1u64 << shift)
                .min(threshold);
            if total.saturating_sub(failed_at) < backoff {
                return false;
            }
        }
        true
    }

    /// Return the timing and byte breakdown of the last [`Database::sync`] when
    /// [`Config::collect_sync_stats`] is enabled.
    pub fn last_sync_stats(&self) -> Option<SyncStats> {
        self.inner.wal.last_sync_stats()
    }

    /// Return a point-in-time snapshot of runtime metrics.
    pub fn stats(&self) -> DbStats {
        self.inner.stats(self.inner.wal.current_lsn())
    }

    /// Return a point-in-time memory and arena breakdown across all shards and the shared
    /// segment pool.
    ///
    /// Unlike [`Database::stats`], this briefly acquires each shard read lock in turn to sum
    /// per-shard arena, table, large-item, retained-version, and cleaner byte counters without
    /// adding atomic overhead to the read/write hot path.
    pub fn memory_stats(&self) -> MemoryStats {
        self.inner.map.memory_stats()
    }

    /// Synchronously run one serialized MVCC version-GC sweep and return reclaimed version count.
    ///
    /// If background segment cleaning hits its per-hold victim cap or OOM on any shard, this
    /// schedules `ramdb-bg` to continue sweeping remaining segments asynchronously.
    pub fn collect_garbage(&self) -> usize {
        self.inner.map.assert_not_in_callback();
        let sweep = {
            let _sweep = self.inner.gc_sweep_mu.lock().unwrap();
            let (gc_committed, active_views) = self.inner.tracker.gc_watermark();
            self.inner.map.gc_dirty_shards(gc_committed, &active_views)
        };
        if sweep.more_clean_work || sweep.hit_oom {
            self.inner.request_gc();
        }
        sweep.reclaimed
    }

    /// Set or clear the minimum LSN that background and post-snapshot cleanup must keep
    /// recoverable via [`Database::open_at_lsn`] or [`Database::open_truncate`].
    ///
    /// Passing `Some(lsn)` bounds future cleanup by `min(max_snapshot_end_lsn, lsn)`, preventing
    /// obsolete-file deletion from advancing `oldest_recoverable_lsn` past `lsn`. This allows
    /// multi-shard or multi-host deployments to snapshot independently without two-phase commit
    /// while guaranteeing ahead shards can always roll back to the last cluster-confirmed height.
    /// Passing `None` removes the retention floor.
    ///
    /// Lowering the floor (including transitioning from `None` to `Some(lsn)`) serializes against
    /// any in-flight cleanup before returning, so callers can immediately inspect
    /// `self.stats().oldest_recoverable_lsn <= lsn` to verify that `lsn` has not already expired.
    /// Lowering the floor cannot restore history that was already deleted prior to the call.
    ///
    /// Raising (or clearing) the floor asynchronously schedules cleanup if a completed snapshot
    /// was previously held back by the old floor.
    pub fn set_min_retained_lsn(&self, floor: Option<u64>) {
        let new_bound = floor.unwrap_or(u64::MAX);
        let mut cleanup_guard = None;

        let should_cleanup = loop {
            let mut r = self.inner.retention.lock().unwrap();
            let old_bound = r.min_retained_lsn.unwrap_or(u64::MAX);
            if new_bound < old_bound && cleanup_guard.is_none() {
                // Release `retention` before acquiring `cleanup_mu` to preserve lock order
                // (`cleanup_mu` -> `retention`) and serialize lowering against in-flight cleanup.
                drop(r);
                cleanup_guard = Some(self.inner.cleanup_mu.lock().unwrap());
                continue;
            }
            r.min_retained_lsn = floor;
            break new_bound > old_bound && r.max_snapshot_end_lsn > old_bound;
        };
        drop(cleanup_guard);

        if should_cleanup {
            self.inner.request_force_cleanup();
        }
    }

    /// Return the currently configured minimum retained LSN floor, if any.
    pub fn min_retained_lsn(&self) -> Option<u64> {
        self.inner.retention.lock().unwrap().min_retained_lsn
    }

    /// Request an asynchronous background cleanup of obsolete WAL and snapshot files.
    pub fn trigger_cleanup(&self) {
        self.inner.request_cleanup();
    }

    #[cfg(test)]
    pub(crate) fn set_snapshot_gate(&self, gate: Option<SnapshotGate>) {
        *self.inner.snapshot_gate.lock().unwrap() = gate;
    }

    #[cfg(test)]
    pub(crate) fn checked_out_segments(&self) -> usize {
        self.inner.map.arena_stats().0
    }

    #[cfg(test)]
    pub(crate) fn oom_skipped_victims(&self) -> u64 {
        self.inner.map.oom_skipped_victims()
    }

    #[cfg(test)]
    pub(crate) fn set_fail_segment_alloc(&self, fail: bool) {
        self.inner.map.segment_pool().set_fail_alloc(fail);
    }

    #[cfg(test)]
    pub(crate) fn debug_assert_invariants(&self) {
        self.inner.map.debug_assert_invariants();
    }

    #[cfg(test)]
    pub(crate) fn set_bg_gc_paused(&self, paused: bool) {
        let (mu, cv) = &*self.inner.bg_wakeup;
        {
            let mut st = mu.lock().unwrap();
            st.gc_paused = paused;
            if !paused {
                cv.notify_one();
            }
        }
        if paused {
            // Wait for any in-flight background GC sweep to finish so the caller observes a
            // quiesced `ramdb-bg` thread.
            let _sweep = self.inner.gc_sweep_mu.lock().unwrap();
        }
    }

    #[cfg(test)]
    pub(crate) fn wait_for_background_idle(&self) {
        // First wait for `ramdb-wal` to finish any post-commit rollover + `wal_grew_cb`.
        self.inner.wal.wait_for_idle();
        let (mu, cv) = &*self.inner.bg_wakeup;
        let mut st = mu.lock().unwrap();
        while !st.stop
            && !st.exited
            && (st.busy
                || st.cleanup_requested
                || st.force_cleanup_requested
                || (!st.gc_paused && st.gc_requested))
        {
            st = cv.wait(st).unwrap();
        }
        assert!(!st.exited || st.stop, "ramdb-bg thread exited unexpectedly");
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        // 1. Await any in-flight snapshot while all modules are alive.
        if let Some(h) = self.snapshot_thread.take() {
            let _ = h.join();
        }
        // 2. Stop background maintenance thread.
        {
            let (mu, cv) = &*self.inner.bg_wakeup;
            let mut st = mu.lock().unwrap_or_else(|e| e.into_inner());
            st.stop = true;
            cv.notify_all();
        }
        if let Some(h) = self.bg_thread.take() {
            let _ = h.join();
        }
        // 3. Synchronously shut down and join the WAL worker BEFORE releasing `DirLock`
        //    (even if detached `Reader`, `ReadView`, or `LatestReader` handles survive).
        self.inner.wal.shutdown();
    }
}

#[inline]
fn gc_paused(st: &BgState) -> bool {
    #[cfg(test)]
    {
        st.gc_paused
    }
    #[cfg(not(test))]
    {
        let _ = st;
        false
    }
}

fn background_loop(inner: Arc<Inner>) {
    let (mu, cv) = &*inner.bg_wakeup;
    let mut gc_retry_delay: Option<Duration> = None;
    let mut gc_retry_at: Option<Instant> = None;
    struct BgExitGuard<'a> {
        inner: &'a Inner,
        clean_stop: bool,
    }
    impl Drop for BgExitGuard<'_> {
        fn drop(&mut self) {
            if !self.clean_stop {
                self.inner.epoch_poisoned.store(true, Ordering::Release);
            }
            let (mu, cv) = &*self.inner.bg_wakeup;
            #[cfg_attr(not(test), allow(unused_mut, unused_variables))]
            let mut st = mu.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(test)]
            {
                st.busy = false;
                st.exited = true;
            }
            cv.notify_all();
        }
    }
    let mut exit_guard = BgExitGuard {
        inner: &inner,
        clean_stop: false,
    };

    loop {
        let (should_cleanup, force_cleanup, should_gc);
        {
            let mut st = mu.lock().unwrap();
            #[cfg(test)]
            if st.busy {
                st.busy = false;
                cv.notify_all();
            }
            loop {
                if st.stop {
                    exit_guard.clean_stop = true;
                    return;
                }
                let paused = gc_paused(&st);
                let retry_due = !paused && gc_retry_at.is_some_and(|at| Instant::now() >= at);
                if st.cleanup_requested
                    || st.force_cleanup_requested
                    || (!paused && st.gc_requested)
                    || retry_due
                {
                    should_cleanup = std::mem::replace(&mut st.cleanup_requested, false);
                    force_cleanup = std::mem::replace(&mut st.force_cleanup_requested, false);
                    should_gc = !paused && (st.gc_requested || retry_due);
                    if should_gc {
                        st.gc_requested = false;
                    }
                    #[cfg(test)]
                    {
                        st.busy = true;
                    }
                    break;
                }
                if !paused && let Some(at) = gc_retry_at {
                    let rem = at.saturating_duration_since(Instant::now());
                    let (next_st, _) = cv.wait_timeout(st, rem).unwrap();
                    st = next_st;
                } else {
                    st = cv.wait(st).unwrap();
                }
            }
        }

        if should_gc {
            let sweep = {
                let _sweep = inner.gc_sweep_mu.lock().unwrap();
                let (gc_committed, active_views) = inner.tracker.gc_watermark();
                #[cfg(test)]
                sync_point::hit(sync_point::SyncPoint::GcAfterWatermarkBeforeSweep);
                inner.map.gc_dirty_shards(gc_committed, &active_views)
            };
            if sweep.hit_oom {
                let delay = match gc_retry_delay {
                    None => GC_OOM_RETRY_INITIAL,
                    Some(prev) => prev.saturating_mul(2).min(GC_OOM_RETRY_MAX),
                };
                gc_retry_delay = Some(delay);
                gc_retry_at = Some(Instant::now() + delay);
            } else {
                gc_retry_delay = None;
                gc_retry_at = None;
                if sweep.more_clean_work {
                    // Re-arm `gc_requested` before clearing `st.busy` so idle databases keep
                    // sweeping remaining fragmented segments across bounded lock holds (and
                    // `wait_for_background_idle` does not observe a premature idle gap), while
                    // still honoring `stop` and `gc_paused` at the top of the loop. Under OOM,
                    // `gc_retry_at` backoff takes precedence and dirty shards retry on timer.
                    let stop = {
                        let mut st = mu.lock().unwrap();
                        if !st.stop {
                            st.gc_requested = true;
                        }
                        st.stop
                    };
                    if !stop {
                        thread::yield_now();
                    }
                }
            }
        }

        if force_cleanup {
            inner.cleanup_and_refresh_oldest();
        } else if should_cleanup {
            let log_bytes = {
                #[cfg(test)]
                let _best_effort = os::fault::enter_best_effort_cleanup();
                recovery::total_wal_bytes(&inner.dir)
            };
            if log_bytes >= WAL_CLEANUP_RATIO.saturating_mul(inner.wal.file_size_threshold()) {
                inner.cleanup_and_refresh_oldest();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ramdb_unit_{name}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn pending_sync_does_not_evict_a_published_timing() {
        let _io = os::fault::io_test_lock();
        let dir = temp_dir("pending_sync");
        let mut db = Database::open(
            &dir,
            Config {
                collect_sync_stats: true,
                ..Config::default()
            },
        )
        .unwrap();
        let reader = db.reader();
        for _ in 0..128 {
            db.sync().unwrap();
        }
        thread::scope(|scope| {
            let gate = sync_point::arm(sync_point::SyncPoint::PublishBeforeCommitted);
            scope.spawn(|| db.sync().unwrap());
            assert!(gate.wait_arrived());
            let samples = reader.recent_syncs().unwrap();
            assert!(samples.iter().map(|s| s.lsn).eq(1..=128));
        });
        assert!(
            reader
                .recent_syncs()
                .unwrap()
                .iter()
                .map(|s| s.lsn)
                .eq(2..=129)
        );
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn caught_unwind_after_wal_append_blocks_commit() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        let _io = os::fault::io_test_lock();
        for point in [
            sync_point::SyncPoint::WriteAfterHeadDropBeforeShardMutate,
            sync_point::SyncPoint::WriteAfterWalAppendBeforeShardLock,
        ] {
            for remove in [false, true] {
                let dir = temp_dir("post_wal_unwind");
                let cfg = Config {
                    wal_write_ahead_bytes: 1,
                    full_fsync: false,
                    ..Config::default()
                };
                let mut db = Database::open(&dir, cfg.clone()).unwrap();
                db.put(b"k", b"old").unwrap();
                db.sync().unwrap();

                sync_point::panic_once(point);
                let result = catch_unwind(AssertUnwindSafe(|| {
                    if remove {
                        db.remove(b"k")
                    } else {
                        db.put_tagged(b"k", 7, b"new")
                    }
                }));
                assert!(result.is_err());
                assert!(db.is_poisoned());
                assert!(matches!(db.sync(), Err(Error::Poisoned)));
                drop(db);

                let db = Database::open(&dir, cfg).unwrap();
                assert_eq!(db.stats().current_lsn, 1);
                assert_eq!(db.get(b"k").unwrap(), b"old");
                drop(db);
                std::fs::remove_dir_all(dir).unwrap();
            }
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn callback_write_reentry_panics_before_touching_the_write_head() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        let _io = os::fault::io_test_lock();
        let dir = temp_dir("callback_write");
        let cfg = Config {
            write_heads: 1,
            lock_shards: 2,
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg.clone()).unwrap();
        // Use a distinct shard so even a missing assertion cannot hang the test.
        let shard = |k: &[u8]| db.inner.map.shard_index(db.inner.map.hash_key(k));
        let key = (0u32..)
            .map(u32::to_le_bytes)
            .find(|k| shard(k) != shard(b"read"))
            .unwrap();
        db.put(b"read", b"v").unwrap();
        db.put(&key, b"original").unwrap();
        db.sync().unwrap();
        let reader = db.reader();
        for remove in [false, true] {
            let result = catch_unwind(AssertUnwindSafe(|| {
                reader.get_with(b"read", |_| {
                    if remove {
                        db.remove(&key)
                    } else {
                        db.put(&key, b"bad")
                    }
                })
            }));
            let panic = result.unwrap_err();
            let message = panic
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
                .unwrap();
            assert!(message.contains("re-entered the same database"));
            assert!(!db.inner.epoch_mutated.load(Ordering::Acquire));
            assert!(!db.is_poisoned());
        }
        // The single write head must still be usable and replay only accepted writes.
        db.put(b"next", b"ok").unwrap();
        db.sync().unwrap();
        drop(db);
        let db = Database::open(&dir, cfg).unwrap();
        assert_eq!(db.get(&key).unwrap(), b"original");
        assert_eq!(db.get(b"next").unwrap(), b"ok");
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn config_caps_shards_and_write_heads_before_allocation() {
        let mut cfg = Config {
            lock_shards: 65_536,
            write_heads: 65_536,
            ..Config::default()
        };
        cfg.validate().unwrap();
        for count in [1usize << (usize::BITS - 1), 131_072] {
            cfg.lock_shards = count;
            assert!(matches!(cfg.validate(), Err(Error::InvalidArgument(_))));
            cfg.lock_shards = 1;
            cfg.write_heads = count;
            assert!(matches!(cfg.validate(), Err(Error::InvalidArgument(_))));
            cfg.write_heads = 1;
        }
    }

    #[test]
    fn terminal_lsn_keeps_final_commit_readable_without_a_snapshot() {
        let _io = os::fault::io_test_lock();
        let dir = temp_dir("terminal_lsn");
        let cfg = Config {
            wal_file_threshold: 1, // Roll over to an empty WAL at MAX.
            full_fsync: false,
            ..Config::default()
        };
        let last = u64::MAX;
        for invalid in [0, last] {
            assert!(matches!(
                SnapshotWriter::create(&dir, invalid, &cfg),
                Err(Error::InvalidArgument(_))
            ));
            assert!(!dir.try_exists().unwrap());
        }
        let mut writer = SnapshotWriter::create(&dir, last - 1, &cfg).unwrap();
        writer.put(b"k", b"old").unwrap();
        writer.finish().unwrap();
        let mut db = Database::open(&dir, cfg.clone()).unwrap();
        let view = db.snapshot();
        db.put(b"k", b"final").unwrap();
        let (lsn, handle) = db.sync_and_snapshot().unwrap();
        assert_eq!(lsn, last);
        assert!(matches!(handle.wait(), Err(Error::InvalidArgument(_))));
        assert!(!dir.join(format!("{last}.snap")).exists());
        assert!(!dir.join(format!("__{last}.snap.tmp")).exists());
        assert_eq!(view.get(b"k").unwrap(), b"old");
        assert_eq!(db.stats().max_snapshot_end_lsn, last - 1);
        drop(view);
        for _ in 0..2 {
            assert!(matches!(
                db.put(b"k", b"lost"),
                Err(Error::InvalidArgument(_))
            ));
            assert!(matches!(db.remove(b"k"), Err(Error::InvalidArgument(_))));
            assert!(matches!(db.sync(), Err(Error::InvalidArgument(_))));
            assert!(!db.is_poisoned());
            assert_eq!(db.get(b"k").unwrap(), b"final");
            assert_eq!(db.reader().get(b"k").unwrap(), b"final");
            drop(db);
            assert!(dir.join(format!("{last}.log")).is_file());
            assert_eq!(Database::verify(&dir).unwrap(), last);
            db = Database::open(&dir, cfg.clone()).unwrap();
        }
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn durable_creation_rejects_non_directory_leaf() {
        let _io_lock = os::fault::io_test_lock();
        let file = temp_dir("file");
        std::fs::write(&file, b"existing").unwrap();
        assert_eq!(
            os::create_dir_all_durable(&file, false).unwrap_err().kind(),
            std::io::ErrorKind::NotADirectory
        );
        std::fs::remove_file(file).unwrap();
    }

    #[test]
    fn durable_reopen_syncs_parent_after_interrupted_mkdir() {
        use crate::os::fault::{FaultGuard, FaultSpec};
        use crate::os::trace::{TraceEvent, TraceGuard};

        let root = temp_dir("interrupted_mkdir");
        let dir = root.join("db");
        std::fs::create_dir(&root).unwrap();
        let cfg = Config {
            full_fsync: false,
            ..Config::default()
        };
        {
            // Skip the existing ancestor barrier, then fail the new entry's parent sync.
            let _fault = FaultGuard::install(FaultSpec::FailSyncDir {
                skip: 1,
                raw_os_error: libc::EIO,
            });
            assert!(matches!(
                Database::open(&dir, cfg.clone()),
                Err(Error::Io(_))
            ));
            assert!(dir.is_dir() && !dir.join("LOCK").exists());
        }

        let trace = TraceGuard::start(&root);
        let mut db = Database::open(&dir, cfg).unwrap();
        db.put(b"k", b"v").unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        drop(db);
        assert!(
            trace
                .finish()
                .iter()
                .any(|e| matches!(e, TraceEvent::SyncDir))
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn durable_creation_syncs_existing_ancestor_before_descending() {
        use crate::os::trace::{TraceEvent, TraceGuard};

        for exclusive in [false, true] {
            let root = temp_dir("interrupted_parent");
            let parent = root.join("parent");
            std::fs::create_dir_all(&parent).unwrap();
            let trace = TraceGuard::start(&root);
            let dir = parent.join("db");
            if exclusive {
                os::create_dir_exclusive_durable(&dir, false).unwrap();
            } else {
                os::create_dir_all_durable(&dir, false).unwrap();
            }
            assert!(
                trace
                    .finish()
                    .iter()
                    .any(|e| matches!(e, TraceEvent::SyncDir))
            );
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn segment_alloc_failure_returns_no_memory_poisons_db_and_preserves_readers() {
        let _io_lock = crate::os::fault::io_test_lock();
        let dir = temp_dir("seg_alloc_oom");
        let cfg = Config {
            lock_shards: 1,
            initial_buckets: 16,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg.clone()).unwrap();
        db.put(b"k1", b"committed-v1").unwrap();
        assert_eq!(db.sync().unwrap(), 1);

        let reader = db.reader();
        let view = db.snapshot();
        let latest = db.latest_reader();

        // Inject segment allocation failure; fill the single shard's active 64 KiB head until
        // rollover requires a fresh segment.
        db.set_fail_segment_alloc(true);
        let chunk = vec![0xABu8; 8 * 1024];
        let mut hit_oom = false;
        for i in 0..32u32 {
            let key = format!("fill-{i}");
            match db.put(key.as_bytes(), &chunk) {
                Ok(()) => {}
                Err(Error::NoMemory) => {
                    hit_oom = true;
                    break;
                }
                Err(other) => panic!("expected Error::NoMemory, got {other:?}"),
            }
        }
        assert!(
            hit_oom,
            "expected put to fail with Error::NoMemory on segment rollover"
        );

        // Readers on the exact same shard keep working (shard RwLock was NOT poisoned).
        assert_eq!(
            reader.get(b"k1").as_deref(),
            Some(b"committed-v1".as_slice())
        );
        assert_eq!(view.get(b"k1").as_deref(), Some(b"committed-v1".as_slice()));
        assert_eq!(
            latest.get(b"k1").as_deref(),
            Some(b"committed-v1".as_slice())
        );
        assert_eq!(db.get(b"k1").as_deref(), Some(b"committed-v1".as_slice()));

        // Database is permanently poisoned (fail-stop) even if allocation later recovers.
        db.set_fail_segment_alloc(false);
        assert!(matches!(db.put(b"k2", b"v2"), Err(Error::Poisoned)));
        assert!(matches!(db.sync(), Err(Error::Poisoned)));

        drop(latest);
        drop(view);
        drop(reader);
        drop(db);

        // Reopen cleanly recovers committed LSN 1 without the uncommitted epoch.
        let reopened = Database::open(&dir, cfg).unwrap();
        assert_eq!(reopened.stats().current_lsn, 1);
        assert_eq!(
            reopened.get(b"k1").as_deref(),
            Some(b"committed-v1".as_slice())
        );
        assert_eq!(reopened.get(b"fill-0"), None);
        drop(reopened);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn background_gc_survives_segment_alloc_failure_and_retries_later() {
        let _io_lock = crate::os::fault::io_test_lock();
        let dir = temp_dir("gc_oom_retry");
        let cfg = Config {
            lock_shards: 1,
            initial_buckets: 256,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg).unwrap();
        // Park `ramdb-bg` GC so GC only runs via explicit `collect_garbage()` calls, avoiding
        // any scheduling race between `sync()` wakeups and OOM arming.
        db.set_bg_gc_paused(true);

        // Fill ~16 segments (~1 MiB) with 4 KiB values across 240 keys.
        let val = vec![0x55u8; 4096];
        for i in 0..240u32 {
            db.put(format!("k-{i:03}").as_bytes(), &val).unwrap();
        }
        db.sync().unwrap();

        // Pin a view while deleting 75% of keys so the 60 surviving keys (~240 KiB, spanning
        // multiple segments) plus dead tombstones/history force survivor-segment allocations
        // when GC runs after unpinning.
        let pin = db.snapshot();
        for i in 0..240u32 {
            if i % 4 != 0 {
                db.remove(format!("k-{i:03}").as_bytes()).unwrap();
            }
        }
        db.sync().unwrap();

        db.set_fail_segment_alloc(true);
        drop(pin);
        let _ = db.collect_garbage();

        // Under OOM: GC must not panic, must skip at least one fragmented victim, and must leave
        // readers returning exact committed values.
        let skipped_under_oom = db.oom_skipped_victims();
        assert!(
            skipped_under_oom > 0,
            "expected cleaner to skip at least one fragmented victim under OOM"
        );
        let reader = db.reader();
        for i in 0..240u32 {
            let k = format!("k-{i:03}");
            if i % 4 == 0 {
                assert_eq!(reader.get(k.as_bytes()).as_deref(), Some(val.as_slice()));
            } else {
                assert_eq!(reader.get(k.as_bytes()), None);
            }
        }
        let segs_before = db.checked_out_segments();

        // Restore allocation: GC retry must reclaim segments without further OOM skips, and GC
        // OOM must not have poisoned the database for subsequent writes.
        db.set_fail_segment_alloc(false);
        let _ = db.collect_garbage();
        let segs_after = db.checked_out_segments();
        assert!(
            segs_after < segs_before,
            "expected GC retry to reclaim segments (before={segs_before}, after={segs_after})"
        );
        assert_eq!(
            db.oom_skipped_victims(),
            skipped_under_oom,
            "retry after clearing OOM should not skip additional victims"
        );

        db.put(b"post-oom", b"ok").unwrap();
        db.sync().unwrap();
        assert_eq!(reader.get(b"post-oom").as_deref(), Some(b"ok".as_slice()));

        for i in 0..240u32 {
            let k = format!("k-{i:03}");
            if i % 4 == 0 {
                assert_eq!(reader.get(k.as_bytes()).as_deref(), Some(val.as_slice()));
            } else {
                assert_eq!(reader.get(k.as_bytes()), None);
            }
        }

        drop(reader);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn background_gc_schedules_retry_after_oom_without_new_activity() {
        let _io_lock = crate::os::fault::io_test_lock();
        let dir = temp_dir("gc_oom_bg_retry");
        let cfg = Config {
            lock_shards: 1,
            initial_buckets: 256,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg).unwrap();
        db.set_bg_gc_paused(true);

        let val = vec![0x55u8; 4096];
        for i in 0..240u32 {
            db.put(format!("k-{i:03}").as_bytes(), &val).unwrap();
        }
        db.sync().unwrap();

        let pin = db.snapshot();
        for i in 0..240u32 {
            if i % 4 != 0 {
                db.remove(format!("k-{i:03}").as_bytes()).unwrap();
            }
        }
        db.sync().unwrap();

        // Arm OOM, release the view, and unpause `ramdb-bg` so the background thread runs GC
        // under OOM and arms its backoff retry timer.
        db.set_fail_segment_alloc(true);
        drop(pin);
        db.set_bg_gc_paused(false);

        let deadline = Instant::now() + Duration::from_secs(5);
        while db.oom_skipped_victims() == 0 {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for ramdb-bg to hit OOM"
            );
            thread::sleep(Duration::from_millis(5));
        }
        // Hold `gc_sweep_mu` after the first OOM sweep finishes so `segs_before` is captured
        // and OOM is cleared atomically with respect to the next scheduled retry sweep.
        let segs_before = {
            let _sweep = db.inner.gc_sweep_mu.lock().unwrap();
            let segs = db.checked_out_segments();
            db.set_fail_segment_alloc(false);
            segs
        };

        // Perform NO new writes, view drops, or manual `collect_garbage()` calls: `ramdb-bg`
        // must automatically wake on its backoff timer and reclaim segments.
        let retry_deadline = Instant::now() + Duration::from_secs(5);
        while db.checked_out_segments() >= segs_before {
            assert!(
                Instant::now() < retry_deadline,
                "ramdb-bg failed to retry GC automatically after OOM cleared (segs={})",
                db.checked_out_segments()
            );
            thread::sleep(Duration::from_millis(5));
        }

        let reader = db.reader();
        for i in 0..240u32 {
            let k = format!("k-{i:03}");
            if i % 4 == 0 {
                assert_eq!(reader.get(k.as_bytes()).as_deref(), Some(val.as_slice()));
            } else {
                assert_eq!(reader.get(k.as_bytes()), None);
            }
        }

        drop(reader);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn overlapping_sync_and_snapshot_returns_busy_deterministically() {
        let _io_lock = crate::os::fault::io_test_lock();
        let dir = temp_dir("snap_busy_gate");
        let cfg = Config::default();
        let mut db = Database::open(&dir, cfg).unwrap();
        db.put(b"k1", b"v1").unwrap();

        let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
        *db.inner.snapshot_gate.lock().unwrap() = Some(Arc::clone(&gate));

        let (snap_lsn, handle) = db.sync_and_snapshot().unwrap();
        assert_eq!(snap_lsn, 1);

        // Wait until the snapshot thread is guaranteed to be running and paused inside the gate.
        {
            let (mu, cv) = &*gate;
            let mut st = mu.lock().unwrap();
            while !st.0 {
                st = cv.wait(st).unwrap();
            }
        }

        // Overlapping sync_and_snapshot must still commit its epoch and report Error::Busy,
        // without counting as a snapshot failure.
        db.put(b"k2", b"v2").unwrap();
        let (busy_lsn, busy_handle) = db.sync_and_snapshot().unwrap();
        assert_eq!(busy_lsn, 2);
        assert!(matches!(busy_handle.wait(), Err(Error::Busy)));
        assert_eq!(db.stats().snapshot_failures, 0);
        assert_eq!(db.stats().last_snapshot_error, None);

        // Release the first snapshot and verify it completes cleanly at LSN 1.
        {
            let (mu, cv) = &*gate;
            let mut st = mu.lock().unwrap();
            st.1 = true;
            cv.notify_all();
        }
        let stats = handle.wait().unwrap();
        assert_eq!(stats.end_lsn, 1);
        assert_eq!(stats.items, 1);

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn same_epoch_overwrites_schedule_segment_cleaning_without_history() {
        let _io_lock = os::fault::io_test_lock();
        let dir = temp_dir("same_epoch_overwrites");
        let cfg = Config {
            lock_shards: 1,
            initial_buckets: 256,
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg).unwrap();
        // A 12-byte header, four-byte key and 4,080-byte value fill 1/16 of a segment.
        let original = [1; 4080];
        let replacement = [2; 4076];
        for i in 0u32..160 {
            db.put(&i.to_le_bytes(), &original).unwrap();
        }
        assert_eq!(db.checked_out_segments(), 10);
        // Leave each original segment 56.25% live, between the two cleaner thresholds.
        for i in 0u32..160 {
            if i % 16 < 7 {
                db.put(&i.to_le_bytes(), &replacement).unwrap();
            }
        }
        let fragmented = db.checked_out_segments();
        assert_eq!(db.sync().unwrap(), 1);
        db.collect_garbage();
        assert!(
            db.checked_out_segments() < fragmented,
            "still holding {fragmented} segments"
        );
        assert_eq!(db.stats().retained_old_versions, 0);
        let reader = db.reader();
        for i in 0u32..160 {
            let expected: &[u8] = if i % 16 < 7 { &replacement } else { &original };
            assert_eq!(reader.get(&i.to_le_bytes()).as_deref(), Some(expected));
        }
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn background_gc_bounded_cleaner_reclaims_backlog_without_writes() {
        let _io_lock = crate::os::fault::io_test_lock();
        let dir = temp_dir("bg_bounded_clean");
        let cfg = Config {
            lock_shards: 1,
            initial_buckets: 1024,
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg).unwrap();

        // ~4 KiB values -> ~15 items per 64 KiB segment; 600 keys span ~40 segments (>4x the
        // per-hold victim cap of 8).
        let val = vec![0x4Au8; 4064];
        for i in 0..600u32 {
            db.put(format!("k-{i:04}").as_bytes(), &val).unwrap();
        }
        db.sync().unwrap();
        let segs_full = db.checked_out_segments();
        assert!(segs_full >= 35, "expected >= 35 segments, got {segs_full}");

        // Pin a view while deleting 80% of keys so all segments become fragmented once unpinned.
        let pin = db.snapshot();
        for i in 0..600u32 {
            if i % 5 != 0 {
                db.remove(format!("k-{i:04}").as_bytes()).unwrap();
            }
        }
        db.sync().unwrap();

        // Dropping the last view with NO subsequent writes or manual `collect_garbage()` calls
        // must drive `ramdb-bg` through all bounded cleaning slices until fully compacted.
        drop(pin);
        let deadline = Instant::now() + Duration::from_secs(5);
        while db.checked_out_segments() > 12 {
            assert!(
                Instant::now() < deadline,
                "ramdb-bg did not drain bounded cleaning backlog (segs={})",
                db.checked_out_segments()
            );
            thread::sleep(Duration::from_millis(5));
        }

        let reader = db.reader();
        for i in 0..600u32 {
            let k = format!("k-{i:04}");
            if i % 5 == 0 {
                assert_eq!(reader.get(k.as_bytes()).as_deref(), Some(val.as_slice()));
            } else {
                assert_eq!(reader.get(k.as_bytes()), None);
            }
        }
        drop(reader);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn collect_garbage_schedules_bg_continuation_on_budget_exhaustion() {
        let _io_lock = crate::os::fault::io_test_lock();
        let dir = temp_dir("collect_gc_continue");
        let cfg = Config {
            lock_shards: 1,
            initial_buckets: 1024,
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg).unwrap();
        db.set_bg_gc_paused(true);

        // 480 keys x 4 KiB = 30 segments. Delete 7 of every 16 keys (~56% live per segment,
        // above the 50% foreground cap and below the 65% background cap) so all ~30 segments
        // remain closed victims waiting for background cleaning.
        let val = vec![0x6Bu8; 4064];
        for i in 0..480u32 {
            db.put(format!("c-{i:04}").as_bytes(), &val).unwrap();
        }
        db.sync().unwrap();
        let pin = db.snapshot();
        for i in 0..480u32 {
            if i % 16 < 7 {
                db.remove(format!("c-{i:04}").as_bytes()).unwrap();
            }
        }
        db.sync().unwrap();
        drop(pin);

        // One synchronous call prunes history and cleans only the per-hold victim cap (8),
        // leaving >20 fragmented segments and re-arming `ramdb-bg`.
        let _ = db.collect_garbage();
        let segs_after_one = db.checked_out_segments();
        assert!(
            segs_after_one >= 24,
            "single collect_garbage should clean only a bounded slice (after_one={segs_after_one})"
        );

        // Unpausing `ramdb-bg` with no new writes must finish the remaining backlog.
        db.set_bg_gc_paused(false);
        db.wait_for_background_idle();
        let segs_final = db.checked_out_segments();
        assert!(
            segs_final < segs_after_one && segs_final <= 20,
            "ramdb-bg did not finish backlog scheduled by collect_garbage (after_one={segs_after_one}, final={segs_final})"
        );

        let reader = db.reader();
        for i in 0..480u32 {
            let k = format!("c-{i:04}");
            if i % 16 >= 7 {
                assert_eq!(reader.get(k.as_bytes()).as_deref(), Some(val.as_slice()));
            } else {
                assert_eq!(reader.get(k.as_bytes()), None);
            }
        }
        drop(reader);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn background_gc_shutdown_during_backlog_exits_cleanly() {
        let _io_lock = crate::os::fault::io_test_lock();
        let dir = temp_dir("bg_backlog_shutdown");
        let cfg = Config {
            lock_shards: 1,
            initial_buckets: 2048,
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg).unwrap();
        let val = vec![0x9Cu8; 4064];
        for i in 0..1024u32 {
            db.put(format!("s-{i:04}").as_bytes(), &val).unwrap();
        }
        db.sync().unwrap();
        let pin = db.snapshot();
        for i in 0..1024u32 {
            if i % 5 != 0 {
                db.remove(format!("s-{i:04}").as_bytes()).unwrap();
            }
        }
        db.sync().unwrap();
        drop(pin);
        // Immediately drop `db` while `ramdb-bg` has a large multi-sweep backlog.
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cleanup_advances_oldest_recoverable_lsn_when_post_unlink_readdir_fails() {
        use crate::os::fault::{FaultGuard, FaultSpec};

        let guard = FaultGuard::disarmed();
        let dir = temp_dir("cleanup_watermark_wal_readdir_fail");
        let cfg = Config {
            lock_shards: 16,
            write_heads: 2,
            wal_file_threshold: 256,
            wal_write_ahead_bytes: 0,
            min_retained_lsn: Some(0),
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg).unwrap();
        for i in 0..3u64 {
            db.put(format!("k{i}").as_bytes(), &[i as u8; 512]).unwrap();
            if i == 2 {
                let (_, h) = db.sync_and_snapshot().unwrap();
                h.wait().unwrap();
            } else {
                db.sync().unwrap();
            }
        }
        assert_eq!(db.stats().oldest_recoverable_lsn, 0);
        assert!(dir.join("0.log").exists());

        // Drain post-commit WAL rollover and `ramdb-bg` before arming the global `FailNth`
        // counter so background work cannot steal the first two hooked ops.
        db.inner.wal.wait_for_idle();
        db.wait_for_background_idle();

        // Clear retention floor directly so `ramdb-bg` does not race our fault injection,
        // then run `cleanup_and_refresh_oldest` with persistent EIO starting right after
        // `remove_file("0.log")` (op 0 = cleanup `read_dir`, op 1 = `remove_file("0.log")`,
        // op 2+ = `sync_dir` fails).
        db.inner.retention.lock().unwrap().min_retained_lsn = None;
        guard.set(Some(FaultSpec::FailNth {
            skip: 2,
            persistent: true,
            partial_write_bytes: None,
            raw_os_error: libc::EIO,
        }));
        db.inner.cleanup_and_refresh_oldest();
        guard.set(None);

        assert!(
            !dir.join("0.log").exists(),
            "0.log should have been unlinked before fault injection fired"
        );
        assert_eq!(
            db.stats().oldest_recoverable_lsn,
            3,
            "oldest_recoverable_lsn must not advertise expired LSN 0 after 0.log unlink + sync_dir/read_dir failure"
        );

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cleanup_advances_oldest_recoverable_lsn_when_older_snap_unlink_fails_refresh() {
        use crate::os::fault::{FaultGuard, FaultSpec};

        let guard = FaultGuard::disarmed();
        let dir = temp_dir("cleanup_watermark_snap_readdir_fail");
        let cfg = Config {
            lock_shards: 16,
            write_heads: 2,
            wal_file_threshold: 256,
            wal_write_ahead_bytes: 0,
            min_retained_lsn: None,
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg).unwrap();
        // Create 2.snap and let cleanup remove 0.log so oldest_recoverable_lsn == 2.
        for i in 0..2u64 {
            db.put(format!("a{i}").as_bytes(), &[i as u8; 512]).unwrap();
            if i == 1 {
                let (_, h) = db.sync_and_snapshot().unwrap();
                h.wait().unwrap();
            } else {
                db.sync().unwrap();
            }
        }
        assert_eq!(db.stats().oldest_recoverable_lsn, 2);
        assert!(dir.join("2.snap").exists());
        assert!(!dir.join("0.log").exists());

        // Pin LSN 2, create 4.snap so both 2.snap and 4.snap exist on disk.
        db.set_min_retained_lsn(Some(2));
        for i in 2..4u64 {
            db.put(format!("a{i}").as_bytes(), &[i as u8; 512]).unwrap();
            if i == 3 {
                let (_, h) = db.sync_and_snapshot().unwrap();
                h.wait().unwrap();
            } else {
                db.sync().unwrap();
            }
        }
        assert_eq!(db.stats().oldest_recoverable_lsn, 2);
        assert!(dir.join("2.snap").exists());
        assert!(dir.join("4.snap").exists());

        db.inner.wal.wait_for_idle();
        db.wait_for_background_idle();

        // Clear retention floor directly and inject persistent EIO after Phase 1 unlinks 2.snap:
        // op 0 = cleanup `read_dir`, op 1 = `remove_file("2.snap")`, op 2+ = `sync_dir` fails.
        db.inner.retention.lock().unwrap().min_retained_lsn = None;
        guard.set(Some(FaultSpec::FailNth {
            skip: 2,
            persistent: true,
            partial_write_bytes: None,
            raw_os_error: libc::EIO,
        }));
        db.inner.cleanup_and_refresh_oldest();
        guard.set(None);

        assert!(
            !dir.join("2.snap").exists(),
            "2.snap should have been unlinked before fault injection fired"
        );
        assert_eq!(
            db.stats().oldest_recoverable_lsn,
            4,
            "oldest_recoverable_lsn must not advertise expired LSN 2 after 2.snap unlink + sync_dir/read_dir failure"
        );

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cleanup_unlink_non_mutating_errors_preserve_watermark() {
        use crate::os::fault::{FaultGuard, FaultSpec};

        let guard = FaultGuard::disarmed();
        let dir = temp_dir("cleanup_watermark_unlink_err_semantics");
        let cfg = Config {
            lock_shards: 16,
            write_heads: 2,
            wal_file_threshold: 256,
            wal_write_ahead_bytes: 0,
            min_retained_lsn: Some(0),
            full_fsync: false,
            ..Config::default()
        };
        let mut db = Database::open(&dir, cfg).unwrap();
        for i in 0..3u64 {
            db.put(format!("u{i}").as_bytes(), &[i as u8; 512]).unwrap();
            if i == 2 {
                let (_, h) = db.sync_and_snapshot().unwrap();
                h.wait().unwrap();
            } else {
                db.sync().unwrap();
            }
        }
        assert_eq!(db.stats().oldest_recoverable_lsn, 0);
        assert!(dir.join("0.log").exists());

        db.inner.wal.wait_for_idle();
        db.wait_for_background_idle();
        db.inner.retention.lock().unwrap().min_retained_lsn = None;

        // Non-mutating unlink errors (EACCES, ENOMEM) leave 0.log intact on disk, so the
        // watermark must stay at 0 rather than falsely reporting recoverable history as expired.
        for errno in [libc::EACCES, libc::ENOMEM] {
            guard.set(Some(FaultSpec::FailRemoveFile {
                skip: 0,
                raw_os_error: errno,
            }));
            db.inner.cleanup_and_refresh_oldest();
            guard.set(None);
            assert!(dir.join("0.log").exists());
            assert_eq!(db.stats().oldest_recoverable_lsn, 0);
        }

        // When both unlink and metadata probe fail (ambiguous entry state), fail closed to 3;
        // once the fault clears and LSN 0 is pinned, the next successful listing reconciles
        // the watermark back to 0 since 0.log is still intact on disk.
        guard.set(Some(FaultSpec::FailNth {
            skip: 2,
            persistent: true,
            partial_write_bytes: None,
            raw_os_error: libc::EIO,
        }));
        // Op 0 = flush dirty sync_dir, op 1 = cleanup read_dir, op 2 = remove_file("0.log") fails,
        // op 3 = entry_gone_or_unreadable metadata check fails.
        db.inner.cleanup_and_refresh_oldest();
        guard.set(None);
        assert!(dir.join("0.log").exists());
        assert_eq!(db.stats().oldest_recoverable_lsn, 3);

        db.inner.retention.lock().unwrap().min_retained_lsn = Some(0);
        db.inner.cleanup_and_refresh_oldest();
        assert_eq!(db.stats().oldest_recoverable_lsn, 0);
        db.inner.retention.lock().unwrap().min_retained_lsn = None;

        // Next pass unlinks 0.log and fails its post-unlink sync_dir (op 0): the watermark
        // advances to 3 immediately after unlink without needing a post-cleanup read_dir.
        guard.set(Some(FaultSpec::FailSyncDir {
            skip: 0,
            raw_os_error: libc::EIO,
        }));
        db.inner.cleanup_and_refresh_oldest();
        guard.set(None);
        assert!(!dir.join("0.log").exists());
        assert_eq!(db.stats().oldest_recoverable_lsn, 3);

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// Run the published quick start as a doctest.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;
