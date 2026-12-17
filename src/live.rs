//! Opt-in live (uncommitted-inclusive) read handle and partitioned batch write API.
//!
//! Most applications should use [`crate::Reader`], [`crate::ReadView`], and [`crate::Epoch`],
//! which isolate readers from uncommitted writes until [`crate::Database::sync`] completes.
//!
//! This module exists for embedders whose own concurrency protocol publishes uncommitted
//! in-memory state to readers before `sync()` finishes, or that need to apply pre-partitioned,
//! ordered operation batches in parallel across a single epoch.

use std::sync::Arc;

use crate::map::ShardedMap;

/// A single write operation in an ordered partition passed to
/// [`crate::Database::apply_partitions`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionOp<'a> {
    /// Insert or overwrite `key` with a 1-byte `tag` and `value`.
    Put {
        /// Key bytes (must be non-empty).
        key: &'a [u8],
        /// 1-byte record tag stored alongside the value.
        tag: u8,
        /// Value bytes.
        value: &'a [u8],
    },
    /// Delete `key`.
    Remove {
        /// Key bytes (must be non-empty).
        key: &'a [u8],
    },
}

/// Cloneable, thread-safe read handle (`Send + Sync`) observing the **latest in-memory state**,
/// including **uncommitted writes** in the current epoch.
///
/// Obtain a `LatestReader` from [`crate::Database::latest_reader`].
///
/// # Semantics and Safety Contracts
/// - **Uncommitted visibility:** Reads observe mutations as soon as the writer updates the
///   target shard, before [`crate::Database::sync`] completes. Unlike [`crate::Reader`] and
///   [`crate::ReadView`], `LatestReader` provides no snapshot isolation across keys.
/// - **Ignores database poison:** If a dirty [`crate::Epoch`] or a failed
///   [`crate::Database::apply_partitions`] call poisons the parent [`crate::Database`],
///   `LatestReader` still reads whatever in-memory mutations occurred prior to failure.
///   Embedders that publish uncommitted state through `LatestReader` must fail-stop or stop
///   serving reads if the writer poisons.
/// - **Per-shard synchronization:** Each write acquires and releases the target key's shard
///   write lock, and each read acquires and releases that shard's read lock. Once a write
///   returns, any later read of that key (including cross-key visibility ordered by external
///   release/acquire synchronization) observes the write.
/// - **Non-reentrant callbacks:** Callback methods (`get_with`, `get_tagged_with`, `for_each`,
///   `for_each_tagged`, `scan_partition_tagged`) execute while holding a shard read lock and
///   must not re-enter the database.
/// - **Detached lifecycle:** Holds only a reference to the in-memory map (never `WalWriter` or
///   `LOCK`), so a surviving `LatestReader` never delays WAL shutdown or `LOCK` release when
///   [`crate::Database`] is dropped.
#[derive(Clone)]
pub struct LatestReader {
    map: Arc<ShardedMap>,
}

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<LatestReader>();
};

impl LatestReader {
    pub(crate) fn new(map: Arc<ShardedMap>) -> Self {
        Self { map }
    }

    /// Read latest value (including uncommitted writes in the current epoch).
    #[inline]
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.map.get_latest(key)
    }

    /// Read latest 1-byte record tag and value (including uncommitted writes in the current
    /// epoch). Both are read from the same entry under one shard read lock.
    #[inline]
    pub fn get_tagged(&self, key: &[u8]) -> Option<(u8, Vec<u8>)> {
        self.map.get_latest_tagged(key)
    }

    /// Read latest value into `out` (including uncommitted writes in the current epoch),
    /// returning `true` if found (leaving `out` untouched when absent).
    #[inline]
    pub fn get_into(&self, key: &[u8], out: &mut Vec<u8>) -> bool {
        self.map.get_latest_into(key, out)
    }

    /// Read latest value into `out` (including uncommitted writes in the current epoch),
    /// returning `Some(tag)` if found (leaving `out` untouched when absent).
    #[inline]
    pub fn get_tagged_into(&self, key: &[u8], out: &mut Vec<u8>) -> Option<u8> {
        self.map.get_latest_tagged_into(key, out)
    }

    /// Read latest value via callback under the shard read lock (including uncommitted writes).
    /// The callback must not re-enter the database.
    #[inline]
    pub fn get_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        self.map.get_latest_with(key, f)
    }

    /// Read latest 1-byte record tag and value via callback under the shard read lock
    /// (including uncommitted writes). The callback must not re-enter the database.
    #[inline]
    pub fn get_tagged_with<R>(&self, key: &[u8], f: impl FnOnce(u8, &[u8]) -> R) -> Option<R> {
        self.map.get_latest_tagged_with(key, f)
    }

    /// Read latest value byte length (including uncommitted writes).
    #[inline]
    pub fn get_size(&self, key: &[u8]) -> Option<usize> {
        self.map.get_latest_size(key)
    }

    /// Visit all latest live items (including uncommitted writes).
    /// The callback runs under each shard read lock and must not re-enter the database.
    pub fn for_each(&self, f: impl FnMut(&[u8], &[u8])) {
        self.map.for_each_latest(f);
    }

    /// Visit all latest live items with their 1-byte record tags (including uncommitted writes).
    /// The callback runs under each shard read lock and must not re-enter the database.
    pub fn for_each_tagged(&self, f: impl FnMut(&[u8], u8, &[u8])) {
        self.map.for_each_latest_tagged(f);
    }

    /// Return the number of disjoint opaque scan partitions covering the table.
    ///
    /// Callers can divide `0..self.scan_partition_count()` across their own worker pool and
    /// call [`LatestReader::scan_partition_tagged`] on each index in parallel. Do not rely on
    /// any specific relationship between partition indices and key hashing.
    #[inline]
    pub fn scan_partition_count(&self) -> usize {
        self.map.shard_count()
    }

    /// Visit every latest live item in opaque scan `partition` with its 1-byte record tag
    /// (including uncommitted writes).
    ///
    /// Scanning all partitions `0..self.scan_partition_count()` while no writes are in flight
    /// visits every live item in the database exactly once. The callback runs under a shard
    /// read lock and must not re-enter the database.
    ///
    /// # Panics
    /// Panics if `partition >= self.scan_partition_count()`.
    pub fn scan_partition_tagged(&self, partition: usize, f: impl FnMut(&[u8], u8, &[u8])) {
        assert!(
            partition < self.map.shard_count(),
            "scan partition {partition} out of bounds (count {})",
            self.map.shard_count()
        );
        self.map.for_each_shard_latest_tagged(partition, f);
    }
}
