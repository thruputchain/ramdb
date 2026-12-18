//! Disaggregated sharded backend (`ShardedBackend`) backed by a `ramdb-shard` cluster
//! and the TC durable redo log (`tc_log`).

use std::collections::HashMap;
use std::io::{self, Write as _};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use ramdb::TornTailReason;
use ramdb::format::MAX_CHUNK_BYTES;
use ramdb_shard::proto::{
    APPLY_BLOCK_HEADER_BYTES, MAX_APPLY_OPS, MAX_FRAME_BYTES, apply_op_encoded_bytes,
};
use ramdb_shard::{
    ClusterConfig, Coordinator, PartitionConfig, ReadAtError, ShardReadPool,
    WriteOp as ShardWriteOp,
};

use crate::commit::{BatchExecution, PendingCommit, ReplySlot, TxDecision};
use crate::conflict::ConflictTable;
use crate::error::{Result, TxError};
use crate::tc_log::TcLog;

/// Configuration for opening a disaggregated [`crate::TxEngine`] backed by a `ramdb-shard`
/// cluster and a local TC durable redo log.
#[derive(Clone, Debug)]
pub struct ShardedTxConfig {
    /// Target `ramdb-shard` cluster topology, partition function, endpoints, and timeouts.
    pub cluster: ClusterConfig,
    /// Maximum logical item size enforced on `Tx::put`/`Tx::remove` (`24 + key_len + val_len`).
    /// Must be in `25..=ramdb::format::MAX_CHUNK_BYTES` and should not exceed the
    /// `ramdb::Config::max_item_bytes` configured on the shard servers.
    pub max_item_bytes: usize,
    /// Maximum concurrent TCP read connections pooled per shard (default `32`).
    pub read_pool_conns_per_shard: usize,
    /// Roll over the TC redo log to a new `.tlog` segment after this many bytes (default `64 MiB`).
    pub tc_log_segment_bytes: u64,
    /// On macOS: `true` (default) uses `F_FULLFSYNC` (`File::sync_all`) for the TC redo log;
    /// `false` uses `fsync` (`File::sync_data`). On Linux, `fdatasync` is used for appends.
    pub full_fsync: bool,
}

impl ShardedTxConfig {
    /// Build a [`ShardedTxConfig`] with sensible defaults for `cluster`.
    pub fn new(cluster: ClusterConfig) -> Self {
        Self {
            cluster,
            max_item_bytes: ramdb::DEFAULT_MAX_ITEM_BYTES,
            read_pool_conns_per_shard: 32,
            tc_log_segment_bytes: 64 * 1024 * 1024,
            full_fsync: true,
        }
    }

    /// Validate sharded configuration parameters.
    pub fn validate(&self) -> Result<()> {
        if self.cluster.endpoints.is_empty() {
            return Err(TxError::InvalidArgument(
                "cluster must have at least 1 shard endpoint".into(),
            ));
        }
        if u32::try_from(self.cluster.endpoints.len()).is_err() {
            return Err(TxError::InvalidArgument("too many shard endpoints".into()));
        }
        if self.read_pool_conns_per_shard == 0 {
            return Err(TxError::InvalidArgument(
                "read_pool_conns_per_shard must be >= 1".into(),
            ));
        }
        if self.tc_log_segment_bytes < 4096 {
            return Err(TxError::InvalidArgument(
                "tc_log_segment_bytes must be >= 4096".into(),
            ));
        }
        if self.max_item_bytes < 25 || self.max_item_bytes > MAX_CHUNK_BYTES {
            return Err(TxError::InvalidArgument(format!(
                "max_item_bytes must be in 25..={MAX_CHUNK_BYTES}"
            )));
        }
        Ok(())
    }
}

pub(crate) struct ShardedState {
    pub(crate) coordinator: Coordinator,
    pub(crate) tc_log: TcLog,
    pub(crate) conflict_table: ConflictTable,
    pub(crate) current_lsn: u64,
}

pub(crate) struct ShardedBackend {
    /// Latest cluster-wide confirmed exclusive LSN visible to new transactions.
    /// Published with `Release` only AFTER both TC redo log sync and `Coordinator::commit_block`
    /// succeed.
    pub(crate) confirmed_lsn: AtomicU64,
    pub(crate) num_shards: u32,
    pub(crate) partition: PartitionConfig,
    pub(crate) read_pool: ShardReadPool,
    pub(crate) state: Mutex<ShardedState>,
    pub(crate) torn_tail_bytes_truncated: u64,
    pub(crate) torn_tail_reason: Option<TornTailReason>,
}

impl ShardedBackend {
    pub(crate) fn open(
        tc_wal_dir: &Path,
        sharded_cfg: ShardedTxConfig,
        conflict_table: ConflictTable,
    ) -> Result<Self> {
        sharded_cfg.validate()?;
        let num_shards = u32::try_from(sharded_cfg.cluster.endpoints.len()).unwrap();
        let partition = sharded_cfg.cluster.partition;

        let mut tc_log = TcLog::open(
            tc_wal_dir,
            &sharded_cfg.cluster,
            sharded_cfg.tc_log_segment_bytes,
            sharded_cfg.full_fsync,
        )?;
        let tc_wal_lsn = tc_log.current_lsn();
        let tc_gc_base = tc_log.gc_base_lsn();
        let torn_tail_bytes_truncated = tc_log.torn_tail_bytes_truncated;
        let torn_tail_reason = tc_log.torn_tail_reason;

        // Fence all N shards and verify TC-log recovery bounds strictly BEFORE any ahead shard
        // is truncated and BEFORE any deferred TC log truncation is applied to disk.
        let mut coordinator =
            Coordinator::connect_and_recover_with_check(sharded_cfg.cluster.clone(), |statuses| {
                let common_lsn = statuses.iter().map(|s| s.current_lsn).min().unwrap_or(0);
                let max_lsn = statuses.iter().map(|s| s.current_lsn).max().unwrap_or(0);
                if max_lsn > tc_wal_lsn {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "cluster shard height ({max_lsn}) exceeds TC redo log LSN ({tc_wal_lsn}); refusing to truncate"
                        ),
                    ));
                }
                if common_lsn < tc_gc_base {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "cluster common_lsn ({common_lsn}) is below TC redo log gc_base_lsn ({tc_gc_base}); refusing to truncate"
                        ),
                    ));
                }
                Ok(())
            })
            .map_err(|e| TxError::Storage(ramdb::Error::Io(e)))?;

        // Apply any deferred TC log mutations and fsync recovered segments BEFORE shard replay.
        tc_log.finalize_after_fence()?;

        let common_lsn = coordinator.confirmed_lsn();
        assert!(common_lsn >= tc_gc_base && common_lsn <= tc_wal_lsn);

        // Deterministically replay any epochs committed to the TC redo log that had not yet been
        // confirmed across all shards before the crash.
        if common_lsn < tc_wal_lsn {
            let replay_epochs = tc_log.load_epochs_after(common_lsn)?;
            for (expected_target_lsn, ops) in replay_epochs {
                let committed = coordinator
                    .commit_block(&ops, false)
                    .map_err(|e| TxError::Storage(ramdb::Error::Io(e)))?;
                assert_eq!(
                    committed, expected_target_lsn,
                    "TC replay committed unexpected LSN {committed}, expected {expected_target_lsn}"
                );
            }
        }

        let current_lsn = coordinator.confirmed_lsn();
        assert_eq!(current_lsn, tc_wal_lsn);

        // Opportunistic GC of any closed segments already confirmed by all shards.
        if let Err(e) = tc_log.confirm_and_gc(current_lsn) {
            log_tc_gc_error(&e);
        }

        let read_pool = ShardReadPool::new_fenced(
            sharded_cfg.cluster,
            sharded_cfg.read_pool_conns_per_shard,
            coordinator.coordinator_epoch(),
        )
        .map_err(|e| TxError::Storage(ramdb::Error::Io(e)))?;

        Ok(Self {
            confirmed_lsn: AtomicU64::new(current_lsn),
            num_shards,
            partition,
            read_pool,
            state: Mutex::new(ShardedState {
                coordinator,
                tc_log,
                conflict_table,
                current_lsn,
            }),
            torn_tail_bytes_truncated,
            torn_tail_reason,
        })
    }

    #[inline]
    pub(crate) fn latest_lsn(&self) -> u64 {
        self.confirmed_lsn.load(Ordering::Acquire)
    }

    /// Validate that a single transaction's write set fits within per-shard wire limits
    /// (`MAX_APPLY_OPS`, `MAX_FRAME_BYTES`) and the TC redo log frame cap. Called at the
    /// `Tx::commit` boundary before enqueuing so oversized transactions fail immediately without
    /// consuming queue capacity or being masked by retryable OCC conflicts.
    pub(crate) fn check_tx_limits(&self, writes: &[(Vec<u8>, Option<Vec<u8>>)]) -> Result<()> {
        check_single_tx_shard_limits(writes, self.partition, self.num_shards)
            .map_err(TxError::LimitExceeded)
    }

    pub(crate) fn get_at(
        &self,
        lsn: u64,
        key: &[u8],
    ) -> std::result::Result<Option<Vec<u8>>, ReadAtError> {
        self.read_pool.get_at(lsn, key)
    }

    pub(crate) fn get_multi_at(
        &self,
        lsn: u64,
        keys: &[&[u8]],
    ) -> std::result::Result<Vec<Option<Vec<u8>>>, ReadAtError> {
        self.read_pool.get_multi_at(lsn, keys)
    }

    pub(crate) fn execute_batch(
        &self,
        batch: Vec<PendingCommit>,
        tx_committed: &AtomicU64,
        tx_conflicts: &AtomicU64,
        batches_committed: &AtomicU64,
    ) -> BatchExecution {
        let mut st = self.state.lock().unwrap();

        let Some(target_lsn) = st.current_lsn.checked_add(1) else {
            let replies = batch
                .into_iter()
                .map(|i| (i.reply, TxDecision::Committed))
                .collect();
            return BatchExecution::Fatal {
                replies,
                deferred: Vec::new(),
                reason: "LSN overflow".to_string(),
                uncertain: false,
            };
        };

        let nshards = self.num_shards as usize;
        let partition = self.partition;
        let mut shard_ops = vec![0usize; nshards];
        let mut shard_bytes = vec![APPLY_BLOCK_HEADER_BYTES; nshards];
        let mut scratch_ops = vec![0usize; nshards];
        let mut scratch_bytes = vec![0usize; nshards];
        let mut replies: Vec<(Option<Arc<ReplySlot>>, TxDecision)> =
            Vec::with_capacity(batch.len());
        let mut deferred: Vec<PendingCommit> = Vec::new();
        let mut coalesced: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::new();
        let mut validated_count = 0u64;
        let mut conflict_count = 0u64;

        let mut iter = batch.into_iter();
        while let Some(item) = iter.next() {
            let mut conflict = false;
            for &h in &item.read_hashes {
                if st.conflict_table.get(h) > item.read_ts {
                    conflict = true;
                    break;
                }
            }
            if conflict {
                conflict_count += 1;
                replies.push((item.reply, TxDecision::Conflict));
                continue;
            }

            if validated_count > 0
                && !fits_in_batch_shard_limits(
                    &item.writes,
                    &coalesced,
                    &shard_ops,
                    &shard_bytes,
                    partition,
                    self.num_shards,
                    &mut scratch_ops,
                    &mut scratch_bytes,
                )
            {
                // Leader is always index 0 (`validated_count == 0` when processed), so only
                // follower requests can be deferred, preserving FIFO arrival order.
                debug_assert!(item.reply.is_some());
                deferred.push(item);
                deferred.extend(iter);
                break;
            }

            for &h in &item.write_hashes {
                st.conflict_table.stamp(h, target_lsn);
            }
            for (k, v) in item.writes {
                let sid = partition.shard_for(&k, self.num_shards) as usize;
                let klen = k.len();
                let new_sz = apply_op_encoded_bytes(klen, v.as_ref().map(Vec::len));
                if let Some(prev) = coalesced.insert(k, v) {
                    let old_sz = apply_op_encoded_bytes(klen, prev.as_ref().map(Vec::len));
                    shard_bytes[sid] = shard_bytes[sid] - old_sz + new_sz;
                } else {
                    shard_ops[sid] += 1;
                    shard_bytes[sid] += new_sz;
                }
            }
            validated_count += 1;
            replies.push((item.reply, TxDecision::Committed));
        }

        if conflict_count > 0 {
            tx_conflicts.fetch_add(conflict_count, Ordering::Relaxed);
        }

        if validated_count == 0 {
            return BatchExecution::Success {
                committed_lsn: None,
                replies,
                deferred,
            };
        }

        let ops: Vec<ShardWriteOp> = coalesced
            .into_iter()
            .map(|(key, val)| match val {
                Some(value) => ShardWriteOp::Put { key, value },
                None => ShardWriteOp::Remove { key },
            })
            .collect();

        // Step 1: Durably persist the deterministic epoch to the TC redo log BEFORE shipping to
        // any shard (zero-2PC durability point).
        if let Err(e) = st.tc_log.append_epoch(target_lsn, &ops) {
            return BatchExecution::Fatal {
                replies,
                deferred,
                reason: format!("TC redo log append failed: {e}"),
                uncertain: true,
            };
        }

        // Step 2: Ship epoch to all N shards in 1 RTT + 1 local fsync per shard.
        // Any error here leaves the epoch durable in TC redo log (replayed on next open_sharded),
        // so validated callers receive CommitUnknown and the engine fail-stops.
        match st.coordinator.commit_block(&ops, false) {
            Ok(committed_lsn) => {
                debug_assert_eq!(committed_lsn, target_lsn);
                st.current_lsn = committed_lsn;
                // Publish confirmed_lsn BEFORE returning so woken callers strictly linearize.
                self.confirmed_lsn.store(committed_lsn, Ordering::Release);

                if let Err(e) = st.tc_log.confirm_and_gc(committed_lsn) {
                    log_tc_gc_error(&e);
                }

                tx_committed.fetch_add(validated_count, Ordering::Relaxed);
                batches_committed.fetch_add(1, Ordering::Relaxed);

                BatchExecution::Success {
                    committed_lsn: Some(committed_lsn),
                    replies,
                    deferred,
                }
            }
            Err(e) => BatchExecution::Fatal {
                replies,
                deferred,
                reason: format!("shard commit_block failed: {e}"),
                uncertain: true,
            },
        }
    }
}

fn check_single_tx_shard_limits(
    writes: &[(Vec<u8>, Option<Vec<u8>>)],
    partition: PartitionConfig,
    num_shards: u32,
) -> std::result::Result<(), String> {
    let mut ops_per_shard = vec![0usize; num_shards as usize];
    let mut bytes_per_shard = vec![APPLY_BLOCK_HEADER_BYTES; num_shards as usize];
    let mut total_payload_bytes = 4u64;
    for (k, v) in writes {
        let sid = partition.shard_for(k, num_shards) as usize;
        ops_per_shard[sid] += 1;
        if ops_per_shard[sid] > MAX_APPLY_OPS {
            return Err(format!(
                "single transaction exceeds MAX_APPLY_OPS ({MAX_APPLY_OPS}) on shard {sid}"
            ));
        }
        let op_sz = apply_op_encoded_bytes(k.len(), v.as_ref().map(Vec::len));
        bytes_per_shard[sid] = bytes_per_shard[sid].saturating_add(op_sz);
        if bytes_per_shard[sid] > MAX_FRAME_BYTES {
            return Err(format!(
                "single transaction exceeds MAX_FRAME_BYTES ({MAX_FRAME_BYTES}) on shard {sid}"
            ));
        }
        total_payload_bytes = total_payload_bytes.saturating_add(op_sz as u64);
        if total_payload_bytes > u32::MAX as u64 {
            return Err("single transaction exceeds TC redo log frame size limit".into());
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn fits_in_batch_shard_limits(
    writes: &[(Vec<u8>, Option<Vec<u8>>)],
    coalesced: &HashMap<Vec<u8>, Option<Vec<u8>>>,
    shard_ops: &[usize],
    shard_bytes: &[usize],
    partition: PartitionConfig,
    num_shards: u32,
    next_ops: &mut [usize],
    next_bytes: &mut [usize],
) -> bool {
    next_ops.copy_from_slice(shard_ops);
    next_bytes.copy_from_slice(shard_bytes);
    for (k, v) in writes {
        let sid = partition.shard_for(k, num_shards) as usize;
        let new_sz = apply_op_encoded_bytes(k.len(), v.as_ref().map(Vec::len));
        if let Some(prev) = coalesced.get(k) {
            let old_sz = apply_op_encoded_bytes(k.len(), prev.as_ref().map(Vec::len));
            next_bytes[sid] = next_bytes[sid]
                .saturating_sub(old_sz)
                .saturating_add(new_sz);
        } else {
            next_ops[sid] += 1;
            next_bytes[sid] = next_bytes[sid].saturating_add(new_sz);
        }
        if next_ops[sid] > MAX_APPLY_OPS || next_bytes[sid] > MAX_FRAME_BYTES {
            return false;
        }
    }
    let total_payload: u64 = next_bytes.iter().fold(4u64, |acc, &b| {
        acc.saturating_add(b.saturating_sub(APPLY_BLOCK_HEADER_BYTES) as u64)
    });
    total_payload <= u32::MAX as u64
}

fn log_tc_gc_error(e: &io::Error) {
    let _ = writeln!(std::io::stderr(), "ramdb-tx TC redo log GC failed: {e}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_shard_limit_checks_handle_overwrites_and_overflow() {
        let part = PartitionConfig {
            seed_k0: 1,
            seed_k1: 2,
            prefix_len: 0,
        };
        let mut scratch_ops = vec![0usize; 1];
        let mut scratch_bytes = vec![0usize; 1];

        // A single transaction whose payload exceeds MAX_FRAME_BYTES is rejected.
        let big_val = vec![0u8; 1024 * 1024];
        let mut huge_tx = Vec::new();
        for i in 0..65u32 {
            huge_tx.push((format!("big-{i}").into_bytes(), Some(big_val.clone())));
        }
        assert!(check_single_tx_shard_limits(&huge_tx, part, 1).is_err());

        // Merging a second tx that pushes past MAX_FRAME_BYTES returns false (triggering deferral),
        // while overwriting an existing key with the same size still fits.
        let mut coalesced = HashMap::new();
        let mut shard_ops = vec![0usize; 1];
        let mut shard_bytes = vec![APPLY_BLOCK_HEADER_BYTES; 1];
        for i in 0..63u32 {
            let k = format!("k-{i:02}").into_bytes();
            let sz = apply_op_encoded_bytes(k.len(), Some(big_val.len()));
            coalesced.insert(k, Some(big_val.clone()));
            shard_ops[0] += 1;
            shard_bytes[0] += sz;
        }
        let overwrite_tx = vec![(b"k-00".to_vec(), Some(big_val.clone()))];
        assert!(fits_in_batch_shard_limits(
            &overwrite_tx,
            &coalesced,
            &shard_ops,
            &shard_bytes,
            part,
            1,
            &mut scratch_ops,
            &mut scratch_bytes
        ));

        let overflow_tx = vec![
            (b"new-1".to_vec(), Some(big_val.clone())),
            (b"new-2".to_vec(), Some(big_val)),
        ];
        assert!(!fits_in_batch_shard_limits(
            &overflow_tx,
            &coalesced,
            &shard_ops,
            &shard_bytes,
            part,
            1,
            &mut scratch_ops,
            &mut scratch_bytes
        ));
    }
}
