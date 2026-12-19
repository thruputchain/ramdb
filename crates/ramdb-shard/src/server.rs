//! Multi-connection TCP shard daemon (`ShardServer`) owning one `ramdb::Database`.
//!
//! Safety invariants:
//! - Explicit initialization (`init_shard`) is separate from opening (`ShardServer::start`);
//!   a missing or wiped shard directory fails loudly instead of creating an empty DB.
//! - All `Probe`, `Hello`, `ApplyBlock`, and `Truncate` operations serialize through a single
//!   `WriterState` mutex so fencing, LSN reporting, and rollback never race admitted writes.
//! - `Hello` atomically persists `coordinator_epoch` to `SHARD_META` before acknowledging and
//!   binds write authority to the winning TCP connection (`session_id`).
//! - `ApplyBlock` validates every operation before calling `db.begin_epoch()`, installs
//!   `min_retained_lsn = Some(expected_lsn)` before syncing, and fail-stops on any partial or
//!   WAL error so an abandoned uncommitted epoch can never contaminate a later commit.
//! - `Truncate` drains all active `GetAt` readers, drops `Database` (waiting for any active
//!   snapshot and releasing `LOCK`), reopens via `Database::open_truncate`, and re-seeds the
//!   `ReadView` ring.

use std::collections::VecDeque;
use std::fs;
use std::io::{self, BufReader, BufWriter};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use ramdb::{Config, Database, ReadView, SnapshotHandle, format::item_fits, recovery};

use crate::meta::{
    PartitionConfig, ShardMeta, ShardRootLock, create_dir_all_durable, siphash24, sync_dir,
};
use crate::proto::{
    BorrowedRequest, BorrowedWriteOp, ErrorCode, FrameRead, GetAtOkEncoder, PushOutcome, Response,
    ShardStatus, read_borrowed_request_checked, trim_rx_buf, trim_tx_buf, write_get_at_ok_payload,
    write_response_into,
};

const DB_SUBDIR: &str = "db";
/// Maximum allowed `coordinator_epoch` jump in a single `Hello` (prevents `u64::MAX` bricking).
pub const MAX_EPOCH_JUMP: u64 = 1_000_000;
/// Default maximum simultaneous client TCP connections accepted by a `ShardServer`.
pub const DEFAULT_MAX_CONNECTIONS: usize = 256;
/// Default per-connection socket read timeout. Reaps idle non-writer connections and any
/// connection that stalls mid-frame; quiet active writer connections stay open across frame boundaries.
pub const DEFAULT_IDLE_READ_TIMEOUT: Duration = Duration::from_secs(60);
/// Default per-connection socket write timeout (`SO_SNDTIMEO`). Kept separate from
/// [`DEFAULT_IDLE_READ_TIMEOUT`] so aggressive idle-peer reaping does not cut off slow readers
/// draining large multi-MiB responses.
pub const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(60);
/// Maximum `ApplyBlock` frame size buffered on a connection that does not hold the active writer session.
const MAX_UNAUTH_APPLY_FRAME_BYTES: usize = 64 * 1024;

/// Assign an operation key to one of `workers` intra-shard apply buckets.
///
/// Mixes all 64 bits of the SipHash digest before modulo `workers` so worker assignment is
/// independent of the low bits already constrained by `PartitionConfig::shard_for`
/// (`h % num_shards == shard_id`), while deterministically mapping identical keys to the
/// same worker bucket to preserve input order within an epoch.
#[doc(hidden)]
#[inline]
pub fn apply_worker_bucket(partition: &PartitionConfig, key: &[u8], workers: usize) -> usize {
    assert!(workers > 0, "workers must be > 0");
    let h = siphash24(partition.seed_k0, partition.seed_k1, key);
    let mut mixed = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^= mixed >> 31;
    (mixed % (workers as u64)) as usize
}

/// Returns `true` if `db_dir` contains at least one canonical `ramdb` WAL (`*.log`) or
/// snapshot (`*.snap`) regular file using the exact `ramdb::recovery::list_db_files` scan
/// (`lstat`, ignoring symlinks and propagating metadata I/O errors).
pub(crate) fn has_ramdb_state_files(db_dir: &Path) -> io::Result<bool> {
    let (snaps, wals) = recovery::list_db_files(db_dir)
        .map_err(|e| io::Error::other(format!("failed to scan {}: {e}", db_dir.display())))?;
    Ok(!snaps.is_empty() || !wals.is_empty())
}

/// Explicitly initialize a brand-new shard root directory at LSN 0.
///
/// Fails if `shard_root` already contains `SHARD_META` or a non-empty `db/` directory.
/// If a prior `init_shard` crashed after creating an empty LSN-0 `db/` but before writing
/// `SHARD_META`, re-running `init_shard` completes initialization cleanly.
pub fn init_shard(shard_root: impl AsRef<Path>, meta: ShardMeta, db_cfg: Config) -> io::Result<()> {
    meta.validate()?;
    let root = shard_root.as_ref();
    if root.join(ShardMeta::FILENAME).exists() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("shard already initialized at {}", root.display()),
        ));
    }
    create_dir_all_durable(root)?;
    let canon_root = fs::canonicalize(root)?;
    let _lock = ShardRootLock::acquire(&canon_root)?;
    if canon_root.join(ShardMeta::FILENAME).exists() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("shard already initialized at {}", canon_root.display()),
        ));
    }
    let db_dir = canon_root.join(DB_SUBDIR);
    if db_dir.exists() {
        // Only recover from an interrupted prior `init_shard` if `db/` is a valid empty LSN-0 DB.
        match Database::verify(&db_dir) {
            Ok(0) => {}
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("non-empty or invalid db directory at {}", db_dir.display()),
                ));
            }
        }
    }
    // Always open `ramdb` so `db/0.log` is guaranteed to exist durably before `SHARD_META` is saved.
    let mut cfg = db_cfg;
    cfg.min_retained_lsn = Some(0);
    let db = Database::open(&db_dir, cfg)
        .map_err(|e| io::Error::other(format!("ramdb open during init failed: {e}")))?;
    drop(db);
    meta.save_atomic(&canon_root)?;
    sync_dir(&canon_root)?;
    Ok(())
}

struct RingState {
    accepting_reads: bool,
    in_flight_reads: usize,
    views: VecDeque<ReadView>,
    capacity: usize,
}

struct WriterState {
    meta: ShardMeta,
    db: Option<Database>,
    inflight_snap: Option<SnapshotHandle>,
    active_session: Option<u64>,
    active_coordinator_id: u64,
    last_snapshot_error: Option<String>,
}

struct ServerInner {
    shard_root: PathBuf,
    db_dir: PathBuf,
    db_cfg: Config,
    writer: Mutex<WriterState>,
    ring: Mutex<RingState>,
    reads_drained_cv: Condvar,
    active_conns: Mutex<Vec<(u64, Arc<TcpStream>)>>,
    max_connections: usize,
    idle_read_timeout: Duration,
    write_timeout: Duration,
    // Lock-free mirror of `WriterState::active_session` (`0` = none) for pre-alloc/timeout checks.
    active_session_id: AtomicU64,
    // Lock-free mirror of `WriterState::meta.coordinator_epoch` for fenced `GetAtFenced` reads.
    active_epoch: AtomicU64,
    // Monotonic session IDs starting at 1 (`0` is reserved for "no active writer").
    next_session_id: AtomicU64,
    unavailable: AtomicBool,
    stop: AtomicBool,
    // Held last so `db` drops before releasing the shard root lock.
    _root_lock: ShardRootLock,
}

enum ServerReply {
    Response(Response),
    /// `GetAtOk` payload has already been encoded into the connection's `resp_buf`.
    EncodedGetAtOk,
}

impl ServerInner {
    fn open(
        shard_root: &Path,
        db_cfg: Config,
        ring_capacity: usize,
        max_connections: usize,
        idle_read_timeout: Duration,
        write_timeout: Duration,
    ) -> io::Result<Self> {
        let canon_root = fs::canonicalize(shard_root)?;
        if !canon_root.join(ShardMeta::FILENAME).is_file() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "missing {} at {}",
                    ShardMeta::FILENAME,
                    canon_root.display()
                ),
            ));
        }
        let root_lock = ShardRootLock::acquire(&canon_root)?;
        let meta = ShardMeta::load(&canon_root)?;
        let db_dir = canon_root.join(DB_SUBDIR);
        if !db_dir.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("missing ramdb directory at {}", db_dir.display()),
            ));
        }

        // Distinguish wiped/empty storage from a legitimate initialized shard: `init_shard`
        // always creates `db/0.log`, `reshard_offline` always creates `db/0.log` or
        // `db/{lsn}.snap`, and `open_truncate(0)` truncates `0.log` in-place rather than
        // unlinking it, so an initialized shard `db/` must always contain at least one WAL or
        // snapshot file.
        if !has_ramdb_state_files(&db_dir)? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "shard database directory {} contains no WAL or snapshot files (possible wiped storage)",
                    db_dir.display()
                ),
            ));
        }

        // Always open with `min_retained_lsn = Some(0)` so background maintenance never
        // deletes WALs/snapshots before the coordinator fences and aligns heights.
        let mut open_cfg = db_cfg.clone();
        open_cfg.min_retained_lsn = Some(0);
        let db = Database::open(&db_dir, open_cfg)
            .map_err(|e| io::Error::other(format!("ramdb open failed: {e}")))?;

        let cap = ring_capacity.max(1);
        let mut views = VecDeque::with_capacity(cap);
        views.push_back(db.snapshot());

        let initial_epoch = meta.coordinator_epoch;
        Ok(Self {
            shard_root: canon_root,
            db_dir,
            db_cfg,
            writer: Mutex::new(WriterState {
                meta,
                db: Some(db),
                inflight_snap: None,
                active_session: None,
                active_coordinator_id: 0,
                last_snapshot_error: None,
            }),
            ring: Mutex::new(RingState {
                accepting_reads: true,
                in_flight_reads: 0,
                views,
                capacity: cap,
            }),
            reads_drained_cv: Condvar::new(),
            active_conns: Mutex::new(Vec::new()),
            max_connections: max_connections.max(1),
            idle_read_timeout,
            write_timeout,
            active_session_id: AtomicU64::new(0),
            active_epoch: AtomicU64::new(initial_epoch),
            next_session_id: AtomicU64::new(1),
            unavailable: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            _root_lock: root_lock,
        })
    }

    /// Durably record `st.active_coordinator_id` as `SHARD_META.last_writer_id` before the
    /// session's first history-changing operation (`ApplyBlock` or `Truncate`) mutates `Database`.
    fn persist_last_writer_id(&self, st: &mut WriterState) -> Result<(), Response> {
        let want = Some(st.active_coordinator_id);
        if st.meta.last_writer_id == want {
            return Ok(());
        }
        let mut updated = st.meta;
        updated.last_writer_id = want;
        if let Err(e) = updated.save_atomic(&self.shard_root) {
            return Err(self.fail_stop(st, format!("failed to persist SHARD_META: {e}")));
        }
        st.meta = updated;
        Ok(())
    }

    fn status_from(&self, st: &WriterState) -> Result<ShardStatus, Response> {
        let Some(ref db) = st.db else {
            return Err(Response::Err {
                code: ErrorCode::Unavailable,
                message: "shard database unavailable after fatal storage error".into(),
            });
        };
        let s = db.stats();
        Ok(ShardStatus {
            meta: st.meta,
            current_lsn: s.current_lsn,
            oldest_recoverable_lsn: s.oldest_recoverable_lsn,
            max_snapshot_end_lsn: s.max_snapshot_end_lsn,
            max_item_bytes: u32::try_from(self.db_cfg.max_item_bytes)
                .expect("validated max_item_bytes fits in u32"),
        })
    }

    fn push_view(&self, view: ReadView) {
        let mut ring = self.ring.lock().unwrap();
        if ring.views.len() >= ring.capacity {
            ring.views.pop_front();
        }
        ring.views.push_back(view);
    }

    fn reap_finished_snapshot(st: &mut WriterState) {
        let snap_done = st
            .db
            .as_ref()
            .is_some_and(|db| !db.stats().snapshot_in_progress);
        if snap_done && let Some(prev) = st.inflight_snap.take() {
            Self::reap_snapshot(st, prev);
        }
    }

    fn reap_snapshot(st: &mut WriterState, handle: SnapshotHandle) {
        match handle.wait() {
            Ok(_) => {
                st.last_snapshot_error = None;
            }
            Err(e) => {
                let msg = format!("{e}");
                eprintln!(
                    "shard {} background snapshot failed: {msg}",
                    st.meta.shard_id
                );
                st.last_snapshot_error = Some(msg);
            }
        }
    }

    fn fail_stop(&self, st: &mut WriterState, reason: String) -> Response {
        eprintln!("shard {} fail-stop: {reason}", st.meta.shard_id);
        self.unavailable.store(true, Ordering::SeqCst);
        {
            let mut ring = self.ring.lock().unwrap();
            ring.accepting_reads = false;
            ring.views.clear();
        }
        st.inflight_snap = None;
        st.db = None;
        st.active_session = None;
        self.active_session_id.store(0, Ordering::Release);
        Response::Err {
            code: ErrorCode::Unavailable,
            message: reason,
        }
    }

    fn handle_request(
        &self,
        session_id: u64,
        req: BorrowedRequest<'_>,
        resp_buf: &mut Vec<u8>,
    ) -> ServerReply {
        match req {
            BorrowedRequest::Probe => {
                let st = self.writer.lock().unwrap();
                ServerReply::Response(match self.status_from(&st) {
                    Ok(status) => Response::ProbeOk(status),
                    Err(e) => e,
                })
            }
            BorrowedRequest::Hello {
                cluster_id,
                shard_id,
                num_shards,
                topology_gen,
                partition,
                coordinator_epoch,
                coordinator_id,
            } => {
                let mut st = self.writer.lock().unwrap();
                if st.db.is_none() {
                    return ServerReply::Response(Response::Err {
                        code: ErrorCode::Unavailable,
                        message: "shard database unavailable".into(),
                    });
                }
                let expected = ShardMeta {
                    cluster_id,
                    shard_id,
                    num_shards,
                    topology_gen,
                    partition,
                    coordinator_epoch,
                    last_writer_id: None,
                };
                if !st.meta.matches_topology(&expected) {
                    return ServerReply::Response(Response::Err {
                        code: ErrorCode::IdentityMismatch,
                        message: format!(
                            "topology mismatch: local={:?}, req={:?}",
                            st.meta, expected
                        ),
                    });
                }
                if coordinator_epoch == 0 || coordinator_epoch <= st.meta.coordinator_epoch {
                    return ServerReply::Response(Response::Err {
                        code: ErrorCode::Fenced,
                        message: format!(
                            "stale coordinator_epoch {} <= local {}",
                            coordinator_epoch, st.meta.coordinator_epoch
                        ),
                    });
                }
                if coordinator_epoch == u64::MAX
                    || coordinator_epoch > st.meta.coordinator_epoch.saturating_add(MAX_EPOCH_JUMP)
                {
                    return ServerReply::Response(Response::Err {
                        code: ErrorCode::Invalid,
                        message: format!(
                            "coordinator_epoch {} exceeds max jump ({MAX_EPOCH_JUMP}) from local {}",
                            coordinator_epoch, st.meta.coordinator_epoch
                        ),
                    });
                }
                let mut updated = st.meta;
                updated.coordinator_epoch = coordinator_epoch;
                if let Err(e) = updated.save_atomic(&self.shard_root) {
                    return ServerReply::Response(
                        self.fail_stop(&mut st, format!("failed to persist SHARD_META: {e}")),
                    );
                }
                st.meta = updated;
                st.active_session = Some(session_id);
                st.active_coordinator_id = coordinator_id;
                self.active_epoch
                    .store(updated.coordinator_epoch, Ordering::Release);
                self.active_session_id.store(session_id, Ordering::Release);

                ServerReply::Response(match self.status_from(&st) {
                    Ok(status) => Response::HelloOk(status),
                    Err(e) => e,
                })
            }
            BorrowedRequest::ApplyBlock {
                expected_lsn,
                force_snapshot,
                ops,
            } => {
                let mut st = self.writer.lock().unwrap();
                if st.active_session != Some(session_id) {
                    return ServerReply::Response(Response::Err {
                        code: ErrorCode::Fenced,
                        message: "connection does not hold active coordinator session".into(),
                    });
                }
                let meta = st.meta;
                let max_item_bytes = self.db_cfg.max_item_bytes;

                // Validate ALL ops BEFORE calling `begin_epoch` so an invalid request can
                // never leave abandoned buffered writes in ramdb.
                for op in &ops {
                    let (key, val_len) = match *op {
                        BorrowedWriteOp::Put { key, value } => (key, value.len()),
                        BorrowedWriteOp::Remove { key } => (key, 0),
                    };
                    if key.is_empty() || !item_fits(key.len(), val_len, max_item_bytes) {
                        return ServerReply::Response(Response::Err {
                            code: ErrorCode::Invalid,
                            message: format!(
                                "invalid key/value size: key_len={}, val_len={}, max={max_item_bytes}",
                                key.len(),
                                val_len
                            ),
                        });
                    }
                    let target_shard = meta.partition.shard_for(key, meta.num_shards);
                    if target_shard != meta.shard_id {
                        return ServerReply::Response(Response::Err {
                            code: ErrorCode::Invalid,
                            message: format!(
                                "misrouted key: belongs to shard {target_shard}, received by shard {}",
                                meta.shard_id
                            ),
                        });
                    }
                }

                // Reap any completed previous snapshot handle cleanly without blocking.
                Self::reap_finished_snapshot(&mut st);

                let Some(ref mut db) = st.db else {
                    return ServerReply::Response(Response::Err {
                        code: ErrorCode::Unavailable,
                        message: "shard database unavailable".into(),
                    });
                };

                let cur_lsn = db.stats().current_lsn;
                if expected_lsn != cur_lsn {
                    return ServerReply::Response(Response::Err {
                        code: ErrorCode::LsnMismatch,
                        message: format!(
                            "expected_lsn {expected_lsn} != local current_lsn {cur_lsn}"
                        ),
                    });
                }

                // Durably stamp `last_writer_id` before this session's first ApplyBlock takes effect.
                if let Err(resp) = self.persist_last_writer_id(&mut st) {
                    return ServerReply::Response(resp);
                }

                let db = st.db.as_mut().unwrap();
                // Install confirmed retention floor BEFORE mutating or snapshotting:
                // because only one block is in flight at a time, receiving block `expected_lsn`
                // guarantees all shards have already confirmed `expected_lsn`.
                db.set_min_retained_lsn(Some(expected_lsn));

                // Re-check whether an earlier snapshot completed right before deciding whether
                // to start a new one so we never overwrite an unreaped SnapshotHandle.
                let want_snap = if force_snapshot || db.snapshot_recommended() {
                    if !db.stats().snapshot_in_progress {
                        if let Some(prev) = st.inflight_snap.take() {
                            // `snapshot_in_progress` is already false, so `wait()` only awaits result publication.
                            match prev.wait() {
                                Ok(_) => st.last_snapshot_error = None,
                                Err(e) => {
                                    let msg = format!("{e}");
                                    eprintln!(
                                        "shard {} background snapshot failed: {msg}",
                                        meta.shard_id
                                    );
                                    st.last_snapshot_error = Some(msg);
                                }
                            }
                        }
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };

                let db = st.db.as_mut().unwrap();

                // Apply ops deterministically: if batch is large, shard ops across workers
                // by key hash so multiple ops on the same key ALWAYS preserve input order.
                let epoch = db.begin_epoch();
                let apply_err = if ops.len() < 512 {
                    let mut err = None;
                    for op in &ops {
                        let r = match *op {
                            BorrowedWriteOp::Put { key, value } => epoch.put(key, value),
                            BorrowedWriteOp::Remove { key } => epoch.remove(key),
                        };
                        if let Err(e) = r {
                            err = Some(e);
                            break;
                        }
                    }
                    err
                } else {
                    let workers = thread::available_parallelism()
                        .map(|n| n.get().clamp(2, 8))
                        .unwrap_or(4);
                    let mut buckets: Vec<Vec<usize>> = vec![Vec::new(); workers];
                    for (idx, op) in ops.iter().enumerate() {
                        let k = match *op {
                            BorrowedWriteOp::Put { key, .. } | BorrowedWriteOp::Remove { key } => {
                                key
                            }
                        };
                        buckets[apply_worker_bucket(&meta.partition, k, workers)].push(idx);
                    }
                    let mut errs: Vec<Option<ramdb::Error>> = (0..workers).map(|_| None).collect();
                    let mut unspawned_buckets: Vec<usize> = Vec::new();
                    let ops_ref = ops.as_slice();
                    thread::scope(|s| {
                        for (b_idx, (bucket, err_slot)) in
                            buckets.iter().zip(errs.iter_mut()).enumerate()
                        {
                            let mut writer = epoch.writer();
                            if thread::Builder::new()
                                .spawn_scoped(s, move || {
                                    for &idx in bucket {
                                        let r = match ops_ref[idx] {
                                            BorrowedWriteOp::Put { key, value } => {
                                                writer.put(key, value)
                                            }
                                            BorrowedWriteOp::Remove { key } => writer.remove(key),
                                        };
                                        if let Err(e) = r {
                                            *err_slot = Some(e);
                                            return;
                                        }
                                    }
                                })
                                .is_err()
                            {
                                unspawned_buckets.push(b_idx);
                            }
                        }
                    });
                    // Run any unspawned bucket inline if OS thread creation hit EAGAIN.
                    for b_idx in unspawned_buckets {
                        let mut writer = epoch.writer();
                        for &idx in &buckets[b_idx] {
                            let r = match ops[idx] {
                                BorrowedWriteOp::Put { key, value } => writer.put(key, value),
                                BorrowedWriteOp::Remove { key } => writer.remove(key),
                            };
                            if let Err(e) = r {
                                errs[b_idx] = Some(e);
                                break;
                            }
                        }
                    }
                    errs.into_iter().flatten().next()
                };

                if let Some(e) = apply_err {
                    drop(epoch);
                    return ServerReply::Response(
                        self.fail_stop(&mut st, format!("epoch write failed: {e}")),
                    );
                }

                let committed_lsn = if want_snap {
                    match epoch.sync_and_snapshot() {
                        Ok((lsn, handle)) => {
                            let view = db.snapshot();
                            st.inflight_snap = Some(handle);
                            self.push_view(view);
                            lsn
                        }
                        Err(e) => {
                            return ServerReply::Response(
                                self.fail_stop(&mut st, format!("sync_and_snapshot failed: {e}")),
                            );
                        }
                    }
                } else {
                    match epoch.sync() {
                        Ok(lsn) => {
                            let view = db.snapshot();
                            self.push_view(view);
                            lsn
                        }
                        Err(e) => {
                            return ServerReply::Response(
                                self.fail_stop(&mut st, format!("sync failed: {e}")),
                            );
                        }
                    }
                };

                ServerReply::Response(Response::ApplyOk { committed_lsn })
            }
            BorrowedRequest::Truncate { target_lsn } => {
                let mut st = self.writer.lock().unwrap();
                if st.active_session != Some(session_id) {
                    return ServerReply::Response(Response::Err {
                        code: ErrorCode::Fenced,
                        message: "connection does not hold active coordinator session".into(),
                    });
                }
                let Some(ref db) = st.db else {
                    return ServerReply::Response(Response::Err {
                        code: ErrorCode::Unavailable,
                        message: "shard database unavailable".into(),
                    });
                };
                let cur_lsn = db.stats().current_lsn;
                if cur_lsn <= target_lsn || cur_lsn - target_lsn > 1 {
                    return ServerReply::Response(Response::Err {
                        code: ErrorCode::Invalid,
                        message: format!(
                            "Truncate only permits 1-block rollback: current_lsn={cur_lsn}, target_lsn={target_lsn}"
                        ),
                    });
                }

                // Durably stamp `last_writer_id` before Truncate modifies shard history on disk.
                if let Err(resp) = self.persist_last_writer_id(&mut st) {
                    return ServerReply::Response(resp);
                }

                // Stop admitting reads, clear ring, and wait for all in-flight cloned ReadViews
                // to finish before dropping Database and truncating on disk.
                {
                    let mut ring = self.ring.lock().unwrap();
                    ring.accepting_reads = false;
                    ring.views.clear();
                    while ring.in_flight_reads > 0 {
                        ring = self.reads_drained_cv.wait(ring).unwrap();
                    }
                }

                // Wait for any in-flight snapshot and release Database + LOCK cleanly.
                if let Some(prev) = st.inflight_snap.take() {
                    Self::reap_snapshot(&mut st, prev);
                }
                st.db = None;

                let mut trunc_cfg = self.db_cfg.clone();
                trunc_cfg.min_retained_lsn = Some(target_lsn);
                ServerReply::Response(
                    match Database::open_truncate(&self.db_dir, target_lsn, trunc_cfg) {
                        Ok(new_db) => {
                            let s = new_db.stats();
                            let view = new_db.snapshot();
                            st.db = Some(new_db);
                            {
                                let mut ring = self.ring.lock().unwrap();
                                ring.views.clear();
                                ring.views.push_back(view);
                                ring.accepting_reads = true;
                            }
                            Response::TruncateOk {
                                current_lsn: s.current_lsn,
                                oldest_recoverable_lsn: s.oldest_recoverable_lsn,
                            }
                        }
                        Err(e) => self.fail_stop(&mut st, format!("open_truncate failed: {e}")),
                    },
                )
            }
            BorrowedRequest::GetAt { lsn, keys } => self.handle_get_at(None, lsn, keys, resp_buf),
            BorrowedRequest::GetAtFenced {
                coordinator_epoch,
                lsn,
                keys,
            } => self.handle_get_at(Some(coordinator_epoch), lsn, keys, resp_buf),
        }
    }

    fn handle_get_at(
        &self,
        fenced_epoch: Option<u64>,
        lsn: u64,
        keys: Vec<&[u8]>,
        resp_buf: &mut Vec<u8>,
    ) -> ServerReply {
        if let Some(req_epoch) = fenced_epoch {
            let cur_epoch = self.active_epoch.load(Ordering::Acquire);
            if req_epoch < cur_epoch {
                return ServerReply::Response(Response::Err {
                    code: ErrorCode::Fenced,
                    message: format!(
                        "read coordinator_epoch {req_epoch} fenced by active epoch {cur_epoch}"
                    ),
                });
            }
        }
        // Step 1: Clone the exact matching ReadView while holding `ring` briefly.
        let view = {
            let mut ring = self.ring.lock().unwrap();
            if !ring.accepting_reads {
                return ServerReply::Response(Response::Err {
                    code: ErrorCode::Unavailable,
                    message: "shard is recovering or unavailable".into(),
                });
            }
            if let Some(v) = ring.views.iter().find(|v| v.lsn() == lsn) {
                let cloned = v.clone();
                ring.in_flight_reads += 1;
                cloned
            } else {
                let newest = ring.views.back().map(|v| v.lsn()).unwrap_or(0);
                let oldest = ring.views.front().map(|v| v.lsn()).unwrap_or(0);
                return ServerReply::Response(if lsn > newest {
                    Response::Err {
                        code: ErrorCode::FutureLsn,
                        message: format!("lsn {lsn} > newest {newest}"),
                    }
                } else {
                    Response::Err {
                        code: ErrorCode::ViewExpired,
                        message: format!("lsn {lsn} < oldest pinned {oldest}"),
                    }
                });
            }
        };

        // RAII guard ensures `view` drops and `in_flight_reads` decrements before socket I/O
        // (even on early return or panic).
        struct ReadGuard<'a> {
            server: &'a ServerInner,
            view: Option<ReadView>,
        }
        impl Drop for ReadGuard<'_> {
            fn drop(&mut self) {
                drop(self.view.take());
                let mut ring = self.server.ring.lock().unwrap();
                ring.in_flight_reads -= 1;
                if ring.in_flight_reads == 0 && !ring.accepting_reads {
                    self.server.reads_drained_cv.notify_all();
                }
            }
        }
        let read_guard = ReadGuard {
            server: self,
            view: Some(view),
        };

        // Step 2: Encode lookups straight into `resp_buf` with zero per-value allocations.
        let Ok(mut enc) = GetAtOkEncoder::new(resp_buf, keys.len()) else {
            return ServerReply::Response(Response::Err {
                code: ErrorCode::Invalid,
                message: "GetAt key count overflow".into(),
            });
        };
        let view_ref = read_guard.view.as_ref().unwrap();
        let mut too_large = false;
        for &k in &keys {
            match view_ref.get_with(k, |v| enc.push_some_if_fits(v)) {
                None => {
                    if !enc.push_none() {
                        too_large = true;
                        break;
                    }
                }
                Some(PushOutcome::Pushed) => {}
                Some(PushOutcome::TooLarge) => {
                    too_large = true;
                    break;
                }
                Some(PushOutcome::NeedReserve(needed)) => {
                    // Grow `resp_buf` outside the shard read lock, then re-read from
                    // the same immutable pinned `ReadView`.
                    enc.reserve(needed);
                    match view_ref.get_with(k, |v| enc.push_some_if_fits(v)) {
                        Some(PushOutcome::Pushed) => {}
                        Some(PushOutcome::TooLarge) => {
                            too_large = true;
                            break;
                        }
                        Some(PushOutcome::NeedReserve(_)) | None => {
                            unreachable!("pinned ReadView value changed after reserve");
                        }
                    }
                }
            }
        }

        // Step 3: Release ReadView and in-flight reader count BEFORE socket I/O.
        drop(read_guard);

        if too_large {
            resp_buf.clear();
            ServerReply::Response(Response::Err {
                code: ErrorCode::ResponseTooLarge,
                message: "GetAt response exceeds MAX_FRAME_BYTES".into(),
            })
        } else {
            ServerReply::EncodedGetAtOk
        }
    }
}

/// Running TCP `ShardServer` handle. Dropping stops the listener and joins worker threads.
pub struct ShardServer {
    addr: SocketAddr,
    inner: Arc<ServerInner>,
    accept_thread: Option<JoinHandle<()>>,
}

impl ShardServer {
    /// Open an initialized shard at `shard_root` and bind a TCP server on `bind_addr`
    /// with default connection limits (`DEFAULT_MAX_CONNECTIONS`, `DEFAULT_IDLE_READ_TIMEOUT`).
    pub fn start(
        shard_root: impl AsRef<Path>,
        bind_addr: SocketAddr,
        db_cfg: Config,
        ring_capacity: usize,
    ) -> io::Result<Self> {
        Self::start_with_limits(
            shard_root,
            bind_addr,
            db_cfg,
            ring_capacity,
            DEFAULT_MAX_CONNECTIONS,
            DEFAULT_IDLE_READ_TIMEOUT,
        )
    }

    /// Open an initialized shard at `shard_root` with explicit connection cap and socket read
    /// timeout (reaping idle non-writer peers and mid-frame stalls). Uses
    /// [`DEFAULT_WRITE_TIMEOUT`] for socket response writes.
    pub fn start_with_limits(
        shard_root: impl AsRef<Path>,
        bind_addr: SocketAddr,
        db_cfg: Config,
        ring_capacity: usize,
        max_connections: usize,
        idle_read_timeout: Duration,
    ) -> io::Result<Self> {
        Self::start_with_timeouts(
            shard_root,
            bind_addr,
            db_cfg,
            ring_capacity,
            max_connections,
            idle_read_timeout,
            DEFAULT_WRITE_TIMEOUT,
        )
    }

    /// Open an initialized shard at `shard_root` with explicit connection cap, socket read
    /// timeout, and socket write timeout.
    pub fn start_with_timeouts(
        shard_root: impl AsRef<Path>,
        bind_addr: SocketAddr,
        db_cfg: Config,
        ring_capacity: usize,
        max_connections: usize,
        idle_read_timeout: Duration,
        write_timeout: Duration,
    ) -> io::Result<Self> {
        let inner = Arc::new(ServerInner::open(
            shard_root.as_ref(),
            db_cfg,
            ring_capacity,
            max_connections,
            idle_read_timeout,
            write_timeout,
        )?);
        let listener = TcpListener::bind(bind_addr)?;
        let addr = listener.local_addr()?;

        let accept_inner = Arc::clone(&inner);
        let accept_thread = thread::Builder::new()
            .name(format!(
                "shardd-{}",
                accept_inner.writer.lock().unwrap().meta.shard_id
            ))
            .spawn(move || accept_loop(listener, accept_inner))?;

        Ok(Self {
            addr,
            inner,
            accept_thread: Some(accept_thread),
        })
    }

    /// Actual bound socket address (useful when binding port `0` in tests).
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Returns `true` if this shard fail-stopped after a fatal storage error or internal
    /// writer/read-ring panic and must be restarted.
    pub fn is_unavailable(&self) -> bool {
        self.inner.unavailable.load(Ordering::SeqCst)
            || self.inner.writer.is_poisoned()
            || self.inner.ring.is_poisoned()
    }

    /// Last background snapshot error observed by this shard, if any.
    ///
    /// Also reaps any completed background snapshot non-blockingly so errors on an idle shard
    /// are visible immediately without waiting for another write.
    pub fn last_snapshot_error(&self) -> Option<String> {
        match self.inner.writer.lock() {
            Ok(mut st) => {
                ServerInner::reap_finished_snapshot(&mut st);
                st.last_snapshot_error.clone()
            }
            Err(poisoned) => poisoned.into_inner().last_snapshot_error.clone(),
        }
    }

    /// Stop accepting new connections and cleanly shut down the shard server.
    pub fn shutdown(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        if self.inner.stop.swap(true, Ordering::SeqCst) {
            return;
        }
        // Wake `accept_loop`'s `poll()` immediately and shut down every active connection.
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        {
            let conns = self.inner.active_conns.lock().unwrap();
            for (_, s) in conns.iter() {
                let _ = s.shutdown(Shutdown::Both);
            }
        }
        if let Some(h) = self.accept_thread.take() {
            let _ = h.join();
        }
        self.inner.active_conns.lock().unwrap().clear();
        // Ensure Database drops cleanly (joining any in-flight snapshot and WAL thread), even if
        // a writer thread panicked and poisoned `writer` or `ring`.
        let mut st = self.inner.writer.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(prev) = st.inflight_snap.take() {
            ServerInner::reap_snapshot(&mut st, prev);
        }
        {
            let mut ring = self.inner.ring.lock().unwrap_or_else(|e| e.into_inner());
            ring.accepting_reads = false;
            ring.views.clear();
        }
        st.db = None;
    }
}

impl Drop for ShardServer {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

fn accept_loop(listener: TcpListener, inner: Arc<ServerInner>) {
    let _ = listener.set_nonblocking(true);
    let mut workers: Vec<JoinHandle<()>> = Vec::new();
    while !inner.stop.load(Ordering::SeqCst) {
        let mut pfd = libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` points to a valid `pollfd` struct with a live listener fd.
        let rc = unsafe { libc::poll(&mut pfd, 1, 50) };
        if rc <= 0 {
            workers.retain(|h| !h.is_finished());
            continue;
        }
        if inner.stop.load(Ordering::SeqCst) {
            break;
        }
        let stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Err(_) => continue,
        };
        let _ = stream.set_nonblocking(false);
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(inner.idle_read_timeout));
        let _ = stream.set_write_timeout(Some(inner.write_timeout));
        enable_keepalive(&stream);

        let stream = Arc::new(stream);
        let session_id = inner.next_session_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut conns = inner.active_conns.lock().unwrap();
            if conns.len() >= inner.max_connections {
                // Reject excess connections immediately without allocating a thread or fd clones.
                let _ = stream.shutdown(Shutdown::Both);
                continue;
            }
            conns.push((session_id, Arc::clone(&stream)));
        }
        let conn_inner = Arc::clone(&inner);
        match thread::Builder::new()
            .spawn(move || handle_connection(stream, session_id, conn_inner))
        {
            Ok(h) => workers.push(h),
            Err(_) => {
                inner
                    .active_conns
                    .lock()
                    .unwrap()
                    .retain(|(id, _)| *id != session_id);
            }
        }
        workers.retain(|h| !h.is_finished());
    }
    for h in workers {
        let _ = h.join();
    }
}

fn enable_keepalive(stream: &TcpStream) {
    let val: libc::c_int = 1;
    // SAFETY: `stream.as_raw_fd()` is an open socket descriptor and `val` is a valid `c_int`.
    unsafe {
        let _ = libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_KEEPALIVE,
            (&raw const val).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

fn handle_connection(stream: Arc<TcpStream>, session_id: u64, inner: Arc<ServerInner>) {
    struct ConnGuard {
        session_id: u64,
        inner: Arc<ServerInner>,
    }
    impl Drop for ConnGuard {
        fn drop(&mut self) {
            self.inner
                .active_conns
                .lock()
                .unwrap()
                .retain(|(id, _)| *id != self.session_id);
        }
    }
    let _conn_guard = ConnGuard {
        session_id,
        inner: Arc::clone(&inner),
    };

    let mut reader = BufReader::with_capacity(64 * 1024, &*stream);
    let mut writer = BufWriter::with_capacity(64 * 1024, &*stream);
    let mut req_buf = Vec::new();
    let mut resp_buf = Vec::new();

    loop {
        if inner.stop.load(Ordering::SeqCst) {
            break;
        }
        let is_active_writer = inner.active_session_id.load(Ordering::Acquire) == session_id;
        let reply = {
            let req =
                match read_borrowed_request_checked(&mut reader, &mut req_buf, |ty, body_len| {
                    // Reject oversized ApplyBlock frames on connections that do not hold the active
                    // writer session BEFORE resizing the payload buffer.
                    if ty == 3 && !is_active_writer && body_len > MAX_UNAUTH_APPLY_FRAME_BYTES {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "oversized ApplyBlock on non-writer connection",
                        ));
                    }
                    Ok(())
                }) {
                    Ok(FrameRead::Frame(req)) => req,
                    Ok(FrameRead::Eof) => break,
                    Ok(FrameRead::IdleTimeout(_)) => {
                        // Keep quiet active coordinator sessions alive only when zero bytes of the
                        // next frame were read; reap idle non-writer connections. Mid-frame timeouts
                        // return `Err(_)` and close the connection so partial frames cannot desync.
                        if inner.active_session_id.load(Ordering::Acquire) == session_id {
                            continue;
                        }
                        break;
                    }
                    Err(_) => break,
                };
            inner.handle_request(session_id, req, &mut resp_buf)
        };
        trim_rx_buf(&mut req_buf);
        let write_res = match reply {
            ServerReply::Response(resp) => write_response_into(&mut writer, &mut resp_buf, &resp),
            ServerReply::EncodedGetAtOk => write_get_at_ok_payload(&mut writer, &resp_buf),
        };
        trim_tx_buf(&mut resp_buf);
        if write_res.is_err() {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use ramdb::Config;

    use super::*;
    use crate::meta::meta_io_hook::{MetaIoGuard, MetaIoOp};
    use crate::meta::{PartitionConfig, ShardMeta};

    fn fresh_shard_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ramdb-shard-srv-meta-guard-{tag}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn test_cfg() -> Config {
        Config {
            initial_buckets: 128,
            lock_shards: 16,
            write_heads: 2,
            full_fsync: false,
            ..Config::default()
        }
    }

    fn test_meta() -> ShardMeta {
        ShardMeta {
            cluster_id: 9,
            shard_id: 0,
            num_shards: 1,
            topology_gen: 1,
            partition: PartitionConfig {
                seed_k0: 1,
                seed_k1: 2,
                prefix_len: 0,
            },
            coordinator_epoch: 0,
            last_writer_id: None,
        }
    }

    #[test]
    fn hello_and_first_writer_fail_stop_when_shard_meta_sync_dir_fails() {
        let guard = MetaIoGuard::start();

        // 1. Hello must fail-stop with Unavailable if SHARD_META post-rename sync_dir fails.
        let dir1 = fresh_shard_dir("hello");
        let meta = test_meta();
        init_shard(&dir1, meta, test_cfg()).unwrap();
        let inner1 = ServerInner::open(
            &dir1,
            test_cfg(),
            8,
            DEFAULT_MAX_CONNECTIONS,
            DEFAULT_IDLE_READ_TIMEOUT,
            DEFAULT_WRITE_TIMEOUT,
        )
        .unwrap();

        guard.clear();
        guard.set_fail_on(Some(MetaIoOp::SyncDir(inner1.shard_root.clone())));
        let mut resp_buf = Vec::new();
        let reply = inner1.handle_request(
            1,
            BorrowedRequest::Hello {
                cluster_id: meta.cluster_id,
                shard_id: meta.shard_id,
                num_shards: meta.num_shards,
                topology_gen: meta.topology_gen,
                partition: meta.partition,
                coordinator_epoch: 1,
                coordinator_id: 100,
            },
            &mut resp_buf,
        );
        guard.set_fail_on(None);
        assert!(matches!(
            reply,
            ServerReply::Response(Response::Err {
                code: ErrorCode::Unavailable,
                ..
            })
        ));
        assert!(inner1.unavailable.load(Ordering::SeqCst));
        drop(inner1);
        let _ = fs::remove_dir_all(&dir1);

        // 2. First ApplyBlock (persisting last_writer_id) must also fail-stop on SyncDir failure.
        let dir2 = fresh_shard_dir("first-writer");
        init_shard(&dir2, meta, test_cfg()).unwrap();
        let inner2 = ServerInner::open(
            &dir2,
            test_cfg(),
            8,
            DEFAULT_MAX_CONNECTIONS,
            DEFAULT_IDLE_READ_TIMEOUT,
            DEFAULT_WRITE_TIMEOUT,
        )
        .unwrap();
        let reply_hello = inner2.handle_request(
            1,
            BorrowedRequest::Hello {
                cluster_id: meta.cluster_id,
                shard_id: meta.shard_id,
                num_shards: meta.num_shards,
                topology_gen: meta.topology_gen,
                partition: meta.partition,
                coordinator_epoch: 1,
                coordinator_id: 200,
            },
            &mut resp_buf,
        );
        assert!(matches!(
            reply_hello,
            ServerReply::Response(Response::HelloOk(_))
        ));

        guard.clear();
        guard.set_fail_on(Some(MetaIoOp::SyncDir(inner2.shard_root.clone())));
        let reply_apply = inner2.handle_request(
            1,
            BorrowedRequest::ApplyBlock {
                expected_lsn: 0,
                force_snapshot: false,
                ops: vec![BorrowedWriteOp::Put {
                    key: b"k",
                    value: b"v",
                }],
            },
            &mut resp_buf,
        );
        guard.set_fail_on(None);
        assert!(matches!(
            reply_apply,
            ServerReply::Response(Response::Err {
                code: ErrorCode::Unavailable,
                ..
            })
        ));
        assert!(inner2.unavailable.load(Ordering::SeqCst));
        drop(inner2);
        drop(guard);
        let _ = fs::remove_dir_all(&dir2);
    }
}
