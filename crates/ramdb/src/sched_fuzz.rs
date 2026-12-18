//! Seeded, shrinkable controlled-schedule concurrency fuzzer for core `ramdb`.
//!
//! Uses deterministic test-only [`crate::sync_point::SyncPoint`] gates (never random sleeps)
//! so every concurrent interleaving reproduces from a single `u64` seed:
//! - Publish (`advance_committed`) vs. `Reader::get*` and `Reader::snapshot` (`pin_view`),
//! - `ReadView` unpin (`unpin_view`) vs. `ramdb-bg` GC (`gc_dirty_shards`) and inline reuse,
//! - Same-key concurrent writes across `Epoch::writer` and `Database::apply_parallel` racing
//!   `WriteHead -> ShardWriteLock` lock coupling (checked against both in-memory state and
//!   single/parallel WAL replay),
//! - Multi-partition `Database::apply_partitions` (inline and worker-pool paths + pre-validation),
//! - Online `sync_and_snapshot` paused mid-scan while epochs commit, GC runs, and an overlapping
//!   `sync_and_snapshot` returns `Error::Busy`.
//!
//! Environment knobs:
//! - `RAMDB_SCHED_SEED=<hex>`: replay a single seed (or start seed with `RAMDB_SCHED_ITERS`).
//! - `RAMDB_SCHED_ITERS=<n>`: override the number of seeds to run.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Barrier;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::thread;

use crate::crash_sim::{Rng, VersionedOracle, fresh_sim_dir};
use crate::error::Error;
use crate::live::PartitionOp;
use crate::model_fuzz::{
    ABSENT_PROBE_KEY, CheckErr, SwarmConfig, TempDirGuard, ValSpec, WriteOp, catch_with_panic_loc,
    check_point_read, check_read_only_db, collect_tagged, expected_fits, gen_key, gen_swarm_config,
    gen_val_len, gen_write_op, panic_signature, parse_hex_seed,
};
use crate::siphash::TestHashSeedGuard;
use crate::sync_point::{self, SyncPoint, WorkerSlotGuard};
use crate::{Config, Database, ReadView, Reader};

const DEFAULT_SCHED_ITERS: usize = 16;
const MAX_SHRINK_STEPS: usize = 128;
const MAX_PINNED_VIEWS: usize = 6;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SchedModelMode {
    Exact,
    /// Negative control: reverses the expected same-key concurrent write winner in the model
    /// so the fuzzer + shrinker must catch and minimize the divergence.
    SwapSameKeyWinner,
    /// Negative control: expects `Reader` to observe uncommitted writes at `PublishBeforeCommitted`
    /// so the publish gate must catch the visibility mismatch.
    ExpectUncommittedBeforePublish,
    /// Negative control: expects `WriteHead` to be unlocked at `ShardWriteLockBeforeAcquire`
    /// so the handoff check + shrinker must catch and minimize a lock-handoff mismatch.
    ExpectUnlockedWriteHeadAtShardLock,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PublishGateKind {
    BeforeCommitted,
    BetweenCommittedAndFastGc,
    ReaderInsideShardLockBeforeLsn,
    ReaderAfterLsnBeforeLookup,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CommittedReadMethod {
    Tagged,
    TaggedInto,
    TaggedWith,
    Size,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CommittedReadVal {
    Full(Option<(u8, Vec<u8>)>),
    Size(Option<usize>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SameKeyGateKind {
    /// Worker 0 parks after acquiring `ShardWriteLock` and dropping `WriteHead`; Worker 1
    /// pipelines its WAL append and contends directly on `ShardWriteLock`.
    HoldShardLock,
    /// Worker 0 parks after WAL append and before `lock_shard_write`; Worker 1 spawns while
    /// Worker 0 is parked to verify `WriteHead` stays held across shard lock acquisition.
    HoldBeforeShardLock,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GcGateKind {
    AfterWatermarkBeforeSweep,
    AfterDirtySwapBeforeShardLock,
    UnpinAfterFastGcBeforeNotify,
}

#[derive(Clone, Debug)]
enum SchedOp {
    PublishVsPin {
        writes: Vec<WriteOp>,
        gate: PublishGateKind,
        read_method: CommittedReadMethod,
        probe_key: Vec<u8>,
    },
    UnpinVsGc {
        gate: GcGateKind,
        drop_slot: usize,
        extra_writes: Vec<WriteOp>,
    },
    SameKeyConcurrentWrites {
        worker_a: WriteOp,
        worker_b: WriteOp,
        a_first: bool,
        gate: SameKeyGateKind,
        via_apply_parallel: bool,
        verify_reopen_threads: usize,
    },
    ApplyPartitions {
        partitions: Vec<Vec<WriteOp>>,
        inject_too_big: bool,
    },
    SnapshotMidScanRace {
        writes_during_scan: Vec<WriteOp>,
        overlap_snapshot: bool,
        run_gc: bool,
        verify_snapshot_reopen: bool,
    },
    PinView,
    DropView {
        slot: usize,
    },
    Reopen {
        recovery_threads: usize,
    },
}

#[derive(Clone, Debug)]
struct SchedProgram {
    seed: u64,
    swarm: SwarmConfig,
    ops: Vec<SchedOp>,
}

#[derive(Clone, Debug)]
struct SchedFailure {
    seed: u64,
    op_index: usize,
    lsn: u64,
    signature: String,
    op_desc: String,
    message: String,
}

/// Run a scoped worker closure while capturing any panic's exact source location and message
/// so worker panics never collapse to a generic `join().unwrap()` failure during shrinking.
fn run_worker<T>(f: impl FnOnce() -> T) -> Result<T, CheckErr> {
    catch_with_panic_loc(f).map_err(|(loc, msg)| {
        let sig = panic_signature(loc.as_deref(), &msg);
        let full = match loc {
            Some(l) => format!("worker panic at {l}: {msg}"),
            None => format!("worker panic: {msg}"),
        };
        CheckErr::new(sig, full)
    })
}

fn read_committed_via(
    reader: &Reader,
    key: &[u8],
    method: CommittedReadMethod,
) -> Result<CommittedReadVal, CheckErr> {
    match method {
        CommittedReadMethod::Tagged => Ok(CommittedReadVal::Full(reader.get_tagged(key))),
        CommittedReadMethod::TaggedInto => {
            let sentinel = vec![0xA5; 7];
            let mut buf = sentinel.clone();
            match reader.get_tagged_into(key, &mut buf) {
                Some(tag) => Ok(CommittedReadVal::Full(Some((tag, buf)))),
                None => {
                    if buf != sentinel {
                        return Err(CheckErr::new(
                            "reader.get_tagged_into_clobbered",
                            "get_tagged_into modified output buffer on None",
                        ));
                    }
                    Ok(CommittedReadVal::Full(None))
                }
            }
        }
        CommittedReadMethod::TaggedWith => Ok(CommittedReadVal::Full(
            reader.get_tagged_with(key, |tag, val| (tag, val.to_vec())),
        )),
        CommittedReadMethod::Size => Ok(CommittedReadVal::Size(reader.get_size(key))),
    }
}

fn committed_read_matches(got: &CommittedReadVal, expected: Option<&(u8, Vec<u8>)>) -> bool {
    match got {
        CommittedReadVal::Full(v) => v.as_ref() == expected,
        CommittedReadVal::Size(sz) => *sz == expected.map(|(_, v)| v.len()),
    }
}

fn gen_fitting_write(rng: &mut Rng, swarm: &SwarmConfig, key: Vec<u8>, seq: &mut u32) -> WriteOp {
    *seq = seq.wrapping_add(1);
    let max_fit = swarm.cfg.max_item_bytes.saturating_sub(24 + key.len());
    match rng.gen_range(8) {
        0 | 1 => WriteOp::Remove { key },
        2..=4 => {
            let len = gen_val_len(rng, key.len(), swarm).min(max_fit);
            WriteOp::PutTagged {
                key,
                tag: (rng.next_u64() as u8).max(1),
                val: ValSpec {
                    len,
                    seed_byte: (rng.next_u64() as u8) | 1,
                    seq: *seq,
                },
            }
        }
        _ => {
            let len = gen_val_len(rng, key.len(), swarm).min(max_fit);
            WriteOp::Put {
                key,
                val: ValSpec {
                    len,
                    seed_byte: (rng.next_u64() as u8) | 1,
                    seq: *seq,
                },
            }
        }
    }
}

fn generate_sched_program(seed: u64) -> SchedProgram {
    let mut rng = Rng::new(seed ^ 0x5C4E_D001_F022_0001);
    let mut swarm = gen_swarm_config(seed, &mut rng);
    swarm.op_count = if swarm.cfg.full_fsync {
        8 + rng.gen_range(5)
    } else {
        12 + rng.gen_range(10)
    };
    // Ensure small keys always fit in max_item_bytes for same-key races.
    swarm.cfg.max_item_bytes = swarm.cfg.max_item_bytes.max(128);

    let mut ops = Vec::with_capacity(swarm.op_count);
    let mut seq = 0u32;

    for _ in 0..swarm.op_count {
        let op = match rng.gen_range(100) {
            0..=23 => {
                let count = 1 + rng.gen_range(5);
                let writes: Vec<WriteOp> = (0..count)
                    .map(|_| gen_write_op(&mut rng, &swarm, &mut seq))
                    .collect();
                let probe_key = writes[0].key().to_vec();
                let gate = match rng.gen_range(4) {
                    0 => PublishGateKind::BeforeCommitted,
                    1 => PublishGateKind::BetweenCommittedAndFastGc,
                    2 => PublishGateKind::ReaderInsideShardLockBeforeLsn,
                    _ => PublishGateKind::ReaderAfterLsnBeforeLookup,
                };
                let read_method = match rng.gen_range(4) {
                    0 => CommittedReadMethod::Tagged,
                    1 => CommittedReadMethod::TaggedInto,
                    2 => CommittedReadMethod::TaggedWith,
                    _ => CommittedReadMethod::Size,
                };
                SchedOp::PublishVsPin {
                    writes,
                    gate,
                    read_method,
                    probe_key,
                }
            }
            24..=47 => {
                let gate = match rng.gen_range(3) {
                    0 => GcGateKind::AfterWatermarkBeforeSweep,
                    1 => GcGateKind::AfterDirtySwapBeforeShardLock,
                    _ => GcGateKind::UnpinAfterFastGcBeforeNotify,
                };
                let count = 1 + rng.gen_range(5);
                let extra_writes = (0..count)
                    .map(|_| gen_write_op(&mut rng, &swarm, &mut seq))
                    .collect();
                SchedOp::UnpinVsGc {
                    gate,
                    drop_slot: rng.gen_range(MAX_PINNED_VIEWS),
                    extra_writes,
                }
            }
            48..=69 => {
                let key = gen_key(&mut rng, swarm.key_space);
                let worker_a = gen_fitting_write(&mut rng, &swarm, key.clone(), &mut seq);
                let worker_b = gen_fitting_write(&mut rng, &swarm, key, &mut seq);
                SchedOp::SameKeyConcurrentWrites {
                    worker_a,
                    worker_b,
                    a_first: rng.gen_bool(),
                    gate: if rng.gen_bool() {
                        SameKeyGateKind::HoldShardLock
                    } else {
                        SameKeyGateKind::HoldBeforeShardLock
                    },
                    via_apply_parallel: rng.gen_bool(),
                    verify_reopen_threads: if rng.gen_bool() { 1 } else { 4 },
                }
            }
            70..=79 => {
                let n_parts = 2 + rng.gen_range(4);
                let trigger_parallel = rng.gen_bool();
                // Guarantee `total_ops >= PARALLEL_APPLY_MIN_OPS` (64) when `trigger_parallel` is true.
                let per_part = if trigger_parallel {
                    64usize.div_ceil(n_parts)
                } else {
                    4
                };
                let mut partitions = Vec::with_capacity(n_parts);
                for p in 0..n_parts {
                    let mut part = Vec::with_capacity(per_part);
                    for j in 0..per_part {
                        // Disjoint keys per partition so apply_partitions order is deterministic.
                        let key = format!("p{p}-k{j:02}").into_bytes();
                        part.push(gen_fitting_write(&mut rng, &swarm, key, &mut seq));
                    }
                    partitions.push(part);
                }
                SchedOp::ApplyPartitions {
                    partitions,
                    inject_too_big: rng.gen_range(4) == 0,
                }
            }
            80..=89 => {
                let count = 2 + rng.gen_range(6);
                let writes_during_scan = (0..count)
                    .map(|_| gen_write_op(&mut rng, &swarm, &mut seq))
                    .collect();
                SchedOp::SnapshotMidScanRace {
                    writes_during_scan,
                    overlap_snapshot: rng.gen_bool(),
                    run_gc: rng.gen_bool(),
                    verify_snapshot_reopen: rng.gen_bool(),
                }
            }
            90..=93 => SchedOp::PinView,
            94..=96 => SchedOp::DropView {
                slot: rng.gen_range(MAX_PINNED_VIEWS),
            },
            _ => SchedOp::Reopen {
                recovery_threads: if rng.gen_bool() { 1 } else { 4 },
            },
        };
        ops.push(op);
    }

    SchedProgram { seed, swarm, ops }
}

fn apply_oracle(oracle: &mut VersionedOracle, wop: &WriteOp) {
    match wop {
        WriteOp::Put { key, val } => oracle.put(key.clone(), val.materialize()),
        WriteOp::PutTagged { key, tag, val } => {
            oracle.put_tagged(key.clone(), *tag, val.materialize())
        }
        WriteOp::Remove { key } => oracle.remove(key),
    }
}

fn apply_direct_write(
    db: &mut Database,
    wop: &WriteOp,
    max_item_bytes: usize,
    oracle: &mut VersionedOracle,
    known_keys: &mut BTreeSet<Vec<u8>>,
) -> Result<(), CheckErr> {
    let fits = expected_fits(wop, max_item_bytes);
    let res = match wop {
        WriteOp::Put { key, val } => db.put(key, &val.materialize()),
        WriteOp::PutTagged { key, tag, val } => db.put_tagged(key, *tag, &val.materialize()),
        WriteOp::Remove { key } => db.remove(key),
    };
    if fits {
        res.map_err(|e| CheckErr::new("sched.write_err", format!("write failed: {e:?}")))?;
        known_keys.insert(wop.key().to_vec());
        apply_oracle(oracle, wop);
    } else if !matches!(res, Err(Error::TooBig { .. })) {
        return Err(CheckErr::new(
            "sched.write_too_big",
            format!("expected TooBig, got {res:?}"),
        ));
    }
    Ok(())
}

struct SchedHarness {
    dir: PathBuf,
    cfg: Config,
    db: Option<Database>,
    reader: Option<Reader>,
    pinned_views: Vec<(ReadView, u64)>,
    oracle: VersionedOracle,
    known_keys: BTreeSet<Vec<u8>>,
}

impl SchedHarness {
    fn open(dir: PathBuf, cfg: Config) -> Result<Self, CheckErr> {
        let db = Database::open(&dir, cfg.clone())
            .map_err(|e| CheckErr::new("sched.open", format!("initial open failed: {e:?}")))?;
        let reader = db.reader();
        Ok(Self {
            dir,
            cfg,
            db: Some(db),
            reader: Some(reader),
            pinned_views: Vec::new(),
            oracle: VersionedOracle::new(),
            known_keys: BTreeSet::new(),
        })
    }

    fn db(&self) -> &Database {
        self.db.as_ref().expect("Database missing")
    }

    fn db_mut(&mut self) -> &mut Database {
        self.db.as_mut().expect("Database missing")
    }

    fn reader(&self) -> &Reader {
        self.reader.as_ref().expect("Reader missing")
    }

    fn check_all(&self) -> Result<(), CheckErr> {
        let db = self.db();
        let reader = self.reader();
        db.debug_assert_invariants();

        let st = db.stats();
        if st.current_lsn != self.oracle.committed_lsn() {
            return Err(CheckErr::new(
                "sched.current_lsn",
                format!(
                    "current_lsn={} != oracle {}",
                    st.current_lsn,
                    self.oracle.committed_lsn()
                ),
            ));
        }
        if st.items != self.oracle.pending_state().len() {
            return Err(CheckErr::new(
                "sched.items",
                format!(
                    "items={} != oracle {}",
                    st.items,
                    self.oracle.pending_state().len()
                ),
            ));
        }

        let db_scan = collect_tagged("Database::for_each_tagged", |cb| db.for_each_tagged(cb));
        if &db_scan != self.oracle.pending_state() {
            return Err(CheckErr::new(
                "sched.db_scan",
                format!(
                    "Database::for_each_tagged diverged: got {}, expected {}",
                    db_scan.len(),
                    self.oracle.pending_state().len()
                ),
            ));
        }
        let reader_scan = collect_tagged("Reader::for_each_tagged", |cb| {
            reader.for_each_tagged(cb);
        });
        if &reader_scan != self.oracle.committed_state() {
            return Err(CheckErr::new(
                "sched.reader_scan",
                format!(
                    "Reader::for_each_tagged diverged: got {}, expected {}",
                    reader_scan.len(),
                    self.oracle.committed_state().len()
                ),
            ));
        }

        for (idx, (view, exp_lsn)) in self.pinned_views.iter().enumerate() {
            if view.lsn() != *exp_lsn {
                return Err(CheckErr::new(
                    "sched.view_lsn",
                    format!("ReadView[{idx}].lsn()={} != {exp_lsn}", view.lsn()),
                ));
            }
            let exp_state = self.oracle.state_at(*exp_lsn).ok_or_else(|| {
                CheckErr::new("sched.oracle_lsn", format!("missing LSN {exp_lsn}"))
            })?;
            let view_scan = collect_tagged("ReadView::for_each_tagged", |cb| {
                view.for_each_tagged(cb);
            });
            if &view_scan != exp_state {
                return Err(CheckErr::new(
                    "sched.view_scan",
                    format!(
                        "ReadView[{idx}@lsn={exp_lsn}] diverged: got {}, expected {}",
                        view_scan.len(),
                        exp_state.len()
                    ),
                ));
            }
        }

        for key in &self.known_keys {
            self.check_key_exact(key)?;
        }
        self.check_key_exact(ABSENT_PROBE_KEY)?;
        Ok(())
    }

    fn check_key_exact(&self, key: &[u8]) -> Result<(), CheckErr> {
        let db = self.db();
        let reader = self.reader();
        check_point_read(
            "Database",
            "Database",
            key,
            db.get(key),
            db.get_tagged(key),
            self.oracle.pending_state().get(key),
        )?;
        check_point_read(
            "Reader",
            "Reader",
            key,
            reader.get(key),
            reader.get_tagged(key),
            self.oracle.committed_state().get(key),
        )?;
        for (idx, (view, exp_lsn)) in self.pinned_views.iter().enumerate() {
            let exp_state = self.oracle.state_at(*exp_lsn).ok_or_else(|| {
                CheckErr::new("sched.oracle_lsn", format!("missing LSN {exp_lsn}"))
            })?;
            check_point_read(
                "ReadView",
                &format!("ReadView[{idx}@lsn={exp_lsn}]"),
                key,
                view.get(key),
                view.get_tagged(key),
                exp_state.get(key),
            )?;
        }
        Ok(())
    }

    fn reopen(&mut self, recovery_threads: usize) -> Result<(), CheckErr> {
        if let Some(db) = self.db.as_ref() {
            db.wait_for_background_idle();
        }
        self.pinned_views.clear();
        self.reader = None;
        self.db = None;
        self.oracle.discard_pending();

        let mut cfg = self.cfg.clone();
        cfg.recovery_threads = recovery_threads;
        let verified = Database::verify_with_config(&self.dir, &cfg).map_err(|e| {
            CheckErr::new(
                "sched.verify",
                format!("strict verify before reopen: {e:?}"),
            )
        })?;
        if verified != self.oracle.committed_lsn() {
            return Err(CheckErr::new(
                "sched.verify_lsn",
                format!("verify LSN {verified} != {}", self.oracle.committed_lsn()),
            ));
        }
        let db = Database::open(&self.dir, cfg)
            .map_err(|e| CheckErr::new("sched.reopen", format!("reopen failed: {e:?}")))?;
        let reader = db.reader();
        self.db = Some(db);
        self.reader = Some(reader);
        self.check_all()
    }
}

fn run_sched_program_inner(
    program: &SchedProgram,
    mode: SchedModelMode,
    last_op: &AtomicUsize,
    last_lsn: &AtomicU64,
) -> Result<(), SchedFailure> {
    let dir_guard = TempDirGuard(fresh_sim_dir("sched"));
    let mut h =
        SchedHarness::open(dir_guard.0.clone(), program.swarm.cfg.clone()).map_err(|err| {
            SchedFailure {
                seed: program.seed,
                op_index: 0,
                lsn: 0,
                signature: err.sig,
                op_desc: "initial open".into(),
                message: err.msg,
            }
        })?;

    for (op_index, op) in program.ops.iter().enumerate() {
        last_op.store(op_index, Ordering::Relaxed);
        last_lsn.store(h.oracle.committed_lsn(), Ordering::Relaxed);

        let fail = |err: CheckErr| SchedFailure {
            seed: program.seed,
            op_index,
            lsn: last_lsn.load(Ordering::Relaxed),
            signature: err.sig,
            op_desc: format!("{op:?}"),
            message: err.msg,
        };

        match op {
            SchedOp::PublishVsPin {
                writes,
                gate,
                read_method,
                probe_key,
            } => {
                let max_item_bytes = h.cfg.max_item_bytes;
                for wop in writes {
                    let db = h.db.as_mut().unwrap();
                    apply_direct_write(db, wop, max_item_bytes, &mut h.oracle, &mut h.known_keys)
                        .map_err(&fail)?;
                }

                let old_lsn = h.oracle.committed_lsn();
                let old_state = h.oracle.committed_state().clone();
                let next_state = h.oracle.pending_state().clone();

                match gate {
                    PublishGateKind::BeforeCommitted => {
                        let sync_gate = sync_point::arm(SyncPoint::PublishBeforeCommitted);
                        let abort_guard = sync_gate.abort_guard();
                        let reader = h.reader().clone();
                        let db = h.db.as_mut().unwrap();

                        let (sync_res, pinned_before) = thread::scope(|s| {
                            let sync_t = s.spawn(move || {
                                let _abort = abort_guard;
                                run_worker(|| db.sync())
                            });
                            let arrived = sync_gate.wait_arrived();
                            let before = if arrived {
                                // WAL is synced, but `committed_lsn` has NOT advanced yet.
                                let before_val =
                                    read_committed_via(&reader, probe_key, *read_method);
                                let v_before = reader.snapshot();
                                let v_before_val = v_before.get_tagged(probe_key);
                                sync_gate.release();
                                Some((before_val, v_before, v_before_val))
                            } else {
                                sync_gate.release();
                                None
                            };
                            (sync_t.join().unwrap(), before)
                        });

                        let got_lsn = sync_res
                            .map_err(&fail)?
                            .map_err(|e| fail(CheckErr::new("publish.sync", format!("{e:?}"))))?;
                        let (before_val, v_before, v_before_val) =
                            pinned_before.ok_or_else(|| {
                                fail(CheckErr::new(
                                    "publish.gate_aborted",
                                    "sync worker exited before PublishBeforeCommitted",
                                ))
                            })?;
                        let before_val = before_val.map_err(&fail)?;
                        let exp_lsn = h.oracle.commit();
                        last_lsn.store(exp_lsn, Ordering::Relaxed);
                        if got_lsn != exp_lsn {
                            return Err(fail(CheckErr::new(
                                "publish.lsn",
                                format!("sync LSN {got_lsn} != {exp_lsn}"),
                            )));
                        }
                        let expected_before = match mode {
                            SchedModelMode::ExpectUncommittedBeforePublish => {
                                next_state.get(probe_key)
                            }
                            _ => old_state.get(probe_key),
                        };
                        if !committed_read_matches(&before_val, expected_before) {
                            return Err(fail(CheckErr::new(
                                "publish.before_committed_leak",
                                format!(
                                    "Reader ({read_method:?}) state mismatch before PublishBeforeCommitted"
                                ),
                            )));
                        }
                        if v_before.lsn() != old_lsn
                            || v_before_val.as_ref() != old_state.get(probe_key)
                        {
                            return Err(fail(CheckErr::new(
                                "publish.pin_before_committed",
                                format!(
                                    "pinned view before publish had lsn={} (expected {old_lsn})",
                                    v_before.lsn()
                                ),
                            )));
                        }
                        if h.pinned_views.len() < MAX_PINNED_VIEWS {
                            h.pinned_views.push((v_before, old_lsn));
                        }
                    }

                    PublishGateKind::BetweenCommittedAndFastGc => {
                        let sync_gate =
                            sync_point::arm(SyncPoint::PublishAfterCommittedBeforeFastGc);
                        let abort_guard = sync_gate.abort_guard();
                        let reader = h.reader().clone();
                        let db = h.db.as_mut().unwrap();

                        let (sync_res, mid_read) = thread::scope(|s| {
                            let sync_t = s.spawn(move || {
                                let _abort = abort_guard;
                                run_worker(|| db.sync())
                            });
                            let mid = if sync_gate.wait_arrived() {
                                // `committed_lsn` is already published while `fast_gc_safe_lsn` is
                                // still conservative; lock-free `Reader` reads see `next_state`.
                                let m = read_committed_via(&reader, probe_key, *read_method);
                                sync_gate.release();
                                Some(m)
                            } else {
                                sync_gate.release();
                                None
                            };
                            (sync_t.join().unwrap(), mid)
                        });

                        let got_lsn = sync_res
                            .map_err(&fail)?
                            .map_err(|e| fail(CheckErr::new("publish.sync", format!("{e:?}"))))?;
                        let mid_read = mid_read
                            .ok_or_else(|| {
                                fail(CheckErr::new(
                                    "publish.gate_aborted",
                                    "sync worker exited before PublishAfterCommittedBeforeFastGc",
                                ))
                            })?
                            .map_err(&fail)?;
                        let exp_lsn = h.oracle.commit();
                        last_lsn.store(exp_lsn, Ordering::Relaxed);
                        if got_lsn != exp_lsn {
                            return Err(fail(CheckErr::new(
                                "publish.lsn",
                                format!("sync LSN {got_lsn} != {exp_lsn}"),
                            )));
                        }
                        if !committed_read_matches(&mid_read, next_state.get(probe_key)) {
                            return Err(fail(CheckErr::new(
                                "publish.between_committed_and_fast_gc",
                                format!(
                                    "Reader ({read_method:?}) missed committed value after committed_lsn store"
                                ),
                            )));
                        }
                    }

                    PublishGateKind::ReaderInsideShardLockBeforeLsn => {
                        let r_gate = sync_point::arm(SyncPoint::ReaderAfterShardLockBeforeLsn);
                        let abort_guard = r_gate.abort_guard();
                        let reader = h.reader().clone();
                        let db = h.db.as_mut().unwrap();

                        let (sync_res, reader_res) = thread::scope(|s| {
                            let reader_t = s.spawn(move || {
                                let _abort = abort_guard;
                                run_worker(|| read_committed_via(&reader, probe_key, *read_method))
                            });
                            let lsn_res = if r_gate.wait_arrived() {
                                // Reader holds shard read lock, hasn't loaded `committed_lsn` yet.
                                // Publish new commit now; Reader must observe the new commit.
                                let res = db.sync();
                                r_gate.release();
                                Some(res)
                            } else {
                                r_gate.release();
                                None
                            };
                            (lsn_res, reader_t.join().unwrap())
                        });

                        let reader_val = reader_res.map_err(&fail)?.map_err(&fail)?;
                        let got_lsn = sync_res
                            .ok_or_else(|| {
                                fail(CheckErr::new(
                                    "publish.gate_aborted",
                                    "reader exited before ReaderAfterShardLockBeforeLsn",
                                ))
                            })?
                            .map_err(|e| fail(CheckErr::new("publish.sync", format!("{e:?}"))))?;
                        let exp_lsn = h.oracle.commit();
                        last_lsn.store(exp_lsn, Ordering::Relaxed);
                        if got_lsn != exp_lsn {
                            return Err(fail(CheckErr::new(
                                "publish.lsn",
                                format!("sync LSN {got_lsn} != {exp_lsn}"),
                            )));
                        }
                        if !committed_read_matches(&reader_val, next_state.get(probe_key)) {
                            return Err(fail(CheckErr::new(
                                "publish.reader_after_shard_lock",
                                format!(
                                    "Reader ({read_method:?}) paused after shard read lock missed newly published commit"
                                ),
                            )));
                        }
                    }

                    PublishGateKind::ReaderAfterLsnBeforeLookup => {
                        // Commit staged writes first, then race a Reader paused after loading
                        // `committed_lsn` against a concurrent Writer deterministically gated at
                        // `WriteAfterWalAppendBeforeShardLock` right before contending on the shard lock.
                        let pre_lsn = h.db_mut().sync().map_err(|e| {
                            fail(CheckErr::new("publish.pre_sync", format!("sync: {e:?}")))
                        })?;
                        let exp_pre = h.oracle.commit();
                        last_lsn.store(exp_pre, Ordering::Relaxed);
                        if pre_lsn != exp_pre {
                            return Err(fail(CheckErr::new(
                                "publish.lsn",
                                format!("pre-sync LSN {pre_lsn} != {exp_pre}"),
                            )));
                        }
                        let state_at_read = h.oracle.committed_state().clone();

                        let r_gate = sync_point::arm(SyncPoint::ReaderAfterLsnBeforeLookup);
                        let r_abort = r_gate.abort_guard();
                        let w_gate = sync_point::arm_worker(
                            SyncPoint::WriteAfterWalAppendBeforeShardLock,
                            1,
                        );
                        let w_abort = w_gate.abort_guard();
                        let reader = h.reader().clone();
                        let probe_overwrite = WriteOp::PutTagged {
                            key: probe_key.clone(),
                            tag: 0x5E,
                            val: ValSpec {
                                len: 33
                                    .min(h.cfg.max_item_bytes.saturating_sub(24 + probe_key.len())),
                                seed_byte: 0x3C,
                                seq: op_index as u32,
                            },
                        };
                        let probe_val_bytes = match &probe_overwrite {
                            WriteOp::PutTagged { val, .. } => val.materialize(),
                            _ => unreachable!(),
                        };

                        let (reader_res, writer_res, post_lsn) = {
                            let db = h.db.as_mut().unwrap();
                            let epoch = db.begin_epoch();
                            let (rv, wr) = thread::scope(|s| {
                                let reader_t = s.spawn(move || {
                                    let _abort = r_abort;
                                    run_worker(|| {
                                        read_committed_via(&reader, probe_key, *read_method)
                                    })
                                });
                                if !r_gate.wait_arrived() {
                                    r_gate.release();
                                    w_gate.release();
                                    return (reader_t.join().unwrap(), Ok(Ok(())));
                                }

                                // Spawn writer and wait until it has appended to WAL and is right
                                // before acquiring the shard write lock that `reader_t` holds.
                                let mut writer = epoch.writer();
                                let writer_t = s.spawn(move || {
                                    let _abort = w_abort;
                                    let _slot = WorkerSlotGuard::enter(1);
                                    run_worker(|| {
                                        writer.put_tagged(probe_key, 0x5E, &probe_val_bytes)
                                    })
                                });
                                let _ = w_gate.wait_arrived();
                                // Release writer first so it contends on the locked shard, then
                                // release reader to finish lookup at `state_at_read`.
                                w_gate.release();
                                r_gate.release();
                                (reader_t.join().unwrap(), writer_t.join().unwrap())
                            });
                            let rv = rv.map_err(&fail)?.map_err(&fail)?;
                            let wr = wr.map_err(&fail)?;
                            wr.map_err(|e| {
                                fail(CheckErr::new(
                                    "publish.concurrent_writer",
                                    format!("writer failed: {e:?}"),
                                ))
                            })?;
                            let lsn = epoch.sync().map_err(|e| {
                                fail(CheckErr::new("publish.post_sync", format!("sync: {e:?}")))
                            })?;
                            (rv, Ok::<(), CheckErr>(()), lsn)
                        };
                        writer_res.map_err(&fail)?;

                        h.known_keys.insert(probe_key.clone());
                        apply_oracle(&mut h.oracle, &probe_overwrite);
                        let exp_post = h.oracle.commit();
                        last_lsn.store(exp_post, Ordering::Relaxed);
                        if post_lsn != exp_post {
                            return Err(fail(CheckErr::new(
                                "publish.lsn",
                                format!("post-sync LSN {post_lsn} != {exp_post}"),
                            )));
                        }
                        if !committed_read_matches(&reader_res, state_at_read.get(probe_key)) {
                            return Err(fail(CheckErr::new(
                                "publish.reader_after_lsn_corrupted",
                                format!(
                                    "Reader ({read_method:?}) paused after loading committed_lsn saw concurrent epoch write"
                                ),
                            )));
                        }
                    }
                }
                h.check_all().map_err(&fail)?;
            }

            SchedOp::UnpinVsGc {
                gate,
                drop_slot,
                extra_writes,
            } => {
                // Seed a 2-version chain on `seed_key` with `unique_view` pinned between versions.
                let seed_key = b"__gc_race_key__".to_vec();
                let max_seed_len = h.cfg.max_item_bytes.saturating_sub(24 + seed_key.len());
                let val_a = ValSpec {
                    len: 33.min(max_seed_len),
                    seed_byte: 0x11,
                    seq: (op_index as u32) * 3 + 1,
                };
                let val_b = ValSpec {
                    len: 32.min(max_seed_len),
                    seed_byte: 0x22,
                    seq: (op_index as u32) * 3 + 2,
                };
                let val_c = ValSpec {
                    len: 34.min(max_seed_len),
                    seed_byte: 0x33,
                    seq: (op_index as u32) * 3 + 3,
                };
                {
                    let db = h.db.as_mut().unwrap();
                    apply_direct_write(
                        db,
                        &WriteOp::PutTagged {
                            key: seed_key.clone(),
                            tag: 7,
                            val: val_a,
                        },
                        h.cfg.max_item_bytes,
                        &mut h.oracle,
                        &mut h.known_keys,
                    )
                    .map_err(&fail)?;
                    let lsn1 = db.sync().map_err(|e| {
                        fail(CheckErr::new("gc_race.seed1", format!("sync: {e:?}")))
                    })?;
                    let exp1 = h.oracle.commit();
                    last_lsn.store(exp1, Ordering::Relaxed);
                    if lsn1 != exp1 {
                        return Err(fail(CheckErr::new(
                            "gc_race.lsn",
                            format!("seed1 LSN {lsn1} != {exp1}"),
                        )));
                    }
                }
                let unique_view = h.reader().snapshot();
                let unique_lsn = h.oracle.committed_lsn();

                // Pause `ramdb-bg` before creating the shadowed version so GC cannot clear
                // `seed_key`'s `prev` chain before the gated race begins.
                h.db().set_bg_gc_paused(true);
                h.db().wait_for_background_idle();
                {
                    let db = h.db.as_mut().unwrap();
                    apply_direct_write(
                        db,
                        &WriteOp::PutTagged {
                            key: seed_key.clone(),
                            tag: 9,
                            val: val_b,
                        },
                        h.cfg.max_item_bytes,
                        &mut h.oracle,
                        &mut h.known_keys,
                    )
                    .map_err(&fail)?;
                    let lsn2 = db.sync().map_err(|e| {
                        fail(CheckErr::new("gc_race.seed2", format!("sync: {e:?}")))
                    })?;
                    let exp2 = h.oracle.commit();
                    last_lsn.store(exp2, Ordering::Relaxed);
                    if lsn2 != exp2 {
                        return Err(fail(CheckErr::new(
                            "gc_race.lsn",
                            format!("seed2 LSN {lsn2} != {exp2}"),
                        )));
                    }
                }

                match gate {
                    GcGateKind::AfterWatermarkBeforeSweep => {
                        // `ramdb-bg` has `gc_requested = true` from `seed2` sync; unpause it with
                        // `GcAfterWatermarkBeforeSweep` armed so it captures a watermark containing
                        // `unique_view` and pauses BEFORE sweeping shards.
                        let gc_gate = sync_point::arm(SyncPoint::GcAfterWatermarkBeforeSweep);
                        h.db().set_bg_gc_paused(false);
                        assert!(gc_gate.wait_arrived());

                        // While `ramdb-bg` is parked with the stale watermark, drop `unique_view`
                        // (and another pinned view), pin `fresh_v` at the current committed LSN,
                        // and explicitly overwrite `seed_key` so `fresh_v` defends a shadowed
                        // version absent from `ramdb-bg`'s watermark.
                        drop(unique_view);
                        if !h.pinned_views.is_empty() {
                            let idx = *drop_slot % h.pinned_views.len();
                            let _ = h.pinned_views.remove(idx);
                        }
                        let fresh_lsn = h.oracle.committed_lsn();
                        let fresh_v = h.reader().snapshot();
                        if fresh_v.lsn() != fresh_lsn {
                            return Err(fail(CheckErr::new(
                                "gc_race.fresh_view_lsn",
                                format!("fresh view lsn={} != {fresh_lsn}", fresh_v.lsn()),
                            )));
                        }
                        if h.pinned_views.len() < MAX_PINNED_VIEWS {
                            h.pinned_views.push((fresh_v, fresh_lsn));
                        }

                        let max_item_bytes = h.cfg.max_item_bytes;
                        {
                            let db = h.db.as_mut().unwrap();
                            apply_direct_write(
                                db,
                                &WriteOp::PutTagged {
                                    key: seed_key.clone(),
                                    tag: 11,
                                    val: val_c,
                                },
                                max_item_bytes,
                                &mut h.oracle,
                                &mut h.known_keys,
                            )
                            .map_err(&fail)?;
                            for wop in extra_writes {
                                apply_direct_write(
                                    db,
                                    wop,
                                    max_item_bytes,
                                    &mut h.oracle,
                                    &mut h.known_keys,
                                )
                                .map_err(&fail)?;
                            }
                        }
                        let lsn = h.db_mut().sync().map_err(|e| {
                            fail(CheckErr::new("gc_race.sync", format!("sync: {e:?}")))
                        })?;
                        let exp = h.oracle.commit();
                        last_lsn.store(exp, Ordering::Relaxed);
                        if lsn != exp {
                            return Err(fail(CheckErr::new(
                                "gc_race.lsn",
                                format!("sync LSN {lsn} != {exp}"),
                            )));
                        }

                        gc_gate.release();
                        h.db().wait_for_background_idle();
                    }

                    GcGateKind::AfterDirtySwapBeforeShardLock => {
                        drop(unique_view);
                        let gc_gate = sync_point::arm(SyncPoint::GcAfterDirtySwapBeforeShardLock);
                        h.db().set_bg_gc_paused(false);
                        assert!(gc_gate.wait_arrived());

                        // Mutate `seed_key` (and `extra_writes`) + commit while `ramdb-bg` sits
                        // between `dirty_shards.swap(0)` and `slot.lock.write()`.
                        let max_item_bytes = h.cfg.max_item_bytes;
                        {
                            let db = h.db.as_mut().unwrap();
                            apply_direct_write(
                                db,
                                &WriteOp::PutTagged {
                                    key: seed_key.clone(),
                                    tag: 15,
                                    val: val_c,
                                },
                                max_item_bytes,
                                &mut h.oracle,
                                &mut h.known_keys,
                            )
                            .map_err(&fail)?;
                            for wop in extra_writes {
                                apply_direct_write(
                                    db,
                                    wop,
                                    max_item_bytes,
                                    &mut h.oracle,
                                    &mut h.known_keys,
                                )
                                .map_err(&fail)?;
                            }
                        }
                        let lsn = h.db_mut().sync().map_err(|e| {
                            fail(CheckErr::new("gc_race.sync", format!("sync: {e:?}")))
                        })?;
                        let exp = h.oracle.commit();
                        last_lsn.store(exp, Ordering::Relaxed);
                        if lsn != exp {
                            return Err(fail(CheckErr::new(
                                "gc_race.lsn",
                                format!("sync LSN {lsn} != {exp}"),
                            )));
                        }

                        gc_gate.release();
                        h.db().wait_for_background_idle();
                        if h.pinned_views.is_empty() {
                            let _ = h.db().collect_garbage();
                            let retained = h.db().stats().retained_old_versions;
                            if retained != 0 {
                                return Err(fail(CheckErr::new(
                                    "gc_race.lost_dirty_bit",
                                    format!(
                                        "expected 0 retained_old_versions with no active views, got {retained}"
                                    ),
                                )));
                            }
                        }
                    }

                    GcGateKind::UnpinAfterFastGcBeforeNotify => {
                        // `ramdb-bg` is still paused, so `seed_key` still has its `prev` node from
                        // `seed1` while `unique_view` is the sole pin at `unique_lsn`. Dropping it
                        // advances `fast_gc_safe_lsn` and parks BEFORE `gc_notify`; overwriting
                        // `seed_key` inside the gate deterministically exercises `can_reuse_prev`
                        // (when no older view is pinned) or tests the conservative guard (when an
                        // older view is still pinned).
                        debug_assert!(
                            h.pinned_views.iter().all(|(_, l)| *l != unique_lsn),
                            "unique_lsn must be unique"
                        );
                        let unpin_gate = sync_point::arm(SyncPoint::UnpinAfterFastGcBeforeNotify);
                        let abort_guard = unpin_gate.abort_guard();
                        let max_item_bytes = h.cfg.max_item_bytes;

                        let (unpin_res, write_err) = thread::scope(|s| {
                            let unpin_t = s.spawn(move || {
                                let _abort = abort_guard;
                                run_worker(move || drop(unique_view))
                            });
                            let mut w_err: Option<CheckErr> = None;
                            if unpin_gate.wait_arrived() {
                                let db = h.db.as_mut().unwrap();
                                if let Err(e) = apply_direct_write(
                                    db,
                                    &WriteOp::PutTagged {
                                        key: seed_key.clone(),
                                        tag: 17,
                                        val: val_c,
                                    },
                                    max_item_bytes,
                                    &mut h.oracle,
                                    &mut h.known_keys,
                                ) {
                                    w_err = Some(e);
                                }
                                if w_err.is_none() {
                                    for wop in extra_writes {
                                        if let Err(e) = apply_direct_write(
                                            db,
                                            wop,
                                            max_item_bytes,
                                            &mut h.oracle,
                                            &mut h.known_keys,
                                        ) {
                                            w_err = Some(e);
                                            break;
                                        }
                                    }
                                }
                                if w_err.is_none() {
                                    match db.sync() {
                                        Ok(lsn) => {
                                            let exp = h.oracle.commit();
                                            last_lsn.store(exp, Ordering::Relaxed);
                                            if lsn != exp {
                                                w_err = Some(CheckErr::new(
                                                    "unpin_race.lsn",
                                                    format!("sync LSN {lsn} != {exp}"),
                                                ));
                                            }
                                        }
                                        Err(e) => {
                                            w_err = Some(CheckErr::new(
                                                "unpin_race.sync",
                                                format!("sync failed: {e:?}"),
                                            ));
                                        }
                                    }
                                }
                            } else {
                                w_err = Some(CheckErr::new(
                                    "unpin_race.gate_aborted",
                                    "unpin worker exited before UnpinAfterFastGcBeforeNotify",
                                ));
                            }
                            unpin_gate.release();
                            (unpin_t.join().unwrap(), w_err)
                        });
                        h.db().set_bg_gc_paused(false);
                        unpin_res.map_err(&fail)?;
                        if let Some(err) = write_err {
                            return Err(fail(err));
                        }
                    }
                }
                h.check_all().map_err(&fail)?;
            }

            SchedOp::SameKeyConcurrentWrites {
                worker_a,
                worker_b,
                a_first,
                gate,
                via_apply_parallel,
                verify_reopen_threads,
            } => {
                let (first_op, second_op) = if *a_first {
                    (worker_a, worker_b)
                } else {
                    (worker_b, worker_a)
                };
                let first_slot = 0u8;
                let second_slot = 1u8;
                let gate_kind = *gate;

                let run_two_workers = |apply_first: &(dyn Fn() -> crate::Result<()> + Sync),
                                       apply_second: &(dyn Fn() -> crate::Result<()> + Sync),
                                       is_head_locked: &(dyn Fn() -> bool + Sync)|
                 -> Result<(), CheckErr> {
                    match gate_kind {
                        SameKeyGateKind::HoldShardLock => {
                            // Gate 1 pauses Worker 0 AFTER WAL append, ShardWriteLock acquire, and
                            // WriteHead drop, BEFORE shard mutation. Worker 1 spawns AFTER Gate 1
                            // arrives and pauses at Gate 2 right before `lock_shard_write`.
                            let gate1 = sync_point::arm_worker(
                                SyncPoint::WriteAfterHeadDropBeforeShardMutate,
                                first_slot,
                            );
                            let abort1 = gate1.abort_guard();
                            let gate2 = sync_point::arm_worker(
                                SyncPoint::WriteAfterWalAppendBeforeShardLock,
                                second_slot,
                            );
                            let abort2 = gate2.abort_guard();

                            let (r1, r2) = thread::scope(|s| {
                                let t1 = s.spawn(move || {
                                    let _abort = abort1;
                                    let _slot = WorkerSlotGuard::enter(first_slot);
                                    run_worker(apply_first)
                                });
                                if !gate1.wait_arrived() {
                                    gate1.release();
                                    gate2.release();
                                    return (t1.join().unwrap(), Ok(Ok(())));
                                }

                                let t2 = s.spawn(move || {
                                    let _abort = abort2;
                                    let _slot = WorkerSlotGuard::enter(second_slot);
                                    run_worker(apply_second)
                                });
                                let _ = gate2.wait_arrived();

                                // Release Worker 1 first so it blocks on Worker 0's ShardWriteLock,
                                // then release Worker 0 to apply `first_op` before `second_op`.
                                gate2.release();
                                gate1.release();

                                (t1.join().unwrap(), t2.join().unwrap())
                            });
                            r1?.map_err(|e| {
                                CheckErr::new("same_key.worker1", format!("worker 1 failed: {e:?}"))
                            })?;
                            r2?.map_err(|e| {
                                CheckErr::new("same_key.worker2", format!("worker 2 failed: {e:?}"))
                            })?;
                            Ok(())
                        }
                        SameKeyGateKind::HoldBeforeShardLock => {
                            // Gate 1 pauses Worker 0 at the entry of `ShardedMap::lock_shard_write`
                            // immediately before `.write()`, where `WriteHead` must still be held.
                            // Because Worker 0 is the sole active writer while parked, `try_lock()`
                            // via `is_head_locked()` deterministically proves whether `WriteHead`
                            // is still held without any timed probe window. If `WriteHead` was
                            // dropped early, Worker 1 deterministically overtakes to Gate 2 while
                            // Worker 0 remains parked.
                            let gate1 = sync_point::arm_worker(
                                SyncPoint::ShardWriteLockBeforeAcquire,
                                first_slot,
                            );
                            let abort1 = gate1.abort_guard();
                            let gate2 = sync_point::arm_worker(
                                SyncPoint::WriteAfterHeadDropBeforeShardMutate,
                                second_slot,
                            );
                            let abort2 = gate2.abort_guard();

                            let t2_started = Barrier::new(2);
                            let (r1, r2, head_held) = thread::scope(|s| {
                                let t1 = s.spawn(move || {
                                    let _abort = abort1;
                                    let _slot = WorkerSlotGuard::enter(first_slot);
                                    run_worker(apply_first)
                                });
                                if !gate1.wait_arrived() {
                                    gate1.release();
                                    gate2.release();
                                    return (t1.join().unwrap(), Ok(Ok(())), true);
                                }

                                let head_held = is_head_locked();
                                if !head_held {
                                    // `WriteHead` was released before `lock_shard_write`; let
                                    // Worker 1 overtake deterministically before releasing Worker 0.
                                    let t2 = s.spawn(move || {
                                        let _abort = abort2;
                                        let _slot = WorkerSlotGuard::enter(second_slot);
                                        run_worker(apply_second)
                                    });
                                    let _ = gate2.wait_arrived();
                                    gate2.release();
                                    let r2 = t2.join().unwrap();
                                    gate1.release();
                                    let r1 = t1.join().unwrap();
                                    return (r1, r2, false);
                                }

                                // `WriteHead` is held at `lock_shard_write` entry; disarm Gate 2,
                                // launch Worker 1 concurrently with Worker 0's handoff, and verify
                                // both finish cleanly in WAL order.
                                gate2.release();
                                let t2_barrier = &t2_started;
                                let t2 = s.spawn(move || {
                                    let _abort = abort2;
                                    let _slot = WorkerSlotGuard::enter(second_slot);
                                    t2_barrier.wait();
                                    run_worker(apply_second)
                                });
                                t2_started.wait();
                                gate1.release();
                                (t1.join().unwrap(), t2.join().unwrap(), true)
                            });
                            r1?.map_err(|e| {
                                CheckErr::new("same_key.worker1", format!("worker 1 failed: {e:?}"))
                            })?;
                            r2?.map_err(|e| {
                                CheckErr::new("same_key.worker2", format!("worker 2 failed: {e:?}"))
                            })?;
                            let expected_held =
                                mode != SchedModelMode::ExpectUnlockedWriteHeadAtShardLock;
                            if head_held != expected_held {
                                return Err(CheckErr::new(
                                    "same_key.write_head_handoff_broken",
                                    format!(
                                        "WriteHead lock state mismatch at lock_shard_write entry: held={head_held}, expected={expected_held}"
                                    ),
                                ));
                            }
                            Ok(())
                        }
                    }
                };

                let got_lsn = if *via_apply_parallel {
                    let db = h.db.as_mut().unwrap();
                    let mut inner_err: Option<CheckErr> = None;
                    db.apply_parallel(|pw| {
                        let res = run_two_workers(
                            &|| match first_op {
                                WriteOp::Put { key, val } => pw.put(key, &val.materialize()),
                                WriteOp::PutTagged { key, tag, val } => {
                                    pw.put_tagged(key, *tag, &val.materialize())
                                }
                                WriteOp::Remove { key } => pw.remove(key),
                            },
                            &|| match second_op {
                                WriteOp::Put { key, val } => pw.put(key, &val.materialize()),
                                WriteOp::PutTagged { key, tag, val } => {
                                    pw.put_tagged(key, *tag, &val.materialize())
                                }
                                WriteOp::Remove { key } => pw.remove(key),
                            },
                            &|| pw.is_write_head_locked(first_op.key()),
                        );
                        if let Err(e) = res {
                            inner_err = Some(e);
                        }
                        Ok(())
                    })
                    .map_err(|e| {
                        fail(CheckErr::new(
                            "same_key.apply_parallel",
                            format!("apply_parallel failed: {e:?}"),
                        ))
                    })?;
                    if let Some(err) = inner_err {
                        return Err(fail(err));
                    }
                    db.sync().map_err(|e| {
                        fail(CheckErr::new(
                            "same_key.sync",
                            format!("sync failed: {e:?}"),
                        ))
                    })?
                } else {
                    let db = h.db.as_mut().unwrap();
                    let epoch = db.begin_epoch();
                    run_two_workers(
                        &|| {
                            let mut w = epoch.writer();
                            match first_op {
                                WriteOp::Put { key, val } => w.put(key, &val.materialize()),
                                WriteOp::PutTagged { key, tag, val } => {
                                    w.put_tagged(key, *tag, &val.materialize())
                                }
                                WriteOp::Remove { key } => w.remove(key),
                            }
                        },
                        &|| {
                            let mut w = epoch.writer();
                            match second_op {
                                WriteOp::Put { key, val } => w.put(key, &val.materialize()),
                                WriteOp::PutTagged { key, tag, val } => {
                                    w.put_tagged(key, *tag, &val.materialize())
                                }
                                WriteOp::Remove { key } => w.remove(key),
                            }
                        },
                        &|| epoch.is_write_head_locked(first_op.key()),
                    )
                    .map_err(&fail)?;
                    epoch.sync().map_err(|e| {
                        fail(CheckErr::new(
                            "same_key.sync",
                            format!("sync failed: {e:?}"),
                        ))
                    })?
                };

                h.known_keys.insert(first_op.key().to_vec());
                match mode {
                    SchedModelMode::SwapSameKeyWinner => {
                        // Deliberate negative-control bug: apply in wrong order in the model.
                        apply_oracle(&mut h.oracle, second_op);
                        apply_oracle(&mut h.oracle, first_op);
                    }
                    _ => {
                        apply_oracle(&mut h.oracle, first_op);
                        apply_oracle(&mut h.oracle, second_op);
                    }
                }
                let exp_lsn = h.oracle.commit();
                last_lsn.store(exp_lsn, Ordering::Relaxed);
                if got_lsn != exp_lsn {
                    return Err(fail(CheckErr::new(
                        "same_key.lsn",
                        format!("same-key sync LSN {got_lsn} != {exp_lsn}"),
                    )));
                }

                // Check BOTH live in-memory state AND WAL replay after reopen!
                h.check_all().map_err(&fail)?;
                h.reopen(*verify_reopen_threads).map_err(&fail)?;
            }

            SchedOp::ApplyPartitions {
                partitions,
                inject_too_big,
            } => {
                type OwnedPartitionOp = (Vec<u8>, Option<(u8, Vec<u8>)>);
                let mut owned: Vec<Vec<OwnedPartitionOp>> = partitions
                    .iter()
                    .map(|part| {
                        part.iter()
                            .map(|wop| match wop {
                                WriteOp::Put { key, val } => {
                                    (key.clone(), Some((0, val.materialize())))
                                }
                                WriteOp::PutTagged { key, tag, val } => {
                                    (key.clone(), Some((*tag, val.materialize())))
                                }
                                WriteOp::Remove { key } => (key.clone(), None),
                            })
                            .collect()
                    })
                    .collect();

                if *inject_too_big && let Some(last_part) = owned.last_mut() {
                    last_part.push((
                        b"__too_big_part_key__".to_vec(),
                        Some((1, vec![0xEE; h.cfg.max_item_bytes])),
                    ));
                }

                let part_vecs: Vec<Vec<PartitionOp<'_>>> = owned
                    .iter()
                    .map(|part| {
                        part.iter()
                            .map(|(k, v)| match v {
                                Some((tag, val)) => PartitionOp::Put {
                                    key: k.as_slice(),
                                    tag: *tag,
                                    value: val.as_slice(),
                                },
                                None => PartitionOp::Remove { key: k.as_slice() },
                            })
                            .collect()
                    })
                    .collect();
                let slice_refs: Vec<&[PartitionOp<'_>]> =
                    part_vecs.iter().map(Vec::as_slice).collect();

                let res = h.db_mut().apply_partitions(&slice_refs);
                if *inject_too_big {
                    if !matches!(res, Err(Error::TooBig { .. })) {
                        return Err(fail(CheckErr::new(
                            "apply_partitions.too_big",
                            format!("expected TooBig from apply_partitions, got {res:?}"),
                        )));
                    }
                    // Pre-validation failure must NOT poison or mutate the DB.
                    h.db_mut().apply_parallel(|_| Ok(())).map_err(|e| {
                        fail(CheckErr::new(
                            "apply_partitions.poisoned_on_too_big",
                            format!("apply_partitions TooBig poisoned database: {e:?}"),
                        ))
                    })?;
                } else {
                    res.map_err(|e| {
                        fail(CheckErr::new(
                            "apply_partitions.err",
                            format!("apply_partitions failed: {e:?}"),
                        ))
                    })?;
                    for part in partitions {
                        for wop in part {
                            h.known_keys.insert(wop.key().to_vec());
                            apply_oracle(&mut h.oracle, wop);
                        }
                    }
                    let lsn = h.db_mut().sync().map_err(|e| {
                        fail(CheckErr::new(
                            "apply_partitions.sync",
                            format!("sync failed: {e:?}"),
                        ))
                    })?;
                    let exp = h.oracle.commit();
                    last_lsn.store(exp, Ordering::Relaxed);
                    if lsn != exp {
                        return Err(fail(CheckErr::new(
                            "apply_partitions.lsn",
                            format!("apply_partitions sync LSN {lsn} != {exp}"),
                        )));
                    }
                }
                h.check_all().map_err(&fail)?;
            }

            SchedOp::SnapshotMidScanRace {
                writes_during_scan,
                overlap_snapshot,
                run_gc,
                verify_snapshot_reopen,
            } => {
                let snap_gate = sync_point::arm(SyncPoint::SnapshotMidScan);
                let (snap_lsn, snap_handle) = h.db_mut().sync_and_snapshot().map_err(|e| {
                    fail(CheckErr::new(
                        "snap_race.start",
                        format!("sync_and_snapshot failed: {e:?}"),
                    ))
                })?;
                let exp_snap_lsn = h.oracle.commit();
                last_lsn.store(exp_snap_lsn, Ordering::Relaxed);
                if snap_lsn != exp_snap_lsn {
                    return Err(fail(CheckErr::new(
                        "snap_race.lsn",
                        format!("snap LSN {snap_lsn} != {exp_snap_lsn}"),
                    )));
                }
                let expected_snap_items = h.oracle.committed_state().len() as u64;

                // Wait until `ramdb-snap` is parked mid-scan holding `ReadView(snap_lsn)`.
                assert!(snap_gate.wait_arrived());

                let max_item_bytes = h.cfg.max_item_bytes;
                for wop in writes_during_scan {
                    let db = h.db.as_mut().unwrap();
                    apply_direct_write(db, wop, max_item_bytes, &mut h.oracle, &mut h.known_keys)
                        .map_err(&fail)?;
                }

                if *overlap_snapshot {
                    let (busy_lsn, busy_handle) = h.db_mut().sync_and_snapshot().map_err(|e| {
                        fail(CheckErr::new(
                            "snap_race.overlap_sync",
                            format!("overlapping sync_and_snapshot failed: {e:?}"),
                        ))
                    })?;
                    let exp_busy = h.oracle.commit();
                    last_lsn.store(exp_busy, Ordering::Relaxed);
                    if busy_lsn != exp_busy {
                        return Err(fail(CheckErr::new(
                            "snap_race.overlap_lsn",
                            format!("overlap LSN {busy_lsn} != {exp_busy}"),
                        )));
                    }
                    if !matches!(busy_handle.wait(), Err(Error::Busy)) {
                        return Err(fail(CheckErr::new(
                            "snap_race.overlap_not_busy",
                            "overlapping sync_and_snapshot did not return Error::Busy",
                        )));
                    }
                } else {
                    let lsn = h.db_mut().sync().map_err(|e| {
                        fail(CheckErr::new("snap_race.mid_sync", format!("sync: {e:?}")))
                    })?;
                    let exp = h.oracle.commit();
                    last_lsn.store(exp, Ordering::Relaxed);
                    if lsn != exp {
                        return Err(fail(CheckErr::new(
                            "snap_race.mid_lsn",
                            format!("mid-scan sync LSN {lsn} != {exp}"),
                        )));
                    }
                }

                if *run_gc {
                    let _ = h.db().collect_garbage();
                }

                snap_gate.release();
                let snap_stats = snap_handle.wait().map_err(|e| {
                    fail(CheckErr::new(
                        "snap_race.wait",
                        format!("snapshot handle wait failed: {e:?}"),
                    ))
                })?;
                if snap_stats.end_lsn != exp_snap_lsn || snap_stats.items != expected_snap_items {
                    return Err(fail(CheckErr::new(
                        "snap_race.stats",
                        format!(
                            "SnapshotStats ({}, {}) != expected ({exp_snap_lsn}, {expected_snap_items})",
                            snap_stats.end_lsn, snap_stats.items
                        ),
                    )));
                }
                h.check_all().map_err(&fail)?;

                if *verify_snapshot_reopen {
                    h.db().wait_for_background_idle();
                    h.pinned_views.clear();
                    h.reader = None;
                    h.db = None;
                    let exp_snap_state = h.oracle.state_at(exp_snap_lsn).unwrap();
                    check_read_only_db(&h.dir, exp_snap_lsn, &h.cfg, exp_snap_state, &h.known_keys)
                        .map_err(&fail)?;
                    h.reopen(h.cfg.recovery_threads).map_err(&fail)?;
                }
            }

            SchedOp::PinView => {
                if h.pinned_views.len() < MAX_PINNED_VIEWS {
                    let v = h.reader().snapshot();
                    let lsn = h.oracle.committed_lsn();
                    if v.lsn() != lsn {
                        return Err(fail(CheckErr::new(
                            "sched.pin_lsn",
                            format!("pinned view lsn={} != {lsn}", v.lsn()),
                        )));
                    }
                    h.pinned_views.push((v, lsn));
                    h.check_all().map_err(&fail)?;
                }
            }

            SchedOp::DropView { slot } => {
                if !h.pinned_views.is_empty() {
                    let idx = *slot % h.pinned_views.len();
                    let _ = h.pinned_views.remove(idx);
                    h.check_all().map_err(&fail)?;
                }
            }

            SchedOp::Reopen { recovery_threads } => {
                h.reopen(*recovery_threads).map_err(&fail)?;
            }
        }
    }

    // Final clean reopen + full check + verify.
    let final_idx = program.ops.len();
    last_op.store(final_idx, Ordering::Relaxed);
    last_lsn.store(h.oracle.committed_lsn(), Ordering::Relaxed);
    h.reopen(h.cfg.recovery_threads)
        .map_err(|err| SchedFailure {
            seed: program.seed,
            op_index: final_idx,
            lsn: last_lsn.load(Ordering::Relaxed),
            signature: err.sig,
            op_desc: "final reopen".into(),
            message: err.msg,
        })?;

    Ok(())
}

fn run_sched_program(program: &SchedProgram, mode: SchedModelMode) -> Result<(), SchedFailure> {
    let _hash_seed = TestHashSeedGuard::install(program.seed);
    let last_op = AtomicUsize::new(0);
    let last_lsn = AtomicU64::new(0);

    match catch_with_panic_loc(|| run_sched_program_inner(program, mode, &last_op, &last_lsn)) {
        Ok(res) => res,
        Err((loc, msg)) => {
            let op_index = last_op.load(Ordering::Relaxed);
            let op_desc = program
                .ops
                .get(op_index)
                .map_or_else(|| "post-loop".to_string(), |op| format!("{op:?}"));
            Err(SchedFailure {
                seed: program.seed,
                op_index,
                lsn: last_lsn.load(Ordering::Relaxed),
                signature: panic_signature(loc.as_deref(), &msg),
                op_desc,
                message: match loc {
                    Some(l) => format!("panic at {l}: {msg}"),
                    None => format!("panic: {msg}"),
                },
            })
        }
    }
}

fn shrink_sched_program(
    initial: &SchedProgram,
    initial_fail: SchedFailure,
    mode: SchedModelMode,
) -> (SchedProgram, SchedFailure) {
    fn try_cand(
        cand: &SchedProgram,
        mode: SchedModelMode,
        target_sig: &str,
        steps: &mut usize,
        best: &mut SchedProgram,
        best_fail: &mut SchedFailure,
    ) -> bool {
        if *steps >= MAX_SHRINK_STEPS {
            return false;
        }
        *steps += 1;
        if let Err(f) = run_sched_program(cand, mode)
            && f.signature == target_sig
        {
            *best = cand.clone();
            *best_fail = f;
            true
        } else {
            false
        }
    }

    let target_sig = initial_fail.signature.clone();
    let mut best = initial.clone();
    let mut best_fail = initial_fail;
    let mut steps = 0usize;

    if best_fail.op_index + 1 < best.ops.len() {
        let mut cand = best.clone();
        cand.ops.truncate(best_fail.op_index + 1);
        let _ = try_cand(
            &cand,
            mode,
            &target_sig,
            &mut steps,
            &mut best,
            &mut best_fail,
        );
    }

    let mut lo = 0usize;
    let mut hi = best.ops.len();
    while lo < hi && steps < MAX_SHRINK_STEPS {
        let mid = lo + (hi - lo) / 2;
        let mut cand = best.clone();
        cand.ops.truncate(mid);
        if try_cand(
            &cand,
            mode,
            &target_sig,
            &mut steps,
            &mut best,
            &mut best_fail,
        ) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }

    let mut chunk_size = (best.ops.len() / 2).max(1);
    while chunk_size >= 1 && best.ops.len() > 1 && steps < MAX_SHRINK_STEPS {
        let mut changed = false;
        let mut idx = 0usize;
        while idx < best.ops.len() && best.ops.len() > 1 && steps < MAX_SHRINK_STEPS {
            let end = (idx + chunk_size).min(best.ops.len());
            if end - idx == best.ops.len() {
                break;
            }
            let mut cand = best.clone();
            cand.ops.drain(idx..end);
            if try_cand(
                &cand,
                mode,
                &target_sig,
                &mut steps,
                &mut best,
                &mut best_fail,
            ) {
                changed = true;
            } else {
                idx += chunk_size;
            }
        }
        if !changed {
            if chunk_size == 1 {
                break;
            }
            chunk_size /= 2;
        }
    }

    (best, best_fail)
}

#[test]
fn sched_fuzzer_negative_control_catches_swapped_same_key_winner() {
    let _io_lock = crate::os::fault::io_test_lock();
    let (program, initial_fail) = (1u64..=64)
        .find_map(|s| {
            let p = generate_sched_program(s);
            run_sched_program(&p, SchedModelMode::SwapSameKeyWinner)
                .err()
                .map(|fail| (p, fail))
        })
        .expect("negative control must catch swapped concurrent same-key winner");
    let expected_sig = initial_fail.signature.clone();
    let (minimized, min_fail) =
        shrink_sched_program(&program, initial_fail, SchedModelMode::SwapSameKeyWinner);
    assert_eq!(
        minimized.ops.len(),
        1,
        "expected shrinker to minimize swapped same-key failure to 1 op, got {} ops: {:?}",
        minimized.ops.len(),
        minimized.ops
    );
    assert_eq!(min_fail.signature, expected_sig);
    run_sched_program(&minimized, SchedModelMode::Exact)
        .expect("minimized negative-control schedule must pass with exact model");
}

#[test]
fn sched_fuzzer_negative_control_catches_publish_before_committed_leak() {
    let _io_lock = crate::os::fault::io_test_lock();
    // Pick a seed with a `PublishVsPin { gate: BeforeCommitted, .. }` op using a full-value read.
    let (program, initial_fail) = (1u64..=64)
        .find_map(|s| {
            let p = generate_sched_program(s);
            if !p.ops.iter().any(|op| {
                matches!(
                    op,
                    SchedOp::PublishVsPin {
                        gate: PublishGateKind::BeforeCommitted,
                        read_method: CommittedReadMethod::Tagged
                            | CommittedReadMethod::TaggedInto
                            | CommittedReadMethod::TaggedWith,
                        ..
                    }
                )
            }) {
                return None;
            }
            run_sched_program(&p, SchedModelMode::ExpectUncommittedBeforePublish)
                .err()
                .map(|fail| (p, fail))
        })
        .expect("negative control must catch visibility mismatch before commit publish");
    assert_eq!(initial_fail.signature, "publish.before_committed_leak");
    let (minimized, min_fail) = shrink_sched_program(
        &program,
        initial_fail,
        SchedModelMode::ExpectUncommittedBeforePublish,
    );
    assert_eq!(minimized.ops.len(), 1);
    assert_eq!(min_fail.signature, "publish.before_committed_leak");
    run_sched_program(&minimized, SchedModelMode::Exact)
        .expect("minimized publish schedule must pass with exact model");
}

#[test]
fn sched_fuzzer_negative_control_catches_write_head_handoff_violation() {
    let _io_lock = crate::os::fault::io_test_lock();
    let (program, initial_fail) = (1u64..=64)
        .find_map(|s| {
            let p = generate_sched_program(s);
            if !p.ops.iter().any(|op| {
                matches!(
                    op,
                    SchedOp::SameKeyConcurrentWrites {
                        gate: SameKeyGateKind::HoldBeforeShardLock,
                        ..
                    }
                )
            }) {
                return None;
            }
            run_sched_program(&p, SchedModelMode::ExpectUnlockedWriteHeadAtShardLock)
                .err()
                .map(|fail| (p, fail))
        })
        .expect("negative control must catch WriteHead handoff mismatch");
    assert_eq!(initial_fail.signature, "same_key.write_head_handoff_broken");
    let (minimized, min_fail) = shrink_sched_program(
        &program,
        initial_fail,
        SchedModelMode::ExpectUnlockedWriteHeadAtShardLock,
    );
    assert_eq!(minimized.ops.len(), 1);
    assert_eq!(min_fail.signature, "same_key.write_head_handoff_broken");
    run_sched_program(&minimized, SchedModelMode::Exact)
        .expect("minimized handoff schedule must pass with exact model");
}

#[test]
fn sched_fuzzer_write_head_handoff_prevents_overtaking() {
    let _io_lock = crate::os::fault::io_test_lock();
    let dir = TempDirGuard(fresh_sim_dir("sched-handoff"));
    let mut db = Database::open(&dir.0, Config::default()).expect("open db");
    let key = b"handoff-key";
    // Seed key so `remove` also mutates live state.
    db.put(key, b"seed").expect("seed put");
    db.sync().expect("seed sync");

    // Park worker 1 at the entry of `ShardedMap::lock_shard_write` (immediately before `.write()`)
    // for both `put_internal` and `remove_internal`. Because worker 1 is the sole active writer
    // while parked, `epoch.is_write_head_locked(key)` (`try_lock()`) deterministically verifies
    // that `WriteHead` is still held across the shard-lock call (zero timing windows). If
    // `drop(head)` moved before `lock_shard_write`, `is_write_head_locked` returns `false` and
    // worker 2 overtakes to `WriteAfterHeadDropBeforeShardMutate` before worker 1 is released.
    for (i, first_is_remove) in [false, true].into_iter().enumerate() {
        let gate1 = sync_point::arm_worker(SyncPoint::ShardWriteLockBeforeAcquire, 0);
        let abort1 = gate1.abort_guard();
        let gate2 = sync_point::arm_worker(SyncPoint::WriteAfterHeadDropBeforeShardMutate, 1);
        let abort2 = gate2.abort_guard();

        let second_val = format!("second-{i}").into_bytes();
        let epoch = db.begin_epoch();
        let t2_started = Barrier::new(2);
        let (r1, r2, head_held) = thread::scope(|s| {
            let mut w1 = epoch.writer();
            let t1 = s.spawn(move || {
                let _abort = abort1;
                let _slot = WorkerSlotGuard::enter(0);
                if first_is_remove {
                    w1.remove(key)
                } else {
                    w1.put(key, b"first")
                }
            });
            assert!(
                gate1.wait_arrived(),
                "worker 1 must reach lock_shard_write entry gate"
            );

            let head_held = epoch.is_write_head_locked(key);
            let mut w2 = epoch.writer();
            let v2 = second_val.clone();
            if !head_held {
                let t2 = s.spawn(move || {
                    let _abort = abort2;
                    let _slot = WorkerSlotGuard::enter(1);
                    w2.put(key, &v2)
                });
                let _ = gate2.wait_arrived();
                gate2.release();
                let r2 = t2.join().unwrap();
                gate1.release();
                let r1 = t1.join().unwrap();
                return (r1, r2, false);
            }

            gate2.release();
            let t2_barrier = &t2_started;
            let t2 = s.spawn(move || {
                let _abort = abort2;
                let _slot = WorkerSlotGuard::enter(1);
                t2_barrier.wait();
                w2.put(key, &v2)
            });
            t2_started.wait();
            gate1.release();
            (t1.join().unwrap(), t2.join().unwrap(), true)
        });
        assert!(
            head_held,
            "WriteHead was dropped before lock_shard_write (first_is_remove={first_is_remove})"
        );
        r1.expect("worker 1 write");
        r2.expect("worker 2 write");
        epoch.sync().expect("sync");
        assert_eq!(db.get(key).as_deref(), Some(second_val.as_slice()));
    }

    drop(db);
    let reopened = Database::open(&dir.0, Config::default()).expect("reopen db");
    assert_eq!(reopened.get(key).as_deref(), Some(b"second-1".as_slice()));
}

#[test]
fn sched_fuzzer_sync_point_gates_synchronize_and_drop_cleanly() {
    let _io_lock = crate::os::fault::io_test_lock();
    let gate = sync_point::arm(SyncPoint::PublishBeforeCommitted);
    let passed = std::sync::atomic::AtomicBool::new(false);
    thread::scope(|s| {
        let t = s.spawn(|| {
            sync_point::hit(SyncPoint::PublishBeforeCommitted);
            passed.store(true, Ordering::Release);
        });
        assert!(gate.wait_arrived());
        assert!(
            !passed.load(Ordering::Acquire),
            "target thread must remain parked until GateHandle is released/dropped"
        );
        // Dropping without calling `release()` must still unblock the parked thread cleanly.
        drop(gate);
        t.join().unwrap();
    });
    assert!(passed.load(Ordering::Acquire));

    // Verify GateAbortGuard wakes `wait_arrived()` immediately without waiting for timeout.
    let gate2 = sync_point::arm(SyncPoint::PublishBeforeCommitted);
    let abort2 = gate2.abort_guard();
    thread::scope(|s| {
        let t = s.spawn(move || {
            let _abort = abort2;
            // Exit without hitting the gate.
        });
        assert!(!gate2.wait_arrived());
        t.join().unwrap();
    });
}

#[test]
fn controlled_schedule_concurrent_fuzzer() {
    let _io_lock = crate::os::fault::io_test_lock();

    let iters_env = std::env::var("RAMDB_SCHED_ITERS").ok().map(|raw| {
        let parsed = raw
            .trim()
            .parse::<usize>()
            .unwrap_or_else(|e| panic!("invalid RAMDB_SCHED_ITERS {raw:?}: {e}"));
        assert!(parsed > 0, "RAMDB_SCHED_ITERS must be >= 1");
        parsed
    });

    let seeds: Vec<u64> = match std::env::var("RAMDB_SCHED_SEED") {
        Ok(raw) => {
            let start = parse_hex_seed(&raw);
            let count = iters_env.unwrap_or(1);
            (0..count as u64).map(|i| start.wrapping_add(i)).collect()
        }
        Err(_) => {
            let count = iters_env.unwrap_or(DEFAULT_SCHED_ITERS);
            (1..=count as u64).collect()
        }
    };

    for seed in seeds {
        let program = generate_sched_program(seed);
        if let Err(initial_fail) = run_sched_program(&program, SchedModelMode::Exact) {
            let (minimized, min_fail) =
                shrink_sched_program(&program, initial_fail.clone(), SchedModelMode::Exact);
            let mut report = format!(
                "sched fuzzer failure: seed={:#018x} initial_op_index={} initial_lsn={} sig={}\n  initial op: {}\n  initial msg: {}\nminimized to {} ops (op_index={} lsn={} sig={}):\n  config: {:?}\n",
                initial_fail.seed,
                initial_fail.op_index,
                initial_fail.lsn,
                initial_fail.signature,
                initial_fail.op_desc,
                initial_fail.message,
                minimized.ops.len(),
                min_fail.op_index,
                min_fail.lsn,
                min_fail.signature,
                minimized.swarm
            );
            for (i, op) in minimized.ops.iter().enumerate() {
                report.push_str(&format!("  [{i}] {op:?}\n"));
            }
            report.push_str(&format!(
                "  minimized msg: {}\nrepro: RAMDB_SCHED_SEED={:#x} cargo test -p ramdb --lib sched_fuzz::controlled_schedule_concurrent_fuzzer -- --nocapture\n",
                min_fail.message, initial_fail.seed
            ));
            eprintln!("{report}");
            panic!("{report}");
        }
    }
}
