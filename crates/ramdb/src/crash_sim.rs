//! Deterministic power-loss and crash-reordering simulator for `ramdb`.
//!
//! Records every mutating filesystem syscall (`create`, `writev`, `set_len`, `rename`,
//! `remove_file`, `sync_file`, `sync_dir`) from real `Database` workloads under a seeded
//! PRNG, then replays a two-layer POSIX durable/pending storage model across every step
//! in the trace to synthesize realistic power-loss disk images:
//! - dropped unsynced writes and truncates,
//! - torn byte-prefix writes (headers, chunks, commits),
//! - zero-filled size extensions (`i_size` persisted before payload blocks),
//! - out-of-order 512-byte sector persistence within unsynced writes,
//! - dropped or reordered unsynced directory ops (`create`, `rename`, `unlink`).
//!
//! Every crash image is materialized and checked against `Database::verify_recoverable`,
//! `Database::open`, an exact `BTreeMap` state oracle, `oldest_recoverable_lsn` /
//! `open_at_lsn`, strict post-open `Database::verify`, and post-crash writes.
//!
//! Reproduce any failure with `RAMDB_SIM_SEED=<hex>` (e.g. `RAMDB_SIM_SEED=0x1`).

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::Error;
use crate::os::trace::{SimInode, TraceEvent, TraceGuard};
use crate::{Config, Database};

const SECTOR_BYTES: usize = 512;

/// Deterministic SplitMix64 PRNG so any failure reproduces from a single `u64` seed.
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9e37_79b9_7f4a_7c15))
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub(crate) fn gen_range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            0
        } else {
            (self.next_u64() as usize) % upper
        }
    }

    pub(crate) fn gen_bool(&mut self) -> bool {
        (self.next_u64() & 1) == 1
    }
}

/// Tag-aware key-value state snapshot (`key -> (tag, value)`).
pub(crate) type TaggedState = BTreeMap<Vec<u8>, (u8, Vec<u8>)>;
/// Plain key-value state snapshot (`key -> value`, ignoring record tags).
pub(crate) type UntaggedState = BTreeMap<Vec<u8>, Vec<u8>>;

/// Versioned `BTreeMap` state oracle keyed by exclusive committed LSN, plus an
/// uncommitted pending buffer mirroring `Database` read-your-own-writes state.
#[derive(Clone, Debug)]
pub(crate) struct VersionedOracle {
    committed_lsn: u64,
    pending: TaggedState,
    versions: BTreeMap<u64, TaggedState>,
}

impl VersionedOracle {
    pub(crate) fn new() -> Self {
        let mut versions = BTreeMap::new();
        versions.insert(0, BTreeMap::new());
        Self {
            committed_lsn: 0,
            pending: BTreeMap::new(),
            versions,
        }
    }

    pub(crate) fn put(&mut self, key: Vec<u8>, val: Vec<u8>) {
        self.put_tagged(key, 0, val);
    }

    pub(crate) fn put_tagged(&mut self, key: Vec<u8>, tag: u8, val: Vec<u8>) {
        self.pending.insert(key, (tag, val));
    }

    pub(crate) fn remove(&mut self, key: &[u8]) {
        self.pending.remove(key);
    }

    pub(crate) fn commit(&mut self) -> u64 {
        self.committed_lsn += 1;
        self.versions
            .insert(self.committed_lsn, self.pending.clone());
        self.committed_lsn
    }

    pub(crate) fn discard_pending(&mut self) {
        self.pending = self.versions[&self.committed_lsn].clone();
    }

    pub(crate) fn truncate_to(&mut self, target_lsn: u64) {
        self.committed_lsn = target_lsn;
        self.versions.retain(|&lsn, _| lsn <= target_lsn);
        self.pending = self.versions[&target_lsn].clone();
    }

    pub(crate) fn committed_lsn(&self) -> u64 {
        self.committed_lsn
    }

    pub(crate) fn next_lsn(&self) -> u64 {
        self.committed_lsn + 1
    }

    pub(crate) fn pending_state(&self) -> &TaggedState {
        &self.pending
    }

    pub(crate) fn committed_state(&self) -> &TaggedState {
        &self.versions[&self.committed_lsn]
    }

    pub(crate) fn state_at(&self, lsn: u64) -> Option<&TaggedState> {
        self.versions.get(&lsn)
    }

    pub(crate) fn pending_untagged(&self) -> UntaggedState {
        self.pending
            .iter()
            .map(|(k, (_, v))| (k.clone(), v.clone()))
            .collect()
    }
}

#[derive(Clone, Debug)]
enum PendingFileOp {
    Write { offset: u64, bytes: Vec<u8> },
    Truncate { new_len: u64 },
}

#[derive(Clone, Debug, Default)]
struct SimFileState {
    durable: Vec<u8>,
    pending: Vec<PendingFileOp>,
}

#[derive(Clone, Debug)]
enum PendingDirOp {
    Create { name: String, file: SimInode },
    Rename { from: String, to: String },
    Unlink { name: String },
}

#[derive(Clone, Debug, Default)]
struct SimFs {
    durable_dir: BTreeMap<String, SimInode>,
    pending_dir: Vec<PendingDirOp>,
    inodes: BTreeMap<SimInode, SimFileState>,
}

fn apply_file_op(buf: &mut Vec<u8>, op: &PendingFileOp) {
    match op {
        PendingFileOp::Write { offset, bytes } => {
            let off = *offset as usize;
            let end = off + bytes.len();
            if buf.len() < end {
                buf.resize(end, 0);
            }
            buf[off..end].copy_from_slice(bytes);
        }
        PendingFileOp::Truncate { new_len } => {
            buf.resize(*new_len as usize, 0);
        }
    }
}

fn apply_dir_op(dir: &mut BTreeMap<String, SimInode>, op: &PendingDirOp) {
    match op {
        PendingDirOp::Create { name, file } => {
            dir.insert(name.clone(), *file);
        }
        PendingDirOp::Rename { from, to } => {
            if let Some(ino) = dir.remove(from) {
                dir.insert(to.clone(), ino);
            }
        }
        PendingDirOp::Unlink { name } => {
            dir.remove(name);
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum FileCrashMode {
    DropPending,
    FlushAll,
    TornPrefix,
    ZeroExtend,
    OutOfOrderSectors,
}

#[derive(Clone, Copy, Debug)]
enum DirCrashMode {
    DropPending,
    FlushAll,
    RandomPrefix,
    ReorderedSubset,
}

impl SimFs {
    fn apply(&mut self, event: &TraceEvent) {
        match event {
            TraceEvent::Create { file, name } => {
                self.inodes.entry(*file).or_default();
                self.pending_dir.push(PendingDirOp::Create {
                    name: name.clone(),
                    file: *file,
                });
            }
            TraceEvent::Write {
                file,
                offset,
                bytes,
            } => {
                self.inodes
                    .entry(*file)
                    .or_default()
                    .pending
                    .push(PendingFileOp::Write {
                        offset: *offset,
                        bytes: bytes.clone(),
                    });
            }
            TraceEvent::Truncate { file, new_len } => {
                self.inodes
                    .entry(*file)
                    .or_default()
                    .pending
                    .push(PendingFileOp::Truncate { new_len: *new_len });
            }
            TraceEvent::SyncFile { file } => {
                if let Some(st) = self.inodes.get_mut(file) {
                    for op in st.pending.drain(..) {
                        apply_file_op(&mut st.durable, &op);
                    }
                }
            }
            TraceEvent::Rename { from, to } => {
                self.pending_dir.push(PendingDirOp::Rename {
                    from: from.clone(),
                    to: to.clone(),
                });
            }
            TraceEvent::Unlink { name } => {
                self.pending_dir
                    .push(PendingDirOp::Unlink { name: name.clone() });
            }
            TraceEvent::SyncDir => {
                for op in self.pending_dir.drain(..) {
                    apply_dir_op(&mut self.durable_dir, &op);
                }
            }
            TraceEvent::Bounds { .. } => {}
        }
    }

    fn has_pending_file_ops(&self) -> bool {
        self.inodes.values().any(|st| !st.pending.is_empty())
    }

    fn synthesize_dir(&self, mode: DirCrashMode, rng: &mut Rng) -> BTreeMap<String, SimInode> {
        let mut dir = self.durable_dir.clone();
        match mode {
            DirCrashMode::DropPending => {}
            DirCrashMode::FlushAll => {
                for op in &self.pending_dir {
                    apply_dir_op(&mut dir, op);
                }
            }
            DirCrashMode::RandomPrefix => {
                let take = rng.gen_range(self.pending_dir.len() + 1);
                for op in &self.pending_dir[..take] {
                    apply_dir_op(&mut dir, op);
                }
            }
            DirCrashMode::ReorderedSubset => {
                // Model independent unsynced directory mutations persisting out of order
                // (e.g. a later unlink landing while an earlier unlink does not).
                // Keep per-name causal order for ops touching the same name.
                let mut touched_skipped: HashSet<&str> = HashSet::new();
                for op in &self.pending_dir {
                    let names: Vec<&str> = match op {
                        PendingDirOp::Create { name, .. } | PendingDirOp::Unlink { name } => {
                            vec![name.as_str()]
                        }
                        PendingDirOp::Rename { from, to } => vec![from.as_str(), to.as_str()],
                    };
                    let depends_on_skipped = names.iter().any(|n| touched_skipped.contains(n));
                    if !depends_on_skipped && rng.gen_bool() {
                        apply_dir_op(&mut dir, op);
                    } else {
                        for n in names {
                            touched_skipped.insert(n);
                        }
                    }
                }
            }
        }
        dir
    }

    fn synthesize_file(&self, ino: SimInode, mode: FileCrashMode, rng: &mut Rng) -> Vec<u8> {
        let Some(st) = self.inodes.get(&ino) else {
            return Vec::new();
        };
        let mut buf = st.durable.clone();
        if st.pending.is_empty() {
            return buf;
        }
        match mode {
            FileCrashMode::DropPending => {}
            FileCrashMode::FlushAll => {
                for op in &st.pending {
                    apply_file_op(&mut buf, op);
                }
            }
            FileCrashMode::TornPrefix => {
                let stop = rng.gen_range(st.pending.len());
                for op in &st.pending[..stop] {
                    apply_file_op(&mut buf, op);
                }
                match &st.pending[stop] {
                    PendingFileOp::Write { offset, bytes } if !bytes.is_empty() => {
                        let cut = rng.gen_range(bytes.len() + 1);
                        apply_file_op(
                            &mut buf,
                            &PendingFileOp::Write {
                                offset: *offset,
                                bytes: bytes[..cut].to_vec(),
                            },
                        );
                    }
                    op => {
                        if rng.gen_bool() {
                            apply_file_op(&mut buf, op);
                        }
                    }
                }
            }
            FileCrashMode::ZeroExtend => {
                let stop = rng.gen_range(st.pending.len());
                for op in &st.pending[..stop] {
                    apply_file_op(&mut buf, op);
                }
                if let PendingFileOp::Write { offset, bytes } = &st.pending[stop] {
                    let end = (*offset as usize) + bytes.len();
                    if buf.len() < end {
                        buf.resize(end, 0);
                    }
                }
            }
            FileCrashMode::OutOfOrderSectors => {
                // Find the last pending Truncate (if any) and sector-reorder across the
                // entire subsequent span of pending Writes (so multi-writev write-ahead
                // epochs can land a later Commit sector while an early chunk stays zeroed).
                let last_trunc = st
                    .pending
                    .iter()
                    .rposition(|op| matches!(op, PendingFileOp::Truncate { .. }));
                let write_start_idx = match last_trunc {
                    Some(idx) => {
                        for op in &st.pending[..=idx] {
                            apply_file_op(&mut buf, op);
                        }
                        idx + 1
                    }
                    None => 0,
                };
                if write_start_idx < st.pending.len() {
                    let mut target = buf.clone();
                    let mut min_off = usize::MAX;
                    let mut max_end = 0usize;
                    for op in &st.pending[write_start_idx..] {
                        if let PendingFileOp::Write { offset, bytes } = op
                            && !bytes.is_empty()
                        {
                            let s = *offset as usize;
                            let e = s + bytes.len();
                            min_off = min_off.min(s);
                            max_end = max_end.max(e);
                        }
                        apply_file_op(&mut target, op);
                    }
                    if min_off < max_end {
                        if buf.len() < max_end {
                            buf.resize(max_end, 0);
                        }
                        let first_sec = min_off / SECTOR_BYTES;
                        let last_sec = (max_end - 1) / SECTOR_BYTES;
                        for sec in first_sec..=last_sec {
                            if rng.gen_bool() {
                                let s_start = (sec * SECTOR_BYTES).max(min_off);
                                let s_end = ((sec + 1) * SECTOR_BYTES).min(max_end);
                                buf[s_start..s_end].copy_from_slice(&target[s_start..s_end]);
                            }
                        }
                    }
                }
            }
        }
        buf
    }

    fn materialize(
        &self,
        dir_mode: DirCrashMode,
        file_mode: FileCrashMode,
        rng: &mut Rng,
    ) -> BTreeMap<String, Vec<u8>> {
        let dir = self.synthesize_dir(dir_mode, rng);
        let mut out = BTreeMap::new();
        for (name, ino) in dir {
            out.insert(name, self.synthesize_file(ino, file_mode, rng));
        }
        out
    }
}

pub(crate) fn fresh_sim_dir(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("ramdb-crash-sim-{tag}-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn sim_cfg(write_ahead: usize, wal_threshold: u64, min_retained: Option<u64>) -> Config {
    Config {
        initial_buckets: 256,
        lock_shards: 16,
        write_heads: 4,
        wal_write_ahead_bytes: write_ahead,
        wal_file_threshold: wal_threshold,
        min_retained_lsn: min_retained,
        recovery_threads: 2,
        full_fsync: false,
        ..Config::default()
    }
}

fn record_workload(seed: u64) -> (Vec<TraceEvent>, Config) {
    let mut rng = Rng::new(seed ^ 0x51A7_C0DE_0001);
    let write_ahead = if (seed & 1) == 0 { 0 } else { 192 };
    let wal_threshold = if (seed & 2) == 0 { 384 } else { 768 };
    let work_dir = fresh_sim_dir("work");
    let base_cfg = sim_cfg(write_ahead, wal_threshold, Some(0));

    let guard = TraceGuard::start(&work_dir);

    let mut oracle = VersionedOracle::new();
    guard.record_bounds(0, 0, Some((0, oracle.pending_untagged())), None, "init");

    let mut db = Some(Database::open(&work_dir, base_cfg.clone()).unwrap());

    // Helper closure to commit one batch of random puts/removes (sometimes empty, sometimes multi-sector).
    let do_commit = |db: &mut Database,
                     rng: &mut Rng,
                     oracle: &mut VersionedOracle,
                     take_snapshot: bool,
                     label: &'static str| {
        let epoch = db.begin_epoch();
        let n_ops = match rng.gen_range(5) {
            0 => 0, // Exercise empty commit frames too.
            1 => 3,
            2 => 8,
            _ => 14,
        };
        let target_lsn = oracle.next_lsn();
        for _ in 0..n_ops {
            let k_idx = rng.gen_range(24);
            let key = format!("k{k_idx:02}").into_bytes();
            if rng.gen_range(4) == 0 {
                epoch.remove(&key).unwrap();
                oracle.remove(&key);
            } else {
                // Mix small values and multi-sector (~700B) values so sector-reordering hits real frames.
                let vlen = if rng.gen_range(4) == 0 {
                    700 + rng.gen_range(200)
                } else {
                    16 + rng.gen_range(80)
                };
                let fill = (rng.next_u64() as u8) | 1;
                let mut val = vec![fill; vlen];
                val[0..8].copy_from_slice(&target_lsn.to_le_bytes());
                epoch.put(&key, &val).unwrap();
                oracle.put(key, val);
            }
        }

        guard.record_bounds(
            oracle.committed_lsn(),
            target_lsn,
            Some((target_lsn, oracle.pending_untagged())),
            None,
            label,
        );

        if take_snapshot {
            let (lsn, snap) = epoch.sync_and_snapshot().unwrap();
            assert_eq!(lsn, target_lsn);
            guard.record_bounds(target_lsn, target_lsn, None, None, "ack_snap_sync");
            snap.wait().unwrap();
        } else {
            let lsn = epoch.sync().unwrap();
            assert_eq!(lsn, target_lsn);
            guard.record_bounds(target_lsn, target_lsn, None, None, "ack_sync");
        }

        assert_eq!(oracle.commit(), target_lsn);
    };

    // Phase 1: 6 epochs with min_retained_lsn = Some(0), snapshot at LSN 3.
    for i in 1..=6 {
        do_commit(
            db.as_mut().unwrap(),
            &mut rng,
            &mut oracle,
            i == 3,
            if i == 3 { "snap_1" } else { "commit_p1" },
        );
    }

    // Phase 2: open_truncate mid-history (LSN 4), then commit new branched epochs (5', 6', 7', 8')
    // and clear min_retained_lsn to trigger two-phase snapshot + WAL cleanup on snapshot at 7'.
    drop(db.take());
    let trunc_target = 4u64;
    guard.record_bounds(
        trunc_target,
        oracle.committed_lsn(),
        None,
        None,
        "begin_truncate_mid",
    );
    db = Some(Database::open_truncate(&work_dir, trunc_target, base_cfg.clone()).unwrap());
    oracle.truncate_to(trunc_target);
    guard.record_bounds(
        trunc_target,
        trunc_target,
        None,
        Some(trunc_target),
        "finish_truncate_mid",
    );

    db.as_mut().unwrap().set_min_retained_lsn(None);
    for i in 0..4 {
        do_commit(
            db.as_mut().unwrap(),
            &mut rng,
            &mut oracle,
            i == 2,
            if i == 2 {
                "snap_2_cleanup"
            } else {
                "commit_p2"
            },
        );
    }

    // Phase 3: clean reopen + one more snapshot + commit so cleanup deletes snap_2 and WALs.
    drop(db.take());
    let no_floor_cfg = sim_cfg(write_ahead, wal_threshold, None);
    db = Some(Database::open(&work_dir, no_floor_cfg.clone()).unwrap());
    assert_eq!(
        db.as_ref().unwrap().stats().current_lsn,
        oracle.committed_lsn()
    );

    for i in 0..3 {
        do_commit(
            db.as_mut().unwrap(),
            &mut rng,
            &mut oracle,
            i == 1,
            if i == 1 {
                "snap_3_cleanup"
            } else {
                "commit_p3"
            },
        );
    }

    drop(db.take());
    let events = guard.finish();
    let _ = fs::remove_dir_all(&work_dir);
    (events, no_floor_cfg)
}

fn record_truncate_zero_workload(seed: u64) -> (Vec<TraceEvent>, Config) {
    let mut rng = Rng::new(seed ^ 0x7000_0000_0001);
    let work_dir = fresh_sim_dir("trunc0");
    let cfg = sim_cfg(128, 384, Some(0));

    let guard = TraceGuard::start(&work_dir);
    let mut oracle = VersionedOracle::new();
    guard.record_bounds(0, 0, Some((0, oracle.pending_untagged())), None, "init");

    let mut db = Database::open(&work_dir, cfg.clone()).unwrap();
    for lsn in 1u64..=4 {
        let epoch = db.begin_epoch();
        for j in 0..6 {
            let key = format!("z{j:02}").into_bytes();
            let val = vec![(lsn as u8) ^ (j as u8) ^ (rng.next_u64() as u8); 96];
            epoch.put(&key, &val).unwrap();
            oracle.put(key, val);
        }
        guard.record_bounds(
            lsn - 1,
            lsn,
            Some((lsn, oracle.pending_untagged())),
            None,
            "commit_z",
        );
        if lsn == 2 {
            let (got, snap) = epoch.sync_and_snapshot().unwrap();
            assert_eq!(got, lsn);
            guard.record_bounds(lsn, lsn, None, None, "ack_z_snap");
            snap.wait().unwrap();
        } else {
            assert_eq!(epoch.sync().unwrap(), lsn);
            guard.record_bounds(lsn, lsn, None, None, "ack_z");
        }
        assert_eq!(oracle.commit(), lsn);
    }
    drop(db);

    // Truncate all the way back to genesis LSN 0 (in-place 0.log truncation + snap/WAL deletes).
    guard.record_bounds(0, 4, None, None, "begin_truncate_0");
    let mut db = Database::open_truncate(&work_dir, 0, cfg.clone()).unwrap();
    oracle.truncate_to(0);
    guard.record_bounds(0, 0, None, Some(0), "finish_truncate_0");

    // Commit LSN 1 on the fresh post-truncate-0 timeline.
    let epoch = db.begin_epoch();
    epoch.put(b"after-zero", b"fresh").unwrap();
    oracle.put(b"after-zero".to_vec(), b"fresh".to_vec());
    guard.record_bounds(
        0,
        1,
        Some((1, oracle.pending_untagged())),
        None,
        "commit_after_zero",
    );
    assert_eq!(epoch.sync().unwrap(), 1);
    guard.record_bounds(1, 1, None, None, "ack_after_zero");
    assert_eq!(oracle.commit(), 1);
    drop(db);

    let events = guard.finish();
    let _ = fs::remove_dir_all(&work_dir);
    (events, cfg)
}

fn check_crash_image(
    crash_dir: &Path,
    files: &BTreeMap<String, Vec<u8>>,
    cfg: &Config,
    valid_lsn: std::ops::RangeInclusive<u64>,
    states: &BTreeMap<u64, BTreeMap<Vec<u8>, Vec<u8>>>,
    deep_check: bool,
    ctx: &str,
) {
    let _ = fs::remove_dir_all(crash_dir);
    fs::create_dir_all(crash_dir).unwrap();
    for (name, data) in files {
        fs::write(crash_dir.join(name), data).unwrap();
    }

    let file_summary: Vec<String> = files
        .iter()
        .map(|(n, d)| format!("{n}:{}B", d.len()))
        .collect();

    // 1. Read-only `verify_recoverable` must NEVER report false corruption on a valid crash image.
    let report = Database::verify_recoverable(crash_dir, cfg).unwrap_or_else(|e| {
        panic!("verify_recoverable failed ({ctx}) files={file_summary:?}: {e:?}")
    });
    assert!(
        valid_lsn.contains(&report.loaded_lsn),
        "verify_recoverable LSN {} outside {valid_lsn:?} ({ctx}) files={file_summary:?}",
        report.loaded_lsn
    );

    // 2. Writable `Database::open` must succeed and match the exact committed state oracle.
    let db = Database::open(crash_dir, cfg.clone())
        .unwrap_or_else(|e| panic!("open failed ({ctx}) files={file_summary:?}: {e:?}"));
    let st = db.stats();
    assert_eq!(
        st.current_lsn, report.loaded_lsn,
        "open LSN {} != verify_recoverable LSN {} ({ctx}) files={file_summary:?}",
        st.current_lsn, report.loaded_lsn
    );
    assert_eq!(
        st.torn_tail_bytes_truncated, report.torn_tail_bytes,
        "open torn_tail_bytes {} != verify_recoverable {} ({ctx}) files={file_summary:?}",
        st.torn_tail_bytes_truncated, report.torn_tail_bytes
    );
    assert_eq!(
        st.torn_tail_reason, report.torn_tail_reason,
        "open torn_tail_reason {:?} != verify_recoverable {:?} ({ctx}) files={file_summary:?}",
        st.torn_tail_reason, report.torn_tail_reason
    );
    assert!(
        st.oldest_recoverable_lsn <= st.current_lsn,
        "oldest_recoverable_lsn {} > current_lsn {} ({ctx})",
        st.oldest_recoverable_lsn,
        st.current_lsn
    );

    let expected = states.get(&st.current_lsn).unwrap_or_else(|| {
        panic!(
            "recovered unknown LSN {} ({ctx}) files={file_summary:?}",
            st.current_lsn
        )
    });
    let mut actual = BTreeMap::new();
    db.for_each(|k, v| {
        actual.insert(k.to_vec(), v.to_vec());
    });
    assert_eq!(
        &actual, expected,
        "recovered state diverged from oracle at LSN {} ({ctx}) files={file_summary:?}",
        st.current_lsn
    );

    let recovered_lsn = st.current_lsn;
    let oldest_lsn = st.oldest_recoverable_lsn;
    drop(db);

    if deep_check {
        // 3. After writable open (which truncated/synced any torn tail), strict `verify()` must pass.
        let strict_lsn = Database::verify(crash_dir).unwrap_or_else(|e| {
            panic!("post-open strict verify failed ({ctx}) files={file_summary:?}: {e:?}")
        });
        assert_eq!(
            strict_lsn, recovered_lsn,
            "strict verify LSN mismatch ({ctx})"
        );

        // 4. Historical boundary check: oldest_recoverable_lsn is readable, oldest - 1 is LsnNotRecoverable.
        if oldest_lsn > 0 {
            assert!(
                matches!(
                    Database::open_at_lsn(crash_dir, oldest_lsn - 1, cfg.clone()),
                    Err(Error::LsnNotRecoverable {
                        requested,
                        oldest,
                        latest: None,
                    }) if requested == oldest_lsn - 1 && oldest == oldest_lsn
                ),
                "expected LsnNotRecoverable for oldest_recoverable_lsn - 1 ({}) ({ctx})",
                oldest_lsn - 1
            );
        }
        let ro = Database::open_at_lsn(crash_dir, oldest_lsn, cfg.clone()).unwrap_or_else(|e| {
            panic!("open_at_lsn({oldest_lsn}) failed ({ctx}) files={file_summary:?}: {e:?}")
        });
        assert_eq!(ro.loaded_lsn(), oldest_lsn);
        let mut ro_state = BTreeMap::new();
        ro.for_each(|k, v| {
            ro_state.insert(k.to_vec(), v.to_vec());
        });
        let expected_old = states.get(&oldest_lsn).unwrap_or_else(|| {
            panic!("oldest_recoverable_lsn={oldest_lsn} missing from state oracle ({ctx})")
        });
        assert_eq!(
            &ro_state, expected_old,
            "historical state diverged at oldest_recoverable_lsn={oldest_lsn} ({ctx})"
        );
        drop(ro);

        // 5. Post-crash writeability: reopen, commit one more epoch, and verify durability.
        let mut db = Database::open(crash_dir, cfg.clone()).unwrap();
        let epoch = db.begin_epoch();
        epoch.put(b"__post_crash_probe", b"alive").unwrap();
        assert_eq!(epoch.sync().unwrap(), recovered_lsn + 1);
        drop(db);
        let db2 = Database::open(crash_dir, cfg.clone()).unwrap();
        assert_eq!(db2.stats().current_lsn, recovered_lsn + 1);
        assert_eq!(
            db2.get(b"__post_crash_probe").as_deref(),
            Some(b"alive".as_slice())
        );
    }
}

fn replay_and_verify_trace(
    seed: u64,
    workload_name: &str,
    events: &[TraceEvent],
    cfg: &Config,
    require_non_empty_after_init: bool,
) -> usize {
    // Serialize against fault-injecting unit tests (`os::fault::FaultGuard`) while
    // replaying `Database::open` / `verify_recoverable` on materialized crash images.
    let _io_lock = crate::os::fault::io_test_lock();
    let mut sim = SimFs::default();
    let mut rng = Rng::new(seed ^ 0xC4A5_4100_0001);
    let mut min_valid_lsn = 0u64;
    let mut max_valid_lsn = 0u64;
    let mut label = "start";
    let mut states: BTreeMap<u64, BTreeMap<Vec<u8>, Vec<u8>>> = BTreeMap::new();
    let crash_dir = fresh_sim_dir(workload_name);
    let mut images_checked = 0usize;
    let mut saw_initial_sync = false;

    for (step, ev) in events.iter().enumerate() {
        match ev {
            TraceEvent::Bounds {
                min_valid_lsn: min_l,
                max_valid_lsn: max_l,
                set_state,
                trim_above,
                label: l,
            } => {
                min_valid_lsn = *min_l;
                max_valid_lsn = *max_l;
                label = *l;
                if let Some((lsn, st)) = set_state {
                    states.insert(*lsn, st.clone());
                }
                if let Some(t) = trim_above {
                    states.retain(|&lsn, _| lsn <= *t);
                }
                continue;
            }
            _ => {
                sim.apply(ev);
                // Opening also syncs the empty directory before creating the WAL.
                if matches!(ev, TraceEvent::SyncDir) && sim.durable_dir.contains_key("0.log") {
                    saw_initial_sync = true;
                }
            }
        }

        // Build deterministic crash images at this exact syscall boundary.
        let mut variants: Vec<(&'static str, DirCrashMode, FileCrashMode)> = vec![
            (
                "durable_only",
                DirCrashMode::DropPending,
                FileCrashMode::DropPending,
            ),
            ("flush_all", DirCrashMode::FlushAll, FileCrashMode::FlushAll),
        ];
        if !sim.pending_dir.is_empty() {
            variants.push((
                "reordered_dir",
                DirCrashMode::ReorderedSubset,
                FileCrashMode::DropPending,
            ));
            variants.push((
                "prefix_dir_flush_files",
                DirCrashMode::RandomPrefix,
                FileCrashMode::FlushAll,
            ));
        }
        if sim.has_pending_file_ops() {
            variants.push((
                "torn_prefix",
                DirCrashMode::FlushAll,
                FileCrashMode::TornPrefix,
            ));
            variants.push((
                "zero_extend",
                DirCrashMode::FlushAll,
                FileCrashMode::ZeroExtend,
            ));
            variants.push((
                "ooo_sectors",
                DirCrashMode::ReorderedSubset,
                FileCrashMode::OutOfOrderSectors,
            ));
        }

        for (v_idx, &(vname, dmode, fmode)) in variants.iter().enumerate() {
            let files = sim.materialize(dmode, fmode, &mut rng);
            if require_non_empty_after_init && saw_initial_sync {
                assert!(
                    files
                        .keys()
                        .any(|n| n.ends_with(".log") || n.ends_with(".snap")),
                    "crash image became empty after initial sync (seed={seed:#x} {workload_name} step={step} {label} {vname})"
                );
            }
            let deep = (step + v_idx) % 7 == 0;
            let ctx = format!(
                "seed={seed:#x} workload={workload_name} step={step}/{len} label={label} variant={vname}",
                len = events.len()
            );
            check_crash_image(
                &crash_dir,
                &files,
                cfg,
                min_valid_lsn..=max_valid_lsn,
                &states,
                deep,
                &ctx,
            );
            images_checked += 1;
        }
    }

    assert!(!require_non_empty_after_init || saw_initial_sync);
    let _ = fs::remove_dir_all(&crash_dir);
    images_checked
}

#[test]
fn power_loss_crash_simulator_verifies_durability_and_recovery() {
    let seeds: Vec<u64> = match std::env::var("RAMDB_SIM_SEED") {
        Ok(raw) => {
            let trimmed = raw.trim();
            let parsed = if let Some(hex) = trimmed.strip_prefix("0x") {
                u64::from_str_radix(hex, 16).expect("invalid hex RAMDB_SIM_SEED")
            } else {
                trimmed.parse::<u64>().expect("invalid u64 RAMDB_SIM_SEED")
            };
            vec![parsed]
        }
        Err(_) => vec![0x1, 0x2, 0x3, 0x4],
    };

    let mut total_images = 0usize;
    for &seed in &seeds {
        let (events, cfg) = record_workload(seed);
        assert!(
            events.len() >= 40,
            "expected rich recorded syscall trace, got {}",
            events.len()
        );
        total_images += replay_and_verify_trace(seed, "mixed", &events, &cfg, false);

        if (seed & 1) == 1 {
            let (z_events, z_cfg) = record_truncate_zero_workload(seed);
            total_images += replay_and_verify_trace(seed, "trunc0", &z_events, &z_cfg, true);
        }
    }
    assert!(
        total_images >= 200,
        "expected >= 200 simulated power-loss crash images, ran {total_images}"
    );
}

#[test]
fn power_loss_simulator_catches_unsynced_rename_and_reordered_unlinks() {
    // Self-check that the simulator model actually produces the two classic POSIX power-loss
    // anomalies when sync barriers are missing:
    // 1. Rename of a file whose data was never `sync_file`'d produces an empty/zero target file.
    let mut sim = SimFs::default();
    sim.apply(&TraceEvent::Create {
        file: 1,
        name: "__1.snap.tmp".into(),
    });
    sim.apply(&TraceEvent::Write {
        file: 1,
        offset: 0,
        bytes: vec![0xAB; 1024],
    });
    // Buggy code omits `SyncFile { file: 1 }` before `Rename`!
    sim.apply(&TraceEvent::Rename {
        from: "__1.snap.tmp".into(),
        to: "1.snap".into(),
    });
    let mut rng = Rng::new(42);
    let img = sim.materialize(DirCrashMode::FlushAll, FileCrashMode::DropPending, &mut rng);
    assert_eq!(img.get("1.snap").map(Vec::len), Some(0));

    // 2. Two unlinks without `SyncDir` between them can persist the second without the first.
    let mut sim2 = SimFs::default();
    sim2.apply(&TraceEvent::Create {
        file: 1,
        name: "1.snap".into(),
    });
    sim2.apply(&TraceEvent::Create {
        file: 2,
        name: "0.log".into(),
    });
    sim2.apply(&TraceEvent::SyncDir);
    sim2.apply(&TraceEvent::Unlink {
        name: "1.snap".into(),
    });
    // Buggy code omits `SyncDir` before unlinking `0.log`!
    sim2.apply(&TraceEvent::Unlink {
        name: "0.log".into(),
    });
    let mut saw_reordered = false;
    for attempt in 0..32u64 {
        let mut r = Rng::new(attempt);
        let img = sim2.materialize(
            DirCrashMode::ReorderedSubset,
            FileCrashMode::DropPending,
            &mut r,
        );
        if img.contains_key("1.snap") && !img.contains_key("0.log") {
            saw_reordered = true;
            break;
        }
    }
    assert!(
        saw_reordered,
        "simulator must generate reordered unlinks when SyncDir is missing"
    );
}

#[derive(Clone, Copy, Debug)]
enum ReopenPowerLossScenario {
    /// Process killed after the final commit's `writev` but before its `sync_file`;
    /// writable `Database::open` accepts the commit at clean EOF and must sync it before
    /// starting a new WAL file.
    CleanEofUnsyncedCommit,
    /// Same pre-kill unsynced commit, reopened via `Database::open_truncate(ops_before)` so
    /// `discard_from` Phase 4 keeps the WAL without truncating (`needs_truncate == false`)
    /// and must still sync it before starting a new WAL file.
    OpenTruncateUnsyncedCommit,
    /// A torn garbage tail was flushed to disk before the crash; writable `Database::open`
    /// truncates it (`truncate_and_sync_tail`) and must sync the truncation before starting
    /// a new WAL file (otherwise power loss revives the garbage tail in a non-final WAL).
    DurableTornTailTruncatedOnOpen,
}

fn run_kill_reopen_power_loss(
    seed: u64,
    cfg: Config,
    ops_before: u64,
    scenario: ReopenPowerLossScenario,
) {
    let work_dir = fresh_sim_dir("killreopen");
    let mut oracle = VersionedOracle::new();
    let guard = TraceGuard::start(&work_dir);
    {
        let mut db = Database::open(&work_dir, cfg.clone()).unwrap();
        for lsn in 0..ops_before {
            let key = format!("k{lsn}").into_bytes();
            let val = vec![((lsn as u8) ^ (seed as u8)) | 1; 40];
            let ep = db.begin_epoch();
            ep.put(&key, &val).unwrap();
            oracle.put(key, val);
            assert_eq!(ep.sync().unwrap(), lsn + 1);
            assert_eq!(oracle.commit(), lsn + 1);
        }
    }
    if matches!(
        scenario,
        ReopenPowerLossScenario::DurableTornTailTruncatedOnOpen
    ) {
        // Torn garbage tail that writeback already flushed before the crash.
        let wal = work_dir.join("0.log");
        let f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&wal)
            .unwrap();
        crate::os::trace_file_opened(&wal, &f);
        use std::io::Seek;
        let mut fr = &f;
        fr.seek(std::io::SeekFrom::End(0)).unwrap();
        crate::os::write_all_vectored(&f, &[&[0xEE; 37]]).unwrap();
        crate::os::sync_file(&f, false).unwrap();
    }
    guard.record_bounds(0, 0, None, None, "kill_point");
    let acked = {
        let mut db = match scenario {
            ReopenPowerLossScenario::OpenTruncateUnsyncedCommit => {
                Database::open_truncate(&work_dir, ops_before, cfg.clone()).unwrap()
            }
            ReopenPowerLossScenario::CleanEofUnsyncedCommit
            | ReopenPowerLossScenario::DurableTornTailTruncatedOnOpen => {
                Database::open(&work_dir, cfg.clone()).unwrap()
            }
        };
        assert_eq!(db.stats().current_lsn, ops_before);
        let ep = db.begin_epoch();
        ep.put(b"after_reopen", b"acked").unwrap();
        oracle.put(b"after_reopen".to_vec(), b"acked".to_vec());
        let lsn = ep.sync().unwrap();
        assert_eq!(oracle.commit(), lsn);
        lsn
    };
    let events = guard.finish();
    let _ = fs::remove_dir_all(&work_dir);

    // Drop the last `SyncFile` before the kill point for the unsynced-commit scenarios: the
    // final pre-kill commit reached the kernel page cache but never its `fdatasync` (SIGKILL
    // in between).
    let kill_idx = events
        .iter()
        .position(|e| {
            matches!(
                e,
                TraceEvent::Bounds {
                    label: "kill_point",
                    ..
                }
            )
        })
        .unwrap();
    let drop_idx = match scenario {
        ReopenPowerLossScenario::DurableTornTailTruncatedOnOpen => usize::MAX,
        ReopenPowerLossScenario::CleanEofUnsyncedCommit
        | ReopenPowerLossScenario::OpenTruncateUnsyncedCommit => events[..kill_idx]
            .iter()
            .rposition(|e| matches!(e, TraceEvent::SyncFile { .. }))
            .unwrap(),
    };

    let mut sim = SimFs::default();
    for (i, ev) in events.iter().enumerate() {
        if i != drop_idx {
            sim.apply(ev);
        }
    }

    let mut states: BTreeMap<u64, UntaggedState> = BTreeMap::new();
    for lsn in 0..=acked {
        if let Some(st) = oracle.state_at(lsn) {
            states.insert(
                lsn,
                st.iter()
                    .map(|(k, (_, v))| (k.clone(), v.clone()))
                    .collect(),
            );
        }
    }

    let _io_lock = crate::os::fault::io_test_lock();
    let crash_dir = fresh_sim_dir("killreopen-img");
    let mut rng = Rng::new(seed ^ 0x51A9_2026);
    for (vname, dmode, fmode) in [
        (
            "durable_only",
            DirCrashMode::DropPending,
            FileCrashMode::DropPending,
        ),
        (
            "torn_prefix",
            DirCrashMode::FlushAll,
            FileCrashMode::TornPrefix,
        ),
        (
            "ooo_sectors",
            DirCrashMode::ReorderedSubset,
            FileCrashMode::OutOfOrderSectors,
        ),
    ] {
        let files = sim.materialize(dmode, fmode, &mut rng);
        let ctx = format!("scenario={scenario:?} seed={seed:#x} variant={vname}");
        check_crash_image(&crash_dir, &files, &cfg, acked..=acked, &states, true, &ctx);
    }
    let _ = fs::remove_dir_all(&crash_dir);
}

#[test]
fn kill_before_fsync_reopen_ack_then_power_loss_keeps_acked_commits() {
    for seed in [1u64, 2, 3] {
        let cfg = Config {
            wal_write_ahead_bytes: 0,
            wal_file_threshold: 1 << 20,
            ..sim_cfg(0, 1 << 20, None)
        };
        run_kill_reopen_power_loss(
            seed,
            cfg,
            3,
            ReopenPowerLossScenario::CleanEofUnsyncedCommit,
        );
    }
}

#[test]
fn kill_before_fsync_open_truncate_ack_then_power_loss_keeps_acked_commits() {
    for seed in [1u64, 2, 3] {
        let cfg = sim_cfg(0, 1 << 20, None);
        run_kill_reopen_power_loss(
            seed,
            cfg,
            3,
            ReopenPowerLossScenario::OpenTruncateUnsyncedCommit,
        );
    }
}

#[test]
fn durable_torn_tail_truncated_on_open_then_ack_then_power_loss_stays_recoverable() {
    for seed in [1u64, 2, 3] {
        let cfg = sim_cfg(0, 1 << 20, None);
        run_kill_reopen_power_loss(
            seed,
            cfg,
            3,
            ReopenPowerLossScenario::DurableTornTailTruncatedOnOpen,
        );
    }
}

#[test]
fn repeated_interrupted_rollback_power_loss_never_leaves_wal_gap() {
    let work_dir = fresh_sim_dir("repeat-rollback");
    let cfg = Config {
        wal_write_ahead_bytes: 0,
        wal_file_threshold: 128,
        min_retained_lsn: Some(0),
        ..sim_cfg(0, 128, Some(0))
    };

    let mut oracle = VersionedOracle::new();
    let guard = TraceGuard::start(&work_dir);
    {
        let mut db = Database::open(&work_dir, cfg.clone()).unwrap();
        for lsn in 0..4u64 {
            let key = format!("k{lsn}").into_bytes();
            let val = vec![(lsn as u8) + 1; 256];
            db.put(&key, &val).unwrap();
            oracle.put(key, val);
            assert_eq!(db.sync().unwrap(), lsn + 1);
            assert_eq!(oracle.commit(), lsn + 1);
        }
    }
    // Directory now holds 0.log..=4.log (commits 0..4 plus rolled empty 4.log).
    guard.record_bounds(0, 4, None, None, "before_rollback_1");
    crate::recovery::discard_from(&work_dir, 3, None, &cfg).unwrap();
    guard.record_bounds(0, 3, None, None, "between_rollbacks");
    crate::recovery::discard_from(&work_dir, 1, None, &cfg).unwrap();
    let events = guard.finish();
    let _ = fs::remove_dir_all(&work_dir);

    let rb1_start = events
        .iter()
        .position(|e| {
            matches!(
                e,
                TraceEvent::Bounds {
                    label: "before_rollback_1",
                    ..
                }
            )
        })
        .unwrap();
    let between = events
        .iter()
        .position(|e| {
            matches!(
                e,
                TraceEvent::Bounds {
                    label: "between_rollbacks",
                    ..
                }
            )
        })
        .unwrap();

    // Simulate Rollback #1 being killed immediately after `remove_file("3.log")` BEFORE its
    // `sync_dir`, followed by Rollback #2 running and power failing immediately after
    // `remove_file("2.log")` BEFORE Rollback #2's post-unlink `sync_dir`.
    let unlink_3 = events[rb1_start..between]
        .iter()
        .position(|e| matches!(e, TraceEvent::Unlink { name } if name == "3.log"))
        .map(|off| rb1_start + off)
        .expect("rollback 1 must unlink 3.log");
    let sync_after_3 = events[unlink_3 + 1..between]
        .iter()
        .position(|e| matches!(e, TraceEvent::SyncDir))
        .map(|off| unlink_3 + 1 + off)
        .expect("rollback 1 sync_dir after 3.log");
    let unlink_2 = events[between..]
        .iter()
        .position(|e| matches!(e, TraceEvent::Unlink { name } if name == "2.log"))
        .map(|off| between + off)
        .expect("rollback 2 must unlink 2.log");

    let mut sim = SimFs::default();
    for (i, ev) in events[..=unlink_2].iter().enumerate() {
        if i == sync_after_3 {
            // Drop Rollback #1's post-unlink SyncDir to simulate process kill before sync_dir.
            continue;
        }
        sim.apply(ev);
    }

    // Power loss right after Rollback #2's `remove_file("2.log")`: verify every subset of
    // pending dir ops produces a valid, gap-free recoverable directory (including persisting
    // only the later `Unlink("2.log")` without the earlier `Unlink("3.log")` if both were left
    // unsynced in the same pending batch).
    let mut states: BTreeMap<u64, UntaggedState> = BTreeMap::new();
    for lsn in 0..=4u64 {
        if let Some(st) = oracle.state_at(lsn) {
            states.insert(
                lsn,
                st.iter()
                    .map(|(k, (_, v))| (k.clone(), v.clone()))
                    .collect(),
            );
        }
    }

    let _io_lock = crate::os::fault::io_test_lock();
    let crash_dir = fresh_sim_dir("repeat-rollback-img");
    let pending_len = sim.pending_dir.len();
    assert!(
        pending_len <= 16,
        "unexpectedly many pending dir ops: {pending_len}"
    );
    // Exhaustively test persisting every subset of pending dir ops.
    for mask in 0..(1usize << pending_len) {
        let mut dir_map = sim.durable_dir.clone();
        for (bit, op) in sim.pending_dir.iter().enumerate() {
            if (mask >> bit) & 1 == 1 {
                apply_dir_op(&mut dir_map, op);
            }
        }
        let mut files = BTreeMap::new();
        for (name, &ino) in &dir_map {
            let bytes = sim
                .inodes
                .get(&ino)
                .map(|f| f.durable.clone())
                .unwrap_or_default();
            files.insert(name.clone(), bytes);
        }
        let ctx = format!("repeated_interrupted_rollback mask={mask:#b} pending={pending_len}");
        check_crash_image(&crash_dir, &files, &cfg, 1..=4, &states, false, &ctx);
    }
    let _ = fs::remove_dir_all(&crash_dir);
}
