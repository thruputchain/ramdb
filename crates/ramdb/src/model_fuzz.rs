//! Seeded, shrinkable single-threaded model-based operation fuzzer for core `ramdb`.
//!
//! Builds on `crash_sim`'s seeded SplitMix64 `Rng` and `VersionedOracle` (a `BTreeMap`
//! keyed by exclusive LSN) to exercise every single-threaded `Database` operation under
//! swarm-varied `Config` values and size boundaries:
//! - `put`, `put_tagged`, `remove` (direct RYOW and scoped `Epoch` / `Writer`),
//! - empty epochs and repeated same-key writes in one epoch,
//! - `sync`, `sync_and_snapshot`, and dirty `Epoch` drop (poison + isolation + reopen),
//! - `Reader` and `ReadView` pin, clone, arbitrary-order drop, and detached handles across reopen,
//! - `collect_garbage`, `set_min_retained_lsn`, `reopen`, `open_at_lsn`, and `open_truncate`.
//!
//! Environment knobs:
//! - `RAMDB_MODEL_SEED=<hex>`: replay a single seed (with or without `0x` prefix), or set the
//!   starting seed when paired with `RAMDB_MODEL_ITERS`.
//! - `RAMDB_MODEL_ITERS=<n>`: override the number of seeds to run.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::arena::MAX_SEGMENT_RECORD_BYTES;
use crate::crash_sim::{Rng, TaggedState, VersionedOracle, fresh_sim_dir};
use crate::error::Error;
use crate::live::LatestReader;
use crate::recovery;
use crate::siphash::TestHashSeedGuard;
use crate::{Config, Database, ReadView, Reader};

const DEFAULT_ITERS: usize = 24;
const MAX_SHRINK_STEPS: usize = 256;
const MAX_PINNED_VIEWS: usize = 8;
const MAX_DETACHED_HANDLES: usize = 4;
const INLINE_HISTORY_EDGE: usize = 32;
pub(crate) const ABSENT_PROBE_KEY: &[u8] = b"__never_written_probe__";

/// Controls oracle behavior so a negative-control test can prove the harness catches
/// and minimizes a deliberately wrong model update.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ModelMode {
    Exact,
    /// Test-only negative control: flips bit 0 of the recorded tag on `PutTagged` in the model.
    BuggyTagModel,
}

#[derive(Clone, Debug)]
pub(crate) struct SwarmConfig {
    pub(crate) cfg: Config,
    pub(crate) key_space: usize,
    pub(crate) snapshot_cadence: usize,
    pub(crate) large_value_bias: bool,
    pub(crate) op_count: usize,
}

/// Compact deterministic value descriptor so shrunk repros print concisely even for >32 KiB values.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ValSpec {
    pub(crate) len: usize,
    pub(crate) seed_byte: u8,
    pub(crate) seq: u32,
}

impl ValSpec {
    pub(crate) fn materialize(self) -> Vec<u8> {
        if self.len == 0 {
            return Vec::new();
        }
        // Stamp distinct prefix, boundary, midpoint, and suffix bytes so partial copies or
        // off-by-one slices are caught without filling 32 KiB byte-by-byte in debug builds.
        let mut out = vec![self.seed_byte; self.len];
        let seq_bytes = self.seq.to_le_bytes();
        let head = self.len.min(4);
        out[..head].copy_from_slice(&seq_bytes[..head]);
        if self.len > 4 {
            out[self.len - 1] = self.seed_byte ^ seq_bytes[0] ^ 0xA5;
        }
        if self.len > 36 {
            out[32] = self.seed_byte.wrapping_add(17);
            out[33] = self.seed_byte.wrapping_add(31);
        }
        if self.len > MAX_SEGMENT_RECORD_BYTES - 16 {
            let mid = self.len / 2;
            out[mid] = self.seed_byte ^ 0x5A ^ seq_bytes[1];
        }
        out
    }
}

#[derive(Clone, Debug)]
pub(crate) enum WriteOp {
    Put { key: Vec<u8>, val: ValSpec },
    PutTagged { key: Vec<u8>, tag: u8, val: ValSpec },
    Remove { key: Vec<u8> },
}

impl WriteOp {
    pub(crate) fn key(&self) -> &[u8] {
        match self {
            Self::Put { key, .. } | Self::PutTagged { key, .. } | Self::Remove { key } => key,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EpochFinish {
    Sync,
    SyncAndSnapshot,
    Drop { keep_detached: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MinRetainedMode {
    Clear,
    Zero,
    CurrentLsn,
}

#[derive(Clone, Debug)]
enum Op {
    DirectWrite(WriteOp),
    Sync,
    SyncAndSnapshot,
    Epoch {
        writes: Vec<WriteOp>,
        via_writer: bool,
        finish: EpochFinish,
    },
    PinView {
        via_db: bool,
        clone_existing: bool,
    },
    DropView {
        slot: usize,
    },
    CollectGarbage,
    SetMinRetained(MinRetainedMode),
    Reopen {
        keep_detached: bool,
    },
    OpenAtLsn {
        lsn_selector: u64,
    },
    OpenTruncate {
        lsn_selector: u64,
        to_zero: bool,
    },
    CheckAllScans,
}

#[derive(Clone, Debug)]
struct Program {
    seed: u64,
    swarm: SwarmConfig,
    ops: Vec<Op>,
}

/// Structured check error pairing a stable assertion signature (used by the shrinker so
/// minimized candidates preserve the same failing assertion) with a human-readable diagnostic.
#[derive(Clone, Debug)]
pub(crate) struct CheckErr {
    pub(crate) sig: String,
    pub(crate) msg: String,
}

impl CheckErr {
    pub(crate) fn new(sig: impl Into<String>, msg: impl Into<String>) -> Self {
        Self {
            sig: sig.into(),
            msg: msg.into(),
        }
    }
}

#[derive(Clone, Debug)]
struct Failure {
    seed: u64,
    op_index: usize,
    lsn: u64,
    signature: String,
    op_desc: String,
    message: String,
}

pub(crate) struct TempDirGuard(pub(crate) PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub(crate) fn gen_swarm_config(seed: u64, rng: &mut Rng) -> SwarmConfig {
    const INITIAL_BUCKETS_CHOICES: &[usize] = &[0, 1, 8, 16, 64, 256];
    // Weight toward 1 and 2 shards so 64 KiB segments fill, roll over, and clean aggressively.
    const SHARD_CHOICES: &[usize] = &[1, 1, 2, 2, 4, 8, 16, 64];
    const WRITE_HEAD_CHOICES: &[usize] = &[1, 2, 4, 8];
    const WAL_THRESHOLD_CHOICES: &[u64] = &[256, 512, 2048, 8192, 65536];
    const WRITE_AHEAD_CHOICES: &[usize] = &[0, 64, 256, 2048, 16384];
    const MAX_ITEM_CHOICES: &[usize] = &[64, 96, 256, 1024, 8192, 32_800, 65_536, 131_072];
    const RECOVERY_THREAD_CHOICES: &[usize] = &[0, 1, 2, 4];
    const KEY_SPACE_CHOICES: &[usize] = &[4, 12, 32, 80];
    const SNAP_CADENCE_CHOICES: &[usize] = &[1, 3, 6, 12];

    let initial_buckets = INITIAL_BUCKETS_CHOICES[rng.gen_range(INITIAL_BUCKETS_CHOICES.len())];
    let lock_shards = SHARD_CHOICES[rng.gen_range(SHARD_CHOICES.len())];
    let write_heads = WRITE_HEAD_CHOICES[rng.gen_range(WRITE_HEAD_CHOICES.len())];
    let wal_file_threshold = WAL_THRESHOLD_CHOICES[rng.gen_range(WAL_THRESHOLD_CHOICES.len())];
    let wal_write_ahead_bytes = WRITE_AHEAD_CHOICES[rng.gen_range(WRITE_AHEAD_CHOICES.len())];
    let collect_sync_stats = rng.gen_bool();
    // Exercise `full_fsync: true` on a subset of seeds while keeping default runs fast on macOS.
    let full_fsync = (seed & 0xF) == 0xF;
    // From seed bits, not `rng`, so existing seeds keep their draw sequence.
    const WRITEBACK_CHOICES: [usize; 4] = [0, 1, 4096, 1024 * 1024];
    let wal_writeback_bytes = WRITEBACK_CHOICES[((seed >> 4) & 3) as usize];
    let max_item_bytes = MAX_ITEM_CHOICES[rng.gen_range(MAX_ITEM_CHOICES.len())];
    let min_retained_lsn = if rng.gen_bool() { Some(0) } else { None };
    let recovery_threads = RECOVERY_THREAD_CHOICES[rng.gen_range(RECOVERY_THREAD_CHOICES.len())];

    let key_space = KEY_SPACE_CHOICES[rng.gen_range(KEY_SPACE_CHOICES.len())];
    let snapshot_cadence = SNAP_CADENCE_CHOICES[rng.gen_range(SNAP_CADENCE_CHOICES.len())];
    let large_value_bias = max_item_bytes >= 40_000 && rng.gen_bool();
    let op_count = if full_fsync {
        20 + rng.gen_range(12)
    } else {
        45 + rng.gen_range(45)
    };

    SwarmConfig {
        cfg: Config {
            initial_buckets,
            lock_shards,
            write_heads,
            wal_file_threshold,
            wal_write_ahead_bytes,
            wal_writeback_bytes,
            collect_sync_stats,
            full_fsync,
            max_item_bytes,
            min_retained_lsn,
            recovery_threads,
        },
        key_space,
        snapshot_cadence,
        large_value_bias,
        op_count,
    }
}

pub(crate) fn gen_key(rng: &mut Rng, key_space: usize) -> Vec<u8> {
    let idx = rng.gen_range(key_space);
    match rng.gen_range(4) {
        0 => format!("k{idx}").into_bytes(),
        1 => format!("key-{idx:04}").into_bytes(),
        _ => format!("k{idx:02}").into_bytes(),
    }
}

pub(crate) fn gen_val_len(rng: &mut Rng, key_len: usize, swarm: &SwarmConfig) -> usize {
    let max_fit = swarm.cfg.max_item_bytes.saturating_sub(24 + key_len);

    // Occasionally generate an oversized value to verify `Error::TooBig` leaves state untouched.
    if rng.gen_range(24) == 0 {
        return max_fit.saturating_add(1 + rng.gen_range(32));
    }

    // Target internal size constants without making them configurable:
    // - 32/33B inline old-value boundary (`INLINE_OLD_VAL_BYTES`)
    // - 32 KiB aligned segment record boundary (`MAX_SEGMENT_RECORD_BYTES` = 32768; header = 12B)
    // - 8-16 KiB chunks to roll 64 KiB `SEGMENT_BYTES` quickly and trigger segment cleaning.
    let raw = if swarm.large_value_bias && rng.gen_range(3) == 0 {
        let seg_live_edge = MAX_SEGMENT_RECORD_BYTES.saturating_sub(12 + key_len);
        let seg_old_edge = MAX_SEGMENT_RECORD_BYTES.saturating_sub(12);
        match rng.gen_range(10) {
            0 => seg_live_edge.saturating_sub(4),
            1 => seg_live_edge,
            2 => seg_live_edge + 1,
            3 => seg_live_edge + 4,
            4 => seg_old_edge,
            5 => seg_old_edge + 1,
            6 => MAX_SEGMENT_RECORD_BYTES,
            7 => MAX_SEGMENT_RECORD_BYTES + 128,
            8 => 16 * 1024,
            _ => 8 * 1024 + rng.gen_range(4096),
        }
    } else {
        match rng.gen_range(14) {
            0 => 0,
            1 => 1,
            2 => INLINE_HISTORY_EDGE - 1,
            3 => INLINE_HISTORY_EDGE,
            4 => INLINE_HISTORY_EDGE + 1,
            5 => INLINE_HISTORY_EDGE + 2,
            6 => 16,
            7 => 64,
            8 => 256 + rng.gen_range(512),
            9 => 4096,
            10 => 12 * 1024,
            11 => MAX_SEGMENT_RECORD_BYTES.saturating_sub(12 + key_len),
            12 => MAX_SEGMENT_RECORD_BYTES.saturating_sub(12 + key_len) + 1,
            _ => rng.gen_range(96),
        }
    };

    if max_fit == 0 { 0 } else { raw.min(max_fit) }
}

pub(crate) fn gen_write_op(rng: &mut Rng, swarm: &SwarmConfig, seq: &mut u32) -> WriteOp {
    *seq = seq.wrapping_add(1);
    let key = gen_key(rng, swarm.key_space);
    match rng.gen_range(10) {
        0..=2 => WriteOp::Remove { key },
        3..=5 => {
            let len = gen_val_len(rng, key.len(), swarm);
            let seed_byte = (rng.next_u64() as u8) | 1;
            let tag = match rng.gen_range(5) {
                0 => 0,
                1 => 1,
                2 => 0x7F,
                3 => 0xFF,
                _ => rng.next_u64() as u8,
            };
            WriteOp::PutTagged {
                key,
                tag,
                val: ValSpec {
                    len,
                    seed_byte,
                    seq: *seq,
                },
            }
        }
        _ => {
            let len = gen_val_len(rng, key.len(), swarm);
            let seed_byte = (rng.next_u64() as u8) | 1;
            WriteOp::Put {
                key,
                val: ValSpec {
                    len,
                    seed_byte,
                    seq: *seq,
                },
            }
        }
    }
}

fn gen_epoch_writes(rng: &mut Rng, swarm: &SwarmConfig, seq: &mut u32) -> Vec<WriteOp> {
    match rng.gen_range(8) {
        // Empty epoch.
        0 => Vec::new(),
        // Repeated same-key writes in one epoch (mix of put, put_tagged, remove).
        1 | 2 => {
            let shared_key = gen_key(rng, swarm.key_space);
            let repeats = 2 + rng.gen_range(5);
            let mut ops = Vec::with_capacity(repeats);
            for _ in 0..repeats {
                *seq = seq.wrapping_add(1);
                let op = match rng.gen_range(4) {
                    0 => WriteOp::Remove {
                        key: shared_key.clone(),
                    },
                    1 => WriteOp::PutTagged {
                        key: shared_key.clone(),
                        tag: (rng.next_u64() as u8).max(1),
                        val: ValSpec {
                            len: gen_val_len(rng, shared_key.len(), swarm),
                            seed_byte: (rng.next_u64() as u8) | 1,
                            seq: *seq,
                        },
                    },
                    _ => WriteOp::Put {
                        key: shared_key.clone(),
                        val: ValSpec {
                            len: gen_val_len(rng, shared_key.len(), swarm),
                            seed_byte: (rng.next_u64() as u8) | 1,
                            seq: *seq,
                        },
                    },
                };
                ops.push(op);
            }
            ops
        }
        // Segment-churn burst: alternating medium/large values across the key space to roll
        // 64 KiB segments and trigger foreground/background bimodal cleaning.
        3 => {
            let count = 10 + rng.gen_range(16);
            (0..count).map(|_| gen_write_op(rng, swarm, seq)).collect()
        }
        _ => {
            let count = 1 + rng.gen_range(6);
            (0..count).map(|_| gen_write_op(rng, swarm, seq)).collect()
        }
    }
}

fn generate_program(seed: u64) -> Program {
    let mut rng = Rng::new(seed ^ 0x4D0D_E1F0_2200_0001);
    let swarm = gen_swarm_config(seed, &mut rng);
    let mut ops = Vec::with_capacity(swarm.op_count);
    let mut seq = 0u32;

    for i in 0..swarm.op_count {
        let roll = rng.gen_range(100);
        let op = if i > 0 && i % swarm.snapshot_cadence == 0 && roll < 35 {
            Op::SyncAndSnapshot
        } else if roll < 22 {
            Op::DirectWrite(gen_write_op(&mut rng, &swarm, &mut seq))
        } else if roll < 32 {
            Op::Sync
        } else if roll < 38 {
            Op::SyncAndSnapshot
        } else if roll < 60 {
            let writes = gen_epoch_writes(&mut rng, &swarm, &mut seq);
            let via_writer = rng.gen_bool();
            let finish = match rng.gen_range(10) {
                0..=1 => EpochFinish::Drop {
                    keep_detached: rng.gen_bool(),
                },
                2..=3 => EpochFinish::SyncAndSnapshot,
                _ => EpochFinish::Sync,
            };
            Op::Epoch {
                writes,
                via_writer,
                finish,
            }
        } else if roll < 69 {
            Op::PinView {
                via_db: rng.gen_bool(),
                clone_existing: rng.gen_range(3) == 0,
            }
        } else if roll < 76 {
            Op::DropView {
                slot: rng.gen_range(MAX_PINNED_VIEWS),
            }
        } else if roll < 81 {
            Op::CollectGarbage
        } else if roll < 85 {
            let mode = match rng.gen_range(3) {
                0 => MinRetainedMode::Clear,
                1 => MinRetainedMode::Zero,
                _ => MinRetainedMode::CurrentLsn,
            };
            Op::SetMinRetained(mode)
        } else if roll < 90 {
            Op::Reopen {
                keep_detached: rng.gen_bool(),
            }
        } else if roll < 94 {
            Op::OpenAtLsn {
                lsn_selector: rng.next_u64(),
            }
        } else if roll < 98 {
            Op::OpenTruncate {
                lsn_selector: rng.next_u64(),
                to_zero: rng.gen_range(4) == 0,
            }
        } else {
            Op::CheckAllScans
        };
        ops.push(op);
    }

    Program { seed, swarm, ops }
}

/// Independent check of the documented item-size budget (`!key.is_empty()`, `key_len <= u16::MAX`,
/// `24 + key_len + val_len <= max_item_bytes`) so the model does not delegate the boundary to `format::item_fits`.
pub(crate) fn expected_fits(op: &WriteOp, max_item_bytes: usize) -> bool {
    let (key_len, val_len) = match op {
        WriteOp::Put { key, val } | WriteOp::PutTagged { key, val, .. } => (key.len(), val.len),
        WriteOp::Remove { key } => (key.len(), 0),
    };
    key_len > 0
        && key_len <= u16::MAX as usize
        && 24usize
            .checked_add(key_len)
            .and_then(|n| n.checked_add(val_len))
            .is_some_and(|total| total <= max_item_bytes)
}

fn apply_oracle_write(oracle: &mut VersionedOracle, op: &WriteOp, mode: ModelMode) {
    match op {
        WriteOp::Put { key, val } => oracle.put(key.clone(), val.materialize()),
        WriteOp::PutTagged { key, tag, val } => {
            let recorded_tag = match mode {
                ModelMode::Exact => *tag,
                ModelMode::BuggyTagModel => *tag ^ 1,
            };
            oracle.put_tagged(key.clone(), recorded_tag, val.materialize());
        }
        WriteOp::Remove { key } => oracle.remove(key),
    }
}

pub(crate) fn collect_tagged(
    label: &str,
    visit: impl FnOnce(&mut dyn FnMut(&[u8], u8, &[u8])),
) -> TaggedState {
    let mut out = BTreeMap::new();
    let mut cb = |k: &[u8], tag: u8, v: &[u8]| {
        let prev = out.insert(k.to_vec(), (tag, v.to_vec()));
        assert!(prev.is_none(), "{label} visited duplicate key");
    };
    visit(&mut cb);
    out
}

pub(crate) fn check_point_read(
    sig_prefix: &'static str,
    label: &str,
    key: &[u8],
    got: Option<Vec<u8>>,
    got_tagged: Option<(u8, Vec<u8>)>,
    expected: Option<&(u8, Vec<u8>)>,
) -> Result<(), CheckErr> {
    let exp_val = expected.map(|(_, v)| v.as_slice());
    if got.as_deref() != exp_val {
        return Err(CheckErr::new(
            format!("{sig_prefix}::get"),
            format!(
                "{label}::get({key:?}) mismatch: got len={:?}, expected len={:?}",
                got.as_ref().map(Vec::len),
                exp_val.map(<[u8]>::len)
            ),
        ));
    }
    if got_tagged.as_ref() != expected {
        return Err(CheckErr::new(
            format!("{sig_prefix}::get_tagged"),
            format!(
                "{label}::get_tagged({key:?}) mismatch: got tag={:?} len={:?}, expected tag={:?} len={:?}",
                got_tagged.as_ref().map(|(t, _)| *t),
                got_tagged.as_ref().map(|(_, v)| v.len()),
                expected.map(|(t, _)| *t),
                expected.map(|(_, v)| v.len()),
            ),
        ));
    }
    Ok(())
}

pub(crate) fn check_read_only_db(
    dir: &Path,
    lsn: u64,
    cfg: &Config,
    expected: &TaggedState,
    known_keys: &BTreeSet<Vec<u8>>,
) -> Result<(), CheckErr> {
    let ro = Database::open_at_lsn(dir, lsn, cfg.clone()).map_err(|e| {
        CheckErr::new(
            "open_at_lsn.open",
            format!("open_at_lsn({lsn}) failed: {e:?}"),
        )
    })?;
    ro.debug_assert_invariants();
    if ro.loaded_lsn() != lsn {
        return Err(CheckErr::new(
            "open_at_lsn.loaded_lsn",
            format!(
                "open_at_lsn({lsn}) returned loaded_lsn()={}",
                ro.loaded_lsn()
            ),
        ));
    }
    if ro.len() != expected.len() || ro.is_empty() != expected.is_empty() {
        return Err(CheckErr::new(
            "open_at_lsn.len",
            format!(
                "open_at_lsn({lsn}) len={} is_empty={} != expected len={}",
                ro.len(),
                ro.is_empty(),
                expected.len()
            ),
        ));
    }
    let scan = collect_tagged("ReadOnlyDatabase::for_each_tagged", |cb| {
        ro.for_each_tagged(cb);
    });
    if &scan != expected {
        return Err(CheckErr::new(
            "ReadOnlyDatabase::for_each_tagged",
            format!(
                "open_at_lsn({lsn})::for_each_tagged diverged: got {} items, expected {} items",
                scan.len(),
                expected.len()
            ),
        ));
    }
    // Probe both present keys and previously written/removed keys via hash lookup.
    let label = format!("ReadOnlyDatabase(lsn={lsn})");
    for key in known_keys {
        check_point_read(
            "ReadOnlyDatabase",
            &label,
            key,
            ro.get(key),
            ro.get_tagged(key),
            expected.get(key),
        )?;
    }
    check_point_read(
        "ReadOnlyDatabase",
        &label,
        ABSENT_PROBE_KEY,
        ro.get(ABSENT_PROBE_KEY),
        ro.get_tagged(ABSENT_PROBE_KEY),
        None,
    )?;
    Ok(())
}

fn on_disk_oldest_recoverable(dir: &Path) -> Result<u64, CheckErr> {
    let (snaps, wals) = recovery::list_db_files(dir)
        .map_err(|e| CheckErr::new("list_db_files", format!("list_db_files failed: {e:?}")))?;
    Ok(recovery::compute_oldest_recoverable_lsn(
        &snaps, &wals, None,
    ))
}

struct LiveDb {
    db: Database,
    reader: Reader,
    latest: LatestReader,
    pinned_views: Vec<(ReadView, u64)>,
}

impl LiveDb {
    fn from_db(db: Database) -> Self {
        let reader = db.reader();
        let latest = db.latest_reader();
        Self {
            db,
            reader,
            latest,
            pinned_views: Vec::new(),
        }
    }
}

struct Harness {
    dir: PathBuf,
    cfg: Config,
    oracle: VersionedOracle,
    known_keys: BTreeSet<Vec<u8>>,
    has_uncommitted: bool,
    active_min_retained: Option<u64>,
    // Track the highest `oldest_recoverable_lsn` observed so retention-floor checks respect the
    // contract that lowering a floor cannot restore already-deleted history.
    observed_oldest: u64,
    live: Option<LiveDb>,
    detached_views: Vec<(ReadView, TaggedState)>,
    detached_readers: Vec<(Reader, TaggedState)>,
}

impl Harness {
    fn open_fresh(dir: PathBuf, cfg: Config) -> Result<Self, CheckErr> {
        let active_min_retained = cfg.min_retained_lsn;
        let db = Database::open(&dir, cfg.clone())
            .map_err(|e| CheckErr::new("initial_open", format!("initial open failed: {e:?}")))?;
        if db.stats().current_lsn != 0 {
            return Err(CheckErr::new(
                "initial_open.lsn",
                format!("fresh DB opened at LSN {}", db.stats().current_lsn),
            ));
        }
        Ok(Self {
            dir,
            cfg,
            oracle: VersionedOracle::new(),
            known_keys: BTreeSet::new(),
            has_uncommitted: false,
            active_min_retained,
            observed_oldest: 0,
            live: Some(LiveDb::from_db(db)),
            detached_views: Vec::new(),
            detached_readers: Vec::new(),
        })
    }

    fn live(&self) -> &LiveDb {
        self.live.as_ref().expect("live Database missing")
    }

    fn live_mut(&mut self) -> &mut LiveDb {
        self.live.as_mut().expect("live Database missing")
    }

    fn reopen_cfg(&self) -> Config {
        let mut cfg = self.cfg.clone();
        cfg.min_retained_lsn = self.active_min_retained;
        cfg
    }

    fn check_retention_floor(&self, sig: &'static str, oldest: u64) -> Result<(), CheckErr> {
        if let Some(floor) = self.active_min_retained {
            let bound = floor.max(self.observed_oldest);
            if oldest > bound {
                return Err(CheckErr::new(
                    sig,
                    format!("oldest_recoverable_lsn={oldest} exceeded retention floor {bound}"),
                ));
            }
        }
        Ok(())
    }

    fn close_live(&mut self, keep_detached: bool) {
        if let Some(mut live) = self.live.take() {
            // Drain any pending WAL rollover and background cleanup/GC before closing so
            // `oldest_recoverable_lsn` and historical targets are deterministic per seed.
            live.db.wait_for_background_idle();
            if keep_detached {
                if self.detached_readers.len() >= MAX_DETACHED_HANDLES {
                    self.detached_readers.remove(0);
                }
                self.detached_readers
                    .push((live.reader, self.oracle.committed_state().clone()));
                if let Some((view, lsn)) = live.pinned_views.pop() {
                    if self.detached_views.len() >= MAX_DETACHED_HANDLES {
                        self.detached_views.remove(0);
                    }
                    if let Some(st) = self.oracle.state_at(lsn) {
                        self.detached_views.push((view, st.clone()));
                    }
                }
            }
            drop(live.pinned_views);
            drop(live.latest);
            drop(live.db);
        }
        self.oracle.discard_pending();
        self.has_uncommitted = false;
    }

    fn install_reopened(&mut self, db: Database, reset_oldest: bool) -> Result<(), CheckErr> {
        let st = db.stats();
        if !reset_oldest {
            self.check_retention_floor("reopen.retention_floor", st.oldest_recoverable_lsn)?;
            self.observed_oldest = self.observed_oldest.max(st.oldest_recoverable_lsn);
        } else {
            self.observed_oldest = st.oldest_recoverable_lsn;
        }
        if st.current_lsn != self.oracle.committed_lsn() {
            return Err(CheckErr::new(
                "reopen.current_lsn",
                format!(
                    "reopened current_lsn={} != oracle {}",
                    st.current_lsn,
                    self.oracle.committed_lsn()
                ),
            ));
        }
        self.live = Some(LiveDb::from_db(db));
        self.check_all()
    }

    fn check_sync_stats(&self, exp_lsn: u64) -> Result<(), CheckErr> {
        if !self.cfg.collect_sync_stats {
            return Ok(());
        }
        let sync_st = self.live().db.last_sync_stats().ok_or_else(|| {
            CheckErr::new(
                "sync_stats.missing",
                "collect_sync_stats=true but last_sync_stats()=None",
            )
        })?;
        if sync_st.lsn != exp_lsn {
            return Err(CheckErr::new(
                "sync_stats.lsn",
                format!(
                    "last_sync_stats().lsn={} != expected {exp_lsn}",
                    sync_st.lsn
                ),
            ));
        }
        Ok(())
    }

    fn check_key(&self, key: &[u8]) -> Result<(), CheckErr> {
        let live = self.live();
        let exp_pending = self.oracle.pending_state().get(key);
        let exp_committed = self.oracle.committed_state().get(key);

        check_point_read(
            "Database",
            "Database",
            key,
            live.db.get(key),
            live.db.get_tagged(key),
            exp_pending,
        )?;
        check_point_read(
            "LatestReader",
            "LatestReader",
            key,
            live.latest.get(key),
            live.latest.get_tagged(key),
            exp_pending,
        )?;
        check_point_read(
            "Reader",
            "Reader",
            key,
            live.reader.get(key),
            live.reader.get_tagged(key),
            exp_committed,
        )?;

        for (idx, (view, expected_lsn)) in live.pinned_views.iter().enumerate() {
            if view.lsn() != *expected_lsn {
                return Err(CheckErr::new(
                    "ReadView::lsn",
                    format!(
                        "pinned ReadView[{idx}].lsn()={} != expected {expected_lsn}",
                        view.lsn()
                    ),
                ));
            }
            let exp_state = self.oracle.state_at(*expected_lsn).ok_or_else(|| {
                CheckErr::new(
                    "oracle.missing_lsn",
                    format!("oracle missing state for pinned LSN {expected_lsn}"),
                )
            })?;
            check_point_read(
                "ReadView",
                &format!("ReadView[{idx}@lsn={expected_lsn}]"),
                key,
                view.get(key),
                view.get_tagged(key),
                exp_state.get(key),
            )?;
        }

        for (idx, (view, exp_state)) in self.detached_views.iter().enumerate() {
            check_point_read(
                "DetachedReadView",
                &format!("DetachedReadView[{idx}@lsn={}]", view.lsn()),
                key,
                view.get(key),
                view.get_tagged(key),
                exp_state.get(key),
            )?;
        }
        for (idx, (det_reader, exp_state)) in self.detached_readers.iter().enumerate() {
            check_point_read(
                "DetachedReader",
                &format!("DetachedReader[{idx}]"),
                key,
                det_reader.get(key),
                det_reader.get_tagged(key),
                exp_state.get(key),
            )?;
        }
        Ok(())
    }

    fn check_all(&self) -> Result<(), CheckErr> {
        let live = self.live();
        live.db.debug_assert_invariants();
        let st = live.db.stats();
        if st.current_lsn != self.oracle.committed_lsn() {
            return Err(CheckErr::new(
                "stats.current_lsn",
                format!(
                    "stats().current_lsn={} != oracle {}",
                    st.current_lsn,
                    self.oracle.committed_lsn()
                ),
            ));
        }
        if st.items != self.oracle.pending_state().len() {
            return Err(CheckErr::new(
                "stats.items",
                format!(
                    "stats().items={} != oracle pending len {}",
                    st.items,
                    self.oracle.pending_state().len()
                ),
            ));
        }
        if st.active_read_views != live.pinned_views.len() {
            return Err(CheckErr::new(
                "stats.active_read_views",
                format!(
                    "stats().active_read_views={} != pinned_views.len() {}",
                    st.active_read_views,
                    live.pinned_views.len()
                ),
            ));
        }
        let expected_oldest_view = live.pinned_views.iter().map(|(_, l)| *l).min();
        if st.oldest_active_view_lsn != expected_oldest_view {
            return Err(CheckErr::new(
                "stats.oldest_active_view_lsn",
                format!(
                    "stats().oldest_active_view_lsn={:?} != expected {:?}",
                    st.oldest_active_view_lsn, expected_oldest_view
                ),
            ));
        }
        if st.oldest_recoverable_lsn > st.current_lsn {
            return Err(CheckErr::new(
                "stats.oldest_recoverable_lsn",
                format!(
                    "stats().oldest_recoverable_lsn={} > current_lsn={}",
                    st.oldest_recoverable_lsn, st.current_lsn
                ),
            ));
        }
        self.check_retention_floor("stats.retention_floor", st.oldest_recoverable_lsn)?;

        let db_scan = collect_tagged("Database::for_each_tagged", |cb| {
            live.db.for_each_tagged(cb);
        });
        if &db_scan != self.oracle.pending_state() {
            return Err(CheckErr::new(
                "Database::for_each_tagged",
                format!(
                    "Database::for_each_tagged diverged: got {} items, expected {} items",
                    db_scan.len(),
                    self.oracle.pending_state().len()
                ),
            ));
        }
        let latest_scan = collect_tagged("LatestReader::for_each_tagged", |cb| {
            live.latest.for_each_tagged(cb);
        });
        if &latest_scan != self.oracle.pending_state() {
            return Err(CheckErr::new(
                "LatestReader::for_each_tagged",
                format!(
                    "LatestReader::for_each_tagged diverged: got {} items, expected {} items",
                    latest_scan.len(),
                    self.oracle.pending_state().len()
                ),
            ));
        }
        let part_scan = collect_tagged("LatestReader::scan_partition_tagged", |cb| {
            for p in 0..live.latest.scan_partition_count() {
                live.latest.scan_partition_tagged(p, &mut *cb);
            }
        });
        if &part_scan != self.oracle.pending_state() {
            return Err(CheckErr::new(
                "LatestReader::scan_partition_tagged",
                format!(
                    "LatestReader::scan_partition_tagged diverged: got {} items, expected {} items",
                    part_scan.len(),
                    self.oracle.pending_state().len()
                ),
            ));
        }
        let reader_scan = collect_tagged("Reader::for_each_tagged", |cb| {
            live.reader.for_each_tagged(cb);
        });
        if &reader_scan != self.oracle.committed_state() {
            return Err(CheckErr::new(
                "Reader::for_each_tagged",
                format!(
                    "Reader::for_each_tagged diverged: got {} items, expected {} items",
                    reader_scan.len(),
                    self.oracle.committed_state().len()
                ),
            ));
        }

        for (idx, (view, expected_lsn)) in live.pinned_views.iter().enumerate() {
            if view.lsn() != *expected_lsn {
                return Err(CheckErr::new(
                    "ReadView::lsn",
                    format!(
                        "pinned ReadView[{idx}].lsn()={} != expected {expected_lsn}",
                        view.lsn()
                    ),
                ));
            }
            let exp_state = self.oracle.state_at(*expected_lsn).ok_or_else(|| {
                CheckErr::new(
                    "oracle.missing_lsn",
                    format!("oracle missing state for pinned LSN {expected_lsn}"),
                )
            })?;
            let scan = collect_tagged("ReadView::for_each_tagged", |cb| {
                view.for_each_tagged(cb);
            });
            if &scan != exp_state {
                return Err(CheckErr::new(
                    "ReadView::for_each_tagged",
                    format!(
                        "ReadView[{idx}@lsn={expected_lsn}]::for_each_tagged diverged: got {} items, expected {} items",
                        scan.len(),
                        exp_state.len()
                    ),
                ));
            }
        }

        for (idx, (view, exp_state)) in self.detached_views.iter().enumerate() {
            let scan = collect_tagged("DetachedReadView::for_each_tagged", |cb| {
                view.for_each_tagged(cb);
            });
            if &scan != exp_state {
                return Err(CheckErr::new(
                    "DetachedReadView::for_each_tagged",
                    format!(
                        "DetachedReadView[{idx}]::for_each_tagged diverged: got {} items, expected {} items",
                        scan.len(),
                        exp_state.len()
                    ),
                ));
            }
        }
        for (idx, (det_reader, exp_state)) in self.detached_readers.iter().enumerate() {
            let scan = collect_tagged("DetachedReader::for_each_tagged", |cb| {
                det_reader.for_each_tagged(cb);
            });
            if &scan != exp_state {
                return Err(CheckErr::new(
                    "DetachedReader::for_each_tagged",
                    format!(
                        "DetachedReader[{idx}]::for_each_tagged diverged: got {} items, expected {} items",
                        scan.len(),
                        exp_state.len()
                    ),
                ));
            }
        }

        // Verify point reads (`get` and `get_tagged`) on every known key (live, removed, and
        // historical-only) plus an absent probe key so hash-probing across tombstones is covered.
        for key in &self.known_keys {
            self.check_key(key)?;
        }
        self.check_key(ABSENT_PROBE_KEY)?;

        Ok(())
    }

    fn verify_and_reopen(&mut self, was_clean: bool, keep_detached: bool) -> Result<(), CheckErr> {
        self.close_live(keep_detached);
        let expected_torn = if was_clean {
            let verified_lsn = Database::verify_with_config(&self.dir, &self.cfg).map_err(|e| {
                CheckErr::new(
                    "reopen.strict_verify",
                    format!("strict verify before clean reopen failed: {e:?}"),
                )
            })?;
            if verified_lsn != self.oracle.committed_lsn() {
                return Err(CheckErr::new(
                    "reopen.strict_verify_lsn",
                    format!(
                        "verify_with_config returned LSN {verified_lsn} != {}",
                        self.oracle.committed_lsn()
                    ),
                ));
            }
            (0u64, None)
        } else {
            let report = Database::verify_recoverable(&self.dir, &self.cfg).map_err(|e| {
                CheckErr::new(
                    "reopen.verify_recoverable",
                    format!("verify_recoverable before reopen failed: {e:?}"),
                )
            })?;
            if report.loaded_lsn != self.oracle.committed_lsn() {
                return Err(CheckErr::new(
                    "reopen.verify_recoverable_lsn",
                    format!(
                        "verify_recoverable loaded_lsn={} != {}",
                        report.loaded_lsn,
                        self.oracle.committed_lsn()
                    ),
                ));
            }
            (report.torn_tail_bytes, report.torn_tail_reason)
        };

        let db = Database::open(&self.dir, self.reopen_cfg())
            .map_err(|e| CheckErr::new("reopen.open", format!("Database::open failed: {e:?}")))?;
        let st = db.stats();
        if st.torn_tail_bytes_truncated != expected_torn.0 || st.torn_tail_reason != expected_torn.1
        {
            return Err(CheckErr::new(
                "reopen.torn_tail",
                format!(
                    "reopen torn tail (bytes={}, reason={:?}) != expected (bytes={}, reason={:?})",
                    st.torn_tail_bytes_truncated,
                    st.torn_tail_reason,
                    expected_torn.0,
                    expected_torn.1
                ),
            ));
        }
        self.install_reopened(db, false)
    }

    fn check_snapshot_completion(
        &mut self,
        exp_lsn: u64,
        snap_stats: crate::SnapshotStats,
    ) -> Result<(), CheckErr> {
        if snap_stats.end_lsn != exp_lsn {
            return Err(CheckErr::new(
                "snapshot.end_lsn",
                format!(
                    "SnapshotStats.end_lsn={} != expected {exp_lsn}",
                    snap_stats.end_lsn
                ),
            ));
        }
        if snap_stats.items != self.oracle.committed_state().len() as u64 {
            return Err(CheckErr::new(
                "snapshot.items",
                format!(
                    "SnapshotStats.items={} != expected {}",
                    snap_stats.items,
                    self.oracle.committed_state().len()
                ),
            ));
        }
        let st = self.live().db.stats();
        if st.max_snapshot_end_lsn < exp_lsn {
            return Err(CheckErr::new(
                "snapshot.max_snapshot_end_lsn",
                format!(
                    "max_snapshot_end_lsn={} < completed snapshot end_lsn={exp_lsn}",
                    st.max_snapshot_end_lsn
                ),
            ));
        }
        self.check_retention_floor("snapshot.retention_floor", st.oldest_recoverable_lsn)?;
        self.observed_oldest = self.observed_oldest.max(st.oldest_recoverable_lsn);
        Ok(())
    }
}

fn apply_epoch_writes(
    writes: &[WriteOp],
    max_item_bytes: usize,
    mode: ModelMode,
    oracle: &mut VersionedOracle,
    known_keys: &mut BTreeSet<Vec<u8>>,
    mut apply: impl FnMut(&WriteOp) -> crate::Result<()>,
) -> Result<bool, CheckErr> {
    let mut epoch_applied = false;
    for wop in writes {
        let fits = expected_fits(wop, max_item_bytes);
        let res = apply(wop);
        if fits {
            res.map_err(|e| {
                CheckErr::new(
                    "epoch.write",
                    format!("Epoch write failed unexpectedly: {e:?}"),
                )
            })?;
            known_keys.insert(wop.key().to_vec());
            apply_oracle_write(oracle, wop, mode);
            epoch_applied = true;
        } else if !matches!(res, Err(Error::TooBig { .. })) {
            return Err(CheckErr::new(
                "epoch.too_big",
                format!("expected Error::TooBig for oversized Epoch write, got {res:?}"),
            ));
        }
    }
    Ok(epoch_applied)
}

fn run_program_inner(
    program: &Program,
    mode: ModelMode,
    last_op: &AtomicUsize,
    last_lsn: &AtomicU64,
) -> Result<(), Failure> {
    let dir_guard = TempDirGuard(fresh_sim_dir("model"));
    let mut h =
        Harness::open_fresh(dir_guard.0.clone(), program.swarm.cfg.clone()).map_err(|err| {
            Failure {
                seed: program.seed,
                op_index: 0,
                lsn: 0,
                signature: err.sig,
                op_desc: "initial Database::open".into(),
                message: err.msg,
            }
        })?;

    for (op_index, op) in program.ops.iter().enumerate() {
        last_op.store(op_index, Ordering::Relaxed);
        last_lsn.store(h.oracle.committed_lsn(), Ordering::Relaxed);

        let fail = |err: CheckErr| Failure {
            seed: program.seed,
            op_index,
            lsn: last_lsn.load(Ordering::Relaxed),
            signature: err.sig,
            op_desc: format!("{op:?}"),
            message: err.msg,
        };

        match op {
            Op::DirectWrite(wop) => {
                let fits = expected_fits(wop, h.cfg.max_item_bytes);
                let res = match wop {
                    WriteOp::Put { key, val } => h.live_mut().db.put(key, &val.materialize()),
                    WriteOp::PutTagged { key, tag, val } => {
                        h.live_mut().db.put_tagged(key, *tag, &val.materialize())
                    }
                    WriteOp::Remove { key } => h.live_mut().db.remove(key),
                };
                if fits {
                    res.map_err(|e| {
                        fail(CheckErr::new(
                            "direct_write.err",
                            format!("DirectWrite failed unexpectedly: {e:?}"),
                        ))
                    })?;
                    h.known_keys.insert(wop.key().to_vec());
                    apply_oracle_write(&mut h.oracle, wop, mode);
                    h.has_uncommitted = true;
                } else if !matches!(res, Err(Error::TooBig { .. })) {
                    return Err(fail(CheckErr::new(
                        "direct_write.too_big",
                        format!("expected Error::TooBig for oversized DirectWrite, got {res:?}"),
                    )));
                }
                h.check_key(wop.key()).map_err(&fail)?;
                let st = h.live().db.stats();
                if st.items != h.oracle.pending_state().len() {
                    return Err(fail(CheckErr::new(
                        "direct_write.items",
                        format!(
                            "after DirectWrite stats().items={} != oracle {}",
                            st.items,
                            h.oracle.pending_state().len()
                        ),
                    )));
                }
                if st.current_lsn != h.oracle.committed_lsn() {
                    return Err(fail(CheckErr::new(
                        "direct_write.current_lsn",
                        format!(
                            "DirectWrite unexpectedly moved current_lsn to {}",
                            st.current_lsn
                        ),
                    )));
                }
            }

            Op::Sync => {
                let got_lsn =
                    h.live_mut().db.sync().map_err(|e| {
                        fail(CheckErr::new("sync.err", format!("sync failed: {e:?}")))
                    })?;
                let exp_lsn = h.oracle.commit();
                last_lsn.store(exp_lsn, Ordering::Relaxed);
                h.has_uncommitted = false;
                if got_lsn != exp_lsn {
                    return Err(fail(CheckErr::new(
                        "sync.lsn",
                        format!("sync returned LSN {got_lsn} != expected {exp_lsn}"),
                    )));
                }
                h.check_sync_stats(exp_lsn).map_err(&fail)?;
                h.check_all().map_err(&fail)?;
            }

            Op::SyncAndSnapshot => {
                let (got_lsn, handle) = h.live_mut().db.sync_and_snapshot().map_err(|e| {
                    fail(CheckErr::new(
                        "sync_and_snapshot.err",
                        format!("sync_and_snapshot failed: {e:?}"),
                    ))
                })?;
                let exp_lsn = h.oracle.commit();
                last_lsn.store(exp_lsn, Ordering::Relaxed);
                h.has_uncommitted = false;
                if got_lsn != exp_lsn {
                    return Err(fail(CheckErr::new(
                        "sync_and_snapshot.lsn",
                        format!("sync_and_snapshot returned LSN {got_lsn} != expected {exp_lsn}"),
                    )));
                }
                h.check_sync_stats(exp_lsn).map_err(&fail)?;
                let snap_stats = handle.wait().map_err(|e| {
                    fail(CheckErr::new(
                        "sync_and_snapshot.wait",
                        format!("snapshot handle.wait() failed: {e:?}"),
                    ))
                })?;
                h.check_snapshot_completion(exp_lsn, snap_stats)
                    .map_err(&fail)?;
                h.check_all().map_err(&fail)?;
            }

            Op::Epoch {
                writes,
                via_writer,
                finish,
            } => {
                let max_item_bytes = h.cfg.max_item_bytes;
                let mut committed_lsn_result = None;
                let mut snap_handle = None;

                let epoch_applied = {
                    let db = &mut h.live.as_mut().expect("live Database missing").db;
                    let epoch = db.begin_epoch();
                    let applied = if *via_writer {
                        let mut writer = epoch.writer();
                        apply_epoch_writes(
                            writes,
                            max_item_bytes,
                            mode,
                            &mut h.oracle,
                            &mut h.known_keys,
                            |wop| match wop {
                                WriteOp::Put { key, val } => writer.put(key, &val.materialize()),
                                WriteOp::PutTagged { key, tag, val } => {
                                    writer.put_tagged(key, *tag, &val.materialize())
                                }
                                WriteOp::Remove { key } => writer.remove(key),
                            },
                        )
                    } else {
                        apply_epoch_writes(
                            writes,
                            max_item_bytes,
                            mode,
                            &mut h.oracle,
                            &mut h.known_keys,
                            |wop| match wop {
                                WriteOp::Put { key, val } => epoch.put(key, &val.materialize()),
                                WriteOp::PutTagged { key, tag, val } => {
                                    epoch.put_tagged(key, *tag, &val.materialize())
                                }
                                WriteOp::Remove { key } => epoch.remove(key),
                            },
                        )
                    }
                    .map_err(&fail)?;

                    match finish {
                        EpochFinish::Sync => {
                            let lsn = epoch.sync().map_err(|e| {
                                fail(CheckErr::new(
                                    "epoch_sync.err",
                                    format!("Epoch::sync failed: {e:?}"),
                                ))
                            })?;
                            committed_lsn_result = Some(lsn);
                        }
                        EpochFinish::SyncAndSnapshot => {
                            let (lsn, handle) = epoch.sync_and_snapshot().map_err(|e| {
                                fail(CheckErr::new(
                                    "epoch_snap.err",
                                    format!("Epoch::sync_and_snapshot failed: {e:?}"),
                                ))
                            })?;
                            committed_lsn_result = Some(lsn);
                            snap_handle = Some(handle);
                        }
                        EpochFinish::Drop { .. } => {
                            drop(epoch);
                        }
                    }
                    applied
                };

                match *finish {
                    EpochFinish::Sync | EpochFinish::SyncAndSnapshot => {
                        let got_lsn = committed_lsn_result.unwrap();
                        let exp_lsn = h.oracle.commit();
                        last_lsn.store(exp_lsn, Ordering::Relaxed);
                        h.has_uncommitted = false;
                        if got_lsn != exp_lsn {
                            return Err(fail(CheckErr::new(
                                "epoch_commit.lsn",
                                format!(
                                    "Epoch commit returned LSN {got_lsn} != expected {exp_lsn}"
                                ),
                            )));
                        }
                        h.check_sync_stats(exp_lsn).map_err(&fail)?;
                        if let Some(handle) = snap_handle {
                            let snap_stats = handle.wait().map_err(|e| {
                                fail(CheckErr::new(
                                    "epoch_snap.wait",
                                    format!("Epoch snapshot wait failed: {e:?}"),
                                ))
                            })?;
                            h.check_snapshot_completion(exp_lsn, snap_stats)
                                .map_err(&fail)?;
                        }
                        h.check_all().map_err(&fail)?;
                    }
                    EpochFinish::Drop { keep_detached } => {
                        if epoch_applied {
                            // Dropping a dirty epoch MUST poison the DB while leaving committed
                            // Reader/ReadView completely isolated from dropped writes.
                            if !matches!(h.live_mut().db.sync(), Err(Error::Poisoned)) {
                                return Err(fail(CheckErr::new(
                                    "dirty_drop.poison_sync",
                                    "expected Error::Poisoned on sync() after dirty Epoch drop",
                                )));
                            }
                            if !matches!(
                                h.live_mut().db.put(b"__poison_probe__", b"x"),
                                Err(Error::Poisoned)
                            ) {
                                return Err(fail(CheckErr::new(
                                    "dirty_drop.poison_put",
                                    "expected Error::Poisoned on put() after dirty Epoch drop",
                                )));
                            }
                            h.check_all().map_err(&fail)?;
                            h.verify_and_reopen(false, keep_detached).map_err(&fail)?;
                        } else {
                            // Dropping an untouched epoch MUST NOT poison the database; probe with
                            // a zero-mutation `apply_parallel` which checks both epoch and WAL poison.
                            h.live_mut().db.apply_parallel(|_| Ok(())).map_err(|e| {
                                fail(CheckErr::new(
                                    "untouched_drop.poisoned",
                                    format!(
                                        "untouched Epoch drop unexpectedly poisoned database: {e:?}"
                                    ),
                                ))
                            })?;
                            h.check_all().map_err(&fail)?;
                        }
                    }
                }
            }

            Op::PinView {
                via_db,
                clone_existing,
            } => {
                if h.live().pinned_views.len() < MAX_PINNED_VIEWS {
                    let committed_lsn = h.oracle.committed_lsn();
                    let (view, expected_lsn) = {
                        let live = h.live();
                        if *clone_existing && !live.pinned_views.is_empty() {
                            let (src, lsn) = &live.pinned_views[live.pinned_views.len() - 1];
                            (src.clone(), *lsn)
                        } else if *via_db {
                            (live.db.snapshot(), committed_lsn)
                        } else {
                            (live.reader.snapshot(), committed_lsn)
                        }
                    };
                    if view.lsn() != expected_lsn {
                        return Err(fail(CheckErr::new(
                            "pin_view.lsn",
                            format!(
                                "newly pinned ReadView.lsn()={} != expected {expected_lsn}",
                                view.lsn()
                            ),
                        )));
                    }
                    h.live_mut().pinned_views.push((view, expected_lsn));
                    h.check_all().map_err(&fail)?;
                }
            }

            Op::DropView { slot } => {
                if !h.live().pinned_views.is_empty() {
                    let idx = *slot % h.live().pinned_views.len();
                    let _ = h.live_mut().pinned_views.remove(idx);
                    h.check_all().map_err(&fail)?;
                }
            }

            Op::CollectGarbage => {
                let _ = h.live().db.collect_garbage();
                h.check_all().map_err(&fail)?;
            }

            Op::SetMinRetained(mode_sel) => {
                // Drain prior background cleanup first and check the old retention floor before
                // changing it so an earlier floor breach cannot be hidden by a new floor.
                h.live().db.wait_for_background_idle();
                let oldest_before = h.live().db.stats().oldest_recoverable_lsn;
                h.check_retention_floor("set_min_retained.pre_floor", oldest_before)
                    .map_err(&fail)?;
                h.observed_oldest = h.observed_oldest.max(oldest_before);

                let new_floor = match mode_sel {
                    MinRetainedMode::Clear => None,
                    MinRetainedMode::Zero => Some(0),
                    MinRetainedMode::CurrentLsn => Some(h.oracle.committed_lsn()),
                };
                h.live().db.set_min_retained_lsn(new_floor);
                h.active_min_retained = new_floor;
                if h.live().db.min_retained_lsn() != new_floor {
                    return Err(fail(CheckErr::new(
                        "set_min_retained.get",
                        format!(
                            "min_retained_lsn()={:?} != set {:?}",
                            h.live().db.min_retained_lsn(),
                            new_floor
                        ),
                    )));
                }
                // Wait for any force-cleanup triggered by raising/clearing the floor to finish
                // deterministically, then validate the new floor.
                h.live().db.wait_for_background_idle();
                let oldest_after = h.live().db.stats().oldest_recoverable_lsn;
                h.check_retention_floor("set_min_retained.post_floor", oldest_after)
                    .map_err(&fail)?;
                h.observed_oldest = h.observed_oldest.max(oldest_after);
            }

            Op::Reopen { keep_detached } => {
                let was_clean = !h.has_uncommitted;
                h.verify_and_reopen(was_clean, *keep_detached)
                    .map_err(&fail)?;
            }

            Op::OpenAtLsn { lsn_selector } => {
                // Stop writer & drain background cleanup cleanly before read-only `open_at_lsn`.
                h.close_live(false);

                let oldest = on_disk_oldest_recoverable(&h.dir).map_err(&fail)?;
                let current = h.oracle.committed_lsn();
                if oldest > current {
                    return Err(fail(CheckErr::new(
                        "open_at_lsn.oldest_gt_current",
                        format!("on-disk oldest_recoverable_lsn={oldest} > current={current}"),
                    )));
                }
                h.check_retention_floor("open_at_lsn.retention_floor", oldest)
                    .map_err(&fail)?;

                let span = current - oldest + 1;
                let target = oldest + (*lsn_selector % span);
                let exp_state = h.oracle.state_at(target).ok_or_else(|| {
                    fail(CheckErr::new(
                        "oracle.missing_lsn",
                        format!("oracle missing state for LSN {target}"),
                    ))
                })?;
                check_read_only_db(&h.dir, target, &h.cfg, exp_state, &h.known_keys)
                    .map_err(&fail)?;

                // Boundary checks: `oldest - 1` (if > 0) and `current + 1` must return LsnNotRecoverable.
                if oldest > 0 {
                    match Database::open_at_lsn(&h.dir, oldest - 1, h.cfg.clone()) {
                        Err(Error::LsnNotRecoverable {
                            requested,
                            oldest: got_oldest,
                            latest: None,
                        }) if requested == oldest - 1 && got_oldest == oldest => {}
                        Ok(ro) => {
                            return Err(fail(CheckErr::new(
                                "open_at_lsn.not_found_below",
                                format!(
                                    "open_at_lsn(oldest-1={}) unexpectedly succeeded at LSN {}",
                                    oldest - 1,
                                    ro.loaded_lsn()
                                ),
                            )));
                        }
                        Err(e) => {
                            return Err(fail(CheckErr::new(
                                "open_at_lsn.err_below",
                                format!(
                                    "open_at_lsn(oldest-1={}) returned {e:?} instead of LsnNotRecoverable",
                                    oldest - 1
                                ),
                            )));
                        }
                    }
                }
                match Database::open_at_lsn(&h.dir, current + 1, h.cfg.clone()) {
                    Err(Error::LsnNotRecoverable {
                        requested,
                        oldest: got_oldest,
                        latest: Some(got_latest),
                    }) if requested == current + 1
                        && got_oldest == oldest
                        && got_latest == current => {}
                    Ok(ro) => {
                        return Err(fail(CheckErr::new(
                            "open_at_lsn.not_found_above",
                            format!(
                                "open_at_lsn(current+1={}) unexpectedly succeeded at LSN {}",
                                current + 1,
                                ro.loaded_lsn()
                            ),
                        )));
                    }
                    Err(e) => {
                        return Err(fail(CheckErr::new(
                            "open_at_lsn.err_above",
                            format!(
                                "open_at_lsn(current+1={}) returned {e:?} instead of LsnNotRecoverable",
                                current + 1
                            ),
                        )));
                    }
                }

                let db = Database::open(&h.dir, h.reopen_cfg()).map_err(|e| {
                    fail(CheckErr::new(
                        "open_at_lsn.reopen",
                        format!("reopen after open_at_lsn failed: {e:?}"),
                    ))
                })?;
                if db.stats().oldest_recoverable_lsn != oldest {
                    return Err(fail(CheckErr::new(
                        "open_at_lsn.oldest_mismatch",
                        format!(
                            "reopen after open_at_lsn oldest_recoverable_lsn={} != on-disk {oldest}",
                            db.stats().oldest_recoverable_lsn
                        ),
                    )));
                }
                h.install_reopened(db, false).map_err(&fail)?;
            }

            Op::OpenTruncate {
                lsn_selector,
                to_zero,
            } => {
                h.close_live(true);

                let oldest = on_disk_oldest_recoverable(&h.dir).map_err(&fail)?;
                let current = h.oracle.committed_lsn();
                if oldest > current {
                    return Err(fail(CheckErr::new(
                        "open_truncate.oldest_gt_current",
                        format!("on-disk oldest_recoverable_lsn={oldest} > current={current}"),
                    )));
                }
                h.check_retention_floor("open_truncate.retention_floor", oldest)
                    .map_err(&fail)?;

                let target = if *to_zero && oldest == 0 {
                    0
                } else {
                    let span = current - oldest + 1;
                    oldest + (*lsn_selector % span)
                };

                let db = Database::open_truncate(&h.dir, target, h.reopen_cfg()).map_err(|e| {
                    fail(CheckErr::new(
                        "open_truncate.open",
                        format!("open_truncate({target}) failed: {e:?}"),
                    ))
                })?;
                h.oracle.truncate_to(target);
                last_lsn.store(target, Ordering::Relaxed);
                let st = db.stats();
                if st.torn_tail_bytes_truncated != 0 || st.torn_tail_reason.is_some() {
                    return Err(fail(CheckErr::new(
                        "open_truncate.torn_tail",
                        format!(
                            "open_truncate({target}) reported torn tail bytes={} reason={:?}",
                            st.torn_tail_bytes_truncated, st.torn_tail_reason
                        ),
                    )));
                }
                h.install_reopened(db, true).map_err(&fail)?;
            }

            Op::CheckAllScans => {
                h.check_all().map_err(&fail)?;
            }
        }
    }

    // Final end-of-program verification across reopen + strict verify.
    let was_clean = !h.has_uncommitted;
    let final_idx = program.ops.len();
    last_op.store(final_idx, Ordering::Relaxed);
    last_lsn.store(h.oracle.committed_lsn(), Ordering::Relaxed);

    let final_fail = |op_desc: &str, err: CheckErr| Failure {
        seed: program.seed,
        op_index: final_idx,
        lsn: last_lsn.load(Ordering::Relaxed),
        signature: err.sig,
        op_desc: op_desc.into(),
        message: err.msg,
    };

    h.detached_views.clear();
    h.detached_readers.clear();
    h.verify_and_reopen(was_clean, false)
        .map_err(|err| final_fail("final reopen", err))?;
    h.close_live(false);

    // Strict verify must ALWAYS pass after a writable `Database::open` cleaned any uncommitted tail.
    let strict_after_open = Database::verify_with_config(&h.dir, &h.cfg).map_err(|e| {
        final_fail(
            "post-reopen strict verify",
            CheckErr::new("final.strict_verify", format!("{e:?}")),
        )
    })?;
    if strict_after_open != h.oracle.committed_lsn() {
        return Err(final_fail(
            "post-reopen strict verify",
            CheckErr::new(
                "final.strict_verify_lsn",
                format!(
                    "post-reopen strict verify LSN {strict_after_open} != oracle {}",
                    h.oracle.committed_lsn()
                ),
            ),
        ));
    }

    Ok(())
}

/// Normalize a caught panic message and source location so the shrinker preserves the exact
/// panic site while allowing dynamic counts/indices to change as ops are dropped.
pub(crate) fn panic_signature(location: Option<&str>, msg: &str) -> String {
    let first_line = msg.lines().next().unwrap_or(msg);
    let mut norm = String::with_capacity(first_line.len().min(96) + 64);
    norm.push_str("panic:");
    if let Some(loc) = location {
        norm.push_str(loc);
        norm.push(':');
    }
    let mut in_digits = false;
    for ch in first_line.chars().take(96) {
        if ch.is_ascii_digit() {
            if !in_digits {
                norm.push('#');
                in_digits = true;
            }
        } else {
            in_digits = false;
            norm.push(ch);
        }
    }
    norm
}

thread_local! {
    /// While `Some(slot)` on the current thread, the one-time panic hook records the panic
    /// location into `slot` and suppresses default stderr noise for expected caught unwinds.
    static CAPTURED_PANIC_LOC: std::cell::RefCell<Option<Option<String>>> =
        const { std::cell::RefCell::new(None) };
}

fn ensure_panic_loc_hook() {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    INSTALL.call_once(|| {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let captured = CAPTURED_PANIC_LOC.with(|cell| {
                if let Some(slot) = cell.borrow_mut().as_mut() {
                    if let Some(loc) = info.location() {
                        *slot = Some(format!("{}:{}:{}", loc.file(), loc.line(), loc.column()));
                    }
                    true
                } else {
                    false
                }
            });
            if !captured {
                prev(info);
            }
        }));
    });
}

pub(crate) fn catch_with_panic_loc<T>(
    f: impl FnOnce() -> T,
) -> Result<T, (Option<String>, String)> {
    ensure_panic_loc_hook();
    struct CapturePanicLocGuard;
    impl Drop for CapturePanicLocGuard {
        fn drop(&mut self) {
            CAPTURED_PANIC_LOC.with(|cell| {
                *cell.borrow_mut() = None;
            });
        }
    }
    CAPTURED_PANIC_LOC.with(|cell| {
        *cell.borrow_mut() = Some(None);
    });
    let _capture_guard = CapturePanicLocGuard;

    catch_unwind(AssertUnwindSafe(f)).map_err(|payload| {
        let msg = if let Some(s) = payload.downcast_ref::<&str>() {
            (*s).to_string()
        } else if let Some(s) = payload.downcast_ref::<String>() {
            s.clone()
        } else {
            "non-string panic".to_string()
        };
        let loc = CAPTURED_PANIC_LOC.with(|cell| cell.borrow_mut().as_mut().and_then(Option::take));
        (loc, msg)
    })
}

fn run_program(program: &Program, mode: ModelMode) -> Result<(), Failure> {
    let _hash_seed = TestHashSeedGuard::install(program.seed);
    let last_op = AtomicUsize::new(0);
    let last_lsn = AtomicU64::new(0);

    match catch_with_panic_loc(|| run_program_inner(program, mode, &last_op, &last_lsn)) {
        Ok(res) => res,
        Err((loc, msg)) => {
            let op_index = last_op.load(Ordering::Relaxed);
            let op_desc = program
                .ops
                .get(op_index)
                .map_or_else(|| "post-loop".to_string(), |op| format!("{op:?}"));
            Err(Failure {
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

/// Minimize a failing program by truncating the op stream, dropping chunks/single ops,
/// and shrinking writes inside remaining `Op::Epoch` batches while the same assertion reproduces.
fn shrink_program(initial: &Program, initial_fail: Failure, mode: ModelMode) -> (Program, Failure) {
    fn try_candidate(
        cand: &Program,
        mode: ModelMode,
        target_sig: &str,
        steps: &mut usize,
        best: &mut Program,
        best_fail: &mut Failure,
    ) -> bool {
        if *steps >= MAX_SHRINK_STEPS {
            return false;
        }
        *steps += 1;
        if let Err(f) = run_program(cand, mode)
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

    // Phase 1: Truncate right after the failing op index, then binary-search shortest prefix.
    if best_fail.op_index + 1 < best.ops.len() {
        let mut cand = best.clone();
        cand.ops.truncate(best_fail.op_index + 1);
        let _ = try_candidate(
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
        if try_candidate(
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

    // Phase 2: Delta-debug chunk removal, then single-op removal until fixpoint.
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
            if try_candidate(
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

    // Phase 3: Drop redundant writes inside remaining `Op::Epoch` batches.
    let mut op_idx = 0usize;
    while op_idx < best.ops.len() && steps < MAX_SHRINK_STEPS {
        if let Op::Epoch { writes, .. } = &best.ops[op_idx] {
            let mut w_idx = 0usize;
            let mut w_len = writes.len();
            while w_idx < w_len && w_len > 0 && steps < MAX_SHRINK_STEPS {
                let mut cand = best.clone();
                if let Op::Epoch {
                    writes: ref mut c_writes,
                    ..
                } = cand.ops[op_idx]
                {
                    c_writes.remove(w_idx);
                }
                if try_candidate(
                    &cand,
                    mode,
                    &target_sig,
                    &mut steps,
                    &mut best,
                    &mut best_fail,
                ) {
                    w_len -= 1;
                } else {
                    w_idx += 1;
                }
            }
        }
        op_idx += 1;
    }

    (best, best_fail)
}

pub(crate) fn parse_hex_seed(raw: &str) -> u64 {
    let trimmed = raw.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    u64::from_str_radix(hex, 16)
        .unwrap_or_else(|e| panic!("invalid hex RAMDB_MODEL_SEED {raw:?}: {e}"))
}

fn format_minimized_report(initial: &Failure, min_prog: &Program, min_fail: &Failure) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "model fuzzer failure: seed={:#018x} initial_op_index={} initial_lsn={} sig={}\n",
        initial.seed, initial.op_index, initial.lsn, initial.signature
    ));
    out.push_str(&format!("  initial op: {}\n", initial.op_desc));
    out.push_str(&format!("  initial msg: {}\n", initial.message));
    out.push_str(&format!(
        "minimized to {} ops (failing op_index={} lsn={} sig={}):\n",
        min_prog.ops.len(),
        min_fail.op_index,
        min_fail.lsn,
        min_fail.signature
    ));
    out.push_str(&format!("  config: {:?}\n", min_prog.swarm));
    for (i, op) in min_prog.ops.iter().enumerate() {
        out.push_str(&format!("  [{i}] {op:?}\n"));
    }
    out.push_str(&format!("  minimized msg: {}\n", min_fail.message));
    out.push_str(&format!(
        "repro: RAMDB_MODEL_SEED={:#x} cargo test -p ramdb --lib model_fuzz::model_based_op_fuzzer -- --nocapture\n",
        initial.seed
    ));
    out
}

#[test]
fn model_fuzzer_negative_control_catches_wrong_model_update() {
    let _io_lock = crate::os::fault::io_test_lock();
    let program = generate_program(0x1);
    let initial_fail = run_program(&program, ModelMode::BuggyTagModel)
        .expect_err("negative control must catch deliberately wrong model update");
    let expected_sig = initial_fail.signature.clone();
    let (minimized, min_fail) = shrink_program(&program, initial_fail, ModelMode::BuggyTagModel);
    assert!(
        minimized.ops.len() <= 2,
        "expected shrinker to minimize wrong-tag failure to <= 2 ops, got {} ops: {:?}",
        minimized.ops.len(),
        minimized.ops
    );
    assert_eq!(
        min_fail.signature, expected_sig,
        "shrinker must preserve the exact failing assertion signature"
    );
    assert!(
        min_fail.signature == "Database::get_tagged"
            || min_fail.signature == "Database::for_each_tagged",
        "expected tagged read mismatch signature in minimized failure, got: {}",
        min_fail.signature
    );
    // Confirm the exact same minimized program passes under the exact model.
    run_program(&minimized, ModelMode::Exact)
        .expect("minimized negative-control program must pass with exact model");
}

#[test]
fn model_based_op_fuzzer() {
    let _io_lock = crate::os::fault::io_test_lock();

    let iters_env = std::env::var("RAMDB_MODEL_ITERS").ok().map(|raw| {
        let parsed = raw
            .trim()
            .parse::<usize>()
            .unwrap_or_else(|e| panic!("invalid RAMDB_MODEL_ITERS {raw:?}: {e}"));
        assert!(parsed > 0, "RAMDB_MODEL_ITERS must be >= 1");
        parsed
    });

    let seeds: Vec<u64> = match std::env::var("RAMDB_MODEL_SEED") {
        Ok(raw) => {
            let start = parse_hex_seed(&raw);
            let count = iters_env.unwrap_or(1);
            (0..count as u64).map(|i| start.wrapping_add(i)).collect()
        }
        Err(_) => {
            let count = iters_env.unwrap_or(DEFAULT_ITERS);
            (1..=count as u64).collect()
        }
    };

    for seed in seeds {
        let program = generate_program(seed);
        if let Err(initial_fail) = run_program(&program, ModelMode::Exact) {
            eprintln!(
                "FAIL seed={:#018x} op_index={} lsn={} sig={} msg={}",
                initial_fail.seed,
                initial_fail.op_index,
                initial_fail.lsn,
                initial_fail.signature,
                initial_fail.message
            );
            let (minimized, min_fail) =
                shrink_program(&program, initial_fail.clone(), ModelMode::Exact);
            let report = format_minimized_report(&initial_fail, &minimized, &min_fail);
            eprintln!("{report}");
            panic!("{report}");
        }
    }
}
