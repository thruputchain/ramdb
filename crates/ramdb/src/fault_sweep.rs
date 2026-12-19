//! SQLite-style Nth-operation I/O fault sweeps for core `ramdb` and recovery.
//!
//! Systematically injects an I/O error at every `skip = 0, 1, 2, ...` across all hooked
//! filesystem operations (`open`, `read_dir`, `read`, `writev`, `set_len`, `sync_file`,
//! `rename`, `remove_file`, `sync_dir`, and on Linux `start_writeback`) in both one-shot and
//! persistent modes, plus torn partial writes (`ENOSPC`). After every injected fault, verifies
//! clean shutdown, lock release, exact recovery within `[acked_lsn, attempted_lsn]`, full
//! key/tag/value oracle equivalence, shard invariant audits, and clean post-recovery writes.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use crate::crash_sim::fresh_sim_dir;
use crate::error::Error;
use crate::format::{COMMIT_PAYLOAD_SIZE, FileHeader, FileKind, FrameHeader, FrameKind};
use crate::model_fuzz::TempDirGuard;
use crate::os::fault::{FaultGuard, FaultOpKind, FaultSpec};
use crate::siphash::TestHashSeedGuard;
use crate::{Config, Database};

type KvState = BTreeMap<Vec<u8>, (u8, Vec<u8>)>;

#[derive(Clone, Copy, Debug)]
struct SweepProfile {
    name: &'static str,
    persistent: bool,
    partial_write_bytes: Option<usize>,
    raw_os_error: i32,
}

const PROFILES: &[SweepProfile] = &[
    SweepProfile {
        name: "one_shot_eio",
        persistent: false,
        partial_write_bytes: None,
        raw_os_error: libc::EIO,
    },
    SweepProfile {
        name: "persistent_eio",
        persistent: true,
        partial_write_bytes: None,
        raw_os_error: libc::EIO,
    },
    SweepProfile {
        name: "one_shot_enospc_partial_hdr",
        persistent: false,
        partial_write_bytes: Some(13),
        raw_os_error: libc::ENOSPC,
    },
    SweepProfile {
        name: "one_shot_enospc_partial_payload",
        persistent: false,
        partial_write_bytes: Some(40),
        raw_os_error: libc::ENOSPC,
    },
];

fn sweep_cfg() -> Config {
    Config {
        initial_buckets: 32,
        lock_shards: 4,
        // Single write head keeps chunk framing and WAL rollover sizes 100% deterministic.
        write_heads: 1,
        wal_file_threshold: 512,
        wal_write_ahead_bytes: 0,
        collect_sync_stats: true,
        full_fsync: false,
        recovery_threads: 1,
        ..Config::default()
    }
}

fn copy_dir_files(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).expect("create dst dir");
    for entry in fs::read_dir(src).expect("read src dir") {
        let entry = entry.expect("dir entry");
        let name = entry.file_name();
        if name == "LOCK" {
            continue;
        }
        if entry.file_type().expect("file_type").is_file() {
            fs::copy(entry.path(), dst.join(name)).expect("copy fixture file");
        }
    }
}

/// Snapshot all regular files in `dir` (including `LOCK`) for strict read-only immutability checks.
fn snapshot_dir_bytes(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    for entry in fs::read_dir(dir).expect("read dir") {
        let entry = entry.expect("dir entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        if entry.file_type().expect("file_type").is_file() {
            out.insert(name, fs::read(entry.path()).expect("read file"));
        }
    }
    out
}

fn db_state(db: &Database) -> KvState {
    let mut out = KvState::new();
    db.for_each_tagged(|k, t, v| {
        let prev = out.insert(k.to_vec(), (t, v.to_vec()));
        assert!(prev.is_none(), "duplicate key visited during scan");
    });
    out
}

fn retry_interrupted_creation(dir: &Path, cfg: &Config, skip: usize, op: Option<FaultOpKind>) {
    // The first ancestor sync can fail before mkdir. Verification requires a directory.
    if skip == 0 && op == Some(FaultOpKind::SyncDir) {
        assert!(!dir.try_exists().unwrap());
        drop(Database::open(dir, cfg.clone()).unwrap());
    }
}

fn verify_recovered_db(
    dir: &Path,
    cfg: &Config,
    valid_states: &[(u64, &KvState)],
    ctx: &str,
) -> std::result::Result<u64, String> {
    let report = Database::verify_recoverable(dir, cfg)
        .map_err(|e| format!("{ctx}: verify_recoverable failed after fault: {e:?}"))?;
    let expected = valid_states
        .iter()
        .find(|(lsn, _)| *lsn == report.loaded_lsn)
        .map(|(_, st)| *st)
        .ok_or_else(|| {
            let allowed: Vec<u64> = valid_states.iter().map(|(l, _)| *l).collect();
            format!(
                "{ctx}: recovered LSN {} not in allowed set {allowed:?} (report={report:?})",
                report.loaded_lsn
            )
        })?;

    let mut db = Database::open(dir, cfg.clone())
        .map_err(|e| format!("{ctx}: reopen after fault failed: {e:?}"))?;
    if db.stats().current_lsn != report.loaded_lsn {
        return Err(format!(
            "{ctx}: reopen LSN {} != verify_recoverable LSN {}",
            db.stats().current_lsn,
            report.loaded_lsn
        ));
    }
    db.debug_assert_invariants();

    let got = db_state(&db);
    if got != *expected {
        return Err(format!(
            "{ctx}: state mismatch at recovered LSN {} (got {} keys, expected {} keys)",
            report.loaded_lsn,
            got.len(),
            expected.len()
        ));
    }

    // Verify recovered DB can continue committing cleanly and passes strict verification.
    let post_key = b"__post_fault_probe__".to_vec();
    let post_val = b"post-fault-ok".to_vec();
    db.put_tagged(&post_key, 42, &post_val)
        .map_err(|e| format!("{ctx}: post-recovery put failed: {e:?}"))?;
    let next_lsn = db
        .sync()
        .map_err(|e| format!("{ctx}: post-recovery sync failed: {e:?}"))?;
    if next_lsn != report.loaded_lsn + 1 {
        return Err(format!(
            "{ctx}: post-recovery sync LSN {next_lsn} != {}",
            report.loaded_lsn + 1
        ));
    }
    db.debug_assert_invariants();
    drop(db);

    let verified = Database::verify_with_config(dir, cfg)
        .map_err(|e| format!("{ctx}: strict verify after post-recovery write failed: {e:?}"))?;
    if verified != next_lsn {
        return Err(format!("{ctx}: strict verify LSN {verified} != {next_lsn}"));
    }

    let reopened = Database::open(dir, cfg.clone())
        .map_err(|e| format!("{ctx}: second reopen failed: {e:?}"))?;
    if reopened.get_tagged(&post_key) != Some((42, post_val)) {
        return Err(format!("{ctx}: post-recovery write missing on reopen"));
    }
    reopened.debug_assert_invariants();
    Ok(report.loaded_lsn)
}

#[test]
fn fault_sweep_write_snapshot_cleanup_one_shot_and_persistent() {
    let guard = FaultGuard::disarmed();
    let _hash_guard = TestHashSeedGuard::install(0x1111_2222_3333_4444);
    let cfg = sweep_cfg();

    // Build exact expected states for every epoch in the workload.
    let s0 = KvState::new();
    let mut s1 = KvState::new();
    s1.insert(b"k1".to_vec(), (0, vec![0x11; 600]));
    s1.insert(b"k2".to_vec(), (7, vec![0x22; 40]));

    // Epoch 2 stays strictly below `wal_file_threshold` (512 B) so `sync_and_snapshot` commits
    // to `1.log` without triggering a concurrent WAL rollover against `ramdb-snap`, keeping the
    // global op sequence deterministic across every `skip` step.
    let mut s2 = s1.clone();
    s2.insert(b"k1".to_vec(), (9, vec![0x33; 32]));
    s2.insert(b"k3".to_vec(), (0, vec![0x44; 48]));

    let mut s3 = s2.clone();
    s3.remove(b"k2".as_slice());
    s3.insert(b"k4".to_vec(), (11, vec![0x55; 100]));

    let mut total_steps = 0usize;

    for profile in PROFILES {
        let mut profile_fired_mask = 0u16;
        let mut snapshot_faults_seen = 0usize;
        let mut snapshot_sync_dir_fault_seen = false;
        let mut skip = 0usize;
        loop {
            let dir = TempDirGuard(fresh_sim_dir("fault-sweep-write"));
            guard.set(Some(FaultSpec::FailNth {
                skip,
                persistent: profile.persistent,
                partial_write_bytes: profile.partial_write_bytes,
                raw_os_error: profile.raw_os_error,
            }));

            let mut valid_states: Vec<(u64, &KvState)> = vec![(0, &s0)];
            let mut failed_op_seen = false;

            'workload: {
                let mut db = match Database::open(&dir.0, cfg.clone()) {
                    Ok(db) => db,
                    Err(Error::Io(_)) => {
                        failed_op_seen = true;
                        break 'workload;
                    }
                    Err(e) => panic!(
                        "profile={} skip={skip}: unexpected non-Io open error: {e:?}",
                        profile.name
                    ),
                };
                let reader = db.reader();
                let view0 = reader.snapshot();
                assert_eq!(view0.lsn(), 0);

                // Epoch 1: exceeds wal_file_threshold (512 B) to force WAL rollover 0.log -> 1.log.
                for res in [
                    db.put(b"k1", &[0x11; 600]),
                    db.put_tagged(b"k2", 7, &[0x22; 40]),
                ] {
                    match res {
                        Ok(()) => {}
                        Err(Error::Io(_)) => {
                            assert_eq!(reader.get_tagged(b"k1"), None);
                            assert_eq!(view0.get_tagged(b"k1"), None);
                            failed_op_seen = true;
                            break 'workload;
                        }
                        Err(e) => panic!(
                            "profile={} skip={skip}: unexpected non-Io epoch 1 write error: {e:?}",
                            profile.name
                        ),
                    }
                }
                assert_eq!(reader.get_tagged(b"k1"), None);
                valid_states = vec![(0, &s0), (1, &s1)];
                match db.sync() {
                    Ok(lsn) => {
                        assert_eq!(lsn, 1);
                        valid_states = vec![(1, &s1)];
                        assert_eq!(reader.get_tagged(b"k2"), Some((7, vec![0x22; 40])));
                    }
                    Err(Error::Io(_)) => {
                        assert_eq!(reader.get_tagged(b"k1"), None);
                        assert_eq!(view0.get_tagged(b"k1"), None);
                        failed_op_seen = true;
                        break 'workload;
                    }
                    Err(e) => panic!(
                        "profile={} skip={skip}: unexpected epoch 1 sync error: {e:?}",
                        profile.name
                    ),
                }
                db.wait_for_background_idle();

                // Epoch 2: small commit (< 512 B, no concurrent rollover) + online snapshot `2.snap`
                // + cleanup removing superseded `0.log`.
                for res in [
                    db.put_tagged(b"k1", 9, &[0x33; 32]),
                    db.put(b"k3", &[0x44; 48]),
                ] {
                    match res {
                        Ok(()) => {}
                        Err(Error::Io(_)) => {
                            assert_eq!(reader.get_tagged(b"k3"), None);
                            failed_op_seen = true;
                            break 'workload;
                        }
                        Err(e) => panic!(
                            "profile={} skip={skip}: unexpected non-Io epoch 2 write error: {e:?}",
                            profile.name
                        ),
                    }
                }
                valid_states = vec![(1, &s1), (2, &s2)];
                match db.sync_and_snapshot() {
                    Ok((lsn, snap)) => {
                        assert_eq!(lsn, 2);
                        valid_states = vec![(2, &s2)];
                        if let Err(e) = snap.wait() {
                            assert!(
                                matches!(e, Error::Io(_)),
                                "profile={} skip={skip}: unexpected snapshot error: {e:?}",
                                profile.name
                            );
                            // Snapshot failed, but epoch 2 committed; view, flag, snapshot
                            // coverage, and pre-snapshot WAL (`0.log`) must remain intact.
                            assert!(!db.stats().snapshot_in_progress);
                            assert_eq!(db.stats().active_read_views, 1);
                            assert_eq!(
                                db.stats().max_snapshot_end_lsn,
                                0,
                                "profile={} skip={skip}: failed snapshot advanced max_snapshot_end_lsn",
                                profile.name
                            );
                            assert!(
                                dir.0.join("0.log").is_file(),
                                "profile={} skip={skip}: failed snapshot deleted pre-snapshot 0.log",
                                profile.name
                            );
                            if guard.first_fired_op() == Some(FaultOpKind::SyncDir) {
                                snapshot_sync_dir_fault_seen = true;
                            }
                            snapshot_faults_seen += 1;
                            failed_op_seen = true;
                            break 'workload;
                        }
                    }
                    Err(Error::Io(_)) => {
                        assert_eq!(reader.get_tagged(b"k3"), None);
                        failed_op_seen = true;
                        break 'workload;
                    }
                    Err(e) => panic!(
                        "profile={} skip={skip}: unexpected epoch 2 sync_and_snapshot error: {e:?}",
                        profile.name
                    ),
                }
                db.wait_for_background_idle();

                // Epoch 3: remove + put_tagged after snapshot and WAL cleanup.
                for res in [db.remove(b"k2"), db.put_tagged(b"k4", 11, &[0x55; 100])] {
                    match res {
                        Ok(()) => {}
                        Err(Error::Io(_)) => {
                            assert_eq!(reader.get_tagged(b"k4"), None);
                            failed_op_seen = true;
                            break 'workload;
                        }
                        Err(e) => panic!(
                            "profile={} skip={skip}: unexpected non-Io epoch 3 write error: {e:?}",
                            profile.name
                        ),
                    }
                }
                valid_states = vec![(2, &s2), (3, &s3)];
                match db.sync() {
                    Ok(lsn) => {
                        assert_eq!(lsn, 3);
                        valid_states = vec![(3, &s3)];
                        assert_eq!(reader.get_tagged(b"k2"), None);
                        assert_eq!(reader.get_tagged(b"k4"), Some((11, vec![0x55; 100])));
                    }
                    Err(Error::Io(_)) => {
                        assert_eq!(reader.get_tagged(b"k4"), None);
                        failed_op_seen = true;
                        break 'workload;
                    }
                    Err(e) => panic!(
                        "profile={} skip={skip}: unexpected epoch 3 sync error: {e:?}",
                        profile.name
                    ),
                }
                db.wait_for_background_idle();
            }

            let fired = guard.fired_count();
            let first_op = guard.first_fired_op();
            let foreground_fault_fired = guard.foreground_fault_fired();
            let best_effort_mask = guard.best_effort_op_mask();
            let seen_ops = guard.ops_seen();
            if let Some(op) = first_op {
                profile_fired_mask |= op.bit();
            }
            guard.set(None);

            let ctx = format!(
                "profile={} skip={skip} fired={fired} first_op={first_op:?} fg_fired={foreground_fault_fired} be_mask=0x{best_effort_mask:x} ops_seen={seen_ops} failed_op_seen={failed_op_seen}",
                profile.name
            );
            // Every fault outside the two audited best-effort background cleanup paths
            // (`Inner::cleanup_and_refresh_oldest` after a durable snapshot and
            // `background_loop`'s `total_wal_bytes` size check) MUST surface as `Error::Io`.
            const ALLOWED_BEST_EFFORT_OPS: u16 = FaultOpKind::ReadDir.bit()
                | FaultOpKind::RemoveFile.bit()
                | FaultOpKind::SyncDir.bit();
            assert_eq!(
                best_effort_mask & !ALLOWED_BEST_EFFORT_OPS,
                0,
                "{ctx}: unexpected op marked as best-effort cleanup"
            );
            if foreground_fault_fired {
                assert!(
                    failed_op_seen,
                    "{ctx}: foreground fault on {first_op:?} fired without surfacing Error::Io"
                );
            }
            retry_interrupted_creation(&dir.0, &cfg, skip, first_op);
            verify_recovered_db(&dir.0, &cfg, &valid_states, &ctx)
                .unwrap_or_else(|e| panic!("{e}"));

            total_steps += 1;
            if fired == 0 {
                assert!(
                    !failed_op_seen,
                    "{ctx}: workload failed even though no fault fired"
                );
                break;
            }
            skip += 1;
            assert!(
                skip < 512,
                "profile={}: fault sweep did not terminate within 512 steps",
                profile.name
            );
        }

        // Every profile must inject faults into the snapshot thread (including post-rename
        // directory sync) and across every write/cleanup op kind.
        assert!(
            snapshot_faults_seen >= 5,
            "profile={}: expected >= 5 snapshot-path faults (open, write, sync_file, rename, sync_dir), got {snapshot_faults_seen}",
            profile.name
        );
        assert!(
            snapshot_sync_dir_fault_seen,
            "profile={}: snapshot post-rename sync_dir fault never observed in snap.wait()",
            profile.name
        );
        for required in [
            FaultOpKind::Open,
            FaultOpKind::ReadDir,
            FaultOpKind::Write,
            FaultOpKind::SyncFile,
            FaultOpKind::SyncDir,
            FaultOpKind::Rename,
            FaultOpKind::RemoveFile,
        ] {
            assert!(
                (profile_fired_mask & required.bit()) != 0,
                "profile={}: write/snapshot/cleanup sweep never injected fault on {required:?} (mask={profile_fired_mask:#06x})",
                profile.name
            );
        }
    }

    assert!(
        total_steps > 80,
        "expected substantial fault sweep coverage"
    );
}

/// Nth-op sweep over the early-writeback path (Linux only). The shared write sweep above uses
/// write-ahead 0, tiny values and a 512 B rollover, so it never reaches a whole page; this one
/// writes each 4 KiB chunk on the write-ahead path and crosses page boundaries every epoch.
#[cfg(target_os = "linux")]
#[test]
fn fault_sweep_early_writeback_one_shot_and_persistent() {
    const CHUNK_WIRE_BYTES: u64 = crate::format::FRAME_HEADER_SIZE as u64 + 4096;
    let guard = FaultGuard::disarmed();
    let _hash_guard = TestHashSeedGuard::install(0x5555_6666_7777_8888);
    let page = crate::os::page_size();
    let cfg = Config {
        wal_file_threshold: 1 << 30,
        wal_write_ahead_bytes: 4096,
        wal_writeback_bytes: page as usize,
        ..sweep_cfg()
    };
    let chunks = (2 * page).div_ceil(CHUNK_WIRE_BYTES) + 1;
    let value = vec![0xA5; 4096 - 16];
    let epoch_keys = |first: u64| (first..first + chunks).map(|k| k.to_le_bytes().to_vec());

    let s0 = KvState::new();
    let mut s1 = s0.clone();
    for k in epoch_keys(0) {
        s1.insert(k, (0, value.clone()));
    }
    let mut s2 = s1.clone();
    for k in epoch_keys(1000) {
        s2.insert(k, (0, value.clone()));
    }
    let epochs = [(1u64, 0u64, &s0, &s1), (2, 1000, &s1, &s2)];

    let mut total_steps = 0usize;
    for profile in PROFILES {
        let mut profile_fired_mask = 0u16;
        let mut runtime_writeback_fired = false;
        let mut skip = 0usize;
        loop {
            let dir = TempDirGuard(fresh_sim_dir("fault-sweep-writeback"));
            guard.set(Some(FaultSpec::FailNth {
                skip,
                persistent: profile.persistent,
                partial_write_bytes: profile.partial_write_bytes,
                raw_os_error: profile.raw_os_error,
            }));

            let mut valid_states: Vec<(u64, &KvState)> = vec![(0, &s0)];
            let mut failed_op_seen = false;
            'workload: {
                let mut db = match Database::open(&dir.0, cfg.clone()) {
                    Ok(db) => db,
                    Err(Error::Io(_)) => {
                        failed_op_seen = true;
                        break 'workload;
                    }
                    Err(e) => panic!("profile={} skip={skip}: open error: {e:?}", profile.name),
                };
                for (lsn, first_key, before, after) in epochs {
                    let epoch = db.begin_epoch();
                    let mut w = epoch.writer();
                    for k in epoch_keys(first_key) {
                        match w.put(&k, &value) {
                            Ok(()) => epoch.wait_for_wal_idle(),
                            Err(Error::Io(_)) => {
                                failed_op_seen = true;
                                break 'workload;
                            }
                            Err(e) => {
                                panic!("profile={} skip={skip}: put error: {e:?}", profile.name)
                            }
                        }
                    }
                    valid_states = vec![(lsn - 1, before), (lsn, after)];
                    match epoch.sync() {
                        Ok(got) => {
                            assert_eq!(got, lsn);
                            valid_states = vec![(lsn, after)];
                        }
                        Err(Error::Io(_)) => {
                            // A one-shot `fdatasync` fault truncates the commit back, so it must
                            // not survive recovery. Other faults may leave it replayable. A
                            // runtime writeback fault alone never fails the commit.
                            let first = guard.first_fired_op();
                            if !profile.persistent && first == Some(FaultOpKind::SyncFile) {
                                valid_states = vec![(lsn - 1, before)];
                            }
                            failed_op_seen = true;
                            break 'workload;
                        }
                        Err(e) => panic!("profile={} skip={skip}: sync error: {e:?}", profile.name),
                    }
                }
            }

            let fired = guard.fired_count();
            let first_op = guard.first_fired_op();
            let foreground_fault_fired = guard.foreground_fault_fired();
            let best_effort_mask = guard.best_effort_op_mask();
            if let Some(op) = first_op {
                profile_fired_mask |= op.bit();
            }
            runtime_writeback_fired |= best_effort_mask != 0;
            guard.set(None);
            let ctx = format!(
                "profile={} skip={skip} fired={fired} first_op={first_op:?} failed_op_seen={failed_op_seen}",
                profile.name
            );
            assert_eq!(
                best_effort_mask & !FaultOpKind::Writeback.bit(),
                0,
                "{ctx}: only the writeback thread may absorb a fault"
            );
            if foreground_fault_fired {
                assert!(
                    failed_op_seen,
                    "{ctx}: fault fired without surfacing Error::Io"
                );
            } else if fired > 0 {
                assert!(
                    !failed_op_seen,
                    "{ctx}: a writeback-thread fault alone failed the workload"
                );
            }
            retry_interrupted_creation(&dir.0, &cfg, skip, first_op);
            verify_recovered_db(&dir.0, &cfg, &valid_states, &ctx)
                .unwrap_or_else(|e| panic!("{e}"));

            total_steps += 1;
            if fired == 0 {
                assert!(
                    !failed_op_seen,
                    "{ctx}: workload failed although no fault fired"
                );
                break;
            }
            skip += 1;
            assert!(
                skip < 512,
                "profile={}: sweep did not terminate",
                profile.name
            );
        }
        for required in [
            FaultOpKind::Write,
            FaultOpKind::Writeback,
            FaultOpKind::SyncFile,
        ] {
            assert!(
                profile_fired_mask & required.bit() != 0,
                "profile={}: never injected a fault on {required:?} (mask={profile_fired_mask:#06x})",
                profile.name
            );
        }
        assert!(
            runtime_writeback_fired,
            "profile={}: never injected a fault on the writeback thread",
            profile.name
        );
    }
    assert!(
        total_steps > 20,
        "expected substantial writeback sweep coverage"
    );
}

/// Build four deterministic recovery fixtures from the same committed history (LSNs 0..=5):
/// - `2.snap` (LSN 2), `1.log` (containing commits 1->2, 2->3, and 3->4 so `open_truncate(3)`
///   must truncate `1.log` in-place via `SetLen`), `4.log` (containing commit 4->5 so
///   `open_truncate(3)` must also unlink `4.log`), and `4.snap` (so `open_truncate(3)` also
///   unlinks a snapshot `> target_lsn` in `discard_from` Phase 2, while `min_retained_lsn = Some(2)`
///   retains `2.snap` + `1.log` for rollback to LSN 3).
/// - `clean`: clean files (for strict `Database::verify_with_config`),
/// - `torn_tail`: final WAL ends with uncommitted DataChunk + truncated Commit header + stale `.snap.tmp`,
/// - `zero_header_corrupt_tail`: final WAL ends with a 16-byte all-zero frame header followed by
///   non-zero bytes (exercising both `rest_is_zero` and `has_valid_commit_after` under read faults),
/// - `torn_rollover`: clean WALs + truncated 10-byte trailing rollover `5.log` + stale `.snap.tmp`.
#[allow(clippy::type_complexity)]
fn build_recovery_fixtures(
    cfg: &Config,
) -> (
    TempDirGuard,
    TempDirGuard,
    TempDirGuard,
    TempDirGuard,
    KvState,
    KvState,
    KvState,
) {
    let clean = TempDirGuard(fresh_sim_dir("fault-sweep-clean"));
    let mut build_cfg = cfg.clone();
    build_cfg.min_retained_lsn = Some(2);
    let (s3, s4, s5) = {
        let mut db = Database::open(&clean.0, build_cfg.clone()).unwrap();
        // Epoch 1 (> 512 B): rolls `0.log` -> `1.log`.
        db.put(b"a", &[0x01; 600]).unwrap();
        db.put_tagged(b"b", 3, b"beta").unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        db.wait_for_background_idle();

        // Epoch 2 (< 512 B in `1.log`): snapshot `2.snap`.
        db.put_tagged(b"a", 5, b"alpha-v2").unwrap();
        let (lsn2, snap2) = db.sync_and_snapshot().unwrap();
        assert_eq!(lsn2, 2);
        snap2.wait().unwrap();
        db.wait_for_background_idle();

        // Epoch 3 (< 512 B, still in `1.log`).
        db.put_tagged(b"d", 7, &[0x03; 60]).unwrap();
        db.remove(b"b").unwrap();
        assert_eq!(db.sync().unwrap(), 3);
        let s3 = db_state(&db);

        // Epoch 4 (pushes `1.log` past 512 B -> rolls to `4.log`, then snapshots `4.snap`).
        db.put_tagged(b"e", 9, &[0x04; 350]).unwrap();
        db.put_tagged(b"a", 11, b"alpha-v4").unwrap();
        let (lsn4, snap4) = db.sync_and_snapshot().unwrap();
        assert_eq!(lsn4, 4);
        snap4.wait().unwrap();
        let s4 = db_state(&db);
        db.wait_for_background_idle();

        // Epoch 5 (in `4.log`).
        db.put_tagged(b"f", 13, &[0x05; 80]).unwrap();
        assert_eq!(db.sync().unwrap(), 5);
        let s5 = db_state(&db);
        db.wait_for_background_idle();
        (s3, s4, s5)
    };

    // Assert the exact fixture WAL + snapshot layout so rollback coverage cannot silently drift.
    let (snaps, wals) = crate::recovery::list_db_files(&clean.0).unwrap();
    let snap_lsns: Vec<u64> = snaps.iter().map(|s| s.end_lsn).collect();
    let wal_lsns: Vec<u64> = wals.iter().map(|w| w.begin_lsn).collect();
    assert_eq!(
        snap_lsns,
        vec![2, 4],
        "expected snapshots [2, 4] in rollback fixture"
    );
    assert_eq!(
        wal_lsns,
        vec![1, 4],
        "expected WALs [1, 4] so open_truncate(3) both unlinks 4.log/4.snap and truncates 1.log"
    );

    // Fixture 1: torn tail on the final WAL file (`4.log`) + stale temp snapshot.
    let torn_tail = TempDirGuard(fresh_sim_dir("fault-sweep-torn-tail"));
    copy_dir_files(&clean.0, &torn_tail.0);
    {
        let wal_path = torn_tail.0.join("4.log");
        let raw_wal = fs::read(&wal_path).unwrap();
        let file_salt = FileHeader::decode(
            raw_wal[..crate::format::FILE_HEADER_SIZE]
                .try_into()
                .unwrap(),
        )
        .unwrap()
        .file_salt;
        let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
        let payload = b"uncommitted-chunk-payload";
        let hdr = FrameHeader {
            kind: FrameKind::DataChunk,
            payload_len: payload.len() as u32,
            payload_crc: crate::crc32c::crc32c(payload),
        }
        .encode(file_salt);
        f.write_all(&hdr).unwrap();
        f.write_all(payload).unwrap();
        // Partial next Commit frame header (7 bytes, payload_len = COMMIT_PAYLOAD_SIZE).
        f.write_all(&[
            FrameKind::Commit as u8,
            0,
            0,
            0,
            COMMIT_PAYLOAD_SIZE as u8,
            0,
            0,
        ])
        .unwrap();
        f.sync_all().unwrap();
    }
    fs::write(torn_tail.0.join("__99.snap.tmp"), b"stale-tmp-snapshot").unwrap();

    // Fixture 2: 16-byte all-zero frame header + non-zero trailing bytes on `4.log`, forcing
    // `load_wal_file` through both `rest_is_zero` and `has_valid_commit_after`.
    let zero_hdr_corrupt = TempDirGuard(fresh_sim_dir("fault-sweep-zero-hdr-corrupt"));
    copy_dir_files(&clean.0, &zero_hdr_corrupt.0);
    {
        let mut f = OpenOptions::new()
            .append(true)
            .open(zero_hdr_corrupt.0.join("4.log"))
            .unwrap();
        f.write_all(&[0u8; crate::format::FRAME_HEADER_SIZE])
            .unwrap();
        f.write_all(&[0xDE; 48]).unwrap();
        f.sync_all().unwrap();
    }
    fs::write(zero_hdr_corrupt.0.join("__97.snap.tmp"), b"stale-tmp-zero").unwrap();

    // Fixture 3: truncated trailing rollover header (`5.log`, 10 bytes) + stale temp snapshot.
    let torn_rollover = TempDirGuard(fresh_sim_dir("fault-sweep-torn-rollover"));
    copy_dir_files(&clean.0, &torn_rollover.0);
    let rollover_hdr = FileHeader {
        kind: FileKind::Wal,
        begin_lsn: 5,
        file_salt: 0x0102_0304_0506_0708,
    }
    .encode();
    fs::write(torn_rollover.0.join("5.log"), &rollover_hdr[..10]).unwrap();
    fs::write(
        torn_rollover.0.join("__98.snap.tmp"),
        b"stale-tmp-snapshot-2",
    )
    .unwrap();

    (
        clean,
        torn_tail,
        zero_hdr_corrupt,
        torn_rollover,
        s3,
        s4,
        s5,
    )
}

#[test]
fn fault_sweep_recovery_and_open_truncate_one_shot_and_persistent() {
    let guard = FaultGuard::disarmed();
    let _hash_guard = TestHashSeedGuard::install(0xAAAA_BBBB_CCCC_DDDD);
    let cfg = sweep_cfg();

    let (
        clean_fixture,
        torn_tail_fixture,
        zero_hdr_corrupt_fixture,
        torn_rollover_fixture,
        s3,
        s4,
        s5,
    ) = build_recovery_fixtures(&cfg);

    let mut open_fired_mask = 0u16;

    // 1. Writable Database::open recovery sweep (one-shot and persistent EIO) across torn-tail,
    //    zero-header corrupt tail (`rest_is_zero` + `has_valid_commit_after`), and torn-rollover
    //    fixtures. Every injected fault must propagate `Error::Io`.
    for (label, fixture) in [
        ("torn_tail", &torn_tail_fixture),
        ("zero_hdr_corrupt", &zero_hdr_corrupt_fixture),
        ("torn_rollover", &torn_rollover_fixture),
    ] {
        let initial_wal4_len = fs::metadata(fixture.0.join("4.log")).unwrap().len();
        for persistent in [false, true] {
            let mut skip = 0usize;
            loop {
                let work = TempDirGuard(fresh_sim_dir("fault-sweep-open"));
                copy_dir_files(&fixture.0, &work.0);
                guard.set(Some(FaultSpec::FailNth {
                    skip,
                    persistent,
                    partial_write_bytes: None,
                    raw_os_error: libc::EIO,
                }));

                let res = Database::open(&work.0, cfg.clone());
                let fired = guard.fired_count();
                let first_op = guard.first_fired_op();
                if let Some(op) = first_op {
                    open_fired_mask |= op.bit();
                }
                guard.set(None);

                match res {
                    Ok(db) => {
                        assert_eq!(
                            fired, 0,
                            "open ({label}) swallowed injected fault (persistent={persistent} skip={skip} op={first_op:?})"
                        );
                        assert_eq!(db.stats().current_lsn, 5);
                        assert_eq!(db_state(&db), s5);
                        db.debug_assert_invariants();
                        drop(db);
                    }
                    Err(Error::Io(_)) => {
                        assert!(
                            fired > 0,
                            "open ({label}) returned Io without injected fault (persistent={persistent} skip={skip})"
                        );
                        if first_op == Some(FaultOpKind::Read) {
                            // A read fault during WAL scan or corruption classification must fail
                            // before truncating the final WAL file.
                            assert_eq!(
                                fs::metadata(work.0.join("4.log")).unwrap().len(),
                                initial_wal4_len,
                                "open ({label}) truncated 4.log despite Read fault (persistent={persistent} skip={skip})"
                            );
                        }
                    }
                    Err(e) => panic!(
                        "open ({label}) returned unexpected non-Io error under fault (persistent={persistent} skip={skip} op={first_op:?}): {e:?}"
                    ),
                }

                let ctx = format!(
                    "open-recovery label={label} persistent={persistent} skip={skip} op={first_op:?}"
                );
                verify_recovered_db(&work.0, &cfg, &[(5, &s5)], &ctx)
                    .unwrap_or_else(|e| panic!("{e}"));

                if fired == 0 {
                    break;
                }
                skip += 1;
                assert!(skip < 512, "open recovery sweep exceeded 512 ops");
            }
        }
    }

    // 2. At LSN 3, rollback unlinks 4.snap and 4.log and truncates 1.log.
    // At LSN 4, it loads 4.snap and must also read the retained 2.snap.
    let mut truncate_fired_mask = 0u16;
    let states = [(3, &s3), (4, &s4), (5, &s5)];
    for (candidates, persistent) in [
        (&states[..], false),
        (&states[..], true),
        (&states[1..], false),
        (&states[1..], true),
    ] {
        let (target, expected) = candidates[0];
        let mut skip = 0usize;
        loop {
            let work = TempDirGuard(fresh_sim_dir("fault-sweep-trunc"));
            copy_dir_files(&torn_tail_fixture.0, &work.0);
            guard.set(Some(FaultSpec::FailNth {
                skip,
                persistent,
                partial_write_bytes: None,
                raw_os_error: libc::EIO,
            }));

            let res = Database::open_truncate(&work.0, target, cfg.clone());
            let fired = guard.fired_count();
            let first_op = guard.first_fired_op();
            if let Some(op) = first_op {
                truncate_fired_mask |= op.bit();
            }
            guard.set(None);

            let valid: &[(u64, &KvState)] = match res {
                Ok(db) => {
                    assert_eq!(
                        fired, 0,
                        "open_truncate swallowed injected fault (persistent={persistent} skip={skip} op={first_op:?})"
                    );
                    assert_eq!(db.stats().current_lsn, target);
                    assert_eq!(&db_state(&db), expected);
                    db.debug_assert_invariants();
                    drop(db);
                    &candidates[..1]
                }
                Err(Error::Io(_)) => {
                    assert!(
                        fired > 0,
                        "open_truncate returned Io without injected fault (persistent={persistent} skip={skip})"
                    );
                    if matches!(first_op, Some(FaultOpKind::Read)) {
                        // All history reads must finish before the first deletion.
                        &states[2..]
                    } else {
                        candidates
                    }
                }
                Err(e) => panic!(
                    "open_truncate returned unexpected non-Io error (persistent={persistent} skip={skip} op={first_op:?}): {e:?}"
                ),
            };

            let ctx = format!(
                "open_truncate({target}) persistent={persistent} skip={skip} op={first_op:?}"
            );
            verify_recovered_db(&work.0, &cfg, valid, &ctx).unwrap_or_else(|e| panic!("{e}"));

            if fired == 0 {
                break;
            }
            skip += 1;
            assert!(skip < 512, "open_truncate sweep exceeded 512 ops");
        }
    }

    // 3. Read-only verify / verify_recoverable / open_at_lsn sweep: every injected fault MUST
    //    propagate as `Error::Io`, and disk contents (including absence of `LOCK`) must stay
    //    byte-for-byte identical.
    let mut ro_fired_mask = 0u16;
    let ro_cases: [(&str, &Path); 4] = [
        ("verify_strict", &clean_fixture.0),
        ("verify_recoverable", &torn_tail_fixture.0),
        ("verify_recoverable_zero_hdr", &zero_hdr_corrupt_fixture.0),
        ("open_at_lsn", &torn_tail_fixture.0),
    ];
    for (mode, dir) in ro_cases {
        let before_bytes = snapshot_dir_bytes(dir);
        for persistent in [false, true] {
            let mut skip = 0usize;
            loop {
                guard.set(Some(FaultSpec::FailNth {
                    skip,
                    persistent,
                    partial_write_bytes: None,
                    raw_os_error: libc::EIO,
                }));

                let res: crate::Result<()> = match mode {
                    "verify_strict" => Database::verify_with_config(dir, &cfg).map(|lsn| {
                        assert_eq!(lsn, 5);
                    }),
                    "verify_recoverable" | "verify_recoverable_zero_hdr" => {
                        Database::verify_recoverable(dir, &cfg).map(|rep| {
                            assert_eq!(rep.loaded_lsn, 5);
                            assert!(rep.torn_tail_bytes > 0);
                        })
                    }
                    "open_at_lsn" => Database::open_at_lsn(dir, 3, cfg.clone()).map(|ro| {
                        assert_eq!(ro.loaded_lsn(), 3);
                        let mut got = KvState::new();
                        ro.for_each_tagged(|k, t, v| {
                            got.insert(k.to_vec(), (t, v.to_vec()));
                        });
                        assert_eq!(got, s3);
                        ro.debug_assert_invariants();
                    }),
                    _ => unreachable!(),
                };
                let fired = guard.fired_count();
                let first_op = guard.first_fired_op();
                if let Some(op) = first_op {
                    ro_fired_mask |= op.bit();
                }
                guard.set(None);

                match res {
                    Ok(()) => assert_eq!(
                        fired, 0,
                        "read-only {mode} swallowed injected fault (persistent={persistent} skip={skip} op={first_op:?})"
                    ),
                    Err(Error::Io(_)) => assert!(fired > 0),
                    Err(e) => panic!(
                        "read-only {mode} returned non-Io error (persistent={persistent} skip={skip} op={first_op:?}): {e:?}"
                    ),
                }

                assert_eq!(
                    snapshot_dir_bytes(dir),
                    before_bytes,
                    "read-only {mode} mutated disk files (persistent={persistent} skip={skip})"
                );

                if fired == 0 {
                    break;
                }
                skip += 1;
                assert!(skip < 512, "read-only recovery sweep exceeded 512 ops");
            }
        }
    }

    // Assert per-sweep op-kind coverage independently so one sweep cannot mask gaps in another.
    for required in [
        FaultOpKind::ReadDir,
        FaultOpKind::Open,
        FaultOpKind::Read,
        FaultOpKind::SetLen,
        FaultOpKind::SyncFile,
        FaultOpKind::RemoveFile,
        FaultOpKind::SyncDir,
    ] {
        assert!(
            (open_fired_mask & required.bit()) != 0,
            "open recovery sweep never injected fault on {required:?} (mask={open_fired_mask:#06x})"
        );
        assert!(
            (truncate_fired_mask & required.bit()) != 0,
            "open_truncate sweep never injected fault on {required:?} (mask={truncate_fired_mask:#06x})"
        );
    }
    for required in [FaultOpKind::ReadDir, FaultOpKind::Open, FaultOpKind::Read] {
        assert!(
            (ro_fired_mask & required.bit()) != 0,
            "read-only sweep never injected fault on {required:?} (mask={ro_fired_mask:#06x})"
        );
    }
}

#[test]
fn fault_sweep_negative_control_catches_lost_acked_epoch_and_state_mismatch() {
    let _io_lock = crate::os::fault::io_test_lock();
    let cfg = sweep_cfg();
    let dir = TempDirGuard(fresh_sim_dir("fault-sweep-negctrl"));
    let s1 = {
        let mut db = Database::open(&dir.0, cfg.clone()).unwrap();
        db.put_tagged(b"k1", 5, b"v1").unwrap();
        assert_eq!(db.sync().unwrap(), 1);
        db_state(&db)
    };

    // Negative control 1: oracle insists LSN 2 was acknowledged when disk only has LSN 1.
    let err_lsn = verify_recovered_db(&dir.0, &cfg, &[(2, &s1)], "negctrl-lsn")
        .expect_err("oracle must reject recovered LSN outside allowed acknowledged range");
    assert!(
        err_lsn.contains("not in allowed set"),
        "unexpected error: {err_lsn}"
    );

    // Negative control 2: oracle expects a different value at LSN 1.
    let mut wrong_state = s1;
    wrong_state.insert(b"k1".to_vec(), (5, b"tampered".to_vec()));
    let err_state = verify_recovered_db(&dir.0, &cfg, &[(1, &wrong_state)], "negctrl-state")
        .expect_err("oracle must reject state mismatch at recovered LSN");
    assert!(
        err_state.contains("state mismatch"),
        "unexpected error: {err_state}"
    );
}
