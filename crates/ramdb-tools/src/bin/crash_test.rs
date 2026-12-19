//! Multi-process SIGKILL crash-recovery test with an acknowledged-commit oracle.
//!
//! Spawns a child process that continuously commits deterministic batches (with
//! WAL rollovers and online full snapshots), records each acknowledged commit LSN
//! to a separate oracle file, and gets killed with SIGKILL at random intervals.
//! On restart, verifies that recovered state matches the exact deterministic state
//! for the recovered LSN, and that recovered LSN >= last acknowledged LSN.
//!
//! Usage: `crash_test DIRECTORY [CYCLES]`

use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{self, Command};
use std::thread;
use std::time::Duration;

use ramdb::{Config, Database};

const KEYS: u64 = 4096;
const OPS_PER_EPOCH: u64 = 256;

#[inline]
fn mix(mut x: u64) -> u64 {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    x ^ (x >> 33)
}

fn val_for(key: u64, epoch_lsn: u64) -> Vec<u8> {
    let len = 32 + (mix(key ^ epoch_lsn) as usize % 256);
    let mut v = vec![0u8; len];
    v[0..8].copy_from_slice(&key.to_le_bytes());
    v[8..16].copy_from_slice(&epoch_lsn.to_le_bytes());
    for (i, b) in v.iter_mut().enumerate().skip(16) {
        *b = ((key.wrapping_mul(13) ^ epoch_lsn.wrapping_mul(29) ^ (i as u64)) & 0xFF) as u8;
    }
    v
}

/// Deterministic state of all keys after committing epochs 0..committed_lsn.
fn expected_state(committed_lsn: u64) -> Vec<Option<Vec<u8>>> {
    let mut state = vec![None; KEYS as usize];
    for epoch in 0..committed_lsn {
        for op in 0..OPS_PER_EPOCH {
            let r = mix(epoch.wrapping_mul(10_000).wrapping_add(op));
            let key = r % KEYS;
            if (r >> 61) == 0 {
                state[key as usize] = None;
            } else {
                state[key as usize] = Some(val_for(key, epoch));
            }
        }
    }
    state
}

fn crash_cfg() -> Config {
    Config {
        initial_buckets: 4096,
        lock_shards: 64,
        write_heads: 8,
        wal_file_threshold: 256 * 1024, // frequent WAL rollovers
        // An epoch is ~43 KB over 8 heads: 2 KiB write-ahead seals chunks before `sync()`, so
        // they reach early writeback (Linux) instead of draining with the commit.
        wal_write_ahead_bytes: 2 * 1024,
        wal_writeback_bytes: 4 * 1024,
        collect_sync_stats: false,
        full_fsync: false,
        ..Config::default()
    }
}

fn read_acked_lsn(ack_file: &Path) -> u64 {
    match fs::read_to_string(ack_file) {
        Ok(s) => s
            .trim()
            .parse::<u64>()
            .expect("corrupt acked_lsn oracle file"),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => panic!("failed to read acked_lsn oracle file: {e}"),
    }
}

fn run_child(db_dir: &Path, ack_file: &Path) {
    let acked_lsn = read_acked_lsn(ack_file);

    // 1. Verify read-only first, then open and verify every key matches recovered LSN.
    let verified_lsn = Database::verify(db_dir).expect("verify failed after crash");
    let mut db = Database::open(db_dir, crash_cfg()).expect("open failed after crash");
    let recovered_lsn = db.stats().current_lsn;
    assert_eq!(recovered_lsn, verified_lsn);
    assert!(
        recovered_lsn >= acked_lsn,
        "lost acknowledged commit: recovered={recovered_lsn} < acked={acked_lsn}"
    );

    let expected = expected_state(recovered_lsn);
    let mut present = 0usize;
    for (k, want) in expected.iter().enumerate() {
        let got = db.get(&(k as u64).to_le_bytes());
        assert_eq!(
            got.as_ref(),
            want.as_ref(),
            "state mismatch after crash at key {k} (recovered_lsn={recovered_lsn})"
        );
        if want.is_some() {
            present += 1;
        }
    }
    assert_eq!(db.stats().items, present);

    // 2. Continuously write deterministic epochs, taking periodic background snapshots.
    let mut epoch = recovered_lsn;
    let mut snap_handle = None;
    loop {
        {
            let ep = db.begin_epoch();
            for op in 0..OPS_PER_EPOCH {
                let r = mix(epoch.wrapping_mul(10_000).wrapping_add(op));
                let key = r % KEYS;
                if (r >> 61) == 0 {
                    ep.remove(&key.to_le_bytes()).expect("remove failed");
                } else {
                    ep.put(&key.to_le_bytes(), &val_for(key, epoch))
                        .expect("put failed");
                }
            }
            let new_lsn = if epoch > 0 && epoch.is_multiple_of(15) {
                if let Some(prev) = snap_handle.take() {
                    let h: ramdb::SnapshotHandle = prev;
                    h.wait().expect("snapshot failed");
                }
                let (lsn, h) = ep.sync_and_snapshot().expect("sync_and_snapshot failed");
                snap_handle = Some(h);
                lsn
            } else {
                ep.sync().expect("sync failed")
            };
            assert_eq!(new_lsn, epoch + 1);
            epoch = new_lsn;
        }

        // Persist acknowledged LSN atomically so parent/next child knows the durability floor.
        let tmp = ack_file.with_extension("tmp");
        let mut f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)
            .unwrap();
        writeln!(f, "{epoch}").unwrap();
        f.sync_all().unwrap();
        fs::rename(&tmp, ack_file).unwrap();
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() >= 4 && args[1] == "--child" {
        run_child(Path::new(&args[2]), Path::new(&args[3]));
        return;
    }
    if args.len() < 2 || args.len() > 3 {
        eprintln!("usage: crash_test NEW_DIRECTORY [CYCLES]");
        process::exit(1);
    }

    let root = Path::new(&args[1]);
    let cycles: usize = match args.get(2) {
        Some(s) => s.parse().expect("invalid CYCLES"),
        None => 15,
    };
    if cycles == 0 {
        eprintln!("CYCLES must be > 0");
        process::exit(1);
    }
    if fs::create_dir(root).is_err() {
        eprintln!(
            "failed to create new directory {} (must not already exist)",
            root.display()
        );
        process::exit(1);
    }
    let db_dir = root.join("db");
    let ack_file = root.join("acked_lsn");
    fs::create_dir(&db_dir).unwrap();

    let exe = env::current_exe().unwrap();
    for cycle in 0..cycles {
        let mut child = Command::new(&exe)
            .arg("--child")
            .arg(&db_dir)
            .arg(&ack_file)
            .spawn()
            .expect("failed to spawn child");

        // Let child recover, verify, and run commits/rollovers/snapshots for 120..320 ms.
        let delay_ms = 120 + (mix(cycle as u64 + 1) % 200);
        thread::sleep(Duration::from_millis(delay_ms));

        if let Some(status) = child.try_wait().expect("try_wait failed") {
            eprintln!("FAIL: child exited unexpectedly in cycle {cycle}: {status}");
            process::exit(1);
        }

        // Hard SIGKILL!
        // SAFETY: `child.id()` is a live child PID owned by this process.
        let rc = unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGKILL) };
        if rc != 0 {
            eprintln!(
                "FAIL: kill(SIGKILL) failed in cycle {cycle}: {}",
                std::io::Error::last_os_error()
            );
            process::exit(1);
        }
        let status = child.wait().expect("wait failed");
        if status.signal() != Some(libc::SIGKILL) {
            eprintln!("FAIL: expected SIGKILL termination in cycle {cycle}, got {status}");
            process::exit(1);
        }
    }

    // Final verification cycle in-process.
    let acked = read_acked_lsn(&ack_file);
    assert!(acked > 0, "crash_test made zero acknowledged progress");
    let verified = Database::verify(&db_dir).expect("final verify failed");
    let db = Database::open(&db_dir, crash_cfg()).expect("final open failed");
    let recovered = db.stats().current_lsn;
    assert_eq!(recovered, verified);
    assert!(recovered >= acked);
    let expected = expected_state(recovered);
    for (k, want) in expected.iter().enumerate() {
        assert_eq!(db.get(&(k as u64).to_le_bytes()).as_ref(), want.as_ref());
    }
    eprintln!(
        "crash_test PASSED: cycles={cycles} acked_lsn={acked} recovered_lsn={recovered} live_items={}",
        db.stats().items
    );
}
