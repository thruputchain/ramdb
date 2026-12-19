//! Fixed qualification benchmark (1M keys x 128B grow, replace, hot-key overwrite,
//! online snapshot, reopen, and verify).
//!
//! Usage: `qualify NEW_DIRECTORY 0|16384 [WORKERS] [--writeback-bytes N]`

use std::env;
use std::fs;
use std::path::Path;
use std::process;
use std::thread;
use std::time::Instant;

use ramdb::{Config, Database};

const BATCH: usize = 65_536;
const BATCHES: usize = 16;
const KEYS: usize = BATCH * BATCHES;
const PASSES: usize = 5;

fn payload(key: u64, pass: u64) -> [u8; 128] {
    let mut out = [0u8; 128];
    let kb = key.to_le_bytes();
    for i in 0..15 {
        out[i * 8..(i + 1) * 8].copy_from_slice(&kb);
    }
    out[120..128].copy_from_slice(&pass.to_le_bytes());
    out
}

fn max_rss_bytes() -> u64 {
    let mut ru = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: `ru` points to valid writable storage for `rusage`.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, ru.as_mut_ptr()) };
    if rc != 0 {
        return 0;
    }
    // SAFETY: initialized by getrusage on success.
    let ru = unsafe { ru.assume_init() };
    #[cfg(target_os = "macos")]
    {
        ru.ru_maxrss as u64
    }
    #[cfg(not(target_os = "macos"))]
    {
        (ru.ru_maxrss as u64) * 1024
    }
}

fn write_batch(epoch: &ramdb::Epoch<'_>, offset: usize, pass: usize, workers: usize) {
    thread::scope(|s| {
        for w in 0..workers {
            let mut writer = epoch.writer();
            s.spawn(move || {
                let mut i = w;
                while i < BATCH {
                    let key = if pass == PASSES {
                        0
                    } else {
                        (offset + i) as u64
                    };
                    let val = payload(key, pass as u64);
                    if let Err(e) = writer.put(&key.to_le_bytes(), &val) {
                        eprintln!("put failed at {key}: {e}");
                        process::abort();
                    }
                    i += workers;
                }
            });
        }
    });
}

/// Removes `--writeback-bytes N` from `args` and returns N (default: the `Config` default).
fn take_writeback_flag(args: &mut Vec<String>) -> usize {
    let Some(i) = args.iter().position(|a| a == "--writeback-bytes") else {
        return Config::default().wal_writeback_bytes;
    };
    let Some(n) = args.get(i + 1).and_then(|v| v.parse().ok()) else {
        eprintln!("--writeback-bytes needs a byte count");
        process::exit(1);
    };
    args.drain(i..i + 2);
    n
}

fn main() {
    let mut args: Vec<String> = env::args().collect();
    let writeback_bytes = take_writeback_flag(&mut args);
    if (args.len() != 3 && args.len() != 4) || (args[2] != "0" && args[2] != "16384") {
        eprintln!("usage: qualify NEW_DIRECTORY 0|16384 [WORKERS] [--writeback-bytes N]");
        process::exit(1);
    }
    let dir = Path::new(&args[1]);
    let threshold: usize = args[2].parse().unwrap();
    let workers: usize = match args.get(3).map(|s| s.parse()) {
        None => 8,
        Some(Ok(n)) if n > 0 => n,
        Some(_) => {
            eprintln!("WORKERS must be a number > 0, got {}", args[3]);
            process::exit(1);
        }
    };

    if fs::create_dir(dir).is_err() {
        eprintln!("failed to create directory {}", dir.display());
        process::exit(1);
    }

    let cfg = Config {
        initial_buckets: 1 << 20,
        wal_write_ahead_bytes: threshold,
        wal_writeback_bytes: writeback_bytes,
        collect_sync_stats: true,
        full_fsync: false,
        ..Config::default()
    };

    let avail = thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    eprintln!(
        "workers={workers} available={avail} write_ahead={threshold} writeback={writeback_bytes}"
    );

    let run_start = Instant::now();
    {
        let mut db = Database::open(dir, cfg.clone()).expect("open failed");
        println!("phase,pass,block,live,put_ms,sync_ms,early_bytes,wal_bytes");
        for pass in 0..=PASSES {
            let phase = if pass == 0 {
                "grow"
            } else if pass == PASSES {
                "hot"
            } else {
                "replace"
            };
            for b in 0..BATCHES {
                let t0 = Instant::now();
                let epoch = db.begin_epoch();
                write_batch(&epoch, b * BATCH, pass, workers);
                let put_ms = t0.elapsed().as_secs_f64() * 1000.0;
                let synced = epoch.sync().expect("sync failed");
                let stats = db.last_sync_stats().expect("missing sync stats");
                assert_eq!(stats.lsn, synced);
                let live = if pass > 0 { KEYS } else { (b + 1) * BATCH };
                println!(
                    "{phase},{pass},{b},{live},{put_ms:.4},{:.4},{},{}",
                    stats.total.as_secs_f64() * 1000.0,
                    stats.bytes_early,
                    stats.bytes_early + stats.bytes_synced
                );
            }
            if pass == PASSES - 2 {
                let t0 = Instant::now();
                let (_, snap) = db.sync_and_snapshot().expect("snapshot start failed");
                let snap_stats = snap.wait().expect("snapshot failed");
                eprintln!(
                    "snapshot_ms={:.3} snapshot_bytes={} snapshot_items={}",
                    t0.elapsed().as_secs_f64() * 1000.0,
                    snap_stats.bytes_written,
                    snap_stats.items
                );
            }
        }
    }

    let mut dir_bytes = 0u64;
    let mut dir_files = 0usize;
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let meta = entry.metadata().unwrap();
        if meta.is_file() {
            dir_bytes += meta.len();
            dir_files += 1;
        }
    }
    eprintln!("dir_files={dir_files} dir_bytes={dir_bytes}");

    let t0 = Instant::now();
    let reopened = Database::open(dir, cfg).expect("reopen failed");
    eprintln!("reopen_ms={:.3}", t0.elapsed().as_secs_f64() * 1000.0);

    let t0 = Instant::now();
    let mut buf = Vec::with_capacity(128);
    for k in 0..KEYS as u64 {
        let expected = payload(
            k,
            if k == 0 {
                PASSES as u64
            } else {
                (PASSES - 1) as u64
            },
        );
        if !reopened.get_into(&k.to_le_bytes(), &mut buf) || buf.as_slice() != expected.as_slice() {
            eprintln!("wrong value for key {k}");
            process::exit(1);
        }
    }
    eprintln!(
        "verify_ms={:.3} verified={KEYS} total_s={:.3} max_rss_mb={:.1}",
        t0.elapsed().as_secs_f64() * 1000.0,
        run_start.elapsed().as_secs_f64(),
        max_rss_bytes() as f64 / (1024.0 * 1024.0)
    );
}
