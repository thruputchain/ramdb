//! Mixed-size churn benchmark with concurrent readers and background full snapshots.
//!
//! Exercises variable value sizes (16..1400B), removes, continuous committed readers,
//! and online full snapshots while writes continue.
//!
//! Usage: `churn NEW_DIRECTORY 0|16384 ROUNDS [--writeback-bytes N]`

use std::env;
use std::fs;
use std::path::Path;
use std::process;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::Instant;

use ramdb::{Config, Database, SnapshotHandle};

const KEYS: usize = 1 << 18;
const WRITERS: usize = 8;
const READERS: usize = 2;
const OPS: usize = 8192;
const SNAPSHOT_EVERY: usize = 25;
const SIZES: [usize; 5] = [16, 64, 200, 600, 1400];

#[inline]
fn mix(mut x: u64) -> u64 {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    x ^ (x >> 33)
}

#[inline]
fn value_size(key: u64, version: u32) -> usize {
    let idx = mix(key
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .wrapping_add(version as u64)) as usize
        % SIZES.len();
    SIZES[idx]
}

#[inline]
fn fill_byte(key: u64, version: u32, i: usize) -> u8 {
    (key.wrapping_mul(31)
        .wrapping_add((version as u64).wrapping_mul(17))
        .wrapping_add(i as u64)
        & 0xff) as u8
}

fn make_value(key: u64, version: u32, out: &mut Vec<u8>) {
    let sz = value_size(key, version);
    out.clear();
    out.resize(sz, 0);
    out[0..8].copy_from_slice(&key.to_le_bytes());
    out[8..16].copy_from_slice(&(version as u64).to_le_bytes());
    for (i, b) in out.iter_mut().enumerate().skip(16) {
        *b = fill_byte(key, version, i);
    }
}

fn check_value(key: u64, value: &[u8]) -> u32 {
    if value.len() < 16 {
        return 0;
    }
    let k = u64::from_le_bytes(value[0..8].try_into().unwrap());
    let ver = u64::from_le_bytes(value[8..16].try_into().unwrap());
    if k != key || ver == 0 || ver > u32::MAX as u64 {
        return 0;
    }
    let version = ver as u32;
    if value.len() != value_size(key, version) {
        return 0;
    }
    for (i, &b) in value.iter().enumerate().skip(16) {
        if b != fill_byte(key, version, i) {
            return 0;
        }
    }
    version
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

fn verify_all(db: &Database, versions: &[u32], when: &str) {
    let mut live = 0usize;
    let mut buf = Vec::with_capacity(1400);
    for (k_idx, &want_ver) in versions.iter().enumerate() {
        let k = k_idx as u64;
        let found = db.get_into(&k.to_le_bytes(), &mut buf);
        if want_ver == 0 {
            if found {
                eprintln!("FAIL: removed key present at key {k}");
                process::abort();
            }
            continue;
        }
        if !found || check_value(k, &buf) != want_ver {
            eprintln!("FAIL: wrong value at key {k}");
            process::abort();
        }
        live += 1;
    }
    eprintln!("verified_{when}={KEYS} live={live}");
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
    if args.len() != 4 || (args[2] != "0" && args[2] != "16384") {
        eprintln!("usage: churn NEW_DIRECTORY 0|16384 ROUNDS [--writeback-bytes N]");
        process::exit(1);
    }
    let dir = Path::new(&args[1]);
    let threshold: usize = args[2].parse().unwrap();
    let rounds: usize = args[3].parse().expect("invalid rounds");
    if rounds == 0 || fs::create_dir(dir).is_err() {
        process::exit(1);
    }

    let cfg = Config {
        initial_buckets: 1 << 18,
        wal_write_ahead_bytes: threshold,
        wal_writeback_bytes: writeback_bytes,
        collect_sync_stats: true,
        full_fsync: false,
        ..Config::default()
    };

    // Each writer w owns keys with `key % WRITERS == w`, stored in per-writer slices.
    let keys_per_writer = KEYS / WRITERS;
    let mut writer_versions: Vec<Vec<u32>> = vec![vec![0u32; keys_per_writer]; WRITERS];

    eprintln!("write_ahead={threshold} writeback={writeback_bytes}");
    let total_start = Instant::now();
    {
        let mut db = Database::open(dir, cfg.clone()).expect("open failed");

        let stop = Arc::new(AtomicBool::new(false));
        let total_reads = Arc::new(AtomicU64::new(0));
        let total_hits = Arc::new(AtomicU64::new(0));

        let mut reader_handles = Vec::with_capacity(READERS);
        for r in 0..READERS {
            let reader = db.reader();
            let stop = Arc::clone(&stop);
            let total_reads = Arc::clone(&total_reads);
            let total_hits = Arc::clone(&total_hits);
            reader_handles.push(thread::spawn(move || {
                let mut n = 0u64;
                let mut found = 0u64;
                let mut i = r as u64;
                let mut buf = Vec::with_capacity(1400);
                while !stop.load(Ordering::Relaxed) {
                    let key = mix(i.wrapping_mul(0x632b_e59b_d9b4_e019)) % (KEYS as u64);
                    if reader.get_into(&key.to_le_bytes(), &mut buf) {
                        if check_value(key, &buf) == 0 {
                            eprintln!("FAIL: reader saw a bad value at key {key}");
                            process::abort();
                        }
                        found += 1;
                    }
                    i += 1;
                    n += 1;
                }
                total_reads.fetch_add(n, Ordering::Relaxed);
                total_hits.fetch_add(found, Ordering::Relaxed);
            }));
        }

        println!("round,put_ms,sync_ms,early_bytes,wal_bytes");
        let mut snapshot: Option<SnapshotHandle> = None;
        let mut snapshots_ok = 0usize;

        for round in 0..rounds {
            let t0 = Instant::now();
            let seed = mix((round + 1) as u64).wrapping_mul((OPS * WRITERS) as u64);
            let epoch = db.begin_epoch();
            thread::scope(|s| {
                for (w, versions) in writer_versions.iter_mut().enumerate() {
                    let mut writer = epoch.writer();
                    s.spawn(move || {
                        let mut val_buf = Vec::with_capacity(1400);
                        for i in 0..OPS {
                            let r = mix(seed.wrapping_add((i * WRITERS + w) as u64));
                            let slot = (r as usize) % keys_per_writer;
                            let key = (slot * WRITERS + w) as u64;
                            if (r >> 60) < 3 {
                                writer.remove(&key.to_le_bytes()).expect("remove failed");
                                versions[slot] = 0;
                            } else {
                                let version = (mix(r) as u32) | 1;
                                make_value(key, version, &mut val_buf);
                                writer
                                    .put(&key.to_le_bytes(), &val_buf)
                                    .expect("put failed");
                                versions[slot] = version;
                            }
                        }
                    });
                }
            });
            let put_ms = t0.elapsed().as_secs_f64() * 1000.0;
            epoch.sync().expect("sync failed");
            let stats = db.last_sync_stats().expect("missing stats");
            println!(
                "{round},{put_ms:.4},{:.4},{},{}",
                stats.total.as_secs_f64() * 1000.0,
                stats.bytes_early,
                stats.bytes_early + stats.bytes_synced
            );

            if (round + 1) % SNAPSHOT_EVERY == 0 && round + 1 < rounds {
                if let Some(prev) = snapshot.take() {
                    prev.wait().expect("snapshot failed");
                    snapshots_ok += 1;
                }
                let (lsn, h) = db.sync_and_snapshot().expect("snapshot start failed");
                snapshot = Some(h);
                eprintln!("round={round} snapshot_lsn={lsn}");
            }
        }

        if let Some(prev) = snapshot.take() {
            prev.wait().expect("snapshot failed");
            snapshots_ok += 1;
        }
        stop.store(true, Ordering::Relaxed);
        for h in reader_handles {
            h.join().unwrap();
        }
        let st = db.stats();
        eprintln!(
            "reads={} hits={} snapshots_ok={snapshots_ok} snapshots_failed=0 retained_old_versions={}",
            total_reads.load(Ordering::Relaxed),
            total_hits.load(Ordering::Relaxed),
            st.retained_old_versions
        );

        let mut flat_versions = vec![0u32; KEYS];
        for (w, v) in writer_versions.iter().enumerate() {
            for (slot, &ver) in v.iter().enumerate() {
                flat_versions[slot * WRITERS + w] = ver;
            }
        }
        verify_all(&db, &flat_versions, "before_close");

        drop(db);

        let t0 = Instant::now();
        let reopened = Database::open(dir, cfg).expect("reopen failed");
        eprintln!("reopen_ms={:.3}", t0.elapsed().as_secs_f64() * 1000.0);
        verify_all(&reopened, &flat_versions, "after_reopen");
        eprintln!(
            "total_s={:.3} max_rss_mb={:.1}",
            total_start.elapsed().as_secs_f64(),
            max_rss_bytes() as f64 / (1024.0 * 1024.0)
        );
    }
}
