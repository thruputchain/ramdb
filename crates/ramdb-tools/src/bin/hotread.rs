//! Concurrent read scaling benchmark: single hot key vs spread keys across
//! 1, 8, 16, 32, and 64 reader threads.
//!
//! Usage: `hotread NEW_DIRECTORY [SECONDS_PER_STEP]`

use std::env;
use std::fs;
use std::path::Path;
use std::process;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use ramdb::{Config, Database};

const KEYS: u64 = 1 << 18; // 262,144 keys

#[inline]
fn mix(mut x: u64) -> u64 {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    x ^ (x >> 33)
}

fn bench_reads(db: &Database, threads: usize, hot_key: bool, secs: u64) -> (f64, u64) {
    let stop = Arc::new(AtomicBool::new(false));
    let total_ops = Arc::new(AtomicU64::new(0));
    let start = Instant::now();

    thread::scope(|s| {
        for tid in 0..threads {
            let reader = db.reader();
            let stop = Arc::clone(&stop);
            let total_ops = Arc::clone(&total_ops);
            s.spawn(move || {
                let mut buf = Vec::with_capacity(128);
                let mut ops = 0u64;
                let mut i = (tid as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                let hot = 0u64.to_le_bytes();
                while !stop.load(Ordering::Relaxed) {
                    for _ in 0..256 {
                        if hot_key {
                            assert!(reader.get_into(&hot, &mut buf));
                        } else {
                            let k = (mix(i) % KEYS).to_le_bytes();
                            assert!(reader.get_into(&k, &mut buf));
                            i = i.wrapping_add(1);
                        }
                        ops += 1;
                    }
                }
                total_ops.fetch_add(ops, Ordering::Relaxed);
            });
        }
        thread::sleep(Duration::from_secs(secs));
        stop.store(true, Ordering::Relaxed);
    });

    let elapsed = start.elapsed().as_secs_f64();
    let ops = total_ops.load(Ordering::Relaxed);
    (ops as f64 / elapsed / 1e6, ops)
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 || args.len() > 3 {
        eprintln!("usage: hotread NEW_DIRECTORY [SECONDS_PER_STEP]");
        process::exit(1);
    }
    let dir = Path::new(&args[1]);
    let secs: u64 = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(2);
    if fs::create_dir(dir).is_err() {
        eprintln!("failed to create directory {}", dir.display());
        process::exit(1);
    }

    let cfg = Config {
        initial_buckets: KEYS as usize,
        full_fsync: false,
        ..Config::default()
    };
    let mut db = Database::open(dir, cfg).expect("open failed");
    let val = [0xABu8; 128];
    for k in 0..KEYS {
        db.put(&k.to_le_bytes(), &val).expect("put failed");
    }
    db.sync().expect("sync failed");

    let avail = thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    eprintln!("seeded={KEYS} available_cores={avail} secs={secs}");
    println!("mode,threads,mops_per_sec,total_ops");

    let counts = [1usize, 4, 8, 16, 32, 64];
    for &t in &counts {
        if t > avail {
            continue;
        }
        let (mops, ops) = bench_reads(&db, t, false, secs);
        println!("spread,{t},{mops:.2},{ops}");
    }
    for &t in &counts {
        if t > avail {
            continue;
        }
        let (mops, ops) = bench_reads(&db, t, true, secs);
        println!("hot_key,{t},{mops:.2},{ops}");
    }
}
