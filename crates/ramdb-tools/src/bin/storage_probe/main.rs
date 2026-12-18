//! Storage probe: measures the flush cost and write bandwidth of the device
//! that holds NEW_DIR, runs a RamDB epoch sweep there, and compares each
//! measured sync with the model `flush cost + unflushed WAL bytes ÷ bandwidth`.
//!
//! Usage: storage_probe NEW_DIR [--full-fsync] [--quick]
//!
//! The probe creates NEW_DIR, writes only inside it and removes it at the end.
//! It refuses a path that exists. `--full-fsync` selects `F_FULLFSYNC` on macOS
//! and has no effect elsewhere. `--quick` uses fewer samples and smaller sizes.
//!
//! Stdout has one `key=value` line per metric. Scripts parse these names, so
//! keep them stable. Units follow the suffix: `_us` microseconds, `_ms`
//! milliseconds, `_mb_s` 10^6 bytes per second, `_bytes` bytes. If free space
//! is too low for the bandwidth phase, `bandwidth_bytes=0` and every value
//! that needs the bandwidth is `NA`. The human summary goes to stderr.

mod device;
mod model;
mod sweep;

use std::env;
use std::fmt::Display;
use std::fs;
use std::path::{Path, PathBuf};
use std::process;
use std::time::Duration;

use model::{
    CHURN_EPOCH_BYTES, QUALIFY_EPOCH_BYTES, TX_BATCH_BYTES, break_even_bytes, classify, percentile,
    predict_sync_s,
};
use sweep::SweepRow;

const USAGE: &str = "usage: storage_probe NEW_DIR [--full-fsync] [--quick]";

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

/// Commit sizes for the write + sync phase and the epoch sweep, with their key suffixes.
const SIZES: [(&str, u64); 4] = [
    ("64k", 64 * 1024),
    ("1m", MIB),
    ("8m", 8 * MIB),
    ("32m", 32 * MIB),
];

#[derive(Debug)]
struct Args {
    dir: PathBuf,
    full_fsync: bool,
    quick: bool,
}

struct Params {
    flush_samples: usize,
    write_sync_samples: usize,
    bandwidth_bytes: u64,
    concurrent_files: usize,
    concurrent_dur: Duration,
    sweep_epochs: usize,
}

impl Params {
    fn new(quick: bool) -> Self {
        if quick {
            Self {
                flush_samples: 200,
                write_sync_samples: 3,
                bandwidth_bytes: 256 * MIB,
                concurrent_files: 5,
                concurrent_dur: Duration::from_millis(500),
                sweep_epochs: 2,
            }
        } else {
            Self {
                flush_samples: 2000,
                write_sync_samples: 10,
                bandwidth_bytes: 2 * GIB,
                concurrent_files: 5,
                concurrent_dur: Duration::from_secs(2),
                sweep_epochs: 5,
            }
        }
    }
}

/// Parses `args` as given by `env::args()`, program name first.
fn parse_args(args: &[String]) -> Result<Args, String> {
    let mut dir = None;
    let mut full_fsync = false;
    let mut quick = false;
    for arg in args.iter().skip(1) {
        match arg.as_str() {
            "--full-fsync" => full_fsync = true,
            "--quick" => quick = true,
            flag if flag.starts_with("--") => return Err(format!("unknown flag {flag}")),
            path if dir.is_none() => dir = Some(PathBuf::from(path)),
            extra => return Err(format!("unexpected argument {extra}")),
        }
    }
    let dir = dir.ok_or("missing NEW_DIR")?;
    Ok(Args {
        dir,
        full_fsync,
        quick,
    })
}

/// Creates `dir`. Refuses any path that exists, also a file or a dangling symlink.
fn prepare_dir(dir: &Path) -> Result<(), String> {
    if fs::symlink_metadata(dir).is_ok() {
        return Err(format!("{} exists; give a new path", dir.display()));
    }
    fs::create_dir(dir).map_err(|e| format!("create {}: {e}", dir.display()))
}

fn phase<T, E: Display>(name: &str, r: Result<T, E>) -> Result<T, String> {
    r.map_err(|e| format!("{name}: {e}"))
}

fn us(s: f64) -> String {
    format!("{:.1}", s * 1e6)
}

fn ms(s: f64) -> String {
    format!("{:.3}", s * 1e3)
}

/// Bytes are medians or products of measured values; print them as whole numbers.
fn bytes(b: f64) -> String {
    format!("{b:.0}")
}

/// Runs all phases and returns the stdout `key=value` pairs in print order.
fn run(args: &Args) -> Result<Vec<(String, String)>, String> {
    let p = Params::new(args.quick);
    let dir = args.dir.as_path();
    let ff = args.full_fsync;
    let mut out: Vec<(String, String)> = Vec::new();
    let mut put = |k: &str, v: String| out.push((k.to_string(), v));

    eprintln!(
        "storage_probe: dir={} full_fsync={ff} quick={}",
        dir.display(),
        args.quick
    );

    eprintln!("phase 1/5: flush cost, {} samples", p.flush_samples);
    let mut flush = phase("flush cost", device::flush_cost(dir, p.flush_samples, ff))?;
    let flush_p50 = percentile(&mut flush, 50.0);
    let flush_p99 = percentile(&mut flush, 99.0);
    put("flush_p50_us", us(flush_p50));
    put("flush_p99_us", us(flush_p99));

    eprintln!(
        "phase 2/5: write + sync by size, {} samples each",
        p.write_sync_samples
    );
    for (name, size) in SIZES {
        let mut s = phase(
            "write + sync",
            device::write_sync(dir, size as usize, p.write_sync_samples, ff),
        )?;
        put(
            &format!("write_sync_{name}_p50_us"),
            us(percentile(&mut s, 50.0)),
        );
    }

    let free = phase("free space", device::free_bytes(dir))?;
    let bw_size = device::bandwidth_size(p.bandwidth_bytes, free);
    let bandwidth = if bw_size == 0 {
        eprintln!(
            "phase 3/5: sustained bandwidth SKIPPED: {} MiB free is too little",
            free / MIB
        );
        None
    } else {
        if bw_size < p.bandwidth_bytes {
            eprintln!(
                "phase 3/5: sustained bandwidth, {} MiB (reduced from {} MiB: {} MiB free)",
                bw_size / MIB,
                p.bandwidth_bytes / MIB,
                free / MIB
            );
        } else {
            eprintln!("phase 3/5: sustained bandwidth, {} MiB", bw_size / MIB);
        }
        Some(phase(
            "sustained bandwidth",
            device::sustained_bandwidth(dir, bw_size, ff),
        )?)
    };
    put("bandwidth_bytes", bw_size.to_string());
    put(
        "bandwidth_mb_s",
        bandwidth.map_or("NA".into(), |b| format!("{:.1}", b / 1e6)),
    );

    eprintln!(
        "phase 4/5: concurrent flush, {} files for {:.1} s",
        p.concurrent_files,
        p.concurrent_dur.as_secs_f64()
    );
    let mut conc = phase(
        "concurrent flush",
        device::concurrent_flush(dir, p.concurrent_files, p.concurrent_dur, ff),
    )?;
    let conc_p50 = percentile(&mut conc, 50.0);
    put("concurrent_flush_p50_us", us(conc_p50));
    put("concurrent_flush_p99_us", us(percentile(&mut conc, 99.0)));

    let break_even = bandwidth.map(|b| break_even_bytes(flush_p50, b));
    put("break_even_bytes", break_even.map_or("NA".into(), bytes));
    for (key, commit) in [
        ("class_tx_batch", TX_BATCH_BYTES),
        ("class_qualify_epoch", QUALIFY_EPOCH_BYTES),
        ("class_churn_epoch", CHURN_EPOCH_BYTES),
    ] {
        put(
            key,
            break_even.map_or("NA".into(), |be| classify(commit, be).as_str().into()),
        );
    }

    eprintln!(
        "phase 5/5: RamDB epoch sweep, {} epochs per size",
        p.sweep_epochs
    );
    let sizes: Vec<u64> = SIZES.iter().map(|&(_, s)| s).collect();
    let rows = phase(
        "epoch sweep",
        sweep::epoch_sweep(&dir.join("sweep"), &sizes, p.sweep_epochs, ff),
    )?;

    eprintln!(
        "flush p50 {} us, p99 {} us; concurrent flush p50 {} us",
        us(flush_p50),
        us(flush_p99),
        us(conc_p50)
    );
    match (bandwidth, break_even) {
        (Some(b), Some(be)) => eprintln!(
            "bandwidth {:.1} MB/s over {} MiB; break-even commit {:.0} KB",
            b / 1e6,
            bw_size / MIB,
            be / 1e3
        ),
        _ => eprintln!("bandwidth not measured; no model prediction"),
    }

    for ((name, _), row) in SIZES.iter().zip(&rows) {
        let SweepRow {
            target_bytes,
            ops,
            put_s,
            sync_s,
            wal_bytes,
            early_bytes,
        } = *row;
        // Write-ahead hands `early_bytes` to write(2) during the put phase. The
        // model counts them as already transferred, which holds only if the
        // kernel wrote them back before sync.
        let pred = bandwidth.map(|b| predict_sync_s(flush_p50, wal_bytes - early_bytes, b));
        put(&format!("sweep_{name}_put_ms"), ms(put_s));
        put(&format!("sweep_{name}_sync_ms"), ms(sync_s));
        put(
            &format!("sweep_{name}_pred_sync_ms"),
            pred.map_or("NA".into(), ms),
        );
        put(&format!("sweep_{name}_wal_bytes"), bytes(wal_bytes));
        put(&format!("sweep_{name}_early_bytes"), bytes(early_bytes));
        eprintln!(
            "sweep {name:>3} ({target_bytes} B target, {ops} ops): put {} ms, \
             sync measured {} ms vs predicted {} ({} of {} WAL bytes early)",
            ms(put_s),
            ms(sync_s),
            pred.map_or("NA".into(), |s| format!("{} ms", ms(s))),
            bytes(early_bytes),
            bytes(wal_bytes)
        );
    }

    Ok(out)
}

/// Reports a failed run, removes NEW_DIR and exits non-zero.
fn fail(dir: &Path, e: &str) -> ! {
    eprintln!("storage_probe: {e}");
    eprintln!("storage_probe: NEW_DIR {}", dir.display());
    if let Err(rm) = fs::remove_dir_all(dir) {
        eprintln!("storage_probe: remove {}: {rm}", dir.display());
    }
    process::exit(1);
}

fn main() {
    let argv: Vec<String> = env::args().collect();
    let args = parse_args(&argv).unwrap_or_else(|e| {
        eprintln!("storage_probe: {e}");
        eprintln!("{USAGE}");
        process::exit(2);
    });
    if let Err(e) = prepare_dir(&args.dir) {
        eprintln!("storage_probe: {e}");
        process::exit(1);
    }
    let out = run(&args).unwrap_or_else(|e| fail(&args.dir, &e));
    if let Err(e) = fs::remove_dir_all(&args.dir) {
        fail(&args.dir, &format!("remove {}: {e}", args.dir.display()));
    }
    for (k, v) in out {
        println!("{k}={v}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_args_flags() {
        let a = parse_args(&["p".into(), "/x".into(), "--quick".into()]).unwrap();
        assert!(a.quick && !a.full_fsync);
        assert!(parse_args(&["p".into()]).is_err());
        assert!(parse_args(&["p".into(), "/x".into(), "--bogus".into()]).is_err());
    }

    #[test]
    fn parse_and_prepare_refuses_existing_path() {
        let base = std::env::temp_dir().join(format!("storage-probe-cli-{}", std::process::id()));
        std::fs::create_dir_all(&base).unwrap();
        let file = base.join("f");
        std::fs::write(&file, b"keep").unwrap();
        assert!(prepare_dir(&base).is_err());
        assert!(prepare_dir(&file).is_err());
        assert_eq!(std::fs::read(&file).unwrap(), b"keep");
        let fresh = base.join("new");
        prepare_dir(&fresh).unwrap();
        assert!(fresh.is_dir());
        std::fs::remove_dir_all(&base).unwrap();
    }
}
