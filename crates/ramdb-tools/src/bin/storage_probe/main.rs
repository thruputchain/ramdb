//! Storage probe: measures the flush cost and write bandwidth of the device
//! that holds NEW_DIR, runs a RamDB epoch sweep there, and compares each
//! measured sync with the estimate from `model::predict_sync_s`: the flush cost
//! plus the WAL transfer that early writeback did not overlap with the puts.
//!
//! Usage: storage_probe NEW_DIR [--full-fsync] [--quick] [--writeback-bytes N]
//!
//! The probe creates NEW_DIR, writes only inside it and removes it at the end.
//! It refuses a path that exists. On macOS the probe syncs with `fsync(2)`, as
//! the benchmarks do; RamDB's default `Config` uses `F_FULLFSYNC`, and
//! `--full-fsync` measures that. The flag has no effect elsewhere. `--quick`
//! uses fewer samples and smaller sizes. `--writeback-bytes N` sets
//! `Config::wal_writeback_bytes` for the epoch sweep (default: the `Config` default, 0).
//! It has an effect only on Linux.
//!
//! Stdout has one `key=value` line per metric. Scripts parse these names, so
//! keep them stable. Units follow the suffix: `_us` microseconds, `_ms`
//! milliseconds, `_mb_s` 10^6 bytes per second, `_bytes` bytes. If free space
//! is too low for the bandwidth phase, `bandwidth_bytes=0` and every value
//! that needs the bandwidth is `NA`. On Linux tmpfs and ramfs the model does
//! not apply: the bandwidth is measured, but the break-even size, the classes
//! and the predicted syncs are `NA`. The human summary goes to stderr.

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
    writeback_bytes: usize,
}

struct Params {
    flush_samples: usize,
    write_sync_samples: usize,
    bandwidth_bytes: u64,
    concurrent_files: usize,
    concurrent_dur: Duration,
    concurrent_max_samples: usize,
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
                concurrent_max_samples: 1024,
                sweep_epochs: 2,
            }
        } else {
            Self {
                flush_samples: 2000,
                write_sync_samples: 10,
                bandwidth_bytes: 2 * GIB,
                concurrent_files: 5,
                concurrent_dur: Duration::from_secs(2),
                concurrent_max_samples: 4096,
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
    let mut writeback_bytes = ramdb::Config::default().wal_writeback_bytes;
    let mut it = args.iter().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--full-fsync" => full_fsync = true,
            "--quick" => quick = true,
            "--writeback-bytes" => {
                writeback_bytes = it
                    .next()
                    .and_then(|v| v.parse().ok())
                    .ok_or("--writeback-bytes needs a byte count")?;
            }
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
        writeback_bytes,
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

/// Measured values, in the units the phases return.
struct Measured {
    flush_p50: f64,
    flush_p99: f64,
    /// One p50 per entry of `SIZES`.
    write_sync_p50: Vec<f64>,
    bw_size: u64,
    bandwidth: Option<f64>,
    conc_p50: f64,
    conc_p99: f64,
    /// `wal_writeback_bytes` the sweep ran with, 0 where early writeback does not apply.
    writeback_bytes: usize,
    rows: Vec<SweepRow>,
}

/// Bandwidth for the sync model, or `None` if it was not measured or the
/// model does not apply.
fn model_bandwidth(m: &Measured, model_applies: bool) -> Option<f64> {
    m.bandwidth.filter(|_| model_applies)
}

/// Returns the stdout `key=value` pairs in print order. The break-even size,
/// the classes and the predicted syncs are `NA` without a model bandwidth.
fn report(m: &Measured, model_applies: bool) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let mut put = |k: &str, v: String| out.push((k.to_string(), v));
    let na = || "NA".to_string();

    put("flush_p50_us", us(m.flush_p50));
    put("flush_p99_us", us(m.flush_p99));
    for ((name, _), p50) in SIZES.iter().zip(&m.write_sync_p50) {
        put(&format!("write_sync_{name}_p50_us"), us(*p50));
    }
    put("bandwidth_bytes", m.bw_size.to_string());
    put(
        "bandwidth_mb_s",
        m.bandwidth.map_or_else(na, |b| format!("{:.1}", b / 1e6)),
    );
    put("concurrent_flush_p50_us", us(m.conc_p50));
    put("concurrent_flush_p99_us", us(m.conc_p99));

    put("wal_writeback_bytes", m.writeback_bytes.to_string());

    let bw = model_bandwidth(m, model_applies);
    let break_even = bw.map(|b| break_even_bytes(m.flush_p50, b));
    put("break_even_bytes", break_even.map_or_else(na, bytes));
    for (key, commit) in [
        ("class_tx_batch", TX_BATCH_BYTES),
        ("class_qualify_epoch", QUALIFY_EPOCH_BYTES),
        ("class_churn_epoch", CHURN_EPOCH_BYTES),
    ] {
        put(
            key,
            break_even.map_or_else(na, |be| classify(commit, be).as_str().into()),
        );
    }

    for ((name, _), row) in SIZES.iter().zip(&m.rows) {
        let pred = bw.map(|b| predict_row(m.flush_p50, row, b));
        put(&format!("sweep_{name}_put_ms"), ms(row.put_s));
        put(&format!("sweep_{name}_sync_ms"), ms(row.sync_s));
        put(
            &format!("sweep_{name}_pred_sync_ms"),
            pred.map_or_else(na, ms),
        );
        put(&format!("sweep_{name}_wal_bytes"), bytes(row.wal_bytes));
        put(&format!("sweep_{name}_early_bytes"), bytes(row.early_bytes));
        put(
            &format!("sweep_{name}_writeback_bytes"),
            bytes(row.writeback_bytes),
        );
    }
    out
}

/// Median of the per-epoch predictions. Each epoch's put time and writeback bytes go together,
/// so medians taken per input would mix different epochs.
fn predict_row(flush_s: f64, row: &SweepRow, bandwidth_bps: f64) -> f64 {
    let mut preds: Vec<f64> = row
        .epochs
        .iter()
        .map(|e| {
            predict_sync_s(
                flush_s,
                e.wal_bytes,
                e.writeback_bytes,
                e.put_s,
                bandwidth_bps,
            )
        })
        .collect();
    percentile(&mut preds, 50.0)
}

/// Runs all phases and returns the stdout `key=value` pairs in print order.
fn run(args: &Args) -> Result<Vec<(String, String)>, String> {
    let p = Params::new(args.quick);
    let dir = args.dir.as_path();
    let ff = args.full_fsync;

    eprintln!(
        "storage_probe: dir={} full_fsync={ff} quick={}",
        dir.display(),
        args.quick
    );
    let model_applies = !phase("file system type", device::is_ram_fs(dir))?;
    if !model_applies {
        eprintln!(
            "storage_probe: NEW_DIR is on tmpfs or ramfs: sync reaches no device, \
             so break-even, classes and predicted syncs are NA"
        );
    }

    eprintln!("phase 1/5: flush cost, {} samples", p.flush_samples);
    let mut flush = phase("flush cost", device::flush_cost(dir, p.flush_samples, ff))?;
    let flush_p50 = percentile(&mut flush, 50.0);
    let flush_p99 = percentile(&mut flush, 99.0);

    eprintln!(
        "phase 2/5: write + sync by size, {} samples each",
        p.write_sync_samples
    );
    let mut write_sync_p50 = Vec::with_capacity(SIZES.len());
    for (_, size) in SIZES {
        let mut s = phase(
            "write + sync",
            device::write_sync(dir, size as usize, p.write_sync_samples, ff),
        )?;
        write_sync_p50.push(percentile(&mut s, 50.0));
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

    eprintln!(
        "phase 4/5: concurrent flush, {} files for up to {:.1} s or {} syncs each",
        p.concurrent_files,
        p.concurrent_dur.as_secs_f64(),
        p.concurrent_max_samples
    );
    let mut conc = phase(
        "concurrent flush",
        device::concurrent_flush(
            dir,
            p.concurrent_files,
            p.concurrent_dur,
            p.concurrent_max_samples,
            ff,
        ),
    )?;
    let conc_p50 = percentile(&mut conc, 50.0);
    let conc_p99 = percentile(&mut conc, 99.0);

    eprintln!(
        "phase 5/5: RamDB epoch sweep, {} epochs per size",
        p.sweep_epochs
    );
    let sizes: Vec<u64> = SIZES.iter().map(|&(_, s)| s).collect();
    let rows = phase(
        "epoch sweep",
        sweep::epoch_sweep(
            &dir.join("sweep"),
            &sizes,
            p.sweep_epochs,
            ff,
            args.writeback_bytes,
        ),
    )?;

    let m = Measured {
        flush_p50,
        flush_p99,
        write_sync_p50,
        bw_size,
        bandwidth,
        conc_p50,
        conc_p99,
        writeback_bytes: if cfg!(target_os = "linux") {
            args.writeback_bytes
        } else {
            0
        },
        rows,
    };

    eprintln!(
        "flush p50 {} us, p99 {} us; concurrent flush p50 {} us",
        us(flush_p50),
        us(flush_p99),
        us(conc_p50)
    );
    let bw = model_bandwidth(&m, model_applies);
    match (bandwidth, bw) {
        (Some(b), Some(_)) => eprintln!(
            "bandwidth {:.1} MB/s over {} MiB; break-even commit {:.0} KB",
            b / 1e6,
            bw_size / MIB,
            break_even_bytes(flush_p50, b) / 1e3
        ),
        (Some(b), None) => eprintln!(
            "bandwidth {:.1} MB/s over {} MiB (memory copy); no model prediction",
            b / 1e6,
            bw_size / MIB
        ),
        (None, _) => eprintln!("bandwidth not measured; no model prediction"),
    }
    for ((name, _), row) in SIZES.iter().zip(&m.rows) {
        let pred = bw.map(|b| predict_row(flush_p50, row, b));
        eprintln!(
            "sweep {name:>3} ({} B target, {} ops): put {} ms, \
             sync measured {} ms vs predicted {} ({} of {} WAL bytes early, {} submitted for writeback)",
            row.target_bytes,
            row.ops,
            ms(row.put_s),
            ms(row.sync_s),
            pred.map_or("NA".into(), |s| format!("{} ms", ms(s))),
            bytes(row.early_bytes),
            bytes(row.wal_bytes),
            bytes(row.writeback_bytes)
        );
    }

    Ok(report(&m, model_applies))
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
    for (k, v) in out {
        println!("{k}={v}");
    }
    // The measurements are valid even if cleanup fails; print them first.
    if let Err(e) = fs::remove_dir_all(&args.dir) {
        eprintln!("storage_probe: remove {}: {e}", args.dir.display());
        process::exit(1);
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
        let a = parse_args(&[
            "p".into(),
            "/x".into(),
            "--writeback-bytes".into(),
            "4096".into(),
        ]);
        assert_eq!(a.unwrap().writeback_bytes, 4096);
        assert!(parse_args(&["p".into(), "/x".into(), "--writeback-bytes".into()]).is_err());
    }

    fn measured(bandwidth: Option<f64>) -> Measured {
        Measured {
            flush_p50: 100e-6,
            flush_p99: 200e-6,
            write_sync_p50: vec![1e-3; SIZES.len()],
            bw_size: if bandwidth.is_some() { 256 * MIB } else { 0 },
            bandwidth,
            conc_p50: 150e-6,
            conc_p99: 300e-6,
            writeback_bytes: 0,
            rows: SIZES
                .iter()
                .map(|&(_, size)| SweepRow {
                    target_bytes: size,
                    ops: 1,
                    put_s: 1e-3,
                    sync_s: 2e-3,
                    wal_bytes: size as f64,
                    early_bytes: 0.0,
                    writeback_bytes: 0.0,
                    epochs: vec![sweep::EpochSample {
                        put_s: 1e-3,
                        wal_bytes: size as f64,
                        writeback_bytes: 0.0,
                    }],
                })
                .collect(),
        }
    }

    fn is_model_key(k: &str) -> bool {
        k == "break_even_bytes" || k.starts_with("class_") || k.ends_with("_pred_sync_ms")
    }

    #[test]
    fn report_prints_every_key_once() {
        let out = report(&measured(Some(1e9)), true);
        let keys: std::collections::HashSet<&str> = out.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(out.len(), 39);
        assert_eq!(keys.len(), 39);
        assert!(out.iter().all(|(_, v)| v != "NA"));
    }

    #[test]
    fn report_prediction_uses_measured_writeback() {
        let pred = |m: &Measured| -> Vec<String> {
            report(m, true)
                .into_iter()
                .filter(|(k, _)| k.ends_with("_pred_sync_ms"))
                .map(|(_, v)| v)
                .collect()
        };
        let mut m = measured(Some(1e9));
        let without = pred(&m);
        for e in m.rows.iter_mut().flat_map(|r| &mut r.epochs) {
            e.put_s = 1.0;
            e.writeback_bytes = e.wal_bytes;
        }
        // Everything written back during a long put phase: only the flush remains.
        assert!(pred(&m).iter().all(|v| v == &ms(m.flush_p50)));
        assert_ne!(pred(&m), without);
    }

    #[test]
    fn report_prints_na_without_model_bandwidth() {
        // No bandwidth: the bandwidth itself and every model value are NA.
        let out = report(&measured(None), true);
        assert_eq!(out.len(), 39);
        for (k, v) in &out {
            let want_na = is_model_key(k) || k == "bandwidth_mb_s";
            assert_eq!(v == "NA", want_na, "{k}={v}");
        }

        // tmpfs or ramfs: the bandwidth stays measured, the model values are NA.
        let out = report(&measured(Some(1e9)), false);
        assert_eq!(out.len(), 39);
        for (k, v) in &out {
            assert_eq!(v == "NA", is_model_key(k), "{k}={v}");
        }
        assert!(out.contains(&("bandwidth_mb_s".into(), "1000.0".into())));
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
