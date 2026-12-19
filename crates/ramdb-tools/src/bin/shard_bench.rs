//! Multi-process `ramdb-shard` throughput, latency, and offline resharding benchmark.
//!
//! Usage:
//! `shard_bench DIR SHARDS TOTAL_KEYS BATCH_OPS ROUNDS VAL_BYTES [RESHARD_TO]`
//!
//! Example:
//! `shard_bench /tmp/shard-bench-4 4 200000 20000 30 128 8`

use std::env;
use std::fs;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{self, Child, Command, Stdio};
use std::time::{Duration, Instant};

use ramdb::Config;
use ramdb_shard::{
    ClusterConfig, Coordinator, PartitionConfig, ShardMeta, WriteOp, init_shard, reshard_offline,
};

const CLUSTER_ID: u64 = 0x5241_4D44_4299;
const PARTITION: PartitionConfig = PartitionConfig {
    seed_k0: 0x0123_4567_89ab_cdef,
    seed_k1: 0xfedc_ba98_7654_3210,
    prefix_len: 0,
};

struct BenchShard {
    child: Child,
    addr: SocketAddr,
    killed: bool,
}

impl BenchShard {
    fn spawn(shardd_bin: &Path, dir: &Path) -> Self {
        let mut child = Command::new(shardd_bin)
            .arg("serve")
            .arg("--no-full-fsync")
            .arg(dir)
            .arg("127.0.0.1:0")
            .arg("268435456") // 256 MiB WAL threshold
            .arg("8")
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn shardd");

        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader.read_line(&mut line).expect("read READY line");
        let addr_str = line
            .trim()
            .strip_prefix("READY ")
            .unwrap_or_else(|| panic!("unexpected shardd stdout: {line:?}"));
        let addr: SocketAddr = addr_str.parse().expect("parse READY addr");
        Self {
            child,
            addr,
            killed: false,
        }
    }

    fn stop(&mut self) {
        if self.killed {
            return;
        }
        self.killed = true;
        let pid = self.child.id() as libc::pid_t;
        // SAFETY: `pid` is our live child process; `self.killed` prevents signalling after `wait()`.
        unsafe {
            libc::kill(pid, libc::SIGTERM);
        }
        let _ = self.child.wait();
    }
}

impl Drop for BenchShard {
    fn drop(&mut self) {
        self.stop();
    }
}

fn percentile(sorted_ms: &[f64], p: f64) -> f64 {
    if sorted_ms.is_empty() {
        return 0.0;
    }
    let idx = ((sorted_ms.len() as f64 - 1.0) * p).round() as usize;
    sorted_ms[idx.min(sorted_ms.len() - 1)]
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 7 || args.len() > 8 {
        eprintln!(
            "usage: shard_bench NEW_DIR SHARDS TOTAL_KEYS BATCH_OPS ROUNDS VAL_BYTES [RESHARD_TO]"
        );
        process::exit(2);
    }
    let root = PathBuf::from(&args[1]);
    let num_shards: u32 = args[2].parse().expect("SHARDS");
    let total_keys: usize = args[3].parse().expect("TOTAL_KEYS");
    let batch_ops: usize = args[4].parse().expect("BATCH_OPS");
    let rounds: usize = args[5].parse().expect("ROUNDS");
    let val_bytes: usize = args[6].parse().expect("VAL_BYTES");
    let reshard_to: Option<u32> = args.get(7).map(|s| s.parse().expect("RESHARD_TO"));

    if root.exists() {
        let _ = fs::remove_dir_all(&root);
    }
    fs::create_dir_all(&root).unwrap();

    let exe = env::current_exe().unwrap();
    let shardd_bin = exe.parent().unwrap().join("shardd");
    assert!(
        shardd_bin.is_file(),
        "shardd binary missing beside shard_bench; run `cargo build --release -p ramdb-shard --bin shardd` first"
    );

    let db_cfg = Config {
        initial_buckets: 16 * 1024,
        lock_shards: 64,
        write_heads: 4,
        wal_file_threshold: 256 * 1024 * 1024,
        wal_write_ahead_bytes: 16 * 1024,
        full_fsync: false,
        ..Config::default()
    };

    let shard_dirs: Vec<PathBuf> = (0..num_shards)
        .map(|i| root.join("gen0").join(format!("shard-{i}")))
        .collect();
    for (i, d) in shard_dirs.iter().enumerate() {
        init_shard(
            d,
            ShardMeta {
                cluster_id: CLUSTER_ID,
                shard_id: i as u32,
                num_shards,
                topology_gen: 0,
                partition: PARTITION,
                coordinator_epoch: 0,
                last_writer_id: None,
            },
            db_cfg.clone(),
        )
        .unwrap();
    }

    let procs: Vec<BenchShard> = shard_dirs
        .iter()
        .map(|d| BenchShard::spawn(&shardd_bin, d))
        .collect();
    let cfg = ClusterConfig {
        cluster_id: CLUSTER_ID,
        topology_gen: 0,
        partition: PARTITION,
        endpoints: procs.iter().map(|p| p.addr).collect(),
        connect_timeout: Duration::from_secs(10),
        io_timeout: Duration::from_secs(30),
    };
    let mut coord = Coordinator::connect_and_recover(cfg).expect("connect_and_recover");

    // Pre-build key table so benchmark measures cluster commit/read rather than allocation.
    let keys: Vec<Vec<u8>> = (0..total_keys)
        .map(|i| (i as u64).to_le_bytes().to_vec())
        .collect();
    let val_template = vec![0xA5u8; val_bytes];

    // Phase 1: Grow (insert all TOTAL_KEYS in blocks of BATCH_OPS).
    let mut grow_ms = Vec::new();
    let t_grow = Instant::now();
    let mut idx = 0usize;
    while idx < total_keys {
        let end = (idx + batch_ops).min(total_keys);
        let ops: Vec<WriteOp> = (idx..end)
            .map(|k| WriteOp::Put {
                key: keys[k].clone(),
                value: val_template.clone(),
            })
            .collect();
        let b0 = Instant::now();
        coord.commit_block(&ops, false).expect("grow commit_block");
        grow_ms.push(b0.elapsed().as_secs_f64() * 1000.0);
        idx = end;
    }
    let grow_s = t_grow.elapsed().as_secs_f64();
    grow_ms.sort_by(|a, b| a.total_cmp(b));

    // Phase 2: Steady-state replace (ROUNDS blocks of BATCH_OPS).
    let mut rep_ms = Vec::new();
    let mut rep_total_s = 0.0f64;
    for r in 0..rounds {
        let mut val = val_template.clone();
        if !val.is_empty() {
            val[0] = (r & 0xFF) as u8;
        }
        let ops: Vec<WriteOp> = (0..batch_ops)
            .map(|i| {
                let k = (r.wrapping_mul(batch_ops) + i) % total_keys;
                WriteOp::Put {
                    key: keys[k].clone(),
                    value: val.clone(),
                }
            })
            .collect();
        let b0 = Instant::now();
        coord
            .commit_block(&ops, false)
            .expect("replace commit_block");
        let dt = b0.elapsed().as_secs_f64();
        rep_total_s += dt;
        rep_ms.push(dt * 1000.0);
    }
    rep_ms.sort_by(|a, b| a.total_cmp(b));

    // Phase 3: Cross-shard GetAt batch reads (50 rounds x 2,000 keys at confirmed_lsn).
    let read_batch = 2_000usize.min(total_keys);
    let read_rounds = 50usize;
    let cur_lsn = coord.confirmed_lsn();
    let mut read_ms = Vec::with_capacity(read_rounds);
    let mut read_total_s = 0.0f64;
    for r in 0..read_rounds {
        let batch_keys: Vec<Vec<u8>> = (0..read_batch)
            .map(|i| keys[(r * read_batch + i) % total_keys].clone())
            .collect();
        let r0 = Instant::now();
        let vals = coord
            .get_multi_at(cur_lsn, &batch_keys)
            .expect("get_multi_at");
        let dt = r0.elapsed().as_secs_f64();
        assert_eq!(vals.len(), read_batch);
        read_total_s += dt;
        read_ms.push(dt * 1000.0);
    }
    read_ms.sort_by(|a, b| a.total_cmp(b));

    let grow_ops_s = (total_keys as f64) / grow_s;
    let rep_ops_s = ((rounds * batch_ops) as f64) / rep_total_s;
    let read_ops_s = ((read_rounds * read_batch) as f64) / read_total_s;
    println!(
        "shards={num_shards} keys={total_keys} batch={batch_ops} val={val_bytes}B | \
grow: {:.2}k/s (p50={:.2}ms p95={:.2}ms) | \
replace: {:.2}k/s (p50={:.2}ms p95={:.2}ms max={:.2}ms) | \
get_at({read_batch}): {:.2}k/s (p50={:.2}ms p95={:.2}ms)",
        grow_ops_s / 1e3,
        percentile(&grow_ms, 0.50),
        percentile(&grow_ms, 0.95),
        rep_ops_s / 1e3,
        percentile(&rep_ms, 0.50),
        percentile(&rep_ms, 0.95),
        rep_ms.last().copied().unwrap_or(0.0),
        read_ops_s / 1e3,
        percentile(&read_ms, 0.50),
        percentile(&read_ms, 0.95),
    );

    drop(coord);
    drop(procs);

    // Optional Phase 4: Offline reshard benchmark (including full verify + digest check).
    if let Some(target_n) = reshard_to {
        let gen1_dirs: Vec<PathBuf> = (0..target_n)
            .map(|i| root.join("gen1").join(format!("shard-{i}")))
            .collect();
        let t_r = Instant::now();
        let report = reshard_offline(
            &shard_dirs,
            &gen1_dirs,
            &root.join("gen1"),
            cur_lsn,
            None,
            &db_cfg,
        )
        .expect("reshard_offline");
        let dt = t_r.elapsed().as_secs_f64();
        let approx_mb = (report.total_items as f64) * ((8 + val_bytes) as f64) / (1024.0 * 1024.0);
        println!(
            "reshard {num_shards}->{target_n} @ lsn={}: items={} elapsed={:.3}s ({:.1}k items/s, {:.1} MiB/s payload, incl. full verify+digest)",
            report.lsn,
            report.total_items,
            dt,
            (report.total_items as f64) / dt / 1e3,
            approx_mb / dt,
        );
    }

    let _ = fs::remove_dir_all(&root);
}
