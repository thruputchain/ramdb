use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ramdb::Config;
use ramdb_shard::{ClusterConfig, PartitionConfig, ShardMeta, ShardServer, init_shard};
use ramdb_tx::{ShardedTxConfig, TxConfig, TxEngine};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Local,
    Sharded,
}

struct Args {
    mode: Mode,
    shards: u32,
    threads: usize,
    duration_secs: u64,
    accounts: usize,
    full_fsync: bool,
    async_epochs: usize,
    dir: Option<PathBuf>,
}

fn parse_args() -> Args {
    let mut args = Args {
        mode: Mode::Local,
        shards: 4,
        threads: 16,
        duration_secs: 3,
        accounts: 10_000,
        full_fsync: false,
        async_epochs: 0,
        dir: None,
    };
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--mode" => {
                args.mode = match it.next().unwrap().as_str() {
                    "local" => Mode::Local,
                    "sharded" => Mode::Sharded,
                    other => {
                        eprintln!("unknown --mode: {other} (expected local|sharded)");
                        std::process::exit(2);
                    }
                };
            }
            "--shards" => args.shards = it.next().unwrap().parse().unwrap(),
            "--threads" => args.threads = it.next().unwrap().parse().unwrap(),
            "--secs" => args.duration_secs = it.next().unwrap().parse().unwrap(),
            "--accounts" => args.accounts = it.next().unwrap().parse().unwrap(),
            "--full-fsync" => args.full_fsync = true,
            "--async-epochs" => args.async_epochs = it.next().unwrap().parse().unwrap(),
            "--dir" => args.dir = Some(PathBuf::from(it.next().unwrap())),
            other => {
                eprintln!("unknown arg: {other}");
                std::process::exit(2);
            }
        }
    }
    args
}

#[inline]
fn next_u64(state: &mut u64) -> u64 {
    *state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
    *state
}

#[inline]
fn key_bytes(id: usize) -> [u8; 8] {
    (id as u64).to_be_bytes()
}

fn percentile_us(samples: &mut [u64], pct: f64) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    samples.sort_unstable();
    let idx = (((samples.len() - 1) as f64) * pct).round() as usize;
    samples[idx.min(samples.len() - 1)]
}

fn seed_accounts(engine: &TxEngine, accounts: usize) {
    const CHUNK: usize = 2000;
    let init = 1_000_000u64.to_le_bytes();
    let mut start = 0;
    while start < accounts {
        let end = (start + CHUNK).min(accounts);
        engine
            .transact(|tx| {
                for id in start..end {
                    tx.put(&key_bytes(id), &init)?;
                }
                Ok(())
            })
            .unwrap();
        start = end;
    }
}

fn run_workload(
    name: &str,
    engine: &TxEngine,
    threads: usize,
    duration: Duration,
    accounts: usize,
    read_pct: u64,
) {
    let before = engine.stats();
    let stop = Arc::new(AtomicBool::new(false));
    let completed = Arc::new(AtomicU64::new(0));
    let bar = Arc::new(Barrier::new(threads + 1));

    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let eng = engine.clone();
        let stop_flag = Arc::clone(&stop);
        let done_cnt = Arc::clone(&completed);
        let b = Arc::clone(&bar);
        handles.push(thread::spawn(move || {
            let mut rng = (tid as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut lats = Vec::with_capacity(65_536);
            b.wait();
            while !stop_flag.load(Ordering::Relaxed) {
                let roll = (next_u64(&mut rng) >> 32) % 100;
                let t0 = Instant::now();
                if roll < read_pct {
                    let k0 = key_bytes((next_u64(&mut rng) as usize) % accounts);
                    let k1 = key_bytes((next_u64(&mut rng) as usize) % accounts);
                    let k2 = key_bytes((next_u64(&mut rng) as usize) % accounts);
                    let k3 = key_bytes((next_u64(&mut rng) as usize) % accounts);
                    eng.transact(|tx| {
                        let _ = tx.get_many(&[&k0, &k1, &k2, &k3])?;
                        Ok(())
                    })
                    .unwrap();
                } else {
                    let from = (next_u64(&mut rng) as usize) % accounts;
                    let mut to = (next_u64(&mut rng) as usize) % accounts;
                    if to == from {
                        to = (to + 1) % accounts;
                    }
                    let fk = key_bytes(from);
                    let tk = key_bytes(to);
                    eng.transact(|tx| {
                        let vals = tx.get_many(&[&fk, &tk])?;
                        let fb = u64::from_le_bytes(
                            vals[0].as_ref().unwrap().as_slice().try_into().unwrap(),
                        );
                        let tb = u64::from_le_bytes(
                            vals[1].as_ref().unwrap().as_slice().try_into().unwrap(),
                        );
                        tx.put(&fk, &(fb.saturating_sub(1)).to_le_bytes())?;
                        tx.put(&tk, &(tb.saturating_add(1)).to_le_bytes())
                    })
                    .unwrap();
                }
                if lats.len() < 200_000 {
                    lats.push(t0.elapsed().as_micros() as u64);
                }
                done_cnt.fetch_add(1, Ordering::Relaxed);
            }
            lats
        }));
    }

    bar.wait();
    let t0 = Instant::now();
    thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);

    let mut all_lats = Vec::new();
    for h in handles {
        all_lats.extend(h.join().unwrap());
    }
    let elapsed = t0.elapsed().as_secs_f64();
    let after = engine.stats();

    let tx_total = completed.load(Ordering::Relaxed);
    let rw_tx = after.tx_committed - before.tx_committed;
    let ro_tx = after.tx_read_only_committed - before.tx_read_only_committed;
    let batches = after.batches_committed - before.batches_committed;
    let conflicts = after.tx_conflicts - before.tx_conflicts;
    let avg_batch = if batches > 0 {
        rw_tx as f64 / batches as f64
    } else {
        0.0
    };
    let p50 = percentile_us(&mut all_lats, 0.50);
    let p99 = percentile_us(&mut all_lats, 0.99);

    println!(
        "{name:<16} | {:>10.0} tx/s | rw={rw_tx:<8} ro={ro_tx:<9} | batches={batches:<6} (avg {avg_batch:>5.1}) | conflicts={conflicts:<6} | p50={p50:>5}us p99={p99:>6}us",
        tx_total as f64 / elapsed
    );
}

fn main() {
    let args = parse_args();
    if args.accounts < 2 {
        eprintln!("--accounts must be >= 2");
        std::process::exit(2);
    }
    if args.threads == 0 {
        eprintln!("--threads must be >= 1");
        std::process::exit(2);
    }
    let hot_accounts = args.accounts.min(64);
    let owned_tmp = args.dir.is_none();
    let dir = match args.dir {
        Some(d) => {
            if d.exists() {
                eprintln!(
                    "refusing to overwrite existing --dir {}; pass a non-existent path",
                    d.display()
                );
                std::process::exit(2);
            }
            d
        }
        None => {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            std::env::temp_dir().join(format!("ramdb-tx-bench-{}-{nanos}", std::process::id()))
        }
    };
    std::fs::create_dir_all(&dir).unwrap();

    let db_cfg = Config {
        full_fsync: args.full_fsync,
        ..Config::default()
    };
    let tx_cfg = TxConfig {
        max_retries: 256,
        ..TxConfig::default()
    };
    let dur = Duration::from_secs(args.duration_secs);

    match args.mode {
        Mode::Local => {
            let engine = TxEngine::open_local(&dir, db_cfg, tx_cfg).unwrap();
            seed_accounts(&engine, args.accounts);
            println!(
                "tx_bench local: threads={}, secs={}, accounts={}, full_fsync={}",
                args.threads, args.duration_secs, args.accounts, args.full_fsync
            );
            run_workload("rw-disjoint", &engine, args.threads, dur, args.accounts, 0);
            run_workload("rw-hot-64", &engine, args.threads, dur, hot_accounts, 0);
            run_workload("mixed-80-20", &engine, args.threads, dur, args.accounts, 80);
            run_workload("ro-4key", &engine, args.threads, dur, args.accounts, 100);
            drop(engine);
        }
        Mode::Sharded => {
            let partition = PartitionConfig {
                seed_k0: 0x1111_2222_3333_4444,
                seed_k1: 0x5555_6666_7777_8888,
                prefix_len: 0,
            };
            let mut servers = Vec::with_capacity(args.shards as usize);
            let mut endpoints = Vec::with_capacity(args.shards as usize);
            for sid in 0..args.shards {
                let sdir = dir.join(format!("shard-{sid}"));
                let meta = ShardMeta {
                    cluster_id: 1,
                    shard_id: sid,
                    num_shards: args.shards,
                    topology_gen: 1,
                    partition,
                    coordinator_epoch: 0,
                    last_writer_id: None,
                };
                init_shard(&sdir, meta, db_cfg.clone()).unwrap();
                let ring_capacity = args.async_epochs.saturating_add(64).max(256);
                let srv = ShardServer::start(
                    &sdir,
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
                    db_cfg.clone(),
                    ring_capacity,
                )
                .unwrap();
                endpoints.push(srv.local_addr());
                servers.push(srv);
            }
            let cluster_cfg = ClusterConfig {
                cluster_id: 1,
                topology_gen: 1,
                partition,
                endpoints,
                connect_timeout: Duration::from_secs(5),
                io_timeout: Duration::from_secs(10),
            };
            let mut sharded_cfg = ShardedTxConfig::new(cluster_cfg);
            sharded_cfg.full_fsync = args.full_fsync;
            sharded_cfg.read_pool_conns_per_shard = args.threads.max(16);
            sharded_cfg.max_inflight_epochs = args.async_epochs;

            let engine = TxEngine::open_sharded(dir.join("tc-wal"), sharded_cfg, tx_cfg).unwrap();
            seed_accounts(&engine, args.accounts);
            println!(
                "tx_bench sharded ({} shards, async_epochs={}): threads={}, secs={}, accounts={}, full_fsync={}",
                args.shards,
                args.async_epochs,
                args.threads,
                args.duration_secs,
                args.accounts,
                args.full_fsync
            );
            run_workload("rw-disjoint", &engine, args.threads, dur, args.accounts, 0);
            run_workload("rw-hot-64", &engine, args.threads, dur, hot_accounts, 0);
            run_workload("mixed-80-20", &engine, args.threads, dur, args.accounts, 80);
            run_workload("ro-4key", &engine, args.threads, dur, args.accounts, 100);
            drop(engine);
            for srv in servers {
                srv.shutdown();
            }
        }
    }

    if owned_tmp {
        let _ = std::fs::remove_dir_all(&dir);
    }
}
