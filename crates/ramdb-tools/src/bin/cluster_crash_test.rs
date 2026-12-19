//! Multi-process `SIGKILL` cluster crash test + offline 4 -> 8 scale-out reshard test.
//!
//! Spawns 4 real `shardd` child processes over localhost TCP, runs a deterministic multi-account
//! ledger (total balance conservation across all 4 shards) with frequent WAL rollovers and
//! online full snapshots, randomly `SIGKILL`s 1..=2 `shardd` processes mid-block across
//! `CYCLES` crash cycles, recovers via zero-2PC `Coordinator::connect_and_recover` (replaying
//! from the durable block log), verifies exact conservation + state via `GetAt`, and finishes
//! by scaling offline from 4 shards -> 8 shards using `reshard_offline` and verifying live
//! block commits on the 8-shard cluster.
//!
//! Usage: `cluster_crash_test NEW_DIR [CYCLES]`

use std::env;
use std::fs;
use std::io::{BufRead, BufReader, BufWriter};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{self, Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use ramdb::Config;
use ramdb_shard::proto::{ErrorCode, Request, Response, read_response, write_request};
use ramdb_shard::{
    ClusterConfig, Coordinator, PartitionConfig, ShardMeta, WriteOp, init_shard, reshard_offline,
};

const ACCOUNTS: usize = 400;
const INITIAL_BAL: i64 = 10_000;
const TOTAL_SUPPLY: i64 = (ACCOUNTS as i64) * INITIAL_BAL;
const CLUSTER_ID: u64 = 0x5241_4D44_4201;
const PARTITION: PartitionConfig = PartitionConfig {
    seed_k0: 0x0123_4567_89ab_cdef,
    seed_k1: 0xfedc_ba98_7654_3210,
    prefix_len: 0,
};

fn acc_key(id: usize) -> Vec<u8> {
    (id as u64).to_le_bytes().to_vec()
}

fn encode_bal(v: i64) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

fn decode_bal(b: &[u8]) -> i64 {
    i64::from_le_bytes(b.try_into().expect("8-byte balance"))
}

/// Deterministic block generator (stands in for the consensus block log).
/// Block `lsn == 0` initializes all accounts; block `lsn >= 1` applies 40 deterministic transfers.
fn block_ops_and_state(target_lsn: u64) -> (Vec<Vec<WriteOp>>, Vec<i64>) {
    let mut blocks = Vec::with_capacity(target_lsn as usize);
    let mut bal = vec![INITIAL_BAL; ACCOUNTS];

    if target_lsn == 0 {
        return (blocks, bal);
    }

    // Block 0 (commits exclusive LSN 1): genesis balances.
    let mut g = Vec::with_capacity(ACCOUNTS);
    for (id, &v) in bal.iter().enumerate() {
        g.push(WriteOp::Put {
            key: acc_key(id),
            value: encode_bal(v),
        });
    }
    blocks.push(g);

    for b in 1..target_lsn {
        let mut ops = Vec::new();
        let mut touched = vec![false; ACCOUNTS];
        for t in 0..40usize {
            let from = ((b as usize).wrapping_mul(37) + t * 7) % ACCOUNTS;
            let to = (from + 1 + (t % 13)) % ACCOUNTS;
            let amt = ((b as i64 + t as i64) % 25) + 1;
            if bal[from] >= amt {
                bal[from] -= amt;
                bal[to] += amt;
                touched[from] = true;
                touched[to] = true;
            }
        }
        for (id, &dirty) in touched.iter().enumerate() {
            if dirty {
                ops.push(WriteOp::Put {
                    key: acc_key(id),
                    value: encode_bal(bal[id]),
                });
            }
        }
        // Add a padding value to force frequent WAL rollovers at 16 KiB threshold.
        let pad_key = format!("pad:{b}").into_bytes();
        ops.push(WriteOp::Put {
            key: pad_key,
            value: vec![(b & 0xFF) as u8; 2048],
        });
        blocks.push(ops);
    }

    (blocks, bal)
}

struct SpawnedShard {
    dir: PathBuf,
    child: Child,
    addr: SocketAddr,
    killed: bool,
}

impl SpawnedShard {
    fn spawn(shardd_bin: &Path, dir: PathBuf) -> Self {
        let mut child = Command::new(shardd_bin)
            .arg("serve")
            .arg("--no-full-fsync")
            .arg(&dir)
            .arg("127.0.0.1:0")
            .arg("16384") // 16 KiB WAL threshold -> frequent rollovers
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
            dir,
            child,
            addr,
            killed: false,
        }
    }

    fn mark_reaped(&mut self) {
        self.killed = true;
    }

    fn sigkill(&mut self) {
        if self.killed {
            return;
        }
        self.killed = true;
        let pid = self.child.id() as libc::pid_t;
        // SAFETY: `pid` is our live child process and has not been reaped yet.
        unsafe {
            libc::kill(pid, libc::SIGKILL);
        }
        let _ = self.child.wait();
    }
}

impl Drop for SpawnedShard {
    fn drop(&mut self) {
        self.sigkill();
    }
}

fn verify_cluster_balances(coord: &mut Coordinator, expected_lsn: u64, expected_bal: &[i64]) {
    let keys: Vec<Vec<u8>> = (0..ACCOUNTS).map(acc_key).collect();
    let vals = coord
        .get_multi_at(expected_lsn, &keys)
        .expect("get_multi_at failed");
    let mut sum = 0i64;
    for (id, (got, &want)) in vals.iter().zip(expected_bal.iter()).enumerate() {
        let v = decode_bal(got.as_ref().expect("account missing"));
        assert_eq!(
            v, want,
            "account {id} mismatch at LSN {expected_lsn}: got {v}, want {want}"
        );
        sum += v;
    }
    assert_eq!(sum, TOTAL_SUPPLY);
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 || args.len() > 3 {
        eprintln!("usage: cluster_crash_test NEW_DIR [CYCLES]");
        process::exit(2);
    }
    let root = PathBuf::from(&args[1]);
    let cycles: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(10);
    if root.exists() {
        eprintln!("refusing to use existing directory {}", root.display());
        process::exit(1);
    }
    fs::create_dir_all(&root).unwrap();

    let exe = env::current_exe().unwrap();
    let shardd_bin = exe.parent().unwrap().join("shardd");
    assert!(
        shardd_bin.is_file(),
        "shardd binary not found at {}; run `cargo build --release -p ramdb-shard --bin shardd` first",
        shardd_bin.display()
    );

    let db_cfg = Config {
        initial_buckets: 1024,
        lock_shards: 64,
        write_heads: 4,
        wal_file_threshold: 16 * 1024,
        wal_write_ahead_bytes: 4096,
        full_fsync: false,
        ..Config::default()
    };

    // Initialize 4 shards (generation 0).
    let gen0_dirs: Vec<PathBuf> = (0..4)
        .map(|i| root.join("gen0").join(format!("shard-{i}")))
        .collect();
    for (i, d) in gen0_dirs.iter().enumerate() {
        init_shard(
            d,
            ShardMeta {
                cluster_id: CLUSTER_ID,
                shard_id: i as u32,
                num_shards: 4,
                topology_gen: 0,
                partition: PARTITION,
                coordinator_epoch: 0,
                last_writer_id: None,
            },
            db_cfg.clone(),
        )
        .unwrap();
    }

    let mut procs: Vec<SpawnedShard> = gen0_dirs
        .iter()
        .map(|d| SpawnedShard::spawn(&shardd_bin, d.clone()))
        .collect();

    let total_blocks = (cycles * 5 + 10) as u64;
    let (all_blocks, _) = block_ops_and_state(total_blocks);

    let t0 = Instant::now();
    let mut acked_lsn = 0u64;
    let mut attempted_lsn = 0u64;
    let mut kill_events = 0usize;
    let mut mid_flight_aborts = 0usize;
    let mut observed_skew_rollbacks = 0usize;

    for cycle in 0..cycles {
        let cluster_cfg = ClusterConfig {
            cluster_id: CLUSTER_ID,
            topology_gen: 0,
            partition: PARTITION,
            endpoints: procs.iter().map(|p| p.addr).collect(),
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(10),
        };
        let mut coord = Coordinator::connect_and_recover_with_check(cluster_cfg, |statuses| {
            let min_lsn = statuses.iter().map(|s| s.current_lsn).min().unwrap_or(0);
            let max_lsn = statuses.iter().map(|s| s.current_lsn).max().unwrap_or(0);
            if max_lsn > min_lsn {
                observed_skew_rollbacks += 1;
            }
            Ok(())
        })
        .expect("connect_and_recover failed");
        let recovered_lsn = coord.confirmed_lsn();
        assert!(
            recovered_lsn >= acked_lsn,
            "acknowledged data loss: recovered_lsn {recovered_lsn} < acked_lsn {acked_lsn}"
        );
        assert!(
            recovered_lsn <= attempted_lsn,
            "recovered_lsn {recovered_lsn} > attempted_lsn {attempted_lsn}"
        );
        // Zero-2PC recovery must never lose more than the 1 in-flight block!
        assert!(
            attempted_lsn - recovered_lsn <= 1,
            "lost more than 1 block: attempted_lsn={attempted_lsn}, recovered={recovered_lsn}"
        );
        acked_lsn = recovered_lsn;
        attempted_lsn = recovered_lsn;

        // Verify exact balances at recovered_lsn (if > 0).
        if recovered_lsn > 0 {
            let (_, expected_bal) = block_ops_and_state(recovered_lsn);
            verify_cluster_balances(&mut coord, recovered_lsn, &expected_bal);
        }

        // Replay / commit 5 blocks (forcing snapshots on blocks divisible by 3).
        let target = (recovered_lsn + 5).min(total_blocks - 5);
        for b in recovered_lsn..target {
            let force_snap = b > 0 && b % 3 == 0;
            attempted_lsn = b + 1;
            let lsn = coord
                .commit_block(&all_blocks[b as usize], force_snap)
                .expect("commit_block failed");
            assert_eq!(lsn, b + 1);
            acked_lsn = lsn;
        }

        // On even cycles: kill one victim shard *during* an in-flight commit_block (producing
        // real partial commits across processes where surviving shards committed `target + 1`
        // and the killed shard stayed at `target`).
        let victim_a = cycle % 4;
        let victim_b = (cycle + 2) % 4;
        if cycle % 2 == 0 && (acked_lsn as usize) < all_blocks.len() - 6 {
            let victim_pid = procs[victim_a].child.id() as libc::pid_t;
            let delay_us = (cycle as u64 % 5) * 30;
            let killer = std::thread::spawn(move || {
                if delay_us > 0 {
                    std::thread::sleep(Duration::from_micros(delay_us));
                }
                // SAFETY: `victim_pid` is our live child process; `child.wait()` only runs after `killer.join()`.
                unsafe {
                    libc::kill(victim_pid, libc::SIGKILL);
                }
            });
            let inflight_block = acked_lsn;
            attempted_lsn = inflight_block + 1;
            let res = coord.commit_block(&all_blocks[inflight_block as usize], true);
            killer.join().unwrap();
            let _ = procs[victim_a].child.wait();
            procs[victim_a].mark_reaped();
            kill_events += 1;
            if let Ok(lsn) = res {
                acked_lsn = lsn;
            } else {
                // Uncertain mid-flight outcome: surviving shards may be at `inflight_block + 1`
                // while killed shard is at `inflight_block` (or both committed before kill).
                mid_flight_aborts += 1;
            }
            drop(coord);
            let dir_a = procs[victim_a].dir.clone();
            procs[victim_a] = SpawnedShard::spawn(&shardd_bin, dir_a);
        } else {
            // Odd cycles: kill 2 shards right after commit (and recent snapshots).
            drop(coord);
            procs[victim_a].sigkill();
            procs[victim_b].sigkill();
            kill_events += 2;
            let dir_a = procs[victim_a].dir.clone();
            let dir_b = procs[victim_b].dir.clone();
            procs[victim_a] = SpawnedShard::spawn(&shardd_bin, dir_a);
            procs[victim_b] = SpawnedShard::spawn(&shardd_bin, dir_b);
        }
    }

    // Final recovery check on 4-shard cluster before stopping all shards for offline reshard.
    let final_gen0_lsn = {
        let cluster_cfg = ClusterConfig {
            cluster_id: CLUSTER_ID,
            topology_gen: 0,
            partition: PARTITION,
            endpoints: procs.iter().map(|p| p.addr).collect(),
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(10),
        };
        let mut coord = Coordinator::connect_and_recover(cluster_cfg).unwrap();
        let lsn = coord.confirmed_lsn();
        assert!(
            lsn >= acked_lsn,
            "final gen0 acknowledged data loss: lsn={lsn} < acked_lsn={acked_lsn}"
        );
        assert!(lsn <= attempted_lsn);
        let (_, expected_bal) = block_ops_and_state(lsn);
        verify_cluster_balances(&mut coord, lsn, &expected_bal);
        lsn
    };
    // Terminate (SIGKILL) all 4 source shard processes before offline reshard.
    drop(procs);

    // Offline scale-out: 4 shards -> 8 shards at exact `final_gen0_lsn`!
    let gen1_dirs: Vec<PathBuf> = (0..8)
        .map(|i| root.join("gen1").join(format!("shard-{i}")))
        .collect();
    let manifest_dir = root.join("gen1");
    let report = reshard_offline(
        &gen0_dirs,
        &gen1_dirs,
        &manifest_dir,
        final_gen0_lsn,
        None,
        &db_cfg,
    )
    .expect("offline 4->8 reshard failed");
    assert_eq!(report.lsn, final_gen0_lsn);
    assert_eq!(report.new_topology_gen, 1);

    // Boot 8 new shardd processes on gen1, verify exact balances, run a concurrent GetAt
    // reader auditing balance conservation while committing 5 more blocks, then restart all 8
    // shardd processes and verify persistence!
    let procs8: Vec<SpawnedShard> = gen1_dirs
        .iter()
        .map(|d| SpawnedShard::spawn(&shardd_bin, d.clone()))
        .collect();
    let endpoints8: Vec<SocketAddr> = procs8.iter().map(|p| p.addr).collect();
    let cfg8 = ClusterConfig {
        cluster_id: CLUSTER_ID,
        topology_gen: 1,
        partition: PARTITION,
        endpoints: endpoints8.clone(),
        connect_timeout: Duration::from_secs(5),
        io_timeout: Duration::from_secs(10),
    };
    let mut coord8 = Coordinator::connect_and_recover(cfg8).expect("8-shard connect failed");
    assert_eq!(coord8.confirmed_lsn(), final_gen0_lsn);
    let (_, bal_before) = block_ops_and_state(final_gen0_lsn);
    verify_cluster_balances(&mut coord8, final_gen0_lsn, &bal_before);

    let published_lsn = Arc::new(AtomicU64::new(final_gen0_lsn));
    let reader_stop = Arc::new(AtomicBool::new(false));
    let reader_checks = Arc::new(AtomicU64::new(0));
    let r_lsn = Arc::clone(&published_lsn);
    let r_stop = Arc::clone(&reader_stop);
    let r_checks = Arc::clone(&reader_checks);
    let reader_thread = std::thread::spawn(move || {
        let mut conns: Vec<(BufReader<TcpStream>, BufWriter<TcpStream>)> = endpoints8
            .iter()
            .map(|addr| {
                let s = TcpStream::connect(addr).expect("reader connect");
                let _ = s.set_nodelay(true);
                let r = BufReader::new(s.try_clone().unwrap());
                (r, BufWriter::new(s))
            })
            .collect();
        let mut by_shard: Vec<Vec<Vec<u8>>> = vec![Vec::new(); 8];
        for id in 0..ACCOUNTS {
            let k = acc_key(id);
            let sid = PARTITION.shard_for(&k, 8) as usize;
            by_shard[sid].push(k);
        }
        while !r_stop.load(Ordering::Relaxed) {
            let lsn = r_lsn.load(Ordering::Acquire);
            let mut sum = 0i64;
            let mut expired = false;
            for (sid, (r, w)) in conns.iter_mut().enumerate() {
                if by_shard[sid].is_empty() {
                    continue;
                }
                write_request(
                    w,
                    &Request::GetAt {
                        lsn,
                        keys: by_shard[sid].clone(),
                    },
                )
                .expect("reader write_request");
                match read_response(r).expect("reader read_response") {
                    Response::GetAtOk { values } => {
                        for v in values {
                            sum += decode_bal(v.as_ref().expect("account missing in GetAt"));
                        }
                    }
                    Response::Err {
                        code: ErrorCode::ViewExpired,
                        ..
                    } => {
                        expired = true;
                        break;
                    }
                    other => panic!("unexpected concurrent GetAt response: {other:?}"),
                }
            }
            if !expired {
                assert_eq!(
                    sum, TOTAL_SUPPLY,
                    "TORN CROSS-SHARD READ at LSN {lsn}: sum={sum}, expected={TOTAL_SUPPLY}"
                );
                r_checks.fetch_add(1, Ordering::Relaxed);
            }
        }
    });

    for b in final_gen0_lsn..(final_gen0_lsn + 5) {
        let lsn = coord8
            .commit_block(&all_blocks[b as usize], b == final_gen0_lsn + 2)
            .expect("8-shard commit failed");
        assert_eq!(lsn, b + 1);
        published_lsn.store(lsn, Ordering::Release);
    }
    let final_lsn = coord8.confirmed_lsn();
    let (_, bal_after) = block_ops_and_state(final_lsn);
    verify_cluster_balances(&mut coord8, final_lsn, &bal_after);

    reader_stop.store(true, Ordering::Relaxed);
    reader_thread.join().expect("reader thread panicked");
    assert!(
        reader_checks.load(Ordering::Relaxed) > 0,
        "expected concurrent GetAt reader to complete at least one balance audit"
    );

    drop(coord8);
    drop(procs8);

    // Restart all 8 resharded shardd processes and verify exact state survives restart!
    let procs8_restarted: Vec<SpawnedShard> = gen1_dirs
        .iter()
        .map(|d| SpawnedShard::spawn(&shardd_bin, d.clone()))
        .collect();
    let cfg8_restart = ClusterConfig {
        cluster_id: CLUSTER_ID,
        topology_gen: 1,
        partition: PARTITION,
        endpoints: procs8_restarted.iter().map(|p| p.addr).collect(),
        connect_timeout: Duration::from_secs(5),
        io_timeout: Duration::from_secs(10),
    };
    let mut coord8_restart =
        Coordinator::connect_and_recover(cfg8_restart).expect("8-shard restart connect failed");
    assert_eq!(coord8_restart.confirmed_lsn(), final_lsn);
    verify_cluster_balances(&mut coord8_restart, final_lsn, &bal_after);
    drop(coord8_restart);
    drop(procs8_restarted);
    let _ = fs::remove_dir_all(&root);

    assert!(
        mid_flight_aborts > 0,
        "expected at least one mid-flight SIGKILL commit failure"
    );
    println!(
        "cluster_crash_test PASSED: cycles={cycles} sigkills={kill_events} mid_flight_aborts={mid_flight_aborts} skew_rollbacks={observed_skew_rollbacks} reader_audits={} reshard=4->8@{} final_lsn={} items={} elapsed={:.2}s",
        reader_checks.load(Ordering::Relaxed),
        final_gen0_lsn,
        final_lsn,
        report.total_items,
        t0.elapsed().as_secs_f64()
    );
}
