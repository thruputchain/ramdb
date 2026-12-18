//! Standalone `shardd` process wrapping one `ramdb` shard over TCP.
//!
//! Usage:
//! - `shardd init DIR CLUSTER_ID SHARD_ID NUM_SHARDS TOPOLOGY_GEN SEED_K0 SEED_K1 [PREFIX_LEN] [--no-full-fsync]`
//! - `shardd serve DIR BIND_ADDR [WAL_THRESHOLD_BYTES] [RING_CAPACITY] [--no-full-fsync]`

use std::env;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::Path;
use std::process;
use std::thread;
use std::time::Duration;

use ramdb::Config;
use ramdb_shard::{PartitionConfig, ShardMeta, ShardServer, init_shard};

fn base_db_cfg(wal_threshold: u64, full_fsync: bool) -> Config {
    Config {
        initial_buckets: 1024,
        lock_shards: 64,
        write_heads: 4,
        wal_file_threshold: wal_threshold,
        wal_write_ahead_bytes: 16 * 1024,
        full_fsync,
        ..Config::default()
    }
}

fn main() {
    let raw_args: Vec<String> = env::args().collect();
    let full_fsync = !raw_args.iter().any(|a| a == "--no-full-fsync");
    let args: Vec<String> = raw_args
        .into_iter()
        .filter(|a| a != "--no-full-fsync")
        .collect();
    if args.len() < 2 {
        eprintln!("usage: shardd <init|serve> ...");
        process::exit(2);
    }

    match args[1].as_str() {
        "init" => {
            if args.len() != 9 && args.len() != 10 {
                eprintln!(
                    "usage: shardd init DIR CLUSTER_ID SHARD_ID NUM_SHARDS TOPOLOGY_GEN SEED_K0 SEED_K1 [PREFIX_LEN]"
                );
                process::exit(2);
            }
            let dir = Path::new(&args[2]);
            let meta = ShardMeta {
                cluster_id: args[3].parse().expect("cluster_id"),
                shard_id: args[4].parse().expect("shard_id"),
                num_shards: args[5].parse().expect("num_shards"),
                topology_gen: args[6].parse().expect("topology_gen"),
                partition: PartitionConfig {
                    seed_k0: args[7].parse().expect("seed_k0"),
                    seed_k1: args[8].parse().expect("seed_k1"),
                    prefix_len: args
                        .get(9)
                        .map(|s| s.parse().expect("prefix_len"))
                        .unwrap_or(0),
                },
                coordinator_epoch: 0,
                last_writer_id: None,
            };
            init_shard(dir, meta, base_db_cfg(128 * 1024 * 1024, full_fsync))
                .expect("init_shard failed");
        }
        "serve" => {
            if args.len() < 4 || args.len() > 6 {
                eprintln!(
                    "usage: shardd serve DIR BIND_ADDR [WAL_THRESHOLD_BYTES] [RING_CAPACITY]"
                );
                process::exit(2);
            }
            let dir = Path::new(&args[2]);
            let bind_addr: SocketAddr = args[3].parse().expect("bind_addr");
            let wal_threshold: u64 = args
                .get(4)
                .map(|s| s.parse().expect("wal_threshold"))
                .unwrap_or(128 * 1024 * 1024);
            let ring_cap: usize = args
                .get(5)
                .map(|s| s.parse().expect("ring_capacity"))
                .unwrap_or(8);

            let srv = ShardServer::start(
                dir,
                bind_addr,
                base_db_cfg(wal_threshold, full_fsync),
                ring_cap,
            )
            .expect("ShardServer::start failed");
            println!("READY {}", srv.local_addr());
            let _ = io::stdout().flush();

            // Serve until terminated (SIGTERM / SIGKILL) or fatal storage fail-stop.
            loop {
                if srv.is_unavailable() {
                    eprintln!("shardd entering exit(1): shard entered unavailable state");
                    srv.shutdown();
                    process::exit(1);
                }
                thread::sleep(Duration::from_millis(200));
            }
        }
        other => {
            eprintln!("unknown subcommand: {other}");
            process::exit(2);
        }
    }
}
