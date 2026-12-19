//! Read one stock report across two TCP shards.
//! Run with: cargo run -p ramdb-shard --example shard_client
//! See "Running `shardd`" in the crate README for the two-process setup.
//! Only pass addresses for disposable demo shards. Connecting takes over as writer.

use std::net::SocketAddr;
use std::time::Duration;

use ramdb_shard::{
    ClusterConfig, Coordinator, PartitionConfig, ShardMeta, ShardServer, WriteOp, init_shard,
};

const DEMO_CLUSTER: u64 = 424242;
const PARTITION: PartitionConfig = PartitionConfig {
    seed_k0: 111,
    seed_k1: 222,
    prefix_len: 0,
};

fn replay_and_report(endpoints: [SocketAddr; 2]) -> std::io::Result<()> {
    let config = ClusterConfig {
        cluster_id: DEMO_CLUSTER,
        topology_gen: 1,
        partition: PARTITION,
        endpoints: endpoints.to_vec(), // Shard 0 first, then shard 1.
        connect_timeout: Duration::from_secs(3),
        io_timeout: Duration::from_secs(5),
    };

    let keys = [b"bolts".to_vec(), b"nuts".to_vec()];
    assert_ne!(
        PARTITION.shard_for(&keys[0], 2),
        PARTITION.shard_for(&keys[1], 2)
    );

    // These two immutable blocks stand in for the application's durable log.
    // In a service, log each block before calling commit_block.
    let log = [[10u32, 20], [15, 28]];
    let mut coordinator = Coordinator::connect_and_recover_with_check(config, |shards| {
        // The previous writer is already fenced. Check the log before rollback.
        if shards.iter().any(|s| s.current_lsn > log.len() as u64) {
            return Err(std::io::Error::other("shard ahead of the demo log"));
        }
        Ok(())
    })?;
    let confirmed = coordinator.confirmed_lsn();

    // Skip the confirmed prefix. At LSN 1, log[1] is the next block.
    for counts in &log[confirmed as usize..] {
        let block = [
            WriteOp::Put {
                key: keys[0].clone(),
                value: counts[0].to_le_bytes().to_vec(),
            },
            WriteOp::Put {
                key: keys[1].clone(),
                value: counts[1].to_le_bytes().to_vec(),
            },
        ];
        // Validate blocks before appending them to your durable log so an invalid op can never
        // be persisted and stall replay. On error from commit_block, exit and drop the
        // coordinator, then reconnect before replaying.
        coordinator.validate_block(&block)?;
        coordinator.commit_block(&block, false)?;
    }

    let lsn = coordinator.confirmed_lsn();
    assert_eq!(lsn, log.len() as u64);
    let stock = coordinator.get_multi_at(lsn, &keys)?;
    let count = |i: usize| {
        let bytes = stock[i].as_deref().expect("item in catalog");
        u32::from_le_bytes(bytes.try_into().expect("four-byte quantity"))
    };
    let (bolts, nuts) = (count(0), count(1));
    assert_eq!((bolts, nuts), (15, 28));
    println!(
        "Replayed {} of {} blocks. At LSN {lsn}: {bolts} bolts and {nuts} nuts.",
        lsn - confirmed,
        log.len()
    );
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [] => run_local()?,
        [first, second] => replay_and_report([first.parse()?, second.parse()?])?,
        _ => return Err("usage: shard_client [SHARD_0_ADDR SHARD_1_ADDR]".into()),
    }
    Ok(())
}

// With no arguments, start two temporary servers on unused loopback ports.
fn run_local() -> std::io::Result<()> {
    let root = std::env::temp_dir().join(format!("ramdb-ex-shards-{}", std::process::id()));
    std::fs::create_dir(&root)?;
    let result = run_servers(&root);
    result.and(std::fs::remove_dir_all(root))
}

fn run_servers(root: &std::path::Path) -> std::io::Result<()> {
    let start = |shard_id| {
        let dir = root.join(format!("shard-{shard_id}"));
        let meta = ShardMeta {
            cluster_id: DEMO_CLUSTER,
            shard_id,
            num_shards: 2,
            topology_gen: 1,
            partition: PARTITION,
            coordinator_epoch: 0,
            last_writer_id: None,
        };
        init_shard(&dir, meta, Default::default())?;
        ShardServer::start(&dir, ([127, 0, 0, 1], 0).into(), Default::default(), 8)
    };
    let servers = [start(0)?, start(1)?];
    replay_and_report(servers.each_ref().map(ShardServer::local_addr))
}
