use std::fs;
use std::io::{self, BufReader, BufWriter, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

use ramdb::{Config, SnapshotWriter};
use ramdb_shard::meta::ShardRootLock;
use ramdb_shard::proto::{
    ErrorCode, MAX_FRAME_BYTES, MAX_GET_AT_KEYS, Request, Response, ShardStatus, read_request,
    read_response, write_request, write_response,
};
use ramdb_shard::{
    ClusterConfig, Coordinator, PartitionConfig, ReadAtError, ShardMeta, ShardReadPool,
    ShardServer, WriteOp, init_shard, reshard_offline,
};

struct TempDir(PathBuf);
impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!(
            "ramdb-shard-test-{label}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

const CLUSTER_ID: u64 = 42;
const PART: PartitionConfig = PartitionConfig {
    seed_k0: 0x1111_2222_3333_4444,
    seed_k1: 0x5555_6666_7777_8888,
    prefix_len: 0,
};

fn db_cfg() -> Config {
    Config {
        initial_buckets: 256,
        lock_shards: 16,
        write_heads: 2,
        wal_file_threshold: 4096,
        wal_write_ahead_bytes: 0,
        full_fsync: false,
        ..Config::default()
    }
}

fn init_cluster(root: &Path, n: u32, topo_gen: u64, part: PartitionConfig) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    for i in 0..n {
        let d = root.join(format!("shard-{i}"));
        init_shard(
            &d,
            ShardMeta {
                cluster_id: CLUSTER_ID,
                shard_id: i,
                num_shards: n,
                topology_gen: topo_gen,
                partition: part,
                coordinator_epoch: 0,
                last_writer_id: None,
            },
            db_cfg(),
        )
        .unwrap();
        dirs.push(d);
    }
    dirs
}

fn start_cluster(dirs: &[PathBuf], ring_cap: usize) -> Vec<ShardServer> {
    dirs.iter()
        .map(|d| ShardServer::start(d, "127.0.0.1:0".parse().unwrap(), db_cfg(), ring_cap).unwrap())
        .collect()
}

fn cluster_cfg(srvs: &[ShardServer], topo_gen: u64, part: PartitionConfig) -> ClusterConfig {
    ClusterConfig {
        cluster_id: CLUSTER_ID,
        topology_gen: topo_gen,
        partition: part,
        endpoints: srvs.iter().map(ShardServer::local_addr).collect(),
        connect_timeout: Duration::from_secs(3),
        io_timeout: Duration::from_secs(5),
    }
}

fn raw_rpc(addr: std::net::SocketAddr, req: &Request) -> Response {
    let s = TcpStream::connect(addr).unwrap();
    let mut r = BufReader::new(s.try_clone().unwrap());
    let mut w = BufWriter::new(s);
    write_request(&mut w, req).unwrap();
    read_response(&mut r).unwrap()
}

#[test]
fn coordinator_fencing_persists_across_restart_and_rejects_zombie_and_equal_epoch() {
    let dir = TempDir::new("fencing");
    let shard_dirs = init_cluster(dir.path(), 2, 0, PART);
    let mut srvs = start_cluster(&shard_dirs, 4);

    let mut c1 = Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, PART)).unwrap();
    assert_eq!(c1.coordinator_epoch(), 1);
    assert_eq!(
        c1.commit_block(
            &[WriteOp::Put {
                key: b"a".to_vec(),
                value: b"1".to_vec()
            }],
            false
        )
        .unwrap(),
        1
    );

    // Equal epoch (1) on a different connection MUST be rejected as Fenced.
    let resp = raw_rpc(
        srvs[0].local_addr(),
        &Request::Hello {
            cluster_id: CLUSTER_ID,
            shard_id: 0,
            num_shards: 2,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 1,
            coordinator_id: 0,
        },
    );
    assert!(matches!(
        resp,
        Response::Err {
            code: ErrorCode::Fenced,
            ..
        }
    ));

    // New coordinator takes over at epoch 2.
    let c2 = Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, PART)).unwrap();
    assert_eq!(c2.coordinator_epoch(), 2);
    assert_eq!(c2.confirmed_lsn(), 1);

    // Zombie coordinator c1 is now fenced on commit_block!
    assert!(
        c1.commit_block(
            &[WriteOp::Put {
                key: b"b".to_vec(),
                value: b"2".to_vec()
            }],
            false
        )
        .is_err()
    );

    // Restart shard 0; persisted epoch 2 must still reject epoch 1 and 2, and accept epoch 3.
    let old = srvs.remove(0);
    old.shutdown();
    srvs.insert(
        0,
        ShardServer::start(&shard_dirs[0], "127.0.0.1:0".parse().unwrap(), db_cfg(), 4).unwrap(),
    );
    let stale_after_restart = raw_rpc(
        srvs[0].local_addr(),
        &Request::Hello {
            cluster_id: CLUSTER_ID,
            shard_id: 0,
            num_shards: 2,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 2,
            coordinator_id: 0,
        },
    );
    assert!(matches!(
        stale_after_restart,
        Response::Err {
            code: ErrorCode::Fenced,
            ..
        }
    ));

    drop(c2);
    let c3 = Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, PART)).unwrap();
    assert_eq!(c3.coordinator_epoch(), 3);
    assert_eq!(c3.confirmed_lsn(), 1);
}

#[test]
fn recovery_checks_epoch_jump_before_fencing_any_shard() {
    use ramdb_shard::server::MAX_EPOCH_JUMP;

    for (low, high) in [
        (7, 7 + MAX_EPOCH_JUMP - 1),
        (7, 7 + MAX_EPOCH_JUMP),
        (u64::MAX - 1, u64::MAX - 1),
        (u64::MAX, u64::MAX),
    ] {
        let dir = TempDir::new("epoch-preflight");
        let dirs = init_cluster(dir.path(), 2, 0, PART);
        for (path, epoch) in dirs.iter().zip([high, low]) {
            let mut meta = ShardMeta::load(path).unwrap();
            meta.coordinator_epoch = epoch;
            meta.save_atomic(path).unwrap();
        }
        let servers = start_cluster(&dirs, 4);
        let cfg = cluster_cfg(&servers, 0, PART);
        if high - low == MAX_EPOCH_JUMP - 1 {
            let c = Coordinator::connect_and_recover(cfg).unwrap();
            assert_eq!(c.coordinator_epoch(), high + 1);
            continue;
        }

        let mut hook_called = false;
        let result = Coordinator::connect_and_recover_with_hooks(
            cfg,
            0,
            |_, _| {
                hook_called = true;
                Ok(())
            },
            |_| panic!("recovery reached pre_truncate"),
        );
        for (path, epoch) in dirs.iter().zip([high, low]) {
            assert_eq!(ShardMeta::load(path).unwrap().coordinator_epoch, epoch);
        }
        assert!(!hook_called);
        let err = result
            .err()
            .expect("recovery must reject an unusable epoch");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}

#[test]
fn invalid_apply_block_does_not_contaminate_subsequent_commits() {
    let dir = TempDir::new("no-contam");
    let shard_dirs = init_cluster(dir.path(), 2, 0, PART);
    let srvs = start_cluster(&shard_dirs, 4);

    // Pick a key belonging to shard 0 and a key belonging to shard 1.
    let k0 = (0u64..1000)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| PART.shard_for(k, 2) == 0)
        .unwrap();
    let k1 = (0u64..1000)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| PART.shard_for(k, 2) == 1)
        .unwrap();

    // Establish raw session on shard 0.
    let stream = TcpStream::connect(srvs[0].local_addr()).unwrap();
    let mut r = BufReader::new(stream.try_clone().unwrap());
    let mut w = BufWriter::new(stream);
    write_request(
        &mut w,
        &Request::Hello {
            cluster_id: CLUSTER_ID,
            shard_id: 0,
            num_shards: 2,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 1,
            coordinator_id: 0,
        },
    )
    .unwrap();
    assert!(matches!(
        read_response(&mut r).unwrap(),
        Response::HelloOk(_)
    ));

    // Send a batch whose FIRST op is valid (`k0`) and SECOND op is invalid (misrouted `k1`).
    // Validation must reject BEFORE `begin_epoch` so `k0` is NOT buffered!
    write_request(
        &mut w,
        &Request::ApplyBlock {
            expected_lsn: 0,
            force_snapshot: false,
            ops: vec![
                WriteOp::Put {
                    key: k0.clone(),
                    value: b"MUST_NOT_COMMIT".to_vec(),
                },
                WriteOp::Put {
                    key: k1,
                    value: b"wrong_shard".to_vec(),
                },
            ],
        },
    )
    .unwrap();
    assert!(matches!(
        read_response(&mut r).unwrap(),
        Response::Err {
            code: ErrorCode::Invalid,
            ..
        }
    ));

    // Commit an empty block 0 -> must succeed at LSN 1 and MUST NOT contain `k0`!
    write_request(
        &mut w,
        &Request::ApplyBlock {
            expected_lsn: 0,
            force_snapshot: false,
            ops: vec![],
        },
    )
    .unwrap();
    assert!(matches!(
        read_response(&mut r).unwrap(),
        Response::ApplyOk { committed_lsn: 1 }
    ));

    write_request(
        &mut w,
        &Request::GetAt {
            lsn: 1,
            keys: vec![k0],
        },
    )
    .unwrap();
    assert_eq!(
        read_response(&mut r).unwrap(),
        Response::GetAtOk { values: vec![None] }
    );
}

#[test]
fn partial_commit_with_snapshot_rolls_back_and_skew_gt_1_refuses() {
    let dir = TempDir::new("partial-snap");
    let shard_dirs = init_cluster(dir.path(), 2, 0, PART);
    let srvs = start_cluster(&shard_dirs, 4);

    let k0 = (0u64..1000)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| PART.shard_for(k, 2) == 0)
        .unwrap();
    let k1 = (0u64..1000)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| PART.shard_for(k, 2) == 1)
        .unwrap();

    let mut coord = Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, PART)).unwrap();
    for b in 1..=3u64 {
        let lsn = coord
            .commit_block(
                &[
                    WriteOp::Put {
                        key: k0.clone(),
                        value: format!("b{b}").into_bytes(),
                    },
                    WriteOp::Put {
                        key: k1.clone(),
                        value: format!("b{b}").into_bytes(),
                    },
                ],
                false,
            )
            .unwrap();
        assert_eq!(lsn, b);
    }
    drop(coord);

    // Manually advance ONLY shard 0 by 1 block WITH a forced full snapshot (simulating partial
    // block 4 commit where shard 0 finished 4.snap and shard 1 crashed before block 4).
    let s = TcpStream::connect(srvs[0].local_addr()).unwrap();
    let mut r = BufReader::new(s.try_clone().unwrap());
    let mut w = BufWriter::new(s);
    write_request(
        &mut w,
        &Request::Hello {
            cluster_id: CLUSTER_ID,
            shard_id: 0,
            num_shards: 2,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 2,
            coordinator_id: 0,
        },
    )
    .unwrap();
    assert!(matches!(
        read_response(&mut r).unwrap(),
        Response::HelloOk(_)
    ));
    write_request(
        &mut w,
        &Request::ApplyBlock {
            expected_lsn: 3,
            force_snapshot: true,
            ops: vec![WriteOp::Put {
                key: k0.clone(),
                value: b"ahead_b4".to_vec(),
            }],
        },
    )
    .unwrap();
    assert!(matches!(
        read_response(&mut r).unwrap(),
        Response::ApplyOk { committed_lsn: 4 }
    ));

    // Recover cluster: shard 0 (LSN 4 with 4.snap) must roll back to common_lsn == 3!
    let mut recovered = Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, PART)).unwrap();
    assert_eq!(recovered.confirmed_lsn(), 3);
    let vals = recovered
        .get_multi_at(3, &[k0.clone(), k1.clone()])
        .unwrap();
    assert_eq!(vals, vec![Some(b"b3".to_vec()), Some(b"b3".to_vec())]);
    drop(recovered);

    // Advance shard 0 by TWO blocks (LSN 5 while shard 1 is at 3) -> skew == 2 MUST refuse!
    let s2 = TcpStream::connect(srvs[0].local_addr()).unwrap();
    let mut r2 = BufReader::new(s2.try_clone().unwrap());
    let mut w2 = BufWriter::new(s2);
    write_request(
        &mut w2,
        &Request::Hello {
            cluster_id: CLUSTER_ID,
            shard_id: 0,
            num_shards: 2,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 4,
            coordinator_id: 0,
        },
    )
    .unwrap();
    assert!(matches!(
        read_response(&mut r2).unwrap(),
        Response::HelloOk(_)
    ));
    for expected in [3u64, 4u64] {
        write_request(
            &mut w2,
            &Request::ApplyBlock {
                expected_lsn: expected,
                force_snapshot: false,
                ops: vec![],
            },
        )
        .unwrap();
        assert!(matches!(
            read_response(&mut r2).unwrap(),
            Response::ApplyOk { .. }
        ));
    }
    assert!(Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, PART)).is_err());
}

#[test]
fn read_view_ring_eviction_and_prefix_routing_offline_reshard() {
    let dir = TempDir::new("ring-reshard");
    let prefix_part = PartitionConfig {
        seed_k0: 0xAAAA_BBBB_CCCC_DDDD,
        seed_k1: 0x1234_5678_9ABC_DEF0,
        prefix_len: 4, // account-grouped routing by 4-byte prefix
    };

    // Start with 1 shard, ring capacity = 2.
    let gen0_dirs = init_cluster(dir.path().join("gen0").as_path(), 1, 0, prefix_part);
    let srvs0 = start_cluster(&gen0_dirs, 2);
    let mut coord = Coordinator::connect_and_recover(cluster_cfg(&srvs0, 0, prefix_part)).unwrap();

    for b in 1..=5u64 {
        let mut ops = Vec::new();
        for acct in 0u32..50 {
            let mut key = acct.to_le_bytes().to_vec();
            key.extend_from_slice(b":bal");
            ops.push(WriteOp::Put {
                key,
                value: format!("acct{acct}:b{b}").into_bytes(),
            });
        }
        assert_eq!(coord.commit_block(&ops, false).unwrap(), b);
    }

    // Ring holds last 2 views (LSN 4 and 5): LSN 4 & 5 succeed, LSN 3 is expired, LSN 6 rejected.
    let probe_key = [0u32.to_le_bytes().as_slice(), b":bal"].concat();
    assert_eq!(
        coord
            .get_multi_at(4, std::slice::from_ref(&probe_key))
            .unwrap(),
        vec![Some(b"acct0:b4".to_vec())]
    );
    assert_eq!(
        coord
            .get_multi_at(5, std::slice::from_ref(&probe_key))
            .unwrap(),
        vec![Some(b"acct0:b5".to_vec())]
    );
    assert!(
        coord
            .get_multi_at(3, std::slice::from_ref(&probe_key))
            .is_err()
    );
    assert!(
        coord
            .get_multi_at(6, std::slice::from_ref(&probe_key))
            .is_err()
    );

    // Stop source shard before offline reshard (1 -> 4 shards, including testing 1 -> 4 cutover).
    drop(coord);
    drop(srvs0);

    let gen1_dirs: Vec<PathBuf> = (0..4)
        .map(|i| dir.path().join("gen1").join(format!("shard-{i}")))
        .collect();
    let report = reshard_offline(
        &gen0_dirs,
        &gen1_dirs,
        &dir.path().join("gen1"),
        5,
        None,
        &db_cfg(),
    )
    .unwrap();
    assert_eq!(report.lsn, 5);
    assert_eq!(report.total_items, 50);
    assert_eq!(report.new_topology_gen, 1);
    assert!(
        dir.path()
            .join("gen1")
            .join("GENERATION_MANIFEST")
            .is_file()
    );

    // Reject resharding into already-existing target dirs.
    assert!(
        reshard_offline(
            &gen0_dirs,
            &gen1_dirs,
            &dir.path().join("gen1"),
            5,
            None,
            &db_cfg(),
        )
        .is_err()
    );

    // Boot 4 shards on gen1, verify every key at LSN 5, commit block 6!
    let srvs1 = start_cluster(&gen1_dirs, 4);
    let mut coord1 = Coordinator::connect_and_recover(cluster_cfg(&srvs1, 1, prefix_part)).unwrap();
    assert_eq!(coord1.confirmed_lsn(), 5);

    let all_keys: Vec<Vec<u8>> = (0u32..50)
        .map(|a| [a.to_le_bytes().as_slice(), b":bal"].concat())
        .collect();
    let vals = coord1.get_multi_at(5, &all_keys).unwrap();
    for (a, v) in vals.iter().enumerate() {
        assert_eq!(v.as_deref(), Some(format!("acct{a}:b5").as_bytes()));
    }

    // Wrong topology_gen or wrong partition seed MUST fail Hello!
    let wrong_seed = PartitionConfig {
        seed_k0: 999,
        ..prefix_part
    };
    assert!(Coordinator::connect_and_recover(cluster_cfg(&srvs1, 1, wrong_seed)).is_err());
    assert!(Coordinator::connect_and_recover(cluster_cfg(&srvs1, 0, prefix_part)).is_err());

    // Commit block 6 on the resharded 4-shard cluster.
    assert_eq!(
        coord1
            .commit_block(
                &[WriteOp::Put {
                    key: probe_key.clone(),
                    value: b"acct0:b6".to_vec()
                }],
                true
            )
            .unwrap(),
        6
    );
    assert_eq!(
        coord1.get_multi_at(6, &[probe_key]).unwrap(),
        vec![Some(b"acct0:b6".to_vec())]
    );

    // Also test genesis (H == 0) resharding from 1 -> 2 empty shards.
    let gen0_empty = init_cluster(dir.path().join("empty0").as_path(), 1, 0, PART);
    let gen1_empty = vec![
        dir.path().join("empty1").join("shard-0"),
        dir.path().join("empty1").join("shard-1"),
    ];
    let rep0 = reshard_offline(
        &gen0_empty,
        &gen1_empty,
        &dir.path().join("empty1"),
        0,
        None,
        &db_cfg(),
    )
    .unwrap();
    assert_eq!(rep0.lsn, 0);
    assert_eq!(rep0.total_items, 0);
}

#[test]
fn poisoned_connection_fails_fast_after_read_timeout() {
    // Mock 1-shard server that replies to Probe and Hello normally, then stalls on the first
    // GetAt longer than the coordinator's io_timeout before sending a late reply.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server_done = Arc::new(AtomicBool::new(false));
    let done_flag = Arc::clone(&server_done);
    let srv = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut r = BufReader::new(stream.try_clone().unwrap());
        let mut w = BufWriter::new(stream);
        let meta = ShardMeta {
            cluster_id: CLUSTER_ID,
            shard_id: 0,
            num_shards: 1,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 0,
            last_writer_id: None,
        };
        let mut epoch = 0u64;
        while let Ok(Some(req)) = read_request(&mut r) {
            let resp = match req {
                Request::Probe => Response::ProbeOk(ShardStatus {
                    meta: ShardMeta {
                        coordinator_epoch: epoch,
                        ..meta
                    },
                    current_lsn: 1,
                    oldest_recoverable_lsn: 0,
                    max_snapshot_end_lsn: 0,
                    max_item_bytes: ramdb::DEFAULT_MAX_ITEM_BYTES as u32,
                }),
                Request::Hello {
                    coordinator_epoch, ..
                } => {
                    epoch = coordinator_epoch;
                    Response::HelloOk(ShardStatus {
                        meta: ShardMeta {
                            coordinator_epoch: epoch,
                            ..meta
                        },
                        current_lsn: 1,
                        oldest_recoverable_lsn: 0,
                        max_snapshot_end_lsn: 0,
                        max_item_bytes: ramdb::DEFAULT_MAX_ITEM_BYTES as u32,
                    })
                }
                Request::GetAt { .. } => {
                    thread::sleep(Duration::from_millis(220));
                    Response::GetAtOk {
                        values: vec![Some(b"STALE_LATE_REPLY".to_vec())],
                    }
                }
                _ => Response::Err {
                    code: ErrorCode::Invalid,
                    message: "unexpected".into(),
                },
            };
            if write_response(&mut w, &resp).is_err() {
                break;
            }
            if done_flag.load(Ordering::Relaxed) {
                break;
            }
        }
    });

    let cfg = ClusterConfig {
        cluster_id: CLUSTER_ID,
        topology_gen: 0,
        partition: PART,
        endpoints: vec![addr],
        connect_timeout: Duration::from_secs(2),
        io_timeout: Duration::from_millis(80),
    };
    let mut coord = Coordinator::connect_and_recover(cfg).unwrap();

    // First GetAt times out while the server is sleeping.
    let err1 = coord.get_multi_at(1, &[b"k".to_vec()]).unwrap_err();
    assert!(
        err1.kind() == io::ErrorKind::WouldBlock || err1.kind() == io::ErrorKind::TimedOut,
        "expected timeout error, got {err1:?}"
    );

    // Wait for the late reply to arrive in the kernel socket buffer.
    thread::sleep(Duration::from_millis(250));

    // Second GetAt on the poisoned connection MUST fail fast with BrokenPipe rather than
    // silently returning the stale late reply!
    let err2 = coord.get_multi_at(1, &[b"k".to_vec()]).unwrap_err();
    assert_eq!(err2.kind(), io::ErrorKind::BrokenPipe);

    server_done.store(true, Ordering::Relaxed);
    drop(coord);
    srv.join().unwrap();
}

#[test]
fn concurrent_get_at_drains_cleanly_during_truncate() {
    let dir = TempDir::new("get-at-truncate");
    let shard_dirs = init_cluster(dir.path(), 2, 0, PART);
    let srvs = start_cluster(&shard_dirs, 4);

    let k0 = (0u64..1000)
        .map(|i| i.to_le_bytes().to_vec())
        .find(|k| PART.shard_for(k, 2) == 0)
        .unwrap();

    let mut coord = Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, PART)).unwrap();
    assert_eq!(
        coord
            .commit_block(
                &[WriteOp::Put {
                    key: k0.clone(),
                    value: b"v1".to_vec()
                }],
                false
            )
            .unwrap(),
        1
    );
    drop(coord);

    // Advance only shard 0 to LSN 2.
    {
        let s = TcpStream::connect(srvs[0].local_addr()).unwrap();
        let mut r = BufReader::new(s.try_clone().unwrap());
        let mut w = BufWriter::new(s);
        write_request(
            &mut w,
            &Request::Hello {
                cluster_id: CLUSTER_ID,
                shard_id: 0,
                num_shards: 2,
                topology_gen: 0,
                partition: PART,
                coordinator_epoch: 2,
                coordinator_id: 0,
            },
        )
        .unwrap();
        assert!(matches!(
            read_response(&mut r).unwrap(),
            Response::HelloOk(_)
        ));
        write_request(
            &mut w,
            &Request::ApplyBlock {
                expected_lsn: 1,
                force_snapshot: true,
                ops: vec![WriteOp::Put {
                    key: k0.clone(),
                    value: b"ahead_v2".to_vec(),
                }],
            },
        )
        .unwrap();
        assert!(matches!(
            read_response(&mut r).unwrap(),
            Response::ApplyOk { committed_lsn: 2 }
        ));
    }

    // Hammer shard 0 with concurrent GetAt reads while recovery triggers Truncate(2 -> 1).
    let stop = Arc::new(AtomicBool::new(false));
    let reads_done = Arc::new(AtomicU64::new(0));
    let addr0 = srvs[0].local_addr();
    let k0_reader = k0.clone();
    let stop_r = Arc::clone(&stop);
    let done_r = Arc::clone(&reads_done);
    let reader = thread::spawn(move || {
        let s = TcpStream::connect(addr0).unwrap();
        let mut r = BufReader::new(s.try_clone().unwrap());
        let mut w = BufWriter::new(s);
        while !stop_r.load(Ordering::Relaxed) {
            write_request(
                &mut w,
                &Request::GetAt {
                    lsn: 1,
                    keys: vec![k0_reader.clone()],
                },
            )
            .unwrap();
            match read_response(&mut r).unwrap() {
                Response::GetAtOk { values } => {
                    assert_eq!(values, vec![Some(b"v1".to_vec())]);
                }
                Response::Err {
                    code: ErrorCode::Unavailable,
                    ..
                } => {}
                other => panic!("unexpected response during truncate: {other:?}"),
            }
            done_r.fetch_add(1, Ordering::Relaxed);
        }
    });

    while reads_done.load(Ordering::Relaxed) < 20 {
        thread::yield_now();
    }

    let mut recovered = Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, PART)).unwrap();
    assert_eq!(recovered.confirmed_lsn(), 1);
    assert_eq!(
        recovered
            .get_multi_at(1, std::slice::from_ref(&k0))
            .unwrap(),
        vec![Some(b"v1".to_vec())]
    );

    stop.store(true, Ordering::Relaxed);
    reader.join().unwrap();
}

#[test]
fn refuses_interrupted_reshard_and_enforces_shard_root_lock_and_path_checks() {
    let dir = TempDir::new("root-lock-and-reshard");

    // 1. Interrupted reshard target (valid db/ snapshot, missing SHARD_META) must refuse to boot
    //    and must not create SHARD_LOCK inside the uninitialized directory.
    let partial_target = dir.path().join("aborted-target");
    fs::create_dir_all(&partial_target).unwrap();
    let mut w = SnapshotWriter::create(partial_target.join("db"), 5, &db_cfg()).unwrap();
    w.put(b"k", b"v").unwrap();
    w.finish().unwrap();
    let boot_err = ShardServer::start(&partial_target, "127.0.0.1:0".parse().unwrap(), db_cfg(), 4)
        .err()
        .expect("expected error booting target without SHARD_META");
    assert_eq!(boot_err.kind(), io::ErrorKind::NotFound);
    assert!(!partial_target.join(ShardRootLock::FILENAME).exists());

    // 2. Running ShardServer holds SHARD_LOCK: second ShardServer AND offline reshard must fail.
    let src_dirs = init_cluster(dir.path().join("src").as_path(), 1, 0, PART);
    let srvs = start_cluster(&src_dirs, 4);
    let dup_err = ShardServer::start(&src_dirs[0], "127.0.0.1:0".parse().unwrap(), db_cfg(), 4)
        .err()
        .expect("expected lock error on duplicate ShardServer");
    assert_eq!(dup_err.kind(), io::ErrorKind::WouldBlock);

    let dst_dirs = vec![dir.path().join("dst").join("shard-0")];
    let live_reshard_err = reshard_offline(
        &src_dirs,
        &dst_dirs,
        &dir.path().join("dst"),
        0,
        None,
        &db_cfg(),
    )
    .unwrap_err();
    assert_eq!(live_reshard_err.kind(), io::ErrorKind::WouldBlock);

    drop(srvs);

    // 3. Overlapping target path inside source directory must be rejected before creating files.
    let overlap = vec![src_dirs[0].join("nested-target")];
    assert!(
        reshard_offline(
            &src_dirs,
            &overlap,
            &dir.path().join("m1"),
            0,
            None,
            &db_cfg()
        )
        .is_err()
    );
    assert!(!overlap[0].exists());

    // 4. Existing GENERATION_MANIFEST must be rejected before creating targets.
    let existing_manifest_dir = dir.path().join("existing-manifest");
    fs::create_dir_all(&existing_manifest_dir).unwrap();
    fs::write(existing_manifest_dir.join("GENERATION_MANIFEST"), b"old").unwrap();
    let err = reshard_offline(
        &src_dirs,
        &dst_dirs,
        &existing_manifest_dir,
        0,
        None,
        &db_cfg(),
    )
    .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    assert!(!dst_dirs[0].exists());

    // 5. init_shard rejects num_shards == 0 and shard_id >= num_shards without creating dirs.
    let bad_dir = dir.path().join("bad-meta");
    assert!(
        init_shard(
            &bad_dir,
            ShardMeta {
                cluster_id: CLUSTER_ID,
                shard_id: 0,
                num_shards: 0,
                topology_gen: 0,
                partition: PART,
                coordinator_epoch: 0,
                last_writer_id: None,
            },
            db_cfg(),
        )
        .is_err()
    );
    assert!(
        init_shard(
            &bad_dir,
            ShardMeta {
                cluster_id: CLUSTER_ID,
                shard_id: 2,
                num_shards: 2,
                topology_gen: 0,
                partition: PART,
                coordinator_epoch: 0,
                last_writer_id: None,
            },
            db_cfg(),
        )
        .is_err()
    );
    assert!(!bad_dir.exists());

    // 6. Symlink + `..` traversal (`link/../escape` where `link -> src/db`) must be caught as
    //    overlapping the source shard, and `manifest_dir` inside source must also be rejected.
    let link = dir.path().join("link-to-src-db");
    std::os::unix::fs::symlink(src_dirs[0].join("db"), &link).unwrap();
    let symlink_overlap = vec![link.join("..").join("escape")];
    assert!(
        reshard_offline(
            &src_dirs,
            &symlink_overlap,
            &dir.path().join("m-sym"),
            0,
            None,
            &db_cfg(),
        )
        .is_err()
    );
    assert!(!src_dirs[0].join("escape").exists());

    assert!(reshard_offline(&src_dirs, &dst_dirs, &src_dirs[0], 0, None, &db_cfg()).is_err());
    assert!(!dst_dirs[0].exists());
}

#[test]
fn tainted_coordinator_rejects_second_commit_after_partial_failure() {
    let dir = TempDir::new("tainted-coord");
    let shard_dirs = init_cluster(dir.path(), 2, 0, PART);
    let srvs = start_cluster(&shard_dirs, 8);
    let mut coord = Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, PART)).unwrap();

    // Find one key belonging to shard 0 and one belonging to shard 1.
    let key_s0 = (0u64..1000)
        .map(|i| format!("k{i}").into_bytes())
        .find(|k| PART.shard_for(k, 2) == 0)
        .unwrap();
    let key_s1 = (0u64..1000)
        .map(|i| format!("k{i}").into_bytes())
        .find(|k| PART.shard_for(k, 2) == 1)
        .unwrap();

    // Block 0 succeeds across both shards (LSN 1).
    assert_eq!(
        coord
            .commit_block(
                &[
                    WriteOp::Put {
                        key: key_s0.clone(),
                        value: b"v1_s0".to_vec(),
                    },
                    WriteOp::Put {
                        key: key_s1.clone(),
                        value: b"v1_s1".to_vec(),
                    },
                ],
                false,
            )
            .unwrap(),
        1
    );

    // Fence shard 1 with a higher coordinator_epoch directly so Block 1 commits on shard 0
    // (LSN 2) while shard 1 rejects with ErrorCode::Fenced (a post-dispatch protocol error,
    // NOT a transport error, leaving TCP streams intact).
    {
        let mut s1 = TcpStream::connect(srvs[1].local_addr()).unwrap();
        let fence_req = Request::Hello {
            cluster_id: CLUSTER_ID,
            shard_id: 1,
            num_shards: 2,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: coord.coordinator_epoch() + 1,
            coordinator_id: 777,
        };
        write_request(&mut s1, &fence_req).unwrap();
        assert!(matches!(
            read_response(&mut s1).unwrap(),
            Response::HelloOk(_)
        ));
    }

    let err = coord
        .commit_block(
            &[
                WriteOp::Put {
                    key: key_s0.clone(),
                    value: b"v2_s0".to_vec(),
                },
                WriteOp::Put {
                    key: key_s1.clone(),
                    value: b"v2_s1".to_vec(),
                },
            ],
            false,
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("Fenced"),
        "expected shard 1 Fenced error, got: {err}"
    );

    // A second commit_block on the same coordinator MUST fail immediately because it is tainted,
    // preventing shard 1 from committing a divergent block at LSN 2 while shard 0 is already at 2.
    let err2 = coord
        .commit_block(
            &[WriteOp::Put {
                key: key_s1.clone(),
                value: b"divergent_s1".to_vec(),
            }],
            false,
        )
        .unwrap_err();
    assert_eq!(err2.kind(), io::ErrorKind::BrokenPipe);
    assert!(
        err2.to_string().contains("tainted"),
        "expected tainted error, got: {err2}"
    );

    // Reconnecting via connect_and_recover rolls shard 0 back from 2 -> 1 cleanly.
    drop(coord);
    let mut coord2 = Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, PART)).unwrap();
    assert_eq!(coord2.confirmed_lsn(), 1);
    assert_eq!(
        coord2
            .get_multi_at(1, &[key_s0.clone(), key_s1.clone()])
            .unwrap(),
        vec![Some(b"v1_s0".to_vec()), Some(b"v1_s1".to_vec())]
    );
}

#[test]
fn proto_rejects_oversized_frames_before_encoding() {
    use ramdb_shard::proto::{MAX_FRAME_BYTES, write_request};

    let mut sink = Vec::new();
    let huge = vec![0u8; MAX_FRAME_BYTES];
    let req = Request::ApplyBlock {
        expected_lsn: 0,
        force_snapshot: false,
        ops: vec![WriteOp::Put {
            key: b"k".to_vec(),
            value: huge.clone(),
        }],
    };
    let err = write_request(&mut sink, &req).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    assert!(sink.is_empty());

    let resp = Response::GetAtOk {
        values: vec![Some(huge)],
    };
    let err2 = write_response(&mut sink, &resp).unwrap_err();
    assert_eq!(err2.kind(), io::ErrorKind::InvalidInput);
    assert!(sink.is_empty());
}

#[test]
fn rejects_epoch_jump_enforces_conn_limits_and_recovers_interrupted_init() {
    use ramdb_shard::proto::{MAX_APPLY_OPS, MAX_GET_AT_KEYS, read_request, write_request};
    use std::io::Write;
    use std::net::TcpStream;

    let dir = TempDir::new("hardening");

    // 1. Interrupted init_shard: empty LSN-0 db/ without SHARD_META recovers cleanly.
    let s0 = dir.path().join("shard0");
    let db = ramdb::Database::open(s0.join("db"), db_cfg()).unwrap();
    drop(db);
    let meta = ShardMeta {
        cluster_id: CLUSTER_ID,
        shard_id: 0,
        num_shards: 1,
        topology_gen: 0,
        partition: PART,
        coordinator_epoch: 0,
        last_writer_id: None,
    };
    init_shard(&s0, meta, db_cfg()).unwrap();

    // 2. Start server with tight connection cap (2) and short idle timeout (150ms).
    let srv = ShardServer::start_with_limits(
        &s0,
        "127.0.0.1:0".parse().unwrap(),
        db_cfg(),
        8,
        2,
        Duration::from_millis(150),
    )
    .unwrap();
    let addr = srv.local_addr();

    // 3. Hello with u64::MAX or jump > MAX_EPOCH_JUMP must be rejected without bricking SHARD_META.
    {
        let mut s = TcpStream::connect(addr).unwrap();
        for bad_epoch in [u64::MAX, ramdb_shard::server::MAX_EPOCH_JUMP + 1] {
            write_request(
                &mut s,
                &Request::Hello {
                    cluster_id: CLUSTER_ID,
                    shard_id: 0,
                    num_shards: 1,
                    topology_gen: 0,
                    partition: PART,
                    coordinator_epoch: bad_epoch,
                    coordinator_id: 0,
                },
            )
            .unwrap();
            let resp = read_response(&mut s).unwrap();
            assert!(
                matches!(
                    resp,
                    Response::Err {
                        code: ErrorCode::Invalid,
                        ..
                    }
                ),
                "expected Invalid for bad epoch {bad_epoch}, got {resp:?}"
            );
        }
    }

    // 4. Oversized ApplyBlock frame (> 64 KiB) from an unauthenticated connection is closed
    //    early before allocating the full frame payload.
    {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let fake_body_len: u32 = 128 * 1024;
        let mut hdr = [0u8; 5];
        hdr[0..4].copy_from_slice(&fake_body_len.to_le_bytes());
        hdr[4] = 3; // MsgType::ApplyBlock
        s.write_all(&hdr).unwrap();
        assert!(read_response(&mut s).is_err());
    }

    // 5. Connection cap (2) rejects a 3rd idle peer, then idle timeout reaps the 2 idle peers.
    let _idle1 = TcpStream::connect(addr).unwrap();
    let _idle2 = TcpStream::connect(addr).unwrap();
    // Give accept_loop a brief moment to register both sockets.
    std::thread::sleep(Duration::from_millis(40));
    {
        let mut s3 = TcpStream::connect(addr).unwrap();
        s3.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        let _ = write_request(&mut s3, &Request::Probe);
        assert!(read_response(&mut s3).is_err());
    }
    // Wait for idle timeout (150ms) to reap _idle1 and _idle2.
    std::thread::sleep(Duration::from_millis(260));
    {
        let mut s = TcpStream::connect(addr).unwrap();
        write_request(&mut s, &Request::Probe).unwrap();
        assert!(matches!(
            read_response(&mut s).unwrap(),
            Response::ProbeOk(_)
        ));
    }

    // 6. Proto count caps bound decode memory amplification.
    {
        let mut wire = Vec::new();
        let body_len = (1 + 8 + 1 + 4 + 5 * (MAX_APPLY_OPS + 1)) as u32;
        wire.extend_from_slice(&body_len.to_le_bytes());
        wire.push(3); // ApplyBlock
        wire.extend_from_slice(&0u64.to_le_bytes());
        wire.push(0);
        wire.extend_from_slice(&((MAX_APPLY_OPS + 1) as u32).to_le_bytes());
        wire.resize(4 + body_len as usize, 2);
        assert!(read_request(&mut wire.as_slice()).is_err());

        let mut wire2 = Vec::new();
        let body_len2 = (1 + 8 + 4 + 4 * (MAX_GET_AT_KEYS + 1)) as u32;
        wire2.extend_from_slice(&body_len2.to_le_bytes());
        wire2.push(5); // GetAt
        wire2.extend_from_slice(&0u64.to_le_bytes());
        wire2.extend_from_slice(&((MAX_GET_AT_KEYS + 1) as u32).to_le_bytes());
        wire2.resize(4 + body_len2 as usize, 0);
        assert!(read_request(&mut wire2.as_slice()).is_err());
    }

    // 7. Real Coordinator still connects cleanly at epoch 1 after all rejected probes/hellos.
    let mut coord = Coordinator::connect_and_recover(ClusterConfig {
        cluster_id: CLUSTER_ID,
        topology_gen: 0,
        partition: PART,
        endpoints: vec![addr],
        connect_timeout: Duration::from_secs(2),
        io_timeout: Duration::from_secs(5),
    })
    .unwrap();
    assert_eq!(coord.coordinator_epoch(), 1);
    assert_eq!(
        coord
            .commit_block(
                &[WriteOp::Put {
                    key: b"ok".to_vec(),
                    value: b"yes".to_vec(),
                }],
                false
            )
            .unwrap(),
        1
    );
}

#[test]
fn wiped_shard_db_fails_loudly_and_interrupted_truncate_to_zero_recovers() {
    let dir = TempDir::new("wiped-shard-db");
    let shard_dirs = init_cluster(dir.path(), 2, 0, PART);
    let srvs = start_cluster(&shard_dirs, 8);
    let mut coord = Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, PART)).unwrap();

    // Commit block 0 across both shards (confirmed LSN 1).
    let ops: Vec<WriteOp> = (0u64..20)
        .map(|i| WriteOp::Put {
            key: format!("k{i:03}").into_bytes(),
            value: format!("v{i:03}").into_bytes(),
        })
        .collect();
    assert_eq!(coord.commit_block(&ops, false).unwrap(), 1);
    drop(coord);
    for s in srvs {
        s.shutdown();
    }

    // 1. Replace shard 1's db/ with an empty directory while preserving SHARD_META.
    let s1_db = shard_dirs[1].join("db");
    fs::remove_dir_all(&s1_db).unwrap();
    fs::create_dir(&s1_db).unwrap();

    // Shard 1 MUST fail loudly instead of silently opening at LSN 0 and rolling back shard 0.
    let err = ShardServer::start(&shard_dirs[1], "127.0.0.1:0".parse().unwrap(), db_cfg(), 8)
        .err()
        .expect("wiped shard db/ must fail loudly on start");
    assert_eq!(err.kind(), io::ErrorKind::NotFound);

    // Even with a stray LOCK file or a symlink named `1.snap -> ../SHARD_META` (no real regular
    // WAL/snapshot file), shard 1 must still refuse to open.
    fs::write(s1_db.join("LOCK"), b"").unwrap();
    std::os::unix::fs::symlink("../SHARD_META", s1_db.join("1.snap")).unwrap();
    let err2 = ShardServer::start(&shard_dirs[1], "127.0.0.1:0".parse().unwrap(), db_cfg(), 8)
        .err()
        .expect("shard db/ with only LOCK/symlink and no real WAL/snapshot must fail loudly");
    assert_eq!(err2.kind(), io::ErrorKind::NotFound);

    // Healthy shard 0 remains completely untouched at LSN 1.
    let srv0 =
        ShardServer::start(&shard_dirs[0], "127.0.0.1:0".parse().unwrap(), db_cfg(), 8).unwrap();
    let mut probe_stream = std::net::TcpStream::connect(srv0.local_addr()).unwrap();
    ramdb_shard::proto::write_request(&mut probe_stream, &Request::Probe).unwrap();
    match read_response(&mut probe_stream).unwrap() {
        Response::ProbeOk(st) => assert_eq!(st.current_lsn, 1),
        other => panic!("unexpected probe response: {other:?}"),
    }
    srv0.shutdown();

    // 2. Simulate a crash mid-`Truncate(0)` after in-place truncation of `0.log` to 0 bytes
    //    (never unlinked): shard 1 must recover cleanly to LSN 0 without any sidecar marker.
    fs::remove_file(s1_db.join("1.snap")).unwrap();
    fs::write(s1_db.join("0.log"), b"").unwrap();
    let srv1 =
        ShardServer::start(&shard_dirs[1], "127.0.0.1:0".parse().unwrap(), db_cfg(), 8).unwrap();
    assert!(s1_db.join("0.log").is_file(), "db/0.log must exist");
    srv1.shutdown();

    // Coordinator now legitimately sees shard 0 at LSN 1 and shard 1 at LSN 0, rolls shard 0
    // back to LSN 0 via in-place `open_truncate(0)` (preserving `db/0.log` inode so it is never
    // unlinked), and commits cleanly!
    use std::os::unix::fs::MetadataExt;
    let s0_wal = shard_dirs[0].join("db").join("0.log");
    let wal_ino_before = fs::symlink_metadata(&s0_wal).unwrap().ino();
    let _wal_pin = fs::File::open(&s0_wal).unwrap();

    let srvs2 = start_cluster(&shard_dirs, 8);
    let mut coord2 = Coordinator::connect_and_recover(cluster_cfg(&srvs2, 0, PART)).unwrap();
    assert_eq!(coord2.confirmed_lsn(), 0);
    let wal_ino_after = fs::symlink_metadata(&s0_wal).unwrap().ino();
    assert_eq!(
        wal_ino_before, wal_ino_after,
        "open_truncate(0) must truncate 0.log in-place rather than unlink-and-recreate"
    );
    assert_eq!(coord2.commit_block(&ops, false).unwrap(), 1);

    // 3. init_shard refuses a symlink at db/0.log without following or truncating its target.
    let sym_shard = dir.path().join("sym-init");
    let sym_db = sym_shard.join("db");
    fs::create_dir_all(&sym_db).unwrap();
    let victim = dir.path().join("victim.txt");
    fs::write(&victim, b"do-not-truncate").unwrap();
    std::os::unix::fs::symlink(&victim, sym_db.join("0.log")).unwrap();
    let init_err = init_shard(
        &sym_shard,
        ShardMeta {
            cluster_id: CLUSTER_ID,
            shard_id: 0,
            num_shards: 1,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 0,
            last_writer_id: None,
        },
        db_cfg(),
    )
    .unwrap_err();
    assert_eq!(init_err.kind(), io::ErrorKind::Other);
    assert_eq!(fs::read(&victim).unwrap(), b"do-not-truncate");
    assert!(!sym_shard.join(ShardMeta::FILENAME).exists());
}

#[test]
fn apply_worker_buckets_distribute_evenly_and_preserve_same_key_order() {
    use ramdb_shard::server::apply_worker_bucket;

    let bench_part = PartitionConfig {
        seed_k0: 0x0123_4567_89ab_cdef,
        seed_k1: 0xfedc_ba98_7654_3210,
        prefix_len: 0,
    };

    // 1. Check 100,000 keys across both 4 shards x 8 workers and 8 shards x 8 workers:
    //    every worker on every shard must receive a balanced share of keys.
    for num_shards in [4u32, 8u32] {
        let workers = 8usize;
        let mut per_shard = vec![vec![0usize; workers]; num_shards as usize];
        for k in 0u64..100_000 {
            let key = k.to_le_bytes();
            let s = bench_part.shard_for(&key, num_shards) as usize;
            let w = apply_worker_bucket(&bench_part, &key, workers);
            // Determinism check for identical key.
            assert_eq!(w, apply_worker_bucket(&bench_part, &key, workers));
            per_shard[s][w] += 1;
        }
        let expected_per_worker = 100_000.0 / (num_shards as f64 * workers as f64);
        for (s, buckets) in per_shard.iter().enumerate() {
            for (w, &count) in buckets.iter().enumerate() {
                assert!(
                    (count as f64) > expected_per_worker * 0.80
                        && (count as f64) < expected_per_worker * 1.20,
                    "unbalanced worker bucket for {num_shards} shards (shard {s}, worker {w}): count={count}, expected~{expected_per_worker:.1}, buckets={buckets:?}"
                );
            }
        }
    }

    // 2. End-to-end parallel ApplyBlock (> 512 ops on one shard) preserves exact input order
    //    when multiple Put/Remove ops touch the same keys inside one block.
    let dir = TempDir::new("worker-bucket-order");
    let shard_dirs = init_cluster(dir.path(), 1, 0, bench_part);
    let srvs = start_cluster(&shard_dirs, 8);
    let mut coord = Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, bench_part)).unwrap();

    let mut ops = Vec::with_capacity(1200);
    for i in 0u64..600 {
        ops.push(WriteOp::Put {
            key: format!("k{i:04}").into_bytes(),
            value: b"first".to_vec(),
        });
    }
    // Overwrite even keys and remove keys divisible by 3 in the SAME block (> 512 ops triggers parallel buckets).
    for i in 0u64..600 {
        if i.is_multiple_of(3) {
            ops.push(WriteOp::Remove {
                key: format!("k{i:04}").into_bytes(),
            });
        } else if i.is_multiple_of(2) {
            ops.push(WriteOp::Put {
                key: format!("k{i:04}").into_bytes(),
                value: b"second".to_vec(),
            });
        }
    }
    assert_eq!(coord.commit_block(&ops, false).unwrap(), 1);

    let keys: Vec<Vec<u8>> = (0u64..600)
        .map(|i| format!("k{i:04}").into_bytes())
        .collect();
    let vals = coord.get_multi_at(1, &keys).unwrap();
    for (i, val) in vals.into_iter().enumerate() {
        let i = i as u64;
        if i.is_multiple_of(3) {
            assert_eq!(val, None, "key {i} should be removed");
        } else if i.is_multiple_of(2) {
            assert_eq!(val.as_deref(), Some(b"second".as_slice()), "key {i}");
        } else {
            assert_eq!(val.as_deref(), Some(b"first".as_slice()), "key {i}");
        }
    }
}

#[test]
fn active_writer_mid_frame_timeout_closes_instead_of_desyncing() {
    use ramdb_shard::proto::{read_response, write_request};
    use std::io::Write;
    use std::net::TcpStream;

    let dir = TempDir::new("mid-frame-timeout");
    let shard_dirs = init_cluster(dir.path(), 1, 0, PART);
    let srv = ShardServer::start_with_limits(
        &shard_dirs[0],
        "127.0.0.1:0".parse().unwrap(),
        db_cfg(),
        8,
        16,
        Duration::from_millis(200),
    )
    .unwrap();
    let addr = srv.local_addr();

    let hello = |epoch: u64| Request::Hello {
        cluster_id: CLUSTER_ID,
        shard_id: 0,
        num_shards: 1,
        topology_gen: 0,
        partition: PART,
        coordinator_epoch: epoch,
        coordinator_id: 0,
    };

    // 1. Quiet active writer across > idle timeout (0 bytes sent) MUST remain alive.
    let mut s1 = TcpStream::connect(addr).unwrap();
    s1.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    write_request(&mut s1, &hello(1)).unwrap();
    assert!(matches!(
        read_response(&mut s1).unwrap(),
        Response::HelloOk(_)
    ));

    thread::sleep(Duration::from_millis(320));
    write_request(
        &mut s1,
        &Request::ApplyBlock {
            expected_lsn: 0,
            force_snapshot: false,
            ops: vec![WriteOp::Put {
                key: b"k0".to_vec(),
                value: b"v0".to_vec(),
            }],
        },
    )
    .unwrap();
    assert!(matches!(
        read_response(&mut s1).unwrap(),
        Response::ApplyOk { committed_lsn: 1 }
    ));

    // 2. Active writer sends 4-byte length + partial ApplyBlock body whose remaining 5 bytes
    //    are a valid encoded Probe frame (`[1, 0, 0, 0, 1]`), stalls past the idle timeout,
    //    and then sends those remaining 5 bytes. On the old desync bug, the server would
    //    `continue` and reply `ProbeOk`; with the fix, the server closes the connection.
    let mut probe_wire = Vec::new();
    write_request(&mut probe_wire, &Request::Probe).unwrap();
    assert_eq!(probe_wire, [1, 0, 0, 0, 1]);

    let mut apply_wire = Vec::new();
    write_request(
        &mut apply_wire,
        &Request::ApplyBlock {
            expected_lsn: 1,
            force_snapshot: false,
            ops: vec![WriteOp::Put {
                key: b"k1".to_vec(),
                value: probe_wire.clone(),
            }],
        },
    )
    .unwrap();
    let split = apply_wire.len() - probe_wire.len();
    assert_eq!(&apply_wire[split..], probe_wire.as_slice());
    s1.write_all(&apply_wire[..split]).unwrap();
    s1.flush().unwrap();

    thread::sleep(Duration::from_millis(500));

    // Sending the remainder + reading a response must observe socket closure (EOF/reset),
    // not a client read timeout and not a desynced ProbeOk.
    let write_res = s1.write_all(&apply_wire[split..]).and_then(|_| s1.flush());
    if write_res.is_ok() {
        match read_response(&mut s1) {
            Err(e)
                if e.kind() != io::ErrorKind::WouldBlock && e.kind() != io::ErrorKind::TimedOut => {
            }
            other => panic!(
                "expected server to close stalled mid-frame writer connection (not hang or desync into ProbeOk), got {other:?}"
            ),
        }
    }
    drop(s1);

    // 3. Active writer sends 2 of the 4 frame-length bytes, stalls past idle timeout, then sends
    //    a full 5-byte Probe frame. On the old desync bug the server dropped those 2 bytes and
    //    replied `ProbeOk`; with the fix the server closes the connection.
    let mut s2 = TcpStream::connect(addr).unwrap();
    s2.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    write_request(&mut s2, &hello(2)).unwrap();
    assert!(matches!(
        read_response(&mut s2).unwrap(),
        Response::HelloOk(_)
    ));

    s2.write_all(&probe_wire[..2]).unwrap();
    s2.flush().unwrap();

    thread::sleep(Duration::from_millis(500));

    let write_res = s2.write_all(&probe_wire).and_then(|_| s2.flush());
    if write_res.is_ok() {
        match read_response(&mut s2) {
            Err(e)
                if e.kind() != io::ErrorKind::WouldBlock && e.kind() != io::ErrorKind::TimedOut => {
            }
            other => panic!(
                "expected server to close stalled partial-length writer connection (not hang or accept Probe), got {other:?}"
            ),
        }
    }
    drop(s2);

    // 4. Shard remains healthy at LSN 1 and a new Coordinator can reconnect and commit cleanly.
    let mut coord =
        Coordinator::connect_and_recover(cluster_cfg(std::slice::from_ref(&srv), 0, PART)).unwrap();
    assert_eq!(coord.confirmed_lsn(), 1);
    assert_eq!(
        coord
            .commit_block(
                &[WriteOp::Put {
                    key: b"k1".to_vec(),
                    value: b"clean".to_vec(),
                }],
                false,
            )
            .unwrap(),
        2
    );
}

#[test]
fn record_digest_preserves_untagged_encoding() {
    // Captured from record_digest before tagged records (fa43635).
    let legacy = 0x800a_5b97_312c_c788;
    assert_eq!(PART.record_digest(b"acct:1", b"same-payload"), legacy);
    assert_eq!(
        PART.record_digest_tagged(b"acct:1", 0, b"same-payload"),
        legacy
    );

    // An optional tag before the value length would encode these identically.
    assert_ne!(
        PART.record_digest(b"k", &[0]),
        PART.record_digest_tagged(b"k", 1, b"")
    );
    assert_ne!(
        PART.record_digest(b"k", b""),
        PART.record_digest_tagged(b"k", 1, b"")
    );
}

#[test]
fn reshard_offline_preserves_and_verifies_record_tags() {
    use std::collections::BTreeMap;

    // 1. Tag-only difference changes `record_digest_tagged`.
    assert_ne!(
        PART.record_digest_tagged(b"acct:1", 1, b"same-payload"),
        PART.record_digest_tagged(b"acct:1", 2, b"same-payload")
    );

    // 2. Populate 2 source shards directly via `ramdb::Database::put_tagged` (mixing tag 0,
    //    non-zero tags, tag 255, and empty values), reshard 2 -> 4, and verify every target
    //    preserves exact `(key, tag, value)`.
    let root = TempDir::new("reshard-tags");
    let src_dirs = init_cluster(root.path(), 2, 0, PART);
    let mut expected: BTreeMap<Vec<u8>, (u8, Vec<u8>)> = BTreeMap::new();

    type TaggedRecord = (Vec<u8>, u8, Vec<u8>);
    let mut per_shard: Vec<Vec<TaggedRecord>> = vec![Vec::new(), Vec::new()];
    for i in 0..80u64 {
        let key = format!("tagged:{i:03}").into_bytes();
        let tag = match i % 4 {
            0 => 0u8,
            1 => 1u8,
            2 => 55u8,
            _ => u8::MAX,
        };
        let val = if i % 7 == 0 {
            Vec::new()
        } else {
            format!("payload-{i:03}").into_bytes()
        };
        let sid = PART.shard_for(&key, 2) as usize;
        per_shard[sid].push((key.clone(), tag, val.clone()));
        expected.insert(key, (tag, val));
    }

    for (sid, dir) in src_dirs.iter().enumerate() {
        let mut db = ramdb::Database::open(dir.join("db"), db_cfg()).unwrap();
        for (k, tag, v) in &per_shard[sid] {
            db.put_tagged(k, *tag, v).unwrap();
        }
        assert_eq!(db.sync().unwrap(), 1);
    }

    let dst_dirs_a: Vec<PathBuf> = (0..4)
        .map(|i| root.path().join(format!("gen1-a-shard-{i}")))
        .collect();
    let manifest_a = root.path().join("manifest-a");
    let rep_a = reshard_offline(&src_dirs, &dst_dirs_a, &manifest_a, 1, None, &db_cfg()).unwrap();
    assert_eq!(rep_a.total_items, expected.len() as u64);

    let mut actual: BTreeMap<Vec<u8>, (u8, Vec<u8>)> = BTreeMap::new();
    for (tid, dst) in dst_dirs_a.iter().enumerate() {
        let ro = ramdb::Database::open_at_lsn(dst.join("db"), 1, db_cfg()).unwrap();
        ro.for_each_tagged(|k, tag, v| {
            assert_eq!(PART.shard_for(k, 4) as usize, tid);
            assert!(actual.insert(k.to_vec(), (tag, v.to_vec())).is_none());
        });
        drop(ro);

        let db = ramdb::Database::open(dst.join("db"), db_cfg()).unwrap();
        for (k, (tag, v)) in &expected {
            if PART.shard_for(k, 4) as usize == tid {
                assert_eq!(db.get_tagged(k), Some((*tag, v.clone())));
            }
        }
    }
    assert_eq!(actual, expected);

    // 3. Tag-only overwrite on a single key (identical value bytes) must change the
    //    verified reshard digest and propagate the updated tag to the new targets.
    let flip_key = b"tagged:001".to_vec();
    let flip_sid = PART.shard_for(&flip_key, 2) as usize;
    let (old_tag, flip_val) = expected.get(&flip_key).unwrap().clone();
    let new_tag = old_tag.wrapping_add(1);
    {
        let mut db = ramdb::Database::open(src_dirs[flip_sid].join("db"), db_cfg()).unwrap();
        db.put_tagged(&flip_key, new_tag, &flip_val).unwrap();
        assert_eq!(db.sync().unwrap(), 2);
        // Advance peer shard to LSN 2 with an empty commit so both shards align at LSN 2.
        let other_sid = 1 - flip_sid;
        let mut other = ramdb::Database::open(src_dirs[other_sid].join("db"), db_cfg()).unwrap();
        assert_eq!(other.sync().unwrap(), 2);
    }
    expected.insert(flip_key.clone(), (new_tag, flip_val));

    let dst_dirs_b: Vec<PathBuf> = (0..4)
        .map(|i| root.path().join(format!("gen1-b-shard-{i}")))
        .collect();
    let manifest_b = root.path().join("manifest-b");
    let rep_b = reshard_offline(&src_dirs, &dst_dirs_b, &manifest_b, 2, None, &db_cfg()).unwrap();
    assert_eq!(rep_b.total_items, rep_a.total_items);
    assert_ne!(
        rep_b.content_digest, rep_a.content_digest,
        "tag-only difference must change reshard verification digest"
    );

    let flip_dst = PART.shard_for(&flip_key, 4) as usize;
    let ro_b = ramdb::Database::open_at_lsn(dst_dirs_b[flip_dst].join("db"), 2, db_cfg()).unwrap();
    assert_eq!(ro_b.get_tagged(&flip_key), expected.get(&flip_key).cloned());
}

#[test]
fn get_at_exceeding_max_frame_bytes_returns_invalid_and_drains_cleanly() {
    let tmp = TempDir::new("get-at-too-large");
    let shard_dir = tmp.path().join("shard-0");
    let mut cfg = db_cfg();
    cfg.max_item_bytes = 4 * 1024 * 1024;
    init_shard(
        &shard_dir,
        ShardMeta {
            cluster_id: 1,
            shard_id: 0,
            num_shards: 1,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 0,
            last_writer_id: None,
        },
        cfg.clone(),
    )
    .unwrap();
    let srv = ShardServer::start(&shard_dir, "127.0.0.1:0".parse().unwrap(), cfg, 4).unwrap();
    let addr = srv.local_addr();

    let mut coord = Coordinator::connect_and_recover(ClusterConfig {
        cluster_id: 1,
        topology_gen: 0,
        partition: PART,
        endpoints: vec![addr],
        connect_timeout: Duration::from_secs(5),
        io_timeout: Duration::from_secs(10),
    })
    .unwrap();

    // Commit one 3 MiB value (LSN 1) and one small value (LSN 2).
    let big_val = vec![0x5Au8; 3 * 1024 * 1024];
    assert_eq!(
        coord
            .commit_block(
                &[WriteOp::Put {
                    key: b"big".to_vec(),
                    value: big_val.clone(),
                }],
                false,
            )
            .unwrap(),
        1
    );
    assert_eq!(
        coord
            .commit_block(
                &[WriteOp::Put {
                    key: b"small".to_vec(),
                    value: b"ok".to_vec(),
                }],
                false,
            )
            .unwrap(),
        2
    );

    // 22 * 3 MiB = 66 MiB > MAX_FRAME_BYTES (64 MiB):
    // 1) A raw GetAt request must receive ErrorCode::ResponseTooLarge (cleaning up resp_buf and
    //    decrementing in_flight_reads).
    let too_many_big: Vec<Vec<u8>> = vec![b"big".to_vec(); 22];
    {
        let raw_stream = TcpStream::connect(addr).unwrap();
        raw_stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut r = BufReader::new(raw_stream.try_clone().unwrap());
        let mut w = BufWriter::new(raw_stream);
        write_request(
            &mut w,
            &Request::GetAt {
                lsn: 2,
                keys: too_many_big.clone(),
            },
        )
        .unwrap();
        assert!(matches!(
            read_response(&mut r).unwrap(),
            Response::Err {
                code: ErrorCode::ResponseTooLarge,
                ..
            }
        ));
    }

    // 2) Coordinator::get_multi_at automatically bisects on ResponseTooLarge and returns all 22.
    let bisected = coord.get_multi_at(2, &too_many_big).unwrap();
    assert_eq!(bisected.len(), 22);
    assert!(
        bisected
            .iter()
            .all(|v| v.as_deref() == Some(big_val.as_slice()))
    );

    // The same TCP connection must cleanly serve a subsequent GetAt without buffer corruption.
    assert_eq!(
        coord
            .get_multi_at(
                2,
                &[b"small".to_vec(), b"missing".to_vec(), b"big".to_vec()]
            )
            .unwrap(),
        vec![Some(b"ok".to_vec()), None, Some(big_val)]
    );

    // Verify `in_flight_reads` returned to 0 by issuing a Truncate (which waits on reads_drained_cv).
    drop(coord);
    let stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut r = BufReader::new(stream.try_clone().unwrap());
    let mut w = BufWriter::new(stream);
    write_request(
        &mut w,
        &Request::Hello {
            cluster_id: 1,
            shard_id: 0,
            num_shards: 1,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 2,
            coordinator_id: 0,
        },
    )
    .unwrap();
    assert!(matches!(
        read_response(&mut r).unwrap(),
        Response::HelloOk(_)
    ));
    write_request(&mut w, &Request::Truncate { target_lsn: 1 }).unwrap();
    assert!(matches!(
        read_response(&mut r).unwrap(),
        Response::TruncateOk { current_lsn: 1, .. }
    ));
}

#[test]
fn read_pool_confirmed_lsn_bound_rejects_future_lsn_locally() {
    let root = TempDir::new("read-pool-bound");
    let dirs = init_cluster(root.path(), 2, 0, PART);
    let servers: Vec<ShardServer> = dirs
        .iter()
        .map(|d| ShardServer::start(d, "127.0.0.1:0".parse().unwrap(), db_cfg(), 16).unwrap())
        .collect();
    let cfg = cluster_cfg(&servers, 0, PART);
    let mut coord = Coordinator::connect_and_recover(cfg.clone()).unwrap();
    let pool = ShardReadPool::new(cfg, 4)
        .unwrap()
        .with_confirmed_lsn(coord.confirmed_lsn_handle());

    // At confirmed_lsn == 0, requesting lsn 1 fails locally with FutureLsn.
    assert!(matches!(
        pool.get_at(1, b"k1"),
        Err(ReadAtError::FutureLsn(_))
    ));
    assert!(matches!(
        pool.get_multi_at(1, &[b"k1", b"k2"]),
        Err(ReadAtError::FutureLsn(_))
    ));

    // Once commit_block advances confirmed_lsn to 1, reads at lsn 1 succeed while lsn 2 fails.
    assert_eq!(
        coord
            .commit_block(
                &[
                    WriteOp::Put {
                        key: b"k1".to_vec(),
                        value: b"v1".to_vec(),
                    },
                    WriteOp::Put {
                        key: b"k2".to_vec(),
                        value: b"v2".to_vec(),
                    },
                ],
                false
            )
            .unwrap(),
        1
    );
    assert_eq!(pool.get_at(1, b"k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(
        pool.get_multi_at(1, &[b"k1", b"k2"]).unwrap(),
        vec![Some(b"v1".to_vec()), Some(b"v2".to_vec())]
    );
    assert!(matches!(
        pool.get_at(2, b"k1"),
        Err(ReadAtError::FutureLsn(_))
    ));
}

#[test]
fn coordinator_chunks_large_get_multi_at_and_encode_invalid_input_does_not_poison() {
    let root = TempDir::new("coord-chunk-encode");
    let dirs = init_cluster(root.path(), 1, 0, PART);
    let servers =
        vec![ShardServer::start(&dirs[0], "127.0.0.1:0".parse().unwrap(), db_cfg(), 16).unwrap()];
    let cfg = cluster_cfg(&servers, 0, PART);
    let mut coord = Coordinator::connect_and_recover(cfg).unwrap();

    assert_eq!(
        coord
            .commit_block(
                &[WriteOp::Put {
                    key: b"hit".to_vec(),
                    value: b"found".to_vec(),
                }],
                false,
            )
            .unwrap(),
        1
    );

    // 1. Coordinator::get_multi_at with > MAX_GET_AT_KEYS (256,001 keys) on a single shard
    //    chunks cleanly instead of killing the writer session.
    let mut many_keys = vec![b"m".to_vec(); MAX_GET_AT_KEYS + 1];
    many_keys[0] = b"hit".to_vec();
    many_keys[MAX_GET_AT_KEYS] = b"hit".to_vec();
    let vals = coord.get_multi_at(1, &many_keys).unwrap();
    assert_eq!(vals.len(), MAX_GET_AT_KEYS + 1);
    assert_eq!(vals[0].as_deref(), Some(b"found".as_slice()));
    assert_eq!(vals[1], None);
    assert_eq!(vals[MAX_GET_AT_KEYS].as_deref(), Some(b"found".as_slice()));

    // 2. Oversized aggregate ApplyBlock (many individually valid items summing past
    //    MAX_FRAME_BYTES) fails pre-dispatch validation with InvalidInput without tainting
    //    or poisoning the Coordinator writer session.
    let max_val_len = coord.max_item_bytes() - 24 - b"too-big".len();
    let ops_to_exceed = (MAX_FRAME_BYTES / max_val_len) + 2;
    let big_batch: Vec<WriteOp> = (0..ops_to_exceed)
        .map(|_| WriteOp::Put {
            key: b"too-big".to_vec(),
            value: vec![0xAAu8; max_val_len],
        })
        .collect();
    let err = coord.commit_block(&big_batch, false).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    assert!(
        err.to_string().contains("MAX_FRAME_BYTES"),
        "expected aggregate MAX_FRAME_BYTES error, got: {err}"
    );

    // Subsequent valid commit_block on the exact same Coordinator must still succeed.
    assert_eq!(
        coord
            .commit_block(
                &[WriteOp::Put {
                    key: b"after".to_vec(),
                    value: b"healthy".to_vec(),
                }],
                false,
            )
            .unwrap(),
        2
    );
    assert_eq!(
        coord.get_multi_at(2, &[b"after".to_vec()]).unwrap(),
        vec![Some(b"healthy".to_vec())]
    );
}

#[test]
fn short_idle_read_timeout_does_not_cut_off_slow_response_reader() {
    use std::io::Read as _;

    let root = TempDir::new("slow-response-reader");
    let mut cfg = db_cfg();
    cfg.max_item_bytes = 4 * 1024 * 1024;
    let shard_dir = root.path().join("shard-0");
    init_shard(
        &shard_dir,
        ShardMeta {
            cluster_id: CLUSTER_ID,
            shard_id: 0,
            num_shards: 1,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 0,
            last_writer_id: None,
        },
        cfg.clone(),
    )
    .unwrap();

    // Start with a short 250ms idle_read_timeout; write_timeout must stay independent (60s)
    // so draining a 9 MiB response slowly does not get cut off by SO_SNDTIMEO.
    let srv = ShardServer::start_with_limits(
        &shard_dir,
        "127.0.0.1:0".parse().unwrap(),
        cfg,
        16,
        32,
        Duration::from_millis(250),
    )
    .unwrap();
    let addr = srv.local_addr();
    let servers = vec![srv];
    let mut coord = Coordinator::connect_and_recover(cluster_cfg(&servers, 0, PART)).unwrap();

    let big_val = vec![0x5Au8; 3 * 1024 * 1024];
    assert_eq!(
        coord
            .commit_block(
                &[WriteOp::Put {
                    key: b"big".to_vec(),
                    value: big_val.clone(),
                }],
                false,
            )
            .unwrap(),
        1
    );
    drop(coord);

    // Request 3 copies (9 MiB response) and drain slowly (256 KiB every 60 ms -> ~2.1s total,
    // >8x the 250ms idle_read_timeout).
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write_request(
        &mut stream,
        &Request::GetAt {
            lsn: 1,
            keys: vec![b"big".to_vec(); 3],
        },
    )
    .unwrap();

    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).unwrap();
    let body_len = u32::from_le_bytes(hdr) as usize;
    assert!(body_len > 9 * 1024 * 1024);

    let mut body = vec![0u8; body_len];
    let mut offset = 0usize;
    while offset < body_len {
        let step = (256 * 1024).min(body_len - offset);
        stream.read_exact(&mut body[offset..offset + step]).unwrap();
        offset += step;
        if offset < body_len {
            thread::sleep(Duration::from_millis(60));
        }
    }

    let mut full_frame = Vec::with_capacity(4 + body_len);
    full_frame.extend_from_slice(&hdr);
    full_frame.extend_from_slice(&body);
    let resp = read_response(&mut full_frame.as_slice()).unwrap();
    match resp {
        Response::GetAtOk { values } => {
            assert_eq!(values.len(), 3);
            assert!(
                values
                    .iter()
                    .all(|v| v.as_deref() == Some(big_val.as_slice()))
            );
        }
        other => panic!("expected GetAtOk, got {other:?}"),
    }
}

fn find_key_for_shard(target_sid: u32, num_shards: u32, part: PartitionConfig) -> Vec<u8> {
    for i in 0u64..100_000 {
        let k = format!("k-{i}").into_bytes();
        if part.shard_for(&k, num_shards) == target_sid {
            return k;
        }
    }
    panic!("failed to find key for shard {target_sid}");
}

#[test]
fn coordinator_prevalidates_empty_keys_and_min_max_item_bytes_without_partial_commit() {
    let dir = TempDir::new("prevalidate-item-size");
    let mut cfg0 = db_cfg();
    cfg0.max_item_bytes = 64 * 1024;
    let mut cfg1 = db_cfg();
    cfg1.max_item_bytes = 1024; // Tighter limit on shard 1.

    let d0 = dir.path().join("s0");
    let d1 = dir.path().join("s1");
    init_shard(
        &d0,
        ShardMeta {
            cluster_id: CLUSTER_ID,
            shard_id: 0,
            num_shards: 2,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 0,
            last_writer_id: None,
        },
        cfg0.clone(),
    )
    .unwrap();
    init_shard(
        &d1,
        ShardMeta {
            cluster_id: CLUSTER_ID,
            shard_id: 1,
            num_shards: 2,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 0,
            last_writer_id: None,
        },
        cfg1.clone(),
    )
    .unwrap();

    let s0 = ShardServer::start(&d0, "127.0.0.1:0".parse().unwrap(), cfg0, 16).unwrap();
    let s1 = ShardServer::start(&d1, "127.0.0.1:0".parse().unwrap(), cfg1, 16).unwrap();
    let srvs = [s0, s1];

    let mut coord = Coordinator::connect_and_recover(cluster_cfg(&srvs, 0, PART)).unwrap();
    assert_eq!(coord.max_item_bytes(), 1024);

    let key_s0 = find_key_for_shard(0, 2, PART);
    let key_s1 = find_key_for_shard(1, 2, PART);

    // 1. Oversized item for shard 1 (> min 1024 B) is refused before tainting or dispatching
    //    to shard 0.
    let bad_oversized = [
        WriteOp::Put {
            key: key_s0.clone(),
            value: b"valid-s0".to_vec(),
        },
        WriteOp::Put {
            key: key_s1.clone(),
            value: vec![0xBBu8; 2000],
        },
    ];
    assert_eq!(
        coord.validate_block(&bad_oversized).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        coord
            .commit_block(&bad_oversized, false)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );

    // 2. Empty key (Put and Remove) is also refused locally without tainting.
    let bad_empty_put = [
        WriteOp::Put {
            key: key_s0.clone(),
            value: b"valid-s0".to_vec(),
        },
        WriteOp::Put {
            key: Vec::new(),
            value: b"v".to_vec(),
        },
    ];
    assert_eq!(
        coord
            .commit_block(&bad_empty_put, false)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    let bad_empty_remove = [WriteOp::Remove { key: Vec::new() }];
    assert_eq!(
        coord
            .commit_block(&bad_empty_remove, false)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );

    // Coordinator stayed healthy and neither shard advanced past LSN 0.
    assert_eq!(coord.confirmed_lsn(), 0);
    let good = [
        WriteOp::Put {
            key: key_s0.clone(),
            value: b"ok-s0".to_vec(),
        },
        WriteOp::Put {
            key: key_s1.clone(),
            value: b"ok-s1".to_vec(),
        },
    ];
    coord.validate_block(&good).unwrap();
    assert_eq!(coord.commit_block(&good, false).unwrap(), 1);
    assert_eq!(
        coord.get_multi_at(1, &[key_s0, key_s1]).unwrap(),
        vec![Some(b"ok-s0".to_vec()), Some(b"ok-s1".to_vec())]
    );
}

#[test]
fn poisoned_read_connection_prevents_partial_commit_on_healthy_peer() {
    // Shard 0 is a mock that stalls on GetAt (timing out and poisoning conn[0]);
    // Shard 1 is a real healthy ShardServer. After GetAt times out, commit_block MUST fail
    // fast with BrokenPipe without committing to shard 1.
    let dir = TempDir::new("poisoned-read-no-partial-commit");
    let d1 = dir.path().join("s1");
    init_shard(
        &d1,
        ShardMeta {
            cluster_id: CLUSTER_ID,
            shard_id: 1,
            num_shards: 2,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 0,
            last_writer_id: None,
        },
        db_cfg(),
    )
    .unwrap();
    let real_s1 = ShardServer::start(&d1, "127.0.0.1:0".parse().unwrap(), db_cfg(), 16).unwrap();

    let listener0 = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr0 = listener0.local_addr().unwrap();
    let stop0 = Arc::new(AtomicBool::new(false));
    let stop0_c = Arc::clone(&stop0);
    let mock0 = thread::spawn(move || {
        let (stream, _) = listener0.accept().unwrap();
        let mut r = BufReader::new(stream.try_clone().unwrap());
        let mut w = BufWriter::new(stream);
        let meta = ShardMeta {
            cluster_id: CLUSTER_ID,
            shard_id: 0,
            num_shards: 2,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 0,
            last_writer_id: None,
        };
        let mut epoch = 0u64;
        while let Ok(Some(req)) = read_request(&mut r) {
            let resp = match req {
                Request::Probe => Response::ProbeOk(ShardStatus {
                    meta: ShardMeta {
                        coordinator_epoch: epoch,
                        ..meta
                    },
                    current_lsn: 0,
                    oldest_recoverable_lsn: 0,
                    max_snapshot_end_lsn: 0,
                    max_item_bytes: ramdb::DEFAULT_MAX_ITEM_BYTES as u32,
                }),
                Request::Hello {
                    coordinator_epoch, ..
                } => {
                    epoch = coordinator_epoch;
                    Response::HelloOk(ShardStatus {
                        meta: ShardMeta {
                            coordinator_epoch: epoch,
                            ..meta
                        },
                        current_lsn: 0,
                        oldest_recoverable_lsn: 0,
                        max_snapshot_end_lsn: 0,
                        max_item_bytes: ramdb::DEFAULT_MAX_ITEM_BYTES as u32,
                    })
                }
                Request::GetAt { .. } => {
                    let deadline = std::time::Instant::now() + Duration::from_secs(2);
                    while std::time::Instant::now() < deadline && !stop0_c.load(Ordering::Relaxed) {
                        thread::sleep(Duration::from_millis(20));
                    }
                    Response::GetAtOk { values: vec![None] }
                }
                _ => Response::Err {
                    code: ErrorCode::Invalid,
                    message: "unexpected".into(),
                },
            };
            if write_response(&mut w, &resp).is_err() || stop0_c.load(Ordering::Relaxed) {
                break;
            }
        }
    });

    let cfg = ClusterConfig {
        cluster_id: CLUSTER_ID,
        topology_gen: 0,
        partition: PART,
        endpoints: vec![addr0, real_s1.local_addr()],
        connect_timeout: Duration::from_secs(2),
        io_timeout: Duration::from_secs(1),
    };
    let mut coord = Coordinator::connect_and_recover(cfg).unwrap();

    let key_s0 = find_key_for_shard(0, 2, PART);
    let key_s1 = find_key_for_shard(1, 2, PART);

    // Trigger read timeout on shard 0, poisoning conn[0].
    let err = coord
        .get_multi_at(0, std::slice::from_ref(&key_s0))
        .unwrap_err();
    assert!(err.kind() == io::ErrorKind::WouldBlock || err.kind() == io::ErrorKind::TimedOut);

    // Subsequent commit_block must refuse locally before touching healthy shard 1.
    let err2 = coord
        .commit_block(
            &[
                WriteOp::Put {
                    key: key_s0,
                    value: b"a".to_vec(),
                },
                WriteOp::Put {
                    key: key_s1,
                    value: b"b".to_vec(),
                },
            ],
            false,
        )
        .unwrap_err();
    assert_eq!(err2.kind(), io::ErrorKind::BrokenPipe);

    // Verify shard 1 stayed at LSN 0 (no partial commit).
    let mut probe_stream = TcpStream::connect(real_s1.local_addr()).unwrap();
    write_request(&mut probe_stream, &Request::Probe).unwrap();
    match read_response(&mut probe_stream).unwrap() {
        Response::ProbeOk(st) => assert_eq!(st.current_lsn, 0),
        other => panic!("expected ProbeOk, got {other:?}"),
    }

    stop0.store(true, Ordering::Relaxed);
    drop(coord);
    mock0.join().unwrap();
}

#[test]
fn wire_protocol_mismatch_rejected_without_mutating_shard_meta_and_by_read_pool() {
    use ramdb_shard::proto::WIRE_PROTOCOL_VERSION;

    // 1. Live ShardServer rejects a Hello carrying an unknown wire protocol version before
    //    persisting a new coordinator_epoch.
    let dir = TempDir::new("wire-version-live");
    let d0 = dir.path().join("s0");
    init_shard(
        &d0,
        ShardMeta {
            cluster_id: CLUSTER_ID,
            shard_id: 0,
            num_shards: 1,
            topology_gen: 0,
            partition: PART,
            coordinator_epoch: 0,
            last_writer_id: None,
        },
        db_cfg(),
    )
    .unwrap();
    let srv = ShardServer::start(&d0, "127.0.0.1:0".parse().unwrap(), db_cfg(), 16).unwrap();

    let hello = Request::Hello {
        cluster_id: CLUSTER_ID,
        shard_id: 0,
        num_shards: 1,
        topology_gen: 0,
        partition: PART,
        coordinator_epoch: 42,
        coordinator_id: 9,
    };
    let mut wire = Vec::new();
    write_request(&mut wire, &hello).unwrap();
    wire[5] = WIRE_PROTOCOL_VERSION.wrapping_add(1);

    {
        let mut s = TcpStream::connect(srv.local_addr()).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        s.write_all(&wire).unwrap();
        s.flush().unwrap();
        // Server closes the connection on decode InvalidData (or returns Err) without mutating epoch.
        let _ = read_response(&mut s);
    }

    // Probe confirms coordinator_epoch stayed 0 on disk and in memory.
    let mut probe = TcpStream::connect(srv.local_addr()).unwrap();
    write_request(&mut probe, &Request::Probe).unwrap();
    match read_response(&mut probe).unwrap() {
        Response::ProbeOk(st) => assert_eq!(st.meta.coordinator_epoch, 0),
        other => panic!("expected ProbeOk, got {other:?}"),
    }
    assert_eq!(ShardMeta::load(&d0).unwrap().coordinator_epoch, 0);

    // 2. ShardReadPool rejects a server replying to Probe with a mismatched wire version byte.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let bad_addr = listener.local_addr().unwrap();
    let mock = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = read_request(&mut stream);
        let st = ShardStatus {
            meta: ShardMeta {
                cluster_id: CLUSTER_ID,
                shard_id: 0,
                num_shards: 1,
                topology_gen: 0,
                partition: PART,
                coordinator_epoch: 1,
                last_writer_id: None,
            },
            current_lsn: 0,
            oldest_recoverable_lsn: 0,
            max_snapshot_end_lsn: 0,
            max_item_bytes: ramdb::DEFAULT_MAX_ITEM_BYTES as u32,
        };
        let mut resp = Vec::new();
        write_response(&mut resp, &Response::ProbeOk(st)).unwrap();
        resp[5] = WIRE_PROTOCOL_VERSION.wrapping_add(1);
        let _ = stream.write_all(&resp);
        let _ = stream.flush();
    });
    let pool_cfg = ClusterConfig {
        cluster_id: CLUSTER_ID,
        topology_gen: 0,
        partition: PART,
        endpoints: vec![bad_addr],
        connect_timeout: Duration::from_secs(2),
        io_timeout: Duration::from_secs(2),
    };
    let pool = ShardReadPool::new(pool_cfg, 2).unwrap();
    let err = pool.get_multi_at(0, &[b"k".as_slice()]).unwrap_err();
    match err {
        ReadAtError::Io(e) => {
            assert_eq!(e.kind(), io::ErrorKind::InvalidData);
            assert!(
                e.to_string()
                    .contains("unsupported shard wire protocol version"),
                "unexpected error: {e}"
            );
        }
        other => panic!("expected ReadAtError::Io, got {other:?}"),
    }
    mock.join().unwrap();
}
