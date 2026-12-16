//! Interactive group-commit layer built on top of `ramdb`'s epoch API.
//!
//! `ramdb` exposes a single-coordinator `Epoch` + `sync()` lifecycle. Applications that
//! receive concurrent individual client writes can batch them automatically with a thin
//! group-commit loop: one coordinator thread owns `&mut Database`, drains all queued
//! requests into a single `Epoch`, calls `sync()` once, and notifies all waiting clients.
//!
//! Run with: `cargo run --example group_commit`

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use ramdb::{Config, Database, Reader};

enum WriteOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Remove { key: Vec<u8> },
}

struct Ack {
    result: Mutex<Option<Result<u64, String>>>,
    cv: Condvar,
}

impl Ack {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            result: Mutex::new(None),
            cv: Condvar::new(),
        })
    }

    fn complete(&self, res: Result<u64, String>) {
        let mut g = self.result.lock().unwrap();
        *g = Some(res);
        self.cv.notify_one();
    }

    fn wait(&self) -> Result<u64, String> {
        let mut g = self.result.lock().unwrap();
        while g.is_none() {
            g = self.cv.wait(g).unwrap();
        }
        g.take().unwrap()
    }
}

struct Request {
    op: WriteOp,
    ack: Arc<Ack>,
}

/// Thread-safe handle for concurrent interactive clients.
#[derive(Clone)]
struct GroupCommitClient {
    tx: mpsc::Sender<Request>,
    reader: Reader,
}

impl GroupCommitClient {
    fn put(&self, key: Vec<u8>, value: Vec<u8>) -> Result<u64, String> {
        let ack = Ack::new();
        self.tx
            .send(Request {
                op: WriteOp::Put { key, value },
                ack: Arc::clone(&ack),
            })
            .map_err(|_| "group commit server stopped".to_string())?;
        ack.wait()
    }

    fn remove(&self, key: Vec<u8>) -> Result<u64, String> {
        let ack = Ack::new();
        self.tx
            .send(Request {
                op: WriteOp::Remove { key },
                ack: Arc::clone(&ack),
            })
            .map_err(|_| "group commit server stopped".to_string())?;
        ack.wait()
    }

    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.reader.get(key)
    }
}

struct GroupCommitServer {
    tx: Option<mpsc::Sender<Request>>,
    reader: Reader,
    batches_committed: Arc<AtomicU64>,
    worker: Option<JoinHandle<()>>,
}

impl GroupCommitServer {
    fn start(mut db: Database) -> Self {
        let reader = db.reader();
        let (tx, rx) = mpsc::channel::<Request>();
        let batches_committed = Arc::new(AtomicU64::new(0));
        let batches_bg = Arc::clone(&batches_committed);

        let worker = thread::spawn(move || {
            let mut batch: Vec<Request> = Vec::with_capacity(64);
            while let Ok(first) = rx.recv() {
                batch.clear();
                batch.push(first);
                // Drain every request that arrived while the previous sync() was running.
                while let Ok(req) = rx.try_recv() {
                    batch.push(req);
                }

                let epoch = db.begin_epoch();
                let mut ok_acks: Vec<Arc<Ack>> = Vec::with_capacity(batch.len());
                for req in batch.drain(..) {
                    let res = match req.op {
                        WriteOp::Put { ref key, ref value } => epoch.put(key, value),
                        WriteOp::Remove { ref key } => epoch.remove(key),
                    };
                    match res {
                        Ok(()) => ok_acks.push(req.ack),
                        Err(e) => req.ack.complete(Err(e.to_string())),
                    }
                }

                if ok_acks.is_empty() {
                    continue;
                }

                match epoch.sync() {
                    Ok(lsn) => {
                        batches_bg.fetch_add(1, Ordering::Relaxed);
                        for ack in ok_acks {
                            ack.complete(Ok(lsn));
                        }
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        for ack in ok_acks {
                            ack.complete(Err(msg.clone()));
                        }
                    }
                }
            }
        });

        Self {
            tx: Some(tx),
            reader,
            batches_committed,
            worker: Some(worker),
        }
    }

    fn client(&self) -> GroupCommitClient {
        GroupCommitClient {
            tx: self.tx.as_ref().unwrap().clone(),
            reader: self.reader.clone(),
        }
    }

    /// Stop the coordinator thread and return the total number of committed batches.
    ///
    /// All [`GroupCommitClient`] handles must be dropped before calling `shutdown()` so the
    /// request channel closes cleanly.
    fn shutdown(mut self) -> u64 {
        drop(self.tx.take());
        if let Some(h) = self.worker.take() {
            h.join().unwrap();
        }
        self.batches_committed.load(Ordering::Relaxed)
    }
}

struct TempDir(PathBuf);
impl TempDir {
    fn new(name: &str) -> Self {
        let p = std::env::temp_dir().join(format!("ramdb-ex-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn main() -> ramdb::Result<()> {
    let dir = TempDir::new("group-commit");
    let cfg = Config {
        initial_buckets: 1024,
        lock_shards: 64,
        write_heads: 4,
        ..Config::default()
    };

    let db = Database::open(&dir.0, cfg.clone())?;
    let server = GroupCommitServer::start(db);

    const CLIENTS: usize = 8;
    const OPS_PER_CLIENT: usize = 25;

    let t0 = Instant::now();
    thread::scope(|s| {
        for cid in 0..CLIENTS {
            let client = server.client();
            s.spawn(move || {
                for i in 0..OPS_PER_CLIENT {
                    let key = format!("c{cid}:k{i}").into_bytes();
                    let val = format!("val-{cid}-{i}").into_bytes();
                    let lsn = client.put(key.clone(), val.clone()).unwrap();
                    assert!(lsn > 0);
                    assert_eq!(client.get(&key).as_deref(), Some(val.as_slice()));
                }
                // Remove each client's last key to exercise mixed put/remove batches.
                let last_key = format!("c{cid}:k{}", OPS_PER_CLIENT - 1).into_bytes();
                client.remove(last_key.clone()).unwrap();
                assert_eq!(client.get(&last_key), None);
            });
        }
    });
    let elapsed = t0.elapsed();

    let total_ops = CLIENTS * (OPS_PER_CLIENT + 1);
    let batches = server.shutdown();
    println!(
        "{total_ops} durable client ops across {CLIENTS} threads committed in {batches} group fsyncs ({:.1} ops/fsync) in {:.1} ms",
        total_ops as f64 / batches.max(1) as f64,
        elapsed.as_secs_f64() * 1e3,
    );

    // Reopen and verify exact durable state.
    let reopened = Database::open(&dir.0, cfg)?;
    for cid in 0..CLIENTS {
        for i in 0..(OPS_PER_CLIENT - 1) {
            let key = format!("c{cid}:k{i}").into_bytes();
            let val = format!("val-{cid}-{i}").into_bytes();
            assert_eq!(reopened.get(&key).as_deref(), Some(val.as_slice()));
        }
        let last_key = format!("c{cid}:k{}", OPS_PER_CLIENT - 1).into_bytes();
        assert_eq!(reopened.get(&last_key), None);
    }
    assert_eq!(reopened.stats().items, CLIENTS * (OPS_PER_CLIENT - 1));
    println!(
        "reopen verified {} live keys cleanly",
        reopened.stats().items
    );

    Ok(())
}
