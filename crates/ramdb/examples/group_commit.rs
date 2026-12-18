//! Interactive group-commit layer built on top of `ramdb`'s epoch API.
//!
//! `ramdb` exposes a single-coordinator `Epoch` + `sync()` lifecycle. Applications that
//! receive concurrent individual client writes can batch them automatically with a thin
//! group-commit loop: one coordinator thread owns `&mut Database`, drains queued requests up
//! to `MAX_BATCH` into a single `Epoch`, calls `sync()` once, and notifies all waiting clients.
//!
//! Run with: `cargo run --example group_commit`

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use ramdb::{Config, Database, Error, Reader};

const CHANNEL_CAPACITY: usize = 256;
const MAX_BATCH: usize = 64;

enum WriteOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Remove { key: Vec<u8> },
}

/// Oneshot ack channel: if the coordinator panics or fail-stops, dropping the sender
/// automatically unblocks the waiting client instead of deadlocking.
type AckTx = SyncSender<Result<u64, String>>;

struct Request {
    op: WriteOp,
    ack: AckTx,
}

enum Command {
    Write(Request),
    Shutdown,
}

/// Thread-safe handle for concurrent interactive clients.
#[derive(Clone)]
struct GroupCommitClient {
    tx: SyncSender<Command>,
    reader: Reader,
}

impl GroupCommitClient {
    fn submit(&self, op: WriteOp) -> Result<u64, String> {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.tx
            .send(Command::Write(Request { op, ack: ack_tx }))
            .map_err(|_| "group commit server stopped".to_string())?;
        ack_rx
            .recv()
            .unwrap_or_else(|_| Err("group commit coordinator terminated".to_string()))
    }

    fn put(&self, key: Vec<u8>, value: Vec<u8>) -> Result<u64, String> {
        self.submit(WriteOp::Put { key, value })
    }

    fn remove(&self, key: Vec<u8>) -> Result<u64, String> {
        self.submit(WriteOp::Remove { key })
    }

    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.reader.get(key)
    }
}

struct GroupCommitServer {
    tx: Option<SyncSender<Command>>,
    reader: Reader,
    batches_committed: Arc<AtomicU64>,
    worker: Option<JoinHandle<Result<(), String>>>,
}

impl GroupCommitServer {
    fn start(mut db: Database) -> Self {
        let reader = db.reader();
        let (tx, rx) = mpsc::sync_channel::<Command>(CHANNEL_CAPACITY);
        let batches_committed = Arc::new(AtomicU64::new(0));
        let batches_bg = Arc::clone(&batches_committed);

        let worker = thread::spawn(move || -> Result<(), String> {
            let mut batch: Vec<Request> = Vec::with_capacity(MAX_BATCH);
            while let Ok(first) = rx.recv() {
                batch.clear();
                let mut stop_after_batch = false;
                match first {
                    Command::Write(req) => batch.push(req),
                    Command::Shutdown => break,
                }
                // Drain queued requests up to MAX_BATCH so latency and batch size stay bounded.
                while batch.len() < MAX_BATCH {
                    match rx.try_recv() {
                        Ok(Command::Write(req)) => batch.push(req),
                        Ok(Command::Shutdown) => {
                            stop_after_batch = true;
                            break;
                        }
                        Err(_) => break,
                    }
                }

                let epoch = db.begin_epoch();
                let mut ok_acks: Vec<AckTx> = Vec::with_capacity(batch.len());
                let mut fatal_err: Option<String> = None;

                let mut pending = batch.drain(..);
                for req in pending.by_ref() {
                    let res = match req.op {
                        WriteOp::Put { ref key, ref value } => epoch.put(key, value),
                        WriteOp::Remove { ref key } => epoch.remove(key),
                    };
                    match res {
                        Ok(()) => ok_acks.push(req.ack),
                        // Validation errors (empty key, TooBig) fail only this request without
                        // dirtying or poisoning the Epoch.
                        Err(e @ (Error::InvalidArgument(_) | Error::TooBig { .. })) => {
                            let _ = req.ack.send(Err(e.to_string()));
                        }
                        // Storage or poison errors fail-stop the coordinator: drop `Database`
                        // and require reopen after inspecting storage health and `current_lsn`.
                        Err(e) => {
                            let msg = e.to_string();
                            let _ = req.ack.send(Err(msg.clone()));
                            fatal_err = Some(msg);
                            break;
                        }
                    }
                }

                if let Some(msg) = fatal_err {
                    for ack in ok_acks {
                        let _ = ack.send(Err(msg.clone()));
                    }
                    for req in pending {
                        let _ = req.ack.send(Err(msg.clone()));
                    }
                    drop(epoch);
                    return Err(msg);
                }
                drop(pending);

                // Safe to drop `epoch` without syncing ONLY because zero mutations succeeded
                // (`ok_acks.is_empty()` -> untouched Epoch does not poison `Database`).
                if ok_acks.is_empty() {
                    drop(epoch);
                    if stop_after_batch {
                        break;
                    }
                    continue;
                }

                match epoch.sync() {
                    Ok(lsn) => {
                        batches_bg.fetch_add(1, Ordering::Relaxed);
                        for ack in ok_acks {
                            let _ = ack.send(Ok(lsn));
                        }
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        for ack in ok_acks {
                            let _ = ack.send(Err(msg.clone()));
                        }
                        // WAL sync failure permanently poisons the writer; fail-stop immediately.
                        return Err(msg);
                    }
                }

                if stop_after_batch {
                    break;
                }
            }
            Ok(())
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

    fn stop_inner(&mut self) -> Result<(), String> {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Command::Shutdown);
        }
        if let Some(h) = self.worker.take() {
            return h
                .join()
                .map_err(|_| "group commit coordinator panicked".to_string())?;
        }
        Ok(())
    }

    /// Stop the coordinator thread, join it (releasing `Database` and `LOCK`), and return the
    /// total number of committed batches (or any fatal storage error).
    fn shutdown(mut self) -> Result<u64, String> {
        self.stop_inner()?;
        Ok(self.batches_committed.load(Ordering::Relaxed))
    }
}

impl Drop for GroupCommitServer {
    fn drop(&mut self) {
        let _ = self.stop_inner();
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
    let batches = server.shutdown().expect("group commit coordinator failed");
    println!(
        "{total_ops} durable client ops across {CLIENTS} threads committed in {batches} group syncs ({:.1} ops/sync) in {:.1} ms",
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
