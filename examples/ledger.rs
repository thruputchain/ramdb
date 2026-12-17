//! Multi-account ledger demonstrating parallel `Epoch`/`Writer` block commits,
//! non-blocking multi-key `ReadView` audits, online snapshots, and historical `open_at_lsn`.
//!
//! Run with: `cargo run --example ledger`

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};

use ramdb::{Config, Database, SnapshotHandle};

const ACCOUNTS: usize = 1000;
const INITIAL_BALANCE: u64 = 10_000;
const TOTAL_SUPPLY: u64 = (ACCOUNTS as u64) * INITIAL_BALANCE;
const WORKERS: usize = 4;
const BLOCKS: u64 = 40;
const HISTORICAL_LSN: u64 = 20;

fn account_key(id: usize) -> [u8; 8] {
    (id as u64).to_le_bytes()
}

fn encode_balance(v: u64) -> [u8; 8] {
    v.to_le_bytes()
}

fn decode_balance(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("8-byte balance"))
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

/// Ensures concurrent auditor threads are always signaled and joined, even on early `?`.
struct AuditorGuard {
    stop: Arc<AtomicBool>,
    handles: Vec<JoinHandle<()>>,
}

impl AuditorGuard {
    fn stop_and_join(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for h in self.handles.drain(..) {
            h.join().unwrap();
        }
    }
}

impl Drop for AuditorGuard {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

fn main() -> ramdb::Result<()> {
    let dir = TempDir::new("ledger");
    let cfg = Config {
        initial_buckets: 2048,
        lock_shards: 64,
        write_heads: 8,
        // Pin retention at HISTORICAL_LSN so later snapshots (e.g. LSN 30) cannot delete
        // the WAL/snapshot chain needed by `Database::open_at_lsn(..., 20)` below.
        min_retained_lsn: Some(HISTORICAL_LSN),
        ..Config::default()
    };

    let mut db = Database::open(&dir.0, cfg.clone())?;

    // Block 1 (genesis): initialize all accounts.
    let mut balances = vec![INITIAL_BALANCE; ACCOUNTS];
    {
        let epoch = db.begin_epoch();
        for (id, &bal) in balances.iter().enumerate() {
            epoch.put(&account_key(id), &encode_balance(bal))?;
        }
        let lsn = epoch.sync()?;
        assert_eq!(lsn, 1);
    }

    // Spawn concurrent auditors that pin ReadViews and verify total supply conservation
    // across every single committed block without blocking writers or sync().
    let stop = Arc::new(AtomicBool::new(false));
    let audits = Arc::new(AtomicU64::new(0));
    let mut reader_handles = Vec::new();
    for _ in 0..2 {
        let reader = db.reader();
        let stop = Arc::clone(&stop);
        let audits = Arc::clone(&audits);
        reader_handles.push(thread::spawn(move || {
            let mut buf = Vec::with_capacity(8);
            while !stop.load(Ordering::Relaxed) {
                let view = reader.snapshot();
                let mut sum = 0u64;
                for id in 0..ACCOUNTS {
                    assert!(view.get_into(&account_key(id), &mut buf));
                    sum += decode_balance(&buf);
                }
                assert_eq!(
                    sum,
                    TOTAL_SUPPLY,
                    "torn read detected at LSN {}",
                    view.lsn()
                );
                audits.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    let auditors = AuditorGuard {
        stop,
        handles: reader_handles,
    };

    // Apply blocks in parallel across disjoint account partitions.
    let mut inflight_snap: Option<SnapshotHandle> = None;
    let mut block20_balances = Vec::new();
    let per_worker = ACCOUNTS / WORKERS;

    for block in 2..=BLOCKS {
        // Compute deterministic transfers per worker partition.
        let mut updates: Vec<Vec<(usize, u64)>> = vec![Vec::new(); WORKERS];
        for (w, worker_updates) in updates.iter_mut().enumerate() {
            let base = w * per_worker;
            for pair in 0..(per_worker / 2) {
                let from = base + ((pair * 2 + block as usize) % per_worker);
                let to = base + ((pair * 2 + 1 + block as usize) % per_worker);
                if from == to || balances[from] == 0 {
                    continue;
                }
                let amt = ((block + pair as u64) % 7 + 1).min(balances[from]);
                balances[from] -= amt;
                balances[to] += amt;
                worker_updates.push((from, balances[from]));
                worker_updates.push((to, balances[to]));
            }
        }

        // Wait for any previous async snapshot BEFORE opening the next Epoch so a
        // recoverable snapshot error can never drop a dirty Epoch and poison `Database`.
        let want_snapshot = block % 15 == 0;
        if want_snapshot && let Some(prev) = inflight_snap.take() {
            prev.wait()?;
        }

        let epoch = db.begin_epoch();
        let mut worker_errs: Vec<Option<ramdb::Error>> = (0..WORKERS).map(|_| None).collect();
        thread::scope(|s| {
            for (worker_updates, err_slot) in updates.iter().zip(worker_errs.iter_mut()) {
                let mut writer = epoch.writer();
                s.spawn(move || {
                    for &(id, bal) in worker_updates {
                        if let Err(e) = writer.put(&account_key(id), &encode_balance(bal)) {
                            *err_slot = Some(e);
                            return;
                        }
                    }
                });
            }
        });
        if let Some(err) = worker_errs.into_iter().flatten().next() {
            // Dropping a dirty Epoch poisons `db` (fail-stop) so partial updates never commit.
            drop(epoch);
            return Err(err);
        }

        // Take an online snapshot every 15 blocks while writes continue on subsequent blocks.
        let lsn = if want_snapshot {
            let (lsn, handle) = epoch.sync_and_snapshot()?;
            inflight_snap = Some(handle);
            lsn
        } else {
            epoch.sync()?
        };
        assert_eq!(lsn, block);

        if block == HISTORICAL_LSN {
            block20_balances = balances.clone();
        }
    }

    if let Some(prev) = inflight_snap.take() {
        let stats = prev.wait()?;
        println!(
            "snapshot @ LSN {}: {} accounts, {} bytes",
            stats.end_lsn, stats.items, stats.bytes_written
        );
    }

    auditors.stop_and_join();

    let db_stats = db.stats();
    println!(
        "committed {} blocks; concurrent ReadView audits: {} (all balanced at {}); retained old versions: {}",
        db_stats.current_lsn,
        audits.load(Ordering::Relaxed),
        TOTAL_SUPPLY,
        db_stats.retained_old_versions,
    );
    drop(db);

    // Historical point-in-time read at block 20 (read-only, does not mutate files).
    let ro = Database::open_at_lsn(&dir.0, HISTORICAL_LSN, cfg.clone())?;
    assert_eq!(ro.loaded_lsn(), HISTORICAL_LSN);
    for (id, &expected) in block20_balances.iter().enumerate() {
        let got = decode_balance(&ro.get(&account_key(id)).unwrap());
        assert_eq!(got, expected);
    }
    println!(
        "open_at_lsn({HISTORICAL_LSN}) verified exact historical state for all {ACCOUNTS} accounts"
    );

    // Full reopen at latest LSN.
    let reopened = Database::open(&dir.0, cfg)?;
    assert_eq!(reopened.stats().current_lsn, BLOCKS);
    for (id, &expected) in balances.iter().enumerate() {
        let got = decode_balance(&reopened.get(&account_key(id)).unwrap());
        assert_eq!(got, expected);
    }
    println!("reopen verified exact latest state at LSN {BLOCKS}");

    Ok(())
}
