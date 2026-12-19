//! Sharded multi-instance `ramdb` example (zero-2PC block commit + height alignment).
//!
//! Runs N independent `ramdb` instances (one directory per shard) with tuned per-shard
//! `lock_shards`, `write_heads`, and `recovery_threads`, demonstrating:
//! - Explicit shard initialization separate from recovery open (wiped shards fail loudly)
//! - Deterministic `u64` key routing across shards
//! - Pre-validated parallel per-shard epoch commits (1 local durable sync per shard, no 2PC)
//! - Cluster-wide `min_retained_lsn` floor so independent shard snapshots never delete
//!   history needed to roll back an incomplete in-flight block
//! - Coordinated block-height reads via per-shard `ReadView`s (blocked if tainted)
//! - Parallel crash recovery aligning ahead shards to `min(shard_lsns)` via `open_truncate`
//!
//! Each block here is a pure function of its height. A real application must durably
//! log each block before committing it. After alignment, replay all blocks after the
//! last common commit before serving reads.
//!
//! Run with: `cargo run --example sharded`

mod support;

use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Instant;
use support::TempDir;

use ramdb::recovery::list_db_files;
use ramdb::{Config, Database, Error, ReadView};

const NUM_SHARDS: usize = 8;
const TOTAL_KEYS: u64 = 16_000;
const BLOCKS: u64 = 10;

fn shard_for(key: u64) -> usize {
    // Simple 64-bit mix with u64 modulo for cross-architecture shard routing.
    let mut x = key.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x ^= x >> 33;
    (x % NUM_SHARDS as u64) as usize
}

fn shard_cfg(min_retained_lsn: Option<u64>) -> Config {
    // Keep per-shard thread/table footprint lean when running many instances in one process.
    Config {
        initial_buckets: 4096,
        lock_shards: 64,
        write_heads: 2,
        recovery_threads: 1,
        min_retained_lsn,
        ..Config::default()
    }
}

fn shard_dir_path(root: &Path, idx: usize) -> PathBuf {
    root.join(format!("shard-{idx:02}"))
}

struct ShardedStore {
    shards: Vec<Database>,
    tainted: bool,
}

impl ShardedStore {
    /// Explicitly initialize a fresh `NUM_SHARDS` cluster at LSN 0.
    ///
    /// Keeping initialization separate from [`ShardedStore::open_and_replay`] prevents a wiped or missing
    /// shard directory from auto-bootstrapping at LSN 0 and rolling back healthy shards at LSN 1.
    /// Refuses to run if any shard directory already exists.
    fn init(root: &Path) -> ramdb::Result<()> {
        for idx in 0..NUM_SHARDS {
            let shard_dir = shard_dir_path(root, idx);
            match fs::symlink_metadata(&shard_dir) {
                Ok(_) => {
                    return Err(Error::invalid(format!(
                        "shard directory {} already exists; refusing to reinitialize",
                        shard_dir.display()
                    )));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(Error::Io(e)),
            }
        }
        for idx in 0..NUM_SHARDS {
            let shard_dir = shard_dir_path(root, idx);
            let db = Database::open(&shard_dir, shard_cfg(Some(0)))?;
            drop(db);
        }
        Ok(())
    }

    /// Open and recover an initialized cluster in parallel, aligning any shard left 1 block ahead
    /// after a partial crash to `common_lsn = min(shard_lsns)` via parallel `open_truncate`.
    /// Replay the application log through `logged_through` before returning the store.
    fn open_and_replay(root: &Path, logged_through: u64) -> ramdb::Result<Self> {
        let mut results: Vec<Option<ramdb::Result<Database>>> =
            (0..NUM_SHARDS).map(|_| None).collect();

        thread::scope(|s| {
            for (idx, slot) in results.iter_mut().enumerate() {
                s.spawn(move || {
                    let shard_dir = shard_dir_path(root, idx);
                    let res = (|| {
                        if !shard_dir.is_dir() {
                            return Err(Error::Io(std::io::Error::new(
                                std::io::ErrorKind::NotFound,
                                format!("missing shard directory {}", shard_dir.display()),
                            )));
                        }
                        let (snaps, wals) = list_db_files(&shard_dir)?;
                        if snaps.is_empty() && wals.is_empty() {
                            return Err(Error::Io(std::io::Error::new(
                                std::io::ErrorKind::NotFound,
                                format!("uninitialized shard directory {}", shard_dir.display()),
                            )));
                        }
                        Database::open(&shard_dir, shard_cfg(Some(0)))
                    })();
                    *slot = Some(res);
                });
            }
        });

        let mut shards = Vec::with_capacity(NUM_SHARDS);
        for res in results {
            shards.push(res.unwrap()?);
        }

        let common_lsn = shards
            .iter()
            .map(|db| db.stats().current_lsn)
            .min()
            .unwrap_or(0);
        let max_lsn = shards
            .iter()
            .map(|db| db.stats().current_lsn)
            .max()
            .unwrap_or(0);

        if max_lsn > logged_through {
            return Err(Error::corruption("shard is ahead of the application log"));
        }

        // With one in-flight block at a time, a partial crash can skew shard heights by at
        // most 1 block. Reject larger gaps rather than truncating healthy shards.
        if max_lsn - common_lsn > 1 {
            return Err(Error::corruption(format!(
                "shard height skew exceeds 1 block (min={common_lsn}, max={max_lsn}); refusing to truncate"
            )));
        }

        // Validate EVERY ahead shard can actually recover `common_lsn` BEFORE truncating any shard.
        // `oldest_recoverable_lsn` only checks filenames; `open_at_lsn` performs a read-only
        // replay of the rollback chain without acquiring `LOCK` or modifying files on disk.
        for (idx, db) in shards.iter().enumerate() {
            let st = db.stats();
            if st.current_lsn > common_lsn {
                if st.oldest_recoverable_lsn > common_lsn {
                    return Err(Error::corruption(format!(
                        "shard {idx} oldest_recoverable_lsn={} > common_lsn={common_lsn}; cannot roll back",
                        st.oldest_recoverable_lsn
                    )));
                }
                let shard_dir = shard_dir_path(root, idx);
                let ro = Database::open_at_lsn(&shard_dir, common_lsn, shard_cfg(None))?;
                if ro.loaded_lsn() != common_lsn {
                    return Err(Error::corruption(format!(
                        "shard {idx} preflight recovered LSN {}, expected {common_lsn}",
                        ro.loaded_lsn()
                    )));
                }
            }
        }

        // Roll back ahead shards in parallel (dropping each handle first to release `LOCK`).
        let mut trunc_results: Vec<Option<ramdb::Result<Database>>> =
            shards.into_iter().map(|db| Some(Ok(db))).collect();

        thread::scope(|s| {
            for (idx, slot) in trunc_results.iter_mut().enumerate() {
                let needs_truncate = slot
                    .as_ref()
                    .and_then(|r| r.as_ref().ok())
                    .is_some_and(|db| db.stats().current_lsn > common_lsn);
                if needs_truncate {
                    // Drop handle before spawning `open_truncate` so `LOCK` is released.
                    drop(slot.take());
                    s.spawn(move || {
                        let shard_dir = shard_dir_path(root, idx);
                        *slot = Some(Database::open_truncate(
                            &shard_dir,
                            common_lsn,
                            shard_cfg(Some(common_lsn)),
                        ));
                    });
                }
            }
        });

        let mut aligned = Vec::with_capacity(NUM_SHARDS);
        for res in trunc_results {
            aligned.push(res.unwrap()?);
        }

        // Advance `min_retained_lsn` on every shard only AFTER all ahead shards aligned cleanly.
        for db in &aligned {
            db.set_min_retained_lsn(Some(common_lsn));
        }

        let mut store = Self {
            shards: aligned,
            tainted: false,
        };

        // A damaged final commit can look like an incomplete block. The application
        // log, not the minimum shard height, tells us which blocks must be present.
        for block in common_lsn..logged_through {
            let height = block + 1;
            println!("Replaying block {height} from the application log");
            store.commit_block(&block_writes(height))?;
        }
        Ok(store)
    }

    /// Commit one logical block across all shards in parallel (zero 2PC).
    ///
    /// Pre-validates all items before opening any `Epoch`, taints the coordinator if any shard
    /// fails (requiring drop + [`ShardedStore::open_and_replay`] height alignment before reuse), and
    /// advances `min_retained_lsn` only after every shard confirms `lsn`.
    fn commit_block(&mut self, writes_by_shard: &[Vec<(u64, Vec<u8>)>]) -> ramdb::Result<u64> {
        if self.tainted {
            return Err(Error::Poisoned);
        }
        assert_eq!(writes_by_shard.len(), self.shards.len());

        // Validate every write BEFORE calling `begin_epoch` on any shard so an invalid item
        // never partially commits peer shards or poisons an epoch.
        for (sid, writes) in writes_by_shard.iter().enumerate() {
            for (_, v) in writes {
                if !self.shards[sid].item_fits(8, v.len()) {
                    return Err(Error::TooBig {
                        key_len: 8,
                        val_len: v.len(),
                        max_bytes: ramdb::DEFAULT_MAX_ITEM_BYTES,
                    });
                }
            }
        }

        self.tainted = true;
        let mut lsns = vec![0u64; self.shards.len()];
        let mut errs: Vec<Option<Error>> = (0..self.shards.len()).map(|_| None).collect();

        thread::scope(|s| {
            for ((db, writes), (lsn_out, err_out)) in self
                .shards
                .iter_mut()
                .zip(writes_by_shard.iter())
                .zip(lsns.iter_mut().zip(errs.iter_mut()))
            {
                s.spawn(move || {
                    let epoch = db.begin_epoch();
                    for (k, v) in writes {
                        if let Err(e) = epoch.put(&k.to_le_bytes(), v) {
                            *err_out = Some(e);
                            return;
                        }
                    }
                    match epoch.sync() {
                        Ok(lsn) => *lsn_out = lsn,
                        Err(e) => *err_out = Some(e),
                    }
                });
            }
        });

        if let Some(err) = errs.into_iter().flatten().next() {
            // Keep `self.tainted = true`: caller must drop and recover via `ShardedStore::open_and_replay`.
            return Err(err);
        }

        // Every shard committed the exact same logical block LSN; safe to untaint and advance floor.
        let lsn = lsns[0];
        assert!(lsns.iter().all(|&x| x == lsn));
        self.tainted = false;
        for db in &self.shards {
            db.set_min_retained_lsn(Some(lsn));
        }
        Ok(lsn)
    }

    /// Pin a coordinated read view across all shards (all share the same confirmed LSN).
    fn snapshot(&self) -> ramdb::Result<Vec<ReadView>> {
        if self.tainted {
            return Err(Error::Poisoned);
        }
        Ok(self.shards.iter().map(Database::snapshot).collect())
    }
}

fn value_for(key: u64, block: u64) -> Vec<u8> {
    let mut v = vec![0u8; 64];
    v[0..8].copy_from_slice(&key.to_le_bytes());
    v[8..16].copy_from_slice(&block.to_le_bytes());
    v
}

// Stand-in for reading one immutable block from the application log.
fn block_writes(block: u64) -> Vec<Vec<(u64, Vec<u8>)>> {
    let mut by_shard = vec![Vec::new(); NUM_SHARDS];
    for key in 0..TOTAL_KEYS {
        by_shard[shard_for(key)].push((key, value_for(key, block)));
    }
    by_shard
}

fn main() -> ramdb::Result<()> {
    let dir = TempDir::new("sharded")?;
    ShardedStore::init(&dir.0)?;
    let mut store = ShardedStore::open_and_replay(&dir.0, 0)?;

    let t0 = Instant::now();
    for block in 1..=BLOCKS {
        let lsn = store.commit_block(&block_writes(block))?;
        assert_eq!(lsn, block);
    }
    let write_elapsed = t0.elapsed();

    // Coordinated ReadView check across all shards.
    let views = store.snapshot()?;
    assert!(views.iter().all(|v| v.lsn() == BLOCKS));
    for key in 0..TOTAL_KEYS {
        let got = views[shard_for(key)].get(&key.to_le_bytes()).unwrap();
        assert_eq!(got, value_for(key, BLOCKS));
    }
    drop(views);

    // Simulate a partial crash on block BLOCKS + 1 where shard 0 committed AND took an online
    // full snapshot while shards 1..NUM_SHARDS crashed before committing. Because
    // `min_retained_lsn` was still pinned at BLOCKS, shard 0 retains history for BLOCKS and
    // rolls back cleanly on recovery via `open_truncate`.
    let logged_through = BLOCKS + 1;
    {
        let epoch = store.shards[0].begin_epoch();
        for (key, value) in &block_writes(logged_through)[0] {
            epoch.put(&key.to_le_bytes(), value)?;
        }
        let (lsn, snap) = epoch.sync_and_snapshot()?;
        assert_eq!(lsn, BLOCKS + 1);
        snap.wait()?;
    }
    drop(store);

    // Roll shard 0 back to LSN 10, then replay block 11 on all shards.
    let r0 = Instant::now();
    let reopened = ShardedStore::open_and_replay(&dir.0, logged_through)?;
    let recover_elapsed = r0.elapsed();

    let mut total_items = 0usize;
    for db in &reopened.shards {
        assert_eq!(db.stats().current_lsn, logged_through);
        total_items += db.stats().items;
    }
    assert_eq!(total_items, TOTAL_KEYS as usize);

    for key in 0..TOTAL_KEYS {
        let got = reopened.shards[shard_for(key)]
            .get(&key.to_le_bytes())
            .unwrap();
        assert_eq!(got, value_for(key, logged_through));
    }

    println!(
        "{NUM_SHARDS} shards x {BLOCKS} blocks ({TOTAL_KEYS} keys/block) committed in {:.1} ms; recovered and replayed through block {logged_through} in {:.1} ms",
        write_elapsed.as_secs_f64() * 1e3,
        recover_elapsed.as_secs_f64() * 1e3,
    );
    Ok(())
}

#[test]
fn replay_restores_an_acknowledged_block_after_tail_damage() -> ramdb::Result<()> {
    let dir = TempDir::new("sharded-tail")?;
    ShardedStore::init(&dir.0)?;
    let mut store = ShardedStore::open_and_replay(&dir.0, 0)?;
    for block in 1..=2 {
        assert_eq!(store.commit_block(&block_writes(block))?, block);
    }
    drop(store);

    // Damage the final commit on just one shard. The other seven still have block 2.
    let path = shard_dir_path(&dir.0, 0).join("0.log");
    let mut wal = fs::read(&path)?;
    *wal.last_mut().unwrap() ^= 0xff;
    fs::write(path, wal)?;
    assert_eq!(
        Database::verify_recoverable(shard_dir_path(&dir.0, 0), &shard_cfg(None))?.loaded_lsn,
        1
    );

    let store = ShardedStore::open_and_replay(&dir.0, 2)?;
    let views = store.snapshot()?;
    assert!(views.iter().all(|v| v.lsn() == 2));
    for key in 0..TOTAL_KEYS {
        assert_eq!(
            views[shard_for(key)].get(&key.to_le_bytes()),
            Some(value_for(key, 2))
        );
    }
    Ok(())
}
