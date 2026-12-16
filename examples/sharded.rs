//! Sharded multi-instance `ramdb` example (zero-2PC block commit + height alignment).
//!
//! Runs N independent `ramdb` instances (one directory per shard) with tuned per-shard
//! `lock_shards` and `write_heads`, demonstrating:
//! - Deterministic key routing across shards
//! - Parallel per-shard epoch commits (1 local `fdatasync` per shard, no two-phase commit)
//! - Cluster-wide `min_retained_lsn` floor so independent shard snapshots never delete
//!   history needed to roll back an incomplete in-flight block
//! - Coordinated block-height reads via per-shard `ReadView`s
//! - Parallel crash recovery aligning ahead shards to `min(shard_lsns)` via `open_truncate`
//!
//! Run with: `cargo run --example sharded`

use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Instant;

use ramdb::{Config, Database, ReadView};

const NUM_SHARDS: usize = 8;
const TOTAL_KEYS: u64 = 16_000;
const BLOCKS: u64 = 10;

fn shard_for(key: u64) -> usize {
    // Simple 64-bit mix for balanced shard routing.
    let mut x = key.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x ^= x >> 33;
    (x as usize) % NUM_SHARDS
}

fn shard_cfg(min_retained_lsn: Option<u64>) -> Config {
    // Keep per-shard thread/shard footprint lean when running many instances in one process.
    Config {
        initial_buckets: 4096,
        lock_shards: 64,
        write_heads: 2,
        wal_write_ahead_bytes: 16 * 1024,
        min_retained_lsn,
        ..Config::default()
    }
}

struct ShardedStore {
    shards: Vec<Database>,
}

impl ShardedStore {
    /// Open or recover all shards in parallel, aligning any shard left 1 block ahead
    /// after a partial crash to `common_lsn = min(shard_lsns)` via `open_truncate`.
    fn open(root: &Path) -> ramdb::Result<Self> {
        let mut results: Vec<Option<ramdb::Result<Database>>> =
            (0..NUM_SHARDS).map(|_| None).collect();

        thread::scope(|s| {
            for (idx, slot) in results.iter_mut().enumerate() {
                s.spawn(move || {
                    let shard_dir = root.join(format!("shard-{idx:02}"));
                    *slot = Some(Database::open(&shard_dir, shard_cfg(Some(0))));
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

        // With one in-flight block at a time, a partial crash can skew shard heights by at
        // most 1 block. Reject larger gaps (e.g. a missing or wiped shard directory) rather
        // than truncating healthy shards.
        if max_lsn - common_lsn > 1 {
            return Err(ramdb::Error::corruption(format!(
                "shard height skew exceeds 1 block (min={common_lsn}, max={max_lsn}); refusing to truncate"
            )));
        }

        // If any shard committed a block that another shard crashed before syncing,
        // drop its handle first (releasing `LOCK`), roll it back to `common_lsn`,
        // and replay from the block log.
        let mut aligned = Vec::with_capacity(NUM_SHARDS);
        for (idx, db) in shards.into_iter().enumerate() {
            if db.stats().current_lsn > common_lsn {
                drop(db);
                let shard_dir = root.join(format!("shard-{idx:02}"));
                aligned.push(Database::open_truncate(
                    &shard_dir,
                    common_lsn,
                    shard_cfg(Some(common_lsn)),
                )?);
            } else {
                db.set_min_retained_lsn(Some(common_lsn));
                aligned.push(db);
            }
        }
        Ok(Self { shards: aligned })
    }

    /// Commit one logical block across all shards in parallel (zero 2PC).
    ///
    /// Advances `min_retained_lsn` across all shards only after every shard confirms `lsn`,
    /// guaranteeing ahead shards remain truncatable to `lsn - 1` if a crash hits mid-block.
    fn commit_block(&mut self, writes_by_shard: &[Vec<(u64, Vec<u8>)>]) -> ramdb::Result<u64> {
        assert_eq!(writes_by_shard.len(), self.shards.len());
        let mut lsns = vec![0u64; self.shards.len()];
        let mut errs: Vec<Option<ramdb::Error>> = (0..self.shards.len()).map(|_| None).collect();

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
            return Err(err);
        }

        // Every shard committed the exact same logical block LSN; safe to advance retention floor.
        let lsn = lsns[0];
        assert!(lsns.iter().all(|&x| x == lsn));
        for db in &self.shards {
            db.set_min_retained_lsn(Some(lsn));
        }
        Ok(lsn)
    }

    /// Pin a coordinated read view across all shards (between blocks, all share the same LSN).
    fn snapshot(&self) -> Vec<ReadView> {
        self.shards.iter().map(Database::snapshot).collect()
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

fn value_for(key: u64, block: u64) -> Vec<u8> {
    let mut v = vec![0u8; 64];
    v[0..8].copy_from_slice(&key.to_le_bytes());
    v[8..16].copy_from_slice(&block.to_le_bytes());
    v
}

fn main() -> ramdb::Result<()> {
    let dir = TempDir::new("sharded");
    let mut store = ShardedStore::open(&dir.0)?;

    let t0 = Instant::now();
    for block in 1..=BLOCKS {
        let mut by_shard: Vec<Vec<(u64, Vec<u8>)>> = vec![Vec::new(); NUM_SHARDS];
        for key in 0..TOTAL_KEYS {
            by_shard[shard_for(key)].push((key, value_for(key, block)));
        }
        let lsn = store.commit_block(&by_shard)?;
        assert_eq!(lsn, block);
    }
    let write_elapsed = t0.elapsed();

    // Coordinated ReadView check across all shards.
    let views = store.snapshot();
    assert!(views.iter().all(|v| v.lsn() == BLOCKS));
    for key in 0..TOTAL_KEYS {
        let got = views[shard_for(key)].get(&key.to_le_bytes()).unwrap();
        assert_eq!(got, value_for(key, BLOCKS));
    }
    drop(views);
    drop(store);

    // Parallel recovery of all shards.
    let r0 = Instant::now();
    let reopened = ShardedStore::open(&dir.0)?;
    let recover_elapsed = r0.elapsed();

    let mut total_items = 0usize;
    for db in &reopened.shards {
        assert_eq!(db.stats().current_lsn, BLOCKS);
        total_items += db.stats().items;
    }
    assert_eq!(total_items, TOTAL_KEYS as usize);

    for key in 0..TOTAL_KEYS {
        let got = reopened.shards[shard_for(key)]
            .get(&key.to_le_bytes())
            .unwrap();
        assert_eq!(got, value_for(key, BLOCKS));
    }

    println!(
        "{NUM_SHARDS} shards x {BLOCKS} blocks ({TOTAL_KEYS} keys/block) committed in {:.1} ms; parallel recovery in {:.1} ms",
        write_elapsed.as_secs_f64() * 1e3,
        recover_elapsed.as_secs_f64() * 1e3,
    );
    Ok(())
}
