//! RamDB epoch sweep: times the `put` loop and `sync` of one epoch per commit size.
//!
//! Each epoch rewrites keys `0..ops`, so the map stays small and the sweep
//! measures WAL and sync cost, not map growth.

use std::fs;
use std::io;
use std::path::Path;
use std::time::Instant;

use ramdb::{Config, Database};

use crate::device::fill_random;
use crate::model::percentile;

/// WAL bytes of one sweep record: 8 B record header + 8 B key + 128 B value.
pub const RECORD_BYTES: usize = 144;
const VALUE_BYTES: usize = 128;

/// One epoch's inputs to the sync model.
pub struct EpochSample {
    pub put_s: f64,
    pub wal_bytes: f64,
    pub writeback_bytes: f64,
}

/// Medians over the epochs of one commit size, plus each epoch's model inputs.
pub struct SweepRow {
    pub target_bytes: u64,
    pub ops: usize,
    pub put_s: f64,
    pub sync_s: f64,
    pub wal_bytes: f64,
    pub early_bytes: f64,
    pub writeback_bytes: f64,
    pub epochs: Vec<EpochSample>,
}

/// Runs `epochs` epochs for each size in `sizes` with one writer thread.
///
/// Removes the contents of `dir` before it returns, also on error.
///
/// Panics if `epochs` is 0.
pub fn epoch_sweep(
    dir: &Path,
    sizes: &[u64],
    epochs: usize,
    full_fsync: bool,
    writeback_bytes: usize,
) -> ramdb::Result<Vec<SweepRow>> {
    let cfg = Config {
        collect_sync_stats: true,
        full_fsync,
        wal_writeback_bytes: writeback_bytes,
        ..Config::default()
    };
    let rows = Database::open(dir, cfg).and_then(|mut db| {
        sizes
            .iter()
            .map(|&size| sweep_size(&mut db, size, epochs))
            .collect::<ramdb::Result<Vec<_>>>()
    });
    let cleared = clear_dir(dir);
    let rows = rows?;
    cleared?;
    Ok(rows)
}

fn sweep_size(db: &mut Database, target_bytes: u64, epochs: usize) -> ramdb::Result<SweepRow> {
    let ops = target_bytes as usize / RECORD_BYTES;
    let values = sweep_values(ops);
    let mut put_s = Vec::with_capacity(epochs);
    let mut sync_s = Vec::with_capacity(epochs);
    let mut wal_bytes = Vec::with_capacity(epochs);
    let mut early_bytes = Vec::with_capacity(epochs);
    let mut writeback_bytes = Vec::with_capacity(epochs);
    let mut samples = Vec::with_capacity(epochs);
    for _ in 0..epochs {
        let epoch = db.begin_epoch();
        let t0 = Instant::now();
        for (key, value) in values.as_chunks::<VALUE_BYTES>().0.iter().enumerate() {
            epoch.put(&(key as u64).to_le_bytes(), value)?;
        }
        put_s.push(t0.elapsed().as_secs_f64());
        let t1 = Instant::now();
        epoch.sync()?;
        sync_s.push(t1.elapsed().as_secs_f64());
        let stats = db.last_sync_stats().expect("collect_sync_stats is enabled");
        early_bytes.push(stats.bytes_early as f64);
        writeback_bytes.push(stats.writeback_bytes as f64);
        wal_bytes.push((stats.bytes_early + stats.bytes_synced) as f64);
        samples.push(EpochSample {
            put_s: put_s[put_s.len() - 1],
            wal_bytes: wal_bytes[wal_bytes.len() - 1],
            writeback_bytes: stats.writeback_bytes as f64,
        });
    }
    Ok(SweepRow {
        target_bytes,
        ops,
        put_s: percentile(&mut put_s, 50.0),
        sync_s: percentile(&mut sync_s, 50.0),
        wal_bytes: percentile(&mut wal_bytes, 50.0),
        early_bytes: percentile(&mut early_bytes, 50.0),
        writeback_bytes: percentile(&mut writeback_bytes, 50.0),
        epochs: samples,
    })
}

/// Random values, one per key, so that compressing filesystems store the
/// full WAL bytes.
fn sweep_values(ops: usize) -> Vec<u8> {
    let mut values = vec![0u8; ops * VALUE_BYTES];
    fill_random(&mut values, 5);
    values
}

fn clear_dir(dir: &Path) -> io::Result<()> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            fs::remove_dir_all(entry.path())?;
        } else {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sweep_reports_one_row_per_size_with_wal_bytes() {
        let dir = std::env::temp_dir().join(format!("storage-probe-sweep-{}", std::process::id()));
        let rows = epoch_sweep(&dir, &[64 * 1024, 256 * 1024], 2, false, 0).unwrap();
        assert_eq!(rows.len(), 2);
        for r in &rows {
            assert_eq!(r.ops, r.target_bytes as usize / RECORD_BYTES);
            assert!(r.wal_bytes >= (r.ops * RECORD_BYTES) as f64);
            assert!(r.sync_s > 0.0 && r.put_s > 0.0);
        }
        assert!(!dir.exists() || std::fs::read_dir(&dir).unwrap().count() == 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn sweep_values_differ_per_key() {
        let values = sweep_values(3);
        assert_eq!(values.len(), 3 * VALUE_BYTES);
        let (a, rest) = values.split_at(VALUE_BYTES);
        let (b, c) = rest.split_at(VALUE_BYTES);
        assert!(a != b && b != c && a != c);
    }
}
