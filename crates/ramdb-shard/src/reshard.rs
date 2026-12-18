//! Offline M -> N shard resharding tool powered by `ramdb::SnapshotWriter`.
//!
//! Procedure:
//! 1. Validates all `M` source shards are distinct, share `(cluster_id, topology_gen, partition)`,
//!    cover `0..M` with no duplicates, and have no overlap with target paths.
//! 2. Rejects any existing target directory or existing manifest file.
//! 3. Streams every live `(key, tag, value)` from each source at `target_lsn` via
//!    `Database::open_at_lsn`, checking every key belongs to that source under the old partition,
//!    and routes it into `N` fresh target directories (`SnapshotWriter` for `target_lsn >= 1`,
//!    or an empty LSN-0 `Database` for `target_lsn == 0`) with `topology_gen + 1`, deferring
//!    `SHARD_META` until verification succeeds.
//! 4. Verifies every target (`Database::verify_with_config`) and reopens it read-only
//!    (`Database::open_at_lsn`), checks exact total live item count and XOR-of-SipHash content
//!    digest, then publishes target `SHARD_META` files and `GENERATION_MANIFEST` (rolling back
//!    `SHARD_META` if publication fails).

use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use ramdb::{Config, Database, SnapshotWriter};

use crate::meta::{
    PartitionConfig, ShardMeta, ShardRootLock, create_dir_all_durable,
    create_dir_exclusive_durable, sync_dir,
};

const DB_SUBDIR: &str = "db";
static MANIFEST_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Resolve a path that may contain non-existent suffixes while preserving OS symlink semantics
/// for `..`: every existing component is canonicalized BEFORE applying a subsequent `..`, so
/// `link/../target` (where `link -> source/child`) resolves to `source/target` instead of
/// lexically collapsing `link/..`.
fn resolve_path_preserving_symlinks(path: &Path) -> io::Result<PathBuf> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut cur = PathBuf::new();
    let mut hit_missing = false;
    for comp in abs.components() {
        match comp {
            Component::Prefix(p) => cur.push(p.as_os_str()),
            Component::RootDir => cur.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if hit_missing {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "cannot use '..' after non-existent path component: {}",
                            path.display()
                        ),
                    ));
                }
                if cur.exists() {
                    cur = fs::canonicalize(&cur)?;
                }
                cur.pop();
            }
            Component::Normal(seg) => {
                cur.push(seg);
                if !hit_missing {
                    if cur.exists() {
                        cur = fs::canonicalize(&cur)?;
                    } else {
                        hit_missing = true;
                    }
                }
            }
        }
    }
    Ok(cur)
}

fn paths_overlap(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

/// Summary returned by [`reshard_offline`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReshardReport {
    pub lsn: u64,
    pub source_shards: u32,
    pub target_shards: u32,
    pub new_topology_gen: u64,
    pub total_items: u64,
    pub content_digest: u64,
}

/// Offline reshard from `M` quiesced source shard roots at exact `target_lsn` into `N` fresh
/// target shard roots, writing a durable `GENERATION_MANIFEST` inside `manifest_dir` only
/// after every target passes read-only verification and digest comparison.
///
/// Precondition: all source `shardd` processes must be stopped before running `reshard_offline`.
pub fn reshard_offline(
    source_roots: &[PathBuf],
    target_roots: &[PathBuf],
    manifest_dir: &Path,
    target_lsn: u64,
    new_partition: Option<PartitionConfig>,
    db_cfg: &Config,
) -> io::Result<ReshardReport> {
    let m = u32::try_from(source_roots.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many source shards"))?;
    let n = u32::try_from(target_roots.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many target shards"))?;
    if m == 0 || n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "source_roots and target_roots must be non-empty",
        ));
    }

    // Reject duplicate source/target paths, overlapping source/target paths, existing targets,
    // and an existing GENERATION_MANIFEST.
    let manifest_final = manifest_dir.join("GENERATION_MANIFEST");
    if manifest_final.exists() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "generation manifest already exists: {}",
                manifest_final.display()
            ),
        ));
    }

    let mut source_canons: Vec<PathBuf> = Vec::with_capacity(source_roots.len());
    let mut seen_paths = HashSet::new();
    for p in source_roots {
        let canon = fs::canonicalize(p)?;
        if !seen_paths.insert(canon.clone()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("duplicate source path: {}", p.display()),
            ));
        }
        source_canons.push(canon);
    }
    let mut target_resolved: Vec<PathBuf> = Vec::with_capacity(target_roots.len());
    for p in target_roots {
        if p.exists() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("target shard directory already exists: {}", p.display()),
            ));
        }
        let resolved = resolve_path_preserving_symlinks(p)?;
        for src in &source_canons {
            if paths_overlap(&resolved, src) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "target path {} overlaps source path {}",
                        p.display(),
                        src.display()
                    ),
                ));
            }
        }
        for prev in &target_resolved {
            if paths_overlap(&resolved, prev) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("overlapping or duplicate target path: {}", p.display()),
                ));
            }
        }
        target_resolved.push(resolved);
    }

    // Validate `manifest_dir` and `GENERATION_MANIFEST` do not write into any source shard
    // directory or inside any target shard directory (`manifest_dir` may be the parent directory
    // containing target shard directories, e.g. `gen1/` containing `gen1/shard-*`).
    let manifest_dir_resolved = resolve_path_preserving_symlinks(manifest_dir)?;
    let manifest_final_resolved = manifest_dir_resolved.join("GENERATION_MANIFEST");
    for src in &source_canons {
        if manifest_dir_resolved.starts_with(src) || manifest_final_resolved.starts_with(src) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "manifest_dir {} overlaps source shard {}",
                    manifest_dir.display(),
                    src.display()
                ),
            ));
        }
    }
    for tgt in &target_resolved {
        if manifest_dir_resolved.starts_with(tgt) || manifest_final_resolved.starts_with(tgt) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "manifest_dir {} overlaps target shard {}",
                    manifest_dir.display(),
                    tgt.display()
                ),
            ));
        }
    }

    // Acquire exclusive root locks on all M sources to guarantee no `shardd` is running against
    // them during offline resharding.
    let mut _src_locks: Vec<ShardRootLock> = Vec::with_capacity(source_roots.len());
    for src in &source_canons {
        _src_locks.push(ShardRootLock::acquire(src)?);
    }

    // Load and validate all M source SHARD_META files (must cover 0..M with matching identity).
    let mut src_metas = Vec::with_capacity(source_canons.len());
    for src in &source_canons {
        src_metas.push(ShardMeta::load(src)?);
        // Fail fast before creating target directories if any source `db/` was wiped (also
        // catches wiped genesis sources when `target_lsn == 0`).
        let src_db = src.join(DB_SUBDIR);
        if !src_db.is_dir() || !crate::server::has_ramdb_state_files(&src_db)? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "source shard database {} contains no WAL or snapshot files",
                    src_db.display()
                ),
            ));
        }
    }
    let base = src_metas[0];
    if base.num_shards != m {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "source count mismatch: provided {m} dirs, SHARD_META says {}",
                base.num_shards
            ),
        ));
    }
    let mut seen_ids = vec![false; m as usize];
    for meta in &src_metas {
        if meta.cluster_id != base.cluster_id
            || meta.num_shards != base.num_shards
            || meta.topology_gen != base.topology_gen
            || meta.partition != base.partition
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "source shards do not share identical cluster_id/topology_gen/partition",
            ));
        }
        if seen_ids[meta.shard_id as usize] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("duplicate source shard_id {}", meta.shard_id),
            ));
        }
        seen_ids[meta.shard_id as usize] = true;
    }

    let new_gen = base
        .topology_gen
        .checked_add(1)
        .ok_or_else(|| io::Error::other("topology_gen overflow"))?;
    let out_partition = new_partition.unwrap_or(base.partition);

    // Prepare N target shard directories WITHOUT writing SHARD_META yet.
    // SHARD_META is published only after export and full read-only verification succeed so an
    // interrupted or failed reshard can never be booted by `ShardServer::start`.
    let mut target_metas: Vec<ShardMeta> = Vec::with_capacity(target_roots.len());
    let mut writers: Vec<Option<SnapshotWriter>> = Vec::with_capacity(target_roots.len());
    for (tid, dst_root) in target_roots.iter().enumerate() {
        target_metas.push(ShardMeta {
            cluster_id: base.cluster_id,
            shard_id: tid as u32,
            num_shards: n,
            topology_gen: new_gen,
            partition: out_partition,
            coordinator_epoch: 0,
            last_writer_id: None,
        });
        create_dir_exclusive_durable(dst_root)?;
        if target_lsn == 0 {
            let mut empty_cfg = db_cfg.clone();
            empty_cfg.min_retained_lsn = Some(0);
            let db = Database::open(dst_root.join(DB_SUBDIR), empty_cfg).map_err(|e| {
                io::Error::other(format!("ramdb open during genesis reshard failed: {e}"))
            })?;
            drop(db);
            sync_dir(dst_root)?;
            writers.push(None);
        } else {
            let w = SnapshotWriter::create(dst_root.join(DB_SUBDIR), target_lsn, db_cfg)
                .map_err(|e| io::Error::other(format!("SnapshotWriter::create failed: {e}")))?;
            writers.push(Some(w));
        }
    }

    // Export every source shard at `target_lsn`, checking source key ownership and tracking
    // total item count + order-independent XOR content digest.
    let mut exported_items = 0u64;
    let mut exported_digest = 0u64;
    for (src_root, src_meta) in source_canons.iter().zip(src_metas.iter()) {
        let ro = Database::open_at_lsn(src_root.join(DB_SUBDIR), target_lsn, db_cfg.clone())
            .map_err(|e| {
                io::Error::other(format!(
                    "open_at_lsn({target_lsn}) failed for {}: {e}",
                    src_root.display()
                ))
            })?;

        if target_lsn == 0 {
            if !ro.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "non-empty database at LSN 0",
                ));
            }
            continue;
        }

        let mut loop_err: Option<io::Error> = None;
        ro.for_each_tagged(|k, tag, v| {
            if loop_err.is_some() {
                return;
            }
            let owner = base.partition.shard_for(k, m);
            if owner != src_meta.shard_id {
                loop_err = Some(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "source shard {} contains key belonging to shard {owner}",
                        src_meta.shard_id
                    ),
                ));
                return;
            }
            let dst_sid = out_partition.shard_for(k, n) as usize;
            if let Err(e) = writers[dst_sid].as_mut().unwrap().put_tagged(k, tag, v) {
                loop_err = Some(io::Error::other(format!(
                    "SnapshotWriter::put_tagged failed: {e}"
                )));
                return;
            }
            exported_items += 1;
            exported_digest ^= out_partition.record_digest_tagged(k, tag, v);
        });
        if let Some(e) = loop_err {
            return Err(e);
        }
    }

    // Finish every target snapshot durably.
    for (dst_root, w_opt) in target_roots.iter().zip(writers) {
        if let Some(w) = w_opt {
            w.finish()
                .map_err(|e| io::Error::other(format!("SnapshotWriter::finish failed: {e}")))?;
            sync_dir(dst_root)?;
        }
    }

    // Independent verification pass: validate each target with `verify_with_config`, reopen
    // read-only via `open_at_lsn`, and check total `len()` (catches duplicates) and XOR digest.
    let mut verified_items = 0u64;
    let mut verified_digest = 0u64;
    for (tid, dst_root) in target_roots.iter().enumerate() {
        let db_path = dst_root.join(DB_SUBDIR);
        let verified_lsn = Database::verify_with_config(&db_path, db_cfg)
            .map_err(|e| io::Error::other(format!("target shard {tid} verify failed: {e}")))?;
        if verified_lsn != target_lsn {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("target shard {tid} verified LSN {verified_lsn} != {target_lsn}"),
            ));
        }
        let ro = Database::open_at_lsn(&db_path, target_lsn, db_cfg.clone())
            .map_err(|e| io::Error::other(format!("target shard {tid} reopen failed: {e}")))?;
        verified_items += ro.len() as u64;
        ro.for_each_tagged(|k, tag, v| {
            verified_digest ^= out_partition.record_digest_tagged(k, tag, v);
        });
    }

    if verified_items != exported_items || verified_digest != exported_digest {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "reshard verification mismatch: exported=({exported_items}, {exported_digest:#x}), verified=({verified_items}, {verified_digest:#x})"
            ),
        ));
    }

    // Verification passed for all N targets.
    // Stage and sync the manifest file BEFORE writing any target `SHARD_META` so manifest-dir
    // I/O errors fail before any target becomes bootable. If linking `GENERATION_MANIFEST`
    // fails (e.g. concurrent `AlreadyExists`), roll back all written `SHARD_META` files so
    // a failed `reshard_offline` call never leaves bootable targets behind.
    //
    // Note: POSIX has no cross-directory atomic commit across `N + 1` independent directories;
    // operators must still gate cutover on `reshard_offline` returning `Ok` and the presence
    // of `GENERATION_MANIFEST`.
    create_dir_all_durable(manifest_dir)?;
    let seq = MANIFEST_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let manifest_tmp = manifest_dir.join(format!(
        "__GENERATION_MANIFEST.{}.{seq}.tmp",
        std::process::id()
    ));
    let manifest_body = format!(
        "cluster_id={}\ntopology_gen={}\nlsn={}\nnum_shards={}\nseed_k0={}\nseed_k1={}\nprefix_len={}\nitems={}\ndigest={:#018x}\n",
        base.cluster_id,
        new_gen,
        target_lsn,
        n,
        out_partition.seed_k0,
        out_partition.seed_k1,
        out_partition.prefix_len,
        verified_items,
        verified_digest,
    );
    let mut tmp_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&manifest_tmp)?;
    let write_res = tmp_file
        .write_all(manifest_body.as_bytes())
        .and_then(|()| tmp_file.sync_all());
    drop(tmp_file);
    if let Err(e) = write_res {
        let _ = fs::remove_file(&manifest_tmp);
        return Err(e);
    }

    let mut published_metas: Vec<&PathBuf> = Vec::with_capacity(target_roots.len());
    for (dst_root, meta) in target_roots.iter().zip(target_metas.iter()) {
        if let Err(e) = meta.save_atomic(dst_root) {
            for prev in &published_metas {
                let _ = fs::remove_file(prev.join(ShardMeta::FILENAME));
                let _ = sync_dir(prev);
            }
            let _ = fs::remove_file(&manifest_tmp);
            return Err(e);
        }
        published_metas.push(dst_root);
    }

    let link_res = fs::hard_link(&manifest_tmp, &manifest_final);
    let _ = fs::remove_file(&manifest_tmp);
    if let Err(e) = link_res {
        for prev in &published_metas {
            let _ = fs::remove_file(prev.join(ShardMeta::FILENAME));
            let _ = sync_dir(prev);
        }
        return Err(e);
    }
    sync_dir(manifest_dir)?;

    Ok(ReshardReport {
        lsn: target_lsn,
        source_shards: m,
        target_shards: n,
        new_topology_gen: new_gen,
        total_items: verified_items,
        content_digest: verified_digest,
    })
}
