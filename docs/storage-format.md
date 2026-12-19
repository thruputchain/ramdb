# RamDB On-Disk Format (v2)

This document specifies the versioned v2 binary format used by RamDB (`ramdb`) for write-ahead logs (`.log`) and full snapshots (`.snap`). All multi-byte integers are little-endian. All checksums are CRC32C (Castagnoli, polynomial `0x82F63B78`). See [docs/architecture.md](architecture.md) for the durability and failure contract, and [docs/testing.md](testing.md) for crash simulation and format fuzzing.

> **Status:** Pre-1.0 format. Backward compatibility is not guaranteed until v1.0.

## Directory Layout

A `ramdb` directory contains:

| Filename | Role |
| --- | --- |
| `LOCK` | Advisory exclusive process lock (`flock(LOCK_EX \| LOCK_NB)`). |
| `{begin_lsn}.log` | Write-ahead log starting at inclusive `begin_lsn`. |
| `{end_lsn}.snap` | Full point-in-time snapshot representing all live items strictly below exclusive `end_lsn` (`end_lsn >= 1`). |
| `__{end_lsn}.snap.tmp` | Temporary staging file during snapshot creation; renamed atomically to `{end_lsn}.snap` after `sync_file`. |

### Canonical Filename Rule

Only exact canonical base-10 regular files are recognized (`format!("{lsn}.log")`, `format!("{end_lsn}.snap")`). Non-regular files (such as symlinks or subdirectories), non-canonical aliases with leading zeros (`00.log`, `01.snap`), and temporary files are ignored during recovery and verification. Read-write open (`Database::open` / `open_truncate`) unlinks leftover `__*.snap.tmp` files and calls `sync_dir`.

## File Header (32 Bytes)

Every `.log` and `.snap` file starts with a 32-byte checksummed header:

```text
Offset  Size  Field        Description
------  ----  -----------  ----------------------------------------------------
0       8     magic        b"RAMDB\0\x02\0" (6-byte tag + u16 LE version 2)
8       1     file_kind    1 = Wal, 2 = Snapshot
9       3     reserved     Must be [0, 0, 0]
12      8     begin_lsn    WAL: starting LSN (must match filename); Snapshot: 0
20      8     file_salt    Per-file OS-random u64 salt binding frame/commit CRCs
28      4     header_crc   CRC32C of bytes [0..28]
```

Files whose 6-byte magic tag matches `b"RAMDB\0"` with a version other than `2` are rejected with `Error::UnsupportedVersion { found }`. Any other mismatch in magic, `file_kind`, reserved bytes, `begin_lsn`, or `header_crc` is rejected as `Error::Corruption` (with the sole exception of a valid partial prefix or all-zero trailing empty WAL file with `begin_lsn == cur_lsn`; see [Recovery Rules](#recovery-and-torn-tail-rules)).

## Frame Stream

After the 32-byte `FileHeader`, a file contains a contiguous sequence of frames. Each frame begins with a 16-byte checksummed header followed immediately by `payload_len` payload bytes.

### Frame Header (16 Bytes)

```text
Offset  Size  Field        Description
------  ----  -----------  ----------------------------------------------------
0       1     frame_kind   1 = DataChunk, 2 = Commit
1       3     reserved     Must be [0, 0, 0]
4       4     payload_len  DataChunk: 1..=4 MiB; Commit: 16
8       4     payload_crc  DataChunk: CRC32C(payload); Commit: CRC32C_append(file_salt >> 32, payload)
12      4     header_crc   CRC32C_append(file_salt as u32, bytes [0..12])
```

Checksumming the frame header independently allows recovery to detect length-field bitflips before allocating a payload buffer. Mixing independent 32-bit halves of `file_salt` into `header_crc` and `Commit` `payload_crc` prevents untrusted `DataChunk` value bytes from forging a valid `Commit` frame during torn-tail scanning.

### `DataChunk` Payload (`frame_kind = 1`)

A `DataChunk` payload contains one or more packed records with no inter-record padding. Maximum chunk payload size is `MAX_CHUNK_BYTES = 4 MiB` (`4,194,304` bytes).

```text
Offset  Size      Field        Description
------  --------  -----------  ------------------------------------------------
0       1         record_kind  1 = Put, 2 = Remove
1       1         tag          1-byte caller-defined record tag (0 on plain `put`, caller value via `put_tagged`)
2       2         key_len      u16 LE, must be >= 1
4       4         val_len      u32 LE; must be 0 for Remove
8       key_len   key          Key bytes
8+k     val_len   val          Value bytes (omitted when val_len == 0)
```

Validation rules:
- Empty keys (`key_len == 0`) are invalid and rejected as `Error::Corruption`.
- `Remove` records are valid in WAL files only; a `Remove` record in a snapshot file is `Error::Corruption`.
- On the write path (`put`, `put_tagged`, `remove`, `SnapshotWriter::put`, `SnapshotWriter::put_tagged`), every record must satisfy `24 + key_len + val_len <= Config::max_item_bytes` (default `DEFAULT_MAX_ITEM_BYTES = 64 KiB`, valid range `25..=MAX_CHUNK_BYTES`). The 1-byte `tag` is already included in the 8-byte record header and does not reduce the key/value budget. On-disk recovery and verification enforce the hard format ceiling `24 + key_len + val_len <= MAX_CHUNK_BYTES` (which also implies `8 + key_len + val_len <= MAX_CHUNK_BYTES`) regardless of `Config::max_item_bytes`.
- The chunk must terminate cleanly on a record boundary with zero trailing bytes.

### `Commit` Payload (`frame_kind = 2`, 16 Bytes)

A `Commit` frame seals all preceding `DataChunk` frames since the previous `Commit` frame (or file start):

```text
Offset  Size  Field        Description
------  ----  -----------  ----------------------------------------------------
0       8     lsn          WAL: committed batch LSN; Snapshot: exclusive end_lsn
8       4     chunk_count  Number of DataChunk frames in this commit
12      4     chunks_crc   CRC32C over the LE u32 payload_crc of each chunk in order
```

- An empty epoch (`0` writes) produces a valid `Commit` frame with `chunk_count = 0` and `chunks_crc = crc32c(&[]) = 0`.
- In a WAL file, `lsn` is the 0-based batch index; committing batch `lsn` advances the database's exclusive `current_lsn` to `lsn + 1`.
- In a snapshot file, there must be exactly one `Commit` frame at EOF with `lsn == filename end_lsn >= 1`. New snapshots require `end_lsn < u64::MAX`. Recovery still accepts existing snapshots at the limit.
- The last writable epoch is `u64::MAX - 1`. Its commit advances `current_lsn` to `u64::MAX`. Reads remain available. Further writes and syncs return `Error::InvalidArgument`. If a snapshot worker starts for the final commit, the snapshot handle reports that error separately.

## Durability Order

### WAL Commit (`sync()`)
1. Producers encode records into cache-padded write heads and compute `payload_crc` when sealing chunks (at `wal_write_ahead_bytes` when `> 0`, at `DEFAULT_HEAD_CHUNK_CAP = 256 KiB` when `wal_write_ahead_bytes == 0`, before exceeding `MAX_CHUNK_BYTES`, or during `sync()`).
2. The WAL writer thread emits `DataChunk` frames and the `Commit` frame via `writev(2)`. On Linux, once `wal_writeback_bytes` of chunks written ahead of the commit are pending, it hands their whole pages to the `ramdb-wal-wb` thread, which starts writeback with `sync_file_range(SYNC_FILE_RANGE_WRITE)`. This changes no bytes on disk and makes nothing durable.
3. The WAL writer calls `sync_file` (`fdatasync(2)` on Linux, `fcntl(F_FULLFSYNC)` or `fsync(2)` on macOS, `fsync(2)` elsewhere).
4. Only after sync succeeds does `Database::sync()` advance `committed_lsn` in memory.
5. On initial open and whenever the active WAL file reaches `wal_file_threshold`, the WAL writer creates `{synced_lsn}.log` with `O_NOFOLLOW`, writes its 32-byte `FileHeader` (with a fresh OS-random `file_salt`), calls `sync_file` on the new file, and calls `sync_dir` on the database directory.

### Online Full Snapshot (`sync_and_snapshot()`)
1. `sync()` durably commits `end_lsn` and pins an MVCC `ReadView` at `end_lsn`.
2. Background thread `ramdb-snap` creates `__{end_lsn}.snap.tmp`, writes `FileHeader`, and streams full 256 KiB `DataChunk` frames of live items visible at `end_lsn`.
3. `ReadView` is dropped before finishing and flushing to disk.
4. `SnapshotWriter::finish()` flushes any final partial `DataChunk`, writes the `Commit` frame, and runs `sync_file` on `__{end_lsn}.snap.tmp` → atomic `rename` to `{end_lsn}.snap` → `sync_dir` on the database directory.
5. Only after `sync_dir` succeeds does `max_snapshot_end_lsn` advance and obsolete file cleanup run (bounded by `min_retained_lsn`). Cleanup unlinks obsolete snapshots first (stopping on any error other than `NotFound`) and calls `sync_dir` before unlinking superseded WALs oldest-first with `sync_dir` after each unlink.
   - **Single-snapshot failure boundary:** Under default retention (`min_retained_lsn = None`), once cleanup removes older snapshots and superseded WALs, the newest `{end_lsn}.snap` is a local single point of failure: if it is later corrupted on disk, recovery fails closed with `Error::Corruption` and does not fall back to an older snapshot. Rely on external replication/backups (for example consensus peers or an external block log) for media redundancy, or set `Config::min_retained_lsn` / `Database::set_min_retained_lsn` when deliberate local rollback history is required.

## Recovery and Torn-Tail Rules

On `Database::open` (and `open_at_lsn` / `open_truncate` / `verify` / `verify_recoverable`):

1. **Snapshot selection:** Choose the highest `{end_lsn}.snap` by filename with `end_lsn <= target_lsn` (if any) and load it in bounded waves (32 MiB or 65,536 chunks), verifying CRCs, hashing keys, and inserting into disjoint `ShardedMap` slices in parallel while preserving exact sequential record order. If the selected snapshot is corrupt, recovery returns `Error::Corruption` immediately (it does not fall back to an older snapshot).
2. **WAL chain continuity:** Replay WAL files covering `cur_lsn` upward. Every WAL file in the recovery chain must begin at `begin_lsn <= cur_lsn` (no missing middle WAL), commits inside each file must increment `expected_file_lsn` strictly by 1 with no duplicates or skips, and a WAL file may not repeat a commit `>= snap_end_lsn` already applied from an earlier WAL. Under full verification (`verify`, `verify_with_config`, `verify_recoverable`), every snapshot and every retained WAL file is validated: consecutive WALs must satisfy `wal.begin_lsn == prev_wal_end_lsn` (no gaps or overlaps), retained WALs must start at `<= newest_snapshot.end_lsn` (older snapshots with `end_lsn < first_wal.begin_lsn` from an interrupted cleanup are still CRC-checked, ignored by `oldest_recoverable_lsn` / `open_at_lsn` / `open_truncate`, and removed on the next cleanup; multiple snapshots cannot exist with zero WALs), and the final WAL must end at `>= max_snapshot_end_lsn`.
3. **Bounded-memory parallel replay:** Committed chunks accumulate in a contiguous wave arena (flushed at 32 MiB or 65,536 chunks), and an uncommitted single-epoch batch caches up to 32 MiB or 65,536 chunks before spilling to two-pass replay. Once the commit validates, recovery seeks back to the first chunk and streams the batch in bounded waves. It rechecks frame headers, payload CRCs, the aggregate CRC and the commit offset. Writers and readers accumulate chunk counts and CRCs incrementally. Peak raw payload memory stays bounded (~64 MiB plus bounded per-chunk and 16-byte per-record index metadata for the active wave) regardless of database or epoch size. Set `Config::recovery_threads` to cap or disable (`1`) worker threads during recovery and verification.
4. **Torn tails (final WAL file only):**
   - On the final WAL file with `begin_lsn == cur_lsn`, a partial `< 32`-byte header that is all-zero or a valid v2 header prefix of the expected WAL `FileHeader`, or a `>= 32`-byte file that is entirely all-zero, is accepted (including by `verify`) and truncated to 0 bytes on writable `Database::open`. Non-prefix corrupt header bytes or non-zero bytes after an all-zero file header return `Error::Corruption`.
   - On `Database::open`, `open_at_lsn`, and `verify_recoverable`, any truncated, zero-filled, or CRC/chunk-mismatch uncommitted tail after `last_commit_off` on the **final** WAL file — including an out-of-order sector write where `Commit(E)` landed ahead of a zeroed or corrupt `DataChunk` header/payload of the same un-fsynced epoch `E` — is treated as a torn write **only if no valid `Commit` frame for a subsequent epoch (`lsn > expected_file_lsn`) appears later in that file** (a structurally valid `Commit` with non-contiguous `commit.lsn != expected_file_lsn` is always `Error::Corruption`). On writable `Database::open`, the tail is truncated back to `last_commit_off`, synced via `sync_file`, reported via `DbStats::torn_tail_bytes_truncated` / `torn_tail_reason`, and logged once (best-effort) to `stderr`. Note that `TornTailReason::UncommittedDataChunk` is expected after a crash or a clean close when unsynced write-ahead chunks were flushed to disk without a following `sync()`, and does not indicate data corruption.
   - Before accepting a final tail, recovery and both verification modes scan from the end of the last accepted commit (or the file header). A deletion can shift a later valid commit into an earlier chunk's declared payload, even when that payload appears truncated at EOF. A later commit makes this interior corruption. Recovery leaves the WAL intact.
   - `Database::verify` stays strict: it accepts clean EOF truncation or an all-zero trailing region, and rejects any non-zero trailing garbage or bad header/payload/commit CRC with `Error::Corruption`.
   - `Database::verify_recoverable` provides a read-only post-crash check: it validates every snapshot, every non-final WAL, and full below-snapshot WAL continuity strictly while applying the same final-WAL torn-tail rule as `Database::open`, returning `VerifyReport { loaded_lsn, torn_tail_bytes, torn_tail_reason }` without mutating files on disk.
   - Any corruption in an active recovery-chain non-final WAL or selected snapshot, any corruption in *any* snapshot or non-final WAL under `verify`/`verify_recoverable`, or any interior corruption followed by a later valid `Commit` frame always returns `Error::Corruption`. (`open`, `open_at_lsn`, and `open_truncate` skip reading superseded snapshots/WALs below the active chain and commits above `target_lsn`.)
5. **Rollback (`open_truncate`):** Runs `recover()` read-only (`truncate_tail = false`) up to `target_lsn`, then runs two-phase validate-then-delete in `discard_from`: scans and verifies exact truncation offsets for all kept WAL files (stopping immediately once `commit.lsn + 1 == target_lsn` so a torn tail above `target_lsn` never blocks rollback), unlinks snapshots with `end_lsn > target_lsn` (newest first, with `sync_dir`), unlinks WALs with `begin_lsn >= target_lsn` (newest first, with `sync_dir` — except `open_truncate(0)` keeps `0.log` and truncates it in place to 0 bytes so the directory never becomes empty mid-crash), and truncates + syncs every kept WAL file.
