# ramdb On-Disk Format (v1)

This document specifies the versioned v1 binary format used by `ramdb` for write-ahead logs (`.log`) and full snapshots (`.snap`). All multi-byte integers are little-endian. All checksums are CRC32C (Castagnoli, polynomial `0x82F63B78`).

> **Status:** Pre-1.0 format. Backward compatibility is not guaranteed until v1.0.

## Directory Layout

A `ramdb` directory contains:

| Filename | Role |
| --- | --- |
| `LOCK` | Advisory exclusive process lock (`flock(LOCK_EX \| LOCK_NB)`). |
| `{begin_lsn}.log` | Write-ahead log starting at inclusive `begin_lsn`. |
| `{end_lsn}.snap` | Full point-in-time snapshot representing all live items strictly below exclusive `end_lsn` (`end_lsn >= 1`). |
| `__{end_lsn}.snap.tmp` | Temporary staging file during snapshot creation; renamed atomically to `{end_lsn}.snap` after `fdatasync`. |

### Canonical Filename Rule

Only exact canonical base-10 filenames are recognized (`format!("{lsn}.log")`, `format!("{end_lsn}.snap")`). Non-canonical aliases with leading zeros (such as `00.log` or `01.snap`) and temporary files are ignored during recovery and verification.

## File Header (24 Bytes)

Every `.log` and `.snap` file starts with a 24-byte checksummed header:

```text
Offset  Size  Field        Description
------  ----  -----------  ----------------------------------------------------
0       8     magic        b"RAMDB\0\x01\0" (6-byte tag + u16 LE version 1)
8       1     file_kind    1 = Wal, 2 = Snapshot
9       3     reserved     Must be [0, 0, 0]
12      8     begin_lsn    WAL: starting LSN (must match filename); Snapshot: 0
20      4     header_crc   CRC32C of bytes [0..20]
```

Any mismatch in magic, `file_kind`, reserved bytes, `begin_lsn`, or `header_crc` is rejected as `Error::Corruption` (with the sole exception of a torn or zero-filled header in the final empty rollover WAL file; see [Recovery Rules](#recovery-and-torn-tail-rules)).

## Frame Stream

After the 24-byte `FileHeader`, a file contains a contiguous sequence of frames. Each frame begins with a 16-byte checksummed header followed immediately by `payload_len` payload bytes.

### Frame Header (16 Bytes)

```text
Offset  Size  Field        Description
------  ----  -----------  ----------------------------------------------------
0       1     frame_kind   1 = DataChunk, 2 = Commit
1       3     reserved     Must be [0, 0, 0]
4       4     payload_len  DataChunk: 1..=4 MiB; Commit: 16
8       4     payload_crc  CRC32C of the payload bytes
12      4     header_crc   CRC32C of bytes [0..12]
```

Checksumming the frame header independently allows recovery to detect length-field bitflips before allocating a payload buffer.

### `DataChunk` Payload (`frame_kind = 1`)

A `DataChunk` payload contains one or more packed records with no inter-record padding. Maximum chunk payload size is `MAX_CHUNK_BYTES = 4 MiB` (`4,194,304` bytes).

```text
Offset  Size      Field        Description
------  --------  -----------  ------------------------------------------------
0       1         record_kind  1 = Put, 2 = Remove
1       1         tag          Reserved 1-byte tag (0 in v1 plain API)
2       2         key_len      u16 LE, must be >= 1
4       4         val_len      u32 LE; must be 0 for Remove
8       key_len   key          Key bytes
8+k     val_len   val          Value bytes (omitted when val_len == 0)
```

Validation rules:
- Empty keys (`key_len == 0`) are invalid and rejected as `Error::Corruption`.
- `Remove` records are valid in WAL files only; a `Remove` record in a snapshot file is `Error::Corruption`.
- Every record must satisfy `24 + key_len + val_len <= max_item_bytes` and `8 + key_len + val_len <= MAX_CHUNK_BYTES`.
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
- In a snapshot file, there must be exactly one `Commit` frame at EOF with `lsn == filename end_lsn >= 1`.

## Durability Order

### WAL Commit (`sync()`)
1. Producers encode records into cache-padded write heads and compute `payload_crc` when sealing chunks (`wal_write_ahead_bytes` or during `sync()`).
2. The WAL writer thread emits `DataChunk` frames and the `Commit` frame via `writev(2)`.
3. The WAL writer calls `fdatasync(2)` on Linux (`fsync(2)` or `fcntl(F_FULLFSYNC)` on macOS).
4. Only after sync succeeds does `Database::sync()` advance `committed_lsn` in memory.
5. If the active WAL file reaches `wal_file_threshold`, the WAL writer creates `{synced_lsn}.log`, writes its 24-byte `FileHeader`, calls `sync_file` on the new file, and calls `sync_dir` on the database directory.

### Online Full Snapshot (`sync_and_snapshot()`)
1. `sync()` durably commits `end_lsn` and pins an MVCC `ReadView` at `end_lsn`.
2. Background thread `ramdb-snap` writes `__{end_lsn}.snap.tmp` (`FileHeader`, `DataChunk` frames of live items visible at `end_lsn`, `Commit` frame).
3. `ReadView` is dropped before flushing to disk.
4. `sync_file` on `__{end_lsn}.snap.tmp` → atomic `rename` to `{end_lsn}.snap` → `sync_dir` on the database directory.
5. Only after `sync_dir` succeeds does `max_snapshot_end_lsn` advance and obsolete file cleanup run (bounded by `min_retained_lsn`).

## Recovery and Torn-Tail Rules

On `Database::open` (and `open_at_lsn` / `open_truncate` / `verify`):

1. **Snapshot selection:** Choose the highest valid `{end_lsn}.snap` with `end_lsn <= target_lsn` (if any). Load it in bounded 32 MiB waves, verifying CRCs, hashing keys, and inserting into disjoint `ShardedMap` slices in parallel while preserving exact sequential record order.
2. **WAL chain continuity:** Replay WAL files covering `cur_lsn` upward. Every WAL file in the chain must begin at `begin_lsn <= cur_lsn` (no missing middle WAL), and commits inside each file must increment `expected_file_lsn` strictly by 1 with no duplicates or skips.
3. **Bounded-memory parallel replay:** Committed chunks accumulate in a contiguous wave arena (flushed at 32 MiB or 65,536 chunks), and an uncommitted single-epoch batch caches up to 32 MiB before spilling to two-pass offset replay (re-reading chunks from disk in 32 MiB waves and re-verifying CRC32C after `Commit` validates). Peak raw payload memory stays bounded (~64 MiB plus bounded per-chunk and 16-byte per-record index metadata for the active wave) regardless of database or epoch size. Set `Config::recovery_threads` to cap or disable (`1`) worker threads during recovery and verification.
4. **Torn tails (final WAL file only):**
   - A partial or all-zero `FileHeader` on a trailing empty rollover file (`begin_lsn == cur_lsn`) is accepted and truncated to 0 bytes on writable open.
   - On `Database::open` / `open_at_lsn` / `open_truncate`, any truncated, zero-filled, or CRC-mismatched uncommitted tail after `last_commit_off` on the **final** WAL file is treated as a torn write (such as unsynced write-ahead sectors or a commit frame split across a sector boundary) **only if no valid `Commit` frame appears later in that file**; on writable open it is truncated back to `last_commit_off` and synced via `sync_file`.
   - `Database::verify` stays strict: it accepts clean EOF truncation or an all-zero trailing region, and rejects any non-zero trailing garbage or bad header/payload/commit CRC with `Error::Corruption`.
   - `Database::verify_recoverable` provides a read-only post-crash check: it validates every snapshot, every non-final WAL, and below-snapshot continuity strictly while applying the same final-WAL torn-tail rule as `Database::open`, returning `VerifyReport { loaded_lsn, torn_tail_bytes, torn_tail_reason }` without mutating files on disk.
   - Any corruption in a non-final WAL file, any snapshot file, or any interior corruption followed by a later valid `Commit` frame always returns `Error::Corruption`.
5. **Rollback (`open_truncate`):** Two-phase validate-then-delete. Computes and verifies exact truncation offsets for all kept WAL files (stopping immediately once `commit.lsn + 1 == target_lsn` so a torn tail above `target_lsn` never blocks rollback) before unlinking newer snapshots (newest first), unlinking newer WALs (newest first), and truncating + syncing every kept WAL file.
