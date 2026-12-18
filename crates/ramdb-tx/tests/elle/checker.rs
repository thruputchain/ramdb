//! Self-contained Elle list-append strict-serializability checker.
//!
//! Checks a transaction history `H` over append-only list keys with globally unique non-zero
//! `u64` append IDs for:
//! - Structural history validity (unique IDs, monotonic timestamps, no missing observations on
//!   committed/indeterminate ops, trailing-only unexecuted suffixes on aborted txs)
//! - Internal consistency (`G-internal`: repeatable reads, read-your-own-writes, no future
//!   self-reads, intra-tx multi-append ordering)
//! - Value integrity (known append IDs, matching key, no duplicates)
//! - `G1a` (aborted reads), `G1b` (intermediate reads), and prefix compatibility
//!   (`IncompatibleOrders`). Because `ramdb-tx` pins a committed snapshot for every `Tx`, these
//!   checks intentionally cover completed external reads of aborted transactions too (stronger
//!   than standard Elle, which restricts `G1a`/`G1b` to committed readers); anomaly variants carry
//!   the reader's [`Outcome`] when applicable.
//! - Atomicity (`MissingAckedWrite`, `PartialCommit`, `G0` dirty-write interleaving)
//! - Exact RMW pre-reads (`StaleRmwRead`) for committed KV list appends
//! - Strict serializability (`DSG = ww ∪ wr ∪ rw ∪ rt` acyclicity via iterative Tarjan SCC and
//!   bounded BFS short-cycle witness extraction, using exact transitive reduction of real-time
//!   order)

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    /// Explicit read of `key`. `observed` is `Some(list)` once the read succeeded, or `None` if
    /// an aborted transaction stopped before reaching this operation.
    Read {
        key: usize,
        observed: Option<Vec<u64>>,
    },
    /// Append globally unique non-zero `val` to `key`.
    /// `observed_before` records the underlying KV `get(key)` prefix read right before `put`,
    /// or `None` if an aborted transaction stopped before reading `key` for this append.
    Append {
        key: usize,
        val: u64,
        observed_before: Option<Vec<u64>>,
    },
}

impl Op {
    fn key(&self) -> usize {
        match self {
            Self::Read { key, .. } | Self::Append { key, .. } => *key,
        }
    }

    fn has_observation(&self) -> bool {
        match self {
            Self::Read { observed, .. } => observed.is_some(),
            Self::Append {
                observed_before, ..
            } => observed_before.is_some(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// `commit()` returned `Ok(_)`.
    Ok,
    /// Transaction definitively did not commit (`Conflict`, `SnapshotExpired`, `Overloaded`,
    /// `ReadIo`, pre-batch `EnginePoisoned`, or dropped before commit).
    Abort,
    /// `commit()` returned `TxError::CommitUnknown(_)`; transaction may or may not have committed.
    /// Must have `complete_ts == None` (extends to `+∞`, receiving incoming `rt` edges only).
    Indeterminate,
}

#[derive(Clone, Debug)]
pub struct TxRecord {
    pub id: usize,
    pub invoke_ts: u64,
    pub complete_ts: Option<u64>,
    pub ops: Vec<Op>,
    pub outcome: Outcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EdgeKind {
    Ww(usize),
    Wr(usize),
    Rw(usize),
    Rt,
}

impl fmt::Display for EdgeKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ww(k) => write!(f, "ww(k{k})"),
            Self::Wr(k) => write!(f, "wr(k{k})"),
            Self::Rw(k) => write!(f, "rw(k{k})"),
            Self::Rt => write!(f, "rt"),
        }
    }
}

fn fmt_reader(f: &mut fmt::Formatter<'_>, tx_id: Option<usize>) -> fmt::Result {
    match tx_id {
        Some(id) => write!(f, "tx {id}"),
        None => write!(f, "final_state"),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Anomaly {
    InvalidHistory(String),
    UnknownValue {
        tx_id: Option<usize>,
        key: usize,
        val: u64,
    },
    CrossKeyValue {
        tx_id: Option<usize>,
        read_key: usize,
        val: u64,
        writer_key: usize,
    },
    DuplicateElement {
        tx_id: Option<usize>,
        key: usize,
        val: u64,
    },
    InternalConsistency {
        tx_id: usize,
        key: usize,
        detail: String,
    },
    AbortedRead {
        reader_tx: Option<usize>,
        reader_outcome: Option<Outcome>,
        aborted_tx: usize,
        key: usize,
        val: u64,
    },
    IntermediateRead {
        reader_tx: usize,
        reader_outcome: Outcome,
        writer_tx: usize,
        key: usize,
        val: u64,
    },
    MissingAckedWrite {
        tx_id: usize,
        key: usize,
        val: u64,
    },
    PartialCommit {
        tx_id: usize,
        detail: String,
    },
    IncompatibleOrders {
        key: usize,
        shorter: Vec<u64>,
        longer: Vec<u64>,
    },
    DirtyWriteInterleave {
        key: usize,
        tx_id: usize,
        detail: String,
    },
    StaleRmwRead {
        tx_id: usize,
        key: usize,
        val: u64,
        observed_before: Vec<u64>,
        expected_before: Vec<u64>,
    },
    Cycle {
        /// Directed cycle: `(from_tx, edge_kind, to_tx)` where the last `to_tx` equals the first `from_tx`.
        steps: Vec<(usize, EdgeKind, usize)>,
    },
}

impl fmt::Display for Anomaly {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidHistory(msg) => write!(f, "invalid history: {msg}"),
            Self::UnknownValue { tx_id, key, val } => {
                write!(f, "unknown value {val} read by ")?;
                fmt_reader(f, *tx_id)?;
                write!(f, " on k{key}")
            }
            Self::CrossKeyValue {
                tx_id,
                read_key,
                val,
                writer_key,
            } => {
                write!(
                    f,
                    "cross-key value {val} (written to k{writer_key}) read by "
                )?;
                fmt_reader(f, *tx_id)?;
                write!(f, " on k{read_key}")
            }
            Self::DuplicateElement { tx_id, key, val } => {
                write!(f, "duplicate element {val} read by ")?;
                fmt_reader(f, *tx_id)?;
                write!(f, " on k{key}")
            }
            Self::InternalConsistency { tx_id, key, detail } => {
                write!(
                    f,
                    "internal consistency violation in tx {tx_id} on k{key}: {detail}"
                )
            }
            Self::AbortedRead {
                reader_tx,
                reader_outcome,
                aborted_tx,
                key,
                val,
            } => {
                write!(f, "G1a aborted read: ")?;
                fmt_reader(f, *reader_tx)?;
                if let Some(o) = reader_outcome {
                    write!(f, " ({o:?})")?;
                }
                write!(f, " read val {val} on k{key} from aborted tx {aborted_tx}")
            }
            Self::IntermediateRead {
                reader_tx,
                reader_outcome,
                writer_tx,
                key,
                val,
            } => write!(
                f,
                "G1b intermediate read: tx {reader_tx} ({reader_outcome:?}) read intermediate val {val} on k{key} from tx {writer_tx}"
            ),
            Self::MissingAckedWrite { tx_id, key, val } => {
                write!(
                    f,
                    "missing acked write: tx {tx_id} append val {val} on k{key} absent from final state"
                )
            }
            Self::PartialCommit { tx_id, detail } => {
                write!(f, "partial commit for tx {tx_id}: {detail}")
            }
            Self::IncompatibleOrders {
                key,
                shorter,
                longer,
            } => write!(
                f,
                "incompatible prefix orders on k{key}: {shorter:?} is not a prefix of {longer:?}"
            ),
            Self::DirtyWriteInterleave { key, tx_id, detail } => {
                write!(
                    f,
                    "G0 dirty write interleave on k{key} for tx {tx_id}: {detail}"
                )
            }
            Self::StaleRmwRead {
                tx_id,
                key,
                val,
                observed_before,
                expected_before,
            } => write!(
                f,
                "stale RMW read in tx {tx_id} appending {val} to k{key}: read {observed_before:?}, expected {expected_before:?}"
            ),
            Self::Cycle { steps } => {
                write!(f, "strict-serializability cycle ({} edges): ", steps.len())?;
                for (i, (from, kind, to)) in steps.iter().enumerate() {
                    if i > 0 {
                        write!(f, " -> ")?;
                    }
                    write!(f, "T{from} --{kind}--> T{to}")?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct CheckSummary {
    pub committed_txs: usize,
    pub aborted_txs: usize,
    pub indeterminate_committed: usize,
    pub indeterminate_aborted: usize,
    pub ww_edges: usize,
    pub wr_edges: usize,
    pub rw_edges: usize,
    pub rt_edges: usize,
}

#[derive(Clone, Copy, Debug)]
struct AppendMeta {
    tx_idx: usize,
    tx_id: usize,
    key: usize,
    /// Ordinal among this transaction's appends to `key` (`0..count_for_key`).
    key_pos: usize,
    /// Total appends this transaction makes to `key`.
    key_total: usize,
}

/// Record one observed read (from `Op::Read` or `Op::Append`'s underlying pre-read) for `tx`,
/// checking value integrity and `G-internal` (repeatable read, RYOW, and no own future reads).
#[allow(clippy::too_many_arguments)]
fn record_observation(
    tx_idx: usize,
    tx: &TxRecord,
    key: usize,
    obs: &[u64],
    label: &str,
    val_meta: &HashMap<u64, AppendMeta>,
    local_view: &mut BTreeMap<usize, Vec<u64>>,
    local_has_appended: &BTreeSet<usize>,
    first_ext_read: &mut BTreeMap<usize, Vec<u64>>,
    externally_observed_vals: &mut HashMap<u64, (usize, Outcome, usize)>,
) -> Result<(), Anomaly> {
    validate_observed_list(Some(tx.id), key, obs, val_meta)?;
    if local_has_appended.contains(&key) {
        let expected = local_view.get(&key).unwrap();
        if obs != expected.as_slice() {
            return Err(Anomaly::InternalConsistency {
                tx_id: tx.id,
                key,
                detail: format!("{label} RYOW mismatch: read {obs:?}, expected {expected:?}"),
            });
        }
    } else if let Some(prev) = local_view.get(&key) {
        if obs != prev.as_slice() {
            return Err(Anomaly::InternalConsistency {
                tx_id: tx.id,
                key,
                detail: format!(
                    "{label} non-repeatable read: read {obs:?}, previous read {prev:?}"
                ),
            });
        }
    } else {
        // First external observation of `key` by `tx`: cannot contain any of `tx`'s own future appends.
        for &v in obs {
            let m = val_meta[&v];
            if m.tx_idx == tx_idx {
                return Err(Anomaly::InternalConsistency {
                    tx_id: tx.id,
                    key,
                    detail: format!("{label} observed own future append {v}"),
                });
            }
            externally_observed_vals
                .entry(v)
                .or_insert((tx.id, tx.outcome, key));
        }
        first_ext_read.insert(key, obs.to_vec());
        local_view.insert(key, obs.to_vec());
    }
    Ok(())
}

/// Verify strict serializability of an Elle list-append history `history` against `final_state`
/// (a full read-only scan of all keys `0..num_keys` taken after all workload transactions
/// completed; callers should also include that final scan as a timed read-only transaction in
/// `history` when checking real-time visibility of final state).
pub fn check_strict_serializable(
    num_keys: usize,
    history: &[TxRecord],
    final_state: &[Vec<u64>],
) -> Result<CheckSummary, Anomaly> {
    if final_state.len() != num_keys {
        return Err(Anomaly::InvalidHistory(format!(
            "final_state len {} != num_keys {num_keys}",
            final_state.len()
        )));
    }

    // Index transactions, validate structural invariants, and index all generated append values.
    let mut tx_id_seen = BTreeSet::new();
    let mut val_meta: HashMap<u64, AppendMeta> = HashMap::new();
    let mut tx_appends: Vec<Vec<(usize, u64)>> = vec![Vec::new(); history.len()];
    // Per `(tx_idx, key)` ordered list of appended values by that tx.
    let mut tx_key_appends: Vec<BTreeMap<usize, Vec<u64>>> = vec![BTreeMap::new(); history.len()];

    for (tx_idx, tx) in history.iter().enumerate() {
        if !tx_id_seen.insert(tx.id) {
            return Err(Anomaly::InvalidHistory(format!(
                "duplicate tx id {}",
                tx.id
            )));
        }
        match (tx.outcome, tx.complete_ts) {
            (Outcome::Indeterminate, Some(c)) => {
                return Err(Anomaly::InvalidHistory(format!(
                    "indeterminate tx {} must have complete_ts=None, got Some({c})",
                    tx.id
                )));
            }
            (Outcome::Ok | Outcome::Abort, None) => {
                return Err(Anomaly::InvalidHistory(format!(
                    "non-indeterminate tx {} ({:?}) missing complete_ts",
                    tx.id, tx.outcome
                )));
            }
            (_, Some(c)) if c <= tx.invoke_ts => {
                return Err(Anomaly::InvalidHistory(format!(
                    "tx {} has complete_ts {c} <= invoke_ts {}",
                    tx.id, tx.invoke_ts
                )));
            }
            _ => {}
        }

        let mut saw_unexecuted = false;
        for (op_idx, op) in tx.ops.iter().enumerate() {
            let key = op.key();
            if key >= num_keys {
                return Err(Anomaly::InvalidHistory(format!(
                    "tx {} references out-of-range key {key} >= {num_keys}",
                    tx.id
                )));
            }
            if op.has_observation() {
                if saw_unexecuted {
                    return Err(Anomaly::InvalidHistory(format!(
                        "tx {} has executed op at index {op_idx} after an unexecuted (None) op",
                        tx.id
                    )));
                }
            } else {
                if tx.outcome != Outcome::Abort {
                    return Err(Anomaly::InvalidHistory(format!(
                        "tx {} ({:?}) has missing observation at op index {op_idx}",
                        tx.id, tx.outcome
                    )));
                }
                saw_unexecuted = true;
            }
            if let Op::Append { key, val, .. } = *op {
                if val == 0 {
                    return Err(Anomaly::InvalidHistory(format!(
                        "tx {} appended reserved value 0 on k{key}",
                        tx.id
                    )));
                }
                tx_appends[tx_idx].push((key, val));
                tx_key_appends[tx_idx].entry(key).or_default().push(val);
            }
        }

        for (&key, vals) in &tx_key_appends[tx_idx] {
            let total = vals.len();
            for (pos, &val) in vals.iter().enumerate() {
                let prev = val_meta.insert(
                    val,
                    AppendMeta {
                        tx_idx,
                        tx_id: tx.id,
                        key,
                        key_pos: pos,
                        key_total: total,
                    },
                );
                if prev.is_some() {
                    return Err(Anomaly::InvalidHistory(format!(
                        "duplicate append value {val} generated in history"
                    )));
                }
            }
        }
    }

    // Validate final_state integrity and index `val -> position in final_state[key]`.
    let mut final_pos: HashMap<u64, (usize, usize)> = HashMap::new();
    for (key, list) in final_state.iter().enumerate() {
        let mut seen = BTreeSet::new();
        for (idx, &val) in list.iter().enumerate() {
            if !seen.insert(val) {
                return Err(Anomaly::DuplicateElement {
                    tx_id: None,
                    key,
                    val,
                });
            }
            let Some(meta) = val_meta.get(&val) else {
                return Err(Anomaly::UnknownValue {
                    tx_id: None,
                    key,
                    val,
                });
            };
            if meta.key != key {
                return Err(Anomaly::CrossKeyValue {
                    tx_id: None,
                    read_key: key,
                    val,
                    writer_key: meta.key,
                });
            }
            if history[meta.tx_idx].outcome == Outcome::Abort {
                return Err(Anomaly::AbortedRead {
                    reader_tx: None,
                    reader_outcome: None,
                    aborted_tx: meta.tx_id,
                    key,
                    val,
                });
            }
            final_pos.insert(val, (key, idx));
        }
    }

    // Step 1: Per-tx internal consistency (G-internal) and extraction of first external
    // observations per `(tx_idx, key)`.
    // An aborted/indeterminate tx may legally read its own buffered writes before failing,
    // so only observations BEFORE the tx's first append to `key` are external observations.
    let mut first_ext_read: Vec<BTreeMap<usize, Vec<u64>>> = vec![BTreeMap::new(); history.len()];
    // Track all values observed externally by any tx: `val -> (reader_tx_id, reader_outcome, key)`.
    let mut externally_observed_vals: HashMap<u64, (usize, Outcome, usize)> = HashMap::new();

    for (tx_idx, tx) in history.iter().enumerate() {
        let mut local_view: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
        let mut local_has_appended: BTreeSet<usize> = BTreeSet::new();

        for op in &tx.ops {
            match op {
                Op::Read {
                    key,
                    observed: Some(obs),
                } => {
                    record_observation(
                        tx_idx,
                        tx,
                        *key,
                        obs,
                        "read",
                        &val_meta,
                        &mut local_view,
                        &local_has_appended,
                        &mut first_ext_read[tx_idx],
                        &mut externally_observed_vals,
                    )?;
                }
                Op::Append {
                    key,
                    val,
                    observed_before: Some(obs),
                } => {
                    record_observation(
                        tx_idx,
                        tx,
                        *key,
                        obs,
                        &format!("append({val}) pre-read"),
                        &val_meta,
                        &mut local_view,
                        &local_has_appended,
                        &mut first_ext_read[tx_idx],
                        &mut externally_observed_vals,
                    )?;
                    local_view.get_mut(key).unwrap().push(*val);
                    local_has_appended.insert(*key);
                }
                Op::Read { observed: None, .. }
                | Op::Append {
                    observed_before: None,
                    ..
                } => {
                    // Validated above to be a trailing suffix on `Outcome::Abort` only.
                    break;
                }
            }
        }
    }

    // Step 2: Classify committed vs. aborted transactions and check G1a, atomicity, and G1b.
    let mut is_committed = vec![false; history.len()];
    let mut aborted_txs = 0usize;
    let mut indeterminate_committed = 0usize;
    let mut indeterminate_aborted = 0usize;

    for (tx_idx, tx) in history.iter().enumerate() {
        let appends = &tx_appends[tx_idx];
        match tx.outcome {
            Outcome::Ok => {
                for &(key, val) in appends {
                    if !final_pos.contains_key(&val) {
                        return Err(Anomaly::MissingAckedWrite {
                            tx_id: tx.id,
                            key,
                            val,
                        });
                    }
                }
                is_committed[tx_idx] = true;
            }
            Outcome::Abort => {
                for &(key, val) in appends {
                    if let Some(&(reader_tx, reader_outcome, _)) =
                        externally_observed_vals.get(&val)
                    {
                        return Err(Anomaly::AbortedRead {
                            reader_tx: Some(reader_tx),
                            reader_outcome: Some(reader_outcome),
                            aborted_tx: tx.id,
                            key,
                            val,
                        });
                    }
                }
                aborted_txs += 1;
            }
            Outcome::Indeterminate => {
                if appends.is_empty() {
                    // Read-only indeterminate tx has no durable side effects to resolve; exclude
                    // from committed vertex set (external observations were still checked above).
                    indeterminate_aborted += 1;
                    continue;
                }
                let present_count = appends
                    .iter()
                    .filter(|&&(_, v)| final_pos.contains_key(&v))
                    .count();
                if present_count == appends.len() {
                    is_committed[tx_idx] = true;
                    indeterminate_committed += 1;
                } else if present_count == 0 {
                    // Must not have been transiently visible to any external transaction either.
                    for &(key, val) in appends {
                        if let Some(&(reader_tx, reader_outcome, _)) =
                            externally_observed_vals.get(&val)
                        {
                            return Err(Anomaly::PartialCommit {
                                tx_id: tx.id,
                                detail: format!(
                                    "append val {val} on k{key} was observed by tx {reader_tx} ({reader_outcome:?}) but absent from final state"
                                ),
                            });
                        }
                    }
                    indeterminate_aborted += 1;
                } else {
                    return Err(Anomaly::PartialCommit {
                        tx_id: tx.id,
                        detail: format!(
                            "{present_count}/{} appends present in final state",
                            appends.len()
                        ),
                    });
                }
            }
        }
    }

    // Check external observations for G1b (intermediate reads of multi-append txs) and prefix
    // compatibility with `final_state`.
    for (tx_idx, ext_reads) in first_ext_read.iter().enumerate() {
        let reader_tx = history[tx_idx].id;
        let reader_outcome = history[tx_idx].outcome;
        for (&key, obs) in ext_reads {
            if let Some(&last_val) = obs.last() {
                let m = val_meta[&last_val];
                if m.key_pos + 1 < m.key_total {
                    return Err(Anomaly::IntermediateRead {
                        reader_tx,
                        reader_outcome,
                        writer_tx: m.tx_id,
                        key,
                        val: last_val,
                    });
                }
            }
            let full = &final_state[key];
            if obs.len() > full.len() || full[..obs.len()] != obs[..] {
                let (shorter, longer) = if obs.len() <= full.len() {
                    (obs.clone(), full.clone())
                } else {
                    (full.clone(), obs.clone())
                };
                return Err(Anomaly::IncompatibleOrders {
                    key,
                    shorter,
                    longer,
                });
            }
        }
    }

    // Step 3: Validate contiguous, in-order multi-appends (G0 vs. intra-tx reorder), exact RMW
    // pre-reads for committed appends, and reconstruct total write order `writers[key]` per key.
    let mut writers: Vec<Vec<usize>> = vec![Vec::new(); num_keys];
    for (key, full) in final_state.iter().enumerate() {
        let mut i = 0;
        let mut seen_tx_on_key = BTreeSet::new();
        while i < full.len() {
            let first_val = full[i];
            let m = val_meta[&first_val];
            debug_assert!(is_committed[m.tx_idx]);
            if !seen_tx_on_key.insert(m.tx_idx) {
                return Err(Anomaly::DirtyWriteInterleave {
                    key,
                    tx_id: m.tx_id,
                    detail: format!("non-contiguous appends for tx {} on k{key}", m.tx_id),
                });
            }
            let expected_vals = &tx_key_appends[m.tx_idx][&key];
            let end = i + expected_vals.len();
            if end > full.len() || full[i..end] != expected_vals[..] {
                let actual_slice = &full[i..full.len().min(end)];
                let has_other_writer = actual_slice.iter().any(|v| val_meta[v].tx_idx != m.tx_idx);
                if has_other_writer || end > full.len() {
                    return Err(Anomaly::DirtyWriteInterleave {
                        key,
                        tx_id: m.tx_id,
                        detail: format!(
                            "expected contiguous slice {expected_vals:?} at offset {i}, found {actual_slice:?}"
                        ),
                    });
                }
                return Err(Anomaly::InternalConsistency {
                    tx_id: m.tx_id,
                    key,
                    detail: format!(
                        "intra-tx appends reordered in final_state at offset {i}: expected {expected_vals:?}, found {actual_slice:?}"
                    ),
                });
            }
            writers[key].push(m.tx_idx);
            i = end;
        }
    }

    // Verify every committed append's underlying `observed_before` exactly matches the prefix
    // immediately preceding that value in `final_state[key]`.
    for (tx_idx, tx) in history.iter().enumerate() {
        if !is_committed[tx_idx] {
            continue;
        }
        for op in &tx.ops {
            if let Op::Append {
                key,
                val,
                observed_before: Some(obs),
            } = op
            {
                let &(pos_key, idx) = final_pos.get(val).expect("committed append in final_pos");
                debug_assert_eq!(pos_key, *key);
                let expected_before = &final_state[*key][..idx];
                if obs.as_slice() != expected_before {
                    return Err(Anomaly::StaleRmwRead {
                        tx_id: tx.id,
                        key: *key,
                        val: *val,
                        observed_before: obs.clone(),
                        expected_before: expected_before.to_vec(),
                    });
                }
            }
        }
    }

    // Step 4: Build DSG = (V, E) over committed transactions `V`.
    let committed_indices: Vec<usize> = (0..history.len()).filter(|&i| is_committed[i]).collect();
    let mut node_of_tx: Vec<Option<usize>> = vec![None; history.len()];
    for (node, &tx_idx) in committed_indices.iter().enumerate() {
        node_of_tx[tx_idx] = Some(node);
    }
    let n = committed_indices.len();
    let mut adj: Vec<Vec<(usize, EdgeKind)>> = vec![Vec::new(); n];
    let mut ww_edges = 0usize;
    let mut wr_edges = 0usize;
    let mut rw_edges = 0usize;
    let mut rt_edges = 0usize;

    // 4a. `ww` edges from exact version order per key.
    for (key, key_writers) in writers.iter().enumerate() {
        for pair in key_writers.windows(2) {
            let u = node_of_tx[pair[0]].unwrap();
            let v = node_of_tx[pair[1]].unwrap();
            adj[u].push((v, EdgeKind::Ww(key)));
            ww_edges += 1;
        }
    }

    // 4b. `wr` and `rw` edges from every committed tx's first external read per key.
    for (u, &tx_idx) in committed_indices.iter().enumerate() {
        for (&key, obs) in &first_ext_read[tx_idx] {
            if let Some(&last_val) = obs.last() {
                let w_tx_idx = val_meta[&last_val].tx_idx;
                if w_tx_idx != tx_idx {
                    let w_node = node_of_tx[w_tx_idx].unwrap();
                    adj[w_node].push((u, EdgeKind::Wr(key)));
                    wr_edges += 1;
                }
            }
            let full = &final_state[key];
            if obs.len() < full.len() {
                let next_val = full[obs.len()];
                let next_tx_idx = val_meta[&next_val].tx_idx;
                if next_tx_idx != tx_idx {
                    let next_node = node_of_tx[next_tx_idx].unwrap();
                    adj[u].push((next_node, EdgeKind::Rw(key)));
                    rw_edges += 1;
                }
            }
        }
    }

    // 4c. `rt` edges via exact transitive-reduction event sweep over committed vertices `V`.
    // Load-bearing sort order: `Invoke` MUST sort before `Complete` at equal timestamps.
    // Example: T0 [0..1], T1 [2..3], T2 [3..4]. At ts=3, processing `Invoke(T2)` before
    // `Complete(T1)` emits `T0 --rt--> T2` before `Complete(T1)` evicts T0 (`1 < 2`); reversing
    // the order would evict T0 first and then skip `T1 --rt--> T2` (`3 < 3` is false), losing
    // `T0 <rt T2`.
    #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    enum EventKind {
        Invoke,
        Complete,
    }
    let mut events: Vec<(u64, EventKind, usize)> = Vec::with_capacity(n * 2);
    for (u, &tx_idx) in committed_indices.iter().enumerate() {
        events.push((history[tx_idx].invoke_ts, EventKind::Invoke, u));
        if let Some(c) = history[tx_idx].complete_ts {
            events.push((c, EventKind::Complete, u));
        }
    }
    events.sort_unstable();

    let mut frontier: Vec<usize> = Vec::new();
    for (_ts, kind, u) in events {
        match kind {
            EventKind::Invoke => {
                let u_inv = history[committed_indices[u]].invoke_ts;
                for &prev in &frontier {
                    let prev_comp = history[committed_indices[prev]].complete_ts.unwrap();
                    if prev != u && prev_comp < u_inv {
                        adj[prev].push((u, EdgeKind::Rt));
                        rt_edges += 1;
                    }
                }
            }
            EventKind::Complete => {
                let u_inv = history[committed_indices[u]].invoke_ts;
                frontier.retain(|&prev| {
                    let prev_comp = history[committed_indices[prev]].complete_ts.unwrap();
                    prev_comp >= u_inv
                });
                frontier.push(u);
            }
        }
    }

    // Step 5: Iterative Tarjan SCC + bounded short witness cycle extraction.
    if let Some(cycle_nodes) = find_short_cycle(&adj) {
        let steps = cycle_nodes
            .into_iter()
            .map(|(u, kind, v)| {
                (
                    history[committed_indices[u]].id,
                    kind,
                    history[committed_indices[v]].id,
                )
            })
            .collect();
        return Err(Anomaly::Cycle { steps });
    }

    Ok(CheckSummary {
        committed_txs: n,
        aborted_txs,
        indeterminate_committed,
        indeterminate_aborted,
        ww_edges,
        wr_edges,
        rw_edges,
        rt_edges,
    })
}

fn validate_observed_list(
    tx_id: Option<usize>,
    key: usize,
    obs: &[u64],
    val_meta: &HashMap<u64, AppendMeta>,
) -> Result<(), Anomaly> {
    let mut seen = BTreeSet::new();
    for &val in obs {
        if !seen.insert(val) {
            return Err(Anomaly::DuplicateElement { tx_id, key, val });
        }
        let Some(meta) = val_meta.get(&val) else {
            return Err(Anomaly::UnknownValue { tx_id, key, val });
        };
        if meta.key != key {
            return Err(Anomaly::CrossKeyValue {
                tx_id,
                read_key: key,
                val,
                writer_key: meta.key,
            });
        }
    }
    Ok(())
}

/// Detect any directed cycle in `adj` via iterative Tarjan SCC and extract a short witness cycle
/// (bounded BFS from up to 32 vertices inside the first cyclic SCC).
fn find_short_cycle(adj: &[Vec<(usize, EdgeKind)>]) -> Option<Vec<(usize, EdgeKind, usize)>> {
    let n = adj.len();
    // Check self-loops first.
    for (u, edges) in adj.iter().enumerate() {
        for &(v, kind) in edges {
            if u == v {
                return Some(vec![(u, kind, v)]);
            }
        }
    }

    // Iterative Tarjan SCC.
    let mut index_counter = 0usize;
    let mut indices = vec![usize::MAX; n];
    let mut lowlink = vec![0usize; n];
    let mut on_stack = vec![false; n];
    let mut tarjan_stack: Vec<usize> = Vec::new();
    let mut call_stack: Vec<(usize, usize)> = Vec::new();
    let mut cyclic_scc: Option<Vec<usize>> = None;

    for start in 0..n {
        if indices[start] != usize::MAX {
            continue;
        }
        indices[start] = index_counter;
        lowlink[start] = index_counter;
        index_counter += 1;
        tarjan_stack.push(start);
        on_stack[start] = true;
        call_stack.push((start, 0));

        while let Some((u, edge_i)) = call_stack.pop() {
            if edge_i < adj[u].len() {
                call_stack.push((u, edge_i + 1));
                let (v, _) = adj[u][edge_i];
                if indices[v] == usize::MAX {
                    indices[v] = index_counter;
                    lowlink[v] = index_counter;
                    index_counter += 1;
                    tarjan_stack.push(v);
                    on_stack[v] = true;
                    call_stack.push((v, 0));
                } else if on_stack[v] {
                    lowlink[u] = lowlink[u].min(indices[v]);
                }
            } else {
                if let Some(&(parent, _)) = call_stack.last() {
                    lowlink[parent] = lowlink[parent].min(lowlink[u]);
                }
                if lowlink[u] == indices[u] {
                    let mut comp = Vec::new();
                    while let Some(w) = tarjan_stack.pop() {
                        on_stack[w] = false;
                        comp.push(w);
                        if w == u {
                            break;
                        }
                    }
                    if comp.len() >= 2 {
                        cyclic_scc = Some(comp);
                        break;
                    }
                }
            }
        }
        if cyclic_scc.is_some() {
            break;
        }
    }

    let comp = cyclic_scc?;
    let in_comp: BTreeSet<usize> = comp.iter().copied().collect();

    // Bounded BFS from up to 32 vertices inside `comp` to extract a short witness cycle.
    let mut best: Option<Vec<(usize, EdgeKind, usize)>> = None;
    for &src in comp.iter().take(32) {
        let mut parent: HashMap<usize, (usize, EdgeKind)> = HashMap::new();
        let mut q = VecDeque::new();
        for &(next, kind) in &adj[src] {
            if !in_comp.contains(&next) {
                continue;
            }
            if let std::collections::hash_map::Entry::Vacant(e) = parent.entry(next) {
                e.insert((src, kind));
                q.push_back(next);
            }
        }
        let mut found: Option<(usize, EdgeKind)> = None;
        while let Some(u) = q.pop_front() {
            for &(v, kind) in &adj[u] {
                if !in_comp.contains(&v) {
                    continue;
                }
                if v == src {
                    found = Some((u, kind));
                    break;
                }
                if let std::collections::hash_map::Entry::Vacant(e) = parent.entry(v) {
                    e.insert((u, kind));
                    q.push_back(v);
                }
            }
            if found.is_some() {
                break;
            }
        }
        if let Some((last_u, last_kind)) = found {
            let mut path = vec![(last_u, last_kind, src)];
            let mut cur = last_u;
            while cur != src {
                let (p, k) = parent[&cur];
                path.push((p, k, cur));
                cur = p;
            }
            path.reverse();
            if best.as_ref().is_none_or(|b| path.len() < b.len()) {
                best = Some(path);
            }
        }
    }
    best
}

pub fn format_history_summary(history: &[TxRecord], final_state: &[Vec<u64>]) -> String {
    let mut out = String::new();
    out.push_str(&format!("final_state ({} keys):\n", final_state.len()));
    for (k, list) in final_state.iter().enumerate() {
        out.push_str(&format!("  k{k}: {list:?}\n"));
    }
    out.push_str(&format!("history ({} txs):\n", history.len()));
    for tx in history {
        out.push_str(&format!(
            "  T{} [{}..{:?}] {:?}: {:?}\n",
            tx.id, tx.invoke_ts, tx.complete_ts, tx.outcome, tx.ops
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok_tx(id: usize, inv: u64, comp: u64, ops: Vec<Op>) -> TxRecord {
        TxRecord {
            id,
            invoke_ts: inv,
            complete_ts: Some(comp),
            ops,
            outcome: Outcome::Ok,
        }
    }

    fn abort_tx(id: usize, inv: u64, comp: u64, ops: Vec<Op>) -> TxRecord {
        TxRecord {
            id,
            invoke_ts: inv,
            complete_ts: Some(comp),
            ops,
            outcome: Outcome::Abort,
        }
    }

    fn indet_tx(id: usize, inv: u64, ops: Vec<Op>) -> TxRecord {
        TxRecord {
            id,
            invoke_ts: inv,
            complete_ts: None,
            ops,
            outcome: Outcome::Indeterminate,
        }
    }

    #[test]
    fn positive_aborted_ryow_and_overlapping_stale_snapshot_and_committed_unknown() {
        let history = vec![
            ok_tx(
                1,
                1,
                2,
                vec![Op::Append {
                    key: 0,
                    val: 1,
                    observed_before: Some(vec![]),
                }],
            ),
            ok_tx(
                2,
                1,
                4,
                vec![Op::Read {
                    key: 0,
                    observed: Some(vec![]),
                }],
            ),
            abort_tx(
                3,
                3,
                6,
                vec![
                    Op::Append {
                        key: 0,
                        val: 2,
                        observed_before: Some(vec![1]),
                    },
                    Op::Read {
                        key: 0,
                        observed: Some(vec![1, 2]),
                    },
                    Op::Read {
                        key: 1,
                        observed: None,
                    },
                ],
            ),
            indet_tx(
                4,
                5,
                vec![
                    Op::Append {
                        key: 0,
                        val: 3,
                        observed_before: Some(vec![1]),
                    },
                    Op::Append {
                        key: 1,
                        val: 4,
                        observed_before: Some(vec![]),
                    },
                ],
            ),
            ok_tx(
                5,
                7,
                8,
                vec![
                    Op::Read {
                        key: 0,
                        observed: Some(vec![1, 3]),
                    },
                    Op::Read {
                        key: 1,
                        observed: Some(vec![4]),
                    },
                ],
            ),
        ];
        let final_state = vec![vec![1, 3], vec![4]];
        let summary =
            check_strict_serializable(2, &history, &final_state).expect("valid history must pass");
        assert_eq!(summary.committed_txs, 4);
        assert_eq!(summary.aborted_txs, 1);
        assert_eq!(summary.indeterminate_committed, 1);
        assert_eq!(summary.indeterminate_aborted, 0);
        assert!(summary.ww_edges >= 1);
        assert!(summary.wr_edges >= 1);
        assert!(summary.rw_edges >= 1);
        assert!(summary.rt_edges >= 1);
        assert!(format_history_summary(&history, &final_state).contains("k0: [1, 3]"));
    }

    #[test]
    fn positive_indeterminate_aborted_and_no_outgoing_rt_edge() {
        // T1 (indeterminate, invokes at 1, never completes) appends 1 to k0 and commits.
        // T2 (Ok, [10..11]) starts AFTER T1 invoked and reads k0=[] — valid because T1 has no
        // completion timestamp (complete_ts = None -> no outgoing rt edge T1 -> T2; T2 --rw--> T1).
        // T3 (indeterminate, invokes at 12) appends 2 to k0 and never takes effect (0/1 in
        // final_state, no external readers -> indeterminate_aborted == 1).
        let history = vec![
            indet_tx(
                1,
                1,
                vec![Op::Append {
                    key: 0,
                    val: 1,
                    observed_before: Some(vec![]),
                }],
            ),
            ok_tx(
                2,
                10,
                11,
                vec![Op::Read {
                    key: 0,
                    observed: Some(vec![]),
                }],
            ),
            indet_tx(
                3,
                12,
                vec![Op::Append {
                    key: 0,
                    val: 2,
                    observed_before: Some(vec![1]),
                }],
            ),
        ];
        let summary = check_strict_serializable(1, &history, &[vec![1]])
            .expect("valid indeterminate history");
        assert_eq!(summary.indeterminate_committed, 1);
        assert_eq!(summary.indeterminate_aborted, 1);
        assert_eq!(summary.rt_edges, 0);
    }

    #[test]
    fn negative_invalid_history_missing_observations_rejected() {
        // Missing observation on Ok tx must be rejected as InvalidHistory.
        let bad_ok = vec![ok_tx(
            1,
            1,
            2,
            vec![
                Op::Read {
                    key: 0,
                    observed: None,
                },
                Op::Read {
                    key: 0,
                    observed: Some(vec![]),
                },
            ],
        )];
        assert!(matches!(
            check_strict_serializable(1, &bad_ok, &[vec![]]),
            Err(Anomaly::InvalidHistory(_))
        ));

        // Missing observation on Indeterminate tx must be rejected.
        let bad_indet = vec![indet_tx(
            1,
            1,
            vec![Op::Append {
                key: 0,
                val: 1,
                observed_before: None,
            }],
        )];
        assert!(matches!(
            check_strict_serializable(1, &bad_indet, &[vec![1]]),
            Err(Anomaly::InvalidHistory(_))
        ));

        // Executed op after unexecuted op on Abort tx must be rejected.
        let bad_abort = vec![abort_tx(
            1,
            1,
            2,
            vec![
                Op::Read {
                    key: 0,
                    observed: None,
                },
                Op::Read {
                    key: 0,
                    observed: Some(vec![]),
                },
            ],
        )];
        assert!(matches!(
            check_strict_serializable(1, &bad_abort, &[vec![]]),
            Err(Anomaly::InvalidHistory(_))
        ));
    }

    #[test]
    fn negative_realtime_order_violation_and_equal_ts_tie_caught() {
        let history = vec![
            ok_tx(
                1,
                1,
                2,
                vec![Op::Append {
                    key: 0,
                    val: 1,
                    observed_before: Some(vec![]),
                }],
            ),
            ok_tx(
                2,
                3,
                4,
                vec![Op::Read {
                    key: 0,
                    observed: Some(vec![]),
                }],
            ),
        ];
        let err = check_strict_serializable(1, &history, &[vec![1]])
            .expect_err("must catch real-time violation");
        match err {
            Anomaly::Cycle { steps } => {
                assert!(steps.iter().any(|&(_, k, _)| k == EdgeKind::Rt));
                assert!(steps.iter().any(|&(_, k, _)| k == EdgeKind::Rw(0)));
            }
            other => panic!("expected Cycle with rt + rw(0), got {other}"),
        }

        // Regression test for load-bearing `Invoke` before `Complete` ordering at equal timestamps:
        // T0 [0..1] writes k0=1, T1 [2..3] writes k1=2, T2 [3..4] reads stale k0=[].
        let tie_history = vec![
            ok_tx(
                0,
                0,
                1,
                vec![Op::Append {
                    key: 0,
                    val: 1,
                    observed_before: Some(vec![]),
                }],
            ),
            ok_tx(
                1,
                2,
                3,
                vec![Op::Append {
                    key: 1,
                    val: 2,
                    observed_before: Some(vec![]),
                }],
            ),
            ok_tx(
                2,
                3,
                4,
                vec![Op::Read {
                    key: 0,
                    observed: Some(vec![]),
                }],
            ),
        ];
        let tie_err = check_strict_serializable(2, &tie_history, &[vec![1], vec![2]])
            .expect_err("must preserve T0 --rt--> T2 when T1.complete == T2.invoke");
        assert!(matches!(tie_err, Anomaly::Cycle { .. }));
    }

    #[test]
    fn negative_write_skew_and_three_cycle_caught() {
        let history = vec![
            ok_tx(
                1,
                1,
                4,
                vec![
                    Op::Read {
                        key: 0,
                        observed: Some(vec![]),
                    },
                    Op::Append {
                        key: 1,
                        val: 1,
                        observed_before: Some(vec![]),
                    },
                ],
            ),
            ok_tx(
                2,
                2,
                5,
                vec![
                    Op::Read {
                        key: 1,
                        observed: Some(vec![]),
                    },
                    Op::Append {
                        key: 0,
                        val: 2,
                        observed_before: Some(vec![]),
                    },
                ],
            ),
        ];
        let err = check_strict_serializable(2, &history, &[vec![2], vec![1]])
            .expect_err("must catch G2-item write skew");
        match err {
            Anomaly::Cycle { steps } => {
                assert_eq!(steps.len(), 2);
                assert!(steps.iter().any(|&(_, k, _)| k == EdgeKind::Rw(0)));
                assert!(steps.iter().any(|&(_, k, _)| k == EdgeKind::Rw(1)));
            }
            other => panic!("expected G2-item Cycle, got {other}"),
        }

        // 3-edge cycle across 3 keys: T1 --rw(k0)--> T2 --rw(k1)--> T3 --rw(k2)--> T1.
        let three_cycle = vec![
            ok_tx(
                1,
                1,
                6,
                vec![
                    Op::Read {
                        key: 0,
                        observed: Some(vec![]),
                    },
                    Op::Append {
                        key: 2,
                        val: 1,
                        observed_before: Some(vec![]),
                    },
                ],
            ),
            ok_tx(
                2,
                2,
                7,
                vec![
                    Op::Read {
                        key: 1,
                        observed: Some(vec![]),
                    },
                    Op::Append {
                        key: 0,
                        val: 2,
                        observed_before: Some(vec![]),
                    },
                ],
            ),
            ok_tx(
                3,
                3,
                8,
                vec![
                    Op::Read {
                        key: 2,
                        observed: Some(vec![]),
                    },
                    Op::Append {
                        key: 1,
                        val: 3,
                        observed_before: Some(vec![]),
                    },
                ],
            ),
        ];
        let err3 = check_strict_serializable(3, &three_cycle, &[vec![2], vec![3], vec![1]])
            .expect_err("must catch 3-edge cycle");
        match err3 {
            Anomaly::Cycle { steps } => assert_eq!(steps.len(), 3),
            other => panic!("expected 3-edge Cycle, got {other}"),
        }
    }

    #[test]
    fn negative_aborted_read_g1a_and_intermediate_read_g1b_caught() {
        let g1a = vec![
            abort_tx(
                1,
                1,
                2,
                vec![Op::Append {
                    key: 0,
                    val: 10,
                    observed_before: Some(vec![]),
                }],
            ),
            ok_tx(
                2,
                3,
                4,
                vec![Op::Read {
                    key: 0,
                    observed: Some(vec![10]),
                }],
            ),
        ];
        let err =
            check_strict_serializable(1, &g1a, &[vec![]]).expect_err("must catch G1a aborted read");
        assert!(matches!(
            err,
            Anomaly::AbortedRead {
                reader_tx: Some(2),
                reader_outcome: Some(Outcome::Ok),
                aborted_tx: 1,
                key: 0,
                val: 10
            }
        ));

        let g1b = vec![
            ok_tx(
                1,
                1,
                4,
                vec![
                    Op::Append {
                        key: 0,
                        val: 1,
                        observed_before: Some(vec![]),
                    },
                    Op::Append {
                        key: 0,
                        val: 2,
                        observed_before: Some(vec![1]),
                    },
                ],
            ),
            ok_tx(
                2,
                2,
                3,
                vec![Op::Read {
                    key: 0,
                    observed: Some(vec![1]),
                }],
            ),
        ];
        let err2 = check_strict_serializable(1, &g1b, &[vec![1, 2]])
            .expect_err("must catch G1b intermediate read");
        assert!(matches!(
            err2,
            Anomaly::IntermediateRead {
                reader_tx: 2,
                reader_outcome: Outcome::Ok,
                writer_tx: 1,
                key: 0,
                val: 1
            }
        ));
    }

    #[test]
    fn negative_dirty_write_g0_and_intra_tx_reorder_and_stale_rmw_caught() {
        let g0 = vec![
            ok_tx(
                1,
                1,
                4,
                vec![
                    Op::Append {
                        key: 0,
                        val: 1,
                        observed_before: Some(vec![]),
                    },
                    Op::Append {
                        key: 0,
                        val: 3,
                        observed_before: Some(vec![1]),
                    },
                ],
            ),
            ok_tx(
                2,
                2,
                3,
                vec![Op::Append {
                    key: 0,
                    val: 2,
                    observed_before: Some(vec![]),
                }],
            ),
        ];
        let err = check_strict_serializable(1, &g0, &[vec![1, 2, 3]])
            .expect_err("must catch G0 dirty write interleave");
        assert!(matches!(
            err,
            Anomaly::DirtyWriteInterleave {
                key: 0,
                tx_id: 1,
                ..
            }
        ));

        // Single tx whose own appends ended up reversed [2, 1] -> InternalConsistency, not G0.
        let reordered = vec![ok_tx(
            1,
            1,
            2,
            vec![
                Op::Append {
                    key: 0,
                    val: 1,
                    observed_before: Some(vec![]),
                },
                Op::Append {
                    key: 0,
                    val: 2,
                    observed_before: Some(vec![1]),
                },
            ],
        )];
        let err_reord = check_strict_serializable(1, &reordered, &[vec![2, 1]])
            .expect_err("must catch intra-tx append reorder");
        assert!(matches!(
            err_reord,
            Anomaly::InternalConsistency {
                tx_id: 1,
                key: 0,
                ..
            }
        ));

        // Committed append whose `observed_before` was stale (`[]` instead of `[1]`).
        let stale_rmw = vec![
            ok_tx(
                1,
                1,
                2,
                vec![Op::Append {
                    key: 0,
                    val: 1,
                    observed_before: Some(vec![]),
                }],
            ),
            ok_tx(
                2,
                1,
                3,
                vec![Op::Append {
                    key: 0,
                    val: 2,
                    observed_before: Some(vec![]),
                }],
            ),
        ];
        let err_rmw = check_strict_serializable(1, &stale_rmw, &[vec![1, 2]])
            .expect_err("must catch stale RMW pre-read");
        assert!(matches!(
            err_rmw,
            Anomaly::StaleRmwRead {
                tx_id: 2,
                key: 0,
                val: 2,
                ..
            }
        ));
    }

    #[test]
    fn negative_incompatible_prefix_and_missing_acked_caught() {
        let history = vec![
            ok_tx(
                1,
                1,
                2,
                vec![Op::Append {
                    key: 0,
                    val: 1,
                    observed_before: Some(vec![]),
                }],
            ),
            ok_tx(
                2,
                3,
                4,
                vec![Op::Append {
                    key: 0,
                    val: 2,
                    observed_before: Some(vec![1]),
                }],
            ),
            ok_tx(
                3,
                5,
                6,
                vec![Op::Read {
                    key: 0,
                    observed: Some(vec![2]),
                }],
            ),
        ];
        let err = check_strict_serializable(1, &history, &[vec![1, 2]])
            .expect_err("must catch incompatible prefix");
        assert!(matches!(err, Anomaly::IncompatibleOrders { key: 0, .. }));

        let missing_history = vec![ok_tx(
            1,
            1,
            2,
            vec![Op::Append {
                key: 0,
                val: 1,
                observed_before: Some(vec![]),
            }],
        )];
        let err2 = check_strict_serializable(1, &missing_history, &[vec![]])
            .expect_err("must catch missing acked write");
        assert!(matches!(
            err2,
            Anomaly::MissingAckedWrite {
                tx_id: 1,
                key: 0,
                val: 1
            }
        ));
    }

    #[test]
    fn negative_partial_indeterminate_transient_loss_and_rt_violation_caught() {
        // 1 of 2 appends present in final_state.
        let partial = vec![indet_tx(
            1,
            1,
            vec![
                Op::Append {
                    key: 0,
                    val: 1,
                    observed_before: Some(vec![]),
                },
                Op::Append {
                    key: 1,
                    val: 2,
                    observed_before: Some(vec![]),
                },
            ],
        )];
        let err = check_strict_serializable(2, &partial, &[vec![1], vec![]])
            .expect_err("must catch partial indeterminate commit");
        assert!(matches!(err, Anomaly::PartialCommit { tx_id: 1, .. }));

        // 0 of 1 appends in final_state, but transiently observed by T2 before disappearing.
        let transient = vec![
            indet_tx(
                1,
                1,
                vec![Op::Append {
                    key: 0,
                    val: 1,
                    observed_before: Some(vec![]),
                }],
            ),
            ok_tx(
                2,
                2,
                3,
                vec![Op::Read {
                    key: 0,
                    observed: Some(vec![1]),
                }],
            ),
        ];
        let err_tr = check_strict_serializable(1, &transient, &[vec![]]).expect_err(
            "must catch transiently observed indeterminate write missing from final_state",
        );
        assert!(matches!(err_tr, Anomaly::PartialCommit { tx_id: 1, .. }));

        // Incoming real-time violation on committed indeterminate tx.
        let indet_rt = vec![
            ok_tx(
                1,
                1,
                2,
                vec![Op::Append {
                    key: 0,
                    val: 1,
                    observed_before: Some(vec![]),
                }],
            ),
            indet_tx(
                2,
                3,
                vec![
                    Op::Read {
                        key: 0,
                        observed: Some(vec![]),
                    },
                    Op::Append {
                        key: 1,
                        val: 2,
                        observed_before: Some(vec![]),
                    },
                ],
            ),
        ];
        let err2 = check_strict_serializable(2, &indet_rt, &[vec![1], vec![2]])
            .expect_err("must catch indeterminate incoming real-time violation");
        match err2 {
            Anomaly::Cycle { steps } => {
                assert!(steps.iter().any(|&(_, k, _)| k == EdgeKind::Rt));
                assert!(steps.iter().any(|&(_, k, _)| k == EdgeKind::Rw(0)));
            }
            other => panic!("expected Cycle, got {other}"),
        }
    }

    #[test]
    fn negative_cross_key_and_future_self_read_and_aborted_rt_bridge_caught() {
        let cross = vec![
            ok_tx(
                1,
                1,
                2,
                vec![Op::Append {
                    key: 0,
                    val: 7,
                    observed_before: Some(vec![]),
                }],
            ),
            ok_tx(
                2,
                3,
                4,
                vec![Op::Read {
                    key: 1,
                    observed: Some(vec![7]),
                }],
            ),
        ];
        let err = check_strict_serializable(2, &cross, &[vec![7], vec![]])
            .expect_err("must catch cross-key value");
        assert!(matches!(
            err,
            Anomaly::CrossKeyValue {
                tx_id: Some(2),
                read_key: 1,
                val: 7,
                writer_key: 0
            }
        ));

        let future_self = vec![ok_tx(
            1,
            1,
            2,
            vec![
                Op::Read {
                    key: 0,
                    observed: Some(vec![9]),
                },
                Op::Append {
                    key: 0,
                    val: 9,
                    observed_before: Some(vec![]),
                },
            ],
        )];
        let err2 = check_strict_serializable(1, &future_self, &[vec![9]])
            .expect_err("must catch own future append");
        assert!(matches!(
            err2,
            Anomaly::InternalConsistency {
                tx_id: 1,
                key: 0,
                ..
            }
        ));

        // Aborted tx between T1 and T3 must not break T1 --rt--> T3.
        let bridge = vec![
            ok_tx(
                1,
                1,
                2,
                vec![Op::Append {
                    key: 0,
                    val: 1,
                    observed_before: Some(vec![]),
                }],
            ),
            abort_tx(
                2,
                3,
                4,
                vec![Op::Append {
                    key: 0,
                    val: 2,
                    observed_before: Some(vec![1]),
                }],
            ),
            ok_tx(
                3,
                5,
                6,
                vec![Op::Read {
                    key: 0,
                    observed: Some(vec![]),
                }],
            ),
        ];
        let err3 = check_strict_serializable(1, &bridge, &[vec![1]])
            .expect_err("must preserve rt edge across aborted tx");
        match err3 {
            Anomaly::Cycle { steps } => {
                assert!(steps.iter().any(|&(_, k, _)| k == EdgeKind::Rt));
            }
            other => panic!("expected Cycle, got {other}"),
        }
    }
}
