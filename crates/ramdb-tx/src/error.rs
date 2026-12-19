use std::fmt;

/// Errors returned by [`crate::TxEngine`] and [`crate::Tx`].
#[derive(Debug)]
pub enum TxError {
    /// Optimistic validation failed due to a concurrent write (or conflict-table hash collision).
    /// Safe to retry with a fresh transaction.
    Conflict,
    /// The pinned snapshot is no longer available on the storage backend.
    /// Safe to retry with a fresh transaction.
    SnapshotExpired,
    /// Invalid key or configuration parameter (for example, an empty key). Do not retry.
    InvalidArgument(String),
    /// Key, value, or single-transaction write set exceeded backend size or op-count limits.
    /// Do not retry the same payload.
    LimitExceeded(String),
    /// Commit queue capacity was reached (transient backpressure; no state was mutated).
    /// Safe to retry with backoff.
    Overloaded(String),
    /// Caller attempted to use or commit a transaction after a prior operation returned an error.
    TxPoisoned,
    /// Read-side I/O or shard read error (for example a transport failure or unexpected
    /// `FutureLsn`); this transaction is aborted while the engine stays healthy. Not retried
    /// automatically by [`crate::TxEngine::transact`] (unlike [`TxError::SnapshotExpired`]);
    /// callers may open a fresh transaction if the underlying shard issue is transient.
    ReadIo(std::io::Error),
    /// Commit durability is uncertain (for example, WAL `sync()` or shard apply returned an I/O
    /// error). Do NOT blindly retry; reopen the engine and inspect committed state.
    CommitUnknown(String),
    /// Engine fail-stopped after a fatal or uncertain storage error. Drop and reopen to recover.
    EnginePoisoned(String),
    /// Error opening or recovering the underlying storage engine.
    Storage(ramdb::Error),
}

impl TxError {
    /// Returns `true` when retrying the transaction from a fresh [`crate::TxEngine::begin`]
    /// is safe.
    #[inline]
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Conflict | Self::SnapshotExpired | Self::Overloaded(_)
        )
    }
}

impl fmt::Display for TxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict => write!(f, "transaction conflict"),
            Self::SnapshotExpired => write!(f, "transaction snapshot expired"),
            Self::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Self::LimitExceeded(msg) => write!(f, "limit exceeded: {msg}"),
            Self::Overloaded(msg) => write!(f, "transaction engine overloaded: {msg}"),
            Self::TxPoisoned => write!(f, "transaction poisoned by an earlier error"),
            Self::ReadIo(e) => write!(f, "read I/O error: {e}"),
            Self::CommitUnknown(msg) => write!(f, "commit durability uncertain: {msg}"),
            Self::EnginePoisoned(msg) => write!(f, "transaction engine poisoned: {msg}"),
            Self::Storage(e) => write!(f, "storage error: {e}"),
        }
    }
}

impl std::error::Error for TxError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ReadIo(e) => Some(e),
            Self::Storage(e) => Some(e),
            _ => None,
        }
    }
}

impl From<ramdb::Error> for TxError {
    fn from(err: ramdb::Error) -> Self {
        Self::Storage(err)
    }
}

/// Convenience result alias for `ramdb-tx`.
pub type Result<T> = std::result::Result<T, TxError>;
