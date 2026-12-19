//! Error and result types for `ramdb`.

use std::fmt;
use std::io;

/// Convenience `Result` alias using [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// Errors returned by `ramdb` operations.
#[non_exhaustive]
#[derive(Debug)]
pub enum Error {
    /// Caller supplied an invalid configuration parameter, key, or LSN.
    InvalidArgument(String),
    /// Key and value exceed the configured `max_item_bytes` limit.
    TooBig {
        /// Key length in bytes.
        key_len: usize,
        /// Value length in bytes.
        val_len: usize,
        /// Configured logical item limit in bytes.
        max_bytes: usize,
    },
    /// Fallible arena/segment allocation limit exceeded (ordinary Rust heap allocations may still
    /// abort the process on OS out-of-memory).
    NoMemory,
    /// Underlying filesystem or OS I/O error.
    Io(io::Error),
    /// On-disk WAL or snapshot file failed checksum or structural validation.
    Corruption {
        /// Diagnostic message describing the corruption.
        message: String,
        /// Highest exclusive LSN verified before the corruption point that
        /// [`crate::Database::open_truncate`] can recover to, if known.
        recoverable_lsn: Option<u64>,
    },
    /// On-disk WAL or snapshot file uses an unsupported format version.
    UnsupportedVersion {
        /// Format version found in the file header.
        found: u16,
    },
    /// Another exclusive operation (such as a full snapshot) is already running.
    Busy,
    /// Database directory is currently locked by another process or handle.
    Locked,
    /// Requested historical LSN is outside the recoverable range on disk.
    LsnNotRecoverable {
        /// Exclusive LSN requested by the caller.
        requested: u64,
        /// Earliest exclusive LSN currently recoverable from retained snapshots and WALs.
        oldest: u64,
        /// Latest exclusive LSN found on disk, or `None` when recovery failed fast before
        /// scanning trailing WAL files (because `requested < oldest`).
        latest: Option<u64>,
    },
    /// The current epoch can no longer commit. This happens when a dirty [`crate::Epoch`]
    /// is dropped or forgotten, a batch fails after applying mutations, or a shard mutation
    /// fails or unwinds after a successful WAL append.
    ///
    /// [`crate::Reader`] and [`crate::ReadView`] never see the failed epoch. Live reads
    /// through [`crate::Database`] and [`crate::live::LatestReader`] can see partial writes.
    /// A panic under a shard write lock can also make reads through any handle panic.
    /// Drop the database and all its readers, then reopen and get fresh handles.
    Poisoned,
}

impl Error {
    /// Construct an [`Error::InvalidArgument`] with a diagnostic message.
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::InvalidArgument(msg.into())
    }

    /// Construct an [`Error::Corruption`] with a diagnostic message.
    pub fn corruption(msg: impl Into<String>) -> Self {
        Self::Corruption {
            message: msg.into(),
            recoverable_lsn: None,
        }
    }

    /// Construct an [`Error::Corruption`] that also reports the highest exclusive LSN
    /// verified before the corruption point (usable with [`crate::Database::open_truncate`]).
    pub fn corruption_recoverable(msg: impl Into<String>, recoverable_lsn: u64) -> Self {
        Self::Corruption {
            message: msg.into(),
            recoverable_lsn: Some(recoverable_lsn),
        }
    }

    /// For [`Error::Corruption`], return the highest exclusive LSN that
    /// [`crate::Database::open_truncate`] can recover to, if known.
    pub fn recoverable_lsn(&self) -> Option<u64> {
        match self {
            Self::Corruption {
                recoverable_lsn, ..
            } => *recoverable_lsn,
            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Self::TooBig {
                key_len,
                val_len,
                max_bytes,
            } => write!(
                f,
                "item too big: key_len={key_len}, val_len={val_len}, max={max_bytes}"
            ),
            Self::NoMemory => f.write_str("out of memory"),
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::Corruption {
                message,
                recoverable_lsn: Some(lsn),
            } => write!(
                f,
                "data corruption (recoverable via open_truncate up to LSN {lsn}): {message}"
            ),
            Self::Corruption {
                message,
                recoverable_lsn: None,
            } => write!(f, "data corruption: {message}"),
            Self::UnsupportedVersion { found } => write!(
                f,
                "unsupported format version {found} (supported: {})",
                crate::format::FORMAT_VERSION
            ),
            Self::Busy => f.write_str("operation already in progress"),
            Self::Locked => f.write_str("database directory is locked by another process"),
            Self::LsnNotRecoverable {
                requested,
                oldest,
                latest: Some(latest),
            } => write!(
                f,
                "requested LSN {requested} is outside recoverable range [{oldest}, {latest}]"
            ),
            Self::LsnNotRecoverable {
                requested,
                oldest,
                latest: None,
            } => write!(
                f,
                "requested LSN {requested} is below oldest recoverable LSN {oldest}"
            ),
            Self::Poisoned => f.write_str(
                "database poisoned by aborted uncommitted epoch or batch; reopen to recover",
            ),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}
