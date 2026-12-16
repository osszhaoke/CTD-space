//! Error hierarchy for Tier 3 SQLite WAL ledger persistence and `0600` configuration I/O.

use std::path::PathBuf;

use ctds_core::CoreError;
use thiserror::Error;

/// Error returned by `ctds-storage` SQLite writers, read pools, and atomic configuration persistence.
#[derive(Debug, Error)]
pub enum StorageError {
    /// Domain core error.
    #[error(transparent)]
    Core(#[from] CoreError),

    /// Underlying Tier 0 primitive error.
    #[error(transparent)]
    Types(#[from] ctds_types::TypesError),

    /// Underlying Tier 1 ledger error.
    #[error(transparent)]
    Ledger(#[from] ctds_ledger::LedgerError),

    /// Underlying Tier 1 governance error.
    #[error(transparent)]
    Governance(#[from] ctds_governance::GovernanceError),

    /// SQLite engine error (including `APPEND_ONLY` trigger aborts).
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    /// Filesystem I/O failure.
    #[error("filesystem I/O error on `{path}`: {source}")]
    Io {
        /// Affected filesystem path.
        path: PathBuf,
        /// Underlying OS I/O error.
        #[source]
        source: std::io::Error,
    },

    /// Refused to follow a symbolic link or non-regular file for private configuration or DB paths.
    #[error("refusing symbolic link or special file at `{path}`")]
    SymlinkOrSpecialFileRejected {
        /// Rejected path.
        path: PathBuf,
    },

    /// File permissions after write/chmod did not equal strict owner-only `0600`.
    #[error("insecure file permissions {actual_mode:#o} on `{path}` (expected 0o600)")]
    InsecurePermissions {
        /// Path that failed permission verification.
        path: PathBuf,
        /// Observed POSIX permission bits (`mode & 0o777`).
        actual_mode: u32,
    },

    /// Configuration file exceeded bounded byte limit (`256 KiB`).
    #[error("configuration file `{path}` size {actual} exceeds {limit} bytes")]
    ConfigFileTooLarge {
        /// Path of oversized file.
        path: PathBuf,
        /// Observed byte size.
        actual: u64,
        /// Maximum allowed byte size.
        limit: u64,
    },

    /// Background single-writer actor thread has stopped or dropped its response channel.
    #[error("SQLite single-writer actor channel closed")]
    WriterActorClosed,
}

impl From<StorageError> for CoreError {
    fn from(err: StorageError) -> Self {
        match err {
            StorageError::Core(c) => c,
            StorageError::Types(t) => Self::Types(t),
            StorageError::Ledger(l) => Self::Ledger(l),
            StorageError::Governance(g) => Self::Governance(g),
            other => Self::Storage(other.to_string()),
        }
    }
}
