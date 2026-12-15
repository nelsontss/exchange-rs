//! Per-symbol write-ahead log framing, storage and recovery.

mod file;
mod record;
#[cfg(test)]
mod tests;

use std::fmt;

pub(crate) use file::FileSegmentLog;
pub(crate) use record::{WalCommand, WalRecord};

/// Why a WAL operation or recovery failed.
#[derive(Debug)]
pub enum WalError {
    /// Underlying filesystem error.
    Io(std::io::Error),
    /// The WAL bytes are corrupt before the recoverable tail.
    Corrupt(String),
    /// `symbol_seq` is not contiguous.
    Sequence {
        /// The next sequence expected.
        expected: u64,
        /// The sequence found in the record.
        found: u64,
    },
    /// A record body exceeds the maximum supported length.
    RecordTooLarge(usize),
    /// Storage/backend configuration or object-store failure.
    Storage(String),
}

impl fmt::Display for WalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "wal io error: {error}"),
            Self::Corrupt(message) => write!(f, "corrupt wal: {message}"),
            Self::Sequence { expected, found } => {
                write!(f, "wal sequence gap: expected {expected}, found {found}")
            }
            Self::RecordTooLarge(len) => write!(f, "wal record too large: {len} bytes"),
            Self::Storage(message) => write!(f, "storage error: {message}"),
        }
    }
}

impl std::error::Error for WalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<std::io::Error> for WalError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

/// Append-only log storage owned by one symbol actor.
pub(crate) trait LogStore: Send + 'static {
    /// Appends a batch of records; durability requires a following [`sync`](Self::sync).
    fn append(&mut self, records: &[WalRecord]) -> Result<(), WalError>;

    /// Makes all previously appended records durable.
    fn sync(&mut self) -> Result<(), WalError>;

    /// Closes the active segment and prepares the next one to start at `next_seq`.
    fn rotate(&mut self, _next_seq: u64) -> Result<(), WalError> {
        Ok(())
    }

    /// Deletes closed segments whose records are covered by a durable checkpoint.
    fn trim(&mut self, _checkpoint_seq: u64) -> Result<(), WalError> {
        Ok(())
    }
}
