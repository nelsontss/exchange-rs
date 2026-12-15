//! Per-symbol write-ahead log framing, storage and recovery.

mod file;
mod record;
#[cfg(test)]
mod tests;

use std::fmt;

pub(crate) use file::FileSegmentLog;
pub(crate) use record::{WalCommand, WalRecord, decode_record, encode_record};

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

/// Reads committed WAL records in `(after_seq, up_to_seq]` without mutating segments.
pub(crate) fn read_committed_records(
    dir: &std::path::Path,
    after_seq: u64,
    up_to_seq: u64,
) -> Result<Vec<WalRecord>, WalError> {
    if after_seq == up_to_seq {
        return Ok(Vec::new());
    }
    let mut remaining: Vec<(u64, std::path::PathBuf)> = Vec::new();
    match std::fs::read_dir(dir) {
        Ok(entries) => {
            for entry in entries {
                let path = entry?.path();
                if path.extension().and_then(|ext| ext.to_str()) != Some("wal") {
                    continue;
                }
                let stem = path
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .ok_or_else(|| WalError::Corrupt("invalid wal segment name".to_string()))?;
                let first_seq: u64 = stem.parse().map_err(|_| {
                    WalError::Corrupt(format!("invalid wal segment name {}", path.display()))
                })?;
                remaining.push((first_seq, path));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    remaining.sort_by_key(|(first_seq, _)| *first_seq);

    let mut records = Vec::new();
    for (_, path) in remaining {
        let bytes = std::fs::read(path)?;
        let (parsed, _valid_len) = record::parse_wal(&bytes)?;
        for record in parsed {
            if record.symbol_seq > after_seq && record.symbol_seq <= up_to_seq {
                records.push(record);
            }
        }
    }

    let mut expected = after_seq
        .checked_add(1)
        .ok_or_else(|| WalError::Corrupt("symbol sequence overflow".to_string()))?;
    for record in &records {
        if record.symbol_seq != expected {
            return Err(WalError::Sequence {
                expected,
                found: record.symbol_seq,
            });
        }
        expected = expected
            .checked_add(1)
            .ok_or_else(|| WalError::Corrupt("symbol sequence overflow".to_string()))?;
    }
    if expected != up_to_seq.saturating_add(1) {
        return Err(WalError::Sequence {
            expected,
            found: up_to_seq,
        });
    }
    Ok(records)
}
