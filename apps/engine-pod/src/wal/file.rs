//! File-backed per-symbol WAL.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use super::record::{WalRecord, encode_record, parse_wal};
use super::{LogStore, WalError};

#[derive(Debug)]
pub(crate) struct FileLog {
    file: File,
}

impl FileLog {
    /// Opens a WAL file, truncating a torn tail and returning recovered records.
    pub(crate) fn open(path: impl AsRef<Path>) -> Result<(Self, Vec<WalRecord>), WalError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;

        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let (records, valid_len) = parse_wal(&bytes)?;
        if valid_len < bytes.len() {
            file.set_len(valid_len as u64)?;
            file.sync_data()?;
        }
        file.seek(SeekFrom::End(0))?;

        Ok((Self { file }, records))
    }
}

impl LogStore for FileLog {
    fn append(&mut self, records: &[WalRecord]) -> Result<(), WalError> {
        let mut buffer = Vec::new();
        for record in records {
            buffer.extend_from_slice(&encode_record(record)?);
        }
        self.file.write_all(&buffer)?;
        Ok(())
    }

    fn sync(&mut self) -> Result<(), WalError> {
        self.file.sync_data()?;
        Ok(())
    }
}
