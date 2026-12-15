//! Segment-file WAL storage: one directory of immutable closed segments plus
//! one active append-only segment per symbol.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use super::record::{WalRecord, encode_record, parse_wal};
use super::{LogStore, WalError};

#[derive(Debug)]
struct SegmentInfo {
    path: PathBuf,
    last_seq: u64,
}

#[derive(Debug)]
struct ActiveSegment {
    path: PathBuf,
    file: File,
    last_seq: u64,
}

/// Segmented append-only WAL for one symbol.
#[derive(Debug)]
pub(crate) struct FileSegmentLog {
    dir: PathBuf,
    closed: Vec<SegmentInfo>,
    active: Option<ActiveSegment>,
    next_seq: u64,
}

impl FileSegmentLog {
    /// Opens the segment directory, deletes/rewrites records at or before
    /// `base_seq` covered by a durable checkpoint, truncates torn tails, and
    /// returns only the recovered tail records (`seq > base_seq`).
    pub(crate) fn open(
        dir: impl AsRef<Path>,
        base_seq: u64,
    ) -> Result<(Self, Vec<WalRecord>), WalError> {
        let dir = dir.as_ref().to_path_buf();

        let mut files = Vec::new();
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => Some(entries),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        for entry in entries.into_iter().flatten() {
            let entry = entry?;
            let path = entry.path();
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
            files.push((first_seq, path));
        }
        files.sort_by_key(|(first_seq, _)| *first_seq);

        let mut parsed = Vec::new();
        for (_, path) in files {
            let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            let (records, valid_len) = parse_wal(&bytes)?;
            if valid_len < bytes.len() {
                file.set_len(valid_len as u64)?;
                file.sync_data()?;
            }
            parsed.push((path, records));
        }

        // Filter records covered by the checkpoint and validate the remaining
        // tail is contiguous starting at base_seq + 1 before mutating files.
        let mut kept: Vec<(PathBuf, Vec<WalRecord>, bool)> = Vec::new();
        let mut removed: Vec<PathBuf> = Vec::new();
        for (path, records) in parsed {
            let original_len = records.len();
            let tail: Vec<WalRecord> = records
                .into_iter()
                .filter(|record| record.symbol_seq > base_seq)
                .collect();
            if tail.is_empty() {
                removed.push(path);
            } else {
                let rewritten = tail.len() != original_len;
                kept.push((path, tail, rewritten));
            }
        }

        let mut tail = Vec::new();
        let mut expected = base_seq
            .checked_add(1)
            .ok_or_else(|| WalError::Corrupt("symbol sequence overflow".to_string()))?;
        for (_, records, _) in &kept {
            for record in records {
                if record.symbol_seq != expected {
                    return Err(WalError::Sequence {
                        expected,
                        found: record.symbol_seq,
                    });
                }
                expected = expected
                    .checked_add(1)
                    .ok_or_else(|| WalError::Corrupt("symbol sequence overflow".to_string()))?;
                tail.push(record.clone());
            }
        }

        // The checkpoint covers every removed record, so deleting it is safe.
        for path in removed {
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        for (path, records, rewrite) in &kept {
            if *rewrite {
                atomic_rewrite(path, records)?;
            }
        }

        let mut closed = Vec::new();
        let mut active = None;
        if let Some((path, records, _)) = kept.last() {
            let mut segment = ActiveSegment {
                path: path.clone(),
                file: OpenOptions::new().append(true).open(path)?,
                last_seq: records.last().expect("non-empty tail").symbol_seq,
            };
            segment.file.seek(SeekFrom::End(0))?;
            for (closed_path, closed_records, _) in &kept[..kept.len() - 1] {
                closed.push(SegmentInfo {
                    path: closed_path.clone(),
                    last_seq: closed_records.last().expect("non-empty tail").symbol_seq,
                });
            }
            active = Some(segment);
        }

        let next_seq = tail
            .last()
            .map_or(base_seq, |record| record.symbol_seq)
            .checked_add(1)
            .ok_or_else(|| WalError::Corrupt("symbol sequence overflow".to_string()))?;

        Ok((
            Self {
                dir,
                closed,
                active,
                next_seq,
            },
            tail,
        ))
    }
}

impl LogStore for FileSegmentLog {
    fn append(&mut self, records: &[WalRecord]) -> Result<(), WalError> {
        if records.is_empty() {
            return Ok(());
        }
        let first_seq = records[0].symbol_seq;
        if first_seq != self.next_seq {
            return Err(WalError::Sequence {
                expected: self.next_seq,
                found: first_seq,
            });
        }
        for pair in records.windows(2) {
            let expected = pair[0]
                .symbol_seq
                .checked_add(1)
                .ok_or_else(|| WalError::Corrupt("symbol sequence overflow".to_string()))?;
            if pair[1].symbol_seq != expected {
                return Err(WalError::Sequence {
                    expected,
                    found: pair[1].symbol_seq,
                });
            }
        }

        if self.active.is_none() {
            fs::create_dir_all(&self.dir)?;
            let path = self.dir.join(format!("{first_seq:020}.wal"));
            let file = OpenOptions::new()
                .create_new(true)
                .append(true)
                .open(&path)?;
            sync_dir(&self.dir)?;
            self.active = Some(ActiveSegment {
                path,
                file,
                last_seq: first_seq - 1,
            });
        }

        let mut buffer = Vec::new();
        for record in records {
            buffer.extend_from_slice(&encode_record(record)?);
        }
        let active = self.active.as_mut().expect("active segment opened");
        active.file.write_all(&buffer)?;
        active.last_seq = records.last().expect("non-empty batch").symbol_seq;
        self.next_seq = active
            .last_seq
            .checked_add(1)
            .ok_or_else(|| WalError::Corrupt("symbol sequence overflow".to_string()))?;
        Ok(())
    }

    fn sync(&mut self) -> Result<(), WalError> {
        if let Some(active) = self.active.as_mut() {
            active.file.sync_data()?;
        }
        Ok(())
    }

    fn rotate(&mut self, next_seq: u64) -> Result<(), WalError> {
        if next_seq != self.next_seq {
            return Err(WalError::Sequence {
                expected: self.next_seq,
                found: next_seq,
            });
        }
        if let Some(active) = self.active.take() {
            active.file.sync_data()?;
            self.closed.push(SegmentInfo {
                path: active.path,
                last_seq: active.last_seq,
            });
        }
        self.next_seq = next_seq;
        Ok(())
    }

    fn trim(&mut self, checkpoint_seq: u64) -> Result<(), WalError> {
        let mut kept = Vec::new();
        for segment in self.closed.drain(..) {
            if segment.last_seq <= checkpoint_seq {
                match fs::remove_file(&segment.path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            } else {
                kept.push(segment);
            }
        }
        self.closed = kept;
        Ok(())
    }
}

fn atomic_rewrite(path: &Path, records: &[WalRecord]) -> Result<(), WalError> {
    let parent = path
        .parent()
        .ok_or_else(|| WalError::Corrupt("wal segment has no parent".to_string()))?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| WalError::Corrupt("invalid wal segment path".to_string()))?;
    let temp_path = parent.join(format!(".{file_name}.tmp"));
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temp_path)?;
    let mut buffer = Vec::new();
    for record in records {
        buffer.extend_from_slice(&encode_record(record)?);
    }
    file.write_all(&buffer)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temp_path, path)?;
    sync_dir(parent)?;
    Ok(())
}

fn sync_dir(dir: &Path) -> Result<(), WalError> {
    File::open(dir)?.sync_all()?;
    Ok(())
}
