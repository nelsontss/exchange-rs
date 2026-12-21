//! Ephemeral per-symbol disk spool for projected public events or private reports.
//!
//! The symbol actor appends one frame per command and the matching projector
//! consumes frames sequentially. The spool is recreated at startup and is not
//! the durability boundary: the WAL and the checkpoint/shipping gates guarantee
//! that unacknowledged items are replayed after a crash.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::marker::PhantomData;
use std::path::Path;
use std::sync::{Arc, Mutex};

use crc32fast::Hasher;
use prost::Message;
use tokio::sync::Notify;

const SPOOL_VERSION: u16 = 1;
const FRAME_HEADER_LEN: usize = 10; // version u16 + body length u32 + crc32 u32
const MAX_FRAME_BODY_LEN: usize = 64 * 1024 * 1024;

/// Failure creating, appending to, reading or acknowledging an event spool.
#[derive(Debug)]
pub(crate) enum SpoolError {
    /// Filesystem error.
    Io(std::io::Error),
    /// Corrupt frame/state or poisoned lock.
    Corrupt(String),
    /// Non-contiguous command sequence.
    Sequence {
        /// Expected next sequence.
        expected: u64,
        /// Sequence found.
        found: u64,
    },
}

impl std::fmt::Display for SpoolError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "event spool io error: {error}"),
            Self::Corrupt(message) => write!(formatter, "corrupt event spool: {message}"),
            Self::Sequence { expected, found } => {
                write!(
                    formatter,
                    "event spool sequence gap: expected {expected}, found {found}"
                )
            }
        }
    }
}

impl std::error::Error for SpoolError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<std::io::Error> for SpoolError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

struct SpoolState {
    writer: File,
    reader: File,
    written_seq: u64,
    written_bytes: u64,
    consumed_seq: u64,
    consumed_bytes: u64,
}

struct SpoolShared {
    state: Mutex<SpoolState>,
    notify: Notify,
}

/// One frame from the spool: all projected items for one command.
pub(crate) struct SpoolFrame<T> {
    pub(crate) command_seq: u64,
    pub(crate) items: Vec<T>,
    end_offset: u64,
}

/// Freshly-created spool endpoints for one symbol.
pub(crate) struct EventSpool<T> {
    writer: EventSpoolWriter<T>,
    reader: EventSpoolReader<T>,
}

impl<T> EventSpool<T> {
    /// Clears and recreates the spool directory for a symbol. `base_seq` is the
    /// checkpoint sequence covered by recovered state.
    pub(crate) fn create(dir: impl AsRef<Path>, base_seq: u64) -> Result<Self, SpoolError> {
        let dir = dir.as_ref();
        match std::fs::remove_dir_all(dir) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        std::fs::create_dir_all(dir)?;
        let path = dir.join("events.spool");
        let writer = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;
        let reader = File::open(&path)?;
        let shared = Arc::new(SpoolShared {
            state: Mutex::new(SpoolState {
                writer,
                reader,
                written_seq: base_seq,
                written_bytes: 0,
                consumed_seq: base_seq,
                consumed_bytes: 0,
            }),
            notify: Notify::new(),
        });
        Ok(Self {
            writer: EventSpoolWriter {
                shared: shared.clone(),
                _marker: PhantomData,
            },
            reader: EventSpoolReader {
                shared,
                _marker: PhantomData,
            },
        })
    }

    pub(crate) fn writer(&self) -> &EventSpoolWriter<T> {
        &self.writer
    }

    #[cfg(test)]
    pub(crate) fn reader(&self) -> EventSpoolReader<T> {
        EventSpoolReader {
            shared: self.reader.shared.clone(),
            _marker: PhantomData,
        }
    }

    pub(crate) fn into_parts(self) -> (EventSpoolWriter<T>, EventSpoolReader<T>) {
        (self.writer, self.reader)
    }
}

/// Synchronous spool writer owned by the symbol actor.
pub(crate) struct EventSpoolWriter<T> {
    shared: Arc<SpoolShared>,
    _marker: PhantomData<fn() -> T>,
}

impl<T: Message> EventSpoolWriter<T> {
    /// Appends the projected items for one command, including an empty frame
    /// when the command produced no items.
    pub(crate) fn append(&self, command_seq: u64, items: &[T]) -> Result<(), SpoolError> {
        let frame = encode_frame(command_seq, items)?;
        {
            let mut state = self
                .shared
                .state
                .lock()
                .map_err(|_| SpoolError::Corrupt("event spool lock poisoned".to_string()))?;
            let expected = state
                .written_seq
                .checked_add(1)
                .ok_or_else(|| SpoolError::Corrupt("event spool sequence overflow".to_string()))?;
            if command_seq != expected {
                return Err(SpoolError::Sequence {
                    expected,
                    found: command_seq,
                });
            }
            // Once the projector has consumed everything, compact the file back
            // to offset zero before appending the next frame.
            if state.consumed_bytes == state.written_bytes && state.written_bytes > 0 {
                state.writer.set_len(0)?;
                state.writer.seek(SeekFrom::Start(0))?;
                state.written_bytes = 0;
                state.consumed_bytes = 0;
            }
            let write_offset = state.written_bytes;
            state.writer.seek(SeekFrom::Start(write_offset))?;
            state.writer.write_all(&frame)?;
            state.written_bytes = state
                .written_bytes
                .checked_add(frame.len() as u64)
                .ok_or_else(|| SpoolError::Corrupt("event spool size overflow".to_string()))?;
            state.written_seq = command_seq;
        }
        self.shared.notify.notify_one();
        Ok(())
    }
}

/// Async-facing spool reader consumed by a reliable projector.
pub(crate) struct EventSpoolReader<T> {
    shared: Arc<SpoolShared>,
    _marker: PhantomData<fn() -> T>,
}

impl<T: Message + Default> EventSpoolReader<T> {
    /// Creates a notification future that must be registered before checking
    /// [`next_frame`](Self::next_frame) to avoid lost wakeups.
    pub(crate) fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.shared.notify.notified()
    }

    /// Reads the next unacknowledged frame, or `None` when caught up.
    #[cfg(test)]
    pub(crate) fn next_frame(&self) -> Result<Option<SpoolFrame<T>>, SpoolError> {
        let mut state = self
            .shared
            .state
            .lock()
            .map_err(|_| SpoolError::Corrupt("event spool lock poisoned".to_string()))?;
        if state.consumed_bytes == state.written_bytes {
            return Ok(None);
        }
        let expected = state
            .consumed_seq
            .checked_add(1)
            .ok_or_else(|| SpoolError::Corrupt("event spool sequence overflow".to_string()))?;
        let start = state.consumed_bytes;
        let written = state.written_bytes;
        read_frame(&mut state, start, written, expected).map(Some)
    }

    /// Reads up to `max_frames`/`max_items` unacknowledged frames in order.
    ///
    /// Frames stay unacknowledged until each is passed to [`ack_frame`](Self::ack_frame).
    pub(crate) fn next_batch(
        &self,
        max_frames: usize,
        max_items: usize,
    ) -> Result<Vec<SpoolFrame<T>>, SpoolError> {
        let mut state = self
            .shared
            .state
            .lock()
            .map_err(|_| SpoolError::Corrupt("event spool lock poisoned".to_string()))?;
        let mut frames = Vec::new();
        let mut items = 0usize;
        let mut offset = state.consumed_bytes;
        let mut seq = state.consumed_seq;
        let written = state.written_bytes;
        while frames.len() < max_frames && items < max_items && offset < written {
            let expected = seq
                .checked_add(1)
                .ok_or_else(|| SpoolError::Corrupt("event spool sequence overflow".to_string()))?;
            let frame = read_frame(&mut state, offset, written, expected)?;
            items = items.saturating_add(frame.items.len());
            offset = frame.end_offset;
            seq = frame.command_seq;
            frames.push(frame);
        }
        Ok(frames)
    }

    /// Marks a fully published frame consumed so the writer may compact.
    pub(crate) fn ack_frame(&self, frame: &SpoolFrame<T>) -> Result<(), SpoolError> {
        let mut state = self
            .shared
            .state
            .lock()
            .map_err(|_| SpoolError::Corrupt("event spool lock poisoned".to_string()))?;
        let expected = state
            .consumed_seq
            .checked_add(1)
            .ok_or_else(|| SpoolError::Corrupt("event spool sequence overflow".to_string()))?;
        if frame.command_seq != expected {
            return Err(SpoolError::Sequence {
                expected,
                found: frame.command_seq,
            });
        }
        if frame.end_offset > state.written_bytes || frame.end_offset <= state.consumed_bytes {
            return Err(SpoolError::Corrupt(
                "event spool frame offset out of range".to_string(),
            ));
        }
        state.consumed_bytes = frame.end_offset;
        state.consumed_seq = frame.command_seq;
        Ok(())
    }
}

fn read_frame<T: Message + Default>(
    state: &mut SpoolState,
    start: u64,
    written_bytes: u64,
    expected_seq: u64,
) -> Result<SpoolFrame<T>, SpoolError> {
    if start > written_bytes {
        return Err(SpoolError::Corrupt(
            "event spool consumed offset beyond written bytes".to_string(),
        ));
    }
    state.reader.seek(SeekFrom::Start(start))?;
    let mut header = [0u8; FRAME_HEADER_LEN];
    state.reader.read_exact(&mut header)?;

    let version = u16::from_le_bytes([header[0], header[1]]);
    if version != SPOOL_VERSION {
        return Err(SpoolError::Corrupt(format!(
            "unsupported event spool version {version}"
        )));
    }
    let body_len = u32::from_le_bytes([header[2], header[3], header[4], header[5]]) as usize;
    if body_len > MAX_FRAME_BODY_LEN {
        return Err(SpoolError::Corrupt(format!(
            "event spool frame length {body_len} exceeds maximum"
        )));
    }
    let end_offset = start
        .checked_add(FRAME_HEADER_LEN as u64)
        .and_then(|offset| offset.checked_add(body_len as u64))
        .ok_or_else(|| SpoolError::Corrupt("event spool frame offset overflow".to_string()))?;
    if end_offset > written_bytes {
        return Err(SpoolError::Corrupt(
            "event spool frame extends beyond written bytes".to_string(),
        ));
    }

    let mut body = vec![0u8; body_len];
    state.reader.read_exact(&mut body)?;
    let expected_crc = u32::from_le_bytes([header[6], header[7], header[8], header[9]]);
    let mut hasher = Hasher::new();
    hasher.update(&header[..6]);
    hasher.update(&body);
    if hasher.finalize() != expected_crc {
        return Err(SpoolError::Corrupt(
            "event spool frame crc mismatch".to_string(),
        ));
    }

    let (command_seq, items) = decode_body::<T>(&body)?;
    if command_seq != expected_seq {
        return Err(SpoolError::Sequence {
            expected: expected_seq,
            found: command_seq,
        });
    }
    Ok(SpoolFrame {
        command_seq,
        items,
        end_offset,
    })
}

fn encode_frame<T: Message>(command_seq: u64, items: &[T]) -> Result<Vec<u8>, SpoolError> {
    let mut body = Vec::new();
    body.extend_from_slice(&command_seq.to_le_bytes());
    let count = u32::try_from(items.len())
        .map_err(|_| SpoolError::Corrupt("too many items in spool frame".to_string()))?;
    body.extend_from_slice(&count.to_le_bytes());
    for item in items {
        let encoded = item.encode_to_vec();
        let len = u32::try_from(encoded.len())
            .map_err(|_| SpoolError::Corrupt("spool item too large".to_string()))?;
        body.extend_from_slice(&len.to_le_bytes());
        body.extend_from_slice(&encoded);
    }
    if body.len() > MAX_FRAME_BODY_LEN {
        return Err(SpoolError::Corrupt(format!(
            "event spool frame body {} exceeds maximum",
            body.len()
        )));
    }
    let body_len = u32::try_from(body.len())
        .map_err(|_| SpoolError::Corrupt("event spool frame too large".to_string()))?;

    let version = SPOOL_VERSION.to_le_bytes();
    let length = body_len.to_le_bytes();
    let mut hasher = Hasher::new();
    hasher.update(&version);
    hasher.update(&length);
    hasher.update(&body);
    let crc = hasher.finalize();

    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + body.len());
    frame.extend_from_slice(&version);
    frame.extend_from_slice(&length);
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

fn decode_body<T: Message + Default>(body: &[u8]) -> Result<(u64, Vec<T>), SpoolError> {
    if body.len() < 12 {
        return Err(SpoolError::Corrupt(
            "event spool frame body too short".to_string(),
        ));
    }
    let command_seq = u64::from_le_bytes([
        body[0], body[1], body[2], body[3], body[4], body[5], body[6], body[7],
    ]);
    let count = u32::from_le_bytes([body[8], body[9], body[10], body[11]]) as usize;
    if count > (body.len() - 12) / 4 {
        return Err(SpoolError::Corrupt(
            "event spool item count exceeds body".to_string(),
        ));
    }
    let mut items = Vec::with_capacity(count);
    let mut offset = 12;
    for _ in 0..count {
        if body.len() - offset < 4 {
            return Err(SpoolError::Corrupt(
                "truncated event spool item length".to_string(),
            ));
        }
        let len = u32::from_le_bytes([
            body[offset],
            body[offset + 1],
            body[offset + 2],
            body[offset + 3],
        ]) as usize;
        offset += 4;
        if len > body.len() - offset {
            return Err(SpoolError::Corrupt(
                "truncated event spool item payload".to_string(),
            ));
        }
        let item = T::decode(&body[offset..offset + len])
            .map_err(|error| SpoolError::Corrupt(format!("spool item decode: {error}")))?;
        items.push(item);
        offset += len;
    }
    if offset != body.len() {
        return Err(SpoolError::Corrupt(
            "trailing bytes in event spool frame".to_string(),
        ));
    }
    Ok((command_seq, items))
}

#[cfg(test)]
mod tests {
    use super::*;
    use exchange_proto::exchange::v1::{
        AckReport, OrderInfo, PrivateReportEnvelope, Side, TimeInForce,
    };

    fn report(event_id: &str, command_seq: u64) -> PrivateReportEnvelope {
        PrivateReportEnvelope {
            event_id: event_id.to_string(),
            command_seq,
            ts_micros: 1,
            symbol: "BTC-USD".to_string(),
            participant: "alice".to_string(),
            kind: Some(
                exchange_proto::exchange::v1::private_report_envelope::Kind::Ack(AckReport {
                    request_id: "req-1".to_string(),
                    order: Some(OrderInfo {
                        order_id: "1".to_string(),
                        symbol: "BTC-USD".to_string(),
                        side: Side::Buy as i32,
                        price_ticks: 100,
                        quantity_lots: 1,
                        time_in_force: TimeInForce::Gtc as i32,
                    }),
                }),
            ),
            report_index: 0,
        }
    }

    #[test]
    fn round_trips_frames_and_compacts_after_ack() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spool_dir = dir.path().join("spool");
        let spool_path = spool_dir.join("events.spool");
        let spool = EventSpool::<PrivateReportEnvelope>::create(&spool_dir, 0).expect("create");
        let writer = spool.writer();
        writer
            .append(1, &[report("evt-1", 1)])
            .expect("append seq 1");
        writer.append(2, &[]).expect("append empty seq 2");

        let reader = spool.reader();
        let frame = reader.next_frame().expect("read").expect("frame");
        assert_eq!(frame.command_seq, 1);
        assert_eq!(frame.items.len(), 1);
        assert_eq!(frame.items[0].event_id, "evt-1");
        reader.ack_frame(&frame).expect("ack 1");

        let frame = reader.next_frame().expect("read").expect("frame");
        assert_eq!(frame.command_seq, 2);
        assert!(frame.items.is_empty());
        reader.ack_frame(&frame).expect("ack 2");
        assert!(reader.next_frame().expect("read").is_none());

        // Appending after full consumption compacts and continues sequence.
        let before_append = std::fs::metadata(&spool_path)
            .expect("spool metadata")
            .len();
        spool
            .writer()
            .append(3, &[report("evt-3", 3)])
            .expect("append seq 3");
        let after_append = std::fs::metadata(&spool_path)
            .expect("spool metadata")
            .len();
        assert!(after_append < before_append, "consumed spool file compacts");
        let frame = reader.next_frame().expect("read").expect("frame");
        assert_eq!(frame.command_seq, 3);
        assert_eq!(frame.items[0].event_id, "evt-3");
        reader.ack_frame(&frame).expect("ack 3");
    }

    #[test]
    fn rejects_non_contiguous_frames() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spool = EventSpool::<PrivateReportEnvelope>::create(dir.path(), 0).expect("create");
        let writer = spool.writer();
        let error = writer.append(2, &[]).expect_err("skipping seq 1 must fail");
        assert!(matches!(
            error,
            SpoolError::Sequence {
                expected: 1,
                found: 2
            }
        ));
        writer.append(1, &[]).expect("append seq 1");
        let reader = spool.reader();
        let frame = reader.next_frame().expect("read").expect("frame");
        assert_eq!(frame.command_seq, 1);
    }

    #[test]
    fn batch_peeks_multiple_frames_until_acknowledged() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spool = EventSpool::<PrivateReportEnvelope>::create(dir.path(), 0).expect("create");
        let (writer, reader) = spool.into_parts();
        writer
            .append(1, &[report("evt-1", 1)])
            .expect("append seq 1");
        writer.append(2, &[]).expect("append seq 2");
        writer
            .append(3, &[report("evt-3", 3)])
            .expect("append seq 3");

        let batch = reader.next_batch(2, 10).expect("read batch");
        assert_eq!(
            batch.iter().map(|f| f.command_seq).collect::<Vec<_>>(),
            vec![1, 2]
        );
        // Unacknowledged frames are read again with the same sequence.
        let repeated = reader.next_batch(2, 10).expect("peek again");
        assert_eq!(
            repeated.iter().map(|f| f.command_seq).collect::<Vec<_>>(),
            vec![1, 2]
        );

        for frame in &batch {
            reader.ack_frame(frame).expect("ack frame");
        }
        let next = reader.next_batch(10, 10).expect("read tail");
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].command_seq, 3);
        assert_eq!(next[0].items[0].event_id, "evt-3");
        reader.ack_frame(&next[0]).expect("ack frame 3");
        assert!(reader.next_batch(10, 10).expect("caught up").is_empty());
    }
}
