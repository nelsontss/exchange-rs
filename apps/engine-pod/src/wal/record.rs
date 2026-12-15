//! WAL record encoding, framing and recovery parsing.

use crc32fast::Hasher;
use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};

use super::WalError;
use crate::engine::{CancelRequest, Order};

const FORMAT_VERSION: u16 = 1;
const FRAME_HEADER_LEN: usize = 10; // version u16 + body length u32 + crc32 u32
const MAX_RECORD_LEN: usize = 64 * 1024;

/// The command stored in a WAL record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum WalCommand {
    Submit(Order),
    Cancel(CancelRequest),
}

/// One sequenced command in a symbol's WAL.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct WalRecord {
    pub symbol_seq: u64,
    pub ts: i64,
    pub command: WalCommand,
}

pub(crate) fn encode_record(record: &WalRecord) -> Result<Vec<u8>, WalError> {
    let body = encode_body(record)?;
    let len = u32::try_from(body.len()).map_err(|_| WalError::RecordTooLarge(body.len()))?;

    let mut header_prefix = Vec::with_capacity(6);
    header_prefix.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    header_prefix.extend_from_slice(&len.to_le_bytes());

    let mut hasher = Hasher::new();
    hasher.update(&header_prefix);
    hasher.update(&body);
    let crc = hasher.finalize();

    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + body.len());
    frame.extend_from_slice(&header_prefix);
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// Decodes exactly one WAL frame, requiring all bytes to belong to it.
pub(crate) fn decode_record(bytes: &[u8]) -> Result<WalRecord, WalError> {
    let (mut records, valid_len) = parse_wal(bytes)?;
    if valid_len != bytes.len() || records.len() != 1 {
        return Err(WalError::Corrupt(
            "expected exactly one complete WAL frame".to_string(),
        ));
    }
    Ok(records.remove(0))
}

/// Parses complete records from the start of `bytes`.
///
/// Returns the valid records and the byte offset at which the valid prefix
/// ends. A torn or CRC-bad final frame is treated as a recoverable tail; a
/// corrupt frame with bytes after it, or a sequence gap, is an error.
pub(crate) fn parse_wal(bytes: &[u8]) -> Result<(Vec<WalRecord>, usize), WalError> {
    let mut records = Vec::new();
    let mut offset = 0;

    while offset < bytes.len() {
        let remaining = bytes.len() - offset;
        if remaining < FRAME_HEADER_LEN {
            return Ok((records, offset));
        }

        let version = u16::from_le_bytes([bytes[offset], bytes[offset + 1]]);
        if version != FORMAT_VERSION {
            return Err(WalError::Corrupt(format!(
                "unsupported version {version} at offset {offset}"
            )));
        }
        let len = u32::from_le_bytes([
            bytes[offset + 2],
            bytes[offset + 3],
            bytes[offset + 4],
            bytes[offset + 5],
        ]) as usize;
        if len > MAX_RECORD_LEN {
            return Err(WalError::Corrupt(format!(
                "record length {len} exceeds maximum at offset {offset}"
            )));
        }
        let expected_crc = u32::from_le_bytes([
            bytes[offset + 6],
            bytes[offset + 7],
            bytes[offset + 8],
            bytes[offset + 9],
        ]);

        let Some(body_start) = offset.checked_add(FRAME_HEADER_LEN) else {
            return Err(WalError::Corrupt("record offset overflow".to_string()));
        };
        let Some(end) = body_start.checked_add(len) else {
            return Err(WalError::Corrupt("record length overflow".to_string()));
        };
        if end > bytes.len() {
            // Incomplete final frame: truncate after the last valid record.
            return Ok((records, offset));
        }

        let mut hasher = Hasher::new();
        hasher.update(&bytes[offset..offset + 6]);
        hasher.update(&bytes[body_start..end]);
        if hasher.finalize() != expected_crc {
            if end == bytes.len() {
                // CRC-bad final frame: recoverable torn tail.
                return Ok((records, offset));
            }
            return Err(WalError::Corrupt(format!(
                "crc mismatch at offset {offset}"
            )));
        }

        let record = decode_body(&bytes[body_start..end])
            .map_err(|reason| WalError::Corrupt(format!("record at offset {offset}: {reason}")))?;

        if record.symbol_seq == 0 {
            return Err(WalError::Corrupt("record sequence is zero".to_string()));
        }
        if let Some(previous) = records.last() {
            let expected = previous
                .symbol_seq
                .checked_add(1)
                .ok_or_else(|| WalError::Corrupt("symbol sequence overflow".to_string()))?;
            if record.symbol_seq != expected {
                return Err(WalError::Sequence {
                    expected,
                    found: record.symbol_seq,
                });
            }
        }

        records.push(record);
        offset = end;
    }

    Ok((records, offset))
}

fn encode_body(record: &WalRecord) -> Result<Vec<u8>, WalError> {
    let mut body = Vec::new();
    put_u64(&mut body, record.symbol_seq);
    put_i64(&mut body, record.ts);

    match &record.command {
        WalCommand::Submit(order) => {
            put_str(&mut body, order.participant.as_str());
            put_str(&mut body, order.request_id.as_str());
            put_u8(&mut body, 1);
            put_str(&mut body, order.symbol.as_str());
            put_u8(&mut body, side_code(order.side));
            put_i64(&mut body, order.price);
            put_u64(&mut body, order.quantity);
            put_u8(&mut body, time_in_force_code(order.time_in_force));
        }
        WalCommand::Cancel(cancel) => {
            put_str(&mut body, cancel.participant.as_str());
            put_str(&mut body, cancel.request_id.as_str());
            put_u8(&mut body, 2);
            put_str(&mut body, cancel.symbol.as_str());
            put_u64(&mut body, cancel.order_id.get());
        }
    }

    if body.len() > MAX_RECORD_LEN {
        return Err(WalError::RecordTooLarge(body.len()));
    }
    Ok(body)
}

fn decode_body(body: &[u8]) -> Result<WalRecord, String> {
    let mut reader = Reader::new(body);
    let symbol_seq = reader.u64()?;
    let ts = reader.i64()?;
    let participant = ParticipantId::new(reader.string()?);
    let request_id = RequestId::new(reader.string()?);
    let operation = reader.u8()?;

    let command = match operation {
        1 => {
            let symbol = Symbol::new(reader.string()?);
            let side = decode_side(reader.u8()?)?;
            let price = reader.i64()?;
            let quantity = reader.u64()?;
            let time_in_force = decode_time_in_force(reader.u8()?)?;
            WalCommand::Submit(Order {
                symbol,
                request_id,
                participant,
                side,
                price,
                quantity,
                time_in_force,
            })
        }
        2 => {
            let symbol = Symbol::new(reader.string()?);
            let order_id = OrderId::new(reader.u64()?);
            WalCommand::Cancel(CancelRequest {
                symbol,
                request_id,
                participant,
                order_id,
            })
        }
        other => return Err(format!("unknown operation tag {other}")),
    };

    if reader.remaining() != 0 {
        return Err(format!("{} trailing body bytes", reader.remaining()));
    }
    Ok(WalRecord {
        symbol_seq,
        ts,
        command,
    })
}

struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.position
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], String> {
        let end = self
            .position
            .checked_add(len)
            .ok_or_else(|| "record length overflow".to_string())?;
        if end > self.bytes.len() {
            return Err("unexpected end of record body".to_string());
        }
        let slice = &self.bytes[self.position..end];
        self.position = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }

    fn u64(&mut self) -> Result<u64, String> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| "invalid u64".to_string())?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn i64(&mut self) -> Result<i64, String> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| "invalid i64".to_string())?;
        Ok(i64::from_le_bytes(bytes))
    }

    fn string(&mut self) -> Result<String, String> {
        let len = u32::from_le_bytes(
            self.take(4)?
                .try_into()
                .map_err(|_| "invalid string length".to_string())?,
        ) as usize;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| "string is not utf-8".to_string())
    }
}

fn put_u8(buffer: &mut Vec<u8>, value: u8) {
    buffer.push(value);
}

fn put_u64(buffer: &mut Vec<u8>, value: u64) {
    buffer.extend_from_slice(&value.to_le_bytes());
}

fn put_i64(buffer: &mut Vec<u8>, value: i64) {
    buffer.extend_from_slice(&value.to_le_bytes());
}

fn put_str(buffer: &mut Vec<u8>, value: &str) {
    let len = u32::try_from(value.len()).expect("string length fits u32");
    buffer.extend_from_slice(&len.to_le_bytes());
    buffer.extend_from_slice(value.as_bytes());
}

fn side_code(side: Side) -> u8 {
    match side {
        Side::Buy => 1,
        Side::Sell => 2,
    }
}

fn decode_side(code: u8) -> Result<Side, String> {
    match code {
        1 => Ok(Side::Buy),
        2 => Ok(Side::Sell),
        other => Err(format!("unknown side code {other}")),
    }
}

fn time_in_force_code(time_in_force: TimeInForce) -> u8 {
    match time_in_force {
        TimeInForce::Gtc => 1,
        TimeInForce::PostOnly => 2,
        TimeInForce::Ioc => 3,
        TimeInForce::Fok => 4,
    }
}

fn decode_time_in_force(code: u8) -> Result<TimeInForce, String> {
    match code {
        1 => Ok(TimeInForce::Gtc),
        2 => Ok(TimeInForce::PostOnly),
        3 => Ok(TimeInForce::Ioc),
        4 => Ok(TimeInForce::Fok),
        other => Err(format!("unknown time_in_force code {other}")),
    }
}
