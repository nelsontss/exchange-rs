//! Versioned binary encoding for checkpoint objects.

use crc32fast::Hasher;
use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};
use matching_engine_rs::{
    CHECKPOINT_FORMAT_VERSION, Checkpoint as EngineCheckpoint, CheckpointLevel, CheckpointOrder,
    OrderId as EngineOrderId, Sequence, Side as EngineSide,
};

use super::CheckpointError;
use super::{Checkpoint, KafkaPosition};
use crate::engine::symbol_engine::{OrderCheckpointRecord, SymbolCheckpoint};

const FORMAT_VERSION: u16 = 3;
const HEADER_LEN: usize = 10;
const MAX_COLLECTION: usize = 1_000_000;

pub(crate) fn encode_checkpoint(checkpoint: &Checkpoint) -> Result<Vec<u8>, CheckpointError> {
    let mut body = Vec::new();
    put_u64(&mut body, checkpoint.last_symbol_seq);
    put_u64(&mut body, checkpoint.last_public_offset);
    match &checkpoint.kafka_position {
        Some(position) => {
            put_u8(&mut body, 1);
            put_str(&mut body, &position.topic);
            put_i32(&mut body, position.partition);
            put_i64(&mut body, position.offset);
        }
        None => put_u8(&mut body, 0),
    }

    let state = &checkpoint.state;
    put_str(&mut body, state.symbol.as_str());
    put_u16(&mut body, state.engine.format_version);
    put_u64(&mut body, state.engine.next_id.get());
    put_u64(&mut body, state.engine.sequence.get());
    put_count(&mut body, state.engine.levels.len())?;
    for level in &state.engine.levels {
        put_u8(&mut body, engine_side_code(level.side));
        put_i64(&mut body, level.price);
        put_count(&mut body, level.orders.len())?;
        for order in &level.orders {
            put_u64(&mut body, order.id.get());
            put_u64(&mut body, order.remaining);
            put_u64(&mut body, order.filled);
        }
    }
    put_count(&mut body, state.orders.len())?;
    for record in &state.orders {
        put_u64(&mut body, record.order_id.get());
        put_str(&mut body, record.participant.as_str());
        put_str(&mut body, record.request_id.as_str());
        put_str(&mut body, record.symbol.as_str());
        put_u8(&mut body, side_code(record.side));
        put_i64(&mut body, record.price);
        put_u64(&mut body, record.quantity);
        put_u8(&mut body, time_in_force_code(record.time_in_force));
    }

    let len = u32::try_from(body.len())
        .map_err(|_| CheckpointError::Corrupt("checkpoint too large".to_string()))?;
    let mut prefix = Vec::with_capacity(6);
    prefix.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    prefix.extend_from_slice(&len.to_le_bytes());
    let mut hasher = Hasher::new();
    hasher.update(&prefix);
    hasher.update(&body);
    let crc = hasher.finalize();

    let mut frame = Vec::with_capacity(HEADER_LEN + body.len());
    frame.extend_from_slice(&prefix);
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

pub(crate) fn decode_checkpoint(bytes: &[u8]) -> Result<Checkpoint, CheckpointError> {
    if bytes.len() < HEADER_LEN {
        return Err(CheckpointError::Corrupt("checkpoint truncated".to_string()));
    }
    let version = u16::from_le_bytes([bytes[0], bytes[1]]);
    if version != FORMAT_VERSION {
        return Err(CheckpointError::Corrupt(format!(
            "unsupported checkpoint version {version}"
        )));
    }
    let len = u32::from_le_bytes([bytes[2], bytes[3], bytes[4], bytes[5]]) as usize;
    let expected_crc = u32::from_le_bytes([bytes[6], bytes[7], bytes[8], bytes[9]]);
    if bytes.len() - HEADER_LEN != len {
        return Err(CheckpointError::Corrupt(
            "checkpoint length does not match payload".to_string(),
        ));
    }
    let body = &bytes[HEADER_LEN..];
    let mut hasher = Hasher::new();
    hasher.update(&bytes[..6]);
    hasher.update(body);
    if hasher.finalize() != expected_crc {
        return Err(CheckpointError::Corrupt(
            "checkpoint crc mismatch".to_string(),
        ));
    }

    let mut reader = Reader::new(body);
    let last_symbol_seq = reader.u64()?;
    let last_public_offset = reader.u64()?;
    let kafka_position = match reader.u8()? {
        0 => None,
        1 => Some(KafkaPosition {
            topic: reader.string()?,
            partition: reader.i32()?,
            offset: reader.i64()?,
        }),
        other => {
            return Err(CheckpointError::Corrupt(format!(
                "unknown kafka position flag {other}"
            )));
        }
    };
    let symbol = Symbol::new(reader.string()?);
    let engine_format_version = reader.u16()?;
    if engine_format_version != CHECKPOINT_FORMAT_VERSION {
        return Err(CheckpointError::Corrupt(format!(
            "unsupported engine checkpoint version {engine_format_version}"
        )));
    }
    let next_id = EngineOrderId::new(reader.u64()?);
    let sequence = Sequence::new(reader.u64()?);
    let level_count = reader.count()?;
    let mut levels = Vec::with_capacity(level_count);
    for _ in 0..level_count {
        let side = decode_engine_side(reader.u8()?)?;
        let price = reader.i64()?;
        let order_count = reader.count()?;
        let mut orders = Vec::with_capacity(order_count);
        for _ in 0..order_count {
            orders.push(CheckpointOrder {
                id: EngineOrderId::new(reader.u64()?),
                remaining: reader.u64()?,
                filled: reader.u64()?,
            });
        }
        levels.push(CheckpointLevel {
            side,
            price,
            orders,
        });
    }
    let record_count = reader.count()?;
    let mut records = Vec::with_capacity(record_count);
    for _ in 0..record_count {
        records.push(OrderCheckpointRecord {
            order_id: OrderId::new(reader.u64()?),
            participant: ParticipantId::new(reader.string()?),
            request_id: RequestId::new(reader.string()?),
            symbol: Symbol::new(reader.string()?),
            side: decode_side(reader.u8()?)?,
            price: reader.i64()?,
            quantity: reader.u64()?,
            time_in_force: decode_time_in_force(reader.u8()?)?,
        });
    }
    if reader.remaining() != 0 {
        return Err(CheckpointError::Corrupt(format!(
            "{} trailing checkpoint bytes",
            reader.remaining()
        )));
    }

    Ok(Checkpoint {
        last_symbol_seq,
        last_public_offset,
        kafka_position,
        state: SymbolCheckpoint {
            symbol,
            engine: EngineCheckpoint::new(next_id, sequence, levels),
            orders: records,
        },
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

    fn take(&mut self, len: usize) -> Result<&'a [u8], CheckpointError> {
        let end = self
            .position
            .checked_add(len)
            .ok_or_else(|| CheckpointError::Corrupt("checkpoint length overflow".to_string()))?;
        if end > self.bytes.len() {
            return Err(CheckpointError::Corrupt(
                "unexpected end of checkpoint body".to_string(),
            ));
        }
        let slice = &self.bytes[self.position..end];
        self.position = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, CheckpointError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, CheckpointError> {
        let bytes: [u8; 2] = self
            .take(2)?
            .try_into()
            .map_err(|_| CheckpointError::Corrupt("invalid u16".to_string()))?;
        Ok(u16::from_le_bytes(bytes))
    }

    fn u64(&mut self) -> Result<u64, CheckpointError> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| CheckpointError::Corrupt("invalid u64".to_string()))?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn i32(&mut self) -> Result<i32, CheckpointError> {
        let bytes: [u8; 4] = self
            .take(4)?
            .try_into()
            .map_err(|_| CheckpointError::Corrupt("invalid i32".to_string()))?;
        Ok(i32::from_le_bytes(bytes))
    }

    fn i64(&mut self) -> Result<i64, CheckpointError> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| CheckpointError::Corrupt("invalid i64".to_string()))?;
        Ok(i64::from_le_bytes(bytes))
    }

    fn count(&mut self) -> Result<usize, CheckpointError> {
        let value = u32::from_le_bytes(
            self.take(4)?
                .try_into()
                .map_err(|_| CheckpointError::Corrupt("invalid count".to_string()))?,
        ) as usize;
        if value > MAX_COLLECTION {
            return Err(CheckpointError::Corrupt(
                "checkpoint collection too large".to_string(),
            ));
        }
        Ok(value)
    }

    fn string(&mut self) -> Result<String, CheckpointError> {
        let len = u32::from_le_bytes(
            self.take(4)?
                .try_into()
                .map_err(|_| CheckpointError::Corrupt("invalid string length".to_string()))?,
        ) as usize;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| CheckpointError::Corrupt("checkpoint string is not utf-8".to_string()))
    }
}

fn put_u8(buffer: &mut Vec<u8>, value: u8) {
    buffer.push(value);
}

fn put_u16(buffer: &mut Vec<u8>, value: u16) {
    buffer.extend_from_slice(&value.to_le_bytes());
}

fn put_u32(buffer: &mut Vec<u8>, value: u32) {
    buffer.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(buffer: &mut Vec<u8>, value: u64) {
    buffer.extend_from_slice(&value.to_le_bytes());
}

fn put_i32(buffer: &mut Vec<u8>, value: i32) {
    buffer.extend_from_slice(&value.to_le_bytes());
}

fn put_i64(buffer: &mut Vec<u8>, value: i64) {
    buffer.extend_from_slice(&value.to_le_bytes());
}

fn put_str(buffer: &mut Vec<u8>, value: &str) {
    put_u32(
        buffer,
        u32::try_from(value.len()).expect("string length fits u32"),
    );
    buffer.extend_from_slice(value.as_bytes());
}

fn put_count(buffer: &mut Vec<u8>, count: usize) -> Result<(), CheckpointError> {
    let count = u32::try_from(count)
        .map_err(|_| CheckpointError::Corrupt("checkpoint too large".to_string()))?;
    put_u32(buffer, count);
    Ok(())
}

fn side_code(side: Side) -> u8 {
    match side {
        Side::Buy => 1,
        Side::Sell => 2,
    }
}

fn decode_side(code: u8) -> Result<Side, CheckpointError> {
    match code {
        1 => Ok(Side::Buy),
        2 => Ok(Side::Sell),
        other => Err(CheckpointError::Corrupt(format!(
            "unknown side code {other}"
        ))),
    }
}

fn engine_side_code(side: EngineSide) -> u8 {
    match side {
        EngineSide::Bid => 1,
        EngineSide::Ask => 2,
    }
}

fn decode_engine_side(code: u8) -> Result<EngineSide, CheckpointError> {
    match code {
        1 => Ok(EngineSide::Bid),
        2 => Ok(EngineSide::Ask),
        other => Err(CheckpointError::Corrupt(format!(
            "unknown engine side code {other}"
        ))),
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

fn decode_time_in_force(code: u8) -> Result<TimeInForce, CheckpointError> {
    match code {
        1 => Ok(TimeInForce::Gtc),
        2 => Ok(TimeInForce::PostOnly),
        3 => Ok(TimeInForce::Ioc),
        4 => Ok(TimeInForce::Fok),
        other => Err(CheckpointError::Corrupt(format!(
            "unknown time_in_force code {other}"
        ))),
    }
}
