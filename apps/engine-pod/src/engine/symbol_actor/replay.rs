//! WAL replay helper used during symbol startup recovery.

use crate::engine::SymbolEngine;
use crate::kafka::{EventBatch, EventProjection};
use crate::wal::{WalCommand, WalError, WalRecord};

/// Replays recovered WAL records into an engine starting after `base_seq`,
/// projecting the resulting events on a best-effort basis.
pub(crate) fn replay_records<E: SymbolEngine>(
    engine: &mut E,
    records: &[WalRecord],
    base_seq: u64,
    event_projection: &mut EventProjection,
    projected: &mut EventBatch,
) -> Result<u64, WalError> {
    let mut last_seq = base_seq;
    for record in records {
        let expected = last_seq
            .checked_add(1)
            .ok_or_else(|| WalError::Corrupt("symbol sequence overflow".to_string()))?;
        if record.symbol_seq != expected {
            return Err(WalError::Sequence {
                expected,
                found: record.symbol_seq,
            });
        }
        let projected_command = match &record.command {
            WalCommand::Submit(order) => {
                let (ack, events) = engine.submit_collecting(order, record.symbol_seq);
                event_projection.project_submit(
                    engine,
                    order,
                    record.symbol_seq,
                    record.ts,
                    &ack,
                    events,
                )
            }
            WalCommand::Cancel(cancel) => {
                let (ack, events) = engine.cancel_collecting(cancel, record.symbol_seq);
                event_projection.project_cancel(
                    engine,
                    cancel,
                    record.symbol_seq,
                    record.ts,
                    &ack,
                    events,
                )
            }
        };
        match projected_command {
            Ok(batch) => projected.extend(batch),
            Err(error) => {
                tracing::warn!(
                    command_seq = record.symbol_seq,
                    error = %error,
                    "failed projecting recovered command events; dropping"
                );
            }
        }
        last_seq = record.symbol_seq;
    }
    Ok(last_seq)
}
