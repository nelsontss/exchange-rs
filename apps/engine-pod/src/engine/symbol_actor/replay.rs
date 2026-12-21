//! WAL replay helper used during symbol startup recovery.

use crate::engine::SymbolEngine;
use crate::kafka::{EventProjection, EventSpoolWriter, SpoolError};
use crate::wal::{WalCommand, WalError, WalRecord};
use exchange_proto::exchange::v1::{MarketEventEnvelope, PrivateReportEnvelope};

/// Failure while replaying recovered WAL records.
#[derive(Debug)]
pub(crate) enum ReplayError {
    /// WAL/sequence failure.
    Wal(WalError),
    /// Public/private spool append failure.
    Spool(SpoolError),
}

impl std::fmt::Display for ReplayError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Wal(error) => error.fmt(formatter),
            Self::Spool(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for ReplayError {}

impl From<WalError> for ReplayError {
    fn from(error: WalError) -> Self {
        Self::Wal(error)
    }
}

impl From<SpoolError> for ReplayError {
    fn from(error: SpoolError) -> Self {
        Self::Spool(error)
    }
}

/// Replays recovered WAL records into an engine starting after `base_seq`.
///
/// Public events and private reports are written as per-command frames to the
/// configured spools. Every recovered command appends a frame to each spool,
/// including empty frames for commands with no items or projection errors, so
/// public/private shipped progress can advance contiguously.
pub(crate) fn replay_records<E: SymbolEngine>(
    engine: &mut E,
    records: &[WalRecord],
    base_seq: u64,
    event_projection: &mut EventProjection,
    public_spool: Option<&EventSpoolWriter<MarketEventEnvelope>>,
    private_spool: Option<&EventSpoolWriter<PrivateReportEnvelope>>,
) -> Result<u64, ReplayError> {
    let mut last_seq = base_seq;
    for record in records {
        let expected = last_seq
            .checked_add(1)
            .ok_or_else(|| WalError::Corrupt("symbol sequence overflow".to_string()))?;
        if record.symbol_seq != expected {
            return Err(WalError::Sequence {
                expected,
                found: record.symbol_seq,
            }
            .into());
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
            Ok(batch) => {
                if let Some(spool) = public_spool {
                    spool.append(record.symbol_seq, &batch.public_events)?;
                }
                if let Some(spool) = private_spool {
                    spool.append(record.symbol_seq, &batch.private_reports)?;
                }
            }
            Err(error) => {
                tracing::warn!(
                    command_seq = record.symbol_seq,
                    error = %error,
                    "failed projecting recovered command events; appending empty spool frames"
                );
                if let Some(spool) = public_spool {
                    spool.append(record.symbol_seq, &[])?;
                }
                if let Some(spool) = private_spool {
                    spool.append(record.symbol_seq, &[])?;
                }
            }
        }
        last_seq = record.symbol_seq;
    }
    Ok(last_seq)
}
