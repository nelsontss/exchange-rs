//! Per-symbol Event Projector: replays committed WAL commands through a shadow
//! SymbolEngine and publishes public market events and private participant
//! reports to Kafka.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crossbeam_channel::Sender;
use exchange_domain::{OrderId, ParticipantId, Side, Symbol, TimeInForce};
use exchange_proto::exchange::v1::{
    AckReport, BboChanged, BookLevel, CancelAckReport, DoneReason as ProtoDoneReason, DoneReport,
    FillReport, FillRole, LevelChanged, MarketEventEnvelope, OrderInfo, PrivateReportEnvelope,
    RejectReport, Side as ProtoSide, TimeInForce as ProtoTimeInForce, Trade, market_event_envelope,
    private_report_envelope,
};
use matching_engine_rs::{
    DoneReason as EngineDoneReason, Event as EngineEvent, EventKind, Level, Side as EngineSide,
};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::{EventPublisher, KafkaError, WalReader};
use crate::engine::symbol_actor::ActorControl;
use crate::engine::symbol_engine::{OrderMetadata, SymbolEngine};
use crate::engine::{CancelAck, CancelRejectCode, OrderSnapshot, RejectCode, SubmitAck};
use crate::wal::{WalCommand, WalError, WalRecord};

const MAX_EVENT_COMMAND_BATCH: u64 = 64;

/// Operational failure of the event projection pipeline (never written to WAL).
#[derive(Debug)]
enum ProjectionError {
    WalRead(WalError),
    EventSequenceOverflow,
    EventSequenceGap { expected: u64, found: u64 },
    MissingOrderMetadata(OrderId),
}

impl fmt::Display for ProjectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WalRead(error) => write!(formatter, "wal read for projection: {error}"),
            Self::EventSequenceOverflow => formatter.write_str("engine event sequence overflow"),
            Self::EventSequenceGap { expected, found } => {
                write!(
                    formatter,
                    "engine event sequence gap: expected {expected}, got {found}"
                )
            }
            Self::MissingOrderMetadata(order_id) => {
                write!(formatter, "missing order metadata for order {order_id}")
            }
        }
    }
}

impl From<WalError> for ProjectionError {
    fn from(error: WalError) -> Self {
        Self::WalRead(error)
    }
}

/// Startup handles for one symbol's Event Projector.
pub(crate) struct EventProjectorSpawn {
    pub shadow: SymbolEngine,
    pub wal_reader: Arc<dyn WalReader>,
    pub publisher: Arc<dyn EventPublisher>,
    pub processed_seq: u64,
    pub public_offset: u64,
}

struct PendingBatch {
    command_seq: u64,
    public_offset: u64,
    public_events: Vec<MarketEventEnvelope>,
    private_reports: Vec<PrivateReportEnvelope>,
}

pub(crate) fn spawn_event_projector(
    symbol: Symbol,
    spawn: EventProjectorSpawn,
    committed_seq: Arc<AtomicU64>,
    notify: Arc<Notify>,
    control: Sender<ActorControl>,
) -> JoinHandle<()> {
    tokio::spawn(run_event_projector(
        symbol,
        spawn,
        committed_seq,
        notify,
        control,
    ))
}

async fn run_event_projector(
    symbol: Symbol,
    spawn: EventProjectorSpawn,
    committed_seq: Arc<AtomicU64>,
    notify: Arc<Notify>,
    control: Sender<ActorControl>,
) {
    let EventProjectorSpawn {
        mut shadow,
        wal_reader,
        publisher,
        mut processed_seq,
        mut public_offset,
    } = spawn;
    let mut last_engine_seq = shadow.engine_sequence();
    let mut pending: Option<PendingBatch> = None;
    let mut failures: u32 = 0;

    loop {
        if let Some(batch) = pending.take() {
            let result = async {
                if !batch.public_events.is_empty() {
                    publisher
                        .publish_public(&symbol, &batch.public_events)
                        .await?;
                }
                if !batch.private_reports.is_empty() {
                    publisher
                        .publish_private(&symbol, &batch.private_reports)
                        .await?;
                }
                Ok::<(), KafkaError>(())
            }
            .await;
            match result {
                Ok(()) => {
                    processed_seq = batch.command_seq;
                    public_offset = batch.public_offset;
                    failures = 0;
                    if control
                        .send(ActorControl::EventsShipped {
                            seq: processed_seq,
                            public_offset,
                        })
                        .is_err()
                    {
                        return;
                    }
                }
                Err(error) => {
                    failures = failures.saturating_add(1);
                    tracing::warn!(
                        symbol = %symbol,
                        failures,
                        error = %error,
                        "event projector publish failed; retrying pending batch"
                    );
                    let shift = failures.min(7);
                    let backoff = Duration::from_millis(10u64 << shift).min(Duration::from_secs(1));
                    tokio::time::sleep(backoff).await;
                    pending = Some(batch);
                }
            }
            continue;
        }

        let target = committed_seq.load(Ordering::Acquire);
        if processed_seq < target {
            let chunk_target = target.min(processed_seq.saturating_add(MAX_EVENT_COMMAND_BATCH));
            let records = match wal_reader.read_committed(processed_seq, chunk_target) {
                Ok(records) if !records.is_empty() => records,
                Ok(_) => {
                    tracing::error!(
                        symbol = %symbol,
                        processed_seq,
                        chunk_target,
                        "event projector found no committed WAL records for target"
                    );
                    let _ = control.send(ActorControl::EventProjectorFailed);
                    return;
                }
                Err(error) => {
                    tracing::error!(
                        symbol = %symbol,
                        processed_seq,
                        chunk_target,
                        error = %error,
                        "event projector failed reading committed WAL"
                    );
                    let _ = control.send(ActorControl::EventProjectorFailed);
                    return;
                }
            };
            match build_batch(
                &mut shadow,
                &records,
                &mut public_offset,
                &mut last_engine_seq,
            ) {
                Ok(batch) => pending = Some(batch),
                Err(error) => {
                    tracing::error!(
                        symbol = %symbol,
                        command_seq = records.last().map(|record| record.symbol_seq),
                        error = %error,
                        "event projector failed building batch from shadow engine"
                    );
                    let _ = control.send(ActorControl::EventProjectorFailed);
                    return;
                }
            }
        } else {
            notify.notified().await;
        }
    }
}

struct EventCollector<'a> {
    shadow: &'a SymbolEngine,
    symbol: &'a Symbol,
    command_seq: u64,
    ts: i64,
    report_index: &'a mut u64,
    fill_index: &'a mut u64,
    public_offset: &'a mut u64,
    last_engine_seq: &'a mut u64,
    public_events: &'a mut Vec<MarketEventEnvelope>,
    private_reports: &'a mut Vec<PrivateReportEnvelope>,
}

impl EventCollector<'_> {
    fn apply_events(
        &mut self,
        events: impl IntoIterator<Item = EngineEvent<i64, u64>>,
    ) -> Result<(), ProjectionError> {
        for event in events {
            self.event(event)?;
        }
        Ok(())
    }

    fn event(&mut self, event: EngineEvent<i64, u64>) -> Result<(), ProjectionError> {
        let expected = self
            .last_engine_seq
            .checked_add(1)
            .ok_or(ProjectionError::EventSequenceOverflow)?;
        if event.sequence.get() != expected {
            return Err(ProjectionError::EventSequenceGap {
                expected,
                found: event.sequence.get(),
            });
        }
        *self.last_engine_seq = event.sequence.get();

        match event.kind {
            EventKind::Accepted { .. } | EventKind::Rested { .. } => {}
            EventKind::Fill(fill) => {
                let taker_side = from_engine_side(fill.taker_side);
                let offset = next_public_offset(self.public_offset);
                self.public_events.push(MarketEventEnvelope {
                    offset,
                    command_seq: self.command_seq,
                    ts_micros: self.ts,
                    symbol: self.symbol.as_str().to_string(),
                    kind: Some(market_event_envelope::Kind::Trade(Trade {
                        price_ticks: fill.price,
                        quantity_lots: fill.quantity,
                        taker_side: proto_side(taker_side),
                    })),
                });

                let fill_id = format!("fill-{}-{}", self.command_seq, *self.fill_index);
                *self.fill_index += 1;
                let taker_id = OrderId::new(fill.taker.get());
                let maker_id = OrderId::new(fill.maker.get());
                let taker = self
                    .shadow
                    .order_metadata(taker_id)
                    .ok_or(ProjectionError::MissingOrderMetadata(taker_id))?;
                let maker = self
                    .shadow
                    .order_metadata(maker_id)
                    .ok_or(ProjectionError::MissingOrderMetadata(maker_id))?;
                self.push_fill_report(
                    &taker,
                    taker_id,
                    FillRole::Taker,
                    fill.price,
                    fill.quantity,
                    taker_side,
                    &fill_id,
                );
                self.push_fill_report(
                    &maker,
                    maker_id,
                    FillRole::Maker,
                    fill.price,
                    fill.quantity,
                    taker_side,
                    &fill_id,
                );
            }
            EventKind::Done {
                id,
                reason,
                filled,
                remaining,
            } => {
                let order_id = OrderId::new(id.get());
                let metadata = self
                    .shadow
                    .order_metadata(order_id)
                    .ok_or(ProjectionError::MissingOrderMetadata(order_id))?;
                let reason = match reason {
                    EngineDoneReason::Filled => ProtoDoneReason::Filled,
                    EngineDoneReason::Cancelled => ProtoDoneReason::Cancelled,
                };
                self.push_private(
                    &metadata.participant,
                    &metadata.symbol,
                    private_report_envelope::Kind::Done(DoneReport {
                        order_id: order_id.to_string(),
                        reason: reason as i32,
                        filled_lots: filled,
                        remaining_lots: remaining,
                    }),
                );
            }
            EventKind::LevelChanged {
                side,
                price,
                quantity,
            } => {
                let offset = next_public_offset(self.public_offset);
                self.public_events.push(MarketEventEnvelope {
                    offset,
                    command_seq: self.command_seq,
                    ts_micros: self.ts,
                    symbol: self.symbol.as_str().to_string(),
                    kind: Some(market_event_envelope::Kind::LevelChanged(LevelChanged {
                        side: proto_side(from_engine_side(side)),
                        price_ticks: price,
                        quantity_lots: quantity,
                    })),
                });
            }
            EventKind::BboChanged { bid, ask } => {
                let offset = next_public_offset(self.public_offset);
                self.public_events.push(MarketEventEnvelope {
                    offset,
                    command_seq: self.command_seq,
                    ts_micros: self.ts,
                    symbol: self.symbol.as_str().to_string(),
                    kind: Some(market_event_envelope::Kind::BboChanged(BboChanged {
                        bid: book_level(bid),
                        ask: book_level(ask),
                    })),
                });
            }
            _ => {}
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn push_fill_report(
        &mut self,
        metadata: &OrderMetadata,
        order_id: OrderId,
        role: FillRole,
        price: i64,
        quantity: u64,
        taker_side: Side,
        fill_id: &str,
    ) {
        self.push_private(
            &metadata.participant,
            &metadata.symbol,
            private_report_envelope::Kind::Fill(FillReport {
                fill_id: fill_id.to_string(),
                request_id: metadata.request_id.as_str().to_string(),
                order_id: order_id.to_string(),
                price_ticks: price,
                quantity_lots: quantity,
                side: proto_side(metadata.side),
                role: role as i32,
                taker_side: proto_side(taker_side),
            }),
        );
    }

    fn push_private(
        &mut self,
        participant: &ParticipantId,
        symbol: &Symbol,
        kind: private_report_envelope::Kind,
    ) {
        let index = *self.report_index;
        *self.report_index += 1;
        self.private_reports.push(PrivateReportEnvelope {
            event_id: format!("evt-{}-{index}", self.command_seq),
            command_seq: self.command_seq,
            ts_micros: self.ts,
            symbol: symbol.as_str().to_string(),
            participant: participant.as_str().to_string(),
            kind: Some(kind),
        });
    }
}

fn build_batch(
    shadow: &mut SymbolEngine,
    records: &[WalRecord],
    public_offset: &mut u64,
    last_engine_seq: &mut u64,
) -> Result<PendingBatch, ProjectionError> {
    let mut public_events = Vec::new();
    let mut private_reports = Vec::new();
    let mut command_seq = 0;

    for record in records {
        command_seq = record.symbol_seq;
        let ts = record.ts;
        let mut report_index = 0u64;
        let mut fill_index = 0u64;

        match &record.command {
            WalCommand::Submit(order) => {
                let (ack, events) = shadow.submit_collecting(order);
                let mut collector = collector_for_symbol(
                    shadow,
                    &order.symbol,
                    record.symbol_seq,
                    ts,
                    &mut report_index,
                    &mut fill_index,
                    public_offset,
                    last_engine_seq,
                    &mut public_events,
                    &mut private_reports,
                );
                match ack {
                    SubmitAck::Accepted { order: snapshot } => collector.push_private(
                        &order.participant,
                        &order.symbol,
                        private_report_envelope::Kind::Ack(AckReport {
                            request_id: order.request_id.as_str().to_string(),
                            order: Some(order_info(snapshot)),
                        }),
                    ),
                    SubmitAck::Rejected { code } => collector.push_private(
                        &order.participant,
                        &order.symbol,
                        private_report_envelope::Kind::Reject(RejectReport {
                            request_id: order.request_id.as_str().to_string(),
                            code: submit_reject_code(code).to_string(),
                        }),
                    ),
                }
                collector.apply_events(events)?;
            }
            WalCommand::Cancel(cancel) => {
                let (ack, events) = shadow.cancel_collecting(cancel);
                let mut collector = collector_for_symbol(
                    shadow,
                    &cancel.symbol,
                    record.symbol_seq,
                    ts,
                    &mut report_index,
                    &mut fill_index,
                    public_offset,
                    last_engine_seq,
                    &mut public_events,
                    &mut private_reports,
                );
                match ack {
                    CancelAck::Cancelled { order } => collector.push_private(
                        &cancel.participant,
                        &cancel.symbol,
                        private_report_envelope::Kind::CancelAck(CancelAckReport {
                            request_id: cancel.request_id.as_str().to_string(),
                            order: Some(order_info(order)),
                        }),
                    ),
                    CancelAck::Rejected { code } => collector.push_private(
                        &cancel.participant,
                        &cancel.symbol,
                        private_report_envelope::Kind::Reject(RejectReport {
                            request_id: cancel.request_id.as_str().to_string(),
                            code: cancel_reject_code(code).to_string(),
                        }),
                    ),
                }
                collector.apply_events(events)?;
            }
        }
    }

    Ok(PendingBatch {
        command_seq,
        public_offset: *public_offset,
        public_events,
        private_reports,
    })
}

#[allow(clippy::too_many_arguments)]
fn collector_for_symbol<'a>(
    shadow: &'a SymbolEngine,
    symbol: &'a Symbol,
    command_seq: u64,
    ts: i64,
    report_index: &'a mut u64,
    fill_index: &'a mut u64,
    public_offset: &'a mut u64,
    last_engine_seq: &'a mut u64,
    public_events: &'a mut Vec<MarketEventEnvelope>,
    private_reports: &'a mut Vec<PrivateReportEnvelope>,
) -> EventCollector<'a> {
    EventCollector {
        shadow,
        symbol,
        command_seq,
        ts,
        report_index,
        fill_index,
        public_offset,
        last_engine_seq,
        public_events,
        private_reports,
    }
}

fn next_public_offset(public_offset: &mut u64) -> u64 {
    *public_offset += 1;
    *public_offset
}

fn from_engine_side(side: EngineSide) -> Side {
    match side {
        EngineSide::Bid => Side::Buy,
        EngineSide::Ask => Side::Sell,
    }
}

fn proto_side(side: Side) -> i32 {
    match side {
        Side::Buy => ProtoSide::Buy as i32,
        Side::Sell => ProtoSide::Sell as i32,
    }
}

fn proto_time_in_force(time_in_force: TimeInForce) -> i32 {
    match time_in_force {
        TimeInForce::Gtc => ProtoTimeInForce::Gtc as i32,
        TimeInForce::PostOnly => ProtoTimeInForce::PostOnly as i32,
        TimeInForce::Ioc => ProtoTimeInForce::Ioc as i32,
        TimeInForce::Fok => ProtoTimeInForce::Fok as i32,
    }
}

fn order_info(order: OrderSnapshot) -> OrderInfo {
    OrderInfo {
        order_id: order.order_id.to_string(),
        symbol: order.symbol.as_str().to_string(),
        side: proto_side(order.side),
        price_ticks: order.price,
        quantity_lots: order.quantity,
        time_in_force: proto_time_in_force(order.time_in_force),
    }
}

fn submit_reject_code(code: RejectCode) -> &'static str {
    code.as_str()
}

fn cancel_reject_code(code: CancelRejectCode) -> &'static str {
    code.as_str()
}

fn book_level(level: Option<Level<i64, u64>>) -> Option<BookLevel> {
    level.map(|level| BookLevel {
        price_ticks: level.price,
        quantity_lots: level.quantity,
    })
}

#[cfg(test)]
mod tests {
    use exchange_domain::{ParticipantId, RequestId, Side, Symbol, TimeInForce};

    use super::*;
    use crate::engine::Order;
    use crate::engine::symbol_engine::SymbolEngine;
    use crate::wal::{WalCommand, WalRecord};

    fn order(request_id: &str, side: Side, price: i64, quantity: u64) -> Order {
        Order {
            symbol: Symbol::from("BTC-USD"),
            request_id: RequestId::from(request_id),
            participant: ParticipantId::from("maker"),
            side,
            price,
            quantity,
            time_in_force: TimeInForce::Gtc,
        }
    }

    #[test]
    fn sweep_over_broadcast_capacity_collects_all_events() {
        let mut shadow = SymbolEngine::new(Symbol::from("BTC-USD"));
        for level in 0..1024 {
            let resting = order(&format!("rest-{level}"), Side::Sell, 100 + level, 1);
            let (ack, _) = shadow.submit_collecting(&resting);
            assert!(matches!(ack, SubmitAck::Accepted { .. }));
        }

        let mut public_offset = 0;
        let mut last_engine_seq = shadow.engine_sequence();
        let sweep = order("sweep", Side::Buy, 10_000, 1_024);
        let sweep = Order {
            time_in_force: TimeInForce::Ioc,
            ..sweep
        };
        let record = WalRecord {
            symbol_seq: 1,
            ts: 42,
            command: WalCommand::Submit(sweep),
        };
        let batch = build_batch(
            &mut shadow,
            &[record],
            &mut public_offset,
            &mut last_engine_seq,
        )
        .expect("sweeping > broadcast capacity must collect every event");

        // 1024 trades + 1024 level changes + 1024 BBO changes.
        assert_eq!(batch.public_events.len(), 3 * 1024);
        for (index, event) in batch.public_events.iter().enumerate() {
            assert_eq!(event.offset, index as u64 + 1);
        }
        // Ack + 2048 fill reports (taker/maker) + 1024 maker done + taker done.
        assert_eq!(batch.private_reports.len(), 1 + 2048 + 1024 + 1);
        assert!(last_engine_seq > 4_096);
    }
}
