//! Event projection: maps authoritative engine events to public market events
//! and private participant reports, and contains the mapping helpers.

use std::fmt;
use std::fmt::Write as _;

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

use crate::engine::SymbolEngine;
use crate::engine::symbol_engine::OrderMetadata;
use crate::engine::{CancelAck, CancelRejectCode, Order, OrderSnapshot, RejectCode, SubmitAck};

/// Operational failure of event projection (never written to WAL).
#[derive(Debug)]
pub(crate) enum ProjectionError {
    EventSequenceOverflow,
    EventSequenceGap { expected: u64, found: u64 },
    MissingOrderMetadata(OrderId),
}

impl fmt::Display for ProjectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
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

impl std::error::Error for ProjectionError {}

/// Best-effort batch of projected events ready for Kafka publishing.
#[derive(Debug, Default)]
pub(crate) struct EventBatch {
    pub(crate) public_events: Vec<MarketEventEnvelope>,
    pub(crate) private_reports: Vec<PrivateReportEnvelope>,
}

/// Projection state carried by the symbol actor across live commands and WAL
/// replay.
pub(crate) struct EventProjection {
    public_offset: u64,
    last_engine_seq: u64,
}

impl EventProjection {
    pub(crate) fn new(public_offset: u64, last_engine_seq: u64) -> Self {
        Self {
            public_offset,
            last_engine_seq,
        }
    }

    pub(crate) fn public_offset(&self) -> u64 {
        self.public_offset
    }

    pub(crate) fn project_submit<E: SymbolEngine>(
        &mut self,
        engine: &mut E,
        order: &Order,
        command_seq: u64,
        ts: i64,
        ack: &SubmitAck,
        events: Vec<EngineEvent<i64, u64>>,
    ) -> Result<EventBatch, ProjectionError> {
        let mut batch = EventBatch::default();
        let mut report_index = 0u64;
        let mut fill_index = 0u64;
        let mut collector = EventCollector {
            engine,
            symbol: &order.symbol,
            command_seq,
            ts,
            report_index: &mut report_index,
            fill_index: &mut fill_index,
            public_offset: &mut self.public_offset,
            last_engine_seq: &mut self.last_engine_seq,
            public_events: &mut batch.public_events,
            private_reports: &mut batch.private_reports,
        };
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
                    code: submit_reject_code(*code).to_string(),
                }),
            ),
        }
        let result = collector.apply_events(&events);
        engine.retire_completed(&events);
        result.map(|()| batch)
    }

    pub(crate) fn project_cancel<E: SymbolEngine>(
        &mut self,
        engine: &mut E,
        cancel: &crate::engine::CancelRequest,
        command_seq: u64,
        ts: i64,
        ack: &CancelAck,
        events: Vec<EngineEvent<i64, u64>>,
    ) -> Result<EventBatch, ProjectionError> {
        let mut batch = EventBatch::default();
        let mut report_index = 0u64;
        let mut fill_index = 0u64;
        let mut collector = EventCollector {
            engine,
            symbol: &cancel.symbol,
            command_seq,
            ts,
            report_index: &mut report_index,
            fill_index: &mut fill_index,
            public_offset: &mut self.public_offset,
            last_engine_seq: &mut self.last_engine_seq,
            public_events: &mut batch.public_events,
            private_reports: &mut batch.private_reports,
        };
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
                    code: cancel_reject_code(*code).to_string(),
                }),
            ),
        }
        let result = collector.apply_events(&events);
        engine.retire_completed(&events);
        result.map(|()| batch)
    }
}

struct EventCollector<'a, E: SymbolEngine> {
    engine: &'a E,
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

impl<E: SymbolEngine> EventCollector<'_, E> {
    fn apply_events(&mut self, events: &[EngineEvent<i64, u64>]) -> Result<(), ProjectionError> {
        for event in events {
            self.event(event)?;
        }
        Ok(())
    }

    fn event(&mut self, event: &EngineEvent<i64, u64>) -> Result<(), ProjectionError> {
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

        match &event.kind {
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

                let symbol_key = symbol_id(self.symbol);
                let fill_id = format!(
                    "fill-{}-{}-{}",
                    symbol_key, self.command_seq, *self.fill_index
                );
                *self.fill_index += 1;
                let taker_id = OrderId::new(fill.taker.get());
                let maker_id = OrderId::new(fill.maker.get());
                let engine = self.engine;
                let taker = engine
                    .order_metadata(taker_id)
                    .ok_or(ProjectionError::MissingOrderMetadata(taker_id))?;
                let maker = engine
                    .order_metadata(maker_id)
                    .ok_or(ProjectionError::MissingOrderMetadata(maker_id))?;
                self.push_fill_report(
                    taker,
                    taker_id,
                    FillRole::Taker,
                    fill.price,
                    fill.quantity,
                    taker_side,
                    &fill_id,
                );
                self.push_fill_report(
                    maker,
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
                    .engine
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
                        filled_lots: *filled,
                        remaining_lots: *remaining,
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
                        side: proto_side(from_engine_side(*side)),
                        price_ticks: *price,
                        quantity_lots: *quantity,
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
                        bid: book_level(bid.as_ref()),
                        ask: book_level(ask.as_ref()),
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
            event_id: format!("evt-{}-{}-{index}", symbol_id(symbol), self.command_seq),
            command_seq: self.command_seq,
            ts_micros: self.ts,
            symbol: symbol.as_str().to_string(),
            participant: participant.as_str().to_string(),
            kind: Some(kind),
            report_index: index,
        });
    }
}

fn symbol_id(symbol: &Symbol) -> String {
    let mut encoded = String::with_capacity(symbol.as_str().len() * 2);
    for byte in symbol.as_str().bytes() {
        let _ = write!(encoded, "{byte:02x}");
    }
    encoded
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

fn order_info(order: &OrderSnapshot) -> OrderInfo {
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

fn book_level(level: Option<&Level<i64, u64>>) -> Option<BookLevel> {
    level.map(|level| BookLevel {
        price_ticks: level.price,
        quantity_lots: level.quantity,
    })
}

#[cfg(test)]
mod tests {
    use exchange_domain::{ParticipantId, RequestId, Side, Symbol, TimeInForce};
    use exchange_proto::exchange::v1::market_event_envelope;

    use super::*;
    use crate::engine::MatchingSymbolEngine;
    use crate::engine::Order;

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
    fn only_live_orders_survive_projection_and_legacy_restore() {
        use crate::engine::CancelRequest;
        let mut engine = MatchingSymbolEngine::new(Symbol::from("BTC-USD"));
        let mut projection = EventProjection::new(0, 0);
        let maker = order("rest", Side::Sell, 100, 3);
        let (ack, events) = engine.submit_collecting(&maker, 1);
        projection
            .project_submit(&mut engine, &maker, 1, 1, &ack, events)
            .unwrap();
        let mut taker = order("take", Side::Buy, 100, 1);
        taker.time_in_force = TimeInForce::Fok;
        let (ack, events) = engine.submit_collecting(&taker, 2);
        // Both sides must still be attributable until the fill and done reports exist.
        let legacy = engine.checkpoint();
        assert_eq!(legacy.orders.len(), 2);
        let batch = projection
            .project_submit(&mut engine, &taker, 2, 2, &ack, events)
            .unwrap();
        assert_eq!(batch.private_reports.len(), 4);
        let active = engine.checkpoint();
        assert_eq!(active.orders.len(), 1);
        let maker_id = active.orders[0].order_id;
        assert_eq!(active.orders[0].request_id, maker.request_id);
        let mut restored = MatchingSymbolEngine::restore_checkpoint(legacy.clone(), 2).unwrap();
        assert_eq!(restored.checkpoint(), active);
        let mut duplicate = legacy;
        duplicate.orders.push(duplicate.orders[1].clone());
        assert!(MatchingSymbolEngine::restore_checkpoint(duplicate, 2).is_err());
        let cancel = CancelRequest {
            symbol: maker.symbol,
            request_id: RequestId::from("cancel"),
            participant: maker.participant,
            order_id: maker_id,
        };
        let (ack, events) = restored.cancel_collecting(&cancel, 3);
        let batch = projection
            .project_cancel(&mut restored, &cancel, 3, 3, &ack, events)
            .unwrap();
        assert_eq!(batch.private_reports.len(), 2);
        assert!(restored.checkpoint().orders.is_empty());
        assert!(matches!(
            restored.cancel(&cancel, 4),
            CancelAck::Rejected {
                code: CancelRejectCode::OrderNotFound
            }
        ));
    }

    #[test]
    fn unfilled_ioc_orders_do_not_accumulate_between_checkpoints() {
        let mut engine = MatchingSymbolEngine::new(Symbol::from("BTC-USD"));
        let mut projection = EventProjection::new(0, 0);
        for sequence in 1..=1000 {
            let mut ioc = order(&format!("ioc-{sequence}"), Side::Buy, 100, 1);
            ioc.time_in_force = TimeInForce::Ioc;
            let (ack, events) = engine.submit_collecting(&ioc, sequence);
            assert!(matches!(ack, SubmitAck::Accepted { .. }));
            let batch = projection
                .project_submit(&mut engine, &ioc, sequence, 1, &ack, events)
                .unwrap();
            assert_eq!(batch.private_reports.len(), 2);
        }
        assert!(engine.checkpoint().orders.is_empty());
    }

    #[test]
    fn sweep_over_broadcast_capacity_collects_all_events() {
        let mut engine = MatchingSymbolEngine::new(Symbol::from("BTC-USD"));
        for level in 0..1024 {
            let resting = order(&format!("rest-{level}"), Side::Sell, 100 + level, 1);
            let (ack, _) = engine.submit_collecting(&resting, 0);
            assert!(matches!(ack, SubmitAck::Accepted { .. }));
        }

        let mut projection = EventProjection::new(0, engine.engine_sequence());
        let sweep = order("sweep", Side::Buy, 10_000, 1_024);
        let sweep = Order {
            time_in_force: TimeInForce::Ioc,
            ..sweep
        };
        let (ack, events) = engine.submit_collecting(&sweep, 1);
        let batch = projection
            .project_submit(&mut engine, &sweep, 1, 42, &ack, events)
            .expect("sweeping > broadcast capacity must collect every event");

        // 1024 trades + 1024 level changes + 1024 BBO changes.
        assert_eq!(batch.public_events.len(), 3 * 1024);
        for (index, event) in batch.public_events.iter().enumerate() {
            assert_eq!(event.offset, index as u64 + 1);
            assert!(matches!(
                event.kind,
                Some(market_event_envelope::Kind::Trade(_))
                    | Some(market_event_envelope::Kind::LevelChanged(_))
                    | Some(market_event_envelope::Kind::BboChanged(_))
            ));
        }
        // Ack + 2048 fill reports (taker/maker) + 1024 maker done + taker done.
        assert_eq!(batch.private_reports.len(), 1 + 2048 + 1024 + 1);
        assert!(engine.checkpoint().orders.is_empty());
    }

    #[test]
    fn event_and_fill_ids_include_symbol_and_report_index() {
        assert_ne!(
            symbol_id(&Symbol::from("BTC-USD")),
            symbol_id(&Symbol::from("ETH-USD"))
        );
        let mut btc_engine = MatchingSymbolEngine::new(Symbol::from("BTC-USD"));
        let resting = order("rest", Side::Sell, 100, 1);
        let (ack, _) = btc_engine.submit_collecting(&resting, 0);
        assert!(matches!(ack, SubmitAck::Accepted { .. }));
        let taker = Order {
            symbol: Symbol::from("BTC-USD"),
            request_id: RequestId::from("take"),
            participant: ParticipantId::from("taker"),
            side: Side::Buy,
            price: 100,
            quantity: 1,
            time_in_force: TimeInForce::Ioc,
        };
        let mut projection = EventProjection::new(0, btc_engine.engine_sequence());
        let (ack, events) = btc_engine.submit_collecting(&taker, 1);
        let batch = projection
            .project_submit(&mut btc_engine, &taker, 1, 2, &ack, events)
            .expect("project");
        assert_eq!(batch.private_reports[0].report_index, 0);
        assert!(
            batch.private_reports[0]
                .event_id
                .starts_with(&format!("evt-{}-1-0", symbol_id(&Symbol::from("BTC-USD"))))
        );
        let fill = batch
            .private_reports
            .iter()
            .find_map(|report| match &report.kind {
                Some(private_report_envelope::Kind::Fill(fill)) => Some(fill),
                _ => None,
            })
            .expect("fill report");
        assert!(
            fill.fill_id
                .starts_with(&format!("fill-{}-1-0", symbol_id(&Symbol::from("BTC-USD"))))
        );
    }
}
