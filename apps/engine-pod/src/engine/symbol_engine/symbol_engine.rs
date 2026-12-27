//! Concrete per-symbol engine: matching engine + order registry + checkpoints.

use std::collections::{HashMap, HashSet};

use exchange_domain::{OrderId, Side, Symbol, TimeInForce};
use matching_engine_rs::{
    CancelError, Engine, EventKind, NewOrder, OrderId as EngineOrderId, Reject, Side as EngineSide,
    TimeInForce as EngineTimeInForce,
};

use super::{OrderCheckpointRecord, OrderMetadata, SymbolCheckpoint, SymbolEngine};
use crate::checkpoint::CheckpointError;
use crate::engine::order::{
    CancelAck, CancelRejectCode, CancelRequest, Order, OrderSnapshot, RejectCode, SubmitAck,
};
use crate::engine::snapshot::{BookLevelSnapshot, BookSnapshot};

type MatchingEngine = Engine<i64, u64>;

/// One symbol's matching engine and order registry.
pub(crate) struct MatchingSymbolEngine {
    #[allow(dead_code)] // used once outputs and checkpoints need the symbol
    symbol: Symbol,
    engine: MatchingEngine,
    orders: HashMap<OrderId, OrderMetadata>,
    latest_command_seq: u64,
}

impl MatchingSymbolEngine {
    pub(crate) fn new(symbol: Symbol) -> Self {
        Self {
            symbol,
            engine: Engine::new(),
            orders: HashMap::new(),
            latest_command_seq: 0,
        }
    }

    pub(crate) fn engine_sequence(&self) -> u64 {
        self.engine.sequence().get()
    }

    /// Captures the public-safe L2 book at the engine's latest applied command.
    pub(crate) fn public_book_snapshot(&self) -> BookSnapshot {
        let book = self.engine.book();
        BookSnapshot {
            symbol: self.symbol.clone(),
            latest_command_seq: self.latest_command_seq,
            bids: book
                .bids()
                .map(|level| BookLevelSnapshot {
                    price_ticks: level.price,
                    quantity_lots: level.quantity,
                })
                .collect(),
            asks: book
                .asks()
                .map(|level| BookLevelSnapshot {
                    price_ticks: level.price,
                    quantity_lots: level.quantity,
                })
                .collect(),
        }
    }

    pub(crate) fn order_metadata(&self, order_id: OrderId) -> Option<&OrderMetadata> {
        self.orders.get(&order_id)
    }

    pub(crate) fn submit(&mut self, order: &Order, command_seq: u64) -> SubmitAck {
        let (ack, events) = self.submit_collecting(order, command_seq);
        self.retire_completed(&events);
        ack
    }

    pub(crate) fn submit_collecting(
        &mut self,
        order: &Order,
        command_seq: u64,
    ) -> (SubmitAck, Vec<matching_engine_rs::Event<i64, u64>>) {
        self.latest_command_seq = command_seq;
        let new_order = new_order(order);
        let mut events = Vec::new();
        let result = self.engine.submit_to(new_order, |event| events.push(event));
        (self.finish_submit(order, result), events)
    }

    fn finish_submit(&mut self, order: &Order, result: Result<EngineOrderId, Reject>) -> SubmitAck {
        let engine_order_id = match result {
            Ok(id) => id,
            Err(reject) => {
                return SubmitAck::Rejected {
                    code: reject_code(reject),
                };
            }
        };

        let order_id = OrderId::new(engine_order_id.get());
        let metadata = OrderMetadata {
            participant: order.participant.clone(),
            request_id: order.request_id.clone(),
            symbol: order.symbol.clone(),
            side: order.side,
            price: order.price,
            quantity: order.quantity,
            time_in_force: order.time_in_force,
        };
        let snapshot = order_snapshot(order_id, &metadata);
        self.orders.insert(order_id, metadata);
        SubmitAck::Accepted { order: snapshot }
    }

    pub(crate) fn cancel(&mut self, cancel: &CancelRequest, command_seq: u64) -> CancelAck {
        let (ack, events) = self.cancel_collecting(cancel, command_seq);
        self.retire_completed(&events);
        ack
    }

    pub(crate) fn cancel_collecting(
        &mut self,
        cancel: &CancelRequest,
        command_seq: u64,
    ) -> (CancelAck, Vec<matching_engine_rs::Event<i64, u64>>) {
        self.latest_command_seq = command_seq;
        let Some(record) = self.orders.get(&cancel.order_id) else {
            return (
                CancelAck::Rejected {
                    code: CancelRejectCode::OrderNotFound,
                },
                Vec::new(),
            );
        };
        if record.participant != cancel.participant {
            return (
                CancelAck::Rejected {
                    code: CancelRejectCode::OrderNotFound,
                },
                Vec::new(),
            );
        }
        let snapshot = order_snapshot(cancel.order_id, record);
        let mut events = Vec::new();
        let result = self
            .engine
            .cancel_to(EngineOrderId::new(cancel.order_id.get()), |event| {
                events.push(event)
            });
        (finish_cancel(snapshot, result), events)
    }

    pub(crate) fn capture_checkpoint(&self) -> SymbolCheckpoint {
        let mut orders: Vec<_> = self
            .orders
            .iter()
            .map(|(order_id, record)| OrderCheckpointRecord {
                order_id: *order_id,
                participant: record.participant.clone(),
                request_id: record.request_id.clone(),
                symbol: record.symbol.clone(),
                side: record.side,
                price: record.price,
                quantity: record.quantity,
                time_in_force: record.time_in_force,
            })
            .collect();
        orders.sort_by_key(|record| record.order_id);
        SymbolCheckpoint {
            symbol: self.symbol.clone(),
            engine: self.engine.checkpoint(),
            orders,
        }
    }

    pub(crate) fn restore_checkpoint(
        checkpoint: SymbolCheckpoint,
        latest_command_seq: u64,
    ) -> Result<Self, CheckpointError> {
        let SymbolCheckpoint {
            symbol,
            engine: engine_checkpoint,
            orders: mut order_records,
        } = checkpoint;
        // Older checkpoints also contain terminal orders. Validate uniqueness
        // before filtering, without allocating a second full historical map.
        order_records.sort_unstable_by_key(|r| r.order_id);
        if let Some(pair) = order_records
            .windows(2)
            .find(|p| p[0].order_id == p[1].order_id)
        {
            return Err(CheckpointError::Corrupt(format!(
                "duplicate order {} in checkpoint registry",
                pair[0].order_id
            )));
        }
        let live: HashSet<_> = engine_checkpoint
            .levels
            .iter()
            .flat_map(|level| &level.orders)
            .map(|order| OrderId::new(order.id.get()))
            .collect();
        let mut orders = HashMap::with_capacity(live.len());
        for record in order_records {
            if !live.contains(&record.order_id) {
                continue;
            }
            let order_id = record.order_id;
            orders.insert(
                order_id,
                OrderMetadata {
                    participant: record.participant,
                    request_id: record.request_id,
                    symbol: record.symbol,
                    side: record.side,
                    price: record.price,
                    quantity: record.quantity,
                    time_in_force: record.time_in_force,
                },
            );
        }

        for level in &engine_checkpoint.levels {
            let side = from_engine_side(level.side);
            for order in &level.orders {
                let order_id = OrderId::new(order.id.get());
                let record = orders.get(&order_id).ok_or_else(|| {
                    CheckpointError::Corrupt(format!(
                        "live checkpoint order {order_id} is missing from registry"
                    ))
                })?;
                if record.side != side || record.price != level.price {
                    return Err(CheckpointError::Corrupt(format!(
                        "checkpoint order {order_id} does not match its book level"
                    )));
                }
                let total = order.filled.checked_add(order.remaining).ok_or_else(|| {
                    CheckpointError::Corrupt("checkpoint quantity overflow".to_string())
                })?;
                if record.quantity != total {
                    return Err(CheckpointError::Corrupt(format!(
                        "checkpoint order {order_id} quantity does not match registry"
                    )));
                }
            }
        }

        let engine = Engine::restore(engine_checkpoint)
            .map_err(|error| CheckpointError::Corrupt(format!("engine checkpoint: {error}")))?;
        Ok(Self {
            symbol,
            engine,
            orders,
            latest_command_seq,
        })
    }
}

fn new_order(order: &Order) -> NewOrder<i64, u64> {
    match order.side {
        Side::Buy => NewOrder::buy(order.price, order.quantity),
        Side::Sell => NewOrder::sell(order.price, order.quantity),
    }
    .time_in_force(to_engine_tif(order.time_in_force))
}

fn finish_cancel(snapshot: OrderSnapshot, result: Result<u64, CancelError>) -> CancelAck {
    match result {
        Ok(_) => CancelAck::Cancelled { order: snapshot },
        Err(CancelError::Unknown(_)) => CancelAck::Rejected {
            code: CancelRejectCode::OrderNotFound,
        },
        _ => panic!("unhandled matching engine cancel error"),
    }
}

impl SymbolEngine for MatchingSymbolEngine {
    fn submit(&mut self, order: &Order, command_seq: u64) -> SubmitAck {
        MatchingSymbolEngine::submit(self, order, command_seq)
    }

    fn cancel(&mut self, cancel: &CancelRequest, command_seq: u64) -> CancelAck {
        MatchingSymbolEngine::cancel(self, cancel, command_seq)
    }

    fn submit_collecting(
        &mut self,
        order: &Order,
        command_seq: u64,
    ) -> (SubmitAck, Vec<matching_engine_rs::Event<i64, u64>>) {
        MatchingSymbolEngine::submit_collecting(self, order, command_seq)
    }

    fn cancel_collecting(
        &mut self,
        cancel: &CancelRequest,
        command_seq: u64,
    ) -> (CancelAck, Vec<matching_engine_rs::Event<i64, u64>>) {
        MatchingSymbolEngine::cancel_collecting(self, cancel, command_seq)
    }

    fn retire_completed(&mut self, events: &[matching_engine_rs::Event<i64, u64>]) {
        for event in events {
            if let EventKind::Done { id, .. } = &event.kind {
                self.orders.remove(&OrderId::new(id.get()));
            }
        }
    }

    fn engine_sequence(&self) -> u64 {
        MatchingSymbolEngine::engine_sequence(self)
    }

    fn order_metadata(&self, order_id: OrderId) -> Option<&OrderMetadata> {
        MatchingSymbolEngine::order_metadata(self, order_id)
    }

    fn public_book_snapshot(&self) -> BookSnapshot {
        MatchingSymbolEngine::public_book_snapshot(self)
    }

    fn checkpoint(&self) -> SymbolCheckpoint {
        self.capture_checkpoint()
    }

    fn restore(
        checkpoint: SymbolCheckpoint,
        latest_command_seq: u64,
    ) -> Result<Self, CheckpointError> {
        Self::restore_checkpoint(checkpoint, latest_command_seq)
    }
}

fn order_snapshot(order_id: OrderId, metadata: &OrderMetadata) -> OrderSnapshot {
    OrderSnapshot {
        order_id,
        symbol: metadata.symbol.clone(),
        side: metadata.side,
        price: metadata.price,
        quantity: metadata.quantity,
        time_in_force: metadata.time_in_force,
    }
}

fn from_engine_side(side: EngineSide) -> Side {
    match side {
        EngineSide::Bid => Side::Buy,
        EngineSide::Ask => Side::Sell,
    }
}

fn to_engine_tif(time_in_force: TimeInForce) -> EngineTimeInForce {
    match time_in_force {
        TimeInForce::Gtc => EngineTimeInForce::Gtc,
        TimeInForce::PostOnly => EngineTimeInForce::PostOnly,
        TimeInForce::Ioc => EngineTimeInForce::Ioc,
        TimeInForce::Fok => EngineTimeInForce::Fok,
    }
}

fn reject_code(reject: Reject) -> RejectCode {
    match reject {
        Reject::QuantityNotPositive => RejectCode::QuantityNotPositive,
        Reject::WouldCross => RejectCode::WouldCross,
        Reject::InsufficientLiquidity => RejectCode::InsufficientLiquidity,
        Reject::QuantityOverflow => RejectCode::QuantityOverflow,
        Reject::IdExhausted => RejectCode::IdExhausted,
        _ => panic!("unhandled matching engine reject"),
    }
}
