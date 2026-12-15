//! Per-symbol state: the matching engine and order metadata.

use std::collections::HashMap;

use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};
use matching_engine_rs::{
    CancelError, Checkpoint as EngineCheckpoint, Engine, NewOrder, OrderId as EngineOrderId,
    Reject, Side as EngineSide, TimeInForce as EngineTimeInForce,
};

use super::order::{
    CancelAck, CancelRejectCode, CancelRequest, Order, OrderSnapshot, RejectCode, SubmitAck,
};
use crate::checkpoint::CheckpointError;

type MatchingEngine = Engine<i64, u64>;

/// Captured engine state and order registry for a symbol.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SymbolCheckpoint {
    pub symbol: Symbol,
    pub engine: EngineCheckpoint<i64, u64>,
    pub orders: Vec<OrderCheckpointRecord>,
}

/// One persisted order registry entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct OrderCheckpointRecord {
    pub order_id: OrderId,
    pub participant: ParticipantId,
    pub request_id: RequestId,
    pub symbol: Symbol,
    pub side: Side,
    pub price: i64,
    pub quantity: u64,
    pub time_in_force: TimeInForce,
}

/// Metadata for one live or terminal order in the registry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct OrderMetadata {
    pub participant: ParticipantId,
    pub request_id: RequestId,
    pub symbol: Symbol,
    pub side: Side,
    pub price: i64,
    pub quantity: u64,
    pub time_in_force: TimeInForce,
}

/// The command surface a symbol actor drives.
pub(crate) trait SymbolCommands: Send + 'static {
    fn submit(&mut self, order: &Order) -> SubmitAck;
    fn cancel(&mut self, cancel: &CancelRequest) -> CancelAck;
    fn checkpoint(&self) -> SymbolCheckpoint;
    fn restore(checkpoint: SymbolCheckpoint) -> Result<Self, CheckpointError>
    where
        Self: Sized;
}

/// One symbol's matching engine and order registry.
pub(crate) struct SymbolEngine {
    #[allow(dead_code)] // used once outputs and checkpoints need the symbol
    symbol: Symbol,
    engine: MatchingEngine,
    orders: HashMap<OrderId, OrderRecord>,
}

impl SymbolEngine {
    pub(crate) fn new(symbol: Symbol) -> Self {
        Self {
            symbol,
            engine: Engine::new(),
            orders: HashMap::new(),
        }
    }

    pub(crate) fn engine_sequence(&self) -> u64 {
        self.engine.sequence().get()
    }

    pub(crate) fn order_metadata(&self, order_id: OrderId) -> Option<OrderMetadata> {
        self.orders.get(&order_id).map(|record| OrderMetadata {
            participant: record.participant.clone(),
            request_id: record.request_id.clone(),
            symbol: record.symbol.clone(),
            side: record.side,
            price: record.price,
            quantity: record.quantity,
            time_in_force: record.time_in_force,
        })
    }

    pub(crate) fn submit(&mut self, order: &Order) -> SubmitAck {
        let new_order = new_order(order);
        let result = self.engine.submit(new_order);
        self.finish_submit(order, result)
    }

    pub(crate) fn submit_collecting(
        &mut self,
        order: &Order,
    ) -> (SubmitAck, Vec<matching_engine_rs::Event<i64, u64>>) {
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
        let record = OrderRecord {
            participant: order.participant.clone(),
            request_id: order.request_id.clone(),
            symbol: order.symbol.clone(),
            side: order.side,
            price: order.price,
            quantity: order.quantity,
            time_in_force: order.time_in_force,
        };
        let snapshot = record.snapshot(order_id);
        self.orders.insert(order_id, record);
        SubmitAck::Accepted { order: snapshot }
    }

    pub(crate) fn cancel(&mut self, cancel: &CancelRequest) -> CancelAck {
        let Some(record) = self.orders.get(&cancel.order_id) else {
            return CancelAck::Rejected {
                code: CancelRejectCode::OrderNotFound,
            };
        };
        if record.participant != cancel.participant {
            return CancelAck::Rejected {
                code: CancelRejectCode::OrderNotFound,
            };
        }
        let snapshot = record.snapshot(cancel.order_id);
        let result = self
            .engine
            .cancel(EngineOrderId::new(cancel.order_id.get()));
        finish_cancel(snapshot, result)
    }

    pub(crate) fn cancel_collecting(
        &mut self,
        cancel: &CancelRequest,
    ) -> (CancelAck, Vec<matching_engine_rs::Event<i64, u64>>) {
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
        let snapshot = record.snapshot(cancel.order_id);
        let mut events = Vec::new();
        let result = self
            .engine
            .cancel_to(EngineOrderId::new(cancel.order_id.get()), |event| {
                events.push(event)
            });
        (finish_cancel(snapshot, result), events)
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
            code: CancelRejectCode::OrderNotActive,
        },
        _ => panic!("unhandled matching engine cancel error"),
    }
}

impl SymbolEngine {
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
    ) -> Result<Self, CheckpointError> {
        let SymbolCheckpoint {
            symbol,
            engine: engine_checkpoint,
            orders: order_records,
        } = checkpoint;
        let mut orders = HashMap::new();
        for record in order_records {
            let order_id = record.order_id;
            let previous = orders.insert(
                order_id,
                OrderRecord {
                    participant: record.participant,
                    request_id: record.request_id,
                    symbol: record.symbol,
                    side: record.side,
                    price: record.price,
                    quantity: record.quantity,
                    time_in_force: record.time_in_force,
                },
            );
            if previous.is_some() {
                return Err(CheckpointError::Corrupt(format!(
                    "duplicate order {order_id} in checkpoint registry"
                )));
            }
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
        })
    }
}

impl SymbolCommands for SymbolEngine {
    fn submit(&mut self, order: &Order) -> SubmitAck {
        SymbolEngine::submit(self, order)
    }

    fn cancel(&mut self, cancel: &CancelRequest) -> CancelAck {
        SymbolEngine::cancel(self, cancel)
    }

    fn checkpoint(&self) -> SymbolCheckpoint {
        self.capture_checkpoint()
    }

    fn restore(checkpoint: SymbolCheckpoint) -> Result<Self, CheckpointError> {
        Self::restore_checkpoint(checkpoint)
    }
}

#[derive(Clone)]
struct OrderRecord {
    participant: ParticipantId,
    #[allow(dead_code)] // used when reports and idempotency land
    request_id: RequestId,
    symbol: Symbol,
    side: Side,
    price: i64,
    quantity: u64,
    time_in_force: TimeInForce,
}

impl OrderRecord {
    fn snapshot(&self, order_id: OrderId) -> OrderSnapshot {
        OrderSnapshot {
            order_id,
            symbol: self.symbol.clone(),
            side: self.side,
            price: self.price,
            quantity: self.quantity,
            time_in_force: self.time_in_force,
        }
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
