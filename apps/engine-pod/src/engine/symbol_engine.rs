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
use crate::wal::WalError;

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

/// The command surface a symbol actor drives.
pub(crate) trait SymbolCommands: Send + 'static {
    fn submit(&mut self, order: &Order) -> SubmitAck;
    fn cancel(&mut self, cancel: &CancelRequest) -> CancelAck;
    fn checkpoint(&self) -> SymbolCheckpoint;
    fn restore(checkpoint: SymbolCheckpoint) -> Result<Self, WalError>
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

    pub(crate) fn submit(&mut self, order: &Order) -> SubmitAck {
        let new_order = match order.side {
            Side::Buy => NewOrder::buy(order.price, order.quantity),
            Side::Sell => NewOrder::sell(order.price, order.quantity),
        }
        .time_in_force(to_engine_tif(order.time_in_force));

        let engine_order_id = match self.engine.submit(new_order) {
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

        match self
            .engine
            .cancel(EngineOrderId::new(cancel.order_id.get()))
        {
            Ok(_) => CancelAck::Cancelled { order: snapshot },
            Err(CancelError::Unknown(_)) => CancelAck::Rejected {
                code: CancelRejectCode::OrderNotActive,
            },
            _ => panic!("unhandled matching engine cancel error"),
        }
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

    pub(crate) fn restore_checkpoint(checkpoint: SymbolCheckpoint) -> Result<Self, WalError> {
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
                return Err(WalError::Corrupt(format!(
                    "duplicate order {order_id} in checkpoint registry"
                )));
            }
        }

        for level in &engine_checkpoint.levels {
            let side = from_engine_side(level.side);
            for order in &level.orders {
                let order_id = OrderId::new(order.id.get());
                let record = orders.get(&order_id).ok_or_else(|| {
                    WalError::Corrupt(format!(
                        "live checkpoint order {order_id} is missing from registry"
                    ))
                })?;
                if record.side != side || record.price != level.price {
                    return Err(WalError::Corrupt(format!(
                        "checkpoint order {order_id} does not match its book level"
                    )));
                }
                let total = order
                    .filled
                    .checked_add(order.remaining)
                    .ok_or_else(|| WalError::Corrupt("checkpoint quantity overflow".to_string()))?;
                if record.quantity != total {
                    return Err(WalError::Corrupt(format!(
                        "checkpoint order {order_id} quantity does not match registry"
                    )));
                }
            }
        }

        let engine = Engine::restore(engine_checkpoint)
            .map_err(|error| WalError::Corrupt(format!("engine checkpoint: {error}")))?;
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

    fn restore(checkpoint: SymbolCheckpoint) -> Result<Self, WalError> {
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
