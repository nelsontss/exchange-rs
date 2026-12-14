//! Per-symbol state: the matching engine and order metadata.

use std::collections::HashMap;

use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};
use matching_engine_rs::{
    CancelError, Engine, NewOrder, OrderId as EngineOrderId, Reject,
    TimeInForce as EngineTimeInForce,
};

use super::order::{
    CancelAck, CancelRejectCode, CancelRequest, Order, OrderSnapshot, RejectCode, SubmitAck,
};

type MatchingEngine = Engine<i64, u64>;

/// The command surface a symbol actor drives.
pub(crate) trait SymbolCommands: Send + 'static {
    fn submit(&mut self, order: &Order) -> SubmitAck;
    fn cancel(&mut self, cancel: &CancelRequest) -> CancelAck;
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

impl SymbolCommands for SymbolEngine {
    fn submit(&mut self, order: &Order) -> SubmitAck {
        SymbolEngine::submit(self, order)
    }

    fn cancel(&mut self, cancel: &CancelRequest) -> CancelAck {
        SymbolEngine::cancel(self, cancel)
    }
}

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
