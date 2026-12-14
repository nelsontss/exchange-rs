//! Orders submitted to the pod and the command's disposition.

use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};

/// An order command accepted by the pod's ingress.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Order {
    /// The market the order trades on.
    pub symbol: Symbol,
    /// The client's idempotency key for this request.
    pub request_id: RequestId,
    /// The account that owns the order.
    pub participant: ParticipantId,
    /// The side the order trades on.
    pub side: Side,
    /// Limit price in integer ticks.
    pub price: i64,
    /// Order quantity in integer lots.
    pub quantity: u64,
    /// How long the order stays eligible to trade.
    pub time_in_force: TimeInForce,
}

/// The order information returned when a submit is accepted.
///
/// Execution state (fills, done, remaining quantity) is not part of this
/// acknowledgement; it arrives asynchronously as private reports.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrderSnapshot {
    /// The venue-assigned order identity.
    pub order_id: OrderId,
    /// The market the order trades on.
    pub symbol: Symbol,
    /// The side the order trades on.
    pub side: Side,
    /// Limit price in integer ticks.
    pub price: i64,
    /// Original order quantity in integer lots.
    pub quantity: u64,
    /// How long the order stays eligible to trade.
    pub time_in_force: TimeInForce,
}

/// The result of submitting one order.
///
/// This only says whether the order was processed. Fills and other execution
/// results arrive separately as reports.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SubmitAck {
    /// The engine accepted the order.
    Accepted {
        /// The order's submitted terms and assigned identity.
        order: OrderSnapshot,
    },
    /// The order was refused and changed nothing.
    Rejected {
        /// Why the order was refused.
        code: RejectCode,
    },
}

/// Why a submit was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RejectCode {
    /// No such symbol exists on this pod.
    UnknownSymbol,
    /// Quantity was zero.
    QuantityNotPositive,
    /// A post-only order would have crossed the book.
    WouldCross,
    /// A fill-or-kill order could not fill completely.
    InsufficientLiquidity,
    /// Adding the order would overflow the level quantity.
    QuantityOverflow,
    /// No order ids remain.
    IdExhausted,
}

impl RejectCode {
    /// Wire name used by the client API.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UnknownSymbol => "unknown_symbol",
            Self::QuantityNotPositive => "quantity_not_positive",
            Self::WouldCross => "would_cross",
            Self::InsufficientLiquidity => "insufficient_liquidity",
            Self::QuantityOverflow => "quantity_overflow",
            Self::IdExhausted => "id_exhausted",
        }
    }
}

/// A cancel command accepted by the pod's ingress.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CancelRequest {
    /// The market the order belongs to.
    pub symbol: Symbol,
    /// The client's idempotency key for this cancel request.
    pub request_id: RequestId,
    /// The account that owns the order.
    pub participant: ParticipantId,
    /// The order to cancel.
    pub order_id: OrderId,
}

/// The result of cancelling one order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CancelAck {
    /// The order was live and has been cancelled.
    Cancelled {
        /// The cancelled order's terms.
        order: OrderSnapshot,
    },
    /// The cancel was refused and changed nothing.
    Rejected {
        /// Why the cancel was refused.
        code: CancelRejectCode,
    },
}

/// Why a cancel was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CancelRejectCode {
    /// No such symbol exists on this pod.
    UnknownSymbol,
    /// No order with that id belongs to this participant on this symbol.
    OrderNotFound,
    /// The order is no longer live.
    OrderNotActive,
}

impl CancelRejectCode {
    /// Wire name used by the client API.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UnknownSymbol => "unknown_symbol",
            Self::OrderNotFound => "order_not_found",
            Self::OrderNotActive => "order_not_active",
        }
    }
}

/// A command that could not be accepted into a symbol's mailbox.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommandError {
    /// The symbol's bounded mailbox is full; retry later.
    Overloaded,
    /// The symbol's actor stopped; the symbol is unavailable.
    Unavailable,
}
