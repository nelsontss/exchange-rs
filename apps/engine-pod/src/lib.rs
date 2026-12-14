//! Engine pod: hosts symbol engines and exposes their command surface.
//!
//! The in-memory core is [`Pod`], which routes commands to a per-symbol
//! matching engine. [`SymbolService`] is the gRPC adapter over it.

mod engine;
mod grpc;

pub use engine::{
    CancelAck, CancelRejectCode, CancelRequest, CommandError, DEFAULT_MAILBOX_CAPACITY, Order,
    OrderSnapshot, Pod, RejectCode, SubmitAck,
};
pub use grpc::SymbolService;
