//! Engine pod: hosts symbol engines and exposes their command surface.
//!
//! The transport-free core is [`Pod`], which routes commands to per-symbol
//! engines and WALs. [`SymbolService`] is the gRPC adapter over it.

mod engine;
mod grpc;
mod wal;

pub use engine::{
    CancelAck, CancelRejectCode, CancelRequest, CommandError, DEFAULT_MAILBOX_CAPACITY, Order,
    OrderSnapshot, Pod, RejectCode, SubmitAck,
};
pub use grpc::SymbolService;
pub use wal::WalError;
