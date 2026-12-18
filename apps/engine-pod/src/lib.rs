//! Engine pod: hosts symbol engines and exposes their command surface.
//!
//! The transport-free core is [`Pod`], which routes commands to per-symbol
//! engines and WALs. [`SymbolService`] is the gRPC adapter over it.

mod checkpoint;
mod engine;
mod grpc;
mod kafka;
mod wal;

pub use engine::{
    BookLevelSnapshot, BookSnapshot, BookSnapshotError, CancelAck, CancelRejectCode, CancelRequest,
    CommandError, DEFAULT_CHECKPOINT_INTERVAL, DEFAULT_MAILBOX_CAPACITY, Order, OrderSnapshot, Pod,
    PodConfig, PodError, PublicBookSnapshot, RejectCode, SubmitAck,
};
pub use grpc::{MarketDataGrpcService, SymbolService};
pub use kafka::KafkaConfig;
pub use wal::WalError;
