//! Durable per-symbol checkpoints.

mod codec;
mod store;

use async_trait::async_trait;

use crate::engine::symbol_engine::SymbolCheckpoint;
use crate::wal::WalError;

pub(crate) use codec::{decode_checkpoint, encode_checkpoint};
pub(crate) use store::{ObjectStoreCheckpointStore, object_store_from_url};

/// A symbol checkpoint object: state as of `last_symbol_seq`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Checkpoint {
    pub last_symbol_seq: u64,
    pub kafka_position: Option<KafkaPosition>,
    pub state: SymbolCheckpoint,
}

/// Acknowledged Kafka position of the last WAL record covered by a checkpoint.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct KafkaPosition {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
}

/// Durable checkpoint blob storage, one instance per symbol key.
#[async_trait]
pub(crate) trait CheckpointStore: Send + Sync + 'static {
    /// Loads the latest checkpoint object, or `None` when none exists.
    async fn load(&self) -> Result<Option<Vec<u8>>, WalError>;

    /// Atomically replaces the checkpoint object.
    async fn store(&self, bytes: Vec<u8>) -> Result<(), WalError>;
}

#[cfg(test)]
mod tests;
