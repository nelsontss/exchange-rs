//! Durable per-symbol checkpoints.

mod codec;
mod store;

use std::fmt;

use async_trait::async_trait;

use crate::engine::symbol_engine::SymbolCheckpoint;

/// Checkpoint encoding, storage or restore failure.
#[derive(Debug)]
pub(crate) enum CheckpointError {
    /// Checkpoint bytes failed validation or restore.
    Corrupt(String),
    /// Object-store/configuration failure.
    Storage(String),
}

impl fmt::Display for CheckpointError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Corrupt(message) => write!(formatter, "corrupt checkpoint: {message}"),
            Self::Storage(message) => write!(formatter, "checkpoint storage: {message}"),
        }
    }
}

impl std::error::Error for CheckpointError {}

pub(crate) use codec::{decode_checkpoint, encode_checkpoint};
pub(crate) use store::{ObjectStoreCheckpointStore, object_store_from_url};

/// A symbol checkpoint object: state as of `last_symbol_seq`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Checkpoint {
    pub last_symbol_seq: u64,
    pub last_public_offset: u64,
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
    async fn load(&self) -> Result<Option<Vec<u8>>, CheckpointError>;

    /// Atomically replaces the checkpoint object.
    async fn store(&self, bytes: Vec<u8>) -> Result<(), CheckpointError>;
}

#[cfg(test)]
mod tests;
