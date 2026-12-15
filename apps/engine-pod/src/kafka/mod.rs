//! Kafka-backed WAL shipping and node-loss fallback recovery.

mod projector;
mod rdkafka;
#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use exchange_domain::Symbol;

use crate::checkpoint::KafkaPosition;
use crate::wal::{self, WalError, WalRecord};

pub(crate) use projector::spawn_projector;
pub(crate) use rdkafka::{RdKafkaWalPublisher, RdKafkaWalSource};

/// Kafka producer/consumer configuration for WAL shipping.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KafkaConfig {
    /// Comma-separated bootstrap broker list.
    pub brokers: String,
    /// Topic carrying keyed WAL command records.
    pub topic: String,
}

impl KafkaConfig {
    /// Creates a Kafka config for the given brokers and topic.
    pub fn new(brokers: impl Into<String>, topic: impl Into<String>) -> Self {
        Self {
            brokers: brokers.into(),
            topic: topic.into(),
        }
    }
}

/// Result of publishing one symbol batch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PublishedBatch {
    pub seq: u64,
    pub position: KafkaPosition,
}

/// Async publisher for a batch of committed WAL records of one symbol.
#[async_trait]
pub(crate) trait WalPublisher: Send + Sync + 'static {
    async fn publish(
        &self,
        symbol: &Symbol,
        records: &[WalRecord],
    ) -> Result<PublishedBatch, WalError>;
}

/// Result of consuming fallback WAL records for one symbol from Kafka.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct KafkaRecovered {
    pub records: Vec<WalRecord>,
    pub last_position: Option<KafkaPosition>,
}

/// Reads shipped WAL records after a checkpoint from Kafka for node-loss recovery.
#[async_trait]
pub(crate) trait KafkaWalSource: Send + Sync + 'static {
    async fn read_symbol(
        &self,
        symbol: &Symbol,
        checkpoint: Option<&KafkaPosition>,
        base_seq: u64,
    ) -> Result<KafkaRecovered, WalError>;
}

/// Reads committed WAL records for the Projector from local segments.
pub(crate) trait WalReader: Send + Sync + 'static {
    fn read_committed(&self, after_seq: u64, up_to_seq: u64) -> Result<Vec<WalRecord>, WalError>;
}

pub(crate) struct FileWalReader {
    dir: PathBuf,
}

impl FileWalReader {
    pub(crate) fn new(dir: impl AsRef<Path>) -> Self {
        Self {
            dir: dir.as_ref().to_path_buf(),
        }
    }
}

impl WalReader for FileWalReader {
    fn read_committed(&self, after_seq: u64, up_to_seq: u64) -> Result<Vec<WalRecord>, WalError> {
        wal::read_committed_records(&self.dir, after_seq, up_to_seq)
    }
}

pub(crate) type WalReaderFactory = Arc<dyn Fn(&Symbol) -> Arc<dyn WalReader> + Send + Sync>;

/// Runtime Kafka wiring shared by all symbols in a pod.
#[derive(Clone)]
pub(crate) struct KafkaRuntime {
    pub publisher: Arc<dyn WalPublisher>,
    pub source: Arc<dyn KafkaWalSource>,
    pub wal_reader_factory: WalReaderFactory,
}

impl KafkaRuntime {
    pub(crate) fn from_config(config: &KafkaConfig, data_dir: &Path) -> Result<Self, WalError> {
        let publisher = Arc::new(RdKafkaWalPublisher::new(config)?) as Arc<dyn WalPublisher>;
        let source = Arc::new(RdKafkaWalSource::new(config)) as Arc<dyn KafkaWalSource>;
        let root = data_dir.to_path_buf();
        let wal_reader_factory = Arc::new(move |symbol: &Symbol| {
            let dir = root
                .join(crate::engine::symbol_storage_name(symbol))
                .join("wal");
            Arc::new(FileWalReader::new(dir)) as Arc<dyn WalReader>
        });
        Ok(Self {
            publisher,
            source,
            wal_reader_factory,
        })
    }
}
