//! Kafka-backed WAL shipping and node-loss fallback recovery.

mod event_collector;
mod event_spool;
mod private_projector;
mod projector_common;
mod public_projector;
mod rdkafka;
#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod tests;
mod wal_projector;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use exchange_domain::Symbol;

use crate::checkpoint::KafkaPosition;
use std::fmt;

use crate::wal::{self, WalError, WalRecord};

pub(crate) use event_collector::{EventBatch, EventProjection, ProjectionError};
pub(crate) use event_spool::{EventSpool, EventSpoolWriter, SpoolError};
pub(crate) use private_projector::PrivateProjector;
pub(crate) use public_projector::PublicProjector;
pub(crate) use rdkafka::{RdKafkaEventPublisher, RdKafkaWalPublisher, RdKafkaWalSource};
pub(crate) use wal_projector::WalProjector;

/// Kafka client, broker or fallback-record failure.
#[derive(Debug)]
pub(crate) enum KafkaError {
    /// Broker/client/configuration failure.
    Backend(String),
    /// Malformed Kafka WAL frame/position.
    Corrupt(String),
    /// Non-contiguous symbol sequence in fallback records.
    Sequence {
        /// Expected next sequence.
        expected: u64,
        /// Sequence found.
        found: u64,
    },
}

impl fmt::Display for KafkaError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Backend(message) => write!(formatter, "kafka backend: {message}"),
            Self::Corrupt(message) => write!(formatter, "corrupt kafka WAL record: {message}"),
            Self::Sequence { expected, found } => {
                write!(
                    formatter,
                    "kafka sequence gap: expected {expected}, found {found}"
                )
            }
        }
    }
}

impl std::error::Error for KafkaError {}

/// Kafka producer/consumer configuration for WAL shipping.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KafkaConfig {
    /// Comma-separated bootstrap broker list.
    pub brokers: String,
    /// Topic carrying keyed WAL command records.
    pub topic: String,
    /// Public market events topic (no participant/order ids).
    pub market_topic: String,
    /// Private per-participant reports topic.
    pub private_topic: String,
}

impl KafkaConfig {
    /// Creates a Kafka config for the given brokers and WAL command topic.
    pub fn new(brokers: impl Into<String>, topic: impl Into<String>) -> Self {
        Self {
            brokers: brokers.into(),
            topic: topic.into(),
            market_topic: "market.events".to_string(),
            private_topic: "private.reports".to_string(),
        }
    }

    /// Overrides the public market-events and private reports topics.
    pub fn with_event_topics(
        mut self,
        market_topic: impl Into<String>,
        private_topic: impl Into<String>,
    ) -> Self {
        self.market_topic = market_topic.into();
        self.private_topic = private_topic.into();
        self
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
    ) -> Result<PublishedBatch, KafkaError>;
}

/// Async publisher for projected public/private events of one symbol.
#[async_trait]
pub(crate) trait EventPublisher: Send + Sync + 'static {
    async fn publish_public(
        &self,
        symbol: &Symbol,
        events: &[exchange_proto::exchange::v1::MarketEventEnvelope],
    ) -> Result<(), KafkaError>;

    async fn publish_private(
        &self,
        symbol: &Symbol,
        reports: &[exchange_proto::exchange::v1::PrivateReportEnvelope],
    ) -> Result<(), KafkaError>;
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
    ) -> Result<KafkaRecovered, KafkaError>;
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
    pub event_publisher: Arc<dyn EventPublisher>,
    pub source: Arc<dyn KafkaWalSource>,
    pub wal_reader_factory: WalReaderFactory,
    spool_root: PathBuf,
}

impl KafkaRuntime {
    pub(crate) fn from_config(config: &KafkaConfig, data_dir: &Path) -> Result<Self, KafkaError> {
        let wal_publisher = RdKafkaWalPublisher::new(config)?;
        let producer = wal_publisher.producer();
        let publisher = Arc::new(wal_publisher) as Arc<dyn WalPublisher>;
        let event_publisher =
            Arc::new(RdKafkaEventPublisher::new(config, producer)) as Arc<dyn EventPublisher>;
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
            event_publisher,
            source,
            wal_reader_factory,
            spool_root: data_dir.to_path_buf(),
        })
    }

    pub(crate) fn public_spool_dir(&self, symbol: &Symbol) -> PathBuf {
        self.spool_root
            .join(crate::engine::symbol_storage_name(symbol))
            .join("public-spool")
    }

    pub(crate) fn private_spool_dir(&self, symbol: &Symbol) -> PathBuf {
        self.spool_root
            .join(crate::engine::symbol_storage_name(symbol))
            .join("private-spool")
    }
}
