//! rdkafka-backed publisher and fallback log source.

use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use exchange_domain::Symbol;
use exchange_proto::exchange::v1::{MarketEventEnvelope, PrivateReportEnvelope};
use futures_util::future::join_all;
use prost::Message;
use rdkafka::ClientConfig;
use rdkafka::Message as KafkaMessage;
use rdkafka::config::FromClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::util::Timeout;

use super::{
    EventPublisher, KafkaConfig, KafkaError, KafkaRecovered, KafkaWalSource, PublishedBatch,
    WalPublisher,
};
use crate::checkpoint::KafkaPosition;
use crate::wal::{WalRecord, decode_record, encode_record};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(20);

pub(crate) struct RdKafkaWalPublisher {
    producer: FutureProducer,
    topic: String,
}

impl RdKafkaWalPublisher {
    pub(crate) fn new(config: &KafkaConfig) -> Result<Self, KafkaError> {
        let producer = build_producer(config)?;
        Ok(Self {
            producer,
            topic: config.topic.clone(),
        })
    }

    pub(crate) fn producer(&self) -> FutureProducer {
        self.producer.clone()
    }
}

fn build_producer(config: &KafkaConfig) -> Result<FutureProducer, KafkaError> {
    let mut client_config = ClientConfig::new();
    client_config
        .set("bootstrap.servers", &config.brokers)
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("linger.ms", "5")
        .set("message.timeout.ms", "5000");
    FutureProducer::from_config(&client_config)
        .map_err(|error| KafkaError::Backend(format!("kafka producer: {error}")))
}

async fn publish_payloads(
    producer: &FutureProducer,
    topic: &str,
    keys: &[String],
    payloads: &[Vec<u8>],
) -> Result<(), KafkaError> {
    let futures: Vec<_> = payloads
        .iter()
        .zip(keys)
        .map(|(payload, key)| {
            let record = FutureRecord::to(topic)
                .key(key.as_str())
                .payload(payload.as_slice());
            producer.send(record, Timeout::After(REQUEST_TIMEOUT))
        })
        .collect();
    for result in join_all(futures).await {
        match result {
            Ok(_) => {}
            Err((error, _)) => {
                return Err(KafkaError::Backend(format!("kafka publish: {error}")));
            }
        }
    }
    Ok(())
}

pub(crate) struct RdKafkaEventPublisher {
    producer: FutureProducer,
    market_topic: String,
    private_topic: String,
}

impl RdKafkaEventPublisher {
    pub(crate) fn new(config: &KafkaConfig, producer: FutureProducer) -> Self {
        Self {
            producer,
            market_topic: config.market_topic.clone(),
            private_topic: config.private_topic.clone(),
        }
    }
}

#[async_trait]
impl EventPublisher for RdKafkaEventPublisher {
    async fn publish_public(
        &self,
        symbol: &Symbol,
        events: &[MarketEventEnvelope],
    ) -> Result<(), KafkaError> {
        if events.is_empty() {
            return Ok(());
        }
        let payloads: Vec<Vec<u8>> = events.iter().map(Message::encode_to_vec).collect();
        let key = symbol.as_str().to_string();
        let keys = vec![key; events.len()];
        publish_payloads(&self.producer, &self.market_topic, &keys, &payloads).await
    }

    async fn publish_private(
        &self,
        symbol: &Symbol,
        reports: &[PrivateReportEnvelope],
    ) -> Result<(), KafkaError> {
        if reports.is_empty() {
            return Ok(());
        }
        let payloads: Vec<Vec<u8>> = reports.iter().map(Message::encode_to_vec).collect();
        let keys: Vec<String> = reports
            .iter()
            .map(|report| format!("{}:{}", report.participant, symbol.as_str()))
            .collect();
        publish_payloads(&self.producer, &self.private_topic, &keys, &payloads).await
    }
}

#[async_trait]
impl WalPublisher for RdKafkaWalPublisher {
    async fn publish(
        &self,
        symbol: &Symbol,
        records: &[WalRecord],
    ) -> Result<PublishedBatch, KafkaError> {
        let Some(last_record) = records.last() else {
            return Err(KafkaError::Backend(
                "cannot publish an empty WAL batch".to_string(),
            ));
        };
        let mut payloads = Vec::with_capacity(records.len());
        for record in records {
            payloads.push(encode_record(record).map_err(|error| {
                KafkaError::Corrupt(format!("encode WAL frame for Kafka: {error}"))
            })?);
        }

        let futures: Vec<_> = payloads
            .iter()
            .map(|payload| {
                let record = FutureRecord::to(&self.topic)
                    .key(symbol.as_str())
                    .payload(payload.as_slice());
                self.producer.send(record, Timeout::After(REQUEST_TIMEOUT))
            })
            .collect();
        let results = join_all(futures).await;

        let mut last_delivery = None;
        for result in results {
            match result {
                Ok(delivery) => last_delivery = Some(delivery),
                Err((error, _)) => {
                    return Err(KafkaError::Backend(format!("kafka publish: {error}")));
                }
            }
        }
        let delivery = last_delivery
            .ok_or_else(|| KafkaError::Backend("kafka publish returned no delivery".to_string()))?;

        Ok(PublishedBatch {
            seq: last_record.symbol_seq,
            position: KafkaPosition {
                topic: self.topic.clone(),
                partition: delivery.partition,
                offset: delivery.offset,
            },
        })
    }
}

pub(crate) struct RdKafkaWalSource {
    config: KafkaConfig,
}

impl RdKafkaWalSource {
    pub(crate) fn new(config: &KafkaConfig) -> Self {
        Self {
            config: config.clone(),
        }
    }
}

#[async_trait]
impl KafkaWalSource for RdKafkaWalSource {
    async fn read_symbol(
        &self,
        symbol: &Symbol,
        checkpoint: Option<&KafkaPosition>,
        base_seq: u64,
    ) -> Result<KafkaRecovered, KafkaError> {
        let config = self.config.clone();
        let symbol = symbol.clone();
        let checkpoint = checkpoint.cloned();
        tokio::task::spawn_blocking(move || {
            read_symbol_blocking(&config, &symbol, checkpoint.as_ref(), base_seq)
        })
        .await
        .map_err(|error| KafkaError::Backend(format!("kafka recovery task: {error}")))?
    }
}

struct PartitionCursor {
    next_offset: i64,
    high_watermark: i64,
}

fn read_symbol_blocking(
    config: &KafkaConfig,
    symbol: &Symbol,
    checkpoint: Option<&KafkaPosition>,
    base_seq: u64,
) -> Result<KafkaRecovered, KafkaError> {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let group_id = format!("engine-pod-recovery-{}-{nonce}", symbol.as_str());
    let mut client_config = ClientConfig::new();
    client_config
        .set("bootstrap.servers", &config.brokers)
        .set("group.id", group_id)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("socket.timeout.ms", "5000");

    let consumer: BaseConsumer = client_config
        .create()
        .map_err(|error| KafkaError::Backend(format!("kafka consumer: {error}")))?;

    let metadata = consumer
        .fetch_metadata(Some(&config.topic), REQUEST_TIMEOUT)
        .map_err(|error| KafkaError::Backend(format!("kafka metadata: {error}")))?;
    let topic_meta = metadata
        .topics()
        .iter()
        .find(|topic| topic.name() == config.topic)
        .ok_or_else(|| KafkaError::Backend(format!("kafka topic {} not found", config.topic)))?;
    if let Some(error) = topic_meta.error() {
        return Err(KafkaError::Backend(format!(
            "kafka topic {} error: {error:?}",
            config.topic
        )));
    }
    let partitions: Vec<i32> = topic_meta
        .partitions()
        .iter()
        .map(|partition| partition.id())
        .collect();
    if partitions.is_empty() {
        return Err(KafkaError::Backend(format!(
            "kafka topic {} has no partitions",
            config.topic
        )));
    }

    let mut assignment = TopicPartitionList::new();
    let mut cursors: HashMap<i32, PartitionCursor> = HashMap::new();

    if let Some(position) = checkpoint {
        if position.topic != config.topic {
            return Err(KafkaError::Backend(format!(
                "checkpoint topic {} does not match configured topic {}",
                position.topic, config.topic
            )));
        }
        if !partitions.contains(&position.partition) {
            return Err(KafkaError::Backend(format!(
                "checkpoint partition {} is missing from topic {}",
                position.partition, config.topic
            )));
        }
        let (low, high) = consumer
            .fetch_watermarks(&config.topic, position.partition, REQUEST_TIMEOUT)
            .map_err(|error| KafkaError::Backend(format!("kafka watermarks: {error}")))?;
        let start = position
            .offset
            .checked_add(1)
            .ok_or_else(|| KafkaError::Corrupt("kafka offset overflow".to_string()))?;
        if start < low {
            return Err(KafkaError::Backend(format!(
                "checkpoint kafka offset {start} was deleted by retention (log start {low})"
            )));
        }
        if start > high {
            return Err(KafkaError::Backend(format!(
                "checkpoint kafka offset {start} is beyond log end {high}"
            )));
        }
        assignment
            .add_partition_offset(&config.topic, position.partition, Offset::Offset(start))
            .map_err(|error| KafkaError::Backend(format!("kafka assign: {error}")))?;
        cursors.insert(
            position.partition,
            PartitionCursor {
                next_offset: start,
                high_watermark: high,
            },
        );
    } else {
        for &partition in &partitions {
            let (_low, high) = consumer
                .fetch_watermarks(&config.topic, partition, REQUEST_TIMEOUT)
                .map_err(|error| KafkaError::Backend(format!("kafka watermarks: {error}")))?;
            assignment
                .add_partition_offset(&config.topic, partition, Offset::Beginning)
                .map_err(|error| KafkaError::Backend(format!("kafka assign: {error}")))?;
            // Beginning seeks to the actual log start; capture it lazily through
            // message offsets instead of assuming zero.
            cursors.insert(
                partition,
                PartitionCursor {
                    next_offset: 0,
                    high_watermark: high,
                },
            );
        }
    }

    consumer
        .assign(&assignment)
        .map_err(|error| KafkaError::Backend(format!("kafka assign: {error}")))?;

    let deadline = Instant::now() + RECOVERY_TIMEOUT;
    let mut last_seq = base_seq;
    let mut records = Vec::new();
    let mut last_position = None;

    loop {
        if cursors
            .values()
            .all(|cursor| cursor.next_offset >= cursor.high_watermark)
        {
            break;
        }
        if Instant::now() >= deadline {
            return Err(KafkaError::Backend(
                "timed out reading kafka recovery records".to_string(),
            ));
        }
        match consumer.poll(Duration::from_millis(100)) {
            Some(Ok(message)) => {
                let partition = message.partition();
                let offset = message.offset();
                if let Some(cursor) = cursors.get_mut(&partition)
                    && offset + 1 > cursor.next_offset
                {
                    cursor.next_offset = offset + 1;
                }
                if message.key() != Some(symbol.as_str().as_bytes()) {
                    continue;
                }
                let payload = message.payload().ok_or_else(|| {
                    KafkaError::Corrupt("kafka WAL record has no payload".to_string())
                })?;
                let record = decode_record(payload)
                    .map_err(|error| KafkaError::Corrupt(format!("invalid WAL frame: {error}")))?;
                if record.symbol_seq <= last_seq {
                    continue;
                }
                let expected = last_seq
                    .checked_add(1)
                    .ok_or_else(|| KafkaError::Corrupt("symbol sequence overflow".to_string()))?;
                if record.symbol_seq != expected {
                    return Err(KafkaError::Sequence {
                        expected,
                        found: record.symbol_seq,
                    });
                }
                last_seq = record.symbol_seq;
                last_position = Some(KafkaPosition {
                    topic: config.topic.clone(),
                    partition,
                    offset,
                });
                records.push(record);
            }
            Some(Err(error)) => {
                return Err(KafkaError::Backend(format!("kafka consume: {error}")));
            }
            None => {}
        }
    }

    Ok(KafkaRecovered {
        records,
        last_position,
    })
}
