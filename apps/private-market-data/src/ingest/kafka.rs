//! Kafka consumer for `private.reports`, starting at end offsets on boot.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use exchange_proto::exchange::v1::PrivateReportEnvelope;
use futures_util::StreamExt;
use prost::Message;
use rdkafka::ClientConfig;
use rdkafka::Message as KafkaMessage;
use rdkafka::config::FromClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use tokio::task::JoinHandle;

use crate::config::PrivateDataConfig;
use crate::hub::Hub;

/// Starts the always-on Kafka consumer and dispenses decoded private reports.
pub(crate) async fn start_consumer(
    config: &PrivateDataConfig,
    hub: Arc<Hub>,
) -> Result<JoinHandle<()>, String> {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    let group_id = format!("private-data-{}-{nonce}", std::process::id());
    let mut client_config = ClientConfig::new();
    client_config
        .set("bootstrap.servers", &config.kafka_brokers)
        .set("group.id", group_id)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest");
    let consumer: StreamConsumer = StreamConsumer::from_config(&client_config)
        .map_err(|error| format!("create private-data Kafka consumer: {error}"))?;

    let metadata = consumer
        .fetch_metadata(Some(&config.kafka_topic), Duration::from_secs(5))
        .map_err(|error| format!("fetch metadata for {}: {error}", config.kafka_topic))?;
    let topic = metadata
        .topics()
        .iter()
        .find(|topic| topic.name() == config.kafka_topic)
        .ok_or_else(|| format!("Kafka topic {} not found", config.kafka_topic))?;
    if topic.partitions().is_empty() {
        return Err(format!(
            "Kafka topic {} has no partitions",
            config.kafka_topic
        ));
    }

    let mut assignment = TopicPartitionList::new();
    for partition in topic.partitions() {
        let partition_id = partition.id();
        let (_low, high) = consumer
            .fetch_watermarks(&config.kafka_topic, partition_id, Duration::from_secs(5))
            .map_err(|error| {
                format!(
                    "fetch watermarks for {}[{partition_id}]: {error}",
                    config.kafka_topic
                )
            })?;
        assignment
            .add_partition_offset(&config.kafka_topic, partition_id, Offset::Offset(high))
            .map_err(|error| {
                format!(
                    "assign {}[{partition_id}] at end offset {high}: {error}",
                    config.kafka_topic
                )
            })?;
    }
    consumer
        .assign(&assignment)
        .map_err(|error| format!("assign private-data Kafka consumer: {error}"))?;

    let handle = tokio::spawn(async move {
        let mut stream = consumer.stream();
        while let Some(result) = stream.next().await {
            match result {
                Ok(message) => {
                    let Some(payload) = message.payload() else {
                        continue;
                    };
                    match PrivateReportEnvelope::decode(payload) {
                        Ok(report) => hub.route_report(report),
                        Err(error) => {
                            tracing::warn!(error = %error, "failed decoding private.reports record");
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(error = %error, "private.reports consumer error");
                }
            }
        }
    });
    Ok(handle)
}
