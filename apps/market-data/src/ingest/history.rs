//! Durable Kafka consumer projecting public `Trade` events into PostgreSQL.

use std::sync::Arc;
use std::time::Duration;

use exchange_proto::exchange::v1::MarketEventEnvelope;
use prost::Message;
use rdkafka::ClientConfig;
use rdkafka::Message as KafkaMessage;
use rdkafka::config::FromClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use tokio::task::JoinHandle;

use crate::config::MarketDataConfig;
use crate::store::{MarketHistoryStore, StoreError};

/// Starts the durable market-history consumer. Offsets are committed only after
/// the corresponding database write (or intentional skip) completes.
pub(crate) async fn start_history_consumer(
    config: &MarketDataConfig,
    store: Arc<MarketHistoryStore>,
) -> Result<JoinHandle<()>, String> {
    let mut client_config = ClientConfig::new();
    client_config
        .set("bootstrap.servers", &config.kafka_brokers)
        .set("group.id", &config.history_group_id)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("enable.partition.eof", "false")
        .set("session.timeout.ms", "6000")
        .set("heartbeat.interval.ms", "2000")
        .set("auto.offset.reset", "earliest");
    let consumer: StreamConsumer = StreamConsumer::from_config(&client_config)
        .map_err(|error| format!("create market history Kafka consumer: {error}"))?;
    consumer
        .subscribe(&[config.kafka_topic.as_str()])
        .map_err(|error| format!("subscribe market history consumer: {error}"))?;

    let handle = tokio::spawn(async move {
        loop {
            let message = match consumer.recv().await {
                Ok(message) => message,
                Err(error) => {
                    tracing::warn!(%error, "market history Kafka consumer error");
                    continue;
                }
            };
            match message.payload() {
                Some(payload) => match MarketEventEnvelope::decode(payload) {
                    Ok(event) => {
                        apply_with_retry(&store, &event).await;
                    }
                    Err(error) => {
                        tracing::warn!(
                            topic = %message.topic(),
                            partition = message.partition(),
                            offset = message.offset(),
                            %error,
                            "failed decoding market.events record; skipping history"
                        );
                    }
                },
                None => {
                    tracing::warn!(
                        topic = %message.topic(),
                        partition = message.partition(),
                        offset = message.offset(),
                        "empty market.events record; skipping history"
                    );
                }
            }
            if let Err(error) = consumer.commit_message(&message, CommitMode::Sync) {
                tracing::warn!(
                    %error,
                    topic = %message.topic(),
                    partition = message.partition(),
                    offset = message.offset(),
                    "failed committing market history offset; record may be replayed"
                );
            }
        }
    });
    Ok(handle)
}

async fn apply_with_retry(store: &MarketHistoryStore, event: &MarketEventEnvelope) {
    let mut attempts = 0u32;
    loop {
        match store.apply_event(event).await {
            Ok(()) => return,
            Err(StoreError::InvalidEvent(reason)) => {
                tracing::warn!(
                    symbol = %event.symbol,
                    offset = event.offset,
                    %reason,
                    "invalid market event; skipping history"
                );
                return;
            }
            Err(StoreError::Corrupt(reason)) => {
                tracing::warn!(
                    symbol = %event.symbol,
                    offset = event.offset,
                    %reason,
                    "corrupt market history state; skipping event"
                );
                return;
            }
            Err(StoreError::Database(error)) => {
                attempts = attempts.saturating_add(1);
                if attempts == 1 || attempts.is_multiple_of(10) {
                    tracing::warn!(
                        symbol = %event.symbol,
                        offset = event.offset,
                        attempts,
                        %error,
                        "market history database write failed; retrying current event"
                    );
                }
                tokio::time::sleep(backoff(attempts)).await;
            }
        }
    }
}

fn backoff(attempts: u32) -> Duration {
    let shift = attempts.saturating_sub(1).min(6);
    Duration::from_millis(50u64 << shift).min(Duration::from_secs(1))
}
