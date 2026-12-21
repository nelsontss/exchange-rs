//! Durable Kafka consumer projecting `private.reports` into PostgreSQL orders.

use std::sync::Arc;
use std::time::Duration;

use exchange_proto::exchange::v1::PrivateReportEnvelope;
use prost::Message;
use rdkafka::ClientConfig;
use rdkafka::Message as KafkaMessage;
use rdkafka::config::FromClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use tokio::task::JoinHandle;

use crate::config::PrivateDataConfig;
use crate::store::{PrivateHistoryStore, StoreError};

/// Starts the durable history consumer. Offsets are committed only after the
/// corresponding database transaction commits.
pub(crate) async fn start_history_consumer(
    config: &PrivateDataConfig,
    store: Arc<PrivateHistoryStore>,
) -> Result<JoinHandle<()>, String> {
    let mut client_config = ClientConfig::new();
    client_config
        .set("bootstrap.servers", &config.kafka_brokers)
        .set("group.id", &config.history_group_id)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("enable.partition.eof", "false")
        .set("auto.offset.reset", "earliest");
    let consumer: StreamConsumer = StreamConsumer::from_config(&client_config)
        .map_err(|error| format!("create private history Kafka consumer: {error}"))?;
    consumer
        .subscribe(&[config.kafka_topic.as_str()])
        .map_err(|error| format!("subscribe private history consumer: {error}"))?;

    let handle = tokio::spawn(async move {
        loop {
            let message = match consumer.recv().await {
                Ok(message) => message,
                Err(error) => {
                    tracing::warn!(%error, "private history Kafka consumer error");
                    continue;
                }
            };

            let outcome = match message.payload() {
                Some(payload) => match PrivateReportEnvelope::decode(payload) {
                    Ok(report) => apply_with_retry(&store, &report).await,
                    Err(error) => {
                        tracing::warn!(
                            topic = %message.topic(),
                            partition = message.partition(),
                            offset = message.offset(),
                            %error,
                            "failed decoding private.reports record; skipping history"
                        );
                        ApplyOutcome::Skipped
                    }
                },
                None => {
                    tracing::warn!(
                        topic = %message.topic(),
                        partition = message.partition(),
                        offset = message.offset(),
                        "empty private.reports record; skipping history"
                    );
                    ApplyOutcome::Skipped
                }
            };

            if matches!(outcome, ApplyOutcome::Skipped) {
                tracing::debug!("private history skipped malformed record");
            }
            if let Err(error) = consumer.commit_message(&message, CommitMode::Sync) {
                tracing::warn!(
                    %error,
                    topic = %message.topic(),
                    partition = message.partition(),
                    offset = message.offset(),
                    "failed committing private history offset; record may be replayed"
                );
            }
        }
    });
    Ok(handle)
}

enum ApplyOutcome {
    Applied,
    Skipped,
}

async fn apply_with_retry(
    store: &PrivateHistoryStore,
    report: &PrivateReportEnvelope,
) -> ApplyOutcome {
    let mut attempts = 0u32;
    loop {
        match store.apply_report(report).await {
            Ok(()) => return ApplyOutcome::Applied,
            Err(StoreError::InvalidReport(reason)) => {
                tracing::warn!(
                    event_id = %report.event_id,
                    symbol = %report.symbol,
                    participant = %report.participant,
                    %reason,
                    "invalid private report; skipping history"
                );
                return ApplyOutcome::Skipped;
            }
            Err(StoreError::Corrupt(reason)) => {
                tracing::warn!(
                    event_id = %report.event_id,
                    symbol = %report.symbol,
                    %reason,
                    "corrupt private history state; skipping report"
                );
                return ApplyOutcome::Skipped;
            }
            Err(StoreError::Database(error)) => {
                attempts = attempts.saturating_add(1);
                if attempts == 1 || attempts.is_multiple_of(10) {
                    tracing::warn!(
                        event_id = %report.event_id,
                        symbol = %report.symbol,
                        attempts,
                        %error,
                        "private history database write failed; retrying current report"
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
