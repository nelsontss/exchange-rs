//! Per-symbol best-effort Event Projector: publishes actor-produced events to
//! Kafka with bounded retries, dropping batches after retries are exhausted.

use std::sync::Arc;
use std::time::Duration;

use exchange_domain::Symbol;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::event_collector::EventBatch;
use super::{EventPublisher, KafkaError};

const EVENT_CHANNEL_CAPACITY: usize = 1024;
const MAX_PUBLISH_ATTEMPTS: u32 = 6;

/// Publishes projected events for one symbol without blocking the actor.
pub(crate) struct EventProjector {
    symbol: Symbol,
    publisher: Arc<dyn EventPublisher>,
}

impl EventProjector {
    pub(crate) fn spawn(
        symbol: Symbol,
        publisher: Arc<dyn EventPublisher>,
    ) -> (JoinHandle<()>, mpsc::Sender<EventBatch>) {
        let (sender, receiver) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
        let projector = Self { symbol, publisher };
        let task = tokio::spawn(projector.run(receiver));
        (task, sender)
    }

    async fn run(self, mut receiver: mpsc::Receiver<EventBatch>) {
        while let Some(batch) = receiver.recv().await {
            self.publish_batch(batch).await;
        }
    }

    async fn publish_batch(&self, batch: EventBatch) {
        if batch.is_empty() {
            return;
        }
        let mut public_pending = !batch.public_events.is_empty();
        let mut private_pending = !batch.private_reports.is_empty();
        let mut attempts = 0u32;

        while public_pending || private_pending {
            attempts += 1;
            let result = async {
                if public_pending {
                    self.publisher
                        .publish_public(&self.symbol, &batch.public_events)
                        .await?;
                    public_pending = false;
                }
                if private_pending {
                    self.publisher
                        .publish_private(&self.symbol, &batch.private_reports)
                        .await?;
                    private_pending = false;
                }
                Ok::<(), KafkaError>(())
            }
            .await;
            match result {
                Ok(()) => return,
                Err(error) => {
                    if attempts >= MAX_PUBLISH_ATTEMPTS {
                        tracing::warn!(
                            symbol = %self.symbol,
                            attempts,
                            public_events = batch.public_events.len(),
                            private_reports = batch.private_reports.len(),
                            error = %error,
                            "dropping projected events after publish attempts exhausted"
                        );
                        return;
                    }
                    let shift = attempts.saturating_sub(1).min(7);
                    let backoff = Duration::from_millis(50u64 << shift).min(Duration::from_secs(1));
                    tracing::warn!(
                        symbol = %self.symbol,
                        attempts,
                        error = %error,
                        "event publish failed; retrying projected batch"
                    );
                    tokio::time::sleep(backoff).await;
                }
            }
        }
    }
}
