//! Per-symbol public event projector.
//!
//! The public `market.events` path stays bounded and best-effort: records are
//! published sequentially and retried one record at a time, but the batch is
//! dropped after a bounded attempt limit so Kafka outages never gate matching or
//! checkpoints. Reliable private publication uses the per-symbol spool and
//! `private_projector.rs` instead.

use std::sync::Arc;
use std::time::Duration;

use exchange_domain::Symbol;
use exchange_proto::exchange::v1::MarketEventEnvelope;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::EventPublisher;

pub(crate) const EVENT_CHANNEL_CAPACITY: usize = 1024;
pub(crate) const MAX_PUBLISH_ATTEMPTS: u32 = 6;

/// Publishes projected public events for one symbol.
pub(crate) struct EventProjector {
    symbol: Symbol,
    publisher: Arc<dyn EventPublisher>,
}

impl EventProjector {
    pub(crate) fn spawn(
        symbol: Symbol,
        publisher: Arc<dyn EventPublisher>,
    ) -> (JoinHandle<()>, mpsc::Sender<Vec<MarketEventEnvelope>>) {
        let (public_tx, public_rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
        let projector = Self { symbol, publisher };
        let task = tokio::spawn(projector.run_public(public_rx));
        (task, public_tx)
    }

    async fn run_public(self, mut receiver: mpsc::Receiver<Vec<MarketEventEnvelope>>) {
        while let Some(events) = receiver.recv().await {
            for event in events {
                self.publish_public_one(event).await;
            }
        }
    }

    async fn publish_public_one(&self, event: MarketEventEnvelope) {
        let mut attempts = 0u32;
        loop {
            attempts += 1;
            match self
                .publisher
                .publish_public(&self.symbol, std::slice::from_ref(&event))
                .await
            {
                Ok(()) => return,
                Err(error) => {
                    if attempts >= MAX_PUBLISH_ATTEMPTS {
                        tracing::warn!(
                            symbol = %self.symbol,
                            attempts,
                            offset = event.offset,
                            error = %error,
                            "dropping public event after publish attempts exhausted"
                        );
                        return;
                    }
                    tracing::warn!(
                        symbol = %self.symbol,
                        attempts,
                        offset = event.offset,
                        error = %error,
                        "public event publish failed; retrying current record"
                    );
                    tokio::time::sleep(backoff(attempts)).await;
                }
            }
        }
    }
}

pub(crate) fn backoff(attempts: u32) -> Duration {
    let shift = attempts.saturating_sub(1).min(7);
    Duration::from_millis(50u64 << shift).min(Duration::from_secs(1))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use exchange_proto::exchange::v1::{
        LevelChanged, MarketEventEnvelope, PrivateReportEnvelope, Side as ProtoSide,
        market_event_envelope,
    };

    use super::*;
    use crate::kafka::KafkaError;

    struct PartialFailPublisher {
        attempts: Mutex<Vec<u64>>,
        succeed_after_failure: AtomicBool,
    }

    #[async_trait]
    impl EventPublisher for PartialFailPublisher {
        async fn publish_public(
            &self,
            _symbol: &Symbol,
            events: &[MarketEventEnvelope],
        ) -> Result<(), KafkaError> {
            let offset = events[0].offset;
            self.attempts.lock().expect("attempts lock").push(offset);
            if offset == 1 && self.succeed_after_failure.swap(false, Ordering::SeqCst) {
                return Err(KafkaError::Backend("first attempt fails".to_string()));
            }
            Ok(())
        }

        async fn publish_private(
            &self,
            _symbol: &Symbol,
            _reports: &[PrivateReportEnvelope],
        ) -> Result<(), KafkaError> {
            Ok(())
        }
    }

    fn level_event(offset: u64) -> MarketEventEnvelope {
        MarketEventEnvelope {
            offset,
            command_seq: offset,
            ts_micros: 1,
            symbol: "BTC-USD".to_string(),
            kind: Some(market_event_envelope::Kind::LevelChanged(LevelChanged {
                side: ProtoSide::Buy as i32,
                price_ticks: 100,
                quantity_lots: 1,
            })),
        }
    }

    #[tokio::test]
    async fn sequential_projection_retries_only_failed_record() {
        let publisher = Arc::new(PartialFailPublisher {
            attempts: Mutex::new(Vec::new()),
            succeed_after_failure: AtomicBool::new(true),
        });
        let projector = EventProjector {
            symbol: Symbol::from("BTC-USD"),
            publisher: publisher.clone(),
        };
        let (tx, rx) = mpsc::channel(2);
        tx.send(vec![level_event(1), level_event(2)])
            .await
            .expect("send batch");
        drop(tx);
        projector.run_public(rx).await;
        let attempts = publisher.attempts.lock().expect("attempts lock");
        assert_eq!(*attempts, vec![1, 1, 2]);
    }
}
