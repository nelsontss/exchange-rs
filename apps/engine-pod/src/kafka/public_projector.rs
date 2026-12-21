//! Reliable per-symbol public market-event projector.
//!
//! Reads projected frames from the per-symbol public spool, publishes every
//! event in order, retries the current event forever on failure, and advances
//! `public_shipped_seq` only after all events for a command are acknowledged.

use std::sync::Arc;

use exchange_domain::Symbol;
use tokio::task::JoinHandle;

use super::EventPublisher;
use super::event_spool::EventSpoolReader;
use super::projector_common::{backoff, next_batch};
use crate::engine::symbol_actor::ActorProgress;

/// Publishes projected public events for one symbol at-least-once.
pub(crate) struct PublicProjector {
    symbol: Symbol,
    spool: EventSpoolReader<exchange_proto::exchange::v1::MarketEventEnvelope>,
    publisher: Arc<dyn EventPublisher>,
    progress: Arc<ActorProgress>,
}

impl PublicProjector {
    pub(crate) fn spawn(
        symbol: Symbol,
        spool: EventSpoolReader<exchange_proto::exchange::v1::MarketEventEnvelope>,
        publisher: Arc<dyn EventPublisher>,
        progress: Arc<ActorProgress>,
    ) -> JoinHandle<()> {
        tokio::spawn(
            Self {
                symbol,
                spool,
                publisher,
                progress,
            }
            .run(),
        )
    }

    async fn run(self) {
        loop {
            let notified = self.spool.notified();
            let frames = match next_batch(&self.spool) {
                Ok(frames) => frames,
                Err(error) => {
                    tracing::error!(
                        symbol = %self.symbol,
                        error = %error,
                        "failed reading public spool; stopping public projection"
                    );
                    self.progress.record_public_failed();
                    return;
                }
            };
            if frames.is_empty() {
                notified.await;
                continue;
            }
            let first_seq = frames[0].command_seq;
            let items: Vec<_> = frames
                .iter()
                .flat_map(|frame| frame.items.iter().cloned())
                .collect();
            if !items.is_empty() {
                let mut attempts = 0u32;
                loop {
                    attempts = attempts.saturating_add(1);
                    match self.publisher.publish_public(&self.symbol, &items).await {
                        Ok(()) => break,
                        Err(error) => {
                            if attempts == 1 || attempts.is_multiple_of(10) {
                                tracing::warn!(
                                    symbol = %self.symbol,
                                    command_seq = first_seq,
                                    events = items.len(),
                                    attempts,
                                    error = %error,
                                    "public event publish failed; retrying current batch"
                                );
                            }
                            tokio::time::sleep(backoff(attempts)).await;
                        }
                    }
                }
            }
            for frame in &frames {
                if let Err(error) = self.spool.ack_frame(frame) {
                    tracing::error!(
                        symbol = %self.symbol,
                        command_seq = frame.command_seq,
                        error = %error,
                        "failed acknowledging public spool frame; stopping public projection"
                    );
                    self.progress.record_public_failed();
                    return;
                }
            }
            if let Some(last) = frames.last() {
                self.progress.record_public_shipped(last.command_seq);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use async_trait::async_trait;
    use exchange_proto::exchange::v1::{
        LevelChanged, MarketEventEnvelope, PrivateReportEnvelope, Side as ProtoSide,
        market_event_envelope,
    };

    use super::*;
    use crate::kafka::{EventSpool, KafkaError};

    struct RetryingPublisher {
        attempts: Mutex<Vec<Vec<u64>>>,
        failures_remaining: Mutex<usize>,
    }

    #[async_trait]
    impl EventPublisher for RetryingPublisher {
        async fn publish_public(
            &self,
            _symbol: &Symbol,
            events: &[MarketEventEnvelope],
        ) -> Result<(), KafkaError> {
            let offsets: Vec<u64> = events.iter().map(|event| event.offset).collect();
            self.attempts.lock().expect("attempts lock").push(offsets);
            let mut remaining = self.failures_remaining.lock().expect("failures lock");
            if *remaining > 0 {
                *remaining -= 1;
                return Err(KafkaError::Backend("simulated failure".to_string()));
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
    async fn retries_current_batch_until_ack_and_advances_after_all_frames() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spool = EventSpool::<MarketEventEnvelope>::create(dir.path(), 0).expect("create spool");
        let (writer, reader) = spool.into_parts();
        writer
            .append(1, &[level_event(1), level_event(2)])
            .expect("append frame 1");
        writer.append(2, &[level_event(3)]).expect("append frame 2");

        let publisher = Arc::new(RetryingPublisher {
            attempts: Mutex::new(Vec::new()),
            failures_remaining: Mutex::new(2),
        });
        let (progress, _wake) = ActorProgress::new(0, None, 0, 0);
        let task = PublicProjector::spawn(
            Symbol::from("BTC-USD"),
            reader,
            publisher.clone(),
            progress.clone(),
        );

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if progress.public_shipped() == Ok(2) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("public projector catches up");
        assert_eq!(
            *publisher.attempts.lock().expect("attempts lock"),
            vec![vec![1, 2, 3], vec![1, 2, 3], vec![1, 2, 3]]
        );
        task.abort();
    }
}
