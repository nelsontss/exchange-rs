//! Per-symbol public/private event projectors.
//!
//! Public and private projections have separate bounded channels and tasks so
//! one path cannot block or drop the other. Within each symbol, records are
//! published sequentially and retried one record at a time; retries never
//! resend an already-published sibling record.

use std::sync::Arc;
use std::time::Duration;

use exchange_domain::Symbol;
use exchange_proto::exchange::v1::{MarketEventEnvelope, PrivateReportEnvelope};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::{EventPublisher, KafkaError};

const EVENT_CHANNEL_CAPACITY: usize = 1024;
const MAX_PUBLISH_ATTEMPTS: u32 = 6;

/// Bounded sender endpoints for one symbol's public and private projection tasks.
pub(crate) struct EventSenders {
    pub(crate) public: mpsc::Sender<Vec<MarketEventEnvelope>>,
    pub(crate) private: mpsc::Sender<Vec<PrivateReportEnvelope>>,
}

/// Publishes projected public events and private reports for one symbol.
pub(crate) struct EventProjector {
    symbol: Symbol,
    publisher: Arc<dyn EventPublisher>,
}

impl EventProjector {
    pub(crate) fn spawn(
        symbol: Symbol,
        publisher: Arc<dyn EventPublisher>,
    ) -> (Vec<JoinHandle<()>>, EventSenders) {
        let (public_tx, public_rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
        let (private_tx, private_rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
        let public_projector = Self {
            symbol: symbol.clone(),
            publisher: publisher.clone(),
        };
        let private_projector = Self { symbol, publisher };
        let public_task = tokio::spawn(public_projector.run_public(public_rx));
        let private_task = tokio::spawn(private_projector.run_private(private_rx));
        (
            vec![public_task, private_task],
            EventSenders {
                public: public_tx,
                private: private_tx,
            },
        )
    }

    async fn run_public(self, mut receiver: mpsc::Receiver<Vec<MarketEventEnvelope>>) {
        while let Some(events) = receiver.recv().await {
            for event in events {
                self.publish_public_one(event).await;
            }
        }
    }

    async fn run_private(self, mut receiver: mpsc::Receiver<Vec<PrivateReportEnvelope>>) {
        while let Some(reports) = receiver.recv().await {
            for report in reports {
                self.publish_private_one(report).await;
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
                    warn_retry(&self.symbol, "public event", attempts, &error);
                    tokio::time::sleep(backoff(attempts)).await;
                }
            }
        }
    }

    async fn publish_private_one(&self, report: PrivateReportEnvelope) {
        let mut attempts = 0u32;
        loop {
            attempts += 1;
            match self
                .publisher
                .publish_private(&self.symbol, std::slice::from_ref(&report))
                .await
            {
                Ok(()) => return,
                Err(error) => {
                    if attempts >= MAX_PUBLISH_ATTEMPTS {
                        tracing::warn!(
                            symbol = %self.symbol,
                            attempts,
                            event_id = %report.event_id,
                            error = %error,
                            "dropping private report after publish attempts exhausted"
                        );
                        return;
                    }
                    warn_retry(&self.symbol, "private report", attempts, &error);
                    tokio::time::sleep(backoff(attempts)).await;
                }
            }
        }
    }
}

fn backoff(attempts: u32) -> Duration {
    let shift = attempts.saturating_sub(1).min(7);
    Duration::from_millis(50u64 << shift).min(Duration::from_secs(1))
}

fn warn_retry(symbol: &Symbol, kind: &str, attempts: u32, error: &KafkaError) {
    tracing::warn!(
        symbol = %symbol,
        attempts,
        kind,
        error = %error,
        "event publish failed; retrying current record"
    );
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use exchange_proto::exchange::v1::{
        LevelChanged, MarketEventEnvelope, Side as ProtoSide, market_event_envelope,
    };
    use tokio::sync::{Notify, oneshot};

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

    struct BlockingPublicPublisher {
        public_entered: Mutex<Option<oneshot::Sender<()>>>,
        release_public: Notify,
        private_ids: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl EventPublisher for BlockingPublicPublisher {
        async fn publish_public(
            &self,
            _symbol: &Symbol,
            _events: &[MarketEventEnvelope],
        ) -> Result<(), KafkaError> {
            if let Some(entered) = self.public_entered.lock().expect("entered lock").take() {
                let _ = entered.send(());
            }
            self.release_public.notified().await;
            Ok(())
        }

        async fn publish_private(
            &self,
            _symbol: &Symbol,
            reports: &[PrivateReportEnvelope],
        ) -> Result<(), KafkaError> {
            let mut ids = self.private_ids.lock().expect("private ids lock");
            ids.extend(reports.iter().map(|report| report.event_id.clone()));
            Ok(())
        }
    }

    fn private_report(event_id: &str) -> PrivateReportEnvelope {
        PrivateReportEnvelope {
            event_id: event_id.to_string(),
            command_seq: 1,
            ts_micros: 1,
            symbol: "BTC-USD".to_string(),
            participant: "alice".to_string(),
            kind: None,
            report_index: 0,
        }
    }

    #[tokio::test]
    async fn public_backlog_does_not_block_private_projection() {
        let (entered_tx, entered_rx) = oneshot::channel();
        let publisher = Arc::new(BlockingPublicPublisher {
            public_entered: Mutex::new(Some(entered_tx)),
            release_public: Notify::new(),
            private_ids: Mutex::new(Vec::new()),
        });
        let (tasks, senders) = EventProjector::spawn(Symbol::from("BTC-USD"), publisher.clone());
        senders
            .public
            .send(vec![level_event(1)])
            .await
            .expect("send public");
        tokio::time::timeout(Duration::from_secs(1), entered_rx)
            .await
            .expect("public publish started")
            .expect("entered");
        senders
            .private
            .send(vec![private_report("evt-private-1")])
            .await
            .expect("send private");
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if !publisher
                    .private_ids
                    .lock()
                    .expect("private ids lock")
                    .is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("private published while public blocked");
        assert_eq!(
            *publisher.private_ids.lock().expect("private ids lock"),
            vec!["evt-private-1".to_string()]
        );
        publisher.release_public.notify_one();
        drop(senders);
        for task in tasks {
            tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .expect("task exits")
                .expect("task join");
        }
    }
}
