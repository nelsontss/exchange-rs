//! Reliable per-symbol private report projector.
//!
//! Reads projected frames from the per-symbol spool, publishes every report in
//! order, retries the current report forever on failure, and advances
//! `private_shipped_seq` only after all reports for a command are acknowledged.

use std::sync::Arc;

use exchange_domain::Symbol;
use tokio::task::JoinHandle;

use super::EventPublisher;
use super::event_spool::EventSpoolReader;
use super::projector_common::backoff;
use crate::engine::symbol_actor::ActorProgress;

/// Publishes projected private reports for one symbol at-least-once.
pub(crate) struct PrivateProjector {
    symbol: Symbol,
    spool: EventSpoolReader<exchange_proto::exchange::v1::PrivateReportEnvelope>,
    publisher: Arc<dyn EventPublisher>,
    progress: Arc<ActorProgress>,
}

impl PrivateProjector {
    pub(crate) fn spawn(
        symbol: Symbol,
        spool: EventSpoolReader<exchange_proto::exchange::v1::PrivateReportEnvelope>,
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
            match self.spool.next_frame() {
                Ok(Some(frame)) => {
                    for report in &frame.items {
                        let mut attempts = 0u32;
                        loop {
                            attempts = attempts.saturating_add(1);
                            match self
                                .publisher
                                .publish_private(&self.symbol, std::slice::from_ref(report))
                                .await
                            {
                                Ok(()) => break,
                                Err(error) => {
                                    if attempts == 1 || attempts.is_multiple_of(10) {
                                        tracing::warn!(
                                            symbol = %self.symbol,
                                            command_seq = frame.command_seq,
                                            event_id = %report.event_id,
                                            attempts,
                                            error = %error,
                                            "private report publish failed; retrying current record"
                                        );
                                    }
                                    tokio::time::sleep(backoff(attempts)).await;
                                }
                            }
                        }
                    }
                    if let Err(error) = self.spool.ack_frame(&frame) {
                        tracing::error!(
                            symbol = %self.symbol,
                            command_seq = frame.command_seq,
                            error = %error,
                            "failed acknowledging private spool frame; stopping private projection"
                        );
                        self.progress.record_private_failed();
                        return;
                    }
                    self.progress.record_private_shipped(frame.command_seq);
                }
                Ok(None) => notified.await,
                Err(error) => {
                    tracing::error!(
                        symbol = %self.symbol,
                        error = %error,
                        "failed reading private spool; stopping private projection"
                    );
                    self.progress.record_private_failed();
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::time::Duration;

    use async_trait::async_trait;
    use exchange_proto::exchange::v1::{MarketEventEnvelope, PrivateReportEnvelope};

    use super::*;
    use crate::kafka::{EventSpool, KafkaError};

    struct RetryingPublisher {
        attempts: Mutex<Vec<String>>,
        failures: Mutex<HashMap<String, usize>>,
    }

    #[async_trait]
    impl EventPublisher for RetryingPublisher {
        async fn publish_public(
            &self,
            _symbol: &Symbol,
            _events: &[MarketEventEnvelope],
        ) -> Result<(), KafkaError> {
            Ok(())
        }

        async fn publish_private(
            &self,
            _symbol: &Symbol,
            reports: &[PrivateReportEnvelope],
        ) -> Result<(), KafkaError> {
            let report = &reports[0];
            self.attempts
                .lock()
                .expect("attempts lock")
                .push(report.event_id.clone());
            let mut failures = self.failures.lock().expect("failures lock");
            if let Some(remaining) = failures.get_mut(&report.event_id)
                && *remaining > 0
            {
                *remaining -= 1;
                return Err(KafkaError::Backend("simulated failure".to_string()));
            }
            Ok(())
        }
    }

    fn report(event_id: &str, report_index: u64) -> PrivateReportEnvelope {
        PrivateReportEnvelope {
            event_id: event_id.to_string(),
            command_seq: 1,
            ts_micros: 1,
            symbol: "BTC-USD".to_string(),
            participant: "alice".to_string(),
            kind: None,
            report_index,
        }
    }

    #[tokio::test]
    async fn retries_current_record_until_ack_and_advances_after_all_reports() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spool =
            EventSpool::<PrivateReportEnvelope>::create(dir.path(), 0).expect("create spool");
        let (writer, reader) = spool.into_parts();
        writer
            .append(1, &[report("r1", 0), report("r2", 1)])
            .expect("append frame");

        let publisher = Arc::new(RetryingPublisher {
            attempts: Mutex::new(Vec::new()),
            failures: Mutex::new(HashMap::from([
                ("r1".to_string(), 2),
                ("r2".to_string(), 1),
            ])),
        });
        let (progress, _wake) = ActorProgress::new(0, None, 0, 0);
        let task = PrivateProjector::spawn(
            Symbol::from("BTC-USD"),
            reader,
            publisher.clone(),
            progress.clone(),
        );

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if progress.private_shipped() == Ok(1) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("private projector catches up");
        assert_eq!(
            *publisher.attempts.lock().expect("attempts lock"),
            vec!["r1", "r1", "r1", "r2", "r2"]
        );
        task.abort();
    }
}
