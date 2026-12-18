//! Per-symbol async WAL Projector: ships committed WAL records to Kafka.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use exchange_domain::Symbol;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::{WalPublisher, WalReader};
use crate::engine::symbol_actor::ActorProgress;

/// Ships committed WAL frames for one symbol to Kafka at-least-once.
pub(crate) struct WalProjector {
    symbol: Symbol,
    wal_reader: Arc<dyn WalReader>,
    publisher: Arc<dyn WalPublisher>,
    committed_seq: Arc<AtomicU64>,
    notify: Arc<Notify>,
    progress: Arc<ActorProgress>,
    shipped_seq: u64,
}

impl WalProjector {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn(
        symbol: Symbol,
        wal_reader: Arc<dyn WalReader>,
        publisher: Arc<dyn WalPublisher>,
        committed_seq: Arc<AtomicU64>,
        notify: Arc<Notify>,
        progress: Arc<ActorProgress>,
        shipped_seq: u64,
    ) -> JoinHandle<()> {
        let projector = Self {
            symbol,
            wal_reader,
            publisher,
            committed_seq,
            notify,
            progress,
            shipped_seq,
        };
        tokio::spawn(projector.run())
    }

    async fn run(self) {
        let mut shipped_seq = self.shipped_seq;
        let mut failures: u32 = 0;

        loop {
            let target = self.committed_seq.load(Ordering::Acquire);
            if shipped_seq < target {
                let records = match self.wal_reader.read_committed(shipped_seq, target) {
                    Ok(records) if !records.is_empty() => records,
                    Ok(_) => {
                        self.progress.record_wal_failed();
                        return;
                    }
                    Err(_) => {
                        self.progress.record_wal_failed();
                        return;
                    }
                };
                let Some(last) = records.last() else {
                    self.progress.record_wal_failed();
                    return;
                };
                match self.publisher.publish(&self.symbol, &records).await {
                    Ok(batch) => {
                        if batch.seq != last.symbol_seq {
                            self.progress.record_wal_failed();
                            return;
                        }
                        shipped_seq = batch.seq;
                        failures = 0;
                        self.progress
                            .record_wal_shipped(shipped_seq, batch.position);
                    }
                    Err(_) => {
                        failures = failures.saturating_add(1);
                        let shift = failures.min(7);
                        let backoff =
                            Duration::from_millis(10u64 << shift).min(Duration::from_secs(1));
                        tokio::time::sleep(backoff).await;
                    }
                }
            } else {
                self.notify.notified().await;
            }
        }
    }
}
