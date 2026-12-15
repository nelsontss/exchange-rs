//! Per-symbol async Projector: ships committed WAL records to Kafka.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crossbeam_channel::Sender;
use exchange_domain::Symbol;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::{WalPublisher, WalReader};
use crate::engine::symbol_actor::ActorControl;

pub(crate) fn spawn_wal_projector(
    symbol: Symbol,
    wal_reader: Arc<dyn WalReader>,
    publisher: Arc<dyn WalPublisher>,
    committed_seq: Arc<AtomicU64>,
    notify: Arc<Notify>,
    control: Sender<ActorControl>,
    initial_shipped_seq: u64,
) -> JoinHandle<()> {
    tokio::spawn(run_wal_projector(
        symbol,
        wal_reader,
        publisher,
        committed_seq,
        notify,
        control,
        initial_shipped_seq,
    ))
}

async fn run_wal_projector(
    symbol: Symbol,
    wal_reader: Arc<dyn WalReader>,
    publisher: Arc<dyn WalPublisher>,
    committed_seq: Arc<AtomicU64>,
    notify: Arc<Notify>,
    control: Sender<ActorControl>,
    mut shipped_seq: u64,
) {
    let mut failures: u32 = 0;

    loop {
        let target = committed_seq.load(Ordering::Acquire);
        if shipped_seq < target {
            let records = match wal_reader.read_committed(shipped_seq, target) {
                Ok(records) if !records.is_empty() => records,
                Ok(_) => {
                    let _ = control.send(ActorControl::ProjectorFailed);
                    return;
                }
                Err(_) => {
                    let _ = control.send(ActorControl::ProjectorFailed);
                    return;
                }
            };
            let Some(last) = records.last() else {
                let _ = control.send(ActorControl::ProjectorFailed);
                return;
            };
            match publisher.publish(&symbol, &records).await {
                Ok(batch) => {
                    if batch.seq != last.symbol_seq {
                        let _ = control.send(ActorControl::ProjectorFailed);
                        return;
                    }
                    shipped_seq = batch.seq;
                    failures = 0;
                    if control
                        .send(ActorControl::ProjectorShipped {
                            seq: shipped_seq,
                            position: batch.position,
                        })
                        .is_err()
                    {
                        return;
                    }
                }
                Err(_) => {
                    failures = failures.saturating_add(1);
                    let shift = failures.min(7);
                    let backoff = Duration::from_millis(10u64 << shift).min(Duration::from_secs(1));
                    tokio::time::sleep(backoff).await;
                }
            }
        } else {
            notify.notified().await;
        }
    }
}
