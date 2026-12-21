use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use exchange_domain::{ParticipantId, RequestId, Side, Symbol, TimeInForce};
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};

use super::SymbolActorHandle;
use crate::checkpoint::{CheckpointError, CheckpointStore};
use crate::engine::BookSnapshot;
use crate::engine::MatchingSymbolEngine;
use crate::engine::clock::SystemClock;
use crate::engine::order::{CancelAck, CancelRequest, Order, SubmitAck};
use crate::engine::symbol_engine::{SymbolCheckpoint, SymbolEngine};
use crate::kafka::{EventBatch, EventProjection};
use crate::wal::{LogStore, WalError, WalRecord};

fn order(request_id: &str) -> Order {
    Order {
        symbol: Symbol::from("BTC-USD"),
        request_id: RequestId::from(request_id),
        participant: ParticipantId::from("alice"),
        side: Side::Buy,
        price: 100,
        quantity: 1,
        time_in_force: TimeInForce::Gtc,
    }
}

struct RecordingEngine {
    inner: MatchingSymbolEngine,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl SymbolEngine for RecordingEngine {
    fn submit(&mut self, order: &Order, command_seq: u64) -> SubmitAck {
        self.events.lock().expect("events lock").push("apply");
        self.inner.submit(order, command_seq)
    }

    fn cancel(&mut self, cancel: &CancelRequest, command_seq: u64) -> CancelAck {
        self.events.lock().expect("events lock").push("apply");
        self.inner.cancel(cancel, command_seq)
    }

    fn public_book_snapshot(&self) -> BookSnapshot {
        self.inner.public_book_snapshot()
    }

    fn checkpoint(&self) -> SymbolCheckpoint {
        self.inner.capture_checkpoint()
    }

    fn restore(
        checkpoint: SymbolCheckpoint,
        latest_command_seq: u64,
    ) -> Result<Self, CheckpointError> {
        Ok(Self {
            inner: MatchingSymbolEngine::restore_checkpoint(checkpoint, latest_command_seq)?,
            events: Arc::new(Mutex::new(Vec::new())),
        })
    }
}

struct NoopCheckpointStore;

#[async_trait]
impl CheckpointStore for NoopCheckpointStore {
    async fn load(&self) -> Result<Option<Vec<u8>>, CheckpointError> {
        Ok(None)
    }

    async fn store(&self, _bytes: Vec<u8>) -> Result<(), CheckpointError> {
        Ok(())
    }
}

struct RecordingStore {
    events: Arc<Mutex<Vec<&'static str>>>,
    batches: Arc<Mutex<Vec<usize>>>,
    rotates: Arc<Mutex<Vec<u64>>>,
    trims: Arc<Mutex<Vec<u64>>>,
    fail_sync: bool,
}

impl LogStore for RecordingStore {
    fn append(&mut self, records: &[WalRecord]) -> Result<(), WalError> {
        self.events.lock().expect("events lock").push("append");
        self.batches
            .lock()
            .expect("batches lock")
            .push(records.len());
        Ok(())
    }

    fn sync(&mut self) -> Result<(), WalError> {
        self.events.lock().expect("events lock").push("sync");
        if self.fail_sync {
            Err(WalError::Corrupt("simulated fsync failure".to_string()))
        } else {
            Ok(())
        }
    }

    fn rotate(&mut self, next_seq: u64) -> Result<(), WalError> {
        self.rotates.lock().expect("rotates lock").push(next_seq);
        Ok(())
    }

    fn trim(&mut self, checkpoint_seq: u64) -> Result<(), WalError> {
        self.trims.lock().expect("trims lock").push(checkpoint_seq);
        Ok(())
    }
}

#[tokio::test]
async fn wal_append_and_sync_happen_before_engine_apply() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let batches = Arc::new(Mutex::new(Vec::new()));
    let engine = RecordingEngine {
        inner: MatchingSymbolEngine::new(Symbol::from("BTC-USD")),
        events: events.clone(),
    };
    let store = RecordingStore {
        events: events.clone(),
        batches,
        rotates: Arc::new(Mutex::new(Vec::new())),
        trims: Arc::new(Mutex::new(Vec::new())),
        fail_sync: false,
    };
    let handle = SymbolActorHandle::spawn(
        &Symbol::from("BTC-USD"),
        4,
        engine,
        Box::new(store),
        Arc::new(NoopCheckpointStore),
        Arc::new(SystemClock),
        u64::MAX,
        0,
        0,
        None,
        None,
        0,
        None,
        EventProjection::new(0, 0),
        EventBatch::default(),
        None,
        None,
    );

    let reply = handle.try_submit(order("req-1")).expect("enqueue");
    let ack = reply.await.expect("reply").expect("ack");
    assert!(matches!(ack, SubmitAck::Accepted { .. }));
    assert_eq!(
        *events.lock().expect("events lock"),
        vec!["append", "sync", "apply"]
    );
}

#[tokio::test]
async fn sync_failure_does_not_apply_or_ack_and_stops_symbol() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let batches = Arc::new(Mutex::new(Vec::new()));
    let engine = RecordingEngine {
        inner: MatchingSymbolEngine::new(Symbol::from("BTC-USD")),
        events: events.clone(),
    };
    let store = RecordingStore {
        events: events.clone(),
        batches,
        rotates: Arc::new(Mutex::new(Vec::new())),
        trims: Arc::new(Mutex::new(Vec::new())),
        fail_sync: true,
    };
    let handle = SymbolActorHandle::spawn(
        &Symbol::from("BTC-USD"),
        4,
        engine,
        Box::new(store),
        Arc::new(NoopCheckpointStore),
        Arc::new(SystemClock),
        u64::MAX,
        0,
        0,
        None,
        None,
        0,
        None,
        EventProjection::new(0, 0),
        EventBatch::default(),
        None,
        None,
    );

    let reply = handle.try_submit(order("req-1")).expect("enqueue");
    assert!(reply.await.is_err(), "failed sync must not ack");
    assert_eq!(*events.lock().expect("events lock"), vec!["append", "sync"]);

    match handle.try_submit(order("req-2")) {
        Err(_) => {}
        Ok(reply) => assert!(reply.await.is_err(), "failed symbol does not ack"),
    }
}

struct GatedStore {
    batches: Arc<Mutex<Vec<usize>>>,
    entered: Option<oneshot::Sender<()>>,
    release: Option<oneshot::Receiver<()>>,
}

impl LogStore for GatedStore {
    fn append(&mut self, records: &[WalRecord]) -> Result<(), WalError> {
        self.batches
            .lock()
            .expect("batches lock")
            .push(records.len());
        Ok(())
    }

    fn sync(&mut self) -> Result<(), WalError> {
        if let Some(entered) = self.entered.take() {
            let _ = entered.send(());
        }
        if let Some(release) = self.release.take() {
            let _ = release.blocking_recv();
        }
        Ok(())
    }
}

#[tokio::test]
async fn queued_commands_each_append_and_sync_their_own_record() {
    let batches = Arc::new(Mutex::new(Vec::new()));
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let store = GatedStore {
        batches: batches.clone(),
        entered: Some(entered_tx),
        release: Some(release_rx),
    };
    let handle = SymbolActorHandle::spawn(
        &Symbol::from("BTC-USD"),
        8,
        MatchingSymbolEngine::new(Symbol::from("BTC-USD")),
        Box::new(store),
        Arc::new(NoopCheckpointStore),
        Arc::new(SystemClock),
        u64::MAX,
        0,
        0,
        None,
        None,
        0,
        None,
        EventProjection::new(0, 0),
        EventBatch::default(),
        None,
        None,
    );

    let first = handle.try_submit(order("req-1")).expect("enqueue first");
    timeout(Duration::from_secs(2), entered_rx)
        .await
        .expect("first sync starts")
        .expect("entered signal");

    let mut queued = Vec::new();
    for i in 2..6 {
        queued.push(
            handle
                .try_submit(order(&format!("req-{i}")))
                .expect("enqueue queued"),
        );
    }
    release_tx.send(()).expect("release first sync");

    first.await.expect("first reply").expect("first ack");
    for reply in queued {
        reply.await.expect("queued reply").expect("queued ack");
    }

    assert_eq!(*batches.lock().expect("batches lock"), vec![1, 1, 1, 1, 1]);
}

struct GatedCheckpointStore {
    entered: Mutex<Option<oneshot::Sender<()>>>,
    release: tokio::sync::Mutex<Option<oneshot::Receiver<()>>>,
    stored: Mutex<Vec<Vec<u8>>>,
}

#[async_trait]
impl CheckpointStore for GatedCheckpointStore {
    async fn load(&self) -> Result<Option<Vec<u8>>, CheckpointError> {
        Ok(None)
    }

    async fn store(&self, bytes: Vec<u8>) -> Result<(), CheckpointError> {
        if let Some(entered) = self.entered.lock().expect("entered lock").take() {
            let _ = entered.send(());
        }
        if let Some(release) = self.release.lock().await.take() {
            let _ = release.await;
        }
        self.stored.lock().expect("stored lock").push(bytes);
        Ok(())
    }
}

#[tokio::test]
async fn checkpoint_upload_does_not_block_commands_and_trims_after_durable() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let batches = Arc::new(Mutex::new(Vec::new()));
    let rotates = Arc::new(Mutex::new(Vec::new()));
    let trims = Arc::new(Mutex::new(Vec::new()));
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let checkpoint_store = Arc::new(GatedCheckpointStore {
        entered: Mutex::new(Some(entered_tx)),
        release: tokio::sync::Mutex::new(Some(release_rx)),
        stored: Mutex::new(Vec::new()),
    });

    let engine = RecordingEngine {
        inner: MatchingSymbolEngine::new(Symbol::from("BTC-USD")),
        events: events.clone(),
    };
    let store = RecordingStore {
        events: events.clone(),
        batches,
        rotates: rotates.clone(),
        trims: trims.clone(),
        fail_sync: false,
    };
    let handle = SymbolActorHandle::spawn(
        &Symbol::from("BTC-USD"),
        8,
        engine,
        Box::new(store),
        checkpoint_store.clone() as Arc<dyn CheckpointStore>,
        Arc::new(SystemClock),
        1,
        0,
        0,
        None,
        None,
        0,
        None,
        EventProjection::new(0, 0),
        EventBatch::default(),
        None,
        None,
    );

    let first = handle.try_submit(order("req-1")).expect("enqueue first");
    timeout(Duration::from_secs(2), first)
        .await
        .expect("first reply")
        .expect("first reply value")
        .expect("first ack");
    timeout(Duration::from_secs(2), entered_rx)
        .await
        .expect("checkpoint upload starts")
        .expect("entered signal");
    assert_eq!(*rotates.lock().expect("rotates lock"), vec![2]);
    assert!(trims.lock().expect("trims lock").is_empty());

    // The actor continues while the checkpoint PUT is still blocked.
    let second = handle.try_submit(order("req-2")).expect("enqueue second");
    timeout(Duration::from_secs(2), second)
        .await
        .expect("second reply")
        .expect("second reply value")
        .expect("second ack");
    assert!(trims.lock().expect("trims lock").is_empty());

    release_tx.send(()).expect("release checkpoint upload");
    let mut trimmed = false;
    for _ in 0..200 {
        if trims.lock().expect("trims lock").first() == Some(&1) {
            trimmed = true;
            break;
        }
        sleep(Duration::from_millis(5)).await;
    }
    assert!(trimmed, "trim happens after durable checkpoint");
    assert!(
        !checkpoint_store
            .stored
            .lock()
            .expect("stored lock")
            .is_empty()
    );
}

struct FailingCheckpointStore {
    failed: Mutex<Option<oneshot::Sender<()>>>,
}

#[async_trait]
impl CheckpointStore for FailingCheckpointStore {
    async fn load(&self) -> Result<Option<Vec<u8>>, CheckpointError> {
        Ok(None)
    }

    async fn store(&self, _bytes: Vec<u8>) -> Result<(), CheckpointError> {
        if let Some(failed) = self.failed.lock().expect("failed lock").take() {
            let _ = failed.send(());
        }
        Err(CheckpointError::Storage(
            "simulated upload failure".to_string(),
        ))
    }
}

#[tokio::test]
async fn checkpoint_upload_failure_fail_stops_symbol_without_trim() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let batches = Arc::new(Mutex::new(Vec::new()));
    let rotates = Arc::new(Mutex::new(Vec::new()));
    let trims = Arc::new(Mutex::new(Vec::new()));
    let engine = RecordingEngine {
        inner: MatchingSymbolEngine::new(Symbol::from("BTC-USD")),
        events: events.clone(),
    };
    let store = RecordingStore {
        events: events.clone(),
        batches,
        rotates,
        trims: trims.clone(),
        fail_sync: false,
    };
    let (failed_tx, failed_rx) = oneshot::channel();
    let handle = SymbolActorHandle::spawn(
        &Symbol::from("BTC-USD"),
        8,
        engine,
        Box::new(store),
        Arc::new(FailingCheckpointStore {
            failed: Mutex::new(Some(failed_tx)),
        }),
        Arc::new(SystemClock),
        1,
        0,
        0,
        None,
        None,
        0,
        None,
        EventProjection::new(0, 0),
        EventBatch::default(),
        None,
        None,
    );

    let first = handle.try_submit(order("req-1")).expect("enqueue first");
    first.await.expect("reply").expect("ack");
    timeout(Duration::from_secs(2), failed_rx)
        .await
        .expect("checkpoint upload attempted")
        .expect("failed signal");

    timeout(Duration::from_secs(2), async {
        loop {
            match handle.try_submit(order("probe")) {
                Err(_) => break,
                Ok(reply) => {
                    if reply.await.is_err() {
                        break;
                    }
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("symbol stops after failed checkpoint");
    assert!(trims.lock().expect("trims lock").is_empty());
}

struct FailingGatedStore {
    entered: Option<oneshot::Sender<()>>,
    release: Option<oneshot::Receiver<()>>,
}

impl LogStore for FailingGatedStore {
    fn append(&mut self, _records: &[WalRecord]) -> Result<(), WalError> {
        Ok(())
    }

    fn sync(&mut self) -> Result<(), WalError> {
        if let Some(entered) = self.entered.take() {
            let _ = entered.send(());
        }
        if let Some(release) = self.release.take() {
            let _ = release.blocking_recv();
        }
        Err(WalError::Corrupt("simulated fsync failure".to_string()))
    }
}

#[tokio::test]
async fn queued_commands_fail_without_acking_on_wal_sync_failure() {
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let store = FailingGatedStore {
        entered: Some(entered_tx),
        release: Some(release_rx),
    };
    let handle = SymbolActorHandle::spawn(
        &Symbol::from("BTC-USD"),
        8,
        MatchingSymbolEngine::new(Symbol::from("BTC-USD")),
        Box::new(store),
        Arc::new(NoopCheckpointStore),
        Arc::new(SystemClock),
        u64::MAX,
        0,
        0,
        None,
        None,
        0,
        None,
        EventProjection::new(0, 0),
        EventBatch::default(),
        None,
        None,
    );

    let first = handle.try_submit(order("req-1")).expect("enqueue first");
    timeout(Duration::from_secs(2), entered_rx)
        .await
        .expect("first sync starts")
        .expect("entered signal");
    let second = handle.try_submit(order("req-2")).expect("enqueue second");
    release_tx.send(()).expect("release first sync");

    assert!(
        timeout(Duration::from_secs(2), first)
            .await
            .expect("first resolves")
            .is_err(),
        "failed sync must not ack"
    );
    assert!(
        timeout(Duration::from_secs(2), second)
            .await
            .expect("queued command resolves")
            .is_err(),
        "queued command fails when symbol stops"
    );
}
