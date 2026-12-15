use std::sync::{Arc, Mutex};
use std::time::Duration;

use exchange_domain::{ParticipantId, RequestId, Side, Symbol, TimeInForce};
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::SymbolHandle;
use crate::engine::clock::SystemClock;
use crate::engine::order::{CancelAck, CancelRequest, Order, SubmitAck};
use crate::engine::symbol_engine::{SymbolCommands, SymbolEngine};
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
    inner: SymbolEngine,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl SymbolCommands for RecordingEngine {
    fn submit(&mut self, order: &Order) -> SubmitAck {
        self.events.lock().expect("events lock").push("apply");
        self.inner.submit(order)
    }

    fn cancel(&mut self, cancel: &CancelRequest) -> CancelAck {
        self.events.lock().expect("events lock").push("apply");
        self.inner.cancel(cancel)
    }
}

struct RecordingStore {
    events: Arc<Mutex<Vec<&'static str>>>,
    batches: Arc<Mutex<Vec<usize>>>,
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
}

#[tokio::test]
async fn wal_append_and_sync_happen_before_engine_apply() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let batches = Arc::new(Mutex::new(Vec::new()));
    let engine = RecordingEngine {
        inner: SymbolEngine::new(Symbol::from("BTC-USD")),
        events: events.clone(),
    };
    let store = RecordingStore {
        events: events.clone(),
        batches,
        fail_sync: false,
    };
    let handle = SymbolHandle::spawn(
        &Symbol::from("BTC-USD"),
        4,
        engine,
        Box::new(store),
        Arc::new(SystemClock),
        0,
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
        inner: SymbolEngine::new(Symbol::from("BTC-USD")),
        events: events.clone(),
    };
    let store = RecordingStore {
        events: events.clone(),
        batches,
        fail_sync: true,
    };
    let handle = SymbolHandle::spawn(
        &Symbol::from("BTC-USD"),
        4,
        engine,
        Box::new(store),
        Arc::new(SystemClock),
        0,
    );

    let reply = handle.try_submit(order("req-1")).expect("enqueue");
    assert!(reply.await.is_err(), "failed sync must not ack");
    assert_eq!(*events.lock().expect("events lock"), vec!["append", "sync"]);

    let next = handle.try_submit(order("req-2"));
    assert!(next.is_err(), "failed symbol rejects new commands");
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
async fn queued_commands_share_one_wal_sync_batch() {
    let batches = Arc::new(Mutex::new(Vec::new()));
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let store = GatedStore {
        batches: batches.clone(),
        entered: Some(entered_tx),
        release: Some(release_rx),
    };
    let handle = SymbolHandle::spawn(
        &Symbol::from("BTC-USD"),
        8,
        SymbolEngine::new(Symbol::from("BTC-USD")),
        Box::new(store),
        Arc::new(SystemClock),
        0,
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

    assert_eq!(*batches.lock().expect("batches lock"), vec![1, 4]);
}
