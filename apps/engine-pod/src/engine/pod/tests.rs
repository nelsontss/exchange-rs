use std::sync::Arc;

use async_trait::async_trait;
use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};

use super::Pod;
use crate::checkpoint::{CheckpointError, CheckpointStore};
use crate::engine::MatchingSymbolEngine;
use crate::engine::{
    BookSnapshotError, CancelAck, CancelRejectCode, CancelRequest, Order, OrderSnapshot,
    RejectCode, SubmitAck,
};
use crate::wal::{LogStore, WalError, WalRecord};

const BTC: &str = "BTC-USD";

/// No-op log store for tests that do not exercise WAL persistence.
struct TestLog;

impl LogStore for TestLog {
    fn append(&mut self, _records: &[WalRecord]) -> Result<(), WalError> {
        Ok(())
    }

    fn sync(&mut self) -> Result<(), WalError> {
        Ok(())
    }
}

struct TestCheckpointStore;

#[async_trait]
impl CheckpointStore for TestCheckpointStore {
    async fn load(&self) -> Result<Option<Vec<u8>>, CheckpointError> {
        Ok(None)
    }

    async fn store(&self, _bytes: Vec<u8>) -> Result<(), CheckpointError> {
        Ok(())
    }
}

async fn test_pod(symbols: Vec<Symbol>, mailbox_capacity: usize) -> Pod {
    Pod::with_engines(
        symbols,
        mailbox_capacity,
        u64::MAX,
        |symbol| MatchingSymbolEngine::new(symbol.clone()),
        |_, _| Box::new(TestLog) as Box<dyn LogStore>,
        |_| Arc::new(TestCheckpointStore) as Arc<dyn CheckpointStore>,
    )
    .await
}

async fn pod() -> Pod {
    test_pod(vec![Symbol::from(BTC)], super::DEFAULT_MAILBOX_CAPACITY).await
}

fn order(
    request_id: &str,
    participant: &str,
    side: Side,
    price: i64,
    quantity: u64,
    time_in_force: TimeInForce,
) -> Order {
    Order {
        symbol: Symbol::from(BTC),
        request_id: RequestId::from(request_id),
        participant: ParticipantId::from(participant),
        side,
        price,
        quantity,
        time_in_force,
    }
}

fn accepted(ack: SubmitAck) -> OrderSnapshot {
    match ack {
        SubmitAck::Accepted { order } => order,
        SubmitAck::Rejected { code } => panic!("expected acceptance, got {code:?}"),
    }
}

fn rejected(ack: SubmitAck) -> RejectCode {
    match ack {
        SubmitAck::Rejected { code } => code,
        SubmitAck::Accepted { order } => panic!("expected rejection, got {order:?}"),
    }
}

#[tokio::test]
async fn resting_order_returns_order_info() {
    let pod = pod().await;

    let snapshot = accepted(
        pod.submit(order(
            "req-1",
            "alice",
            Side::Sell,
            100,
            5,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );

    assert_eq!(
        snapshot,
        OrderSnapshot {
            order_id: OrderId::new(1),
            symbol: Symbol::from(BTC),
            side: Side::Sell,
            price: 100,
            quantity: 5,
            time_in_force: TimeInForce::Gtc,
        }
    );
}

#[tokio::test]
async fn accepted_crossing_order_returns_only_order_info() {
    let pod = pod().await;

    accepted(
        pod.submit(order(
            "req-maker",
            "alice",
            Side::Sell,
            100,
            5,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );

    let snapshot = accepted(
        pod.submit(order(
            "req-taker",
            "bob",
            Side::Buy,
            100,
            3,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );

    assert_eq!(snapshot.order_id, OrderId::new(2));
    assert_eq!(snapshot.side, Side::Buy);
    assert_eq!(snapshot.price, 100);
    assert_eq!(snapshot.quantity, 3);
}

#[tokio::test]
async fn accepted_ioc_returns_only_order_info() {
    let pod = pod().await;

    accepted(
        pod.submit(order(
            "req-maker",
            "alice",
            Side::Sell,
            100,
            2,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );

    let snapshot = accepted(
        pod.submit(order(
            "req-taker",
            "bob",
            Side::Buy,
            100,
            5,
            TimeInForce::Ioc,
        ))
        .await
        .unwrap(),
    );

    assert_eq!(snapshot.order_id, OrderId::new(2));
    assert_eq!(snapshot.quantity, 5);
}

#[tokio::test]
async fn engine_rejects_change_nothing() {
    let pod = pod().await;

    accepted(
        pod.submit(order(
            "req-maker",
            "alice",
            Side::Sell,
            100,
            2,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );

    assert_eq!(
        rejected(
            pod.submit(order(
                "req-post-only",
                "bob",
                Side::Buy,
                100,
                1,
                TimeInForce::PostOnly,
            ))
            .await
            .unwrap()
        ),
        RejectCode::WouldCross
    );

    assert_eq!(
        rejected(
            pod.submit(order("req-fok", "bob", Side::Buy, 100, 5, TimeInForce::Fok,))
                .await
                .unwrap()
        ),
        RejectCode::InsufficientLiquidity
    );

    assert_eq!(
        rejected(
            pod.submit(order(
                "req-zero",
                "bob",
                Side::Buy,
                100,
                0,
                TimeInForce::Gtc,
            ))
            .await
            .unwrap()
        ),
        RejectCode::QuantityNotPositive
    );

    // Rejects consumed no order ids.
    let snapshot = accepted(
        pod.submit(order(
            "req-next",
            "carol",
            Side::Buy,
            100,
            2,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    assert_eq!(snapshot.order_id, OrderId::new(2));
}

#[tokio::test]
async fn unknown_symbol_is_rejected() {
    let pod = pod().await;

    let mut eth = order("req-1", "alice", Side::Buy, 100, 1, TimeInForce::Gtc);
    eth.symbol = Symbol::from("ETH-USD");

    assert_eq!(
        rejected(pod.submit(eth).await.unwrap()),
        RejectCode::UnknownSymbol
    );
}

#[tokio::test]
async fn quantity_overflow_is_rejected() {
    let pod = pod().await;

    accepted(
        pod.submit(order(
            "req-1",
            "alice",
            Side::Sell,
            100,
            u64::MAX,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );

    assert_eq!(
        rejected(
            pod.submit(order("req-2", "bob", Side::Sell, 100, 1, TimeInForce::Gtc,))
                .await
                .unwrap()
        ),
        RejectCode::QuantityOverflow
    );
}

#[tokio::test]
async fn symbols_have_independent_engines() {
    let pod = test_pod(
        vec![Symbol::from(BTC), Symbol::from("ETH-USD")],
        super::DEFAULT_MAILBOX_CAPACITY,
    )
    .await;

    let btc = accepted(
        pod.submit(order(
            "req-btc",
            "alice",
            Side::Buy,
            100,
            1,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    let mut eth_order = order("req-eth", "alice", Side::Buy, 50, 1, TimeInForce::Gtc);
    eth_order.symbol = Symbol::from("ETH-USD");
    let eth = accepted(pod.submit(eth_order).await.unwrap());

    assert_eq!(btc.order_id, OrderId::new(1));
    assert_eq!(eth.order_id, OrderId::new(1));
    assert_eq!(eth.symbol, Symbol::from("ETH-USD"));
    assert_ne!(btc.symbol, eth.symbol);
}

fn cancel_request(participant: &str, order_id: u64) -> CancelRequest {
    CancelRequest {
        symbol: Symbol::from(BTC),
        request_id: RequestId::from(format!("cancel-{order_id}")),
        participant: ParticipantId::from(participant),
        order_id: OrderId::new(order_id),
    }
}

fn cancelled(ack: CancelAck) -> OrderSnapshot {
    match ack {
        CancelAck::Cancelled { order } => order,
        CancelAck::Rejected { code } => panic!("expected cancellation, got {code:?}"),
    }
}

fn cancel_rejected(ack: CancelAck) -> CancelRejectCode {
    match ack {
        CancelAck::Rejected { code } => code,
        CancelAck::Cancelled { order, .. } => panic!("expected cancel reject, got {order:?}"),
    }
}

#[tokio::test]
async fn live_order_can_be_cancelled_by_its_owner() {
    let pod = pod().await;

    let placed = accepted(
        pod.submit(order(
            "req-1",
            "alice",
            Side::Sell,
            100,
            5,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    assert_eq!(placed.order_id, OrderId::new(1));

    let snapshot = cancelled(pod.cancel(cancel_request("alice", 1)).await.unwrap());
    assert_eq!(
        snapshot,
        OrderSnapshot {
            order_id: OrderId::new(1),
            symbol: Symbol::from(BTC),
            side: Side::Sell,
            price: 100,
            quantity: 5,
            time_in_force: TimeInForce::Gtc,
        }
    );

    // The order is no longer live.
    assert_eq!(
        cancel_rejected(pod.cancel(cancel_request("alice", 1)).await.unwrap()),
        CancelRejectCode::OrderNotActive
    );
}

#[tokio::test]
async fn cancel_removes_liquidity_from_the_book() {
    let pod = pod().await;

    accepted(
        pod.submit(order(
            "req-1",
            "alice",
            Side::Sell,
            100,
            5,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    cancelled(pod.cancel(cancel_request("alice", 1)).await.unwrap());

    // With the maker gone, a fill-or-kill buy cannot fill.
    assert_eq!(
        rejected(
            pod.submit(order("req-fok", "bob", Side::Buy, 100, 5, TimeInForce::Fok,))
                .await
                .unwrap()
        ),
        RejectCode::InsufficientLiquidity
    );
}

#[tokio::test]
async fn cancelling_a_filled_order_is_not_active() {
    let pod = pod().await;

    accepted(
        pod.submit(order(
            "req-maker",
            "alice",
            Side::Sell,
            100,
            2,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    accepted(
        pod.submit(order(
            "req-taker",
            "bob",
            Side::Buy,
            100,
            2,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );

    assert_eq!(
        cancel_rejected(pod.cancel(cancel_request("alice", 1)).await.unwrap()),
        CancelRejectCode::OrderNotActive
    );
}

#[tokio::test]
async fn unknown_order_cancel_is_not_found() {
    let pod = pod().await;

    assert_eq!(
        cancel_rejected(pod.cancel(cancel_request("alice", 99)).await.unwrap()),
        CancelRejectCode::OrderNotFound
    );
}

#[tokio::test]
async fn another_participant_cannot_cancel_the_order() {
    let pod = pod().await;

    accepted(
        pod.submit(order(
            "req-1",
            "alice",
            Side::Sell,
            100,
            5,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );

    assert_eq!(
        cancel_rejected(pod.cancel(cancel_request("bob", 1)).await.unwrap()),
        CancelRejectCode::OrderNotFound
    );

    // A failed ownership check does not make the order inactive.
    let snapshot = cancelled(pod.cancel(cancel_request("alice", 1)).await.unwrap());
    assert_eq!(snapshot.order_id, OrderId::new(1));
}

#[tokio::test]
async fn cancel_for_unknown_symbol_is_rejected() {
    let pod = pod().await;

    let mut cancel = cancel_request("alice", 1);
    cancel.symbol = Symbol::from("ETH-USD");

    assert_eq!(
        cancel_rejected(pod.cancel(cancel).await.unwrap()),
        CancelRejectCode::UnknownSymbol
    );
}

use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use tokio::time::{sleep, timeout};

use crate::checkpoint::ObjectStoreCheckpointStore;
use crate::kafka::test_support::{FakeKafka, fake_kafka_runtime};
use crate::wal::FileSegmentLog;

fn mock_checkpoint_object_store() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

async fn spawn_kafka_pod(
    data_dir: PathBuf,
    checkpoint_objects: Arc<dyn ObjectStore>,
    kafka_log: Arc<FakeKafka>,
    checkpoint_interval: u64,
) -> Result<Pod, super::PodError> {
    let data_root = data_dir.clone();
    let kafka_runtime = fake_kafka_runtime(kafka_log, data_dir);
    Pod::with_engines_and_kafka(
        vec![Symbol::from(BTC)],
        super::DEFAULT_MAILBOX_CAPACITY,
        checkpoint_interval,
        |symbol| MatchingSymbolEngine::new(symbol.clone()),
        move |symbol, base_seq| {
            let wal_dir = data_root
                .join(super::symbol_storage_name(symbol))
                .join("wal");
            let wal_missing = !wal_dir.exists();
            let (log, records) = FileSegmentLog::open(&wal_dir, base_seq)?;
            Ok((Box::new(log) as Box<dyn LogStore>, records, wal_missing))
        },
        move |symbol| {
            let key =
                ObjectPath::from(format!("{}/checkpoint", super::symbol_storage_name(symbol)));
            Arc::new(ObjectStoreCheckpointStore::new(
                checkpoint_objects.clone(),
                key,
            )) as Arc<dyn CheckpointStore>
        },
        Some(kafka_runtime),
    )
    .await
}

async fn wait_until(mut predicate: impl FnMut() -> bool) {
    timeout(Duration::from_secs(3), async {
        loop {
            if predicate() {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("condition reached before timeout");
}

fn hex_symbol(symbol: &Symbol) -> String {
    use std::fmt::Write as _;
    let mut hex = String::new();
    for byte in symbol.as_str().bytes() {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

fn wal_empty(data_dir: &std::path::Path) -> bool {
    let dir = data_dir.join(BTC).join("wal");
    match fs::read_dir(dir) {
        Ok(mut entries) => entries.next().is_none(),
        Err(_) => true,
    }
}

#[tokio::test]
async fn node_loss_fallback_recovers_checkpoint_plus_kafka_tail() {
    let base = tempfile::tempdir().expect("tempdir");
    let data_dir = base.path().join("data");
    let checkpoint_objects = mock_checkpoint_object_store();
    let kafka = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let symbol = Symbol::from(BTC);

    {
        let pod = spawn_kafka_pod(
            data_dir.clone(),
            checkpoint_objects.clone(),
            kafka.clone(),
            2,
        )
        .await
        .expect("open kafka pod");
        accepted(
            pod.submit(order(
                "req-1",
                "alice",
                Side::Sell,
                100,
                5,
                TimeInForce::Gtc,
            ))
            .await
            .unwrap(),
        );
        accepted(
            pod.submit(order("req-2", "bob", Side::Buy, 100, 3, TimeInForce::Gtc))
                .await
                .unwrap(),
        );
        let data_dir_wait = data_dir.clone();
        wait_until(move || wal_empty(&data_dir_wait)).await;
        assert_eq!(kafka.records_for(&symbol).len(), 2);

        // Tail after the checkpoint: shipped to Kafka but not yet checkpointed.
        accepted(
            pod.submit(order(
                "req-3",
                "alice",
                Side::Sell,
                101,
                4,
                TimeInForce::Gtc,
            ))
            .await
            .unwrap(),
        );
        wait_until(|| kafka.records_for(&symbol).len() == 3).await;
    }

    // Simulate node/disk loss: local data dir is gone, checkpoint object + Kafka remain.
    fs::remove_dir_all(&data_dir).expect("remove local data dir");

    let pod = spawn_kafka_pod(data_dir.clone(), checkpoint_objects, kafka, 10_000)
        .await
        .expect("fallback recovery");

    let wal_dir = data_dir.join(BTC).join("wal");
    assert!(
        fs::read_dir(&wal_dir)
            .expect("materialized wal dir")
            .next()
            .is_some(),
        "fallback materializes recovered tail into local WAL"
    );

    assert_eq!(
        cancel_rejected(pod.cancel(cancel_request("bob", 2)).await.unwrap()),
        CancelRejectCode::OrderNotActive
    );
    let fill = accepted(
        pod.submit(order(
            "req-fill",
            "carol",
            Side::Buy,
            100,
            2,
            TimeInForce::Fok,
        ))
        .await
        .unwrap(),
    );
    assert_eq!(fill.order_id, OrderId::new(4));
    assert_eq!(
        cancel_rejected(pod.cancel(cancel_request("alice", 1)).await.unwrap()),
        CancelRejectCode::OrderNotActive
    );
    let cancelled = cancelled(pod.cancel(cancel_request("alice", 3)).await.unwrap());
    assert_eq!(cancelled.order_id, OrderId::new(3));
    let next = accepted(
        pod.submit(order(
            "req-next",
            "alice",
            Side::Sell,
            102,
            1,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    assert_eq!(next.order_id, OrderId::new(5));
}

#[tokio::test]
async fn node_loss_fallback_without_checkpoint_replays_kafka_from_start() {
    let base = tempfile::tempdir().expect("tempdir");
    let data_dir = base.path().join("data");
    let checkpoint_objects = mock_checkpoint_object_store();
    let kafka = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let symbol = Symbol::from(BTC);

    {
        let pod = spawn_kafka_pod(
            data_dir.clone(),
            checkpoint_objects.clone(),
            kafka.clone(),
            u64::MAX / 2,
        )
        .await
        .expect("open kafka pod");
        accepted(
            pod.submit(order(
                "req-1",
                "alice",
                Side::Sell,
                100,
                5,
                TimeInForce::Gtc,
            ))
            .await
            .unwrap(),
        );
        accepted(
            pod.submit(order(
                "req-2",
                "alice",
                Side::Sell,
                101,
                1,
                TimeInForce::Gtc,
            ))
            .await
            .unwrap(),
        );
        wait_until(|| kafka.records_for(&symbol).len() == 2).await;
    }

    fs::remove_dir_all(&data_dir).expect("remove local data dir");
    let pod = spawn_kafka_pod(data_dir, checkpoint_objects, kafka, u64::MAX / 2)
        .await
        .expect("fallback from kafka start");

    let cancelled = cancelled(pod.cancel(cancel_request("alice", 1)).await.unwrap());
    assert_eq!(cancelled.order_id, OrderId::new(1));
    let next = accepted(
        pod.submit(order(
            "req-3",
            "alice",
            Side::Sell,
            102,
            1,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    assert_eq!(next.order_id, OrderId::new(3));
}

#[tokio::test]
async fn unshipped_tail_is_rpo_on_node_loss() {
    let base = tempfile::tempdir().expect("tempdir");
    let data_dir = base.path().join("data");
    let checkpoint_objects = mock_checkpoint_object_store();
    let kafka = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let symbol = Symbol::from(BTC);

    {
        let pod = spawn_kafka_pod(
            data_dir.clone(),
            checkpoint_objects.clone(),
            kafka.clone(),
            2,
        )
        .await
        .expect("open kafka pod");
        accepted(
            pod.submit(order(
                "req-1",
                "alice",
                Side::Sell,
                100,
                5,
                TimeInForce::Gtc,
            ))
            .await
            .unwrap(),
        );
        accepted(
            pod.submit(order(
                "req-2",
                "alice",
                Side::Sell,
                101,
                1,
                TimeInForce::Gtc,
            ))
            .await
            .unwrap(),
        );
        let data_dir_wait = data_dir.clone();
        wait_until(move || wal_empty(&data_dir_wait)).await;
        assert_eq!(kafka.records_for(&symbol).len(), 2);

        // Every subsequent publish fails: command is acked locally but never shipped.
        kafka.fail_next(usize::MAX);
        accepted(
            pod.submit(order(
                "req-3",
                "alice",
                Side::Sell,
                102,
                1,
                TimeInForce::Gtc,
            ))
            .await
            .unwrap(),
        );
        sleep(Duration::from_millis(50)).await;
        assert_eq!(kafka.records_for(&symbol).len(), 2);
    }

    fs::remove_dir_all(&data_dir).expect("remove local data dir");
    kafka.fail_next(0);
    let pod = spawn_kafka_pod(data_dir, checkpoint_objects, kafka, 10_000)
        .await
        .expect("fallback to checkpoint only");

    assert_eq!(
        cancel_rejected(pod.cancel(cancel_request("alice", 3)).await.unwrap()),
        CancelRejectCode::OrderNotFound
    );
    let next = accepted(
        pod.submit(order(
            "req-new-3",
            "alice",
            Side::Sell,
            103,
            1,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    assert_eq!(next.order_id, OrderId::new(3));
}

use exchange_proto::exchange::v1::{
    DoneReason as ProtoDoneReason, FillRole as ProtoFillRole, Side as ProtoSide,
    market_event_envelope, private_report_envelope,
};

async fn wait_public_count(kafka: &FakeKafka, symbol: &Symbol, count: usize) {
    timeout(Duration::from_secs(3), async {
        loop {
            if kafka.public_events(symbol).len() >= count {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("public events reached count");
}

async fn wait_private_count(kafka: &FakeKafka, symbol: &Symbol, count: usize) {
    timeout(Duration::from_secs(3), async {
        loop {
            if kafka.private_reports(symbol).len() >= count {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("private reports reached count");
}

#[tokio::test]
async fn restart_replays_uncheckpointed_public_events_from_wal() {
    let base = tempfile::tempdir().expect("tempdir");
    let data_dir = base.path().join("data");
    let checkpoint_objects = mock_checkpoint_object_store();
    let kafka = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let symbol = Symbol::from(BTC);
    {
        let pod = spawn_kafka_pod(
            data_dir.clone(),
            checkpoint_objects.clone(),
            kafka.clone(),
            1,
        )
        .await
        .expect("open pod");
        accepted(
            pod.submit(order(
                "req-1",
                "alice",
                Side::Sell,
                100,
                5,
                TimeInForce::Gtc,
            ))
            .await
            .unwrap(),
        );
        wait_until(|| wal_empty(&data_dir)).await;
        assert_eq!(kafka.public_events(&symbol).len(), 2);

        // Command 2 is durable locally, but no public event can be published.
        kafka.fail_next_public_events(usize::MAX);
        accepted(
            pod.submit(order(
                "req-2",
                "alice",
                Side::Sell,
                101,
                1,
                TimeInForce::Gtc,
            ))
            .await
            .unwrap(),
        );
        wait_until(|| kafka.records_for(&symbol).len() == 2).await;
        sleep(Duration::from_millis(50)).await;
        assert!(
            !wal_empty(&data_dir),
            "unacked public command must keep WAL un-trimmed"
        );
        assert_eq!(kafka.public_events(&symbol).len(), 2);
    }

    kafka.fail_next_public_events(0);
    let pod = spawn_kafka_pod(data_dir.clone(), checkpoint_objects, kafka.clone(), 1)
        .await
        .expect("reopen pod");
    wait_until(|| {
        kafka
            .public_events(&symbol)
            .iter()
            .any(|event| event.command_seq == 2)
    })
    .await;
    wait_until(|| wal_empty(&data_dir)).await;
    let public = kafka.public_events(&symbol);
    assert!(public.iter().any(|event| event.command_seq == 2));
    let _ = pod;
}

#[tokio::test]
async fn event_projector_emits_public_events_and_private_reports() {
    let base = tempfile::tempdir().expect("tempdir");
    let data_dir = base.path().join("data");
    let checkpoint_objects = mock_checkpoint_object_store();
    let kafka = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let symbol = Symbol::from(BTC);
    let pod = spawn_kafka_pod(data_dir, checkpoint_objects, kafka.clone(), u64::MAX / 2)
        .await
        .expect("open pod");

    accepted(
        pod.submit(order(
            "req-1",
            "alice",
            Side::Sell,
            100,
            5,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    accepted(
        pod.submit(order("req-2", "bob", Side::Buy, 100, 3, TimeInForce::Gtc))
            .await
            .unwrap(),
    );
    let cancelled = cancelled(pod.cancel(cancel_request("alice", 1)).await.unwrap());
    assert_eq!(cancelled.order_id, OrderId::new(1));
    assert_eq!(
        rejected(
            pod.submit(order(
                "req-fok",
                "carol",
                Side::Buy,
                100,
                5,
                TimeInForce::Fok,
            ))
            .await
            .unwrap()
        ),
        RejectCode::InsufficientLiquidity
    );

    // maker rest (2 public) + crossing taker (3 public) + cancel (2 public)
    wait_public_count(&kafka, &symbol, 7).await;
    // maker ack (1) + taker ack/fill/fill/done (4) + cancel ack/done (2) + reject (1)
    wait_private_count(&kafka, &symbol, 8).await;

    let public = kafka.public_events(&symbol);
    assert_eq!(public.len(), 7);
    for (index, event) in public.iter().enumerate() {
        assert_eq!(event.offset, index as u64 + 1, "contiguous public offset");
        assert_eq!(event.symbol, BTC);
    }
    // Trade for the crossing fill (offset 3).
    assert_eq!(public[2].command_seq, 2);
    let Some(market_event_envelope::Kind::Trade(trade)) = &public[2].kind else {
        panic!("expected trade event, got {:?}", public[2].kind);
    };
    assert_eq!(trade.price_ticks, 100);
    assert_eq!(trade.quantity_lots, 3);
    assert_eq!(trade.taker_side, ProtoSide::Buy as i32);

    let private = kafka.private_reports(&symbol);
    let mut event_ids = std::collections::BTreeSet::new();
    for report in &private {
        assert!(
            event_ids.insert(report.event_id.clone()),
            "unique event ids"
        );
        assert_eq!(report.symbol, BTC);
    }

    // Alice's maker ack is the first report.
    assert_eq!(private[0].participant, "alice");
    let Some(private_report_envelope::Kind::Ack(ack)) = &private[0].kind else {
        panic!("expected ack");
    };
    assert_eq!(ack.request_id, "req-1");
    assert_eq!(ack.order.as_ref().unwrap().order_id, "1");

    // Bob's taker ack, then taker/maker fills, then bob done.
    assert_eq!(private[1].participant, "bob");
    assert!(matches!(
        private[1].kind,
        Some(private_report_envelope::Kind::Ack(_))
    ));
    let Some(private_report_envelope::Kind::Fill(taker_fill)) = &private[2].kind else {
        panic!("expected taker fill");
    };
    assert_eq!(private[2].participant, "bob");
    assert_eq!(taker_fill.role, ProtoFillRole::Taker as i32);
    assert_eq!(taker_fill.side, ProtoSide::Buy as i32);
    assert_eq!(taker_fill.request_id, "req-2");
    let Some(private_report_envelope::Kind::Fill(maker_fill)) = &private[3].kind else {
        panic!("expected maker fill");
    };
    assert_eq!(private[3].participant, "alice");
    assert_eq!(maker_fill.role, ProtoFillRole::Maker as i32);
    assert_eq!(maker_fill.side, ProtoSide::Sell as i32);
    assert_eq!(maker_fill.request_id, "req-1");
    assert_eq!(taker_fill.fill_id, maker_fill.fill_id);
    assert_eq!(private[3].ts_micros, private[2].ts_micros);
    let Some(private_report_envelope::Kind::Done(done)) = &private[4].kind else {
        panic!("expected taker done");
    };
    assert_eq!(private[4].participant, "bob");
    assert_eq!(done.reason, ProtoDoneReason::Filled as i32);
    assert_eq!(done.filled_lots, 3);

    // Cancel produces cancel_ack + done(cancelled) for alice.
    let Some(private_report_envelope::Kind::CancelAck(cancel_ack)) = &private[5].kind else {
        panic!("expected cancel ack");
    };
    assert_eq!(private[5].participant, "alice");
    assert_eq!(cancel_ack.request_id, "cancel-1");
    let Some(private_report_envelope::Kind::Done(done)) = &private[6].kind else {
        panic!("expected cancelled done");
    };
    assert_eq!(done.reason, ProtoDoneReason::Cancelled as i32);
    assert_eq!(done.filled_lots, 3);
    assert_eq!(done.remaining_lots, 2);

    // Rejected FOK emits reject only, no public event.
    assert_eq!(private[7].participant, "carol");
    let Some(private_report_envelope::Kind::Reject(reject)) = &private[7].kind else {
        panic!("expected reject");
    };
    assert_eq!(reject.code, "insufficient_liquidity");
    assert_eq!(public.len(), 7);
}

#[tokio::test]
async fn event_publish_failures_retry_without_duplicate_records() {
    let base = tempfile::tempdir().expect("tempdir");
    let data_dir = base.path().join("data");
    let checkpoint_objects = mock_checkpoint_object_store();
    let kafka = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let symbol = Symbol::from(BTC);
    let pod = spawn_kafka_pod(data_dir, checkpoint_objects, kafka.clone(), u64::MAX / 2)
        .await
        .expect("open pod");

    kafka.fail_next_public_events(2);
    kafka.fail_next_private_events(2);
    accepted(
        pod.submit(order(
            "req-1",
            "alice",
            Side::Sell,
            100,
            5,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    wait_private_count(&kafka, &symbol, 1).await;
    wait_public_count(&kafka, &symbol, 2).await;
    // Retries reuse projected records: shadow state was not re-applied.
    assert_eq!(kafka.private_reports(&symbol).len(), 1);
    assert_eq!(kafka.public_events(&symbol).len(), 2);
}

#[tokio::test]
async fn checkpoint_waits_for_public_projector() {
    let base = tempfile::tempdir().expect("tempdir");
    let data_dir = base.path().join("data");
    let checkpoint_objects = mock_checkpoint_object_store();
    let kafka = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let symbol = Symbol::from(BTC);
    let (entered_rx, release_tx) = kafka.block_next_public_publish();
    let pod = spawn_kafka_pod(data_dir.clone(), checkpoint_objects, kafka.clone(), 1)
        .await
        .expect("open pod");

    accepted(
        pod.submit(order(
            "req-1",
            "alice",
            Side::Sell,
            100,
            5,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    timeout(Duration::from_secs(1), entered_rx)
        .await
        .expect("public publish enters")
        .expect("entered signal");
    wait_until(|| kafka.records_for(&symbol).len() == 1).await;
    wait_private_count(&kafka, &symbol, 1).await;
    sleep(Duration::from_millis(50)).await;
    assert!(
        !wal_empty(&data_dir),
        "checkpoint/trimming must wait for public projection"
    );
    assert!(kafka.public_events(&symbol).is_empty());
    release_tx.send(()).expect("release public publish");
    wait_public_count(&kafka, &symbol, 2).await;
    wait_until(|| wal_empty(&data_dir)).await;
}

#[tokio::test]
async fn checkpoint_waits_for_private_projector() {
    let base = tempfile::tempdir().expect("tempdir");
    let data_dir = base.path().join("data");
    let checkpoint_objects = mock_checkpoint_object_store();
    let kafka = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let symbol = Symbol::from(BTC);
    let (entered_rx, release_tx) = kafka.block_next_private_publish();
    let pod = spawn_kafka_pod(data_dir.clone(), checkpoint_objects, kafka.clone(), 1)
        .await
        .expect("open pod");

    accepted(
        pod.submit(order(
            "req-1",
            "alice",
            Side::Sell,
            100,
            5,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    timeout(Duration::from_secs(1), entered_rx)
        .await
        .expect("private publish enters")
        .expect("entered signal");
    // WAL and public events are shipped, but private ack is required before a
    // checkpoint may be saved or WAL trimmed.
    wait_until(|| kafka.records_for(&symbol).len() == 1).await;
    wait_public_count(&kafka, &symbol, 2).await;
    sleep(Duration::from_millis(50)).await;
    assert!(
        !wal_empty(&data_dir),
        "checkpoint/trimming must wait for private projection"
    );
    assert!(kafka.private_reports(&symbol).is_empty());
    release_tx.send(()).expect("release private publish");
    wait_private_count(&kafka, &symbol, 1).await;
    wait_until(|| wal_empty(&data_dir)).await;
}

#[tokio::test]
async fn restart_replays_uncheckpointed_private_reports_from_wal() {
    let base = tempfile::tempdir().expect("tempdir");
    let data_dir = base.path().join("data");
    let checkpoint_objects = mock_checkpoint_object_store();
    let kafka = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let symbol = Symbol::from(BTC);
    {
        let pod = spawn_kafka_pod(
            data_dir.clone(),
            checkpoint_objects.clone(),
            kafka.clone(),
            1,
        )
        .await
        .expect("open pod");
        accepted(
            pod.submit(order(
                "req-1",
                "alice",
                Side::Sell,
                100,
                5,
                TimeInForce::Gtc,
            ))
            .await
            .unwrap(),
        );
        wait_until(|| wal_empty(&data_dir)).await;
        assert_eq!(kafka.private_reports(&symbol).len(), 1);

        // Command 2 is durable locally, but no private report can be published.
        kafka.fail_next_private_events(usize::MAX);
        accepted(
            pod.submit(order(
                "req-2",
                "alice",
                Side::Sell,
                101,
                1,
                TimeInForce::Gtc,
            ))
            .await
            .unwrap(),
        );
        wait_until(|| kafka.records_for(&symbol).len() == 2).await;
        sleep(Duration::from_millis(50)).await;
        assert!(
            !wal_empty(&data_dir),
            "unacked private command must keep WAL un-trimmed"
        );
        assert_eq!(kafka.private_reports(&symbol).len(), 1);
    }

    kafka.fail_next_private_events(0);
    let pod = spawn_kafka_pod(data_dir.clone(), checkpoint_objects, kafka.clone(), 1)
        .await
        .expect("reopen pod");
    wait_private_count(&kafka, &symbol, 2).await;
    wait_until(|| wal_empty(&data_dir)).await;
    let reports = kafka.private_reports(&symbol);
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[1].command_seq, 2);
    assert_eq!(reports[1].participant, "alice");
    assert_eq!(
        reports[1].event_id,
        format!("evt-{}-2-0", hex_symbol(&symbol))
    );
    assert!(
        data_dir
            .join(super::symbol_storage_name(&symbol))
            .join("private-spool")
            .is_dir(),
        "recovered private spool is recreated from WAL"
    );
    let _ = pod;
}

#[tokio::test]
async fn public_book_snapshot_tracks_command_seq_and_public_offset() {
    let base = tempfile::tempdir().expect("tempdir");
    let data_dir = base.path().join("data");
    let checkpoint_objects = mock_checkpoint_object_store();
    let kafka = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let symbol = Symbol::from(BTC);
    let pod = spawn_kafka_pod(data_dir, checkpoint_objects, kafka.clone(), u64::MAX / 2)
        .await
        .expect("open pod");

    let empty = pod.book_snapshot(&symbol).await.expect("empty snapshot");
    assert_eq!(empty.book.latest_command_seq, 0);
    assert_eq!(empty.last_offset, 0);
    assert!(empty.book.bids.is_empty());
    assert!(empty.book.asks.is_empty());

    accepted(
        pod.submit(order(
            "req-1",
            "alice",
            Side::Sell,
            100,
            5,
            TimeInForce::Gtc,
        ))
        .await
        .unwrap(),
    );
    wait_public_count(&kafka, &symbol, 2).await;
    let snapshot = pod.book_snapshot(&symbol).await.expect("snapshot");
    assert_eq!(snapshot.book.latest_command_seq, 1);
    assert_eq!(snapshot.last_offset, 2);
    assert!(snapshot.book.bids.is_empty());
    assert_eq!(snapshot.book.asks.len(), 1);
    assert_eq!(snapshot.book.asks[0].price_ticks, 100);
    assert_eq!(snapshot.book.asks[0].quantity_lots, 5);

    accepted(
        pod.submit(order("req-2", "bob", Side::Buy, 100, 3, TimeInForce::Gtc))
            .await
            .unwrap(),
    );
    wait_public_count(&kafka, &symbol, 5).await;
    let snapshot = pod.book_snapshot(&symbol).await.expect("snapshot");
    assert_eq!(snapshot.book.latest_command_seq, 2);
    assert_eq!(snapshot.last_offset, 5);
    assert!(snapshot.book.bids.is_empty());
    assert_eq!(snapshot.book.asks.len(), 1);
    assert_eq!(snapshot.book.asks[0].quantity_lots, 2);

    assert_eq!(
        pod.book_snapshot(&Symbol::from("ETH-USD"))
            .await
            .unwrap_err(),
        BookSnapshotError::UnknownSymbol
    );
}
