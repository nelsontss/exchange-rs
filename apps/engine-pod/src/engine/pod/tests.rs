use std::sync::Arc;

use async_trait::async_trait;
use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};

use super::Pod;
use crate::checkpoint::CheckpointStore;
use crate::engine::symbol_engine::SymbolEngine;
use crate::engine::{
    CancelAck, CancelRejectCode, CancelRequest, Order, OrderSnapshot, RejectCode, SubmitAck,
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
    async fn load(&self) -> Result<Option<Vec<u8>>, WalError> {
        Ok(None)
    }

    async fn store(&self, _bytes: Vec<u8>) -> Result<(), WalError> {
        Ok(())
    }
}

async fn test_pod(symbols: Vec<Symbol>, mailbox_capacity: usize) -> Pod {
    Pod::with_engines(
        symbols,
        mailbox_capacity,
        u64::MAX,
        |symbol| SymbolEngine::new(symbol.clone()),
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
