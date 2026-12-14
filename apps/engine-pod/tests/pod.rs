use engine_pod::{
    CancelAck, CancelRejectCode, CancelRequest, Order, OrderSnapshot, Pod, RejectCode, SubmitAck,
};
use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};

const BTC: &str = "BTC-USD";

fn pod() -> Pod {
    Pod::new(vec![Symbol::from(BTC)])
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

#[test]
fn resting_order_returns_order_info() {
    let mut pod = pod();

    let snapshot = accepted(pod.submit(order(
        "req-1",
        "alice",
        Side::Sell,
        100,
        5,
        TimeInForce::Gtc,
    )));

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

#[test]
fn accepted_crossing_order_returns_only_order_info() {
    let mut pod = pod();

    accepted(pod.submit(order(
        "req-maker",
        "alice",
        Side::Sell,
        100,
        5,
        TimeInForce::Gtc,
    )));

    let snapshot = accepted(pod.submit(order(
        "req-taker",
        "bob",
        Side::Buy,
        100,
        3,
        TimeInForce::Gtc,
    )));

    assert_eq!(snapshot.order_id, OrderId::new(2));
    assert_eq!(snapshot.side, Side::Buy);
    assert_eq!(snapshot.price, 100);
    assert_eq!(snapshot.quantity, 3);
}

#[test]
fn accepted_ioc_returns_only_order_info() {
    let mut pod = pod();

    accepted(pod.submit(order(
        "req-maker",
        "alice",
        Side::Sell,
        100,
        2,
        TimeInForce::Gtc,
    )));

    let snapshot = accepted(pod.submit(order(
        "req-taker",
        "bob",
        Side::Buy,
        100,
        5,
        TimeInForce::Ioc,
    )));

    assert_eq!(snapshot.order_id, OrderId::new(2));
    assert_eq!(snapshot.quantity, 5);
}

#[test]
fn engine_rejects_change_nothing() {
    let mut pod = pod();

    accepted(pod.submit(order(
        "req-maker",
        "alice",
        Side::Sell,
        100,
        2,
        TimeInForce::Gtc,
    )));

    assert_eq!(
        rejected(pod.submit(order(
            "req-post-only",
            "bob",
            Side::Buy,
            100,
            1,
            TimeInForce::PostOnly,
        ))),
        RejectCode::WouldCross
    );

    assert_eq!(
        rejected(pod.submit(order("req-fok", "bob", Side::Buy, 100, 5, TimeInForce::Fok,))),
        RejectCode::InsufficientLiquidity
    );

    assert_eq!(
        rejected(pod.submit(order(
            "req-zero",
            "bob",
            Side::Buy,
            100,
            0,
            TimeInForce::Gtc,
        ))),
        RejectCode::QuantityNotPositive
    );

    // Rejects consumed no order ids.
    let snapshot = accepted(pod.submit(order(
        "req-next",
        "carol",
        Side::Buy,
        100,
        2,
        TimeInForce::Gtc,
    )));
    assert_eq!(snapshot.order_id, OrderId::new(2));
}

#[test]
fn unknown_symbol_is_rejected() {
    let mut pod = pod();

    let mut eth = order("req-1", "alice", Side::Buy, 100, 1, TimeInForce::Gtc);
    eth.symbol = Symbol::from("ETH-USD");

    assert_eq!(rejected(pod.submit(eth)), RejectCode::UnknownSymbol);
}

#[test]
fn quantity_overflow_is_rejected() {
    let mut pod = pod();

    accepted(pod.submit(order(
        "req-1",
        "alice",
        Side::Sell,
        100,
        u64::MAX,
        TimeInForce::Gtc,
    )));

    assert_eq!(
        rejected(pod.submit(order("req-2", "bob", Side::Sell, 100, 1, TimeInForce::Gtc,))),
        RejectCode::QuantityOverflow
    );
}

#[test]
fn symbols_have_independent_engines() {
    let mut pod = Pod::new(vec![Symbol::from(BTC), Symbol::from("ETH-USD")]);

    let btc = accepted(pod.submit(order(
        "req-btc",
        "alice",
        Side::Buy,
        100,
        1,
        TimeInForce::Gtc,
    )));
    let mut eth_order = order("req-eth", "alice", Side::Buy, 50, 1, TimeInForce::Gtc);
    eth_order.symbol = Symbol::from("ETH-USD");
    let eth = accepted(pod.submit(eth_order));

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

#[test]
fn live_order_can_be_cancelled_by_its_owner() {
    let mut pod = pod();

    let placed = accepted(pod.submit(order(
        "req-1",
        "alice",
        Side::Sell,
        100,
        5,
        TimeInForce::Gtc,
    )));
    assert_eq!(placed.order_id, OrderId::new(1));

    let snapshot = cancelled(pod.cancel(cancel_request("alice", 1)));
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
        cancel_rejected(pod.cancel(cancel_request("alice", 1))),
        CancelRejectCode::OrderNotActive
    );
}

#[test]
fn cancel_removes_liquidity_from_the_book() {
    let mut pod = pod();

    accepted(pod.submit(order(
        "req-1",
        "alice",
        Side::Sell,
        100,
        5,
        TimeInForce::Gtc,
    )));
    cancelled(pod.cancel(cancel_request("alice", 1)));

    // With the maker gone, a fill-or-kill buy cannot fill.
    assert_eq!(
        rejected(pod.submit(order("req-fok", "bob", Side::Buy, 100, 5, TimeInForce::Fok,))),
        RejectCode::InsufficientLiquidity
    );
}

#[test]
fn cancelling_a_filled_order_is_not_active() {
    let mut pod = pod();

    accepted(pod.submit(order(
        "req-maker",
        "alice",
        Side::Sell,
        100,
        2,
        TimeInForce::Gtc,
    )));
    accepted(pod.submit(order(
        "req-taker",
        "bob",
        Side::Buy,
        100,
        2,
        TimeInForce::Gtc,
    )));

    assert_eq!(
        cancel_rejected(pod.cancel(cancel_request("alice", 1))),
        CancelRejectCode::OrderNotActive
    );
}

#[test]
fn unknown_order_cancel_is_not_found() {
    let mut pod = pod();

    assert_eq!(
        cancel_rejected(pod.cancel(cancel_request("alice", 99))),
        CancelRejectCode::OrderNotFound
    );
}

#[test]
fn another_participant_cannot_cancel_the_order() {
    let mut pod = pod();

    accepted(pod.submit(order(
        "req-1",
        "alice",
        Side::Sell,
        100,
        5,
        TimeInForce::Gtc,
    )));

    assert_eq!(
        cancel_rejected(pod.cancel(cancel_request("bob", 1))),
        CancelRejectCode::OrderNotFound
    );

    // A failed ownership check does not make the order inactive.
    let snapshot = cancelled(pod.cancel(cancel_request("alice", 1)));
    assert_eq!(snapshot.order_id, OrderId::new(1));
}

#[test]
fn cancel_for_unknown_symbol_is_rejected() {
    let mut pod = pod();

    let mut cancel = cancel_request("alice", 1);
    cancel.symbol = Symbol::from("ETH-USD");

    assert_eq!(
        cancel_rejected(pod.cancel(cancel)),
        CancelRejectCode::UnknownSymbol
    );
}
