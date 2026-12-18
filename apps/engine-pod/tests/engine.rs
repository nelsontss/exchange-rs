use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use engine_pod::{Pod, SymbolService};
use exchange_domain::Symbol;
use exchange_proto::exchange::v1::{
    self, CancelOrderRequest, CancelOrderResponse, OrderInfo, SubmitOrderRequest,
    SubmitOrderResponse, cancel_order_response, cancel_rejection, submit_order_response,
    submit_rejection, symbol_service_client::SymbolServiceClient,
    symbol_service_server::SymbolServiceServer,
};
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Server, server::TcpIncoming};

const BTC: &str = "BTC-USD";

async fn start_server(data_dir: &Path) -> (SocketAddr, JoinHandle<()>) {
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("valid address"))
        .expect("bind test listener");
    let addr = incoming.local_addr().expect("local address");
    let pod = Pod::open(data_dir, vec![Symbol::from(BTC)])
        .await
        .expect("open pod");
    let service = SymbolServiceServer::new(SymbolService::new(Arc::new(pod)));

    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming)
            .await
            .expect("test server runs");
    });
    (addr, server)
}

async fn connect(addr: SocketAddr) -> SymbolServiceClient<Channel> {
    SymbolServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("client connects")
}

async fn start_test() -> (tempfile::TempDir, SymbolServiceClient<Channel>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (addr, server) = start_server(dir.path()).await;
    let client = connect(addr).await;
    drop(server);
    (dir, client)
}

fn submit_request(
    request_id: &str,
    participant: &str,
    side: v1::Side,
    price_ticks: i64,
    quantity_lots: u64,
    time_in_force: v1::TimeInForce,
) -> SubmitOrderRequest {
    SubmitOrderRequest {
        request_id: request_id.to_string(),
        participant: participant.to_string(),
        symbol: BTC.to_string(),
        side: side as i32,
        price_ticks,
        quantity_lots,
        time_in_force: time_in_force as i32,
    }
}

fn cancel_request(participant: &str, order_id: &str) -> CancelOrderRequest {
    cancel_request_for(BTC, participant, order_id)
}

fn cancel_request_for(symbol: &str, participant: &str, order_id: &str) -> CancelOrderRequest {
    CancelOrderRequest {
        request_id: format!("cancel-{order_id}"),
        participant: participant.to_string(),
        symbol: symbol.to_string(),
        order_id: order_id.to_string(),
    }
}

fn accepted(response: SubmitOrderResponse) -> OrderInfo {
    match response.outcome {
        Some(submit_order_response::Outcome::Accepted(order)) => order,
        Some(submit_order_response::Outcome::Rejected(reject)) => {
            panic!("expected acceptance, got reject code {}", reject.code)
        }
        None => panic!("submit response has no outcome"),
    }
}

fn submit_rejected_code(response: SubmitOrderResponse) -> submit_rejection::Code {
    match response.outcome {
        Some(submit_order_response::Outcome::Rejected(reject)) => {
            submit_rejection::Code::try_from(reject.code).expect("known reject code")
        }
        Some(submit_order_response::Outcome::Accepted(order)) => {
            panic!("expected reject, got accepted order {order:?}")
        }
        None => panic!("submit response has no outcome"),
    }
}

fn cancel_rejected_code(response: CancelOrderResponse) -> cancel_rejection::Code {
    match response.outcome {
        Some(cancel_order_response::Outcome::Rejected(reject)) => {
            cancel_rejection::Code::try_from(reject.code).expect("known reject code")
        }
        Some(cancel_order_response::Outcome::Cancelled(order)) => {
            panic!("expected cancel reject, got cancelled order {order:?}")
        }
        None => panic!("cancel response has no outcome"),
    }
}

#[tokio::test]
async fn submit_resting_order_returns_order_info() {
    let (_dir, mut client) = start_test().await;

    let submitted = accepted(
        client
            .submit_order(submit_request(
                "req-1",
                "alice",
                v1::Side::Sell,
                100,
                5,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("submit rpc succeeds")
            .into_inner(),
    );
    assert_eq!(
        submitted,
        OrderInfo {
            order_id: "1".to_string(),
            symbol: BTC.to_string(),
            side: v1::Side::Sell as i32,
            price_ticks: 100,
            quantity_lots: 5,
            time_in_force: v1::TimeInForce::Gtc as i32,
        }
    );
}

#[tokio::test]
async fn submit_crossing_order_returns_order_info_only() {
    let (_dir, mut client) = start_test().await;

    accepted(
        client
            .submit_order(submit_request(
                "req-maker",
                "alice",
                v1::Side::Sell,
                100,
                5,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("maker rpc")
            .into_inner(),
    );

    let taker = accepted(
        client
            .submit_order(submit_request(
                "req-taker",
                "bob",
                v1::Side::Buy,
                100,
                3,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("taker rpc")
            .into_inner(),
    );
    assert_eq!(taker.order_id, "2");
    assert_eq!(taker.symbol, BTC);
    assert_eq!(taker.side, v1::Side::Buy as i32);
    assert_eq!(taker.price_ticks, 100);
    assert_eq!(taker.quantity_lots, 3);
}

#[tokio::test]
async fn submit_ioc_order_returns_order_info_only() {
    let (_dir, mut client) = start_test().await;

    accepted(
        client
            .submit_order(submit_request(
                "req-maker",
                "alice",
                v1::Side::Sell,
                100,
                2,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("maker rpc")
            .into_inner(),
    );

    let ioc = accepted(
        client
            .submit_order(submit_request(
                "req-ioc",
                "bob",
                v1::Side::Buy,
                100,
                5,
                v1::TimeInForce::Ioc,
            ))
            .await
            .expect("ioc rpc")
            .into_inner(),
    );
    assert_eq!(ioc.order_id, "2");
    assert_eq!(ioc.quantity_lots, 5);
    assert_eq!(ioc.time_in_force, v1::TimeInForce::Ioc as i32);
}

#[tokio::test]
async fn submit_rejects_post_only_crossing_and_fok_insufficient() {
    let (_dir, mut client) = start_test().await;

    accepted(
        client
            .submit_order(submit_request(
                "req-maker",
                "alice",
                v1::Side::Sell,
                100,
                2,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("maker rpc")
            .into_inner(),
    );

    let post_only = client
        .submit_order(submit_request(
            "req-post-only",
            "bob",
            v1::Side::Buy,
            100,
            1,
            v1::TimeInForce::PostOnly,
        ))
        .await
        .expect("post-only rpc")
        .into_inner();
    assert_eq!(
        submit_rejected_code(post_only),
        submit_rejection::Code::WouldCross
    );

    let fok = client
        .submit_order(submit_request(
            "req-fok",
            "bob",
            v1::Side::Buy,
            100,
            5,
            v1::TimeInForce::Fok,
        ))
        .await
        .expect("fok rpc")
        .into_inner();
    assert_eq!(
        submit_rejected_code(fok),
        submit_rejection::Code::InsufficientLiquidity
    );

    // Rejects consumed no order ids; accepted next id is 2.
    let next = accepted(
        client
            .submit_order(submit_request(
                "req-next",
                "carol",
                v1::Side::Buy,
                100,
                2,
                v1::TimeInForce::Fok,
            ))
            .await
            .expect("next rpc")
            .into_inner(),
    );
    assert_eq!(next.order_id, "2");
}

#[tokio::test]
async fn submit_rejects_zero_quantity() {
    let (_dir, mut client) = start_test().await;

    let response = client
        .submit_order(submit_request(
            "req-zero",
            "alice",
            v1::Side::Buy,
            100,
            0,
            v1::TimeInForce::Gtc,
        ))
        .await
        .expect("rpc succeeds")
        .into_inner();
    assert_eq!(
        submit_rejected_code(response),
        submit_rejection::Code::QuantityNotPositive
    );
}

#[tokio::test]
async fn submit_rejects_quantity_overflow() {
    let (_dir, mut client) = start_test().await;

    accepted(
        client
            .submit_order(submit_request(
                "req-max",
                "alice",
                v1::Side::Sell,
                100,
                u64::MAX,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("first rpc")
            .into_inner(),
    );

    let response = client
        .submit_order(submit_request(
            "req-overflow",
            "bob",
            v1::Side::Sell,
            100,
            1,
            v1::TimeInForce::Gtc,
        ))
        .await
        .expect("rpc succeeds")
        .into_inner();
    assert_eq!(
        submit_rejected_code(response),
        submit_rejection::Code::QuantityOverflow
    );
}

#[tokio::test]
async fn submit_rejects_unknown_symbol() {
    let (_dir, mut client) = start_test().await;

    let response = client
        .submit_order(SubmitOrderRequest {
            symbol: "ETH-USD".to_string(),
            ..submit_request(
                "req-eth",
                "alice",
                v1::Side::Buy,
                100,
                1,
                v1::TimeInForce::Gtc,
            )
        })
        .await
        .expect("rpc succeeds")
        .into_inner();
    assert_eq!(
        submit_rejected_code(response),
        submit_rejection::Code::UnknownSymbol
    );
}

#[tokio::test]
async fn submit_rejects_invalid_wire_values() {
    let (_dir, mut client) = start_test().await;

    let bad_side = client
        .submit_order(SubmitOrderRequest {
            side: 99,
            ..submit_request(
                "req-1",
                "alice",
                v1::Side::Buy,
                100,
                1,
                v1::TimeInForce::Gtc,
            )
        })
        .await
        .expect_err("unknown side is invalid");
    assert_eq!(bad_side.code(), tonic::Code::InvalidArgument);

    let missing_side = client
        .submit_order(SubmitOrderRequest {
            side: v1::Side::Unspecified as i32,
            ..submit_request(
                "req-2",
                "alice",
                v1::Side::Buy,
                100,
                1,
                v1::TimeInForce::Gtc,
            )
        })
        .await
        .expect_err("unspecified side is invalid");
    assert_eq!(missing_side.code(), tonic::Code::InvalidArgument);

    let missing_tif = client
        .submit_order(SubmitOrderRequest {
            time_in_force: v1::TimeInForce::Unspecified as i32,
            ..submit_request(
                "req-3",
                "alice",
                v1::Side::Buy,
                100,
                1,
                v1::TimeInForce::Gtc,
            )
        })
        .await
        .expect_err("unspecified time in force is invalid");
    assert_eq!(missing_tif.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn cancel_live_order_returns_order_info_and_repeat_is_not_active() {
    let (_dir, mut client) = start_test().await;

    let submitted = accepted(
        client
            .submit_order(submit_request(
                "req-1",
                "alice",
                v1::Side::Sell,
                100,
                5,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("submit rpc")
            .into_inner(),
    );

    let cancelled = client
        .cancel_order(cancel_request("alice", &submitted.order_id))
        .await
        .expect("cancel rpc")
        .into_inner();
    let Some(cancel_order_response::Outcome::Cancelled(cancelled_order)) = cancelled.outcome else {
        panic!("expected cancellation");
    };
    assert_eq!(cancelled_order, submitted);

    let again = client
        .cancel_order(cancel_request("alice", &submitted.order_id))
        .await
        .expect("repeat cancel rpc")
        .into_inner();
    assert_eq!(
        cancel_rejected_code(again),
        cancel_rejection::Code::OrderNotActive
    );
}

#[tokio::test]
async fn cancel_removes_liquidity_from_book() {
    let (_dir, mut client) = start_test().await;

    let submitted = accepted(
        client
            .submit_order(submit_request(
                "req-1",
                "alice",
                v1::Side::Sell,
                100,
                5,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("submit rpc")
            .into_inner(),
    );
    client
        .cancel_order(cancel_request("alice", &submitted.order_id))
        .await
        .expect("cancel rpc");

    let fok = client
        .submit_order(submit_request(
            "req-fok",
            "bob",
            v1::Side::Buy,
            100,
            5,
            v1::TimeInForce::Fok,
        ))
        .await
        .expect("fok rpc")
        .into_inner();
    assert_eq!(
        submit_rejected_code(fok),
        submit_rejection::Code::InsufficientLiquidity
    );
}

#[tokio::test]
async fn cancel_filled_order_is_not_active() {
    let (_dir, mut client) = start_test().await;

    let maker = accepted(
        client
            .submit_order(submit_request(
                "req-maker",
                "alice",
                v1::Side::Sell,
                100,
                2,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("maker rpc")
            .into_inner(),
    );
    let taker = accepted(
        client
            .submit_order(submit_request(
                "req-taker",
                "bob",
                v1::Side::Buy,
                100,
                2,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("taker rpc")
            .into_inner(),
    );

    let maker_cancel = client
        .cancel_order(cancel_request("alice", &maker.order_id))
        .await
        .expect("maker cancel rpc")
        .into_inner();
    assert_eq!(
        cancel_rejected_code(maker_cancel),
        cancel_rejection::Code::OrderNotActive
    );

    let taker_cancel = client
        .cancel_order(cancel_request("bob", &taker.order_id))
        .await
        .expect("taker cancel rpc")
        .into_inner();
    assert_eq!(
        cancel_rejected_code(taker_cancel),
        cancel_rejection::Code::OrderNotActive
    );
}

#[tokio::test]
async fn cancel_ioc_remainder_is_not_active() {
    let (_dir, mut client) = start_test().await;

    let ioc = accepted(
        client
            .submit_order(submit_request(
                "req-ioc",
                "alice",
                v1::Side::Buy,
                100,
                1,
                v1::TimeInForce::Ioc,
            ))
            .await
            .expect("submit rpc")
            .into_inner(),
    );
    let cancel = client
        .cancel_order(cancel_request("alice", &ioc.order_id))
        .await
        .expect("cancel rpc")
        .into_inner();
    assert_eq!(
        cancel_rejected_code(cancel),
        cancel_rejection::Code::OrderNotActive
    );
}

#[tokio::test]
async fn cancel_unknown_order_is_not_found() {
    let (_dir, mut client) = start_test().await;

    let missing = client
        .cancel_order(cancel_request("alice", "99"))
        .await
        .expect("cancel rpc")
        .into_inner();
    assert_eq!(
        cancel_rejected_code(missing),
        cancel_rejection::Code::OrderNotFound
    );
}

#[tokio::test]
async fn cancel_wrong_participant_is_not_found_and_owner_can_cancel() {
    let (_dir, mut client) = start_test().await;

    let submitted = accepted(
        client
            .submit_order(submit_request(
                "req-1",
                "alice",
                v1::Side::Sell,
                100,
                5,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("submit rpc")
            .into_inner(),
    );

    let unowned = client
        .cancel_order(cancel_request("bob", &submitted.order_id))
        .await
        .expect("cancel rpc")
        .into_inner();
    assert_eq!(
        cancel_rejected_code(unowned),
        cancel_rejection::Code::OrderNotFound
    );

    let owned = client
        .cancel_order(cancel_request("alice", &submitted.order_id))
        .await
        .expect("cancel rpc")
        .into_inner();
    let Some(cancel_order_response::Outcome::Cancelled(cancelled)) = owned.outcome else {
        panic!("expected owner cancellation");
    };
    assert_eq!(cancelled.order_id, submitted.order_id);
}

#[tokio::test]
async fn cancel_unknown_symbol_is_rejected() {
    let (_dir, mut client) = start_test().await;

    let response = client
        .cancel_order(cancel_request_for("ETH-USD", "alice", "1"))
        .await
        .expect("cancel rpc")
        .into_inner();
    assert_eq!(
        cancel_rejected_code(response),
        cancel_rejection::Code::UnknownSymbol
    );
}

#[tokio::test]
async fn cancel_invalid_order_id_is_invalid_argument() {
    let (_dir, mut client) = start_test().await;

    let error = client
        .cancel_order(cancel_request("alice", "not-a-number"))
        .await
        .expect_err("non-numeric order id is invalid");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}
