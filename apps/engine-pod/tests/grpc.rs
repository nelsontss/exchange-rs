use std::net::SocketAddr;

use engine_pod::{Pod, SymbolService};
use exchange_domain::Symbol;
use exchange_proto::exchange::v1::{
    self, CancelOrderRequest, CancelOrderResponse, OrderInfo, SubmitOrderRequest,
    SubmitOrderResponse, cancel_order_response, cancel_rejection, submit_order_response,
    submit_rejection, symbol_service_client::SymbolServiceClient,
    symbol_service_server::SymbolServiceServer,
};
use tonic::transport::{Channel, Server, server::TcpIncoming};

const BTC: &str = "BTC-USD";

async fn start_pod() -> SymbolServiceClient<Channel> {
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("valid address"))
        .expect("bind test listener");
    let addr: SocketAddr = incoming.local_addr().expect("local address");
    let pod = Pod::new(vec![Symbol::from(BTC)]);
    let service = SymbolServiceServer::new(SymbolService::new(pod));

    tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming)
            .await
            .expect("test server runs");
    });

    SymbolServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("client connects")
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
    CancelOrderRequest {
        request_id: format!("cancel-{order_id}"),
        participant: participant.to_string(),
        symbol: BTC.to_string(),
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
async fn submit_and_cancel_round_trip() {
    let mut client = start_pod().await;

    let submit = client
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
        .into_inner();
    let order = accepted(submit);
    assert_eq!(
        order,
        OrderInfo {
            order_id: "1".to_string(),
            symbol: BTC.to_string(),
            side: v1::Side::Sell as i32,
            price_ticks: 100,
            quantity_lots: 5,
            time_in_force: v1::TimeInForce::Gtc as i32,
        }
    );

    let cancel = client
        .cancel_order(cancel_request("alice", &order.order_id))
        .await
        .expect("cancel rpc succeeds")
        .into_inner();
    let Some(cancel_order_response::Outcome::Cancelled(cancelled)) = cancel.outcome else {
        panic!("expected cancellation");
    };
    assert_eq!(cancelled, order);

    let again = client
        .cancel_order(cancel_request("alice", &order.order_id))
        .await
        .expect("repeat cancel rpc succeeds")
        .into_inner();
    assert_eq!(
        cancel_rejected_code(again),
        cancel_rejection::Code::OrderNotActive
    );
}

#[tokio::test]
async fn submit_rejections_map_to_proto_codes() {
    let mut client = start_pod().await;

    let unknown = client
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
        .expect("unknown symbol is a response, not a transport error")
        .into_inner();
    assert_eq!(
        submit_rejected_code(unknown),
        submit_rejection::Code::UnknownSymbol
    );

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
            .expect("maker accepted")
            .into_inner(),
    );

    let would_cross = client
        .submit_order(submit_request(
            "req-post-only",
            "bob",
            v1::Side::Buy,
            100,
            1,
            v1::TimeInForce::PostOnly,
        ))
        .await
        .expect("post-only crossing is a response")
        .into_inner();
    assert_eq!(
        submit_rejected_code(would_cross),
        submit_rejection::Code::WouldCross
    );
}

#[tokio::test]
async fn cancel_rejects_unknown_and_unowned_orders() {
    let mut client = start_pod().await;

    let order = accepted(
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

    let missing = client
        .cancel_order(cancel_request("alice", "99"))
        .await
        .expect("cancel rpc succeeds")
        .into_inner();
    assert_eq!(
        cancel_rejected_code(missing),
        cancel_rejection::Code::OrderNotFound
    );

    let unowned = client
        .cancel_order(cancel_request("bob", &order.order_id))
        .await
        .expect("cancel rpc succeeds")
        .into_inner();
    assert_eq!(
        cancel_rejected_code(unowned),
        cancel_rejection::Code::OrderNotFound
    );
}

#[tokio::test]
async fn malformed_wire_values_are_invalid_argument() {
    let mut client = start_pod().await;

    let bad_order_id = client
        .cancel_order(cancel_request("alice", "not-a-number"))
        .await
        .expect_err("non-numeric order id is invalid");
    assert_eq!(bad_order_id.code(), tonic::Code::InvalidArgument);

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

    let missing_tif = client
        .submit_order(SubmitOrderRequest {
            time_in_force: v1::TimeInForce::Unspecified as i32,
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
        .expect_err("unspecified time in force is invalid");
    assert_eq!(missing_tif.code(), tonic::Code::InvalidArgument);
}
