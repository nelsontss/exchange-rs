use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use engine_pod::{Pod, PodConfig, SymbolService};
use exchange_domain::Symbol;
use exchange_proto::exchange::v1::{
    self, CancelOrderRequest, CancelOrderResponse, OrderInfo, SubmitOrderRequest,
    SubmitOrderResponse, cancel_order_response, cancel_rejection, submit_order_response,
    submit_rejection, symbol_service_client::SymbolServiceClient,
    symbol_service_server::SymbolServiceServer,
};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tonic::transport::{Channel, Server, server::TcpIncoming};

const BTC: &str = "BTC-USD";

async fn start_server(data_dir: &Path) -> (SocketAddr, JoinHandle<()>) {
    start_server_with_config(data_dir, PodConfig::default()).await
}

async fn start_server_with_config(
    data_dir: &Path,
    config: PodConfig,
) -> (SocketAddr, JoinHandle<()>) {
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("valid address"))
        .expect("bind test listener");
    let addr = incoming.local_addr().expect("local address");
    let pod = Pod::open_with_config(data_dir, vec![Symbol::from(BTC)], config)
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

fn rejected_code(response: SubmitOrderResponse) -> v1::submit_rejection::Code {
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

fn cancel_rejected_code(response: CancelOrderResponse) -> v1::cancel_rejection::Code {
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
async fn grpc_restart_restores_orders_fills_book_and_order_ids() {
    let dir = tempfile::tempdir().expect("tempdir");

    // Run 1: partially fill a resting maker, then leave another resting order.
    let (addr, server) = start_server(dir.path()).await;
    let mut client = connect(addr).await;

    let maker = accepted(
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
    assert_eq!(maker.order_id, "1");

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

    let resting = accepted(
        client
            .submit_order(submit_request(
                "req-resting",
                "alice",
                v1::Side::Sell,
                101,
                4,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("resting rpc")
            .into_inner(),
    );
    assert_eq!(resting.order_id, "3");

    server.abort();
    let _ = server.await;

    // Run 2: same data dir, fresh server and pod.
    let (addr, server) = start_server(dir.path()).await;
    let mut client = connect(addr).await;

    // The fully filled taker is still terminal after replay.
    assert_eq!(
        cancel_rejected_code(
            client
                .cancel_order(cancel_request("bob", "2"))
                .await
                .expect("cancel rpc")
                .into_inner()
        ),
        cancel_rejection::Code::OrderNotActive
    );

    // The maker has 2 lots left after replay: a FOK buy for 2 fills it.
    let fok = accepted(
        client
            .submit_order(submit_request(
                "req-fok",
                "carol",
                v1::Side::Buy,
                100,
                2,
                v1::TimeInForce::Fok,
            ))
            .await
            .expect("fok rpc")
            .into_inner(),
    );
    assert_eq!(fok.order_id, "4");

    // Maker is now fully filled.
    assert_eq!(
        cancel_rejected_code(
            client
                .cancel_order(cancel_request("alice", "1"))
                .await
                .expect("cancel rpc")
                .into_inner()
        ),
        cancel_rejection::Code::OrderNotActive
    );

    // The other resting order survived and can still be cancelled.
    let cancel = client
        .cancel_order(cancel_request("alice", "3"))
        .await
        .expect("cancel rpc")
        .into_inner();
    let Some(cancel_order_response::Outcome::Cancelled(cancelled)) = cancel.outcome else {
        panic!("expected resting order cancellation");
    };
    assert_eq!(cancelled.order_id, "3");

    // Order id allocation continued after the restart.
    let next = accepted(
        client
            .submit_order(submit_request(
                "req-next",
                "alice",
                v1::Side::Sell,
                102,
                1,
                v1::TimeInForce::Gtc,
            ))
            .await
            .expect("next rpc")
            .into_inner(),
    );
    assert_eq!(next.order_id, "5");

    // Empty book at price 100/101 now: FOK for 1 at 101 is insufficient.
    let insufficient = client
        .submit_order(submit_request(
            "req-fok-empty",
            "dave",
            v1::Side::Buy,
            101,
            1,
            v1::TimeInForce::Fok,
        ))
        .await
        .expect("fok rpc")
        .into_inner();
    assert_eq!(
        rejected_code(insufficient),
        submit_rejection::Code::InsufficientLiquidity
    );

    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn grpc_restart_from_trimmed_checkpoint_restores_state() {
    let data_dir = tempfile::tempdir().expect("data dir");
    let checkpoint_dir = tempfile::tempdir().expect("checkpoint dir");
    let config = PodConfig::new()
        .with_checkpoint_interval(2)
        .with_checkpoint_store_url(format!("file://{}", checkpoint_dir.path().display()));

    let (addr, server) = start_server_with_config(data_dir.path(), config.clone()).await;
    let mut client = connect(addr).await;
    let maker = accepted(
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
    assert_eq!(maker.order_id, "1");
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

    let checkpoint_file = checkpoint_dir.path().join(BTC).join("checkpoint");
    let wal_dir = data_dir.path().join(BTC).join("wal");
    timeout(Duration::from_secs(5), async {
        loop {
            let wal_empty = std::fs::read_dir(&wal_dir)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(false);
            if wal_empty && checkpoint_file.exists() {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("checkpoint durable and WAL trimmed");

    server.abort();
    let _ = server.await;

    let (addr, server) = start_server_with_config(data_dir.path(), config).await;
    let mut client = connect(addr).await;

    assert_eq!(
        cancel_rejected_code(
            client
                .cancel_order(cancel_request("bob", "2"))
                .await
                .expect("cancel rpc")
                .into_inner()
        ),
        cancel_rejection::Code::OrderNotActive
    );

    let fill_remainder = accepted(
        client
            .submit_order(submit_request(
                "req-fill",
                "carol",
                v1::Side::Buy,
                100,
                2,
                v1::TimeInForce::Fok,
            ))
            .await
            .expect("fok rpc")
            .into_inner(),
    );
    assert_eq!(fill_remainder.order_id, "3");

    assert_eq!(
        cancel_rejected_code(
            client
                .cancel_order(cancel_request("alice", "1"))
                .await
                .expect("cancel rpc")
                .into_inner()
        ),
        cancel_rejection::Code::OrderNotActive
    );

    server.abort();
    let _ = server.await;
}
