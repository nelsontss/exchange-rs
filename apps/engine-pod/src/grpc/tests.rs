use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use exchange_domain::Symbol;
use exchange_proto::exchange::v1::{
    self, CancelOrderRequest, CancelOrderResponse, OrderInfo, SubmitOrderRequest,
    SubmitOrderResponse, cancel_order_response, cancel_rejection, submit_order_response,
    submit_rejection, symbol_service_client::SymbolServiceClient,
    symbol_service_server::SymbolServiceServer,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tonic::transport::{Channel, Server, server::TcpIncoming};

use super::SymbolService;
use crate::checkpoint::{CheckpointError, CheckpointStore};
use crate::engine::MatchingSymbolEngine;
use crate::engine::symbol_engine::SymbolCheckpoint;
use crate::engine::symbol_engine::SymbolEngine;
use crate::engine::{BookSnapshot, CancelAck, CancelRequest, Order, Pod, SubmitAck};
use crate::wal::{LogStore, WalError, WalRecord};

const BTC: &str = "BTC-USD";
const SLOW: &str = "SLOW-USD";

/// No-op test log store; these tests exercise actor isolation, not WAL storage.
struct TestLog;

impl LogStore for TestLog {
    fn append(&mut self, _records: &[WalRecord]) -> Result<(), WalError> {
        Ok(())
    }

    fn sync(&mut self) -> Result<(), WalError> {
        Ok(())
    }
}

const FAST: &str = "FAST-USD";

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

/// Real symbol engine with an optional gate that blocks the actor thread on
/// its first command until the test releases it.
struct GatedEngine {
    inner: MatchingSymbolEngine,
    entered: Option<oneshot::Sender<()>>,
    release: Option<oneshot::Receiver<()>>,
}

impl GatedEngine {
    fn new(
        inner: MatchingSymbolEngine,
        entered: Option<oneshot::Sender<()>>,
        release: Option<oneshot::Receiver<()>>,
    ) -> Self {
        Self {
            inner,
            entered,
            release,
        }
    }

    fn wait_if_gated(&mut self) {
        if let Some(entered) = self.entered.take() {
            let _ = entered.send(());
        }
        if let Some(release) = self.release.take() {
            let _ = release.blocking_recv();
        }
    }
}

impl SymbolEngine for GatedEngine {
    fn submit(&mut self, order: &Order, command_seq: u64) -> SubmitAck {
        self.wait_if_gated();
        self.inner.submit(order, command_seq)
    }

    fn cancel(&mut self, cancel: &CancelRequest, command_seq: u64) -> CancelAck {
        self.wait_if_gated();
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
        Ok(Self::new(
            MatchingSymbolEngine::restore_checkpoint(checkpoint, latest_command_seq)?,
            None,
            None,
        ))
    }
}

struct GatedPod {
    pod: Pod,
    entered: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

async fn gated_pod(mailbox_capacity: usize) -> GatedPod {
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let mut entered = Some(entered_tx);
    let mut release = Some(release_rx);

    let pod = Pod::with_engines(
        vec![Symbol::from(SLOW), Symbol::from(FAST)],
        mailbox_capacity,
        u64::MAX,
        |symbol| {
            let inner = MatchingSymbolEngine::new(symbol.clone());
            if symbol.as_str() == SLOW {
                GatedEngine::new(inner, entered.take(), release.take())
            } else {
                GatedEngine::new(inner, None, None)
            }
        },
        |_, _| Box::new(TestLog) as Box<dyn LogStore>,
        |_| Arc::new(TestCheckpointStore) as Arc<dyn CheckpointStore>,
    )
    .await;

    GatedPod {
        pod,
        entered: entered_rx,
        release: release_tx,
    }
}

async fn spawn_server(pod: Pod) -> (SocketAddr, JoinHandle<()>) {
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("valid address"))
        .expect("bind test listener");
    let addr = incoming.local_addr().expect("local address");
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

async fn client(addr: SocketAddr) -> SymbolServiceClient<Channel> {
    SymbolServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("client connects")
}

fn submit_request(request_id: &str, symbol: &str) -> SubmitOrderRequest {
    SubmitOrderRequest {
        request_id: request_id.to_string(),
        participant: "alice".to_string(),
        symbol: symbol.to_string(),
        side: v1::Side::Sell as i32,
        price_ticks: 100,
        quantity_lots: 1,
        time_in_force: v1::TimeInForce::Gtc as i32,
    }
}

fn accepted(response: SubmitOrderResponse) -> v1::OrderInfo {
    match response.outcome {
        Some(submit_order_response::Outcome::Accepted(order)) => order,
        Some(submit_order_response::Outcome::Rejected(reject)) => {
            panic!("expected acceptance, got reject code {}", reject.code)
        }
        None => panic!("submit response has no outcome"),
    }
}

async fn mock_pod(symbols: Vec<Symbol>) -> Pod {
    Pod::with_engines(
        symbols,
        crate::engine::DEFAULT_MAILBOX_CAPACITY,
        u64::MAX,
        |symbol| MatchingSymbolEngine::new(symbol.clone()),
        |_, _| Box::new(TestLog) as Box<dyn LogStore>,
        |_| Arc::new(TestCheckpointStore) as Arc<dyn CheckpointStore>,
    )
    .await
}

async fn start_mock_pod() -> (SymbolServiceClient<Channel>, JoinHandle<()>) {
    let (addr, server) = spawn_server(mock_pod(vec![Symbol::from(BTC)]).await).await;
    (client(addr).await, server)
}

fn full_submit_request(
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
async fn slow_symbol_does_not_delay_another_symbol() {
    let GatedPod {
        pod,
        entered,
        release,
    } = gated_pod(8).await;
    let (addr, server) = spawn_server(pod).await;
    let mut slow_client = client(addr).await;
    let mut fast_client = client(addr).await;

    let slow_task = tokio::spawn(async move {
        slow_client
            .submit_order(submit_request("req-slow", SLOW))
            .await
    });
    timeout(Duration::from_secs(2), entered)
        .await
        .expect("slow actor enters command")
        .expect("entered signal");

    let fast_response = timeout(
        Duration::from_secs(2),
        fast_client.submit_order(submit_request("req-fast", FAST)),
    )
    .await
    .expect("fast symbol is not blocked by slow symbol")
    .expect("fast rpc succeeds")
    .into_inner();
    assert_eq!(accepted(fast_response).symbol, FAST);
    assert!(!slow_task.is_finished());

    release.send(()).expect("release slow actor");
    let slow_response = timeout(Duration::from_secs(2), slow_task)
        .await
        .expect("slow task finishes")
        .expect("slow task joins")
        .expect("slow rpc succeeds")
        .into_inner();
    assert_eq!(accepted(slow_response).symbol, SLOW);
    server.abort();
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OutcomeKind {
    Accepted,
    Overloaded,
    Other,
}

fn outcome_kind(
    result: Result<tonic::Response<SubmitOrderResponse>, tonic::Status>,
) -> OutcomeKind {
    let Ok(response) = result else {
        return OutcomeKind::Other;
    };
    match response.into_inner().outcome {
        Some(submit_order_response::Outcome::Accepted(_)) => OutcomeKind::Accepted,
        Some(submit_order_response::Outcome::Rejected(reject)) => {
            if v1::submit_rejection::Code::try_from(reject.code).ok()
                == Some(v1::submit_rejection::Code::Overloaded)
            {
                OutcomeKind::Overloaded
            } else {
                OutcomeKind::Other
            }
        }
        None => OutcomeKind::Other,
    }
}

#[tokio::test]
async fn full_mailbox_rejects_overloaded_without_blocking_other_symbols() {
    let GatedPod {
        pod,
        entered,
        release,
    } = gated_pod(1).await;
    let (addr, server) = spawn_server(pod).await;
    let mut initial_client = client(addr).await;
    let mut fast_client = client(addr).await;

    let initial_task = tokio::spawn(async move {
        initial_client
            .submit_order(submit_request("req-initial", SLOW))
            .await
    });
    timeout(Duration::from_secs(2), entered)
        .await
        .expect("slow actor enters command")
        .expect("entered signal");

    // The actor is blocked and the mailbox has capacity one. One extra command
    // can queue; the rest must immediately receive Overloaded.
    let (outcomes_tx, mut outcomes_rx) = mpsc::unbounded_channel();
    let mut extra_tasks = Vec::new();
    for i in 0..8 {
        let mut extra_client = client(addr).await;
        let outcomes_tx = outcomes_tx.clone();
        extra_tasks.push(tokio::spawn(async move {
            let kind = outcome_kind(
                extra_client
                    .submit_order(submit_request(&format!("req-extra-{i}"), SLOW))
                    .await,
            );
            let _ = outcomes_tx.send(kind);
        }));
    }

    for _ in 0..7 {
        let kind = timeout(Duration::from_secs(2), outcomes_rx.recv())
            .await
            .expect("overloaded response is immediate")
            .expect("outcome channel is open");
        assert_eq!(kind, OutcomeKind::Overloaded);
    }

    // Other symbols still work while the slow symbol is blocked and overloaded.
    let fast_response = timeout(
        Duration::from_secs(2),
        fast_client.submit_order(submit_request("req-fast", FAST)),
    )
    .await
    .expect("fast symbol is not blocked")
    .expect("fast rpc succeeds")
    .into_inner();
    assert_eq!(accepted(fast_response).symbol, FAST);

    release.send(()).expect("release slow actor");
    timeout(Duration::from_secs(2), initial_task)
        .await
        .expect("initial task finishes")
        .expect("initial task joins")
        .expect("initial rpc succeeds");
    for task in extra_tasks {
        timeout(Duration::from_secs(2), task)
            .await
            .expect("extra task finishes")
            .expect("extra task joins");
    }
    server.abort();
}

#[tokio::test]
async fn submit_and_cancel_round_trip() {
    let (mut client, _server) = start_mock_pod().await;

    let submit = client
        .submit_order(full_submit_request(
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
    let (mut client, _server) = start_mock_pod().await;

    let unknown = client
        .submit_order(SubmitOrderRequest {
            symbol: "ETH-USD".to_string(),
            ..full_submit_request(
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
            .submit_order(full_submit_request(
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
        .submit_order(full_submit_request(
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
    let (mut client, _server) = start_mock_pod().await;

    let order = accepted(
        client
            .submit_order(full_submit_request(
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
    let (mut client, _server) = start_mock_pod().await;

    let bad_order_id = client
        .cancel_order(cancel_request("alice", "not-a-number"))
        .await
        .expect_err("non-numeric order id is invalid");
    assert_eq!(bad_order_id.code(), tonic::Code::InvalidArgument);

    let bad_side = client
        .submit_order(SubmitOrderRequest {
            side: 99,
            ..full_submit_request(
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
            ..full_submit_request(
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
