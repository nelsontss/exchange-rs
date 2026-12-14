use std::net::SocketAddr;
use std::time::Duration;

use exchange_domain::Symbol;
use exchange_proto::exchange::v1::{
    self, SubmitOrderRequest, SubmitOrderResponse, submit_order_response,
    symbol_service_client::SymbolServiceClient, symbol_service_server::SymbolServiceServer,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tonic::transport::{Channel, Server, server::TcpIncoming};

use super::SymbolService;
use crate::engine::symbol_engine::{SymbolCommands, SymbolEngine};
use crate::engine::{CancelAck, CancelRequest, Order, Pod, SubmitAck};

const SLOW: &str = "SLOW-USD";
const FAST: &str = "FAST-USD";

/// Real symbol engine with an optional gate that blocks the actor thread on
/// its first command until the test releases it.
struct GatedEngine {
    inner: SymbolEngine,
    entered: Option<oneshot::Sender<()>>,
    release: Option<oneshot::Receiver<()>>,
}

impl GatedEngine {
    fn new(
        inner: SymbolEngine,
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

impl SymbolCommands for GatedEngine {
    fn submit(&mut self, order: &Order) -> SubmitAck {
        self.wait_if_gated();
        self.inner.submit(order)
    }

    fn cancel(&mut self, cancel: &CancelRequest) -> CancelAck {
        self.wait_if_gated();
        self.inner.cancel(cancel)
    }
}

struct GatedPod {
    pod: Pod,
    entered: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

fn gated_pod(mailbox_capacity: usize) -> GatedPod {
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let mut entered = Some(entered_tx);
    let mut release = Some(release_rx);

    let pod = Pod::with_engines(
        vec![Symbol::from(SLOW), Symbol::from(FAST)],
        mailbox_capacity,
        |symbol| {
            let inner = SymbolEngine::new(symbol.clone());
            if symbol.as_str() == SLOW {
                GatedEngine::new(inner, entered.take(), release.take())
            } else {
                GatedEngine::new(inner, None, None)
            }
        },
    );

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
    let service = SymbolServiceServer::new(SymbolService::new(pod));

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

#[tokio::test]
async fn slow_symbol_does_not_delay_another_symbol() {
    let GatedPod {
        pod,
        entered,
        release,
    } = gated_pod(8);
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
    } = gated_pod(1);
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
