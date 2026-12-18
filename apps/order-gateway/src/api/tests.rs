use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use exchange_proto::exchange::v1::{
    CancelOrderRequest, CancelOrderResponse, CancelRejection, OrderInfo, Side as ProtoSide,
    SubmitOrderRequest, SubmitOrderResponse, SubmitRejection, TimeInForce as ProtoTimeInForce,
    cancel_order_response, cancel_rejection, submit_order_response, submit_rejection,
};
use serde_json::{Value, json};
use tower::ServiceExt;

use super::{AppState, router};
use crate::client::{PodCommandClient, PodRpcError};
use exchange_auth::{AuthError, Principal, Scopes, TokenVerifier};
use exchange_domain::{ParticipantId, SymbolSpecs};

type SubmitResult = Result<SubmitOrderResponse, PodRpcError>;
type CancelResult = Result<CancelOrderResponse, PodRpcError>;

#[derive(Default)]
struct FakePod {
    submits: Mutex<Vec<SubmitOrderRequest>>,
    cancels: Mutex<Vec<CancelOrderRequest>>,
    submit_responses: Mutex<VecDeque<SubmitResult>>,
    cancel_responses: Mutex<VecDeque<CancelResult>>,
}

impl FakePod {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn push_submit(&self, result: SubmitResult) {
        self.submit_responses
            .lock()
            .expect("submit responses lock")
            .push_back(result);
    }

    fn push_cancel(&self, result: CancelResult) {
        self.cancel_responses
            .lock()
            .expect("cancel responses lock")
            .push_back(result);
    }
}

#[async_trait]
impl PodCommandClient for FakePod {
    async fn submit_order(
        &self,
        request: SubmitOrderRequest,
    ) -> Result<SubmitOrderResponse, PodRpcError> {
        self.submits.lock().expect("submits lock").push(request);
        self.submit_responses
            .lock()
            .expect("submit responses lock")
            .pop_front()
            .expect("scripted submit response")
    }

    async fn cancel_order(
        &self,
        request: CancelOrderRequest,
    ) -> Result<CancelOrderResponse, PodRpcError> {
        self.cancels.lock().expect("cancels lock").push(request);
        self.cancel_responses
            .lock()
            .expect("cancel responses lock")
            .pop_front()
            .expect("scripted cancel response")
    }
}

struct TestVerifier;

#[async_trait]
impl TokenVerifier for TestVerifier {
    async fn verify(&self, token: &str) -> Result<Principal, AuthError> {
        let (participant, scopes) = match token {
            "test-token" => ("dev", Scopes::all()),
            "acct-7-token" => ("acct-7", Scopes::all()),
            "read-only-token" => ("acct-7", Scopes::read()),
            _ => return Err(AuthError::InvalidToken),
        };
        Ok(Principal {
            participant: ParticipantId::new(participant),
            scopes,
            expires_at: u64::MAX,
            client_id: None,
        })
    }
}

fn app(pod: Arc<FakePod>) -> Router {
    let symbols =
        Arc::new(SymbolSpecs::parse("BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001").expect("symbols"));
    let pod: Arc<dyn PodCommandClient> = pod;
    router(AppState::new(pod, symbols, Arc::new(TestVerifier)))
}

fn order_info(
    order_id: &str,
    symbol: &str,
    side: ProtoSide,
    price_ticks: i64,
    quantity_lots: u64,
    time_in_force: ProtoTimeInForce,
) -> OrderInfo {
    OrderInfo {
        order_id: order_id.to_string(),
        symbol: symbol.to_string(),
        side: side as i32,
        price_ticks,
        quantity_lots,
        time_in_force: time_in_force as i32,
    }
}

fn accepted_submit() -> SubmitOrderResponse {
    SubmitOrderResponse {
        outcome: Some(submit_order_response::Outcome::Accepted(order_info(
            "12",
            "BTC-USD",
            ProtoSide::Buy,
            10_050,
            15_000,
            ProtoTimeInForce::Gtc,
        ))),
    }
}

fn cancelled_order() -> CancelOrderResponse {
    CancelOrderResponse {
        outcome: Some(cancel_order_response::Outcome::Cancelled(order_info(
            "12",
            "BTC-USD",
            ProtoSide::Buy,
            10_050,
            15_000,
            ProtoTimeInForce::Gtc,
        ))),
    }
}

fn post_json(uri: &str, body: &str) -> Request<Body> {
    post_json_with_token(uri, body, Some("test-token"))
}

fn post_json_with_token(uri: &str, body: &str, token: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(token) = token {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    builder.body(Body::from(body.to_string())).expect("request")
}

async fn response_json(response: Response) -> Value {
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read response body");
    serde_json::from_slice(&bytes).expect("json response")
}

#[tokio::test]
async fn submit_accepted_returns_201_order_terms() {
    let pod = FakePod::new();
    pod.push_submit(Ok(accepted_submit()));
    let response = app(pod.clone())
        .oneshot(post_json(
            "/v1/orders",
            r#"{
                "request_id": "req-001",
                "symbol": "BTC-USD",
                "side": "buy",
                "price": "100.50",
                "quantity": "1.5"
            }"#,
        ))
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(
        response_json(response).await,
        json!({
            "request_id": "req-001",
            "order": {
                "order_id": "12",
                "symbol": "BTC-USD",
                "side": "buy",
                "price": "100.50",
                "quantity": "1.5000",
                "time_in_force": "gtc"
            }
        })
    );

    let submits = pod.submits.lock().expect("submits lock");
    assert_eq!(submits.len(), 1);
    let submitted = &submits[0];
    assert_eq!(submitted.request_id, "req-001");
    assert_eq!(submitted.participant, "dev");
    assert_eq!(submitted.symbol, "BTC-USD");
    assert_eq!(submitted.side, ProtoSide::Buy as i32);
    assert_eq!(submitted.price_ticks, 10_050);
    assert_eq!(submitted.quantity_lots, 15_000);
    assert_eq!(submitted.time_in_force, ProtoTimeInForce::Gtc as i32);
}

#[tokio::test]
async fn bearer_participant_and_trade_scope_are_forwarded() {
    let pod = FakePod::new();
    pod.push_submit(Ok(accepted_submit()));
    let response = app(pod.clone())
        .oneshot(post_json_with_token(
            "/v1/orders",
            r#"{
                "request_id": "req-001",
                "symbol": "BTC-USD",
                "side": "buy",
                "price": "100.50",
                "quantity": "1.5",
                "time_in_force": "post_only"
            }"#,
            Some("acct-7-token"),
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::CREATED);
    let submits = pod.submits.lock().expect("submits lock");
    assert_eq!(submits[0].participant, "acct-7");
    assert_eq!(submits[0].time_in_force, ProtoTimeInForce::PostOnly as i32);
}

#[tokio::test]
async fn rejects_missing_invalid_and_insufficient_scope_tokens() {
    let pod = FakePod::new();
    let router = app(pod);

    let missing = router
        .clone()
        .oneshot(post_json_with_token(
            "/v1/orders",
            r#"{"request_id":"req-1","symbol":"BTC-USD","side":"buy","price":"100.50","quantity":"1.5"}"#,
            None,
        ))
        .await
        .expect("response");
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        response_json(missing).await["error"]["code"],
        json!("unauthorized")
    );

    let invalid = router
        .clone()
        .oneshot(post_json_with_token(
            "/v1/orders",
            r#"{"request_id":"req-1","symbol":"BTC-USD","side":"buy","price":"100.50","quantity":"1.5"}"#,
            Some("bad-token"),
        ))
        .await
        .expect("response");
    assert_eq!(invalid.status(), StatusCode::UNAUTHORIZED);

    let forbidden = router
        .oneshot(post_json_with_token(
            "/v1/orders",
            r#"{"request_id":"req-1","symbol":"BTC-USD","side":"buy","price":"100.50","quantity":"1.5"}"#,
            Some("read-only-token"),
        ))
        .await
        .expect("response");
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);
    let value = response_json(forbidden).await;
    assert_eq!(value["error"]["code"], json!("forbidden"));
}

#[tokio::test]
async fn cancel_accepted_returns_200_and_forwards_symbol() {
    let pod = FakePod::new();
    pod.push_cancel(Ok(cancelled_order()));
    let response = app(pod.clone())
        .oneshot(post_json(
            "/v1/orders/12/cancel",
            r#"{"request_id": "req-002", "symbol": "BTC-USD"}"#,
        ))
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response_json(response).await,
        json!({
            "request_id": "req-002",
            "order": {
                "order_id": "12",
                "symbol": "BTC-USD",
                "side": "buy",
                "price": "100.50",
                "quantity": "1.5000",
                "time_in_force": "gtc"
            }
        })
    );

    let cancels = pod.cancels.lock().expect("cancels lock");
    assert_eq!(cancels.len(), 1);
    let cancel = &cancels[0];
    assert_eq!(cancel.request_id, "req-002");
    assert_eq!(cancel.participant, "dev");
    assert_eq!(cancel.symbol, "BTC-USD");
    assert_eq!(cancel.order_id, "12");
}

#[tokio::test]
async fn malformed_json_and_missing_cancel_symbol_are_invalid_request() {
    let pod = FakePod::new();
    let router = app(pod);
    let response = router
        .clone()
        .oneshot(post_json("/v1/orders", "{"))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response_json(response).await["error"]["code"],
        json!("invalid_request")
    );

    let response = router
        .oneshot(post_json(
            "/v1/orders/12/cancel",
            r#"{"request_id": "req-002"}"#,
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response_json(response).await["error"]["code"],
        json!("invalid_request")
    );
}

#[tokio::test]
async fn request_validation_errors_use_api_codes() {
    let cases = [
        (
            r#"{"request_id":"","symbol":"BTC-USD","side":"buy","price":"100.50","quantity":"1.5"}"#,
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
        (
            r#"{"request_id":"req-1","symbol":"BTC-USD","side":"bid","price":"100.50","quantity":"1.5"}"#,
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
        (
            r#"{"request_id":"req-1","symbol":"BTC-USD","side":"buy","price":"100.50","quantity":"1.5","time_in_force":"day"}"#,
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
        (
            r#"{"request_id":"req-1","symbol":"BTC-USD","side":"buy","price":"100.505","quantity":"1.5"}"#,
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_price",
        ),
        (
            r#"{"request_id":"req-1","symbol":"BTC-USD","side":"buy","price":"-1","quantity":"1.5"}"#,
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_price",
        ),
        (
            r#"{"request_id":"req-1","symbol":"BTC-USD","side":"buy","price":"100.50","quantity":"1.50001"}"#,
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_quantity",
        ),
        (
            r#"{"request_id":"req-1","symbol":"BTC-USD","side":"buy","price":"100.50","quantity":"0"}"#,
            StatusCode::UNPROCESSABLE_ENTITY,
            "quantity_not_positive",
        ),
        (
            r#"{"request_id":"req-1","symbol":"SOL-USD","side":"buy","price":"100.50","quantity":"1.5"}"#,
            StatusCode::UNPROCESSABLE_ENTITY,
            "unknown_symbol",
        ),
    ];

    let pod = FakePod::new();
    let router = app(pod);
    for (body, expected_status, expected_code) in cases {
        let response = router
            .clone()
            .oneshot(post_json("/v1/orders", body))
            .await
            .expect("response");
        assert_eq!(response.status(), expected_status, "body={body}");
        let json = response_json(response).await;
        assert_eq!(json["error"]["code"], json!(expected_code), "body={body}");
        if let Some(request_id) = json["error"]["request_id"].as_str() {
            assert!(!request_id.is_empty());
        }
    }
}

#[tokio::test]
async fn cancel_validation_and_unknown_symbol_errors() {
    let pod = FakePod::new();
    let router = app(pod);
    let response = router
        .clone()
        .oneshot(post_json(
            "/v1/orders/not-a-number/cancel",
            r#"{"request_id":"req-1","symbol":"BTC-USD"}"#,
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response_json(response).await["error"]["code"],
        json!("invalid_request")
    );

    let response = router
        .oneshot(post_json(
            "/v1/orders/12/cancel",
            r#"{"request_id":"req-1","symbol":"SOL-USD"}"#,
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        response_json(response).await["error"]["code"],
        json!("unknown_symbol")
    );
}

#[tokio::test]
async fn maps_pod_rejections_and_rpc_failures() {
    let pod = FakePod::new();
    let router = app(pod.clone());

    pod.push_submit(Ok(SubmitOrderResponse {
        outcome: Some(submit_order_response::Outcome::Rejected(SubmitRejection {
            code: submit_rejection::Code::WouldCross as i32,
        })),
    }));
    let response = router
        .clone()
        .oneshot(post_json(
            "/v1/orders",
            r#"{"request_id":"req-1","symbol":"BTC-USD","side":"buy","price":"100.50","quantity":"1.5","time_in_force":"post_only"}"#,
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let json = response_json(response).await;
    assert_eq!(json["error"]["code"], json!("would_cross"));
    assert_eq!(json["error"]["request_id"], json!("req-1"));

    pod.push_cancel(Ok(CancelOrderResponse {
        outcome: Some(cancel_order_response::Outcome::Rejected(CancelRejection {
            code: cancel_rejection::Code::OrderNotActive as i32,
        })),
    }));
    let response = router
        .clone()
        .oneshot(post_json(
            "/v1/orders/12/cancel",
            r#"{"request_id":"req-2","symbol":"BTC-USD"}"#,
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        response_json(response).await["error"]["code"],
        json!("order_not_active")
    );

    pod.push_submit(Err(PodRpcError::Unavailable("down".to_string())));
    let response = router
        .clone()
        .oneshot(post_json(
            "/v1/orders",
            r#"{"request_id":"req-3","symbol":"BTC-USD","side":"buy","price":"100.50","quantity":"1.5"}"#,
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response_json(response).await["error"]["code"],
        json!("service_unavailable")
    );

    pod.push_submit(Err(PodRpcError::DeadlineExceeded("slow".to_string())));
    let response = router
        .oneshot(post_json(
            "/v1/orders",
            r#"{"request_id":"req-4","symbol":"BTC-USD","side":"buy","price":"100.50","quantity":"1.5"}"#,
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        response_json(response).await["error"]["code"],
        json!("timeout")
    );
}

#[tokio::test]
async fn health_returns_ok_with_timestamp() {
    let response = app(FakePod::new())
        .oneshot(
            Request::builder()
                .uri("/v1/health")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let json = response_json(response).await;
    assert_eq!(json["status"], json!("ok"));
    let ts = json["ts"].as_str().expect("health timestamp");
    assert!(
        ts.ends_with('Z'),
        "health timestamp must be UTC RFC3339: {ts}"
    );
}
