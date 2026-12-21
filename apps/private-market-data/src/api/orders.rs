//! Authenticated private order history queries.

use axum::Json;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use exchange_api::messages::format_ts;
use exchange_domain::SymbolSpec;
use serde::{Deserialize, Serialize};

use super::AppState;
use super::auth;
use super::error::ApiError;
use crate::store::{OrderCursor, OrderListQuery, OrderRecord, OrderStatusFilter, StoreError};

const DEFAULT_LIMIT: usize = 100;
const MAX_LIMIT: usize = 1000;
const CURSOR_VERSION: u8 = 1;

#[derive(Deserialize)]
pub(crate) struct OrderGetParams {
    symbol: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct OrderListParams {
    symbol: Option<String>,
    status: Option<String>,
    after: Option<String>,
    limit: Option<String>,
}

#[derive(Serialize)]
pub(crate) struct OrderView {
    order_id: String,
    request_id: String,
    symbol: String,
    side: String,
    price: String,
    quantity: String,
    time_in_force: String,
    status: &'static str,
    filled_quantity: String,
    remaining_quantity: String,
    created_at: String,
    updated_at: String,
}

#[derive(Serialize)]
pub(crate) struct OrderListResponse {
    orders: Vec<OrderView>,
    next_cursor: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct OrderCursorWire {
    v: u8,
    created_ts_micros: i64,
    symbol: String,
    order_id: i64,
}

/// `GET /v1/orders/{order_id}?symbol=...`.
pub(crate) async fn get_order(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(order_id_raw): Path<String>,
    params: Result<Query<OrderGetParams>, QueryRejection>,
) -> Result<Json<OrderView>, ApiError> {
    let auth = auth::require_read(&state, &headers).await?;
    let Query(params) = params.map_err(|_| ApiError::invalid_request("invalid query string"))?;
    let symbol = required_symbol(&state, params.symbol.as_deref())?;
    let order_id = parse_order_id(&order_id_raw)?;
    let record = state
        .history
        .find_order(auth.participant.as_str(), symbol, order_id)
        .await
        .map_err(history_error)?
        .ok_or_else(ApiError::order_not_found)?;
    let spec = state
        .hub
        .symbol_spec(symbol)
        .ok_or_else(ApiError::unknown_symbol)?;
    Ok(Json(order_view(&spec, &record)?))
}

/// `GET /v1/orders?symbol=&status=&after=&limit=`.
pub(crate) async fn list_orders(
    State(state): State<AppState>,
    headers: HeaderMap,
    params: Result<Query<OrderListParams>, QueryRejection>,
) -> Result<Json<OrderListResponse>, ApiError> {
    let auth = auth::require_read(&state, &headers).await?;
    let Query(params) = params.map_err(|_| ApiError::invalid_request("invalid query string"))?;
    let symbol = optional_symbol(&state, params.symbol.as_deref())?;
    let status = parse_status(params.status.as_deref())?;
    let limit = parse_limit(params.limit.as_deref())?;
    let after = params
        .after
        .as_deref()
        .map(decode_cursor)
        .transpose()
        .map_err(|message| ApiError::invalid_request(format!("invalid cursor: {message}")))?;
    let query = OrderListQuery {
        participant_id: auth.participant.as_str().to_string(),
        symbol: symbol.map(str::to_string),
        status,
        after,
        limit: i64::try_from(limit + 1)
            .map_err(|_| ApiError::invalid_request("limit is out of range"))?,
    };
    let mut records = state
        .history
        .list_orders(query)
        .await
        .map_err(history_error)?;
    let has_more = records.len() > limit;
    if has_more {
        records.truncate(limit);
    }
    let orders = records
        .iter()
        .map(|record| {
            let spec = state
                .hub
                .symbol_spec(&record.symbol)
                .ok_or_else(ApiError::unknown_symbol)?;
            order_view(&spec, record)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let next_cursor = if has_more {
        records
            .last()
            .map(encode_cursor)
            .transpose()
            .map_err(|error| ApiError::internal(format!("failed encoding order cursor: {error}")))?
    } else {
        None
    };
    Ok(Json(OrderListResponse {
        orders,
        next_cursor,
    }))
}

fn required_symbol<'a>(state: &AppState, raw: Option<&'a str>) -> Result<&'a str, ApiError> {
    let symbol = raw
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ApiError::invalid_request("symbol query parameter is required"))?;
    if state.hub.symbol_spec(symbol).is_none() {
        return Err(ApiError::unknown_symbol());
    }
    Ok(symbol)
}

fn optional_symbol<'a>(
    state: &AppState,
    raw: Option<&'a str>,
) -> Result<Option<&'a str>, ApiError> {
    match raw {
        None => Ok(None),
        Some("") => Err(ApiError::invalid_request(
            "symbol query parameter must not be empty",
        )),
        Some(value) => {
            if state.hub.symbol_spec(value).is_none() {
                return Err(ApiError::unknown_symbol());
            }
            Ok(Some(value))
        }
    }
}

fn parse_order_id(raw: &str) -> Result<i64, ApiError> {
    let value = raw
        .parse::<u64>()
        .map_err(|_| ApiError::invalid_request("order_id must be an unsigned integer"))?;
    i64::try_from(value).map_err(|_| ApiError::invalid_request("order_id is out of range"))
}

fn parse_status(raw: Option<&str>) -> Result<Option<OrderStatusFilter>, ApiError> {
    match raw {
        None => Ok(None),
        Some("open") => Ok(Some(OrderStatusFilter::Open)),
        Some("filled") => Ok(Some(OrderStatusFilter::Filled)),
        Some("cancelled") => Ok(Some(OrderStatusFilter::Cancelled)),
        Some(_) => Err(ApiError::invalid_request(
            "status must be `open`, `filled`, or `cancelled`",
        )),
    }
}

fn parse_limit(raw: Option<&str>) -> Result<usize, ApiError> {
    let Some(raw) = raw else {
        return Ok(DEFAULT_LIMIT);
    };
    let limit = raw
        .parse::<usize>()
        .map_err(|_| ApiError::invalid_request("limit must be a positive integer"))?;
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(ApiError::invalid_request(format!(
            "limit must be between 1 and {MAX_LIMIT}"
        )));
    }
    Ok(limit)
}

fn order_view(spec: &SymbolSpec, record: &OrderRecord) -> Result<OrderView, ApiError> {
    let quantity_lots = u64::try_from(record.quantity_lots)
        .map_err(|_| ApiError::internal("stored order quantity is negative"))?;
    let filled_lots = u64::try_from(record.filled_lots)
        .map_err(|_| ApiError::internal("stored filled quantity is negative"))?;
    let remaining_lots = u64::try_from(record.remaining_lots)
        .map_err(|_| ApiError::internal("stored remaining quantity is negative"))?;
    let format = |result: Result<String, exchange_domain::DecimalError>| {
        result.map_err(|error| {
            tracing::error!(symbol = %record.symbol, error = %error, "format order amount");
            ApiError::internal("failed formatting order amount")
        })
    };
    Ok(OrderView {
        order_id: record.order_id.to_string(),
        request_id: record.request_id.clone(),
        symbol: record.symbol.clone(),
        side: record.side.clone(),
        price: format(spec.format_price(record.price_ticks))?,
        quantity: format(spec.format_quantity(quantity_lots))?,
        time_in_force: record.time_in_force.clone(),
        status: record.status.as_str(),
        filled_quantity: format(spec.format_quantity(filled_lots))?,
        remaining_quantity: format(spec.format_quantity(remaining_lots))?,
        created_at: format_ts(record.created_ts_micros),
        updated_at: format_ts(record.updated_ts_micros),
    })
}

fn encode_cursor(record: &OrderRecord) -> Result<String, serde_json::Error> {
    let payload = OrderCursorWire {
        v: CURSOR_VERSION,
        created_ts_micros: record.created_ts_micros,
        symbol: record.symbol.clone(),
        order_id: record.order_id,
    };
    Ok(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload)?))
}

fn decode_cursor(raw: &str) -> Result<OrderCursor, String> {
    let bytes = URL_SAFE_NO_PAD
        .decode(raw)
        .map_err(|error| format!("invalid base64: {error}"))?;
    let payload: OrderCursorWire =
        serde_json::from_slice(&bytes).map_err(|error| format!("invalid payload: {error}"))?;
    if payload.v != CURSOR_VERSION {
        return Err(format!("unsupported cursor version {}", payload.v));
    }
    if payload.symbol.is_empty() {
        return Err("cursor symbol must not be empty".to_string());
    }
    Ok(OrderCursor {
        created_ts_micros: payload.created_ts_micros,
        symbol: payload.symbol,
        order_id: payload.order_id,
    })
}

fn history_error(error: StoreError) -> ApiError {
    tracing::error!(%error, "private history query failed");
    ApiError::service_unavailable("private history is unavailable")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::response::Response;
    use exchange_auth::{AuthError, Principal, Scopes, TokenVerifier};
    use exchange_domain::{ParticipantId, SymbolSpecs};
    use serde_json::Value;
    use tower::ServiceExt;

    use super::*;
    use crate::api::router;
    use crate::config::PrivateDataConfig;
    use crate::hub::Hub;
    use crate::store::OrderQueries;

    struct FakeOrders;

    #[async_trait]
    impl OrderQueries for FakeOrders {
        async fn find_order(
            &self,
            participant_id: &str,
            symbol: &str,
            order_id: i64,
        ) -> Result<Option<OrderRecord>, StoreError> {
            let record = OrderRecord {
                participant_id: "alice".to_string(),
                symbol: "BTC-USD".to_string(),
                order_id: 12,
                request_id: "req-001".to_string(),
                side: "buy".to_string(),
                price_ticks: 10_050,
                quantity_lots: 15_000,
                time_in_force: "gtc".to_string(),
                status: crate::store::OrderStatus::PartiallyFilled,
                filled_lots: 5_000,
                remaining_lots: 10_000,
                created_ts_micros: 1_700_000_000_000_000,
                updated_ts_micros: 1_700_000_001_000_000,
                last_command_seq: 2,
                last_report_index: 0,
            };
            if participant_id == record.participant_id
                && symbol == record.symbol
                && order_id == record.order_id
            {
                Ok(Some(record))
            } else {
                Ok(None)
            }
        }

        async fn list_orders(&self, query: OrderListQuery) -> Result<Vec<OrderRecord>, StoreError> {
            let mut records = Vec::new();
            for (index, status) in [
                crate::store::OrderStatus::Open,
                crate::store::OrderStatus::PartiallyFilled,
                crate::store::OrderStatus::Filled,
                crate::store::OrderStatus::Cancelled,
            ]
            .into_iter()
            .enumerate()
            {
                let record = OrderRecord {
                    participant_id: "alice".to_string(),
                    symbol: "BTC-USD".to_string(),
                    order_id: index as i64 + 1,
                    request_id: format!("req-{index}"),
                    side: "buy".to_string(),
                    price_ticks: 10_050,
                    quantity_lots: 15_000,
                    time_in_force: "gtc".to_string(),
                    status,
                    filled_lots: 0,
                    remaining_lots: 15_000,
                    created_ts_micros: 1_700_000_000_000_000 + index as i64,
                    updated_ts_micros: 1_700_000_000_000_000 + index as i64,
                    last_command_seq: index as i64 + 1,
                    last_report_index: 0,
                };
                if record.participant_id == query.participant_id {
                    if query.symbol.as_deref().is_some_and(|s| s != record.symbol) {
                        continue;
                    }
                    if let Some(filter) = query.status {
                        let matches = match filter {
                            OrderStatusFilter::Open => matches!(
                                record.status,
                                crate::store::OrderStatus::Open
                                    | crate::store::OrderStatus::PartiallyFilled
                            ),
                            OrderStatusFilter::Filled => {
                                record.status == crate::store::OrderStatus::Filled
                            }
                            OrderStatusFilter::Cancelled => {
                                record.status == crate::store::OrderStatus::Cancelled
                            }
                        };
                        if !matches {
                            continue;
                        }
                    }
                    if let Some(after) = &query.after
                        && (record.created_ts_micros, &record.symbol, record.order_id)
                            <= (after.created_ts_micros, &after.symbol, after.order_id)
                    {
                        continue;
                    }
                    records.push(record);
                }
            }
            records.truncate(query.limit as usize);
            Ok(records)
        }
    }

    struct TestVerifier;

    #[async_trait]
    impl TokenVerifier for TestVerifier {
        async fn verify(&self, token: &str) -> Result<Principal, AuthError> {
            let (participant, scopes) = match token {
                "alice-token" => ("alice", Scopes::all()),
                "bob-token" => ("bob", Scopes::all()),
                "trade-only-token" => ("alice", Scopes::trade()),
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

    fn test_app() -> Router {
        let config = PrivateDataConfig {
            bind_addr: "127.0.0.1:0".to_string(),
            kafka_brokers: "127.0.0.1:1".to_string(),
            kafka_topic: "private.reports".to_string(),
            database_url: "postgres://localhost/test".to_string(),
            history_group_id: "test-group".to_string(),
            symbols: SymbolSpecs::parse("BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001")
                .expect("symbols"),
            jwks_url: "http://127.0.0.1:1/.well-known/jwks.json".to_string(),
            jwt_issuer: "http://identity".to_string(),
            jwt_audience: "exchange".to_string(),
            jwt_leeway_seconds: 30,
            auth_timeout: std::time::Duration::from_secs(5),
            idle_timeout: std::time::Duration::from_secs(60),
            slow_queue: 4,
        };
        router(
            Arc::new(Hub::new(&config)),
            Arc::new(TestVerifier),
            Arc::new(FakeOrders),
        )
    }

    fn get(uri: &str, token: Option<&str>) -> Request<Body> {
        let mut builder = Request::builder().method("GET").uri(uri);
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        builder.body(Body::empty()).expect("request")
    }

    async fn json(response: Response) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        serde_json::from_slice(&bytes).expect("json")
    }

    #[tokio::test]
    async fn get_order_returns_owner_view() {
        let response = test_app()
            .oneshot(get("/v1/orders/12?symbol=BTC-USD", Some("alice-token")))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let body = json(response).await;
        assert_eq!(body["order_id"], "12");
        assert_eq!(body["price"], "100.50");
        assert_eq!(body["quantity"], "1.5000");
        assert_eq!(body["status"], "partially_filled");
        assert_eq!(body["filled_quantity"], "0.5000");
        assert_eq!(body["remaining_quantity"], "1.0000");
        assert_eq!(body["created_at"], "2023-11-14T22:13:20.000000Z");
    }

    #[tokio::test]
    async fn get_order_enforces_auth_scope_and_owner() {
        let response = test_app()
            .oneshot(get("/v1/orders/12?symbol=BTC-USD", None))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let response = test_app()
            .oneshot(get(
                "/v1/orders/12?symbol=BTC-USD",
                Some("trade-only-token"),
            ))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);

        let response = test_app()
            .oneshot(get("/v1/orders/12?symbol=BTC-USD", Some("bob-token")))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(json(response).await["error"]["code"], "order_not_found");

        let response = test_app()
            .oneshot(get("/v1/orders/12", Some("alice-token")))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(json(response).await["error"]["code"], "invalid_request");

        let response = test_app()
            .oneshot(get("/v1/orders/12?symbol=NOPE", Some("alice-token")))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(json(response).await["error"]["code"], "unknown_symbol");
    }

    #[tokio::test]
    async fn list_orders_filters_and_paginates_with_cursor() {
        let response = test_app()
            .oneshot(get(
                "/v1/orders?symbol=BTC-USD&status=open&limit=1",
                Some("alice-token"),
            ))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let body = json(response).await;
        assert_eq!(body["orders"].as_array().expect("orders").len(), 1);
        assert_eq!(body["orders"][0]["order_id"], "1");
        let cursor = body["next_cursor"]
            .as_str()
            .expect("next cursor")
            .to_string();

        let response = test_app()
            .oneshot(get(
                &format!("/v1/orders?symbol=BTC-USD&status=open&limit=1&after={cursor}"),
                Some("alice-token"),
            ))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let body = json(response).await;
        assert_eq!(body["orders"].as_array().expect("orders").len(), 1);
        assert_eq!(body["orders"][0]["order_id"], "2");
        assert!(body["next_cursor"].is_null());

        let response = test_app()
            .oneshot(get("/v1/orders?status=filled", Some("alice-token")))
            .await
            .expect("response");
        let body = json(response).await;
        assert_eq!(body["orders"].as_array().expect("orders").len(), 1);
        assert_eq!(body["orders"][0]["order_id"], "3");

        let response = test_app()
            .oneshot(get("/v1/orders?limit=0", Some("alice-token")))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = test_app()
            .oneshot(get("/v1/orders?after=not-a-cursor", Some("alice-token")))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            body_pretty(response).await["error"]["code"],
            "invalid_request"
        );
    }

    async fn body_pretty(response: Response) -> Value {
        json(response).await
    }

    #[tokio::test]
    async fn cursor_round_trips() {
        let record = OrderRecord {
            participant_id: "alice".to_string(),
            symbol: "BTC-USD".to_string(),
            order_id: 12,
            request_id: "req".to_string(),
            side: "buy".to_string(),
            price_ticks: 1,
            quantity_lots: 1,
            time_in_force: "gtc".to_string(),
            status: crate::store::OrderStatus::Open,
            filled_lots: 0,
            remaining_lots: 1,
            created_ts_micros: 123,
            updated_ts_micros: 123,
            last_command_seq: 1,
            last_report_index: 0,
        };
        let encoded = encode_cursor(&record).expect("encode");
        let decoded = decode_cursor(&encoded).expect("decode");
        assert_eq!(decoded.created_ts_micros, 123);
        assert_eq!(decoded.symbol, "BTC-USD");
        assert_eq!(decoded.order_id, 12);
        assert_eq!(
            decoded,
            OrderCursor {
                created_ts_micros: 123,
                symbol: "BTC-USD".to_string(),
                order_id: 12
            }
        );
    }
}
