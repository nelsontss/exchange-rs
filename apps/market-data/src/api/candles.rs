//! Public trade-based OHLCV candle queries.

use axum::Json;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use exchange_api::messages::format_ts;
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::AppState;
use crate::store::CandleQuery;

const DEFAULT_INTERVAL: &str = "1m";
const DEFAULT_LIMIT: usize = 200;
const MAX_LIMIT: usize = 1000;

#[derive(Deserialize)]
pub(crate) struct CandleParams {
    interval: Option<String>,
    from: Option<String>,
    to: Option<String>,
    limit: Option<String>,
}

#[derive(Serialize)]
struct CandlesResponse {
    symbol: String,
    interval: &'static str,
    candles: Vec<CandleView>,
}

#[derive(Serialize)]
struct CandleView {
    ts: String,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
}

/// `GET /v1/candles/{symbol}?interval=1m&from=&to=&limit=`.
pub(crate) async fn candles(
    State(state): State<AppState>,
    Path(symbol): Path<String>,
    params: Result<Query<CandleParams>, QueryRejection>,
) -> Response {
    let Query(params) = match params {
        Ok(params) => params,
        Err(_) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "invalid query string",
            );
        }
    };
    let Some(spec) = state.hub.symbol_spec(&symbol) else {
        return api_error(
            StatusCode::NOT_FOUND,
            "unknown_symbol",
            "symbol does not exist",
        );
    };
    let (interval, interval_micros) = match parse_interval(params.interval.as_deref()) {
        Ok(interval) => interval,
        Err(message) => return api_error(StatusCode::BAD_REQUEST, "invalid_request", &message),
    };
    let limit = match parse_limit(params.limit.as_deref()) {
        Ok(limit) => limit,
        Err(message) => return api_error(StatusCode::BAD_REQUEST, "invalid_request", &message),
    };
    let to_micros = match params.to.as_deref() {
        Some(raw) => match parse_timestamp(raw) {
            Ok(value) => value,
            Err(message) => return api_error(StatusCode::BAD_REQUEST, "invalid_request", &message),
        },
        None => Utc::now().timestamp_micros(),
    };
    let from_micros = match params.from.as_deref() {
        Some(raw) => match parse_timestamp(raw) {
            Ok(value) => value,
            Err(message) => return api_error(StatusCode::BAD_REQUEST, "invalid_request", &message),
        },
        None => to_micros.saturating_sub(
            interval_micros.saturating_mul(i64::try_from(limit).unwrap_or(i64::MAX)),
        ),
    };
    if from_micros >= to_micros {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "from must be before to",
        );
    }
    let query = CandleQuery {
        symbol: symbol.clone(),
        interval_micros,
        from_micros,
        to_micros,
        limit: i64::try_from(limit).unwrap_or(MAX_LIMIT as i64),
    };
    let candles = match state.history.candles(query).await {
        Ok(candles) => candles,
        Err(error) => {
            tracing::error!(%error, symbol = %symbol, "candle history query failed");
            return api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "service_unavailable",
                "market history unavailable",
            );
        }
    };
    let mut views = Vec::with_capacity(candles.len());
    for candle in candles {
        let volume_lots = match u64::try_from(candle.volume_lots) {
            Ok(value) => value,
            Err(_) => {
                tracing::error!(symbol = %symbol, "stored candle volume is negative");
                return api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    "failed formatting candle",
                );
            }
        };
        let format_price = |ticks: i64| spec.format_price(ticks);
        let (open, high, low, close, volume) = match (
            format_price(candle.open_ticks),
            format_price(candle.high_ticks),
            format_price(candle.low_ticks),
            format_price(candle.close_ticks),
            spec.format_quantity(volume_lots),
        ) {
            (Ok(open), Ok(high), Ok(low), Ok(close), Ok(volume)) => {
                (open, high, low, close, volume)
            }
            (Err(error), _, _, _, _)
            | (_, Err(error), _, _, _)
            | (_, _, Err(error), _, _)
            | (_, _, _, Err(error), _)
            | (_, _, _, _, Err(error)) => {
                tracing::error!(symbol = %symbol, %error, "format candle amount");
                return api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    "failed formatting candle",
                );
            }
        };
        views.push(CandleView {
            ts: format_ts(candle.bucket_ts_micros),
            open,
            high,
            low,
            close,
            volume,
        });
    }
    Json(CandlesResponse {
        symbol,
        interval,
        candles: views,
    })
    .into_response()
}

fn parse_interval(raw: Option<&str>) -> Result<(&'static str, i64), String> {
    match raw.unwrap_or(DEFAULT_INTERVAL) {
        "1m" => Ok(("1m", 60_000_000)),
        "5m" => Ok(("5m", 5 * 60_000_000)),
        "15m" => Ok(("15m", 15 * 60_000_000)),
        "1h" => Ok(("1h", 60 * 60_000_000)),
        "4h" => Ok(("4h", 4 * 60 * 60_000_000)),
        "1d" => Ok(("1d", 24 * 60 * 60_000_000)),
        _ => Err("interval must be one of 1m, 5m, 15m, 1h, 4h, 1d".to_string()),
    }
}

fn parse_limit(raw: Option<&str>) -> Result<usize, String> {
    let Some(raw) = raw else {
        return Ok(DEFAULT_LIMIT);
    };
    let limit = raw
        .parse::<usize>()
        .map_err(|_| "limit must be a positive integer".to_string())?;
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(format!("limit must be between 1 and {MAX_LIMIT}"));
    }
    Ok(limit)
}

fn parse_timestamp(raw: &str) -> Result<i64, String> {
    DateTime::parse_from_rfc3339(raw)
        .map(|timestamp| timestamp.timestamp_micros())
        .map_err(|error| format!("invalid RFC3339 timestamp: {error}"))
}

fn api_error(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(json!({"error": {"code": code, "message": message}})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::response::Response;
    use exchange_domain::SymbolSpecs;
    use serde_json::Value;
    use tower::ServiceExt;

    use super::*;
    use crate::api::router;
    use crate::config::MarketDataConfig;
    use crate::hub::Hub;
    use crate::store::{Candle, StoreError, TradeHistoryQueries};

    struct FakeHistory {
        result: Mutex<Result<Vec<Candle>, StoreError>>,
        last_query: Mutex<Option<CandleQuery>>,
    }

    impl FakeHistory {
        fn new(result: Result<Vec<Candle>, StoreError>) -> Arc<Self> {
            Arc::new(Self {
                result: Mutex::new(result),
                last_query: Mutex::new(None),
            })
        }
    }

    #[async_trait]
    impl TradeHistoryQueries for FakeHistory {
        async fn candles(&self, query: CandleQuery) -> Result<Vec<Candle>, StoreError> {
            *self.last_query.lock().expect("query lock") = Some(query);
            match &*self.result.lock().expect("result lock") {
                Ok(candles) => Ok(candles.clone()),
                Err(StoreError::Database(_)) => Err(StoreError::Database(sqlx::Error::RowNotFound)),
                Err(other) => Err(StoreError::Corrupt(other.to_string())),
            }
        }
    }

    fn test_config() -> MarketDataConfig {
        MarketDataConfig {
            bind_addr: "127.0.0.1:0".to_string(),
            engine_url: "http://127.0.0.1:1".to_string(),
            kafka_brokers: "127.0.0.1:1".to_string(),
            kafka_topic: "market.events".to_string(),
            database_url: "postgres://localhost/test".to_string(),
            history_group_id: "test-history".to_string(),
            symbols: SymbolSpecs::parse("BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001")
                .expect("symbols"),
            max_subscriptions: 2,
            slow_queue: 1,
            idle_timeout: std::time::Duration::from_secs(60),
            snapshot_timeout: std::time::Duration::from_millis(100),
        }
    }

    fn app(history: Arc<FakeHistory>) -> Router {
        let hub = Arc::new(Hub::new(&test_config()).expect("hub"));
        let history: Arc<dyn TradeHistoryQueries> = history;
        router(hub, history)
    }

    fn get(uri: &str) -> Request<Body> {
        Request::builder()
            .method("GET")
            .uri(uri)
            .body(Body::empty())
            .expect("request")
    }

    async fn body(response: Response) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        serde_json::from_slice(&bytes).expect("json")
    }

    #[tokio::test]
    async fn returns_formatted_candles_for_requested_range() {
        let history = FakeHistory::new(Ok(vec![Candle {
            bucket_ts_micros: 1_700_000_000_000_000,
            open_ticks: 10_050,
            high_ticks: 10_060,
            low_ticks: 10_040,
            close_ticks: 10_055,
            volume_lots: 15_000,
        }]));
        let response = app(history.clone())
            .oneshot(get(
                "/v1/candles/BTC-USD?interval=5m&from=2023-11-14T22:13:20.000000Z&to=2023-11-14T22:23:20.000000Z&limit=2",
            ))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let body = body(response).await;
        assert_eq!(body["symbol"], "BTC-USD");
        assert_eq!(body["interval"], "5m");
        assert_eq!(body["candles"][0]["ts"], "2023-11-14T22:13:20.000000Z");
        assert_eq!(body["candles"][0]["open"], "100.50");
        assert_eq!(body["candles"][0]["high"], "100.60");
        assert_eq!(body["candles"][0]["low"], "100.40");
        assert_eq!(body["candles"][0]["close"], "100.55");
        assert_eq!(body["candles"][0]["volume"], "1.5000");
        let query = history
            .last_query
            .lock()
            .expect("query lock")
            .clone()
            .expect("query captured");
        assert_eq!(query.symbol, "BTC-USD");
        assert_eq!(query.interval_micros, 300_000_000);
        assert_eq!(query.limit, 2);
    }

    #[tokio::test]
    async fn validates_query_and_maps_errors() {
        let history = FakeHistory::new(Ok(Vec::new()));
        let router_app = app(history);

        let response = router_app
            .clone()
            .oneshot(get("/v1/candles/BTC-USD?interval=3m"))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = router_app
            .clone()
            .oneshot(get("/v1/candles/BTC-USD?limit=0"))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = router_app
            .clone()
            .oneshot(get("/v1/candles/BTC-USD?from=not-a-time"))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = router_app
            .clone()
            .oneshot(get(
                "/v1/candles/BTC-USD?from=2023-11-14T22:13:20Z&to=2023-11-14T22:13:20Z",
            ))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = router_app
            .clone()
            .oneshot(get("/v1/candles/SOL-USD"))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(body(response).await["error"]["code"], "unknown_symbol");

        let failing = app(FakeHistory::new(Err(StoreError::Database(
            sqlx::Error::RowNotFound,
        ))));
        let response = failing
            .oneshot(get("/v1/candles/BTC-USD"))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body(response).await["error"]["code"], "service_unavailable");
    }
}
