//! Public REST endpoints: book snapshot and health.

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Value, json};

use super::AppState;
use crate::hub::SnapshotError;
use exchange_api::messages::{BookSnapshotView, now_ts};

/// Query parameters for `GET /v1/book/{symbol}`.
#[derive(Debug, Deserialize)]
pub(crate) struct BookQuery {
    depth: Option<u32>,
}

/// `GET /v1/book/{symbol}?depth=20`.
pub(crate) async fn book_snapshot(
    State(state): State<AppState>,
    Path(symbol): Path<String>,
    Query(query): Query<BookQuery>,
) -> Response {
    let depth = query.depth.unwrap_or(20);
    if !(1..=100).contains(&depth) {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "depth must be between 1 and 100",
        );
    }
    match state.hub.book_snapshot(&symbol, depth as usize).await {
        Ok(view) => Json::<BookSnapshotView>(view).into_response(),
        Err(SnapshotError::UnknownSymbol) => api_error(
            StatusCode::NOT_FOUND,
            "unknown_symbol",
            "symbol does not exist",
        ),
        Err(SnapshotError::ServiceUnavailable) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "service_unavailable",
            "book snapshot unavailable",
        ),
    }
}

/// `GET /v1/health`.
pub(crate) async fn health() -> Json<Value> {
    Json(json!({"status": "ok", "ts": now_ts()}))
}

fn api_error(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(json!({"error": {"code": code, "message": message}})),
    )
        .into_response()
}
