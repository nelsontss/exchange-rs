//! Health endpoint for the private market-data service.

use axum::Json;
use serde_json::{Value, json};

use exchange_api::messages::now_ts;

/// `GET /v1/health`.
pub(crate) async fn health() -> Json<Value> {
    Json(json!({"status": "ok", "ts": now_ts()}))
}
