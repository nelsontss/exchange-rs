//! JWKS and health handlers.

use axum::Json;
use axum::extract::State;
use chrono::{SecondsFormat, Utc};
use jsonwebtoken::jwk::JwkSet;
use serde_json::{Value, json};

use crate::state::AppState;

/// `GET /.well-known/jwks.json`.
pub(crate) async fn jwks(State(state): State<AppState>) -> Json<JwkSet> {
    Json(state.keys.jwks.clone())
}

/// `GET /v1/health`.
pub(crate) async fn health() -> Json<Value> {
    let ts = Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true);
    Json(json!({"status": "ok", "ts": ts}))
}
