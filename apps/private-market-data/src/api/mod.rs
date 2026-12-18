//! Public HTTP health and authenticated private WebSocket API.

pub(crate) mod http;
pub(crate) mod ws;

use std::sync::Arc;

use axum::Router;
use axum::routing::get;

use crate::hub::Hub;
use exchange_auth::TokenVerifier;

/// Shared service state for the private WebSocket and health endpoints.
#[derive(Clone)]
pub struct AppState {
    /// Shared participant connection hub.
    pub hub: Arc<Hub>,
    /// Token verification backend.
    pub verifier: Arc<dyn TokenVerifier>,
}

/// Builds the private market-data router.
pub fn router(hub: Arc<Hub>, verifier: Arc<dyn TokenVerifier>) -> Router {
    Router::new()
        .route("/v1/ws/private", get(ws::ws_handler))
        .route("/v1/health", get(http::health))
        .with_state(AppState { hub, verifier })
}
