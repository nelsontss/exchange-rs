//! Private HTTP health, authenticated order history queries and WebSocket API.

pub(crate) mod auth;
pub(crate) mod error;
pub(crate) mod http;
pub(crate) mod orders;
pub(crate) mod ws;

use std::sync::Arc;

use axum::Router;
use axum::routing::get;

use crate::hub::Hub;
use crate::store::OrderQueries;
use exchange_auth::TokenVerifier;

/// Shared service state for private HTTP/WebSocket endpoints.
#[derive(Clone)]
pub struct AppState {
    /// Shared participant connection hub.
    pub hub: Arc<Hub>,
    /// Token verification backend.
    pub verifier: Arc<dyn TokenVerifier>,
    /// Private order history read model.
    pub history: Arc<dyn OrderQueries>,
}

/// Builds the private market-data router.
pub fn router(
    hub: Arc<Hub>,
    verifier: Arc<dyn TokenVerifier>,
    history: Arc<dyn OrderQueries>,
) -> Router {
    Router::new()
        .route("/v1/ws/private", get(ws::ws_handler))
        .route("/v1/orders", get(orders::list_orders))
        .route("/v1/orders/{order_id}", get(orders::get_order))
        .route("/v1/health", get(http::health))
        .with_state(AppState {
            hub,
            verifier,
            history,
        })
}
