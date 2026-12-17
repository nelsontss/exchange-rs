//! HTTP API router and state for the order gateway.

mod error;
mod orders;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::Router;
use axum::http::{StatusCode, header::RETRY_AFTER};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};

use crate::client::PodCommandClient;
use crate::money::SymbolSpecs;
use crate::rate_limit::GatewayRateLimitLayer;

/// Shared gateway state.
#[derive(Clone)]
pub struct AppState {
    pub(crate) pod: Arc<dyn PodCommandClient>,
    pub(crate) symbols: Arc<SymbolSpecs>,
    pub(crate) dev_participant: String,
}

impl AppState {
    /// Creates gateway state with a pod client and temporary symbol metadata.
    pub fn new(
        pod: Arc<dyn PodCommandClient>,
        symbols: Arc<SymbolSpecs>,
        dev_participant: impl Into<String>,
    ) -> Self {
        Self {
            pod,
            symbols,
            dev_participant: dev_participant.into(),
        }
    }
}

/// Builds the REST router for the order gateway.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/orders", post(orders::submit_order))
        .route("/v1/orders/{order_id}/cancel", post(orders::cancel_order))
        .route("/v1/health", get(orders::health))
        .with_state(state)
}

/// Builds the REST router with the shared Redis rate-limit layer applied to
/// order-entry endpoints (health stays unthrottled).
pub fn router_with_rate_limit(state: AppState, layer: GatewayRateLimitLayer) -> Router {
    let order_routes = Router::new()
        .route("/v1/orders", post(orders::submit_order))
        .route("/v1/orders/{order_id}/cancel", post(orders::cancel_order))
        .route_layer(layer)
        .layer(axum::middleware::map_response(map_rate_limit_response))
        .with_state(state.clone());
    let health = Router::new()
        .route("/v1/health", get(orders::health))
        .with_state(state);
    order_routes.merge(health)
}

async fn map_rate_limit_response(response: Response) -> Response {
    if response.status() != StatusCode::TOO_MANY_REQUESTS {
        return response;
    }
    let retry_after = response.headers().get(RETRY_AFTER).cloned();
    let mut mapped = error::ApiError::rate_limited().into_response();
    if let Some(retry_after) = retry_after {
        mapped.headers_mut().insert(RETRY_AFTER, retry_after);
    }
    mapped
}
