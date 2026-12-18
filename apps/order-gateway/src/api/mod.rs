//! HTTP API router and state for the order gateway.

mod error;
mod orders;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::Router;
use axum::routing::{get, post};

use crate::client::PodCommandClient;
use exchange_domain::SymbolSpecs;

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
