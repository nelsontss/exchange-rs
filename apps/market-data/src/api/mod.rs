//! Public HTTP and WebSocket API surface.

pub(crate) mod candles;
pub(crate) mod http;
pub(crate) mod ws;

use std::sync::Arc;

use axum::Router;
use axum::routing::get;

use crate::hub::Hub;
use crate::store::TradeHistoryQueries;

/// Shared service state for REST and WebSocket handlers.
#[derive(Clone)]
pub struct AppState {
    /// Shared market-data hub.
    pub hub: Arc<Hub>,
    /// Public trade history read model.
    pub history: Arc<dyn TradeHistoryQueries>,
}

/// Builds the HTTP/WebSocket router.
pub fn router(hub: Arc<Hub>, history: Arc<dyn TradeHistoryQueries>) -> Router {
    Router::new()
        .route("/v1/book/{symbol}", get(http::book_snapshot))
        .route("/v1/candles/{symbol}", get(candles::candles))
        .route("/v1/ws/market", get(ws::ws_handler))
        .route("/v1/health", get(http::health))
        .with_state(AppState { hub, history })
}
