//! Authenticated live-only private reports WebSocket service.

mod api;
mod auth;
mod config;
mod hub;
mod ingest;

use std::sync::Arc;

use tokio::task::JoinHandle;

pub use api::router;
pub use auth::{AuthError, DevTokenVerifier, TokenVerifier};
pub use config::PrivateDataConfig;
pub use hub::Hub;

/// Starts the always-on Kafka consumer assigned at current end offsets.
pub async fn start_kafka_consumer(
    config: &PrivateDataConfig,
    hub: Arc<Hub>,
) -> Result<JoinHandle<()>, String> {
    ingest::start_consumer(config, hub).await
}
