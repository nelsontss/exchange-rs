//! Authenticated live-only private reports WebSocket service.

mod api;
mod config;
mod hub;
mod ingest;
mod retention;
mod store;

use std::sync::Arc;

use tokio::task::JoinHandle;

pub use api::router;
pub use config::PrivateDataConfig;
pub use hub::Hub;
pub use retention::RetentionConfig;
pub use store::{OrderQueries, PrivateHistoryStore};

/// Starts the always-on Kafka consumer assigned at current end offsets.
pub async fn start_kafka_consumer(
    config: &PrivateDataConfig,
    hub: Arc<Hub>,
) -> Result<JoinHandle<()>, String> {
    ingest::start_consumer(config, hub).await
}

/// Starts the durable PostgreSQL history consumer for `private.reports`.
pub async fn start_history_consumer(
    config: &PrivateDataConfig,
    store: Arc<PrivateHistoryStore>,
) -> Result<JoinHandle<()>, String> {
    ingest::start_history_consumer(config, store).await
}
