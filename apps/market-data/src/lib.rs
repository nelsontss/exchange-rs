//! Public market-data service: Kafka consumer, lazy L2 book projection, REST
//! snapshot endpoint, and live-only public WebSocket event stream.

mod api;
mod config;
mod engine;
mod hub;
mod ingest;
mod market;
mod retention;
mod store;

use std::sync::Arc;

use tokio::task::JoinHandle;

pub use api::router;
pub use config::MarketDataConfig;
pub use hub::Hub;
pub use retention::RetentionConfig;
pub use store::{MarketHistoryStore, TradeHistoryQueries};

/// Starts the always-on Kafka consumer assigned at current end offsets.
pub async fn start_kafka_consumer(
    config: &MarketDataConfig,
    hub: Arc<Hub>,
) -> Result<JoinHandle<()>, String> {
    ingest::start_consumer(config, hub).await
}

/// Starts the durable PostgreSQL history consumer for public `market.events`.
pub async fn start_history_consumer(
    config: &MarketDataConfig,
    store: Arc<MarketHistoryStore>,
) -> Result<JoinHandle<()>, String> {
    ingest::start_history_consumer(config, store).await
}
