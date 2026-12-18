//! Public market-data service: Kafka consumer, lazy L2 book projection, REST
//! snapshot endpoint, and live-only public WebSocket event stream.

mod api;
mod config;
mod engine;
mod hub;
mod ingest;
mod market;

use std::sync::Arc;

use tokio::task::JoinHandle;

pub use api::router;
pub use config::MarketDataConfig;
pub use hub::Hub;

/// Starts the always-on Kafka consumer assigned at current end offsets.
pub async fn start_kafka_consumer(
    config: &MarketDataConfig,
    hub: Arc<Hub>,
) -> Result<JoinHandle<()>, String> {
    ingest::start_consumer(config, hub).await
}
