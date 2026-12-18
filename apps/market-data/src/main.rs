use std::sync::Arc;

use market_data::{Hub, MarketDataConfig, router, start_kafka_consumer};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let config = MarketDataConfig::from_env()?;
    let hub = Arc::new(Hub::new(&config)?);
    let consumer = start_kafka_consumer(&config, hub.clone()).await?;
    let app = router(hub);
    let listener = tokio::net::TcpListener::bind(&config.bind_addr).await?;
    let addr = listener.local_addr()?;
    tracing::info!(%addr, engine_url = %config.engine_url, kafka_topic = %config.kafka_topic, "market-data listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    consumer.abort();
    Ok(())
}
