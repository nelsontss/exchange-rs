use std::sync::Arc;

use market_data::{
    Hub, MarketDataConfig, MarketHistoryStore, RetentionConfig, router, start_history_consumer,
    start_kafka_consumer,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    exchange_telemetry::start();
    let config = MarketDataConfig::from_env()?;
    let retention = RetentionConfig::from_env()?;
    let history = Arc::new(MarketHistoryStore::connect_and_migrate(&config.database_url).await?);
    let hub = Arc::new(Hub::new(&config)?);
    let consumer = start_kafka_consumer(&config, hub.clone()).await?;
    let history_consumer = start_history_consumer(&config, history.clone()).await?;
    let cleanup = retention
        .enabled()
        .then(|| tokio::spawn(history.clone().run_retention(retention)));
    let app = router(hub, history);
    let listener = tokio::net::TcpListener::bind(&config.bind_addr).await?;
    let addr = listener.local_addr()?;
    tracing::info!(%addr, engine_url = %config.engine_url, kafka_topic = %config.kafka_topic, "market-data listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    consumer.abort();
    history_consumer.abort();
    if let Some(cleanup) = cleanup {
        cleanup.abort();
    }
    Ok(())
}
