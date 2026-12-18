use std::sync::Arc;

use private_market_data::{DevTokenVerifier, Hub, PrivateDataConfig, router, start_kafka_consumer};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let config = PrivateDataConfig::from_env()?;
    let verifier = Arc::new(DevTokenVerifier::parse(&config.dev_tokens)?);
    let hub = Arc::new(Hub::new(&config));
    let consumer = start_kafka_consumer(&config, hub.clone()).await?;
    let app = router(hub, verifier);
    let listener = tokio::net::TcpListener::bind(&config.bind_addr).await?;
    let addr = listener.local_addr()?;
    tracing::info!(
        %addr,
        kafka_topic = %config.kafka_topic,
        "private-market-data listening"
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    consumer.abort();
    Ok(())
}
