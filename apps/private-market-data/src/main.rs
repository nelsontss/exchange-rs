use std::sync::Arc;

use exchange_auth::{JwksTokenVerifier, VerifierConfig};
use private_market_data::{Hub, PrivateDataConfig, router, start_kafka_consumer};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let config = PrivateDataConfig::from_env()?;
    let verifier = Arc::new(JwksTokenVerifier::new(
        config.jwks_url.clone(),
        VerifierConfig {
            issuer: config.jwt_issuer.clone(),
            audience: config.jwt_audience.clone(),
            leeway_secs: config.jwt_leeway_seconds,
        },
    )?);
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
