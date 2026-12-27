use std::sync::Arc;

use exchange_auth::{JwksTokenVerifier, VerifierConfig};
use order_gateway::{AppState, GatewayConfig, TonicPodClient, router};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    exchange_telemetry::start();
    let config = GatewayConfig::from_env()?;
    let pod = TonicPodClient::new(&config.pod_url, config.request_timeout)?;
    let verifier = JwksTokenVerifier::new(
        config.jwks_url.clone(),
        VerifierConfig {
            issuer: config.jwt_issuer.clone(),
            audience: config.jwt_audience.clone(),
            leeway_secs: config.jwt_leeway_seconds,
        },
    )?;
    let state = AppState::new(Arc::new(pod), Arc::new(config.symbols), Arc::new(verifier));
    let app = router(state).layer(axum::middleware::map_request(
        |request: axum::extract::Request| async move {
            if request.uri().path() != "/v1/health" {
                exchange_telemetry::record();
            }
            request
        },
    ));
    let listener = tokio::net::TcpListener::bind(&config.bind_addr).await?;
    let addr = listener.local_addr()?;
    tracing::info!(%addr, pod_url = %config.pod_url, "order-gateway listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
