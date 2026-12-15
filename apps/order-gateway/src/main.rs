use std::sync::Arc;

use order_gateway::{AppState, GatewayConfig, TonicPodClient, router};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let config = GatewayConfig::from_env()?;
    let pod = TonicPodClient::new(&config.pod_url, config.request_timeout)?;
    let state = AppState::new(
        Arc::new(pod),
        Arc::new(config.symbols),
        config.dev_participant,
    );
    let app = router(state);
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
