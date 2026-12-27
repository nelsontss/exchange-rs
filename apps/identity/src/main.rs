use identity::{IdentityConfig, initialize, router};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    exchange_telemetry::start();
    let config = IdentityConfig::from_env()?;
    let state = initialize(config.clone()).await?;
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
    tracing::info!(
        %addr,
        issuer = %config.issuer,
        "identity service listening"
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
