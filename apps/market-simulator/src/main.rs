use market_simulator::{SimulatorConfig, run};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .map_err(|_| std::io::Error::other("install rustls crypto provider"))?;
    tracing_subscriber::fmt::init();
    exchange_telemetry::start();
    let config = SimulatorConfig::from_env()?;
    run(config)
        .await
        .map_err(|error| std::io::Error::other(error).into())
}
