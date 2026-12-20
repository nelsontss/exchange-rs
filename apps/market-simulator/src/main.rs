use market_simulator::{SimulatorConfig, run};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let config = SimulatorConfig::from_env()?;
    run(config)
        .await
        .map_err(|error| std::io::Error::other(error).into())
}
