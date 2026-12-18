//! Environment-based configuration for the order gateway.

use std::env;
use std::time::Duration;

use exchange_domain::SymbolSpecs;

/// Default HTTP listen address (avoids Kafka UI on port 8080 in local dev).
pub const DEFAULT_GATEWAY_ADDR: &str = "127.0.0.1:8081";
/// Default single-pod gRPC endpoint.
pub const DEFAULT_POD_URL: &str = "http://127.0.0.1:50051";
/// Default dev participant when no `x-participant-id` header is supplied.
pub const DEFAULT_DEV_PARTICIPANT: &str = "dev";
/// Default temporary symbol specs matching the local dev pod symbols.
pub const DEFAULT_SYMBOLS: &str = "BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001";
/// Default per-command gRPC deadline.
pub const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 5_000;

/// Gateway runtime configuration.
#[derive(Clone, Debug)]
pub struct GatewayConfig {
    /// HTTP listen address (`ORDER_GATEWAY_ADDR`).
    pub bind_addr: String,
    /// Target engine pod gRPC URL (`ORDER_GATEWAY_POD_URL`).
    pub pod_url: String,
    /// Participant used when no dev header is provided.
    pub dev_participant: String,
    /// Temporary symbol tick/lot metadata until the control plane exists.
    pub symbols: SymbolSpecs,
    /// gRPC per-command deadline.
    pub request_timeout: Duration,
}

impl GatewayConfig {
    /// Loads configuration from environment variables with local-dev defaults.
    pub fn from_env() -> Result<Self, String> {
        let bind_addr = env::var("ORDER_GATEWAY_ADDR")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_GATEWAY_ADDR.to_string());
        let pod_url = env::var("ORDER_GATEWAY_POD_URL")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_POD_URL.to_string());
        let dev_participant = env::var("ORDER_GATEWAY_DEV_PARTICIPANT")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_DEV_PARTICIPANT.to_string());
        let symbols_raw = env::var("ORDER_GATEWAY_SYMBOLS")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_SYMBOLS.to_string());
        let symbols = SymbolSpecs::parse(&symbols_raw)?;
        let timeout_ms = match env::var("ORDER_GATEWAY_REQUEST_TIMEOUT_MS") {
            Ok(value) if !value.trim().is_empty() => value
                .parse::<u64>()
                .map_err(|error| format!("invalid ORDER_GATEWAY_REQUEST_TIMEOUT_MS: {error}"))?,
            _ => DEFAULT_REQUEST_TIMEOUT_MS,
        };
        if timeout_ms == 0 {
            return Err("ORDER_GATEWAY_REQUEST_TIMEOUT_MS must be positive".to_string());
        }

        Ok(Self {
            bind_addr,
            pod_url,
            dev_participant,
            symbols,
            request_timeout: Duration::from_millis(timeout_ms),
        })
    }
}
