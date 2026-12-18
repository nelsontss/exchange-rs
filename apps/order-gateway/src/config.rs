//! Environment-based configuration for the order gateway.

use std::env;
use std::time::Duration;

use exchange_domain::SymbolSpecs;

/// Default HTTP listen address (avoids Kafka UI on port 8080 in local dev).
pub const DEFAULT_GATEWAY_ADDR: &str = "127.0.0.1:8081";
/// Default single-pod gRPC endpoint.
pub const DEFAULT_POD_URL: &str = "http://127.0.0.1:50051";
/// Default identity JWKS endpoint.
pub const DEFAULT_JWKS_URL: &str = "http://127.0.0.1:8084/.well-known/jwks.json";
/// Default expected JWT issuer.
pub const DEFAULT_JWT_ISSUER: &str = "http://127.0.0.1:8084";
/// Default expected JWT audience.
pub const DEFAULT_JWT_AUDIENCE: &str = "exchange";
/// Default verifier clock-skew leeway.
pub const DEFAULT_JWT_LEEWAY_SECONDS: u64 = 30;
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
    /// Identity JWKS endpoint (`ORDER_GATEWAY_JWKS_URL`).
    pub jwks_url: String,
    /// Expected JWT issuer (`ORDER_GATEWAY_JWT_ISSUER`).
    pub jwt_issuer: String,
    /// Expected JWT audience (`ORDER_GATEWAY_JWT_AUDIENCE`).
    pub jwt_audience: String,
    /// JWT clock-skew leeway in seconds (`ORDER_GATEWAY_JWT_LEEWAY_SECONDS`).
    pub jwt_leeway_seconds: u64,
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
        let jwks_url = env_string("ORDER_GATEWAY_JWKS_URL", DEFAULT_JWKS_URL);
        let jwt_issuer = env_string("ORDER_GATEWAY_JWT_ISSUER", DEFAULT_JWT_ISSUER);
        let jwt_audience = env_string("ORDER_GATEWAY_JWT_AUDIENCE", DEFAULT_JWT_AUDIENCE);
        let jwt_leeway_seconds = env_u64(
            "ORDER_GATEWAY_JWT_LEEWAY_SECONDS",
            DEFAULT_JWT_LEEWAY_SECONDS,
        )?;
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
            jwks_url,
            jwt_issuer,
            jwt_audience,
            jwt_leeway_seconds,
            symbols,
            request_timeout: Duration::from_millis(timeout_ms),
        })
    }
}

fn env_string(name: &str, default: &str) -> String {
    env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_u64(name: &str, default: u64) -> Result<u64, String> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => value
            .parse::<u64>()
            .map_err(|error| format!("invalid {name}: {error}")),
        _ => Ok(default),
    }
}
