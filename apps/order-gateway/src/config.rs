//! Environment-based configuration for the order gateway.

use std::env;
use std::time::Duration;

use crate::money::SymbolSpecs;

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
/// Default shared Redis/Valkey URL.
pub const DEFAULT_RATE_LIMIT_REDIS_URL: &str = "redis://127.0.0.1:6379";
/// Default participant rate-limit refill rate.
pub const DEFAULT_RATE_LIMIT_PER_SECOND: u32 = 50;
/// Default participant burst capacity.
pub const DEFAULT_RATE_LIMIT_BURST: u16 = 100;
/// Default Redis command timeout for rate-limit checks.
pub const DEFAULT_RATE_LIMIT_TIMEOUT_MS: u64 = 200;
/// Fail-open default when the rate-limit store is unavailable.
pub const DEFAULT_RATE_LIMIT_FAIL_OPEN: bool = true;

/// Redis-backed GCRA rate-limit configuration.
#[derive(Clone, Debug)]
pub struct RateLimitConfig {
    /// Redis/Valkey URL (`ORDER_GATEWAY_RATE_LIMIT_REDIS_URL`).
    pub redis_url: String,
    /// Allowed requests per second per participant.
    pub per_second: u32,
    /// Burst capacity (`u16` because the middleware API uses `u16`).
    pub burst: u16,
    /// Per-check Redis command timeout.
    pub timeout: Duration,
    /// Allow requests when Redis is unavailable.
    pub fail_open: bool,
}

impl RateLimitConfig {
    /// Spacing between granted requests; clamped to the middleware's 1ms minimum.
    pub fn emission_interval(&self) -> Duration {
        Duration::from_millis(u64::from(1000 / self.per_second))
    }
}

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
    /// Shared Redis rate-limit configuration.
    pub rate_limit: RateLimitConfig,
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
        let rate_limit = RateLimitConfig {
            redis_url: env::var("ORDER_GATEWAY_RATE_LIMIT_REDIS_URL")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_RATE_LIMIT_REDIS_URL.to_string()),
            per_second: env_u32(
                "ORDER_GATEWAY_RATE_LIMIT_PER_SECOND",
                DEFAULT_RATE_LIMIT_PER_SECOND,
            )?,
            burst: env_u16("ORDER_GATEWAY_RATE_LIMIT_BURST", DEFAULT_RATE_LIMIT_BURST)?,
            timeout: Duration::from_millis(env_u64(
                "ORDER_GATEWAY_RATE_LIMIT_TIMEOUT_MS",
                DEFAULT_RATE_LIMIT_TIMEOUT_MS,
            )?),
            fail_open: env_bool(
                "ORDER_GATEWAY_RATE_LIMIT_FAIL_OPEN",
                DEFAULT_RATE_LIMIT_FAIL_OPEN,
            )?,
        };
        if rate_limit.per_second == 0 || rate_limit.per_second > 1000 {
            return Err(
                "ORDER_GATEWAY_RATE_LIMIT_PER_SECOND must be between 1 and 1000".to_string(),
            );
        }
        if rate_limit.burst == 0 {
            return Err("ORDER_GATEWAY_RATE_LIMIT_BURST must be positive".to_string());
        }
        if rate_limit.timeout.is_zero() {
            return Err("ORDER_GATEWAY_RATE_LIMIT_TIMEOUT_MS must be positive".to_string());
        }

        Ok(Self {
            bind_addr,
            pod_url,
            dev_participant,
            symbols,
            request_timeout: Duration::from_millis(timeout_ms),
            rate_limit,
        })
    }
}

fn env_u32(name: &str, default: u32) -> Result<u32, String> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => value
            .parse::<u32>()
            .map_err(|error| format!("invalid {name}: {error}")),
        _ => Ok(default),
    }
}

fn env_u16(name: &str, default: u16) -> Result<u16, String> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => value
            .parse::<u16>()
            .map_err(|error| format!("invalid {name}: {error}")),
        _ => Ok(default),
    }
}

fn env_u64(name: &str, default: u64) -> Result<u64, String> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => value
            .parse::<u64>()
            .map_err(|error| format!("invalid {name}: {error}")),
        _ => Ok(default),
    }
}

fn env_bool(name: &str, default: bool) -> Result<bool, String> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => match value.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Ok(true),
            "false" | "0" | "no" => Ok(false),
            _ => Err(format!(
                "invalid {name}: expected true/false, got `{value}`"
            )),
        },
        _ => Ok(default),
    }
}
