//! Environment-based configuration for the public market-data service.

use std::env;
use std::time::Duration;

use crate::market::money::SymbolSpecs;

/// Default HTTP/WS listen address.
pub const DEFAULT_ADDR: &str = "127.0.0.1:8082";
/// Default engine-pod gRPC URL; only used for lazy snapshot seeding.
pub const DEFAULT_ENGINE_URL: &str = "http://127.0.0.1:50051";
/// Default Kafka bootstrap brokers.
pub const DEFAULT_KAFKA_BROKERS: &str = "127.0.0.1:9092";
/// Default public market events topic.
pub const DEFAULT_KAFKA_TOPIC: &str = "market.events";
/// Default temporary symbol specs.
pub const DEFAULT_SYMBOLS: &str = "BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001";
/// Default max subscriptions per WebSocket connection.
pub const DEFAULT_MAX_SUBSCRIPTIONS: usize = 100;
/// Default per-connection outbound queue capacity.
pub const DEFAULT_SLOW_QUEUE: usize = 256;
/// Default idle timeout for WebSocket connections.
pub const DEFAULT_IDLE_TIMEOUT_SECONDS: u64 = 60;
/// Default gRPC snapshot request timeout.
pub const DEFAULT_SNAPSHOT_TIMEOUT_MS: u64 = 5_000;

/// Market-data service configuration.
#[derive(Clone, Debug)]
pub struct MarketDataConfig {
    /// HTTP/WebSocket listen address (`MARKET_DATA_ADDR`).
    pub bind_addr: String,
    /// Engine-pod gRPC URL for lazy book snapshots (`MARKET_DATA_ENGINE_URL`).
    pub engine_url: String,
    /// Kafka brokers (`MARKET_DATA_KAFKA_BROKERS`).
    pub kafka_brokers: String,
    /// Public market events topic (`MARKET_DATA_KAFKA_TOPIC`).
    pub kafka_topic: String,
    /// Temporary symbol metadata (`MARKET_DATA_SYMBOLS`).
    pub symbols: SymbolSpecs,
    /// Maximum subscriptions per WS connection.
    pub max_subscriptions: usize,
    /// Per-connection outbound queue bound.
    pub slow_queue: usize,
    /// Idle WebSocket timeout.
    pub idle_timeout: Duration,
    /// gRPC snapshot request timeout.
    pub snapshot_timeout: Duration,
}

impl MarketDataConfig {
    /// Loads configuration from environment variables with local-dev defaults.
    pub fn from_env() -> Result<Self, String> {
        let bind_addr = env_string("MARKET_DATA_ADDR", DEFAULT_ADDR);
        let engine_url = env_string("MARKET_DATA_ENGINE_URL", DEFAULT_ENGINE_URL);
        let kafka_brokers = env_string("MARKET_DATA_KAFKA_BROKERS", DEFAULT_KAFKA_BROKERS);
        let kafka_topic = env_string("MARKET_DATA_KAFKA_TOPIC", DEFAULT_KAFKA_TOPIC);
        let symbols_raw = env_string("MARKET_DATA_SYMBOLS", DEFAULT_SYMBOLS);
        let symbols = SymbolSpecs::parse(&symbols_raw)?;
        let max_subscriptions =
            env_usize("MARKET_DATA_MAX_SUBSCRIPTIONS", DEFAULT_MAX_SUBSCRIPTIONS)?;
        let slow_queue = env_usize("MARKET_DATA_SLOW_QUEUE", DEFAULT_SLOW_QUEUE)?;
        let idle_timeout_seconds = env_u64(
            "MARKET_DATA_IDLE_TIMEOUT_SECONDS",
            DEFAULT_IDLE_TIMEOUT_SECONDS,
        )?;
        let snapshot_timeout_ms = env_u64(
            "MARKET_DATA_SNAPSHOT_TIMEOUT_MS",
            DEFAULT_SNAPSHOT_TIMEOUT_MS,
        )?;
        if max_subscriptions == 0 {
            return Err("MARKET_DATA_MAX_SUBSCRIPTIONS must be positive".to_string());
        }
        if slow_queue == 0 {
            return Err("MARKET_DATA_SLOW_QUEUE must be positive".to_string());
        }
        if idle_timeout_seconds == 0 {
            return Err("MARKET_DATA_IDLE_TIMEOUT_SECONDS must be positive".to_string());
        }
        if snapshot_timeout_ms == 0 {
            return Err("MARKET_DATA_SNAPSHOT_TIMEOUT_MS must be positive".to_string());
        }
        Ok(Self {
            bind_addr,
            engine_url,
            kafka_brokers,
            kafka_topic,
            symbols,
            max_subscriptions,
            slow_queue,
            idle_timeout: Duration::from_secs(idle_timeout_seconds),
            snapshot_timeout: Duration::from_millis(snapshot_timeout_ms),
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

fn env_usize(name: &str, default: usize) -> Result<usize, String> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => value
            .parse::<usize>()
            .map_err(|error| format!("invalid {name}: {error}")),
        _ => Ok(default),
    }
}
