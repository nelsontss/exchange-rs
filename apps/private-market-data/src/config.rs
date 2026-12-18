//! Environment-based configuration for the private market-data service.

use std::env;
use std::fmt;
use std::time::Duration;

use exchange_domain::SymbolSpecs;

/// Default HTTP/WebSocket listen address.
pub const DEFAULT_ADDR: &str = "127.0.0.1:8083";
/// Default Kafka bootstrap brokers.
pub const DEFAULT_KAFKA_BROKERS: &str = "127.0.0.1:9092";
/// Default private reports topic.
pub const DEFAULT_KAFKA_TOPIC: &str = "private.reports";
/// Default temporary symbol metadata.
pub const DEFAULT_SYMBOLS: &str = "BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001";
/// Default development token mapping (`token=participant,...`).
pub const DEFAULT_DEV_TOKENS: &str = "dev-token=dev";
/// Default WebSocket authentication timeout.
pub const DEFAULT_AUTH_TIMEOUT_SECONDS: u64 = 5;
/// Default idle WebSocket timeout.
pub const DEFAULT_IDLE_TIMEOUT_SECONDS: u64 = 60;
/// Default per-connection outbound queue capacity.
pub const DEFAULT_SLOW_QUEUE: usize = 256;

/// Private market-data service configuration.
#[derive(Clone)]
pub struct PrivateDataConfig {
    /// HTTP/WebSocket listen address (`PRIVATE_DATA_ADDR`).
    pub bind_addr: String,
    /// Kafka brokers (`PRIVATE_DATA_KAFKA_BROKERS`).
    pub kafka_brokers: String,
    /// Private reports topic (`PRIVATE_DATA_KAFKA_TOPIC`).
    pub kafka_topic: String,
    /// Temporary symbol metadata (`PRIVATE_DATA_SYMBOLS`).
    pub symbols: SymbolSpecs,
    /// Development token map (`PRIVATE_DATA_DEV_TOKENS`), raw `token=participant,...`.
    pub dev_tokens: String,
    /// Time allowed for the initial WebSocket auth frame.
    pub auth_timeout: Duration,
    /// Idle WebSocket timeout.
    pub idle_timeout: Duration,
    /// Per-connection outbound queue bound.
    pub slow_queue: usize,
}

impl fmt::Debug for PrivateDataConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrivateDataConfig")
            .field("bind_addr", &self.bind_addr)
            .field("kafka_brokers", &self.kafka_brokers)
            .field("kafka_topic", &self.kafka_topic)
            .field("symbols", &self.symbols)
            .field("dev_tokens", &"<redacted>")
            .field("auth_timeout", &self.auth_timeout)
            .field("idle_timeout", &self.idle_timeout)
            .field("slow_queue", &self.slow_queue)
            .finish()
    }
}

impl PrivateDataConfig {
    /// Loads configuration from environment variables with local-dev defaults.
    pub fn from_env() -> Result<Self, String> {
        let bind_addr = env_string("PRIVATE_DATA_ADDR", DEFAULT_ADDR);
        let kafka_brokers = env_string("PRIVATE_DATA_KAFKA_BROKERS", DEFAULT_KAFKA_BROKERS);
        let kafka_topic = env_string("PRIVATE_DATA_KAFKA_TOPIC", DEFAULT_KAFKA_TOPIC);
        let symbols_raw = env_string("PRIVATE_DATA_SYMBOLS", DEFAULT_SYMBOLS);
        let symbols = SymbolSpecs::parse(&symbols_raw)?;
        let dev_tokens = env_string("PRIVATE_DATA_DEV_TOKENS", DEFAULT_DEV_TOKENS);
        let auth_timeout_seconds = env_u64(
            "PRIVATE_DATA_AUTH_TIMEOUT_SECONDS",
            DEFAULT_AUTH_TIMEOUT_SECONDS,
        )?;
        let idle_timeout_seconds = env_u64(
            "PRIVATE_DATA_IDLE_TIMEOUT_SECONDS",
            DEFAULT_IDLE_TIMEOUT_SECONDS,
        )?;
        let slow_queue = env_usize("PRIVATE_DATA_SLOW_QUEUE", DEFAULT_SLOW_QUEUE)?;
        if auth_timeout_seconds == 0 {
            return Err("PRIVATE_DATA_AUTH_TIMEOUT_SECONDS must be positive".to_string());
        }
        if idle_timeout_seconds == 0 {
            return Err("PRIVATE_DATA_IDLE_TIMEOUT_SECONDS must be positive".to_string());
        }
        if slow_queue == 0 {
            return Err("PRIVATE_DATA_SLOW_QUEUE must be positive".to_string());
        }
        Ok(Self {
            bind_addr,
            kafka_brokers,
            kafka_topic,
            symbols,
            dev_tokens,
            auth_timeout: Duration::from_secs(auth_timeout_seconds),
            idle_timeout: Duration::from_secs(idle_timeout_seconds),
            slow_queue,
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
