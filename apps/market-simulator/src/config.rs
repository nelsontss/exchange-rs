//! Environment-based configuration for the market simulator.

use std::collections::{HashMap, HashSet};
use std::env;
use std::fmt;
use std::time::Duration;

use exchange_domain::SymbolSpec;

use crate::decimal::TickGrid;

/// Default identity base URL.
pub const DEFAULT_IDENTITY_URL: &str = "http://127.0.0.1:8084";
/// Default order gateway base URL.
pub const DEFAULT_GATEWAY_URL: &str = "http://127.0.0.1:8081";
/// Default private market-data WebSocket URL.
pub const DEFAULT_PRIVATE_WS_URL: &str = "ws://127.0.0.1:8083/v1/ws/private";
/// Default Binance public WebSocket base URL.
pub const DEFAULT_BINANCE_WS_URL: &str = "wss://stream.binance.com:9443";
/// Default Coinbase public WebSocket URL.
pub const DEFAULT_COINBASE_WS_URL: &str = "wss://ws-feed.exchange.coinbase.com";
/// Default markets: `SYMBOL:ANCHOR:TICK:LOT`.
pub const DEFAULT_MARKETS: &str = "BTC-USD:60000.00:0.01:0.0001,ETH-USD:3000.00:0.01:0.0001";
/// Default Binance venue client.
pub const DEFAULT_BINANCE_CLIENT: &str = "sim_binance:sim-binance-secret";
/// Default Coinbase venue client.
pub const DEFAULT_COINBASE_CLIENT: &str = "sim_coinbase:sim-coinbase-secret";
/// Default spread-capture clients.
pub const DEFAULT_SPREAD_CLIENTS: &str =
    "sim_spread_1:sim-spread-1-secret,sim_spread_2:sim-spread-2-secret";
/// Default flow/taker clients.
pub const DEFAULT_FLOW_CLIENTS: &str = "sim_flow_1:sim-flow-1-secret";
/// Default feed mode.
pub const DEFAULT_FEED_MODE: &str = "hybrid";

/// How the simulator gets reference prices.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FeedMode {
    /// Use fresh external quotes, falling back to synthetic prices.
    Hybrid,
    /// Use external Binance/Coinbase feeds only; skip quotes when stale.
    External,
    /// Use only the synthetic reference process; venue bots are disabled.
    Synthetic,
}

impl FeedMode {
    fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "hybrid" => Ok(Self::Hybrid),
            "external" => Ok(Self::External),
            "synthetic" => Ok(Self::Synthetic),
            other => Err(format!(
                "invalid MARKET_SIM_FEED_MODE `{other}`; expected hybrid, external or synthetic"
            )),
        }
    }

    /// Whether the synthetic process can be used as a fallback reference.
    pub const fn allows_synthetic(self) -> bool {
        !matches!(self, Self::External)
    }

    /// Whether external venue feeds and venue bots are started.
    pub const fn uses_external(self) -> bool {
        !matches!(self, Self::Synthetic)
    }
}

/// OAuth client credentials (`client_id:client_secret`).
#[derive(Clone)]
pub struct ClientCredentials {
    /// OAuth client id.
    pub client_id: String,
    /// OAuth client secret.
    pub client_secret: String,
}

impl fmt::Debug for ClientCredentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClientCredentials")
            .field("client_id", &self.client_id)
            .field("client_secret", &"<redacted>")
            .finish()
    }
}

impl ClientCredentials {
    /// Parses `client_id:client_secret`.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let raw = raw.trim();
        let (client_id, client_secret) = raw
            .split_once(':')
            .ok_or_else(|| "expected client_id:client_secret".to_string())?;
        let client_id = client_id.trim();
        let client_secret = client_secret.trim();
        if client_id.is_empty() || client_secret.is_empty() {
            return Err("client_id and client_secret must be non-empty".to_string());
        }
        Ok(Self {
            client_id: client_id.to_string(),
            client_secret: client_secret.to_string(),
        })
    }
}

/// One configured simulator market.
#[derive(Clone, Debug)]
pub struct MarketConfig {
    /// Local exchange symbol (e.g. `BTC-USD`).
    pub symbol: String,
    /// Symbol spec for tick/lot formatting.
    pub spec: SymbolSpec,
    /// Exact tick grid used to round external decimals.
    pub tick_grid: TickGrid,
    /// Initial synthetic anchor price in ticks.
    pub anchor_ticks: i64,
    /// Binance feed symbol (e.g. `BTCUSDT`).
    pub binance_symbol: String,
    /// Coinbase feed symbol (e.g. `BTC-USD`).
    pub coinbase_symbol: String,
}

/// Simulator runtime configuration.
#[derive(Clone, Debug)]
pub struct SimulatorConfig {
    pub identity_url: String,
    pub gateway_url: String,
    pub private_ws_url: Option<String>,
    pub feed_mode: FeedMode,
    pub markets: Vec<MarketConfig>,
    pub binance_ws_url: String,
    pub coinbase_ws_url: String,
    pub binance_client: Option<ClientCredentials>,
    pub coinbase_client: Option<ClientCredentials>,
    pub spread_clients: Vec<ClientCredentials>,
    pub flow_clients: Vec<ClientCredentials>,
    pub tick_ms: u64,
    pub flow_ms: u64,
    pub reprice_ms: u64,
    pub quote_stale_ms: u64,
    pub max_order_age_ms: u64,
    pub reprice_ticks: i64,
    pub venue_order_lots: u64,
    pub spread_levels: usize,
    pub spread_half_spread_ticks: i64,
    pub spread_level_spacing_ticks: i64,
    pub spread_order_lots: u64,
    pub flow_order_lots: u64,
    pub volatility_bps: u64,
    pub seed: Option<u64>,
    pub http_timeout_ms: u64,
}

impl SimulatorConfig {
    /// Loads configuration from `MARKET_SIM_*` environment variables.
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|name| env::var(name).ok())
    }

    /// Loads configuration from a lookup closure (used by tests).
    pub fn from_lookup<F>(lookup: F) -> Result<Self, String>
    where
        F: Fn(&str) -> Option<String>,
    {
        let get = |name: &str| {
            lookup(name)
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let identity_url =
            get("MARKET_SIM_IDENTITY_URL").unwrap_or_else(|| DEFAULT_IDENTITY_URL.to_string());
        let gateway_url =
            get("MARKET_SIM_GATEWAY_URL").unwrap_or_else(|| DEFAULT_GATEWAY_URL.to_string());
        let private_ws_url = match get("MARKET_SIM_PRIVATE_WS_URL") {
            Some(value)
                if value.eq_ignore_ascii_case("off") || value.eq_ignore_ascii_case("none") =>
            {
                None
            }
            Some(value) => Some(value),
            None => Some(DEFAULT_PRIVATE_WS_URL.to_string()),
        };
        let feed_mode = FeedMode::parse(
            &get("MARKET_SIM_FEED_MODE").unwrap_or_else(|| DEFAULT_FEED_MODE.to_string()),
        )?;
        let binance_ws_url =
            get("MARKET_SIM_BINANCE_WS_URL").unwrap_or_else(|| DEFAULT_BINANCE_WS_URL.to_string());
        let coinbase_ws_url = get("MARKET_SIM_COINBASE_WS_URL")
            .unwrap_or_else(|| DEFAULT_COINBASE_WS_URL.to_string());
        let binance_client = parse_optional_client(
            "MARKET_SIM_BINANCE_CLIENT",
            get("MARKET_SIM_BINANCE_CLIENT").as_deref(),
            DEFAULT_BINANCE_CLIENT,
        )?;
        let coinbase_client = parse_optional_client(
            "MARKET_SIM_COINBASE_CLIENT",
            get("MARKET_SIM_COINBASE_CLIENT").as_deref(),
            DEFAULT_COINBASE_CLIENT,
        )?;
        let spread_clients = parse_clients(
            get("MARKET_SIM_SPREAD_CLIENTS")
                .as_deref()
                .unwrap_or(DEFAULT_SPREAD_CLIENTS),
        )?;
        let flow_clients = parse_clients(
            get("MARKET_SIM_FLOW_CLIENTS")
                .as_deref()
                .unwrap_or(DEFAULT_FLOW_CLIENTS),
        )?;
        let binance_symbols = parse_symbol_map(get("MARKET_SIM_BINANCE_SYMBOLS").as_deref())?;
        let coinbase_symbols = parse_symbol_map(get("MARKET_SIM_COINBASE_SYMBOLS").as_deref())?;
        let markets = parse_markets(
            get("MARKET_SIM_MARKETS")
                .as_deref()
                .unwrap_or(DEFAULT_MARKETS),
            &binance_symbols,
            &coinbase_symbols,
        )?;
        let tick_ms = parse_u64(&get, "MARKET_SIM_TICK_MS", 1000, 1)?;
        let flow_ms = parse_u64(&get, "MARKET_SIM_FLOW_MS", 800, 1)?;
        let reprice_ms = parse_u64(&get, "MARKET_SIM_REPRICE_MS", 500, 1)?;
        let quote_stale_ms = parse_u64(&get, "MARKET_SIM_QUOTE_STALE_MS", 5000, 1)?;
        let max_order_age_ms = parse_u64(&get, "MARKET_SIM_MAX_ORDER_AGE_MS", 5000, 100)?;
        let reprice_ticks = parse_i64(&get, "MARKET_SIM_REPRICE_TICKS", 1, 1)?;
        let venue_order_lots = parse_u64(&get, "MARKET_SIM_VENUE_LOTS", 1000, 1)?;
        let spread_levels = parse_u64(&get, "MARKET_SIM_SPREAD_LEVELS", 3, 1)? as usize;
        let spread_half_spread_ticks = parse_i64(&get, "MARKET_SIM_SPREAD_TICKS", 10, 1)?;
        let spread_level_spacing_ticks =
            parse_i64(&get, "MARKET_SIM_SPREAD_LEVEL_SPACING_TICKS", 10, 1)?;
        let spread_order_lots = parse_u64(&get, "MARKET_SIM_SPREAD_LOTS", 500, 1)?;
        let flow_order_lots = parse_u64(&get, "MARKET_SIM_FLOW_LOTS", 500, 1)?;
        let volatility_bps = parse_u64(&get, "MARKET_SIM_VOLATILITY_BPS", 1, 1)?;
        let seed = match get("MARKET_SIM_SEED") {
            Some(raw) => Some(
                raw.parse::<u64>()
                    .map_err(|error| format!("invalid MARKET_SIM_SEED: {error}"))?,
            ),
            None => None,
        };
        let http_timeout_ms = parse_u64(&get, "MARKET_SIM_HTTP_TIMEOUT_MS", 5000, 1)?;
        Ok(Self {
            identity_url,
            gateway_url,
            private_ws_url,
            feed_mode,
            markets,
            binance_ws_url,
            coinbase_ws_url,
            binance_client,
            coinbase_client,
            spread_clients,
            flow_clients,
            tick_ms,
            flow_ms,
            reprice_ms,
            quote_stale_ms,
            max_order_age_ms,
            reprice_ticks,
            venue_order_lots,
            spread_levels,
            spread_half_spread_ticks,
            spread_level_spacing_ticks,
            spread_order_lots,
            flow_order_lots,
            volatility_bps,
            seed,
            http_timeout_ms,
        })
    }

    /// Finds a market config by local symbol.
    pub fn market(&self, symbol: &str) -> Option<&MarketConfig> {
        self.markets.iter().find(|market| market.symbol == symbol)
    }
}

fn parse_u64<F>(get: &F, name: &str, default: u64, min: u64) -> Result<u64, String>
where
    F: Fn(&str) -> Option<String>,
{
    let value = match get(name) {
        Some(raw) => raw
            .parse::<u64>()
            .map_err(|error| format!("invalid {name}: {error}"))?,
        None => default,
    };
    if value < min {
        return Err(format!("{name} must be >= {min}"));
    }
    Ok(value)
}

fn parse_i64<F>(get: &F, name: &str, default: i64, min: i64) -> Result<i64, String>
where
    F: Fn(&str) -> Option<String>,
{
    let value = match get(name) {
        Some(raw) => raw
            .parse::<i64>()
            .map_err(|error| format!("invalid {name}: {error}"))?,
        None => default,
    };
    if value < min {
        return Err(format!("{name} must be >= {min}"));
    }
    Ok(value)
}

fn parse_clients(raw: &str) -> Result<Vec<ClientCredentials>, String> {
    let mut clients = Vec::new();
    let mut ids = HashSet::new();
    for (index, entry) in raw
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .enumerate()
    {
        let credentials = ClientCredentials::parse(entry)
            .map_err(|error| format!("invalid client entry {}: {error}", index + 1))?;
        if !ids.insert(credentials.client_id.clone()) {
            return Err(format!("duplicate client_id `{}`", credentials.client_id));
        }
        clients.push(credentials);
    }
    if clients.is_empty() {
        return Err("at least one client is required".to_string());
    }
    Ok(clients)
}

fn parse_optional_client(
    name: &str,
    raw: Option<&str>,
    default: &str,
) -> Result<Option<ClientCredentials>, String> {
    let raw = raw.unwrap_or(default);
    if raw.eq_ignore_ascii_case("off") || raw.eq_ignore_ascii_case("none") {
        return Ok(None);
    }
    ClientCredentials::parse(raw)
        .map(Some)
        .map_err(|error| format!("invalid {name}: {error}"))
}

fn parse_symbol_map(raw: Option<&str>) -> Result<HashMap<String, String>, String> {
    let mut map = HashMap::new();
    let Some(raw) = raw else {
        return Ok(map);
    };
    for entry in raw
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
    {
        let (local, venue) = entry
            .split_once('=')
            .ok_or_else(|| format!("invalid symbol mapping `{entry}`; expected LOCAL=VENUE"))?;
        let local = local.trim();
        let venue = venue.trim();
        if local.is_empty() || venue.is_empty() {
            return Err(format!("invalid symbol mapping `{entry}`"));
        }
        map.insert(local.to_string(), venue.to_string());
    }
    Ok(map)
}

fn parse_markets(
    raw: &str,
    binance_symbols: &HashMap<String, String>,
    coinbase_symbols: &HashMap<String, String>,
) -> Result<Vec<MarketConfig>, String> {
    let mut markets = Vec::new();
    let mut symbols = HashSet::new();
    for (index, entry) in raw
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .enumerate()
    {
        let parts: Vec<&str> = entry.split(':').collect();
        if parts.len() != 4 {
            return Err(format!(
                "invalid MARKET_SIM_MARKETS entry {}: expected SYMBOL:ANCHOR:TICK:LOT",
                index + 1
            ));
        }
        let symbol = parts[0].trim();
        let anchor = parts[1].trim();
        let tick = parts[2].trim();
        let lot = parts[3].trim();
        if symbol.is_empty() || !symbols.insert(symbol.to_string()) {
            return Err(format!("invalid or duplicate market symbol `{symbol}`"));
        }
        let spec = SymbolSpec::from_strings(tick, lot)
            .map_err(|error| format!("invalid market spec for `{symbol}`: {error}"))?;
        let tick_grid = TickGrid::parse(tick)
            .map_err(|error| format!("invalid tick for `{symbol}`: {error}"))?;
        let anchor_ticks = spec
            .price_to_ticks(anchor)
            .map_err(|error| format!("invalid anchor for `{symbol}`: {error}"))?;
        if anchor_ticks <= 0 {
            return Err(format!("anchor for `{symbol}` must be positive"));
        }
        let binance_symbol = binance_symbols
            .get(symbol)
            .cloned()
            .unwrap_or_else(|| default_binance_symbol(symbol));
        let coinbase_symbol = coinbase_symbols
            .get(symbol)
            .cloned()
            .unwrap_or_else(|| symbol.to_string());
        markets.push(MarketConfig {
            symbol: symbol.to_string(),
            spec,
            tick_grid,
            anchor_ticks,
            binance_symbol,
            coinbase_symbol,
        });
    }
    if markets.is_empty() {
        return Err("at least one market is required".to_string());
    }
    Ok(markets)
}

fn default_binance_symbol(local: &str) -> String {
    if let Some(base) = local.strip_suffix("-USD") {
        format!("{base}USDT")
    } else {
        local.replace('-', "")
    }
}

/// Generates a random seed when config did not specify one.
pub fn random_seed() -> Result<u64, String> {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).map_err(|error| format!("read OS randomness: {error}"))?;
    Ok(u64::from_le_bytes(bytes))
}

/// Converts milliseconds to a duration.
pub fn millis(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_default_config_and_redacts_secrets() {
        let config = SimulatorConfig::from_lookup(|_| None).expect("config");
        assert_eq!(config.markets.len(), 2);
        assert_eq!(config.markets[0].symbol, "BTC-USD");
        assert_eq!(config.markets[0].binance_symbol, "BTCUSDT");
        assert_eq!(config.markets[0].coinbase_symbol, "BTC-USD");
        assert_eq!(config.markets[0].anchor_ticks, 6_000_000);
        assert_eq!(config.feed_mode, FeedMode::Hybrid);
        let debug = format!("{config:?}");
        assert!(!debug.contains("sim-binance-secret"));
        assert!(!debug.contains("sim-spread-1-secret"));
    }

    #[test]
    fn parses_overrides_and_rejects_invalid_values() {
        let config = SimulatorConfig::from_lookup(|name| match name {
            "MARKET_SIM_MARKETS" => Some("SOL-USD:150.00:0.01:0.001".to_string()),
            "MARKET_SIM_FEED_MODE" => Some("synthetic".to_string()),
            "MARKET_SIM_BINANCE_SYMBOLS" => Some("SOL-USD=SOLUSDT".to_string()),
            "MARKET_SIM_BINANCE_CLIENT" => Some("off".to_string()),
            _ => None,
        })
        .expect("config");
        assert_eq!(config.feed_mode, FeedMode::Synthetic);
        assert!(config.binance_client.is_none());
        assert_eq!(config.markets[0].binance_symbol, "SOLUSDT");
        assert_eq!(config.markets[0].anchor_ticks, 15_000);

        assert!(
            SimulatorConfig::from_lookup(|name| match name {
                "MARKET_SIM_MARKETS" => Some("BAD".to_string()),
                _ => None,
            })
            .is_err()
        );
        assert!(
            SimulatorConfig::from_lookup(|name| match name {
                "MARKET_SIM_FEED_MODE" => Some("bogus".to_string()),
                _ => None,
            })
            .is_err()
        );
        assert!(
            SimulatorConfig::from_lookup(|name| match name {
                "MARKET_SIM_SPREAD_CLIENTS" => Some("id:secret,id:other".to_string()),
                _ => None,
            })
            .is_err()
        );
    }
}
