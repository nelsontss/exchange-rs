//! Shared quote book, synthetic reference process, and venue quote snapshots.

use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Instant;

use crate::config::MarketConfig;
use crate::rng::Rng;

/// External venue providing a quote stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Venue {
    Binance,
    Coinbase,
}

impl Venue {
    /// Short venue name used in logs and role names.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Binance => "binance",
            Self::Coinbase => "coinbase",
        }
    }
}

/// Best bid/ask quote in integer ticks.
#[derive(Clone, Copy, Debug)]
pub struct Quote {
    /// Best bid in ticks.
    pub bid_ticks: i64,
    /// Best ask in ticks.
    pub ask_ticks: i64,
    /// Time the quote was received or updated.
    pub updated_at: Instant,
}

impl Quote {
    /// Builds a quote timestamped now.
    pub fn new(bid_ticks: i64, ask_ticks: i64) -> Self {
        Self {
            bid_ticks,
            ask_ticks,
            updated_at: Instant::now(),
        }
    }

    /// Builds a quote with an explicit timestamp (used by tests).
    #[cfg(test)]
    pub fn at(bid_ticks: i64, ask_ticks: i64, updated_at: Instant) -> Self {
        Self {
            bid_ticks,
            ask_ticks,
            updated_at,
        }
    }

    /// Returns true when the quote is no older than `max_age`.
    pub fn is_fresh(&self, now: Instant, max_age: std::time::Duration) -> bool {
        now.saturating_duration_since(self.updated_at) <= max_age
    }

    /// Mid price in ticks.
    pub fn mid_ticks(&self) -> i64 {
        self.bid_ticks + (self.ask_ticks - self.bid_ticks) / 2
    }
}

#[derive(Clone, Copy, Debug)]
struct SyntheticQuote {
    price_ticks: i64,
    updated_at: Instant,
}

/// Thread-safe latest quotes from external venues and the synthetic fallback.
pub struct QuoteBook {
    binance: RwLock<HashMap<String, Quote>>,
    coinbase: RwLock<HashMap<String, Quote>>,
    synthetic: RwLock<HashMap<String, SyntheticQuote>>,
}

impl QuoteBook {
    /// Creates an empty quote book.
    pub fn new() -> Self {
        Self {
            binance: RwLock::new(HashMap::new()),
            coinbase: RwLock::new(HashMap::new()),
            synthetic: RwLock::new(HashMap::new()),
        }
    }

    /// Stores a venue quote for a local symbol.
    pub fn set_venue(&self, venue: Venue, symbol: &str, quote: Quote) {
        let map = match venue {
            Venue::Binance => &self.binance,
            Venue::Coinbase => &self.coinbase,
        };
        map.write()
            .expect("venue quotes lock")
            .insert(symbol.to_string(), quote);
    }

    /// Returns a fresh quote for one venue/symbol.
    pub fn fresh_venue_quote(
        &self,
        venue: Venue,
        symbol: &str,
        now: Instant,
        max_age: std::time::Duration,
    ) -> Option<Quote> {
        let map = match venue {
            Venue::Binance => &self.binance,
            Venue::Coinbase => &self.coinbase,
        };
        map.read()
            .expect("venue quotes lock")
            .get(symbol)
            .copied()
            .filter(|quote| quote.is_fresh(now, max_age))
    }

    /// Stores the latest synthetic reference price.
    pub fn set_synthetic(&self, symbol: &str, price_ticks: i64, updated_at: Instant) {
        self.synthetic
            .write()
            .expect("synthetic quotes lock")
            .insert(
                symbol.to_string(),
                SyntheticQuote {
                    price_ticks,
                    updated_at,
                },
            );
    }

    /// Returns the synthetic reference if fresh.
    pub fn fresh_synthetic(
        &self,
        symbol: &str,
        now: Instant,
        max_age: std::time::Duration,
    ) -> Option<i64> {
        self.synthetic
            .read()
            .expect("synthetic quotes lock")
            .get(symbol)
            .filter(|quote| now.saturating_duration_since(quote.updated_at) <= max_age)
            .map(|quote| quote.price_ticks)
    }

    /// Composite reference price: average fresh venue mids, else synthetic fallback.
    pub fn reference_price(
        &self,
        symbol: &str,
        now: Instant,
        max_age: std::time::Duration,
        allow_synthetic: bool,
    ) -> Option<i64> {
        let mut mids = Vec::new();
        for venue in [Venue::Binance, Venue::Coinbase] {
            if let Some(quote) = self.fresh_venue_quote(venue, symbol, now, max_age) {
                mids.push(quote.mid_ticks());
            }
        }
        if !mids.is_empty() {
            return Some(mids.iter().sum::<i64>() / mids.len() as i64);
        }
        if allow_synthetic {
            self.fresh_synthetic(symbol, now, max_age)
        } else {
            None
        }
    }
}

impl Default for QuoteBook {
    fn default() -> Self {
        Self::new()
    }
}

/// Synthetic mean-reverting reference price process for one market.
#[derive(Clone, Debug)]
pub struct SyntheticProcess {
    symbol: String,
    anchor_ticks: i64,
    current_ticks: i64,
    rng: Rng,
}

impl SyntheticProcess {
    /// Creates a process anchored at the market's initial price.
    pub fn new(market: &MarketConfig, seed: u64) -> Self {
        Self {
            symbol: market.symbol.clone(),
            anchor_ticks: market.anchor_ticks,
            current_ticks: market.anchor_ticks,
            rng: Rng::new(seed),
        }
    }

    /// Local symbol.
    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    /// Current reference price in ticks.
    pub fn current_ticks(&self) -> i64 {
        self.current_ticks
    }

    fn min_ticks(&self) -> i64 {
        (self.anchor_ticks / 4).max(1)
    }

    fn max_ticks(&self) -> i64 {
        let upper = (self.anchor_ticks as i128 * 5) / 4;
        i64::try_from(upper.max(1)).unwrap_or(i64::MAX)
    }

    /// Advances one synthetic tick and returns the new reference price.
    pub fn step(&mut self, volatility_bps: u64) -> i64 {
        let product = (self.current_ticks.max(0) as u128) * (volatility_bps as u128);
        let magnitude = (product / 10_000).max(1).min(i64::MAX as u128) as u64;
        let step = (self.rng.below(magnitude) + 1) as i64;
        let direction = if self.rng.bool() { 1 } else { -1 };
        let reversion = (self.anchor_ticks - self.current_ticks) / 100;
        self.current_ticks = self
            .current_ticks
            .saturating_add(direction * step)
            .saturating_add(reversion);
        self.current_ticks = self.current_ticks.clamp(self.min_ticks(), self.max_ticks());
        self.current_ticks
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decimal::TickGrid;
    use exchange_domain::SymbolSpec;
    use std::time::Duration;

    fn market() -> MarketConfig {
        MarketConfig {
            symbol: "BTC-USD".to_string(),
            spec: SymbolSpec::from_strings("0.01", "0.0001").expect("spec"),
            tick_grid: TickGrid::parse("0.01").expect("grid"),
            anchor_ticks: 6_000_000,
            binance_symbol: "BTCUSDT".to_string(),
            coinbase_symbol: "BTC-USD".to_string(),
        }
    }

    #[test]
    fn synthetic_process_is_deterministic_bounded_and_positive() {
        let mut first = SyntheticProcess::new(&market(), 42);
        let mut second = SyntheticProcess::new(&market(), 42);
        let mut last = first.current_ticks();
        for _ in 0..500 {
            let a = first.step(5);
            let b = second.step(5);
            assert_eq!(a, b);
            assert!(a > 0);
            assert!(a >= first.min_ticks() && a <= first.max_ticks());
            let magnitude = ((last as u128 * 5 / 10_000).max(1)) as i64;
            let reversion = (first.anchor_ticks - last).abs() / 100;
            assert!((a - last).abs() <= magnitude + reversion + 1);
            last = a;
        }
    }

    #[test]
    fn reference_prefers_fresh_venues_and_falls_back_to_synthetic() {
        let book = QuoteBook::new();
        let now = Instant::now();
        let age = Duration::from_secs(5);
        assert_eq!(book.reference_price("BTC-USD", now, age, true), None);
        book.set_synthetic("BTC-USD", 100, now);
        assert_eq!(book.reference_price("BTC-USD", now, age, true), Some(100));
        assert_eq!(book.reference_price("BTC-USD", now, age, false), None);

        let expires = now - Duration::from_secs(10);
        book.set_venue(Venue::Binance, "BTC-USD", Quote::at(99, 101, expires));
        assert_eq!(book.reference_price("BTC-USD", now, age, true), Some(100));

        book.set_venue(Venue::Binance, "BTC-USD", Quote::at(99, 101, now));
        book.set_venue(Venue::Coinbase, "BTC-USD", Quote::at(109, 111, now));
        assert_eq!(book.reference_price("BTC-USD", now, age, true), Some(105));
    }
}
