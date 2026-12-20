//! Public Binance and Coinbase best bid/ask WebSocket feeds.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use crate::client::Stats;
use crate::config::{MarketConfig, SimulatorConfig};
use crate::market::{Quote, QuoteBook, Venue};

const INITIAL_BACKOFF_MS: u64 = 1000;
const MAX_BACKOFF_MS: u64 = 30_000;

/// Parsed best bid/ask from a feed message, mapped to a configured market.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedQuote {
    pub market_index: usize,
    pub bid_ticks: i64,
    pub ask_ticks: i64,
}

/// Starts the Binance feed supervisor loop.
pub async fn run_binance_feed(
    config: Arc<SimulatorConfig>,
    quotes: Arc<QuoteBook>,
    cancel: CancellationToken,
    stats: Arc<Stats>,
) {
    run_feed_supervisor(Venue::Binance, &config, &quotes, &cancel, &stats).await;
}

/// Starts the Coinbase feed supervisor loop.
pub async fn run_coinbase_feed(
    config: Arc<SimulatorConfig>,
    quotes: Arc<QuoteBook>,
    cancel: CancellationToken,
    stats: Arc<Stats>,
) {
    run_feed_supervisor(Venue::Coinbase, &config, &quotes, &cancel, &stats).await;
}

async fn run_feed_supervisor(
    venue: Venue,
    config: &SimulatorConfig,
    quotes: &QuoteBook,
    cancel: &CancellationToken,
    stats: &Stats,
) {
    if !config.feed_mode.uses_external() {
        return;
    }
    let mut backoff = Duration::from_millis(INITIAL_BACKOFF_MS);
    loop {
        if cancel.is_cancelled() {
            break;
        }
        let result = match venue {
            Venue::Binance => binance_session(config, quotes, cancel, stats).await,
            Venue::Coinbase => coinbase_session(config, quotes, cancel, stats).await,
        };
        match result {
            Ok(()) => {
                backoff = Duration::from_millis(INITIAL_BACKOFF_MS);
            }
            Err(error) => {
                if !cancel.is_cancelled() {
                    tracing::warn!(
                        venue = venue.as_str(),
                        %error,
                        retry_ms = backoff.as_millis(),
                        "external market feed disconnected; will retry"
                    );
                }
            }
        }
        if cancel.is_cancelled() {
            break;
        }
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(Duration::from_millis(MAX_BACKOFF_MS));
    }
}

async fn binance_session(
    config: &SimulatorConfig,
    quotes: &QuoteBook,
    cancel: &CancellationToken,
    stats: &Stats,
) -> Result<(), String> {
    let streams = config
        .markets
        .iter()
        .map(|market| format!("{}@bookTicker", market.binance_symbol.to_ascii_lowercase()))
        .collect::<Vec<_>>()
        .join("/");
    let url = format!(
        "{}/stream?streams={streams}",
        config.binance_ws_url.trim_end_matches('/')
    );
    let (socket, _response) = tokio_tungstenite::connect_async(&url)
        .await
        .map_err(|error| format!("connect Binance feed: {error}"))?;
    tracing::info!(url = %url, "Binance feed connected");
    let (mut write, mut read) = socket.split();
    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                let _ = write.close().await;
                return Ok(());
            }
            message = read.next() => match message {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(value) = serde_json::from_str::<Value>(text.as_str())
                        && let Some(quote) = parse_binance_quote(&value, &config.markets)
                    {
                        apply_quote(quotes, Venue::Binance, &config.markets, quote, stats);
                    }
                }
                Some(Ok(Message::Ping(payload))) => {
                    write
                        .send(Message::Pong(payload))
                        .await
                        .map_err(|error| format!("Binance pong failed: {error}"))?;
                }
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Close(frame))) => {
                    return Err(format!("Binance feed closed: {frame:?}"));
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(format!("Binance feed error: {error}")),
                None => return Err("Binance feed stream ended".to_string()),
            }
        }
    }
}

async fn coinbase_session(
    config: &SimulatorConfig,
    quotes: &QuoteBook,
    cancel: &CancellationToken,
    stats: &Stats,
) -> Result<(), String> {
    let url = config.coinbase_ws_url.trim_end_matches('/').to_string();
    let (socket, _response) = tokio_tungstenite::connect_async(&url)
        .await
        .map_err(|error| format!("connect Coinbase feed: {error}"))?;
    tracing::info!(url = %url, "Coinbase feed connected");
    let (mut write, mut read) = socket.split();
    let product_ids: Vec<&str> = config
        .markets
        .iter()
        .map(|market| market.coinbase_symbol.as_str())
        .collect();
    let subscribe = json!({
        "type": "subscribe",
        "product_ids": product_ids,
        "channels": ["ticker"],
    });
    write
        .send(Message::Text(subscribe.to_string().into()))
        .await
        .map_err(|error| format!("Coinbase subscribe failed: {error}"))?;
    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                let _ = write.close().await;
                return Ok(());
            }
            message = read.next() => match message {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(value) = serde_json::from_str::<Value>(text.as_str())
                        && let Some(quote) = parse_coinbase_quote(&value, &config.markets)
                    {
                        apply_quote(quotes, Venue::Coinbase, &config.markets, quote, stats);
                    }
                }
                Some(Ok(Message::Ping(payload))) => {
                    write
                        .send(Message::Pong(payload))
                        .await
                        .map_err(|error| format!("Coinbase pong failed: {error}"))?;
                }
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Close(frame))) => {
                    return Err(format!("Coinbase feed closed: {frame:?}"));
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(format!("Coinbase feed error: {error}")),
                None => return Err("Coinbase feed stream ended".to_string()),
            }
        }
    }
}

fn apply_quote(
    quotes: &QuoteBook,
    venue: Venue,
    markets: &[MarketConfig],
    quote: FeedQuote,
    stats: &Stats,
) {
    let Some(market) = markets.get(quote.market_index) else {
        return;
    };
    quotes.set_venue(
        venue,
        &market.symbol,
        Quote::new(quote.bid_ticks, quote.ask_ticks),
    );
    stats.feed_updates.fetch_add(1, Ordering::Relaxed);
}

/// Parses one Binance combined/direct `bookTicker` message.
pub fn parse_binance_quote(value: &Value, markets: &[MarketConfig]) -> Option<FeedQuote> {
    let data = value.get("data").unwrap_or(value);
    let symbol = data.get("s").and_then(Value::as_str)?;
    let bid = decimal_field(data, "b")?;
    let ask = decimal_field(data, "a")?;
    let index = markets
        .iter()
        .position(|market| market.binance_symbol.eq_ignore_ascii_case(symbol))?;
    rounded_quote(markets, index, &bid, &ask)
}

/// Parses one Coinbase `ticker` message.
pub fn parse_coinbase_quote(value: &Value, markets: &[MarketConfig]) -> Option<FeedQuote> {
    if value.get("type").and_then(Value::as_str) != Some("ticker") {
        return None;
    }
    let product_id = value.get("product_id").and_then(Value::as_str)?;
    let bid = decimal_field(value, "best_bid").or_else(|| decimal_field(value, "bid"))?;
    let ask = decimal_field(value, "best_ask").or_else(|| decimal_field(value, "ask"))?;
    let index = markets
        .iter()
        .position(|market| market.coinbase_symbol.eq_ignore_ascii_case(product_id))?;
    rounded_quote(markets, index, &bid, &ask)
}

fn rounded_quote(
    markets: &[MarketConfig],
    index: usize,
    bid: &str,
    ask: &str,
) -> Option<FeedQuote> {
    let market = markets.get(index)?;
    let bid_ticks = market.tick_grid.floor_ticks(bid).ok()?;
    let ask_ticks = market.tick_grid.ceil_ticks(ask).ok()?;
    if bid_ticks <= 0 || ask_ticks <= bid_ticks {
        return None;
    }
    Some(FeedQuote {
        market_index: index,
        bid_ticks,
        ask_ticks,
    })
}

fn decimal_field(value: &Value, key: &str) -> Option<String> {
    let field = value.get(key)?;
    if let Some(text) = field.as_str() {
        Some(text.to_string())
    } else if field.is_number() {
        Some(field.to_string())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SimulatorConfig;

    fn markets() -> Vec<MarketConfig> {
        SimulatorConfig::from_lookup(|_| None)
            .expect("config")
            .markets
    }

    #[test]
    fn parses_binance_combined_book_ticker_and_rounds() {
        let markets = markets();
        let value = json!({
            "stream": "btcusdt@bookTicker",
            "data": {
                "s": "BTCUSDT",
                "b": "60000.129",
                "B": "1.0",
                "a": "60000.131",
                "A": "2.0"
            }
        });
        let quote = parse_binance_quote(&value, &markets).expect("quote");
        assert_eq!(quote.market_index, 0);
        assert_eq!(quote.bid_ticks, 6_000_012);
        assert_eq!(quote.ask_ticks, 6_000_014);
    }

    #[test]
    fn parses_coinbase_ticker_and_rejects_malformed_or_crossed() {
        let markets = markets();
        let value = json!({
            "type": "ticker",
            "product_id": "ETH-USD",
            "best_bid": "2999.999",
            "best_ask": "3000.001"
        });
        let quote = parse_coinbase_quote(&value, &markets).expect("quote");
        assert_eq!(quote.market_index, 1);
        assert_eq!(quote.bid_ticks, 299_999);
        assert_eq!(quote.ask_ticks, 300_001);

        let crossed = json!({
            "type": "ticker",
            "product_id": "ETH-USD",
            "best_bid": "3000.00",
            "best_ask": "2999.99"
        });
        assert!(parse_coinbase_quote(&crossed, &markets).is_none());
        let subscriptions = json!({"type": "subscriptions", "channels": []});
        assert!(parse_coinbase_quote(&subscriptions, &markets).is_none());
        let invalid = json!({"type": "ticker", "product_id": "ETH-USD", "best_bid": "abc", "best_ask": "3000"});
        assert!(parse_coinbase_quote(&invalid, &markets).is_none());
    }
}
