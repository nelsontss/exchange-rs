//! Bot loops: venue-anchored quotes, spread capture, taker flow, and fill tracking.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use exchange_domain::Side;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use crate::client::{ApiClient, CancelOutcome, SubmitError};
use crate::config::{SimulatorConfig, millis};
use crate::market::{QuoteBook, SyntheticProcess, Venue};
use crate::rng::Rng;

const PRIVATE_WS_MAX_BACKOFF_MS: u64 = 30_000;

/// A resting order tracked by a bot.
#[derive(Clone, Debug)]
struct TrackedOrder {
    symbol: String,
    side: Side,
    slot: usize,
    price_ticks: i64,
    created_at: Instant,
}

type OrderKey = (String, String);

/// Active resting orders shared between a bot loop and its private-report listener.
#[derive(Default)]
pub struct ActiveOrders {
    inner: Mutex<HashMap<OrderKey, TrackedOrder>>,
}

impl ActiveOrders {
    /// Creates an empty active-order map.
    pub fn new() -> Self {
        Self::default()
    }

    fn insert(&self, symbol: &str, order_id: &str, order: TrackedOrder) {
        self.inner
            .lock()
            .expect("active orders lock")
            .insert((symbol.to_string(), order_id.to_string()), order);
    }

    fn remove(&self, symbol: &str, order_id: &str) {
        self.inner
            .lock()
            .expect("active orders lock")
            .remove(&(symbol.to_string(), order_id.to_string()));
    }

    fn snapshot(&self) -> Vec<(OrderKey, TrackedOrder)> {
        self.inner
            .lock()
            .expect("active orders lock")
            .iter()
            .map(|(key, order)| (key.clone(), order.clone()))
            .collect()
    }
}

struct DesiredOrder {
    symbol: String,
    side: Side,
    slot: usize,
    price_ticks: i64,
}

/// Runs the synthetic reference process for all configured markets.
pub async fn run_synthetic_reference(
    config: Arc<SimulatorConfig>,
    quotes: Arc<QuoteBook>,
    cancel: CancellationToken,
    seed: u64,
) {
    let mut processes = Vec::with_capacity(config.markets.len());
    for (index, market) in config.markets.iter().enumerate() {
        let process_seed = seed ^ ((index as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let process = SyntheticProcess::new(market, process_seed);
        quotes.set_synthetic(&market.symbol, process.current_ticks(), Instant::now());
        processes.push(process);
    }
    let mut ticker = tokio::time::interval(millis(config.tick_ms));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = ticker.tick() => {
                for process in &mut processes {
                    let price = process.step(config.volatility_bps);
                    quotes.set_synthetic(process.symbol(), price, Instant::now());
                }
            }
        }
    }
}

/// Runs one venue-anchored bot that quotes at that venue's best bid/ask.
pub async fn run_venue_bot(
    config: Arc<SimulatorConfig>,
    venue: Venue,
    api: Arc<ApiClient>,
    active: Arc<ActiveOrders>,
    quotes: Arc<QuoteBook>,
    cancel: CancellationToken,
) {
    let mut timer = tokio::time::interval(millis(config.reprice_ms));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = timer.tick() => {
                let now = Instant::now();
                let mut desired = Vec::new();
                if config.feed_mode.uses_external() {
                    for market in &config.markets {
                        let Some(quote) = quotes.fresh_venue_quote(
                            venue,
                            &market.symbol,
                            now,
                            millis(config.quote_stale_ms),
                        ) else {
                            continue;
                        };
                        if quote.bid_ticks > 0 {
                            desired.push(DesiredOrder {
                                symbol: market.symbol.clone(),
                                side: Side::Buy,
                                slot: 0,
                                price_ticks: quote.bid_ticks,
                            });
                        }
                        if quote.ask_ticks > quote.bid_ticks {
                            desired.push(DesiredOrder {
                                symbol: market.symbol.clone(),
                                side: Side::Sell,
                                slot: 1,
                                price_ticks: quote.ask_ticks,
                            });
                        }
                    }
                }
                reconcile(
                    &api,
                    &active,
                    &desired,
                    &config,
                    config.venue_order_lots,
                    "gtc",
                )
                .await;
            }
        }
    }
    cancel_all_orders(&api, &active).await;
}

/// Runs one spread-capture bot quoting around the composite/synthetic reference.
pub async fn run_spread_bot(
    config: Arc<SimulatorConfig>,
    api: Arc<ApiClient>,
    active: Arc<ActiveOrders>,
    quotes: Arc<QuoteBook>,
    cancel: CancellationToken,
    client_index: usize,
) {
    let half_spread = config
        .spread_half_spread_ticks
        .saturating_add((client_index as i64).saturating_mul(config.spread_level_spacing_ticks));
    let mut timer = tokio::time::interval(millis(config.reprice_ms));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = timer.tick() => {
                let now = Instant::now();
                let mut desired = Vec::new();
                for market in &config.markets {
                    let Some(mid) = quotes.reference_price(
                        &market.symbol,
                        now,
                        millis(config.quote_stale_ms),
                        config.feed_mode.allows_synthetic(),
                    ) else {
                        continue;
                    };
                    for level in 0..config.spread_levels {
                        let offset = half_spread.saturating_add(
                            (level as i64).saturating_mul(config.spread_level_spacing_ticks),
                        );
                        let bid = mid.saturating_sub(offset).max(1);
                        let ask = mid.saturating_add(offset);
                        if bid < mid {
                            desired.push(DesiredOrder {
                                symbol: market.symbol.clone(),
                                side: Side::Buy,
                                slot: level,
                                price_ticks: bid,
                            });
                        }
                        if ask > mid {
                            desired.push(DesiredOrder {
                                symbol: market.symbol.clone(),
                                side: Side::Sell,
                                slot: level,
                                price_ticks: ask,
                            });
                        }
                    }
                }
                reconcile(
                    &api,
                    &active,
                    &desired,
                    &config,
                    config.spread_order_lots,
                    "post_only",
                )
                .await;
            }
        }
    }
    cancel_all_orders(&api, &active).await;
}

/// Runs one taker flow bot that sends crossing IOC orders.
pub async fn run_flow_bot(
    config: Arc<SimulatorConfig>,
    api: Arc<ApiClient>,
    quotes: Arc<QuoteBook>,
    cancel: CancellationToken,
    mut rng: Rng,
) {
    loop {
        let jitter = rng.below(config.flow_ms.max(1));
        let wait = Duration::from_millis(config.flow_ms / 2 + jitter);
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(wait) => {}
        }
        let Some(market_index) = rng.index(config.markets.len()) else {
            continue;
        };
        let market = &config.markets[market_index];
        let now = Instant::now();
        let Some(mid) = quotes.reference_price(
            &market.symbol,
            now,
            millis(config.quote_stale_ms),
            config.feed_mode.allows_synthetic(),
        ) else {
            continue;
        };
        let side = if rng.bool() { Side::Buy } else { Side::Sell };
        let offset = config.spread_half_spread_ticks.max(1).saturating_mul(2);
        let price_ticks = match side {
            Side::Buy => mid.saturating_add(offset),
            Side::Sell => mid.saturating_sub(offset).max(1),
        };
        let quantity_lots = 1 + rng.below(config.flow_order_lots.max(1));
        match api
            .submit_order(
                &market.symbol,
                &market.spec,
                side,
                price_ticks,
                quantity_lots,
                "ioc",
            )
            .await
        {
            Ok(_) => {
                tracing::debug!(
                    role = api.role(),
                    symbol = %market.symbol,
                    side = side.as_str(),
                    price_ticks,
                    quantity_lots,
                    "flow order submitted"
                );
            }
            Err(SubmitError::Rejected {
                status,
                code,
                message,
            }) => {
                tracing::debug!(
                    role = api.role(),
                    symbol = %market.symbol,
                    status,
                    code = %code,
                    message = %message,
                    "flow order rejected"
                );
            }
            Err(SubmitError::Transport(error)) => {
                tracing::debug!(
                    role = api.role(),
                    symbol = %market.symbol,
                    %error,
                    "flow order failed"
                );
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn reconcile(
    api: &ApiClient,
    active: &ActiveOrders,
    desired: &[DesiredOrder],
    config: &SimulatorConfig,
    quantity_lots: u64,
    time_in_force: &str,
) {
    let max_age = millis(config.max_order_age_ms);
    for ((symbol, order_id), tracked) in active.snapshot() {
        let still_desired = tracked.created_at.elapsed() < max_age
            && desired.iter().any(|wanted| {
                wanted.symbol == tracked.symbol
                    && wanted.side == tracked.side
                    && wanted.slot == tracked.slot
                    && (wanted.price_ticks - tracked.price_ticks).abs() < config.reprice_ticks
            });
        if still_desired {
            continue;
        }
        match api.cancel_order(&symbol, &order_id).await {
            CancelOutcome::Cancelled | CancelOutcome::Gone => active.remove(&symbol, &order_id),
            CancelOutcome::Transient(error) => {
                tracing::debug!(
                    role = api.role(),
                    symbol = %symbol,
                    order_id = %order_id,
                    %error,
                    "order cancel will be retried"
                );
            }
        }
    }

    let occupied: HashSet<(String, Side, usize)> = active
        .snapshot()
        .into_iter()
        .map(|(_, tracked)| (tracked.symbol, tracked.side, tracked.slot))
        .collect();
    for wanted in desired {
        if occupied.contains(&(wanted.symbol.clone(), wanted.side, wanted.slot)) {
            continue;
        }
        let Some(market) = config.markets.iter().find(|m| m.symbol == wanted.symbol) else {
            continue;
        };
        match api
            .submit_order(
                &market.symbol,
                &market.spec,
                wanted.side,
                wanted.price_ticks,
                quantity_lots,
                time_in_force,
            )
            .await
        {
            Ok(order_id) => {
                active.insert(
                    &wanted.symbol,
                    &order_id,
                    TrackedOrder {
                        symbol: wanted.symbol.clone(),
                        side: wanted.side,
                        slot: wanted.slot,
                        price_ticks: wanted.price_ticks,
                        created_at: Instant::now(),
                    },
                );
                tracing::debug!(
                    role = api.role(),
                    symbol = %wanted.symbol,
                    side = wanted.side.as_str(),
                    price_ticks = wanted.price_ticks,
                    quantity_lots,
                    %order_id,
                    "resting order submitted"
                );
            }
            Err(SubmitError::Rejected {
                status,
                code,
                message,
            }) => {
                tracing::debug!(
                    role = api.role(),
                    symbol = %market.symbol,
                    side = wanted.side.as_str(),
                    status,
                    code = %code,
                    message = %message,
                    "resting order rejected"
                );
            }
            Err(SubmitError::Transport(error)) => {
                tracing::debug!(
                    role = api.role(),
                    symbol = %market.symbol,
                    side = wanted.side.as_str(),
                    %error,
                    "resting order failed"
                );
            }
        }
    }
}

async fn cancel_all_orders(api: &ApiClient, active: &ActiveOrders) {
    for ((symbol, order_id), _) in active.snapshot() {
        match api.cancel_order(&symbol, &order_id).await {
            CancelOutcome::Cancelled | CancelOutcome::Gone => active.remove(&symbol, &order_id),
            CancelOutcome::Transient(error) => {
                tracing::debug!(
                    role = api.role(),
                    symbol = %symbol,
                    order_id = %order_id,
                    %error,
                    "shutdown cancel failed"
                );
            }
        }
    }
}

/// Connects a bot's private report stream to remove completed orders from its active map.
pub async fn run_private_ws_listener(
    api: Arc<ApiClient>,
    url: String,
    active: Arc<ActiveOrders>,
    cancel: CancellationToken,
) {
    if url.trim().is_empty() {
        return;
    }
    let mut backoff = Duration::from_secs(1);
    loop {
        if cancel.is_cancelled() {
            break;
        }
        match private_ws_session(&api, &url, &active, &cancel).await {
            Ok(()) => backoff = Duration::from_secs(1),
            Err(error) => {
                if !cancel.is_cancelled() {
                    tracing::warn!(
                        role = api.role(),
                        client_id = api.client_id(),
                        %error,
                        retry_ms = backoff.as_millis(),
                        "private report WebSocket disconnected; will retry"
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
        backoff = (backoff * 2).min(Duration::from_millis(PRIVATE_WS_MAX_BACKOFF_MS));
    }
}

async fn private_ws_session(
    api: &ApiClient,
    url: &str,
    active: &ActiveOrders,
    cancel: &CancellationToken,
) -> Result<(), String> {
    let (socket, _response) = tokio_tungstenite::connect_async(url)
        .await
        .map_err(|error| format!("connect private WS: {error}"))?;
    let (mut write, mut read) = socket.split();
    let token = api.access_token().await?;
    let auth = json!({"op": "auth", "token": token}).to_string();
    write
        .send(Message::Text(auth.into()))
        .await
        .map_err(|error| format!("send WS auth: {error}"))?;
    let mut keepalive = tokio::time::interval(Duration::from_secs(25));
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    keepalive.tick().await;
    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                let _ = write.close().await;
                return Ok(());
            }
            _ = keepalive.tick() => {
                write
                    .send(Message::Ping(Vec::new().into()))
                    .await
                    .map_err(|error| format!("send WS ping: {error}"))?;
            }
            message = read.next() => match message {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(value) = serde_json::from_str::<Value>(text.as_str()) {
                        handle_private_message(active, &value);
                    }
                }
                Some(Ok(Message::Ping(payload))) => {
                    write
                        .send(Message::Pong(payload))
                        .await
                        .map_err(|error| format!("send WS pong: {error}"))?;
                }
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Close(frame))) => {
                    return Err(format!("private WS closed: {frame:?}"));
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(format!("private WS error: {error}")),
                None => return Err("private WS stream ended".to_string()),
            }
        }
    }
}

fn handle_private_message(active: &ActiveOrders, value: &Value) {
    match value.get("type").and_then(Value::as_str) {
        Some("done") => {
            if let (Some(symbol), Some(order_id)) = (
                value.get("symbol").and_then(Value::as_str),
                value.get("order_id").and_then(Value::as_str),
            ) {
                active.remove(symbol, order_id);
            }
        }
        Some("cancel_ack") => {
            if let Some(order) = value.get("order")
                && let (Some(symbol), Some(order_id)) = (
                    order.get("symbol").and_then(Value::as_str),
                    order.get("order_id").and_then(Value::as_str),
                )
            {
                active.remove(symbol, order_id);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_orders_remove_by_symbol_and_order_id() {
        let active = ActiveOrders::new();
        active.insert(
            "BTC-USD",
            "1",
            TrackedOrder {
                symbol: "BTC-USD".to_string(),
                side: Side::Buy,
                slot: 0,
                price_ticks: 100,
                created_at: Instant::now(),
            },
        );
        active.insert(
            "ETH-USD",
            "1",
            TrackedOrder {
                symbol: "ETH-USD".to_string(),
                side: Side::Sell,
                slot: 1,
                price_ticks: 200,
                created_at: Instant::now(),
            },
        );
        active.remove("BTC-USD", "1");
        let remaining = active.snapshot();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].1.symbol, "ETH-USD");
    }

    #[test]
    fn private_done_and_cancel_ack_remove_orders() {
        let active = ActiveOrders::new();
        let tracked = |symbol: &str| TrackedOrder {
            symbol: symbol.to_string(),
            side: Side::Buy,
            slot: 0,
            price_ticks: 100,
            created_at: Instant::now(),
        };
        active.insert("BTC-USD", "7", tracked("BTC-USD"));
        active.insert("ETH-USD", "8", tracked("ETH-USD"));
        handle_private_message(
            &active,
            &json!({"type": "done", "symbol": "BTC-USD", "order_id": "7"}),
        );
        handle_private_message(
            &active,
            &json!({"type": "cancel_ack", "order": {"symbol": "ETH-USD", "order_id": "8"}}),
        );
        assert!(active.snapshot().is_empty());
    }
}
