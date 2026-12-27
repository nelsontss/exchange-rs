//! Shared per-symbol state, lazy book loading, and live WebSocket fan-out.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use exchange_proto::exchange::v1::MarketEventEnvelope;
use tokio::sync::mpsc;

use crate::config::MarketDataConfig;
use crate::engine::EngineSnapshotClient;
use crate::market::book::{ApplyStatus, BookData};
use exchange_api::messages::{BookSnapshotView, event_messages, snapshot_view};
use exchange_domain::SymbolSpec;
use tokio_util::sync::CancellationToken;

/// Channel bitmask: `book` updates.
pub const CHANNEL_BOOK: u8 = 0b01;
/// Channel bitmask: `trades` updates.
pub const CHANNEL_TRADES: u8 = 0b10;

/// Failure serving a REST snapshot request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotError {
    /// Symbol is not configured.
    UnknownSymbol,
    /// Snapshot gRPC or book seeding failed.
    ServiceUnavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BookState {
    Unloaded,
    Loading,
    Ready,
    Gap,
}

struct BookSlot {
    state: BookState,
    data: Option<BookData>,
    pending: Vec<Arc<MarketEventEnvelope>>,
}

struct Subscriber {
    channels: u8,
    sender: mpsc::Sender<Arc<str>>,
    cancel: CancellationToken,
}

struct SymbolEntry {
    symbol: String,
    spec: SymbolSpec,
    seen_offset: AtomicU64,
    book: Mutex<BookSlot>,
    load_lock: tokio::sync::Mutex<()>,
    subscribers: Mutex<HashMap<(u64, String), Subscriber>>,
}

/// Shared market-data state.
pub struct Hub {
    entries: HashMap<String, Arc<SymbolEntry>>,
    engine: EngineSnapshotClient,
    next_connection: AtomicU64,
    /// Maximum subscriptions per WebSocket connection.
    pub max_subscriptions: usize,
    /// Per-connection outbound queue capacity.
    pub slow_queue: usize,
    /// Idle timeout for WebSocket connections.
    pub idle_timeout: Duration,
}

impl Hub {
    /// Builds the hub from configuration and engine snapshot client settings.
    pub fn new(config: &MarketDataConfig) -> Result<Self, String> {
        let engine = EngineSnapshotClient::new(&config.engine_url, config.snapshot_timeout)?;
        let mut entries = HashMap::new();
        for (symbol, spec) in config.symbols.iter() {
            entries.insert(
                symbol.clone(),
                Arc::new(SymbolEntry {
                    symbol: symbol.clone(),
                    spec: *spec,
                    seen_offset: AtomicU64::new(0),
                    book: Mutex::new(BookSlot {
                        state: BookState::Unloaded,
                        data: None,
                        pending: Vec::new(),
                    }),
                    load_lock: tokio::sync::Mutex::new(()),
                    subscribers: Mutex::new(HashMap::new()),
                }),
            );
        }
        Ok(Self {
            entries,
            engine,
            next_connection: AtomicU64::new(1),
            max_subscriptions: config.max_subscriptions,
            slow_queue: config.slow_queue,
            idle_timeout: config.idle_timeout,
        })
    }

    /// Returns whether a symbol is configured.
    pub fn has_symbol(&self, symbol: &str) -> bool {
        self.entries.contains_key(symbol)
    }

    pub(crate) fn symbol_spec(&self, symbol: &str) -> Option<SymbolSpec> {
        self.entries.get(symbol).map(|entry| entry.spec)
    }

    /// Allocates a connection id.
    pub fn next_connection_id(&self) -> u64 {
        self.next_connection.fetch_add(1, Ordering::Relaxed)
    }

    /// Handles one decoded public event: dedupe, live fan-out, and book update.
    pub fn handle_event(&self, event: MarketEventEnvelope) {
        exchange_telemetry::record();
        let Some(entry) = self.entries.get(&event.symbol).cloned() else {
            return;
        };
        if event.offset == 0 {
            return;
        }
        if event.offset <= entry.seen_offset.load(Ordering::Acquire) {
            return;
        }
        entry.seen_offset.store(event.offset, Ordering::Release);
        let event = Arc::new(event);
        self.forward_event(&entry, &event);
        let mut slot = entry.book.lock().expect("book lock");
        match slot.state {
            BookState::Unloaded | BookState::Gap => {}
            BookState::Loading => slot.pending.push(event),
            BookState::Ready => {
                let result = slot.data.as_mut().map(|data| data.apply(&event));
                match result {
                    Some(Ok(ApplyStatus::Applied)) | Some(Ok(ApplyStatus::Duplicate)) => {}
                    Some(Ok(ApplyStatus::Gap)) | None => {
                        tracing::warn!(
                            symbol = %entry.symbol,
                            offset = event.offset,
                            "public book offset gap; marking symbol unloaded"
                        );
                        slot.state = BookState::Gap;
                        slot.data = None;
                        slot.pending.clear();
                    }
                    Some(Err(error)) => {
                        tracing::warn!(
                            symbol = %entry.symbol,
                            error = %error,
                            "failed applying public book event; marking symbol unloaded"
                        );
                        slot.state = BookState::Gap;
                        slot.data = None;
                        slot.pending.clear();
                    }
                }
            }
        }
    }

    fn forward_event(&self, entry: &SymbolEntry, event: &MarketEventEnvelope) {
        let messages = event_messages(&entry.spec, event);
        if messages.book.is_none() && messages.trade.is_none() {
            return;
        }
        let mut subscribers = entry.subscribers.lock().expect("subscribers lock");
        subscribers.retain(|_, subscriber| {
            if subscriber.cancel.is_cancelled() {
                return false;
            }
            let message = if subscriber.channels & CHANNEL_BOOK != 0 {
                messages.book.clone()
            } else {
                None
            }
            .or_else(|| {
                if subscriber.channels & CHANNEL_TRADES != 0 {
                    messages.trade.clone()
                } else {
                    None
                }
            });
            let Some(message) = message else {
                return true;
            };
            let sent = subscriber.sender.try_send(message);
            match sent {
                Ok(()) => true,
                Err(mpsc::error::TrySendError::Full(_)) => {
                    subscriber.cancel.cancel();
                    false
                }
                Err(mpsc::error::TrySendError::Closed(_)) => false,
            }
        });
    }

    /// Registers or replaces a subscription.
    pub fn subscribe(
        &self,
        conn_id: u64,
        sub_id: &str,
        symbol: &str,
        channels: u8,
        sender: mpsc::Sender<Arc<str>>,
        cancel: CancellationToken,
    ) -> Result<(), String> {
        let entry = self
            .entries
            .get(symbol)
            .ok_or_else(|| format!("unknown symbol `{symbol}`"))?;
        self.remove_subscription(conn_id, sub_id);
        entry.subscribers.lock().expect("subscribers lock").insert(
            (conn_id, sub_id.to_string()),
            Subscriber {
                channels,
                sender,
                cancel,
            },
        );
        Ok(())
    }

    /// Updates the channel mask for an existing subscription.
    pub fn set_channels(&self, conn_id: u64, sub_id: &str, symbol: &str, channels: u8) {
        let Some(entry) = self.entries.get(symbol) else {
            return;
        };
        let mut subscribers = entry.subscribers.lock().expect("subscribers lock");
        let key = (conn_id, sub_id.to_string());
        if channels == 0 {
            subscribers.remove(&key);
        } else if let Some(subscriber) = subscribers.get_mut(&key) {
            subscriber.channels = channels;
        }
    }

    /// Removes a subscription across all symbols.
    pub fn remove_subscription(&self, conn_id: u64, sub_id: &str) {
        let key = (conn_id, sub_id.to_string());
        for entry in self.entries.values() {
            entry
                .subscribers
                .lock()
                .expect("subscribers lock")
                .remove(&key);
        }
    }

    /// Removes all subscriptions for a closed connection.
    pub fn remove_connection(&self, conn_id: u64) {
        for entry in self.entries.values() {
            entry
                .subscribers
                .lock()
                .expect("subscribers lock")
                .retain(|(id, _), _| *id != conn_id);
        }
    }

    /// Returns a REST snapshot, lazily seeding the symbol book from engine RPC.
    pub async fn book_snapshot(
        &self,
        symbol: &str,
        depth: usize,
    ) -> Result<BookSnapshotView, SnapshotError> {
        let entry = self
            .entries
            .get(symbol)
            .cloned()
            .ok_or(SnapshotError::UnknownSymbol)?;
        let _load_guard = entry.load_lock.lock().await;

        {
            let slot = entry.book.lock().expect("book lock");
            if slot.state == BookState::Ready
                && let Some(data) = &slot.data
            {
                return render_snapshot(&entry, data, depth);
            }
        }

        {
            let mut slot = entry.book.lock().expect("book lock");
            slot.state = BookState::Loading;
            slot.data = None;
            slot.pending.clear();
        }

        for attempt in 0..3 {
            let response = match self.engine.get_book_snapshot(&entry.symbol).await {
                Ok(response) => response,
                Err(error) => {
                    tracing::warn!(
                        symbol = %entry.symbol,
                        error = %error,
                        "engine snapshot request failed; leaving symbol unloaded"
                    );
                    mark_unloaded(&entry);
                    return Err(SnapshotError::ServiceUnavailable);
                }
            };

            let ready = {
                let mut slot = entry.book.lock().expect("book lock");
                let mut data = match BookData::from_snapshot(
                    &response.bids,
                    &response.asks,
                    response.latest_command_seq,
                    response.last_offset,
                ) {
                    Ok(data) => data,
                    Err(error) => {
                        tracing::warn!(
                            symbol = %entry.symbol,
                            error = %error,
                            "invalid engine book snapshot"
                        );
                        slot.state = BookState::Unloaded;
                        slot.data = None;
                        slot.pending.clear();
                        return Err(SnapshotError::ServiceUnavailable);
                    }
                };
                let pending = std::mem::take(&mut slot.pending);
                let mut gap = false;
                for event in pending {
                    if event.command_seq <= response.latest_command_seq
                        || event.offset <= response.last_offset
                    {
                        continue;
                    }
                    match data.apply(&event) {
                        Ok(ApplyStatus::Applied) | Ok(ApplyStatus::Duplicate) => {}
                        Ok(ApplyStatus::Gap) | Err(_) => {
                            gap = true;
                            break;
                        }
                    }
                }
                if gap {
                    tracing::warn!(
                        symbol = %entry.symbol,
                        attempt,
                        "buffered events gapped after snapshot; retrying"
                    );
                    slot.state = BookState::Loading;
                    slot.data = None;
                    false
                } else {
                    let seen = entry
                        .seen_offset
                        .load(Ordering::Acquire)
                        .max(data.last_offset());
                    entry.seen_offset.store(seen, Ordering::Release);
                    let view = render_snapshot(&entry, &data, depth)?;
                    slot.state = BookState::Ready;
                    slot.data = Some(data);
                    return Ok(view);
                }
            };
            if !ready && attempt == 2 {
                break;
            }
        }

        mark_unloaded(&entry);
        Err(SnapshotError::ServiceUnavailable)
    }
}

fn mark_unloaded(entry: &SymbolEntry) {
    let mut slot = entry.book.lock().expect("book lock");
    slot.state = BookState::Unloaded;
    slot.data = None;
    slot.pending.clear();
}

fn render_snapshot(
    entry: &SymbolEntry,
    data: &BookData,
    depth: usize,
) -> Result<BookSnapshotView, SnapshotError> {
    let (bids, asks) = data.snapshot(depth);
    snapshot_view(&entry.spec, &entry.symbol, data.last_offset(), bids, asks).map_err(|error| {
        tracing::error!(symbol = %entry.symbol, error = %error, "format snapshot");
        SnapshotError::ServiceUnavailable
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use exchange_proto::exchange::v1::{LevelChanged, Side as ProtoSide, market_event_envelope};

    fn test_hub() -> Hub {
        let config = MarketDataConfig {
            bind_addr: "127.0.0.1:0".to_string(),
            engine_url: "http://127.0.0.1:1".to_string(),
            kafka_brokers: "127.0.0.1:1".to_string(),
            kafka_topic: "market.events".to_string(),
            database_url: "postgres://localhost/market_history_test".to_string(),
            history_group_id: "market-data-history-test".to_string(),
            symbols: exchange_domain::SymbolSpecs::parse("BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001")
                .expect("symbols"),
            max_subscriptions: 2,
            slow_queue: 1,
            idle_timeout: Duration::from_secs(60),
            snapshot_timeout: Duration::from_millis(100),
        };
        Hub::new(&config).expect("hub")
    }

    fn level_event_for(symbol: &str, offset: u64) -> MarketEventEnvelope {
        MarketEventEnvelope {
            offset,
            command_seq: offset,
            ts_micros: 1,
            symbol: symbol.to_string(),
            kind: Some(market_event_envelope::Kind::LevelChanged(LevelChanged {
                side: ProtoSide::Buy as i32,
                price_ticks: 100,
                quantity_lots: 1,
            })),
        }
    }

    fn level_event(offset: u64) -> MarketEventEnvelope {
        level_event_for("BTC-USD", offset)
    }

    #[tokio::test]
    async fn duplicate_public_offsets_are_ignored_per_symbol() {
        let hub = test_hub();
        let (btc_tx, mut btc_rx) = mpsc::channel(8);
        let (eth_tx, mut eth_rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        hub.subscribe(1, "btc", "BTC-USD", CHANNEL_BOOK, btc_tx, cancel.clone())
            .expect("subscribe btc");
        hub.subscribe(1, "eth", "ETH-USD", CHANNEL_BOOK, eth_tx, cancel.clone())
            .expect("subscribe eth");

        hub.handle_event(level_event(1));
        // Immediate duplicate is ignored and never reaches subscribers.
        hub.handle_event(level_event(1));
        let first = btc_rx.recv().await.expect("BTC offset 1");
        assert!(first.contains("\"type\":\"delta\""));
        assert!(btc_rx.try_recv().is_err());

        hub.handle_event(level_event(2));
        let second = btc_rx.recv().await.expect("BTC offset 2");
        assert!(second.contains("\"offset\":2"));
        // Duplicate below the advanced watermark is also ignored.
        hub.handle_event(level_event(1));
        assert!(btc_rx.try_recv().is_err());

        // The same numeric offset on another symbol is independent.
        hub.handle_event(level_event_for("ETH-USD", 1));
        let eth = eth_rx.recv().await.expect("ETH offset 1");
        assert!(eth.contains("ETH-USD"));
        assert!(btc_rx.try_recv().is_err());
        assert!(!cancel.is_cancelled());
        hub.remove_connection(1);
    }

    #[tokio::test]
    async fn fanout_works_for_unloaded_symbol_and_marks_slow_consumer() {
        let hub = test_hub();
        let (tx, mut rx) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        hub.subscribe(1, "sub-1", "BTC-USD", CHANNEL_BOOK, tx, cancel.clone())
            .expect("subscribe");

        hub.handle_event(level_event(1));
        hub.handle_event(level_event(2));
        assert!(cancel.is_cancelled());
        let message = rx.recv().await.expect("first message");
        assert!(message.contains("\"type\":\"delta\""));
        assert!(
            hub.subscribe(
                2,
                "sub-2",
                "SOL-USD",
                CHANNEL_BOOK,
                mpsc::channel(1).0,
                cancel
            )
            .is_err()
        );
        hub.remove_connection(1);
        assert!(!hub.has_symbol("SOL-USD"));
    }
}
