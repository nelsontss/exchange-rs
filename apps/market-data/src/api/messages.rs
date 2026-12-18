//! JSON protocol messages for public REST snapshot and WebSocket updates.

use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use exchange_proto::exchange::v1::{
    BookLevel, MarketEventEnvelope, Side as ProtoSide, market_event_envelope,
};
use serde::Serialize;
use serde_json::{Value, json};

use exchange_domain::SymbolSpec;

/// REST `GET /v1/book/{symbol}` response.
#[derive(Clone, Debug, Serialize)]
pub struct BookSnapshotView {
    /// Symbol.
    pub symbol: String,
    /// Public market-data offset reflected by the snapshot.
    pub offset: u64,
    /// Bid levels `[price, quantity]`, descending price.
    pub bids: Vec<[String; 2]>,
    /// Ask levels `[price, quantity]`, ascending price.
    pub asks: Vec<[String; 2]>,
    /// Server timestamp.
    pub ts: String,
}

/// Pre-serialized WS messages derived from one public event.
pub struct EventMessages {
    /// `delta` JSON for `book` subscribers.
    pub book: Option<Arc<str>>,
    /// `trade` JSON for `trades` subscribers.
    pub trade: Option<Arc<str>>,
}

/// Formats a server/current timestamp as UTC RFC3339 microseconds.
pub fn now_ts() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true)
}

/// Formats a WAL microsecond timestamp as UTC RFC3339 microseconds.
pub fn format_ts(ts_micros: i64) -> String {
    DateTime::<Utc>::from_timestamp_micros(ts_micros)
        .map(|ts| ts.to_rfc3339_opts(SecondsFormat::Micros, true))
        .unwrap_or_else(now_ts)
}

/// Builds a REST snapshot view from formatted decimal levels.
pub fn snapshot_view(
    spec: &SymbolSpec,
    symbol: &str,
    offset: u64,
    bids: Vec<(i64, u64)>,
    asks: Vec<(i64, u64)>,
) -> Result<BookSnapshotView, String> {
    Ok(BookSnapshotView {
        symbol: symbol.to_string(),
        offset,
        bids: format_levels(spec, bids)?,
        asks: format_levels(spec, asks)?,
        ts: now_ts(),
    })
}

fn format_levels(spec: &SymbolSpec, levels: Vec<(i64, u64)>) -> Result<Vec<[String; 2]>, String> {
    levels
        .into_iter()
        .map(|(price, quantity)| {
            Ok([
                spec.format_price(price)
                    .map_err(|error| error.to_string())?,
                spec.format_quantity(quantity)
                    .map_err(|error| error.to_string())?,
            ])
        })
        .collect()
}

/// Maps one public market event to WS JSON messages.
pub fn event_messages(spec: &SymbolSpec, event: &MarketEventEnvelope) -> EventMessages {
    let ts = format_ts(event.ts_micros);
    match &event.kind {
        Some(market_event_envelope::Kind::Trade(trade)) => {
            let taker_side = match ProtoSide::try_from(trade.taker_side) {
                Ok(ProtoSide::Buy) => "buy",
                Ok(ProtoSide::Sell) => "sell",
                _ => {
                    return EventMessages {
                        book: None,
                        trade: None,
                    };
                }
            };
            let price = match spec.format_price(trade.price_ticks) {
                Ok(value) => value,
                Err(_) => {
                    return EventMessages {
                        book: None,
                        trade: None,
                    };
                }
            };
            let quantity = match spec.format_quantity(trade.quantity_lots) {
                Ok(value) => value,
                Err(_) => {
                    return EventMessages {
                        book: None,
                        trade: None,
                    };
                }
            };
            let message = json!({
                "type": "trade",
                "symbol": event.symbol,
                "channel": "trades",
                "offset": event.offset,
                "price": price,
                "quantity": quantity,
                "taker_side": taker_side,
                "ts": ts,
            });
            EventMessages {
                book: None,
                trade: serde_json::to_string(&message).ok().map(Arc::from),
            }
        }
        Some(market_event_envelope::Kind::LevelChanged(level)) => {
            let side = match ProtoSide::try_from(level.side) {
                Ok(ProtoSide::Buy) => "buy",
                Ok(ProtoSide::Sell) => "sell",
                _ => {
                    return EventMessages {
                        book: None,
                        trade: None,
                    };
                }
            };
            let price = match spec.format_price(level.price_ticks) {
                Ok(value) => value,
                Err(_) => {
                    return EventMessages {
                        book: None,
                        trade: None,
                    };
                }
            };
            let quantity = match spec.format_quantity(level.quantity_lots) {
                Ok(value) => value,
                Err(_) => {
                    return EventMessages {
                        book: None,
                        trade: None,
                    };
                }
            };
            let message = json!({
                "type": "delta",
                "symbol": event.symbol,
                "channel": "book",
                "offset": event.offset,
                "changes": [{
                    "side": side,
                    "price": price,
                    "quantity": quantity,
                }],
                "ts": ts,
            });
            EventMessages {
                book: serde_json::to_string(&message).ok().map(Arc::from),
                trade: None,
            }
        }
        Some(market_event_envelope::Kind::BboChanged(bbo)) => {
            let bbo_json = match bbo_json(spec, bbo.bid.as_ref(), bbo.ask.as_ref()) {
                Ok(value) => value,
                Err(_) => {
                    return EventMessages {
                        book: None,
                        trade: None,
                    };
                }
            };
            let message = json!({
                "type": "delta",
                "symbol": event.symbol,
                "channel": "book",
                "offset": event.offset,
                "changes": [],
                "bbo": bbo_json,
                "ts": ts,
            });
            EventMessages {
                book: serde_json::to_string(&message).ok().map(Arc::from),
                trade: None,
            }
        }
        None => EventMessages {
            book: None,
            trade: None,
        },
    }
}

fn bbo_json(
    spec: &SymbolSpec,
    bid: Option<&BookLevel>,
    ask: Option<&BookLevel>,
) -> Result<Value, String> {
    let level_json = |level: Option<&BookLevel>| -> Result<Value, String> {
        match level {
            Some(level) => Ok(json!([
                spec.format_price(level.price_ticks)
                    .map_err(|error| error.to_string())?,
                spec.format_quantity(level.quantity_lots)
                    .map_err(|error| error.to_string())?,
            ])),
            None => Ok(Value::Null),
        }
    };
    Ok(json!({
        "bid": level_json(bid)?,
        "ask": level_json(ask)?,
    }))
}

/// Builds a `pong` JSON message.
pub fn pong_message(id: &Value) -> String {
    json!({"type": "pong", "id": id}).to_string()
}

/// Builds an `error` JSON message.
pub fn error_message(id: Option<&Value>, code: &str, message: &str) -> String {
    json!({
        "type": "error",
        "id": id.cloned().unwrap_or(Value::Null),
        "code": code,
        "message": message,
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use exchange_proto::exchange::v1::{BboChanged, LevelChanged, Trade};

    fn spec() -> SymbolSpec {
        SymbolSpec::from_strings("0.01", "0.0001").expect("spec")
    }

    #[test]
    fn formats_trade_and_delta_messages() {
        let spec = spec();
        let trade = MarketEventEnvelope {
            offset: 7,
            command_seq: 3,
            ts_micros: 1_700_000_000_000_000,
            symbol: "BTC-USD".to_string(),
            kind: Some(market_event_envelope::Kind::Trade(Trade {
                price_ticks: 10_050,
                quantity_lots: 5_000,
                taker_side: ProtoSide::Sell as i32,
            })),
        };
        let messages = event_messages(&spec, &trade);
        let value: Value =
            serde_json::from_str(messages.trade.expect("trade message").as_ref()).expect("json");
        assert_eq!(value["type"], "trade");
        assert_eq!(value["price"], "100.50");
        assert_eq!(value["quantity"], "0.5000");
        assert_eq!(value["taker_side"], "sell");
        assert!(messages.book.is_none());

        let level = MarketEventEnvelope {
            offset: 8,
            command_seq: 4,
            ts_micros: 1_700_000_000_000_000,
            symbol: "BTC-USD".to_string(),
            kind: Some(market_event_envelope::Kind::LevelChanged(LevelChanged {
                side: ProtoSide::Buy as i32,
                price_ticks: 10_050,
                quantity_lots: 15_000,
            })),
        };
        let messages = event_messages(&spec, &level);
        let value: Value =
            serde_json::from_str(messages.book.expect("delta message").as_ref()).expect("json");
        assert_eq!(value["type"], "delta");
        assert_eq!(value["changes"][0]["side"], "buy");
        assert_eq!(value["changes"][0]["price"], "100.50");
        assert_eq!(value["changes"][0]["quantity"], "1.5000");

        let bbo = MarketEventEnvelope {
            offset: 9,
            command_seq: 5,
            ts_micros: 0,
            symbol: "BTC-USD".to_string(),
            kind: Some(market_event_envelope::Kind::BboChanged(BboChanged {
                bid: Some(BookLevel {
                    price_ticks: 10_050,
                    quantity_lots: 5_000,
                }),
                ask: None,
            })),
        };
        let messages = event_messages(&spec, &bbo);
        let value: Value =
            serde_json::from_str(messages.book.expect("bbo delta").as_ref()).expect("json");
        assert_eq!(value["changes"], json!([]));
        assert_eq!(value["bbo"]["bid"], json!(["100.50", "0.5000"]));
        assert_eq!(value["bbo"]["ask"], Value::Null);
    }
}
