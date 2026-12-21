//! Client-facing JSON messages for public market data and private reports.

use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use exchange_domain::SymbolSpec;
use exchange_proto::exchange::v1::{
    BookLevel, DoneReason, FillRole, MarketEventEnvelope, OrderInfo, PrivateReportEnvelope,
    Side as ProtoSide, TimeInForce as ProtoTimeInForce, market_event_envelope,
    private_report_envelope,
};
use serde::Serialize;
use serde_json::{Value, json};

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

/// Builds a `pong` JSON message.
pub fn pong_message(id: &Value) -> String {
    json!({"type": "pong", "id": id}).to_string()
}

/// Builds a protocol `error` JSON message.
pub fn error_message(id: Option<&Value>, code: &str, message: &str) -> String {
    json!({
        "type": "error",
        "id": id.cloned().unwrap_or(Value::Null),
        "code": code,
        "message": message,
    })
    .to_string()
}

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

/// Builds the `auth_ok` acknowledgement.
pub fn auth_ok_message(participant: &str) -> String {
    json!({
        "type": "auth_ok",
        "participant": participant,
        "ts": now_ts(),
    })
    .to_string()
}

/// Maps one private report envelope to its client JSON shape.
pub fn report_message(spec: &SymbolSpec, report: &PrivateReportEnvelope) -> Result<String, String> {
    let ts = format_ts(report.ts_micros);
    let event_id = &report.event_id;
    let value = match &report.kind {
        Some(private_report_envelope::Kind::Ack(ack)) => json!({
            "type": "ack",
            "event_id": event_id,
            "request_id": ack.request_id,
            "order": order_json(spec, ack.order.as_ref().ok_or("ack missing order")?)?,
            "ts": ts,
        }),
        Some(private_report_envelope::Kind::Reject(reject)) => json!({
            "type": "reject",
            "event_id": event_id,
            "request_id": reject.request_id,
            "symbol": report.symbol,
            "order_id": Value::Null,
            "code": reject.code,
            "message": reject_message(&reject.code),
            "ts": ts,
        }),
        Some(private_report_envelope::Kind::CancelAck(cancel)) => json!({
            "type": "cancel_ack",
            "event_id": event_id,
            "request_id": cancel.request_id,
            "order": order_json(spec, cancel.order.as_ref().ok_or("cancel_ack missing order")?)?,
            "ts": ts,
        }),
        Some(private_report_envelope::Kind::Fill(fill)) => json!({
            "type": "fill",
            "event_id": event_id,
            "fill_id": fill.fill_id,
            "request_id": fill.request_id,
            "order_id": fill.order_id,
            "symbol": report.symbol,
            "price": spec.format_price(fill.price_ticks).map_err(|error| error.to_string())?,
            "quantity": spec.format_quantity(fill.quantity_lots).map_err(|error| error.to_string())?,
            "side": side_name(fill.side)?,
            "role": fill_role_name(fill.role)?,
            "taker_side": side_name(fill.taker_side)?,
            "ts": ts,
        }),
        Some(private_report_envelope::Kind::Done(done)) => json!({
            "type": "done",
            "event_id": event_id,
            "order_id": done.order_id,
            "symbol": report.symbol,
            "reason": done_reason_name(done.reason)?,
            "filled_quantity": spec.format_quantity(done.filled_lots).map_err(|error| error.to_string())?,
            "remaining_quantity": spec.format_quantity(done.remaining_lots).map_err(|error| error.to_string())?,
            "ts": ts,
        }),
        None => return Err("private report has no kind".to_string()),
    };
    Ok(value.to_string())
}

fn order_json(spec: &SymbolSpec, order: &OrderInfo) -> Result<Value, String> {
    Ok(json!({
        "order_id": order.order_id,
        "symbol": order.symbol,
        "side": side_name(order.side)?,
        "price": spec.format_price(order.price_ticks).map_err(|error| error.to_string())?,
        "quantity": spec.format_quantity(order.quantity_lots).map_err(|error| error.to_string())?,
        "time_in_force": time_in_force_name(order.time_in_force)?,
    }))
}

fn side_name(side: i32) -> Result<&'static str, String> {
    match ProtoSide::try_from(side) {
        Ok(ProtoSide::Buy) => Ok("buy"),
        Ok(ProtoSide::Sell) => Ok("sell"),
        _ => Err("invalid side in private report".to_string()),
    }
}

fn time_in_force_name(time_in_force: i32) -> Result<&'static str, String> {
    match ProtoTimeInForce::try_from(time_in_force) {
        Ok(ProtoTimeInForce::Gtc) => Ok("gtc"),
        Ok(ProtoTimeInForce::PostOnly) => Ok("post_only"),
        Ok(ProtoTimeInForce::Ioc) => Ok("ioc"),
        Ok(ProtoTimeInForce::Fok) => Ok("fok"),
        _ => Err("invalid time_in_force in private report".to_string()),
    }
}

fn fill_role_name(role: i32) -> Result<&'static str, String> {
    match FillRole::try_from(role) {
        Ok(FillRole::Maker) => Ok("maker"),
        Ok(FillRole::Taker) => Ok("taker"),
        _ => Err("invalid fill role in private report".to_string()),
    }
}

fn done_reason_name(reason: i32) -> Result<&'static str, String> {
    match DoneReason::try_from(reason) {
        Ok(DoneReason::Filled) => Ok("filled"),
        Ok(DoneReason::Cancelled) => Ok("cancelled"),
        _ => Err("invalid done reason in private report".to_string()),
    }
}

fn reject_message(code: &str) -> &'static str {
    match code {
        "unknown_symbol" => "symbol does not exist",
        "quantity_not_positive" => "quantity must be greater than zero",
        "would_cross" => "post-only order would cross the book",
        "insufficient_liquidity" => "fill-or-kill order cannot fill completely",
        "quantity_overflow" => "order quantity would overflow",
        "id_exhausted" => "no order ids remain",
        "order_not_found" => "no order with that id",
        "order_not_active" => "order is already filled or cancelled",
        _ => "order rejected",
    }
}

#[cfg(test)]
mod public_tests {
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

#[cfg(test)]
mod private_tests {
    use super::*;
    use exchange_proto::exchange::v1::{
        AckReport, CancelAckReport, DoneReport, FillReport, RejectReport,
    };

    fn spec() -> SymbolSpec {
        SymbolSpec::from_strings("0.01", "0.0001").expect("spec")
    }

    fn order() -> OrderInfo {
        OrderInfo {
            order_id: "12".to_string(),
            symbol: "BTC-USD".to_string(),
            side: ProtoSide::Sell as i32,
            price_ticks: 10_050,
            quantity_lots: 5_000,
            time_in_force: ProtoTimeInForce::Gtc as i32,
        }
    }

    fn report(kind: private_report_envelope::Kind) -> PrivateReportEnvelope {
        PrivateReportEnvelope {
            event_id: "evt-3-0".to_string(),
            command_seq: 3,
            ts_micros: 1_700_000_000_000_000,
            symbol: "BTC-USD".to_string(),
            participant: "acct-7".to_string(),
            kind: Some(kind),
            report_index: 0,
        }
    }

    fn parse(report: &PrivateReportEnvelope) -> Value {
        let json = report_message(&spec(), report).expect("message");
        let value: Value = serde_json::from_str(&json).expect("json");
        assert!(
            !value
                .as_object()
                .expect("object")
                .contains_key("participant"),
            "participant must not be serialized"
        );
        value
    }

    #[test]
    fn maps_ack_and_cancel_ack() {
        let ack = parse(&report(private_report_envelope::Kind::Ack(AckReport {
            request_id: "req-1".to_string(),
            order: Some(order()),
        })));
        assert_eq!(ack["type"], "ack");
        assert_eq!(ack["request_id"], "req-1");
        assert_eq!(ack["order"]["order_id"], "12");
        assert_eq!(ack["order"]["symbol"], "BTC-USD");
        assert_eq!(ack["order"]["side"], "sell");
        assert_eq!(ack["order"]["price"], "100.50");
        assert_eq!(ack["order"]["quantity"], "0.5000");
        assert_eq!(ack["order"]["time_in_force"], "gtc");
        assert!(ack["ts"].as_str().expect("ts").ends_with('Z'));

        let cancel = parse(&report(private_report_envelope::Kind::CancelAck(
            CancelAckReport {
                request_id: "cancel-1".to_string(),
                order: Some(order()),
            },
        )));
        assert_eq!(cancel["type"], "cancel_ack");
        assert_eq!(cancel["request_id"], "cancel-1");
        assert_eq!(cancel["order"]["order_id"], "12");
    }

    #[test]
    fn maps_reject_fill_and_done() {
        let reject = parse(&report(private_report_envelope::Kind::Reject(
            RejectReport {
                request_id: "req-2".to_string(),
                code: "would_cross".to_string(),
            },
        )));
        assert_eq!(reject["type"], "reject");
        assert_eq!(reject["request_id"], "req-2");
        assert_eq!(reject["symbol"], "BTC-USD");
        assert_eq!(reject["order_id"], Value::Null);
        assert_eq!(reject["code"], "would_cross");
        assert_eq!(reject["message"], "post-only order would cross the book");

        let fill = parse(&report(private_report_envelope::Kind::Fill(FillReport {
            fill_id: "fill-3-0".to_string(),
            request_id: "req-3".to_string(),
            order_id: "13".to_string(),
            price_ticks: 10_050,
            quantity_lots: 2_500,
            side: ProtoSide::Buy as i32,
            role: FillRole::Taker as i32,
            taker_side: ProtoSide::Buy as i32,
        })));
        assert_eq!(fill["type"], "fill");
        assert_eq!(fill["symbol"], "BTC-USD");
        assert_eq!(fill["price"], "100.50");
        assert_eq!(fill["quantity"], "0.2500");
        assert_eq!(fill["side"], "buy");
        assert_eq!(fill["role"], "taker");
        assert_eq!(fill["taker_side"], "buy");

        let done = parse(&report(private_report_envelope::Kind::Done(DoneReport {
            order_id: "13".to_string(),
            reason: DoneReason::Filled as i32,
            filled_lots: 5_000,
            remaining_lots: 0,
        })));
        assert_eq!(done["type"], "done");
        assert_eq!(done["symbol"], "BTC-USD");
        assert_eq!(done["reason"], "filled");
        assert_eq!(done["filled_quantity"], "0.5000");
        assert_eq!(done["remaining_quantity"], "0.0000");
    }

    #[test]
    fn invalid_report_enum_is_rejected() {
        let bad = report(private_report_envelope::Kind::Fill(FillReport {
            fill_id: "fill-3-0".to_string(),
            request_id: "req-3".to_string(),
            order_id: "13".to_string(),
            price_ticks: 10_050,
            quantity_lots: 2_500,
            side: ProtoSide::Unspecified as i32,
            role: FillRole::Taker as i32,
            taker_side: ProtoSide::Buy as i32,
        }));
        assert!(report_message(&spec(), &bad).is_err());
    }

    #[test]
    fn builds_auth_pong_and_errors() {
        assert_eq!(
            serde_json::from_str::<Value>(&auth_ok_message("acct-7")).expect("auth")["type"],
            "auth_ok"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&pong_message(&json!("p-1"))).expect("pong")["id"],
            "p-1"
        );
        let error: Value = serde_json::from_str(&error_message(
            Some(&json!("e-1")),
            "invalid_request",
            "bad",
        ))
        .expect("error");
        assert_eq!(error["code"], "invalid_request");
    }
}
