//! Public WebSocket endpoint: live event stream only, no snapshots/after/replay.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::State;
use axum::extract::ws::{WebSocket, WebSocketUpgrade};
use axum::response::{IntoResponse, Response};
use exchange_api::messages::{error_message, pong_message};
use exchange_api::ws::{WsEvent, WsSession, enqueue};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::AppState;
use crate::hub::{CHANNEL_BOOK, CHANNEL_TRADES, Hub};

/// `GET /v1/ws/market` upgrade handler.
pub(crate) async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> Response {
    let hub = state.hub.clone();
    ws.on_upgrade(move |socket| handle_socket(socket, hub))
        .into_response()
}

async fn handle_socket(socket: WebSocket, hub: Arc<Hub>) {
    let conn_id = hub.next_connection_id();
    let (tx, rx) = mpsc::channel::<Arc<str>>(hub.slow_queue);
    let cancel = CancellationToken::new();
    let mut session = WsSession::new(socket, hub.idle_timeout, cancel.clone());
    session.set_queue(rx);
    let mut subscriptions: HashMap<String, Subscription> = HashMap::new();

    while let WsEvent::Text(text) = session.next_event().await {
        handle_text(&hub, conn_id, &text, &mut subscriptions, &tx, &cancel);
    }
    hub.remove_connection(conn_id);
}

fn handle_text(
    hub: &Hub,
    conn_id: u64,
    text: &str,
    subscriptions: &mut HashMap<String, Subscription>,
    sender: &mpsc::Sender<Arc<str>>,
    cancel: &CancellationToken,
) {
    let value: Value = match serde_json::from_str(text) {
        Ok(value) => value,
        Err(error) => {
            enqueue(
                sender,
                cancel,
                error_message(None, "invalid_request", &format!("invalid JSON: {error}")),
            );
            return;
        }
    };
    let id_value = value.get("id").cloned();
    let Some(op) = value.get("op").and_then(Value::as_str) else {
        enqueue(
            sender,
            cancel,
            error_message(id_value.as_ref(), "invalid_request", "missing op"),
        );
        return;
    };
    match op {
        "ping" => {
            enqueue(
                sender,
                cancel,
                pong_message(id_value.as_ref().unwrap_or(&Value::Null)),
            );
        }
        "subscribe" => handle_subscribe(hub, conn_id, &value, subscriptions, sender, cancel),
        "unsubscribe" => handle_unsubscribe(hub, conn_id, &value, subscriptions, sender, cancel),
        other => enqueue(
            sender,
            cancel,
            error_message(
                id_value.as_ref(),
                "invalid_request",
                &format!("unknown op `{other}`"),
            ),
        ),
    }
}

fn handle_subscribe(
    hub: &Hub,
    conn_id: u64,
    value: &Value,
    subscriptions: &mut HashMap<String, Subscription>,
    sender: &mpsc::Sender<Arc<str>>,
    cancel: &CancellationToken,
) {
    let id_value = value.get("id").cloned();
    let Some(id) = value
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        enqueue(
            sender,
            cancel,
            error_message(
                id_value.as_ref(),
                "invalid_request",
                "subscribe requires id",
            ),
        );
        return;
    };
    let Some(symbol) = value.get("symbol").and_then(Value::as_str) else {
        enqueue(
            sender,
            cancel,
            error_message(
                id_value.as_ref(),
                "invalid_request",
                "subscribe requires symbol",
            ),
        );
        return;
    };
    if !hub.has_symbol(symbol) {
        enqueue(
            sender,
            cancel,
            error_message(
                id_value.as_ref(),
                "unknown_symbol",
                &format!("unknown symbol `{symbol}`"),
            ),
        );
        return;
    }
    let Some(channels_value) = value.get("channels").and_then(Value::as_array) else {
        enqueue(
            sender,
            cancel,
            error_message(
                id_value.as_ref(),
                "invalid_request",
                "subscribe requires channels array",
            ),
        );
        return;
    };
    if channels_value.is_empty() {
        enqueue(
            sender,
            cancel,
            error_message(
                id_value.as_ref(),
                "invalid_request",
                "channels must not be empty",
            ),
        );
        return;
    }
    let mut channels = 0u8;
    for channel in channels_value {
        match channel.as_str() {
            Some("book") => channels |= CHANNEL_BOOK,
            Some("trades") => channels |= CHANNEL_TRADES,
            None => {
                enqueue(
                    sender,
                    cancel,
                    error_message(
                        id_value.as_ref(),
                        "invalid_request",
                        "channels must be strings",
                    ),
                );
                return;
            }
            Some(other) => {
                enqueue(
                    sender,
                    cancel,
                    error_message(
                        id_value.as_ref(),
                        "invalid_request",
                        &format!("unknown channel `{other}`"),
                    ),
                );
                return;
            }
        }
    }
    if let Some(depth) = value.get("depth") {
        match depth.as_u64() {
            Some(depth) if (1..=100).contains(&depth) => {}
            _ => {
                enqueue(
                    sender,
                    cancel,
                    error_message(
                        id_value.as_ref(),
                        "invalid_request",
                        "depth must be between 1 and 100",
                    ),
                );
                return;
            }
        }
    }
    if !subscriptions.contains_key(id) && subscriptions.len() >= hub.max_subscriptions {
        enqueue(
            sender,
            cancel,
            error_message(
                id_value.as_ref(),
                "too_many_subscriptions",
                "maximum subscriptions per connection reached",
            ),
        );
        return;
    }
    if let Err(error) = hub.subscribe(
        conn_id,
        id,
        symbol,
        channels,
        sender.clone(),
        cancel.clone(),
    ) {
        enqueue(
            sender,
            cancel,
            error_message(id_value.as_ref(), "unknown_symbol", &error),
        );
        return;
    }
    subscriptions.insert(
        id.to_string(),
        Subscription {
            symbol: symbol.to_string(),
            channels,
        },
    );
}

fn handle_unsubscribe(
    hub: &Hub,
    conn_id: u64,
    value: &Value,
    subscriptions: &mut HashMap<String, Subscription>,
    sender: &mpsc::Sender<Arc<str>>,
    cancel: &CancellationToken,
) {
    let id_value = value.get("id").cloned();
    let Some(id) = value.get("id").and_then(Value::as_str) else {
        enqueue(
            sender,
            cancel,
            error_message(
                id_value.as_ref(),
                "invalid_request",
                "unsubscribe requires id",
            ),
        );
        return;
    };
    let Some(existing) = subscriptions.get(id).cloned() else {
        enqueue(
            sender,
            cancel,
            error_message(
                id_value.as_ref(),
                "invalid_request",
                "unknown subscription id",
            ),
        );
        return;
    };
    if let Some(symbol) = value.get("symbol").and_then(Value::as_str)
        && symbol != existing.symbol
    {
        enqueue(
            sender,
            cancel,
            error_message(
                id_value.as_ref(),
                "invalid_request",
                "symbol does not match subscription",
            ),
        );
        return;
    }
    let remaining = if let Some(channels_value) = value.get("channels").and_then(Value::as_array) {
        let mut remove = 0u8;
        for channel in channels_value {
            match channel.as_str() {
                Some("book") => remove |= CHANNEL_BOOK,
                Some("trades") => remove |= CHANNEL_TRADES,
                _ => {
                    enqueue(
                        sender,
                        cancel,
                        error_message(
                            id_value.as_ref(),
                            "invalid_request",
                            "invalid unsubscribe channel",
                        ),
                    );
                    return;
                }
            }
        }
        existing.channels & !remove
    } else {
        0
    };
    if remaining == 0 {
        subscriptions.remove(id);
        hub.remove_subscription(conn_id, id);
    } else {
        hub.set_channels(conn_id, id, &existing.symbol, remaining);
        subscriptions.insert(
            id.to_string(),
            Subscription {
                symbol: existing.symbol,
                channels: remaining,
            },
        );
    }
}

#[derive(Clone)]
struct Subscription {
    symbol: String,
    channels: u8,
}
