//! Public WebSocket endpoint: live event stream only, no snapshots/after/replay.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::State;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::response::{IntoResponse, Response};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::mpsc;

use super::AppState;
use super::messages::{error_message, pong_message};
use crate::hub::{CHANNEL_BOOK, CHANNEL_TRADES, Hub, SlowSignal};

/// `GET /v1/ws/market` upgrade handler.
pub(crate) async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> Response {
    let hub = state.hub.clone();
    ws.on_upgrade(move |socket| handle_socket(socket, hub))
        .into_response()
}

async fn handle_socket(socket: WebSocket, hub: Arc<Hub>) {
    let conn_id = hub.next_connection_id();
    let (mut sink, mut receiver) = socket.split();
    let (tx, mut rx) = mpsc::channel::<Arc<str>>(hub.slow_queue);
    let slow = Arc::new(SlowSignal::new());
    let mut subscriptions: HashMap<String, Subscription> = HashMap::new();
    let mut deadline = tokio::time::Instant::now() + hub.idle_timeout;

    loop {
        if slow.is_slow() {
            send_close(&mut sink, 1013, "slow_consumer").await;
            break;
        }
        tokio::select! {
            incoming = receiver.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        deadline = tokio::time::Instant::now() + hub.idle_timeout;
                        handle_text(
                            &hub,
                            conn_id,
                            text.as_str(),
                            &mut subscriptions,
                            &tx,
                            &slow,
                        );
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        deadline = tokio::time::Instant::now() + hub.idle_timeout;
                        if sink.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        deadline = tokio::time::Instant::now() + hub.idle_timeout;
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
            outgoing = rx.recv() => {
                let Some(text) = outgoing else {
                    break;
                };
                if sink.send(Message::Text(text.as_ref().to_string().into())).await.is_err() {
                    break;
                }
            }
            _ = slow.wait_slow() => {
                send_close(&mut sink, 1013, "slow_consumer").await;
                break;
            }
            _ = tokio::time::sleep_until(deadline) => {
                let _ = sink.send(Message::Close(None)).await;
                break;
            }
        }
    }
    hub.remove_connection(conn_id);
}

fn handle_text(
    hub: &Hub,
    conn_id: u64,
    text: &str,
    subscriptions: &mut HashMap<String, Subscription>,
    sender: &mpsc::Sender<Arc<str>>,
    slow: &Arc<SlowSignal>,
) {
    let value: Value = match serde_json::from_str(text) {
        Ok(value) => value,
        Err(error) => {
            enqueue(
                sender,
                slow,
                error_message(None, "invalid_request", &format!("invalid JSON: {error}")),
            );
            return;
        }
    };
    let id_value = value.get("id").cloned();
    let Some(op) = value.get("op").and_then(Value::as_str) else {
        enqueue(
            sender,
            slow,
            error_message(id_value.as_ref(), "invalid_request", "missing op"),
        );
        return;
    };
    match op {
        "ping" => {
            enqueue(
                sender,
                slow,
                pong_message(id_value.as_ref().unwrap_or(&Value::Null)),
            );
        }
        "subscribe" => handle_subscribe(hub, conn_id, &value, subscriptions, sender, slow),
        "unsubscribe" => handle_unsubscribe(hub, conn_id, &value, subscriptions, sender, slow),
        other => enqueue(
            sender,
            slow,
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
    slow: &Arc<SlowSignal>,
) {
    let id_value = value.get("id").cloned();
    let Some(id) = value
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        enqueue(
            sender,
            slow,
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
            slow,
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
            slow,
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
            slow,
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
            slow,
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
                    slow,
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
                    slow,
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
                    slow,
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
            slow,
            error_message(
                id_value.as_ref(),
                "too_many_subscriptions",
                "maximum subscriptions per connection reached",
            ),
        );
        return;
    }
    if let Err(error) = hub.subscribe(conn_id, id, symbol, channels, sender.clone(), slow.clone()) {
        enqueue(
            sender,
            slow,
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
    slow: &Arc<SlowSignal>,
) {
    let id_value = value.get("id").cloned();
    let Some(id) = value.get("id").and_then(Value::as_str) else {
        enqueue(
            sender,
            slow,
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
            slow,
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
            slow,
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
                        slow,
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

fn enqueue(sender: &mpsc::Sender<Arc<str>>, slow: &SlowSignal, text: String) {
    if slow.is_slow() {
        return;
    }
    match sender.try_send(Arc::from(text)) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(_)) => slow.mark_slow(),
        Err(mpsc::error::TrySendError::Closed(_)) => {}
    }
}

async fn send_close<S>(sink: &mut S, code: u16, reason: &'static str)
where
    S: futures_util::Sink<Message> + Unpin,
{
    let _ = sink
        .send(Message::Close(Some(CloseFrame {
            code,
            reason: reason.into(),
        })))
        .await;
}
