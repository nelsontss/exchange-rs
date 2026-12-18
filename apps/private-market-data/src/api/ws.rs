//! Authenticated private WebSocket endpoint: live-only private reports.

use std::sync::Arc;

use axum::extract::State;
use axum::extract::ws::{WebSocket, WebSocketUpgrade};
use axum::response::{IntoResponse, Response};
use exchange_api::messages::{auth_ok_message, error_message, pong_message};
use exchange_api::ws::{AuthRead, WsEvent, WsSession};
use exchange_auth::{AuthError, Scope, TokenVerifier};
use exchange_domain::ParticipantId;
use serde_json::Value;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::AppState;
use crate::hub::Hub;

/// `GET /v1/ws/private` upgrade handler.
pub(crate) async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> Response {
    let hub = state.hub.clone();
    let verifier = state.verifier.clone();
    ws.on_upgrade(move |socket| handle_socket(socket, hub, verifier))
        .into_response()
}

async fn handle_socket(socket: WebSocket, hub: Arc<Hub>, verifier: Arc<dyn TokenVerifier>) {
    let conn_id = hub.next_connection_id();
    let mut session = WsSession::new(socket, hub.idle_timeout, CancellationToken::new());
    let auth_deadline = Instant::now() + hub.auth_timeout;

    let Some(participant) = authenticate(&mut session, verifier.as_ref(), auth_deadline).await
    else {
        return;
    };
    if !session
        .send_text(auth_ok_message(participant.as_str()))
        .await
    {
        return;
    }
    let receiver = hub.register(participant.clone(), conn_id);
    session.set_broadcast(receiver);
    session.reset_idle();

    while let WsEvent::Text(text) = session.next_event().await {
        if let Some(reply) = handle_text(&text)
            && !session.send_text(reply).await
        {
            break;
        }
    }
    hub.unregister(&participant, conn_id);
}

async fn authenticate(
    session: &mut WsSession,
    verifier: &dyn TokenVerifier,
    deadline: Instant,
) -> Option<ParticipantId> {
    match session.next_auth_text(deadline).await {
        AuthRead::Text(text) => {
            let Some(token) = parse_auth_token(&text) else {
                session.close_with(4401, "unauthorized").await;
                return None;
            };
            match tokio::time::timeout_at(deadline, verifier.verify(&token)).await {
                Ok(Ok(principal)) => {
                    if principal.scopes.contains(Scope::Read) {
                        Some(principal.participant)
                    } else {
                        session.close_with(4401, "unauthorized").await;
                        None
                    }
                }
                Ok(Err(AuthError::InvalidToken)) => {
                    session.close_with(4401, "unauthorized").await;
                    None
                }
                Ok(Err(AuthError::Unavailable)) => {
                    session.close_with(1013, "auth_unavailable").await;
                    None
                }
                Err(_) => {
                    session.close_with(4408, "auth_timeout").await;
                    None
                }
            }
        }
        AuthRead::Timeout => {
            session.close_with(4408, "auth_timeout").await;
            None
        }
        AuthRead::Closed => None,
    }
}

fn parse_auth_token(text: &str) -> Option<String> {
    let value: Value = serde_json::from_str(text).ok()?;
    if value.get("op").and_then(Value::as_str) != Some("auth") {
        return None;
    }
    value
        .get("token")
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .map(str::to_string)
}

fn handle_text(text: &str) -> Option<String> {
    let value: Value = match serde_json::from_str(text) {
        Ok(value) => value,
        Err(error) => {
            return Some(error_message(
                None,
                "invalid_request",
                &format!("invalid JSON: {error}"),
            ));
        }
    };
    let id_value = value.get("id").cloned();
    let Some(op) = value.get("op").and_then(Value::as_str) else {
        return Some(error_message(
            id_value.as_ref(),
            "invalid_request",
            "missing op",
        ));
    };
    match op {
        "ping" => Some(pong_message(id_value.as_ref().unwrap_or(&Value::Null))),
        "auth" => Some(error_message(
            id_value.as_ref(),
            "invalid_request",
            "connection is already authenticated",
        )),
        other => Some(error_message(
            id_value.as_ref(),
            "invalid_request",
            &format!("unknown op `{other}`"),
        )),
    }
}
