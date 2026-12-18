//! Shared WebSocket session transport: bounded outbound delivery, slow-consumer
//! cancellation/close, ping/pong, idle timeout, and auth-friendly reads.

use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use tokio::sync::{broadcast, mpsc};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Maximum time a single socket frame write may block before the client is
/// treated as a slow consumer.
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum time spent attempting to send a close frame.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// Offers a message to the bounded per-connection outbound queue, cancelling
/// the connection when the queue is full.
pub fn enqueue(sender: &mpsc::Sender<Arc<str>>, cancel: &CancellationToken, text: String) {
    if cancel.is_cancelled() {
        return;
    }
    match sender.try_send(Arc::from(text)) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(_)) => cancel.cancel(),
        Err(mpsc::error::TrySendError::Closed(_)) => {}
    }
}

/// Outcome of reading an incoming WebSocket frame before authentication.
#[derive(Debug, Eq, PartialEq)]
pub enum AuthRead {
    /// A text frame arrived.
    Text(String),
    /// The auth deadline elapsed before a text frame arrived.
    Timeout,
    /// The peer closed or the read failed.
    Closed,
}

/// Outcome of the post-auth WebSocket event loop.
#[derive(Debug, Eq, PartialEq)]
pub enum WsEvent {
    /// A text frame arrived; the caller runs its application handler.
    Text(String),
    /// The client fell behind: queue overflow, broadcast lag, write timeout,
    /// or hub cancellation; closed `1013 slow_consumer`.
    SlowClosed,
    /// No client traffic arrived before the idle timeout; closed normally.
    IdleClosed,
    /// The peer closed, the connection errored, or the outbound stream ended.
    Closed,
}

enum Outbound {
    None,
    Queue(mpsc::Receiver<Arc<str>>),
    Broadcast(broadcast::Receiver<Arc<str>>),
}

enum OutboundRead {
    Text(Arc<str>),
    Lagged,
    Closed,
}

enum WriteOutcome {
    Sent,
    Slow,
    Closed,
}

async fn next_outbound(outbound: &mut Outbound) -> OutboundRead {
    match outbound {
        Outbound::Queue(receiver) => match receiver.recv().await {
            Some(text) => OutboundRead::Text(text),
            None => OutboundRead::Closed,
        },
        Outbound::Broadcast(receiver) => match receiver.recv().await {
            Ok(text) => OutboundRead::Text(text),
            Err(broadcast::error::RecvError::Lagged(_)) => OutboundRead::Lagged,
            Err(broadcast::error::RecvError::Closed) => OutboundRead::Closed,
        },
        Outbound::None => pending().await,
    }
}

/// Shared WebSocket transport for public and private market-data connections.
pub struct WsSession {
    sink: SplitSink<WebSocket, Message>,
    stream: SplitStream<WebSocket>,
    outbound: Outbound,
    cancel: CancellationToken,
    idle_timeout: Duration,
    deadline: Instant,
}

impl WsSession {
    /// Splits an upgraded socket and starts with an idle deadline from now.
    ///
    /// Call [`Self::set_queue`] or [`Self::set_broadcast`] before entering the
    /// post-auth event loop; the cancellation token lets a producer stop a
    /// slow connection.
    pub fn new(socket: WebSocket, idle_timeout: Duration, cancel: CancellationToken) -> Self {
        let (sink, stream) = socket.split();
        Self {
            sink,
            stream,
            outbound: Outbound::None,
            cancel,
            idle_timeout,
            deadline: Instant::now() + idle_timeout,
        }
    }

    /// Attaches a bounded per-connection outbound queue.
    pub fn set_queue(&mut self, receiver: mpsc::Receiver<Arc<str>>) {
        self.outbound = Outbound::Queue(receiver);
    }

    /// Attaches a broadcast receiver for participant-scoped reports.
    pub fn set_broadcast(&mut self, receiver: broadcast::Receiver<Arc<str>>) {
        self.outbound = Outbound::Broadcast(receiver);
    }

    /// Resets the post-auth idle deadline to now plus the idle timeout.
    pub fn reset_idle(&mut self) {
        self.deadline = Instant::now() + self.idle_timeout;
    }

    async fn send_frame(&mut self, frame: Message) -> WriteOutcome {
        let cancel = self.cancel.clone();
        tokio::select! {
            result = tokio::time::timeout(WRITE_TIMEOUT, self.sink.send(frame)) => match result {
                Ok(Ok(())) => WriteOutcome::Sent,
                Ok(Err(_)) => WriteOutcome::Closed,
                Err(_) => WriteOutcome::Slow,
            },
            _ = cancel.cancelled() => WriteOutcome::Slow,
        }
    }

    /// Sends a direct text frame, e.g. `auth_ok` or a command reply.
    pub async fn send_text(&mut self, text: String) -> bool {
        match self.send_frame(Message::Text(text.into())).await {
            WriteOutcome::Sent => true,
            WriteOutcome::Slow => {
                self.close_with(1013, "slow_consumer").await;
                false
            }
            WriteOutcome::Closed => false,
        }
    }

    /// Sends a close frame with a code and reason.
    pub async fn close_with(&mut self, code: u16, reason: &'static str) {
        let frame = Message::Close(Some(CloseFrame {
            code,
            reason: reason.into(),
        }));
        let _ = tokio::time::timeout(CLOSE_TIMEOUT, self.sink.send(frame)).await;
    }

    /// Reads the next text frame before `deadline`, replying to pings and
    /// ignoring pongs/other frames. Does not reset `deadline`.
    pub async fn next_auth_text(&mut self, deadline: Instant) -> AuthRead {
        let sleep = tokio::time::sleep_until(deadline);
        tokio::pin!(sleep);
        loop {
            tokio::select! {
                _ = &mut sleep => return AuthRead::Timeout,
                incoming = self.stream.next() => match incoming {
                    Some(Ok(Message::Text(text))) => return AuthRead::Text(text.to_string()),
                    Some(Ok(Message::Ping(payload))) => {
                        if !matches!(self.send_frame(Message::Pong(payload)).await, WriteOutcome::Sent) {
                            return AuthRead::Closed;
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => {
                        return AuthRead::Closed;
                    }
                    Some(Ok(_)) => {}
                },
            }
        }
    }

    /// Waits for the next post-auth event, handling pings, outbound delivery,
    /// slow-consumer closes, and idle disconnects internally.
    pub async fn next_event(&mut self) -> WsEvent {
        loop {
            if self.cancel.is_cancelled() {
                self.close_with(1013, "slow_consumer").await;
                return WsEvent::SlowClosed;
            }
            let cancel = self.cancel.clone();
            tokio::select! {
                incoming = self.stream.next() => match incoming {
                    Some(Ok(Message::Text(text))) => {
                        self.reset_idle();
                        return WsEvent::Text(text.to_string());
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        self.reset_idle();
                        match self.send_frame(Message::Pong(payload)).await {
                            WriteOutcome::Sent => {}
                            WriteOutcome::Slow => {
                                self.close_with(1013, "slow_consumer").await;
                                return WsEvent::SlowClosed;
                            }
                            WriteOutcome::Closed => return WsEvent::Closed,
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        self.reset_idle();
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => {
                        return WsEvent::Closed;
                    }
                    Some(Ok(_)) => {}
                },
                outgoing = next_outbound(&mut self.outbound) => match outgoing {
                    OutboundRead::Text(text) => {
                        match self.send_frame(Message::Text(text.as_ref().to_string().into())).await {
                            WriteOutcome::Sent => {}
                            WriteOutcome::Slow => {
                                self.close_with(1013, "slow_consumer").await;
                                return WsEvent::SlowClosed;
                            }
                            WriteOutcome::Closed => return WsEvent::Closed,
                        }
                    }
                    OutboundRead::Lagged => {
                        self.close_with(1013, "slow_consumer").await;
                        return WsEvent::SlowClosed;
                    }
                    OutboundRead::Closed => return WsEvent::Closed,
                },
                _ = cancel.cancelled() => {
                    self.close_with(1013, "slow_consumer").await;
                    return WsEvent::SlowClosed;
                }
                _ = tokio::time::sleep_until(self.deadline) => {
                    let _ = tokio::time::timeout(
                        CLOSE_TIMEOUT,
                        self.sink.send(Message::Close(None)),
                    )
                    .await;
                    return WsEvent::IdleClosed;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn enqueue_cancels_when_full() {
        let (sender, _receiver) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        enqueue(&sender, &cancel, "one".to_string());
        assert!(!cancel.is_cancelled());
        enqueue(&sender, &cancel, "two".to_string());
        assert!(cancel.is_cancelled());
    }
}
