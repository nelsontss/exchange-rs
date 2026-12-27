//! Per-participant authenticated connections and private report fan-out.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use exchange_api::messages::report_message;
use exchange_domain::{ParticipantId, SymbolSpec, SymbolSpecs};
use exchange_proto::exchange::v1::PrivateReportEnvelope;
use tokio::sync::broadcast;

use crate::config::PrivateDataConfig;

struct ParticipantSubscribers {
    sender: broadcast::Sender<Arc<str>>,
    connections: HashSet<u64>,
    watermarks: HashMap<String, (u64, u64)>,
}

/// Hub of authenticated private connections keyed by participant.
pub struct Hub {
    symbols: SymbolSpecs,
    subscribers: Mutex<HashMap<ParticipantId, ParticipantSubscribers>>,
    next_connection: AtomicU64,
    /// Time allowed for the initial auth frame.
    pub auth_timeout: Duration,
    /// Idle timeout for WebSocket connections.
    pub idle_timeout: Duration,
    /// Per-participant broadcast buffer capacity.
    pub slow_queue: usize,
}

impl Hub {
    /// Builds the hub from configuration.
    pub fn new(config: &PrivateDataConfig) -> Self {
        Self {
            symbols: config.symbols.clone(),
            subscribers: Mutex::new(HashMap::new()),
            next_connection: AtomicU64::new(1),
            auth_timeout: config.auth_timeout,
            idle_timeout: config.idle_timeout,
            slow_queue: config.slow_queue,
        }
    }

    pub(crate) fn symbol_spec(&self, symbol: &str) -> Option<SymbolSpec> {
        self.symbols.get(symbol).copied()
    }

    /// Allocates a connection id.
    pub fn next_connection_id(&self) -> u64 {
        self.next_connection.fetch_add(1, Ordering::Relaxed)
    }

    /// Registers an authenticated connection under its participant and returns
    /// its per-participant broadcast receiver.
    pub fn register(
        &self,
        participant: ParticipantId,
        conn_id: u64,
    ) -> broadcast::Receiver<Arc<str>> {
        let capacity = self.slow_queue;
        let mut subscribers = self.subscribers.lock().expect("subscribers lock");
        let channel = subscribers.entry(participant).or_insert_with(|| {
            let (sender, _) = broadcast::channel(capacity);
            ParticipantSubscribers {
                sender,
                connections: HashSet::new(),
                watermarks: HashMap::new(),
            }
        });
        channel.connections.insert(conn_id);
        channel.sender.subscribe()
    }

    /// Removes one connection from its participant map.
    pub fn unregister(&self, participant: &ParticipantId, conn_id: u64) {
        let mut subscribers = self.subscribers.lock().expect("subscribers lock");
        if let Some(channel) = subscribers.get_mut(participant) {
            channel.connections.remove(&conn_id);
            if channel.connections.is_empty() {
                subscribers.remove(participant);
            }
        }
    }

    /// Routes one private report to connections for its participant only.
    pub fn route_report(&self, report: PrivateReportEnvelope) {
        exchange_telemetry::record();
        let participant = ParticipantId::new(report.participant.clone());
        if participant.as_str().is_empty() {
            return;
        }
        let Some(spec) = self.symbols.get(&report.symbol).copied() else {
            tracing::warn!(symbol = %report.symbol, "private report for unknown symbol; dropping");
            return;
        };
        {
            let subscribers = self.subscribers.lock().expect("subscribers lock");
            let has_connections = subscribers
                .get(&participant)
                .is_some_and(|channel| !channel.connections.is_empty());
            if !has_connections {
                return;
            }
        }
        let message: Arc<str> = match report_message(&spec, &report) {
            Ok(message) => Arc::from(message),
            Err(error) => {
                tracing::warn!(error = %error, "invalid private report; dropping");
                return;
            }
        };
        let mut subscribers = self.subscribers.lock().expect("subscribers lock");
        let Some(channel) = subscribers.get_mut(&participant) else {
            return;
        };
        let incoming = (report.command_seq, report.report_index);
        if let Some(last) = channel.watermarks.get(&report.symbol)
            && incoming <= *last
        {
            return;
        }
        channel.watermarks.insert(report.symbol.clone(), incoming);
        let _ = channel.sender.send(message);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use exchange_proto::exchange::v1::{
        AckReport, OrderInfo, Side as ProtoSide, TimeInForce as ProtoTimeInForce,
        private_report_envelope,
    };

    fn config() -> PrivateDataConfig {
        PrivateDataConfig {
            bind_addr: "127.0.0.1:0".to_string(),
            kafka_brokers: "127.0.0.1:1".to_string(),
            kafka_topic: "private.reports".to_string(),
            database_url: "postgres://localhost/private_history_test".to_string(),
            history_group_id: "private-market-data-history-test".to_string(),
            symbols: SymbolSpecs::parse("BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001")
                .expect("symbols"),
            jwks_url: "http://127.0.0.1:1/.well-known/jwks.json".to_string(),
            jwt_issuer: "http://identity".to_string(),
            jwt_audience: "exchange".to_string(),
            jwt_leeway_seconds: 30,
            auth_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(60),
            slow_queue: 4,
        }
    }

    fn ack_report(participant: &str) -> PrivateReportEnvelope {
        PrivateReportEnvelope {
            event_id: "evt-1-0".to_string(),
            command_seq: 1,
            ts_micros: 1,
            symbol: "BTC-USD".to_string(),
            participant: participant.to_string(),
            kind: Some(private_report_envelope::Kind::Ack(AckReport {
                request_id: "req-1".to_string(),
                order: Some(OrderInfo {
                    order_id: "1".to_string(),
                    symbol: "BTC-USD".to_string(),
                    side: ProtoSide::Buy as i32,
                    price_ticks: 100,
                    quantity_lots: 1,
                    time_in_force: ProtoTimeInForce::Gtc as i32,
                }),
            })),
            report_index: 0,
        }
    }

    #[test]
    fn routes_only_to_matching_participant_and_all_its_connections() {
        let hub = Hub::new(&config());
        let mut alice_rx1 = hub.register(ParticipantId::new("alice"), 1);
        let mut alice_rx2 = hub.register(ParticipantId::new("alice"), 2);
        let mut bob_rx = hub.register(ParticipantId::new("bob"), 3);

        hub.route_report(ack_report("alice"));

        let first: Arc<str> = alice_rx1.try_recv().expect("alice connection 1");
        let second: Arc<str> = alice_rx2.try_recv().expect("alice connection 2");
        assert!(first.contains("\"type\":\"ack\""));
        assert_eq!(first, second);
        assert!(bob_rx.try_recv().is_err());

        drop(alice_rx1);
        hub.unregister(&ParticipantId::new("alice"), 1);
        let mut next = ack_report("alice");
        next.command_seq = 2;
        next.event_id = "evt-test-2-0".to_string();
        hub.route_report(next);
        assert!(alice_rx2.try_recv().is_ok());
        assert!(bob_rx.try_recv().is_err());
    }

    #[test]
    fn drops_duplicate_and_stale_private_reports_per_symbol() {
        let hub = Hub::new(&config());
        let mut rx = hub.register(ParticipantId::new("alice"), 1);
        let mut first = ack_report("alice");
        first.command_seq = 5;
        first.event_id = "evt-test-5-1".to_string();
        first.report_index = 1;
        hub.route_report(first.clone());
        assert!(rx.try_recv().is_ok());

        // Exact duplicate is dropped.
        hub.route_report(first.clone());
        assert!(rx.try_recv().is_err());

        // Lower sequence / lower index on same symbol is dropped.
        let mut stale = first.clone();
        stale.command_seq = 4;
        stale.event_id = "evt-test-4-9".to_string();
        stale.report_index = 9;
        hub.route_report(stale);
        assert!(rx.try_recv().is_err());

        // Next report advances and broadcasts.
        let mut next = first.clone();
        next.command_seq = 5;
        next.event_id = "evt-test-5-2".to_string();
        next.report_index = 2;
        hub.route_report(next.clone());
        assert!(rx.try_recv().is_ok());

        // Same sequence with a lower report index is stale.
        let mut stale_index = next.clone();
        stale_index.event_id = "evt-test-5-lower".to_string();
        stale_index.report_index = 1;
        hub.route_report(stale_index);
        assert!(rx.try_recv().is_err());

        // Higher report index within the same sequence advances and broadcasts.
        let mut next_index = next;
        next_index.event_id = "evt-test-5-3".to_string();
        next_index.report_index = 3;
        hub.route_report(next_index);
        assert!(rx.try_recv().is_ok());

        // Same sequence/index on another symbol is independent.
        let mut other_symbol = first;
        other_symbol.symbol = "ETH-USD".to_string();
        other_symbol.event_id = "evt-eth-5-1".to_string();
        hub.route_report(other_symbol);
        assert!(rx.try_recv().is_ok(), "other symbol has its own watermark");
    }

    #[test]
    fn drops_unknown_participant_and_lags_slow_receiver() {
        let hub = Hub::new(&config());
        let mut rx = hub.register(ParticipantId::new("alice"), 1);

        hub.route_report(ack_report("bob"));
        assert!(rx.try_recv().is_err());

        for seq in 1..=5 {
            let mut report = ack_report("alice");
            report.command_seq = seq;
            report.event_id = format!("evt-test-{seq}-0");
            hub.route_report(report);
        }
        assert!(matches!(
            rx.try_recv(),
            Err(broadcast::error::TryRecvError::Lagged(_))
        ));
    }
}
