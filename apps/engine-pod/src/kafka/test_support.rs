//! Shared in-memory Kafka fake for projector and fallback tests.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use exchange_domain::Symbol;
use tokio::sync::oneshot;

use exchange_proto::exchange::v1::{MarketEventEnvelope, PrivateReportEnvelope};

use super::{
    EventPublisher, FileWalReader, KafkaError, KafkaRecovered, KafkaRuntime, KafkaWalSource,
    PublishedBatch, WalPublisher, WalReader,
};
use crate::checkpoint::KafkaPosition;
use crate::wal::WalRecord;

#[derive(Clone)]
struct FakeMessage {
    symbol: String,
    record: WalRecord,
}

struct FakeState {
    next_offsets: HashMap<i32, i64>,
    messages: BTreeMap<(i32, i64), FakeMessage>,
    log_starts: HashMap<i32, i64>,
}

/// In-memory Kafka log supporting gated/blocked publishes, failures, duplicates,
/// deterministic partitions and offset-based recovery reads.
pub(crate) struct FakeKafka {
    topic: String,
    partitions: i32,
    state: Mutex<FakeState>,
    gate_entered: Mutex<Option<oneshot::Sender<()>>>,
    gate_release: Mutex<Option<oneshot::Receiver<()>>>,
    failures: AtomicUsize,
    public_gate_entered: Mutex<Option<oneshot::Sender<()>>>,
    public_gate_release: Mutex<Option<oneshot::Receiver<()>>>,
    public_failures: AtomicUsize,
    private_gate_entered: Mutex<Option<oneshot::Sender<()>>>,
    private_gate_release: Mutex<Option<oneshot::Receiver<()>>>,
    private_failures: AtomicUsize,
    public_events: Mutex<Vec<(String, MarketEventEnvelope)>>,
    private_reports: Mutex<Vec<(String, PrivateReportEnvelope)>>,
}

impl FakeKafka {
    pub(crate) fn new(topic: &str, partitions: i32) -> Self {
        assert!(partitions > 0);
        Self {
            topic: topic.to_string(),
            partitions,
            state: Mutex::new(FakeState {
                next_offsets: HashMap::new(),
                messages: BTreeMap::new(),
                log_starts: HashMap::new(),
            }),
            gate_entered: Mutex::new(None),
            gate_release: Mutex::new(None),
            failures: AtomicUsize::new(0),
            public_gate_entered: Mutex::new(None),
            public_gate_release: Mutex::new(None),
            public_failures: AtomicUsize::new(0),
            private_gate_entered: Mutex::new(None),
            private_gate_release: Mutex::new(None),
            private_failures: AtomicUsize::new(0),
            public_events: Mutex::new(Vec::new()),
            private_reports: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn partition_for(&self, symbol: &Symbol) -> i32 {
        let hash = symbol.as_str().bytes().fold(0u32, |acc, byte| {
            acc.wrapping_mul(31).wrapping_add(u32::from(byte))
        });
        (hash % self.partitions as u32) as i32
    }

    /// Blocks the next publish until the returned sender is fired; the receiver
    /// signals when a publish is actually waiting.
    pub(crate) fn block_next_publish(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        *self.gate_entered.lock().expect("gate lock") = Some(entered_tx);
        *self.gate_release.lock().expect("gate lock") = Some(release_rx);
        (entered_rx, release_tx)
    }

    pub(crate) fn fail_next(&self, count: usize) {
        self.failures.store(count, Ordering::SeqCst);
    }

    pub(crate) fn record_count(&self) -> usize {
        self.state.lock().expect("state lock").messages.len()
    }

    pub(crate) fn records_for(&self, symbol: &Symbol) -> Vec<(i64, WalRecord)> {
        let partition = self.partition_for(symbol);
        self.state
            .lock()
            .expect("state lock")
            .messages
            .iter()
            .filter(|((p, _), message)| *p == partition && message.symbol == symbol.as_str())
            .map(|((_, offset), message)| (*offset, message.record.clone()))
            .collect()
    }

    /// Simulates Kafka retention deleting records below `offset` on partition.
    pub(crate) fn set_log_start(&self, partition: i32, offset: i64) {
        let mut state = self.state.lock().expect("state lock");
        state.log_starts.insert(partition, offset);
        let next = state.next_offsets.entry(partition).or_insert(0);
        if *next < offset {
            *next = offset;
        }
    }

    pub(crate) fn block_next_public_publish(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        *self.public_gate_entered.lock().expect("gate lock") = Some(entered_tx);
        *self.public_gate_release.lock().expect("gate lock") = Some(release_rx);
        (entered_rx, release_tx)
    }

    pub(crate) fn block_next_private_publish(
        &self,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        *self.private_gate_entered.lock().expect("gate lock") = Some(entered_tx);
        *self.private_gate_release.lock().expect("gate lock") = Some(release_rx);
        (entered_rx, release_tx)
    }

    pub(crate) fn fail_next_public_events(&self, count: usize) {
        self.public_failures.store(count, Ordering::SeqCst);
    }

    pub(crate) fn fail_next_private_events(&self, count: usize) {
        self.private_failures.store(count, Ordering::SeqCst);
    }

    pub(crate) fn public_events(&self, symbol: &Symbol) -> Vec<MarketEventEnvelope> {
        self.public_events
            .lock()
            .expect("events lock")
            .iter()
            .filter(|(key, _)| key == symbol.as_str())
            .map(|(_, event)| event.clone())
            .collect()
    }

    pub(crate) fn private_reports(&self, symbol: &Symbol) -> Vec<PrivateReportEnvelope> {
        self.private_reports
            .lock()
            .expect("reports lock")
            .iter()
            .filter(|(key, _)| key.ends_with(&format!(":{}", symbol.as_str())))
            .map(|(_, report)| report.clone())
            .collect()
    }
}

#[async_trait]
impl WalPublisher for FakeKafka {
    async fn publish(
        &self,
        symbol: &Symbol,
        records: &[WalRecord],
    ) -> Result<PublishedBatch, KafkaError> {
        let entered = self.gate_entered.lock().expect("gate lock").take();
        let release = self.gate_release.lock().expect("gate lock").take();
        if let Some(entered) = entered {
            let _ = entered.send(());
        }
        if let Some(release) = release {
            let _ = release.await;
        }
        let failures = self.failures.load(Ordering::SeqCst);
        if failures > 0 {
            self.failures.fetch_sub(1, Ordering::SeqCst);
            return Err(KafkaError::Backend(
                "simulated kafka publish failure".to_string(),
            ));
        }
        let Some(last) = records.last() else {
            return Err(KafkaError::Backend("empty publish".to_string()));
        };
        let partition = self.partition_for(symbol);
        let mut state = self.state.lock().expect("state lock");
        let mut offset = *state.next_offsets.get(&partition).unwrap_or(&0);
        let mut last_offset = offset;
        for record in records {
            state.messages.insert(
                (partition, offset),
                FakeMessage {
                    symbol: symbol.as_str().to_string(),
                    record: record.clone(),
                },
            );
            last_offset = offset;
            offset += 1;
        }
        state.next_offsets.insert(partition, offset);
        Ok(PublishedBatch {
            seq: last.symbol_seq,
            position: KafkaPosition {
                topic: self.topic.clone(),
                partition,
                offset: last_offset,
            },
        })
    }
}

#[async_trait]
impl KafkaWalSource for FakeKafka {
    async fn read_symbol(
        &self,
        symbol: &Symbol,
        checkpoint: Option<&KafkaPosition>,
        base_seq: u64,
    ) -> Result<KafkaRecovered, KafkaError> {
        let partition = self.partition_for(symbol);
        let state = self.state.lock().expect("state lock");
        let high = *state.next_offsets.get(&partition).unwrap_or(&0);
        let low = *state.log_starts.get(&partition).unwrap_or(&0);
        let start = if let Some(position) = checkpoint {
            if position.topic != self.topic {
                return Err(KafkaError::Backend("checkpoint topic mismatch".to_string()));
            }
            if position.partition != partition {
                return Err(KafkaError::Backend(
                    "checkpoint partition mismatch".to_string(),
                ));
            }
            let start = position
                .offset
                .checked_add(1)
                .ok_or_else(|| KafkaError::Corrupt("kafka offset overflow".to_string()))?;
            if start < low {
                return Err(KafkaError::Backend(
                    "checkpoint kafka offset deleted by retention".to_string(),
                ));
            }
            if start > high {
                return Err(KafkaError::Backend(
                    "checkpoint kafka offset beyond log end".to_string(),
                ));
            }
            start
        } else {
            low
        };

        let mut last_seq = base_seq;
        let mut records = Vec::new();
        let mut last_position = None;
        for offset in start..high {
            let Some(message) = state.messages.get(&(partition, offset)) else {
                return Err(KafkaError::Sequence {
                    expected: last_seq.saturating_add(1),
                    found: last_seq,
                });
            };
            if message.symbol != symbol.as_str() {
                continue;
            }
            if message.record.symbol_seq <= last_seq {
                continue;
            }
            let expected = last_seq
                .checked_add(1)
                .ok_or_else(|| KafkaError::Corrupt("symbol sequence overflow".to_string()))?;
            if message.record.symbol_seq != expected {
                return Err(KafkaError::Sequence {
                    expected,
                    found: message.record.symbol_seq,
                });
            }
            last_seq = message.record.symbol_seq;
            last_position = Some(KafkaPosition {
                topic: self.topic.clone(),
                partition,
                offset,
            });
            records.push(message.record.clone());
        }
        Ok(KafkaRecovered {
            records,
            last_position,
        })
    }
}

#[async_trait]
impl EventPublisher for FakeKafka {
    async fn publish_public(
        &self,
        symbol: &Symbol,
        events: &[MarketEventEnvelope],
    ) -> Result<(), KafkaError> {
        wait_gate(&self.public_gate_entered, &self.public_gate_release).await;
        if self.public_failures.load(Ordering::SeqCst) > 0 {
            self.public_failures.fetch_sub(1, Ordering::SeqCst);
            return Err(KafkaError::Backend(
                "simulated public event publish failure".to_string(),
            ));
        }
        let mut log = self.public_events.lock().expect("events lock");
        for event in events {
            log.push((symbol.as_str().to_string(), event.clone()));
        }
        Ok(())
    }

    async fn publish_private(
        &self,
        symbol: &Symbol,
        reports: &[PrivateReportEnvelope],
    ) -> Result<(), KafkaError> {
        wait_gate(&self.private_gate_entered, &self.private_gate_release).await;
        if self.private_failures.load(Ordering::SeqCst) > 0 {
            self.private_failures.fetch_sub(1, Ordering::SeqCst);
            return Err(KafkaError::Backend(
                "simulated private report publish failure".to_string(),
            ));
        }
        let mut log = self.private_reports.lock().expect("reports lock");
        for report in reports {
            log.push((
                format!("{}:{}", report.participant, symbol.as_str()),
                report.clone(),
            ));
        }
        Ok(())
    }
}

async fn wait_gate(
    entered: &Mutex<Option<oneshot::Sender<()>>>,
    release: &Mutex<Option<oneshot::Receiver<()>>>,
) {
    let entered = entered.lock().expect("gate lock").take();
    let release = release.lock().expect("gate lock").take();
    if let Some(entered) = entered {
        let _ = entered.send(());
    }
    if let Some(release) = release {
        let _ = release.await;
    }
}

pub(crate) fn fake_kafka_runtime(log: Arc<FakeKafka>, data_dir: PathBuf) -> KafkaRuntime {
    let publisher = log.clone() as Arc<dyn WalPublisher>;
    let event_publisher = log.clone() as Arc<dyn EventPublisher>;
    let source = log as Arc<dyn KafkaWalSource>;
    let spool_root_for_fake = data_dir.clone();
    let wal_reader_factory = Arc::new(move |symbol: &Symbol| {
        let dir = data_dir
            .join(crate::engine::symbol_storage_name(symbol))
            .join("wal");
        Arc::new(FileWalReader::new(dir)) as Arc<dyn WalReader>
    });
    KafkaRuntime {
        publisher,
        event_publisher,
        source,
        wal_reader_factory,
        spool_root: spool_root_for_fake,
    }
}
