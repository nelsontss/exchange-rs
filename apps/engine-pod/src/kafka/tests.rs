use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};
use tokio::time::{sleep, timeout};

use super::test_support::FakeKafka;
use super::{
    FileWalReader, KafkaConfig, KafkaError, KafkaWalSource, RdKafkaWalPublisher, RdKafkaWalSource,
    WalPublisher,
};
use crate::checkpoint::{CheckpointError, CheckpointStore, decode_checkpoint};
use crate::engine::clock::SystemClock;
use crate::engine::symbol_actor::{SymbolHandle, WalProjectorSpawn};
use crate::engine::symbol_engine::SymbolEngine;
use crate::engine::{CancelAck, CancelRejectCode, CancelRequest, Order, Pod, PodConfig, SubmitAck};
use crate::wal::{FileSegmentLog, WalCommand, WalRecord};

fn order(request_id: &str, side: Side, price: i64, quantity: u64) -> Order {
    Order {
        symbol: Symbol::from("BTC-USD"),
        request_id: RequestId::from(request_id),
        participant: ParticipantId::from("alice"),
        side,
        price,
        quantity,
        time_in_force: TimeInForce::Gtc,
    }
}

fn wal_records(count: u64) -> Vec<WalRecord> {
    (1..=count)
        .map(|seq| WalRecord {
            symbol_seq: seq,
            ts: seq as i64,
            command: WalCommand::Submit(order(&format!("req-{seq}"), Side::Sell, 100, 1)),
        })
        .collect()
}

#[tokio::test]
async fn fake_kafka_publish_and_offset_recovery() {
    let log = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let symbol = Symbol::from("BTC-USD");
    let records = wal_records(2);
    let published = log.publish(&symbol, &records).await.expect("publish");
    assert_eq!(published.seq, 2);
    assert_eq!(published.position.topic, "engine.wal.commands");

    let recovered = log.read_symbol(&symbol, None, 0).await.expect("read all");
    assert_eq!(recovered.records, records);
    assert_eq!(recovered.last_position, Some(published.position.clone()));

    let tail = log
        .read_symbol(&symbol, Some(&published.position), 2)
        .await
        .expect("read empty tail");
    assert!(tail.records.is_empty());

    let third = wal_records(3);
    let published_third = log
        .publish(&symbol, &third[2..])
        .await
        .expect("publish third");
    let tail = log
        .read_symbol(&symbol, Some(&published.position), 2)
        .await
        .expect("read tail");
    assert_eq!(tail.records, vec![third[2].clone()]);
    assert_eq!(tail.last_position, Some(published_third.position.clone()));
}

#[tokio::test]
async fn fake_kafka_reports_retention_gap() {
    let log = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let symbol = Symbol::from("BTC-USD");
    let records = wal_records(2);
    let published = log.publish(&symbol, &records).await.expect("publish");
    log.set_log_start(published.position.partition, published.position.offset + 2);
    let error = log
        .read_symbol(&symbol, Some(&published.position), 2)
        .await
        .expect_err("retention gap must fail");
    assert!(matches!(error, KafkaError::Backend(_)), "got {error:?}");
}

#[tokio::test]
async fn rdkafka_mock_cluster_publishes_and_reads_offsets() {
    let cluster = rdkafka::mocking::MockCluster::new(1).expect("mock cluster");
    let topic = "engine.wal.commands.test";
    cluster.create_topic(topic, 4, 1).expect("create topic");
    let config = KafkaConfig::new(cluster.bootstrap_servers(), topic);

    let publisher = RdKafkaWalPublisher::new(&config).expect("producer");
    let source = RdKafkaWalSource::new(&config);
    let symbol = Symbol::from("BTC-USD");
    let records = wal_records(2);

    let published = publisher
        .publish(&symbol, &records)
        .await
        .expect("publish to mock cluster");
    assert_eq!(published.seq, 2);
    assert_eq!(published.position.topic, topic);

    let recovered = timeout(Duration::from_secs(10), async {
        loop {
            match source.read_symbol(&symbol, None, 0).await {
                Ok(recovered) if recovered.records.len() == 2 => break recovered,
                Ok(_) => sleep(Duration::from_millis(20)).await,
                Err(error) => panic!("mock cluster read failed: {error}"),
            }
        }
    })
    .await
    .expect("mock cluster recovery within timeout");

    assert_eq!(recovered.records, records);
    assert_eq!(recovered.last_position, Some(published.position.clone()));

    let third = wal_records(3);
    let next_position = publisher
        .publish(&symbol, &third[2..])
        .await
        .expect("publish third");
    let tail = timeout(
        Duration::from_secs(5),
        source.read_symbol(&symbol, Some(&published.position), 2),
    )
    .await
    .expect("tail read within timeout")
    .expect("tail read");
    assert_eq!(tail.records, vec![third[2].clone()]);
    assert_eq!(tail.last_position, Some(next_position.position));
}

struct NoopCheckpointStore;

#[async_trait]
impl CheckpointStore for NoopCheckpointStore {
    async fn load(&self) -> Result<Option<Vec<u8>>, CheckpointError> {
        Ok(None)
    }

    async fn store(&self, _bytes: Vec<u8>) -> Result<(), CheckpointError> {
        Ok(())
    }
}

fn test_segment(wal_dir: &std::path::Path) -> (FileSegmentLog, Vec<WalRecord>) {
    FileSegmentLog::open(wal_dir, 0).expect("open segment log")
}

#[tokio::test]
async fn blocked_publish_does_not_block_actor_and_ships_in_sequence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let symbol = Symbol::from("BTC-USD");
    let wal_dir = dir.path().join("BTC-USD").join("wal");
    let (store, recovered) = test_segment(&wal_dir);
    assert!(recovered.is_empty());
    let log = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let (entered_rx, release_tx) = log.block_next_publish();
    let handle = SymbolHandle::spawn(
        &symbol,
        8,
        SymbolEngine::new(symbol.clone()),
        Box::new(store),
        Arc::new(NoopCheckpointStore),
        Arc::new(SystemClock),
        u64::MAX,
        0,
        0,
        Some(WalProjectorSpawn {
            wal_reader: Arc::new(FileWalReader::new(&wal_dir)),
            publisher: log.clone(),
            shipped_seq: 0,
            shipped_position: None,
        }),
        None,
    );

    let first = handle
        .try_submit(order("req-1", Side::Sell, 100, 1))
        .expect("enqueue");
    let first_ack = timeout(Duration::from_secs(1), first)
        .await
        .expect("first reply")
        .expect("first reply result")
        .expect("accepted");
    assert!(matches!(first_ack, SubmitAck::Accepted { .. }));

    timeout(Duration::from_secs(1), entered_rx)
        .await
        .expect("projector enters publish")
        .expect("entered signal");

    // Publisher is blocked, yet the actor processes and replies to another command.
    let second = handle
        .try_submit(order("req-2", Side::Sell, 101, 2))
        .expect("enqueue");
    let second_ack = timeout(Duration::from_secs(1), second)
        .await
        .expect("second reply")
        .expect("second reply result")
        .expect("accepted");
    assert!(matches!(second_ack, SubmitAck::Accepted { .. }));
    assert_eq!(log.record_count(), 0);

    release_tx.send(()).expect("release publish");
    timeout(Duration::from_secs(2), async {
        loop {
            if log.records_for(&symbol).len() == 2 {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("projector ships both records");
    let shipped = log.records_for(&symbol);
    assert_eq!(
        shipped
            .iter()
            .map(|(_, r)| r.symbol_seq)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
}

#[tokio::test]
async fn projector_retries_failed_publish_from_same_sequence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let symbol = Symbol::from("BTC-USD");
    let wal_dir = dir.path().join("BTC-USD").join("wal");
    let (store, _) = test_segment(&wal_dir);
    let log = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    log.fail_next(2);
    let handle = SymbolHandle::spawn(
        &symbol,
        8,
        SymbolEngine::new(symbol.clone()),
        Box::new(store),
        Arc::new(NoopCheckpointStore),
        Arc::new(SystemClock),
        u64::MAX,
        0,
        0,
        Some(WalProjectorSpawn {
            wal_reader: Arc::new(FileWalReader::new(&wal_dir)),
            publisher: log.clone(),
            shipped_seq: 0,
            shipped_position: None,
        }),
        None,
    );
    let reply = handle
        .try_submit(order("req-1", Side::Sell, 100, 1))
        .expect("enqueue");
    reply.await.expect("reply").expect("accepted");
    timeout(Duration::from_secs(3), async {
        loop {
            if log.records_for(&symbol).len() == 1 {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("eventually ships after retries");
    let shipped = log.records_for(&symbol);
    assert_eq!(shipped[0].1.symbol_seq, 1);
}

struct CapturingCheckpointStore {
    stored: Mutex<Vec<Vec<u8>>>,
}

#[async_trait]
impl CheckpointStore for CapturingCheckpointStore {
    async fn load(&self) -> Result<Option<Vec<u8>>, CheckpointError> {
        Ok(None)
    }

    async fn store(&self, bytes: Vec<u8>) -> Result<(), CheckpointError> {
        self.stored.lock().expect("stored lock").push(bytes);
        Ok(())
    }
}

#[tokio::test]
async fn checkpoint_waits_for_projection_and_records_kafka_position() {
    let dir = tempfile::tempdir().expect("tempdir");
    let symbol = Symbol::from("BTC-USD");
    let wal_dir = dir.path().join("BTC-USD").join("wal");
    let (store, _) = test_segment(&wal_dir);
    let log = Arc::new(FakeKafka::new("engine.wal.commands", 4));
    let (entered_rx, release_tx) = log.block_next_publish();
    let checkpoint_store = Arc::new(CapturingCheckpointStore {
        stored: Mutex::new(Vec::new()),
    });
    let handle = SymbolHandle::spawn(
        &symbol,
        8,
        SymbolEngine::new(symbol.clone()),
        Box::new(store),
        checkpoint_store.clone(),
        Arc::new(SystemClock),
        1,
        0,
        0,
        Some(WalProjectorSpawn {
            wal_reader: Arc::new(FileWalReader::new(&wal_dir)),
            publisher: log.clone(),
            shipped_seq: 0,
            shipped_position: None,
        }),
        None,
    );

    let reply = handle
        .try_submit(order("req-1", Side::Sell, 100, 1))
        .expect("enqueue");
    reply.await.expect("reply").expect("accepted");
    timeout(Duration::from_secs(1), entered_rx)
        .await
        .expect("publish blocked")
        .expect("entered signal");
    sleep(Duration::from_millis(30)).await;
    assert!(
        checkpoint_store
            .stored
            .lock()
            .expect("stored lock")
            .is_empty(),
        "checkpoint must wait for Kafka shipping"
    );

    release_tx.send(()).expect("release publish");
    let stored = timeout(Duration::from_secs(2), async {
        loop {
            if let Some(bytes) = checkpoint_store
                .stored
                .lock()
                .expect("stored lock")
                .first()
                .cloned()
            {
                break bytes;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("checkpoint stored after shipping");
    let checkpoint = decode_checkpoint(&stored).expect("decode checkpoint");
    assert_eq!(checkpoint.last_symbol_seq, 1);
    let position = checkpoint
        .kafka_position
        .expect("checkpoint has kafka position");
    assert_eq!(position.topic, "engine.wal.commands");
    assert_eq!(position.partition, log.partition_for(&symbol));
    assert_eq!(position.offset, 0);

    timeout(Duration::from_secs(2), async {
        loop {
            if !wal_dir.exists() {
                break;
            }
            let empty = std::fs::read_dir(&wal_dir)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(true);
            if empty {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("WAL segment trimmed after checkpoint");
}

fn cancel_req(participant: &str, order_id: u64) -> CancelRequest {
    CancelRequest {
        symbol: Symbol::from("BTC-USD"),
        request_id: RequestId::from(format!("cancel-{order_id}")),
        participant: ParticipantId::from(participant),
        order_id: OrderId::new(order_id),
    }
}

#[tokio::test]
async fn pod_node_loss_fallback_through_real_rdkafka_mock_cluster() {
    let cluster = rdkafka::mocking::MockCluster::new(1).expect("mock cluster");
    let topic = "engine.wal.commands.pod.test";
    cluster.create_topic(topic, 4, 1).expect("create topic");
    let data = tempfile::tempdir().expect("data dir");
    let checkpoints = tempfile::tempdir().expect("checkpoint dir");
    let data_dir = data.path().join("data");
    let config = PodConfig::new()
        .with_checkpoint_interval(2)
        .with_checkpoint_store_url(format!("file://{}", checkpoints.path().display()))
        .with_kafka(KafkaConfig::new(cluster.bootstrap_servers(), topic));
    let symbol = Symbol::from("BTC-USD");
    let wal_dir = data_dir.join("BTC-USD").join("wal");
    let checkpoint_file = checkpoints.path().join("BTC-USD").join("checkpoint");

    {
        let pod = Pod::open_with_config(&data_dir, vec![symbol.clone()], config.clone())
            .await
            .expect("open kafka pod");
        pod.submit(order("req-1", Side::Sell, 100, 5))
            .await
            .expect("submit");
        pod.submit(Order {
            participant: ParticipantId::from("bob"),
            ..order("req-2", Side::Buy, 100, 3)
        })
        .await
        .expect("submit");

        timeout(Duration::from_secs(10), async {
            loop {
                let wal_empty = std::fs::read_dir(&wal_dir)
                    .map(|mut entries| entries.next().is_none())
                    .unwrap_or(true);
                if wal_empty && checkpoint_file.exists() {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("checkpoint durable and WAL trimmed");

        pod.submit(order("req-3", Side::Sell, 101, 4))
            .await
            .expect("submit");

        let source = RdKafkaWalSource::new(&KafkaConfig::new(cluster.bootstrap_servers(), topic));
        timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(recovered) = source.read_symbol(&symbol, None, 0).await
                    && recovered.records.len() == 3
                {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("third record shipped to kafka");
    }

    std::fs::remove_dir_all(&data_dir).expect("remove local data");
    let pod = Pod::open_with_config(&data_dir, vec![symbol], config)
        .await
        .expect("fallback recovery via mock cluster");

    let taker_cancel = pod.cancel(cancel_req("bob", 2)).await.expect("cancel");
    assert!(matches!(
        taker_cancel,
        CancelAck::Rejected {
            code: CancelRejectCode::OrderNotActive
        }
    ));
    let resting_cancel = pod.cancel(cancel_req("alice", 3)).await.expect("cancel");
    assert!(matches!(resting_cancel, CancelAck::Cancelled { .. }));
    let next = pod
        .submit(order("req-4", Side::Sell, 102, 1))
        .await
        .expect("submit");
    let SubmitAck::Accepted { order } = next else {
        panic!("expected accepted");
    };
    assert_eq!(order.order_id, OrderId::new(4));
}
