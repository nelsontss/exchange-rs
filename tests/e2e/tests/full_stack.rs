//! Full-stack E2E: REST order gateway -> engine pod -> WAL/checkpoint/Kafka.

use std::collections::HashSet;
use std::env;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use exchange_proto::exchange::v1::{
    DoneReason, FillRole, MarketEventEnvelope, PrivateReportEnvelope, Side as ProtoSide,
    market_event_envelope, private_report_envelope,
};
use object_store::ObjectStoreExt;
use object_store::parse_url_opts;
use prost::Message;
use rdkafka::ClientConfig;
use rdkafka::Message as KafkaMessage;
use rdkafka::config::FromClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use url::Url;

struct ProcessGuard {
    child: Option<Child>,
}

impl ProcessGuard {
    fn spawn(
        name: &str,
        binary: &Path,
        envs: &[(&str, String)],
        log_path: &Path,
    ) -> Result<Self, String> {
        let log = File::create(log_path)
            .map_err(|error| format!("create {name} log {}: {error}", log_path.display()))?;
        let stderr = log
            .try_clone()
            .map_err(|error| format!("clone {name} log handle: {error}"))?;
        let child = Command::new(binary)
            .envs(envs.iter().map(|(key, value)| (*key, value.as_str())))
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(stderr))
            .spawn()
            .map_err(|error| format!("spawn {name} ({}): {error}", binary.display()))?;
        Ok(Self { child: Some(child) })
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

struct KafkaRecord {
    key: String,
    payload: Vec<u8>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ./scripts/e2e.sh (Docker Kafka/S3 and built binaries)"]
async fn full_stack_submit_fill_cancel_and_recovery() {
    if let Err(error) = run_scenario().await {
        panic!("E2E scenario failed: {error}");
    }
}

async fn run_scenario() -> Result<(), String> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let root = manifest_dir
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| "cannot resolve workspace root".to_string())?
        .to_path_buf();
    let bin_dir = env::var("E2E_BIN_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| root.join("target/debug"));
    let work_dir = env::var("E2E_WORK_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| root.join(".dev/e2e"));
    let logs_dir = work_dir.join("logs");
    fs::create_dir_all(&logs_dir)
        .map_err(|error| format!("create {}: {error}", logs_dir.display()))?;
    let pod_data_dir = work_dir.join("engine-pod-data");

    let pod_binary = bin_dir.join("engine-pod");
    let gateway_binary = bin_dir.join("order-gateway");
    if !pod_binary.exists() || !gateway_binary.exists() {
        return Err(format!(
            "missing binaries under {}; run ./scripts/e2e.sh",
            bin_dir.display()
        ));
    }

    let kafka_brokers =
        env::var("E2E_KAFKA_BROKERS").unwrap_or_else(|_| "127.0.0.1:9092".to_string());
    let s3_endpoint =
        env::var("E2E_S3_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_string());
    let redis_url =
        env::var("E2E_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    let pod_addr = env::var("E2E_POD_ADDR").unwrap_or_else(|_| "127.0.0.1:50061".to_string());
    let gateway_addr =
        env::var("E2E_GATEWAY_ADDR").unwrap_or_else(|_| "127.0.0.1:18081".to_string());
    let pod_url = format!("http://{pod_addr}");
    let gateway_url = format!("http://{gateway_addr}");
    let orders_url = format!("{gateway_url}/v1/orders");

    let pod_envs = vec![
        ("ENGINE_POD_ADDR", pod_addr.clone()),
        ("ENGINE_POD_SYMBOLS", "BTC-USD,ETH-USD".to_string()),
        ("ENGINE_POD_MAILBOX_CAPACITY", "1024".to_string()),
        ("ENGINE_POD_DATA_DIR", pod_data_dir.display().to_string()),
        (
            "ENGINE_POD_CHECKPOINT_URL",
            "s3://exchange-checkpoints/e2e".to_string(),
        ),
        ("ENGINE_POD_CHECKPOINT_INTERVAL", "4".to_string()),
        ("ENGINE_POD_KAFKA_BROKERS", kafka_brokers.clone()),
        ("ENGINE_POD_KAFKA_TOPIC", "engine.wal.commands".to_string()),
        ("ENGINE_POD_KAFKA_MARKET_TOPIC", "market.events".to_string()),
        (
            "ENGINE_POD_KAFKA_PRIVATE_TOPIC",
            "private.reports".to_string(),
        ),
        ("AWS_ACCESS_KEY_ID", "test".to_string()),
        ("AWS_SECRET_ACCESS_KEY", "test".to_string()),
        ("AWS_DEFAULT_REGION", "us-east-1".to_string()),
        ("AWS_ENDPOINT_URL_S3", s3_endpoint.clone()),
        ("AWS_ALLOW_HTTP", "true".to_string()),
    ];
    let gateway_envs = vec![
        ("ORDER_GATEWAY_ADDR", gateway_addr.clone()),
        ("ORDER_GATEWAY_POD_URL", pod_url.clone()),
        ("ORDER_GATEWAY_DEV_PARTICIPANT", "dev".to_string()),
        (
            "ORDER_GATEWAY_SYMBOLS",
            "BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001".to_string(),
        ),
        ("ORDER_GATEWAY_REQUEST_TIMEOUT_MS", "5000".to_string()),
        ("ORDER_GATEWAY_RATE_LIMIT_REDIS_URL", redis_url),
        ("ORDER_GATEWAY_RATE_LIMIT_PER_SECOND", "1000".to_string()),
        ("ORDER_GATEWAY_RATE_LIMIT_BURST", "1000".to_string()),
        ("ORDER_GATEWAY_RATE_LIMIT_TIMEOUT_MS", "200".to_string()),
        ("ORDER_GATEWAY_RATE_LIMIT_FAIL_OPEN", "true".to_string()),
    ];

    let mut pod = ProcessGuard::spawn(
        "engine-pod",
        &pod_binary,
        &pod_envs,
        &logs_dir.join("engine-pod.log"),
    )?;
    wait_tcp(&pod_addr, Duration::from_secs(20)).await?;

    let _gateway = ProcessGuard::spawn(
        "order-gateway",
        &gateway_binary,
        &gateway_envs,
        &logs_dir.join("order-gateway.log"),
    )?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| format!("build HTTP client: {error}"))?;
    wait_health(&client, &gateway_url, Duration::from_secs(20)).await?;
    println!("health ok");

    // Resting buy: order 1.
    let (status, body) = post_order(
        &client,
        &orders_url,
        "acct-1",
        json!({
            "request_id": "req-001",
            "symbol": "BTC-USD",
            "side": "buy",
            "price": "100.50",
            "quantity": "1.5"
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "submit buy: {body}");
    assert_eq!(body["request_id"], "req-001");
    assert_eq!(body["order"]["order_id"], "1");
    assert_eq!(body["order"]["symbol"], "BTC-USD");
    assert_eq!(body["order"]["side"], "buy");
    assert_eq!(body["order"]["price"], "100.50");
    assert_eq!(body["order"]["quantity"], "1.5000");
    assert_eq!(body["order"]["time_in_force"], "gtc");

    // Crossing sell partially fills order 1 and creates trade; order 2 fully fills.
    let (status, body) = post_order(
        &client,
        &orders_url,
        "acct-2",
        json!({
            "request_id": "req-000",
            "symbol": "BTC-482",
            "side": "sell",
            "price": "100.50",
            "quantity": "0.5"
        }),
    )
    .await?;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "unknown symbol: {body}"
    );
    assert_eq!(body["error"]["code"], "unknown_symbol");

    let (status, body) = post_order(
        &client,
        &orders_url,
        "acct-2",
        json!({
            "request_id": "req-002",
            "symbol": "BTC-USD",
            "side": "sell",
            "price": "100.50",
            "quantity": "0.5"
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "submit sell: {body}");
    assert_eq!(body["order"]["order_id"], "2");
    assert_eq!(body["order"]["side"], "sell");
    assert_eq!(body["order"]["quantity"], "0.5000");

    // Post-only sell at the resting bid is rejected; still sequenced.
    let (status, body) = post_order(
        &client,
        &orders_url,
        "acct-1",
        json!({
            "request_id": "req-003",
            "symbol": "BTC-USD",
            "side": "sell",
            "price": "100.50",
            "quantity": "0.1",
            "time_in_force": "post_only"
        }),
    )
    .await?;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "post-only cross: {body}"
    );
    assert_eq!(body["error"]["code"], "would_cross");
    assert_eq!(body["error"]["request_id"], "req-003");

    // Cancel the remaining live buy, then repeat/unowned errors.
    let (status, body) = post_order(
        &client,
        &format!("{gateway_url}/v1/orders/1/cancel"),
        "acct-1",
        json!({"request_id": "req-004", "symbol": "BTC-USD"}),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "cancel live: {body}");
    assert_eq!(body["request_id"], "req-004");
    assert_eq!(body["order"]["order_id"], "1");
    assert_eq!(body["order"]["quantity"], "1.5000");

    let (status, body) = post_order(
        &client,
        &format!("{gateway_url}/v1/orders/1/cancel"),
        "acct-1",
        json!({"request_id": "req-005", "symbol": "BTC-USD"}),
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT, "cancel terminal: {body}");
    assert_eq!(body["error"]["code"], "order_not_active");

    let (status, body) = post_order(
        &client,
        &format!("{gateway_url}/v1/orders/999/cancel"),
        "acct-1",
        json!({"request_id": "req-006", "symbol": "BTC-USD"}),
    )
    .await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "cancel unknown: {body}");
    assert_eq!(body["error"]["code"], "order_not_found");

    // Gateway-side validation is rejected before sequencing.
    let (status, body) = post_order(
        &client,
        &orders_url,
        "acct-1",
        json!({
            "request_id": "req-007",
            "symbol": "BTC-USD",
            "side": "buy",
            "price": "100.505",
            "quantity": "0.1"
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "off-tick: {body}");
    assert_eq!(body["error"]["code"], "invalid_price");
    println!("REST flows ok");

    // The checkpoint at seq 4 must be uploaded to S3 before restart checks.
    let checkpoint = wait_checkpoint(&s3_endpoint, Duration::from_secs(20)).await?;
    assert!(!checkpoint.is_empty(), "checkpoint object is empty");
    println!("S3 checkpoint ok");

    // Allow the seq 5/6 projections to catch up before consuming topics.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let wal_records = consume_topic(
        &kafka_brokers,
        "engine.wal.commands",
        6,
        Duration::from_millis(500),
        Duration::from_secs(15),
    )?;
    assert!(
        wal_records.len() >= 6,
        "WAL topic records: {}",
        wal_records.len()
    );
    for record in &wal_records {
        assert_eq!(record.key, "BTC-USD");
        assert!(record.payload.len() >= 10);
        assert_eq!(&record.payload[..2], &1u16.to_le_bytes());
        let body_len = u32::from_le_bytes([
            record.payload[2],
            record.payload[3],
            record.payload[4],
            record.payload[5],
        ]) as usize;
        assert_eq!(record.payload.len(), 10 + body_len);
    }
    println!("WAL projection ok ({} records)", wal_records.len());

    let public_records = consume_topic(
        &kafka_brokers,
        "market.events",
        1,
        Duration::from_millis(1000),
        Duration::from_secs(15),
    )?;
    let mut public_events: Vec<MarketEventEnvelope> = public_records
        .iter()
        .filter(|record| record.key == "BTC-USD")
        .map(|record| {
            MarketEventEnvelope::decode(record.payload.as_slice())
                .map_err(|error| format!("decode market event: {error}"))
        })
        .collect::<Result<_, _>>()?;
    assert!(!public_events.is_empty(), "no public market events");
    public_events.sort_by_key(|event| event.offset);
    for (index, event) in public_events.iter().enumerate() {
        assert_eq!(
            event.offset,
            index as u64 + 1,
            "public offsets must be contiguous"
        );
        assert_eq!(event.symbol, "BTC-USD");
    }
    let trade = public_events
        .iter()
        .find_map(|event| match &event.kind {
            Some(market_event_envelope::Kind::Trade(trade)) => Some(trade),
            _ => None,
        })
        .expect("public trade from crossing fill");
    assert_eq!(trade.price_ticks, 10_050);
    assert_eq!(trade.quantity_lots, 5_000);
    assert_eq!(ProtoSide::try_from(trade.taker_side), Ok(ProtoSide::Sell));
    assert!(public_events.iter().any(|event| matches!(
        event.kind,
        Some(market_event_envelope::Kind::LevelChanged(_))
            | Some(market_event_envelope::Kind::BboChanged(_))
    )));
    println!("public market events ok ({} records)", public_events.len());

    let private_records = consume_topic(
        &kafka_brokers,
        "private.reports",
        10,
        Duration::from_millis(1000),
        Duration::from_secs(15),
    )?;
    let reports: Vec<PrivateReportEnvelope> = private_records
        .iter()
        .map(|record| {
            let report = PrivateReportEnvelope::decode(record.payload.as_slice())
                .map_err(|error| format!("decode private report: {error}"))?;
            assert_eq!(
                record.key,
                format!("{}:{}", report.participant, report.symbol)
            );
            Ok(report)
        })
        .collect::<Result<_, String>>()?;
    assert!(
        reports.len() >= 10,
        "private report records: {}",
        reports.len()
    );
    let mut event_ids = HashSet::new();
    for report in &reports {
        assert!(
            !report.event_id.is_empty(),
            "private report missing event_id"
        );
        assert!(
            event_ids.insert(report.event_id.clone()),
            "duplicate event_id {}",
            report.event_id
        );
    }

    let acct1: Vec<&PrivateReportEnvelope> = reports
        .iter()
        .filter(|report| report.participant == "acct-1")
        .collect();
    assert!(acct1.iter().any(|report| matches!(
        &report.kind,
        Some(private_report_envelope::Kind::Ack(ack))
            if ack.request_id == "req-001"
                && ack.order.as_ref().is_some_and(|order| order.order_id == "1")
    )));
    assert!(acct1.iter().any(|report| matches!(
        &report.kind,
        Some(private_report_envelope::Kind::Fill(fill))
            if fill.order_id == "1"
                && fill.request_id == "req-001"
                && fill.price_ticks == 10_050
                && fill.quantity_lots == 5_000
                && fill.role == FillRole::Maker as i32
                && fill.side == ProtoSide::Buy as i32
                && fill.taker_side == ProtoSide::Sell as i32
                && !fill.fill_id.is_empty()
    )));
    assert!(acct1.iter().any(|report| matches!(
        &report.kind,
        Some(private_report_envelope::Kind::Reject(reject))
            if reject.request_id == "req-003" && reject.code == "would_cross"
    )));
    assert!(acct1.iter().any(|report| matches!(
        &report.kind,
        Some(private_report_envelope::Kind::CancelAck(ack))
            if ack.request_id == "req-004"
                && ack.order.as_ref().is_some_and(|order| order.order_id == "1")
    )));
    assert!(acct1.iter().any(|report| matches!(
        &report.kind,
        Some(private_report_envelope::Kind::Reject(reject))
            if reject.request_id == "req-005" && reject.code == "order_not_active"
    )));
    assert!(acct1.iter().any(|report| matches!(
        &report.kind,
        Some(private_report_envelope::Kind::Reject(reject))
            if reject.request_id == "req-006" && reject.code == "order_not_found"
    )));
    assert!(acct1.iter().any(|report| matches!(
        &report.kind,
        Some(private_report_envelope::Kind::Done(done))
            if done.order_id == "1"
                && done.reason == DoneReason::Cancelled as i32
                && done.filled_lots == 5_000
                && done.remaining_lots == 10_000
    )));

    let acct2: Vec<&PrivateReportEnvelope> = reports
        .iter()
        .filter(|report| report.participant == "acct-2")
        .collect();
    assert!(acct2.iter().any(|report| matches!(
        &report.kind,
        Some(private_report_envelope::Kind::Fill(fill))
            if fill.order_id == "2"
                && fill.request_id == "req-002"
                && fill.role == FillRole::Taker as i32
                && fill.side == ProtoSide::Sell as i32
                && fill.taker_side == ProtoSide::Sell as i32
    )));
    assert!(acct2.iter().any(|report| matches!(
        &report.kind,
        Some(private_report_envelope::Kind::Done(done))
            if done.order_id == "2"
                && done.reason == DoneReason::Filled as i32
                && done.filled_lots == 5_000
                && done.remaining_lots == 0
    )));
    println!("private reports ok ({} records)", reports.len());

    // Normal pod restart: checkpoint + local WAL tail restore order-id state.
    pod.stop();
    pod = ProcessGuard::spawn(
        "engine-pod",
        &pod_binary,
        &pod_envs,
        &logs_dir.join("engine-pod.log"),
    )?;
    wait_tcp(&pod_addr, Duration::from_secs(20)).await?;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let (status, body) = post_order(
        &client,
        &orders_url,
        "acct-1",
        json!({
            "request_id": "req-008",
            "symbol": "BTC-USD",
            "side": "buy",
            "price": "101.00",
            "quantity": "0.1"
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "submit after restart: {body}");
    assert_eq!(body["order"]["order_id"], "3");
    println!("restart recovery ok");

    // Wait for the post-restart WAL frame to be shipped before simulating node loss.
    let wal_records = consume_topic(
        &kafka_brokers,
        "engine.wal.commands",
        7,
        Duration::from_millis(500),
        Duration::from_secs(15),
    )?;
    assert!(wal_records.len() >= 7);

    // Node-loss fallback: drop local WAL data, keep S3 checkpoint + Kafka log.
    pod.stop();
    if pod_data_dir.exists() {
        fs::remove_dir_all(&pod_data_dir)
            .map_err(|error| format!("remove pod data dir: {error}"))?;
    }
    pod = ProcessGuard::spawn(
        "engine-pod",
        &pod_binary,
        &pod_envs,
        &logs_dir.join("engine-pod.log"),
    )?;
    wait_tcp(&pod_addr, Duration::from_secs(20)).await?;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let (status, body) = post_order(
        &client,
        &orders_url,
        "acct-1",
        json!({
            "request_id": "req-009",
            "symbol": "BTC-USD",
            "side": "buy",
            "price": "102.00",
            "quantity": "0.1"
        }),
    )
    .await?;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "submit after node loss: {body}"
    );
    assert_eq!(body["order"]["order_id"], "4");
    println!("node-loss fallback ok");

    pod.stop();
    Ok(())
}

async fn post_order(
    client: &reqwest::Client,
    url: &str,
    participant: &str,
    body: Value,
) -> Result<(StatusCode, Value), String> {
    let (status, _, body) = post_order_raw(client, url, participant, body).await?;
    Ok((status, body))
}

async fn post_order_raw(
    client: &reqwest::Client,
    url: &str,
    participant: &str,
    body: Value,
) -> Result<(StatusCode, Option<String>, Value), String> {
    let response = client
        .post(url)
        .header("x-participant-id", participant)
        .json(&body)
        .send()
        .await
        .map_err(|error| format!("POST {url}: {error}"))?;
    let status = response.status();
    let retry_after = response
        .headers()
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let body = response
        .json::<Value>()
        .await
        .map_err(|error| format!("decode response from {url}: {error}"))?;
    Ok((status, retry_after, body))
}

async fn wait_tcp(addr: &str, timeout: Duration) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    loop {
        if TcpStream::connect(addr).await.is_ok() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for {addr}"));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_health(
    client: &reqwest::Client,
    base_url: &str,
    timeout: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    let url = format!("{base_url}/v1/health");
    loop {
        if let Ok(response) = client.get(&url).send().await
            && response.status().is_success()
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for {url}"));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_checkpoint(endpoint: &str, timeout: Duration) -> Result<Vec<u8>, String> {
    let url = Url::parse("s3://exchange-checkpoints/e2e").map_err(|error| error.to_string())?;
    let options = vec![
        ("aws_access_key_id", "test"),
        ("aws_secret_access_key", "test"),
        ("aws_default_region", "us-east-1"),
        ("aws_endpoint_url_s3", endpoint),
        ("aws_allow_http", "true"),
    ];
    let (store, base) = parse_url_opts(&url, options)
        .map_err(|error| format!("open checkpoint object store: {error}"))?;
    let path = base.join("BTC-USD").join("checkpoint");
    let deadline = Instant::now() + timeout;
    loop {
        match store.get(&path).await {
            Ok(result) => {
                let bytes = result
                    .bytes()
                    .await
                    .map_err(|error| format!("read checkpoint bytes: {error}"))?;
                if !bytes.is_empty() {
                    return Ok(bytes.to_vec());
                }
            }
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(format!("checkpoint store get: {error}")),
        }
        if Instant::now() >= deadline {
            return Err("timed out waiting for S3 checkpoint object".to_string());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn consume_topic(
    brokers: &str,
    topic: &str,
    min_messages: usize,
    idle: Duration,
    total_timeout: Duration,
) -> Result<Vec<KafkaRecord>, String> {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", brokers)
        .set("group.id", format!("e2e-{topic}"))
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest");
    let consumer = BaseConsumer::from_config(&config)
        .map_err(|error| format!("create Kafka consumer for {topic}: {error}"))?;
    let metadata = consumer
        .fetch_metadata(Some(topic), Duration::from_secs(5))
        .map_err(|error| format!("fetch metadata for {topic}: {error}"))?;
    let topic_meta = metadata
        .topics()
        .iter()
        .find(|meta| meta.name() == topic)
        .ok_or_else(|| format!("Kafka topic {topic} not found"))?;
    let partition_count = topic_meta.partitions().len();
    if partition_count == 0 {
        return Err(format!("Kafka topic {topic} has no partitions"));
    }
    let mut assignment = TopicPartitionList::new();
    for partition in 0..partition_count {
        assignment
            .add_partition_offset(topic, partition as i32, Offset::Beginning)
            .map_err(|error| format!("assign {topic}[{partition}]: {error}"))?;
    }
    consumer
        .assign(&assignment)
        .map_err(|error| format!("assign consumer for {topic}: {error}"))?;

    let start = Instant::now();
    let mut last_message = Instant::now();
    let mut records = Vec::new();
    while start.elapsed() < total_timeout {
        match consumer.poll(Duration::from_millis(200)) {
            Some(Ok(message)) => {
                let key = message
                    .key()
                    .map(|key| String::from_utf8_lossy(key).into_owned())
                    .unwrap_or_default();
                records.push(KafkaRecord {
                    key,
                    payload: message.payload().unwrap_or_default().to_vec(),
                });
                last_message = Instant::now();
            }
            Some(Err(error)) => return Err(format!("Kafka poll {topic}: {error}")),
            None => {
                if records.len() >= min_messages && last_message.elapsed() >= idle {
                    break;
                }
            }
        }
    }
    if records.len() < min_messages {
        return Err(format!(
            "timed out waiting for {min_messages} records on {topic}, got {}",
            records.len()
        ));
    }
    Ok(records)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ./scripts/e2e.sh (Docker Kafka/S3/Redis and built binaries)"]
async fn shared_redis_rate_limit_enforced_across_gateways_and_fail_open() {
    if let Err(error) = run_rate_limit_scenario().await {
        panic!("Rate-limit E2E scenario failed: {error}");
    }
}

async fn run_rate_limit_scenario() -> Result<(), String> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let root = manifest_dir
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| "cannot resolve workspace root".to_string())?
        .to_path_buf();
    let bin_dir = env::var("E2E_BIN_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| root.join("target/debug"));
    let work_dir = env::var("E2E_WORK_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| root.join(".dev/e2e"));
    let logs_dir = work_dir.join("logs");
    fs::create_dir_all(&logs_dir)
        .map_err(|error| format!("create {}: {error}", logs_dir.display()))?;
    let pod_data_dir = work_dir.join("rate-limit-pod-data");
    if pod_data_dir.exists() {
        fs::remove_dir_all(&pod_data_dir)
            .map_err(|error| format!("clear {}: {error}", pod_data_dir.display()))?;
    }

    let pod_binary = bin_dir.join("engine-pod");
    let gateway_binary = bin_dir.join("order-gateway");
    if !pod_binary.exists() || !gateway_binary.exists() {
        return Err(format!(
            "missing binaries under {}; run ./scripts/e2e.sh",
            bin_dir.display()
        ));
    }

    let kafka_brokers =
        env::var("E2E_KAFKA_BROKERS").unwrap_or_else(|_| "127.0.0.1:9092".to_string());
    let s3_endpoint =
        env::var("E2E_S3_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_string());
    let redis_url =
        env::var("E2E_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    let pod_addr = "127.0.0.1:50062".to_string();
    let gateway_a_addr = "127.0.0.1:18082".to_string();
    let gateway_b_addr = "127.0.0.1:18083".to_string();
    let gateway_fail_open_addr = "127.0.0.1:18084".to_string();
    let pod_url = format!("http://{pod_addr}");

    let pod_envs = vec![
        ("ENGINE_POD_ADDR", pod_addr.clone()),
        ("ENGINE_POD_SYMBOLS", "ETH-USD".to_string()),
        ("ENGINE_POD_MAILBOX_CAPACITY", "1024".to_string()),
        ("ENGINE_POD_DATA_DIR", pod_data_dir.display().to_string()),
        (
            "ENGINE_POD_CHECKPOINT_URL",
            "s3://exchange-checkpoints/e2e-rate-limit".to_string(),
        ),
        ("ENGINE_POD_CHECKPOINT_INTERVAL", "10000".to_string()),
        ("ENGINE_POD_KAFKA_BROKERS", kafka_brokers),
        ("ENGINE_POD_KAFKA_TOPIC", "engine.wal.commands".to_string()),
        ("ENGINE_POD_KAFKA_MARKET_TOPIC", "market.events".to_string()),
        (
            "ENGINE_POD_KAFKA_PRIVATE_TOPIC",
            "private.reports".to_string(),
        ),
        ("AWS_ACCESS_KEY_ID", "test".to_string()),
        ("AWS_SECRET_ACCESS_KEY", "test".to_string()),
        ("AWS_DEFAULT_REGION", "us-east-1".to_string()),
        ("AWS_ENDPOINT_URL_S3", s3_endpoint),
        ("AWS_ALLOW_HTTP", "true".to_string()),
    ];

    let mut pod = ProcessGuard::spawn(
        "rate-limit engine-pod",
        &pod_binary,
        &pod_envs,
        &logs_dir.join("rate-limit-pod.log"),
    )?;
    wait_tcp(&pod_addr, Duration::from_secs(20)).await?;

    let gateway_env = |addr: &str, redis: &str, fail_open: bool| {
        vec![
            ("ORDER_GATEWAY_ADDR", addr.to_string()),
            ("ORDER_GATEWAY_POD_URL", pod_url.clone()),
            ("ORDER_GATEWAY_DEV_PARTICIPANT", "dev".to_string()),
            (
                "ORDER_GATEWAY_SYMBOLS",
                "BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001".to_string(),
            ),
            ("ORDER_GATEWAY_REQUEST_TIMEOUT_MS", "5000".to_string()),
            ("ORDER_GATEWAY_RATE_LIMIT_REDIS_URL", redis.to_string()),
            ("ORDER_GATEWAY_RATE_LIMIT_PER_SECOND", "1".to_string()),
            ("ORDER_GATEWAY_RATE_LIMIT_BURST", "1".to_string()),
            ("ORDER_GATEWAY_RATE_LIMIT_TIMEOUT_MS", "100".to_string()),
            ("ORDER_GATEWAY_RATE_LIMIT_FAIL_OPEN", fail_open.to_string()),
        ]
    };

    let _gateway_a = ProcessGuard::spawn(
        "rate-limit gateway a",
        &gateway_binary,
        &gateway_env(&gateway_a_addr, &redis_url, true),
        &logs_dir.join("rate-limit-gateway-a.log"),
    )?;
    let _gateway_b = ProcessGuard::spawn(
        "rate-limit gateway b",
        &gateway_binary,
        &gateway_env(&gateway_b_addr, &redis_url, true),
        &logs_dir.join("rate-limit-gateway-b.log"),
    )?;
    let _gateway_fail_open = ProcessGuard::spawn(
        "rate-limit gateway fail-open",
        &gateway_binary,
        &gateway_env(&gateway_fail_open_addr, "redis://127.0.0.1:6399", true),
        &logs_dir.join("rate-limit-gateway-fail-open.log"),
    )?;

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| format!("build HTTP client: {error}"))?;
    let gateway_a = format!("http://{gateway_a_addr}");
    let gateway_b = format!("http://{gateway_b_addr}");
    let gateway_fail_open = format!("http://{gateway_fail_open_addr}");
    wait_health(&client, &gateway_a, Duration::from_secs(20)).await?;
    wait_health(&client, &gateway_b, Duration::from_secs(20)).await?;
    wait_health(&client, &gateway_fail_open, Duration::from_secs(20)).await?;

    let order = |request_id: &str| {
        json!({
            "request_id": request_id,
            "symbol": "ETH-USD",
            "side": "buy",
            "price": "2000.50",
            "quantity": "1.0"
        })
    };
    let orders_a = format!("{gateway_a}/v1/orders");
    let orders_b = format!("{gateway_b}/v1/orders");

    let (status, _, body) = post_order_raw(&client, &orders_a, "rl-acct-1", order("rl-1")).await?;
    assert_eq!(status, StatusCode::CREATED, "first request: {body}");

    let (status, retry_after, body) =
        post_order_raw(&client, &orders_b, "rl-acct-1", order("rl-2")).await?;
    assert_eq!(
        status,
        StatusCode::TOO_MANY_REQUESTS,
        "second gateway shares quota: {body}"
    );
    assert_eq!(body["error"]["code"], "rate_limited");
    assert!(retry_after.is_some(), "429 must include Retry-After");
    assert!(
        body["error"].get("request_id").is_none(),
        "limiter rejection omits request_id"
    );

    let (status, _, body) = post_order_raw(&client, &orders_a, "rl-acct-1", order("rl-3")).await?;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "retry: {body}");
    assert_eq!(body["error"]["code"], "rate_limited");

    let (status, _, body) = post_order_raw(&client, &orders_b, "rl-acct-2", order("rl-4")).await?;
    assert_eq!(status, StatusCode::CREATED, "other participant: {body}");

    for base in [&gateway_a, &gateway_b] {
        for _ in 0..5 {
            let response = client
                .get(format!("{base}/v1/health"))
                .send()
                .await
                .map_err(|error| format!("GET {base}/v1/health: {error}"))?;
            assert_eq!(response.status(), StatusCode::OK);
        }
    }

    let orders_fail_open = format!("{gateway_fail_open}/v1/orders");
    for request_id in ["fail-open-1", "fail-open-2"] {
        let (status, _, body) = post_order_raw(
            &client,
            &orders_fail_open,
            "rl-fail-open",
            order(request_id),
        )
        .await?;
        assert_eq!(
            status,
            StatusCode::CREATED,
            "Redis unavailable must fail open: {body}"
        );
    }
    println!("shared Redis rate limit + fail-open ok");

    pod.stop();
    Ok(())
}
