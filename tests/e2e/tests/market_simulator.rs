//! Market simulator E2E: synthetic bots place orders/trades through OAuth + gateway.

mod common;

use std::env;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use futures_util::stream::SplitStream;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type WsRead = SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ./scripts/e2e.sh (Docker Kafka/S3/PostgreSQL and built binaries)"]
async fn market_simulator_produces_book_and_trades() {
    if let Err(error) = run_scenario().await {
        panic!("Market simulator E2E failed: {error}");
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
    let pod_data_dir = work_dir.join("simulator-pod-data");
    if pod_data_dir.exists() {
        fs::remove_dir_all(&pod_data_dir)
            .map_err(|error| format!("clear {}: {error}", pod_data_dir.display()))?;
    }

    let binaries = [
        ("engine-pod", bin_dir.join("engine-pod")),
        ("order-gateway", bin_dir.join("order-gateway")),
        ("market-data", bin_dir.join("market-data")),
        ("identity", bin_dir.join("identity")),
        ("market-simulator", bin_dir.join("market-simulator")),
    ];
    for (name, binary) in &binaries {
        if !binary.exists() {
            return Err(format!(
                "missing {name} binary {}; run ./scripts/e2e.sh",
                binary.display()
            ));
        }
    }
    let binary = |name: &str| {
        binaries
            .iter()
            .find(|(candidate, _)| *candidate == name)
            .map(|(_, path)| path.clone())
            .expect("checked binary")
    };

    let kafka_brokers =
        env::var("E2E_KAFKA_BROKERS").unwrap_or_else(|_| "127.0.0.1:9092".to_string());
    let database_url = env::var("E2E_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://exchange:exchange@127.0.0.1:55432/identity".to_string());
    let s3_endpoint =
        env::var("E2E_S3_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_string());
    let pod_addr = "127.0.0.1:50065".to_string();
    let gateway_addr = "127.0.0.1:18091".to_string();
    let market_data_addr = "127.0.0.1:18093".to_string();
    let identity_addr = "127.0.0.1:18092".to_string();
    let pod_url = format!("http://{pod_addr}");
    let gateway_url = format!("http://{gateway_addr}");
    let market_data_url = format!("http://{market_data_addr}");
    let identity_url = format!("http://{identity_addr}");

    let pod_envs = vec![
        ("ENGINE_POD_ADDR", pod_addr.clone()),
        ("ENGINE_POD_SYMBOLS", "SIM-USD".to_string()),
        ("ENGINE_POD_MAILBOX_CAPACITY", "1024".to_string()),
        ("ENGINE_POD_DATA_DIR", pod_data_dir.display().to_string()),
        (
            "ENGINE_POD_CHECKPOINT_URL",
            "s3://exchange-checkpoints/e2e-simulator".to_string(),
        ),
        ("ENGINE_POD_CHECKPOINT_INTERVAL", "10000".to_string()),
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
        ("AWS_ENDPOINT_URL_S3", s3_endpoint),
        ("AWS_ALLOW_HTTP", "true".to_string()),
    ];
    let gateway_envs = vec![
        ("ORDER_GATEWAY_ADDR", gateway_addr.clone()),
        ("ORDER_GATEWAY_POD_URL", pod_url.clone()),
        (
            "ORDER_GATEWAY_JWKS_URL",
            format!("{identity_url}/.well-known/jwks.json"),
        ),
        ("ORDER_GATEWAY_JWT_ISSUER", identity_url.clone()),
        ("ORDER_GATEWAY_SYMBOLS", "SIM-USD:0.01:0.0001".to_string()),
        ("ORDER_GATEWAY_REQUEST_TIMEOUT_MS", "5000".to_string()),
    ];
    let market_data_envs = vec![
        ("MARKET_DATA_ADDR", market_data_addr.clone()),
        ("MARKET_DATA_ENGINE_URL", pod_url.clone()),
        ("MARKET_DATA_KAFKA_BROKERS", kafka_brokers.clone()),
        ("MARKET_DATA_KAFKA_TOPIC", "market.events".to_string()),
        ("MARKET_DATA_DATABASE_URL", database_url),
        (
            "MARKET_DATA_HISTORY_GROUP_ID",
            "market-data-sim-e2e-history".to_string(),
        ),
        ("MARKET_DATA_SYMBOLS", "SIM-USD:0.01:0.0001".to_string()),
        ("MARKET_DATA_MAX_SUBSCRIPTIONS", "100".to_string()),
        ("MARKET_DATA_SLOW_QUEUE", "64".to_string()),
        ("MARKET_DATA_IDLE_TIMEOUT_SECONDS", "60".to_string()),
        ("MARKET_DATA_SNAPSHOT_TIMEOUT_MS", "5000".to_string()),
    ];
    let simulator_envs = vec![
        ("MARKET_SIM_IDENTITY_URL", identity_url.clone()),
        ("MARKET_SIM_GATEWAY_URL", gateway_url.clone()),
        ("MARKET_SIM_PRIVATE_WS_URL", "off".to_string()),
        ("MARKET_SIM_FEED_MODE", "synthetic".to_string()),
        (
            "MARKET_SIM_MARKETS",
            "SIM-USD:100.00:0.01:0.0001".to_string(),
        ),
        ("MARKET_SIM_BINANCE_CLIENT", "off".to_string()),
        ("MARKET_SIM_COINBASE_CLIENT", "off".to_string()),
        (
            "MARKET_SIM_SPREAD_CLIENTS",
            "cli_e2e_1:e2e-secret-1".to_string(),
        ),
        (
            "MARKET_SIM_FLOW_CLIENTS",
            "cli_e2e_2:e2e-secret-2".to_string(),
        ),
        ("MARKET_SIM_TICK_MS", "100".to_string()),
        ("MARKET_SIM_FLOW_MS", "80".to_string()),
        ("MARKET_SIM_REPRICE_MS", "100".to_string()),
        ("MARKET_SIM_QUOTE_STALE_MS", "2000".to_string()),
        ("MARKET_SIM_MAX_ORDER_AGE_MS", "1000".to_string()),
        ("MARKET_SIM_SPREAD_LEVELS", "3".to_string()),
        ("MARKET_SIM_SPREAD_TICKS", "3".to_string()),
        ("MARKET_SIM_SPREAD_LEVEL_SPACING_TICKS", "2".to_string()),
        ("MARKET_SIM_SPREAD_LOTS", "100".to_string()),
        ("MARKET_SIM_FLOW_LOTS", "50".to_string()),
        ("MARKET_SIM_VENUE_LOTS", "100".to_string()),
        ("MARKET_SIM_SEED", "7".to_string()),
    ];

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| format!("build HTTP client: {error}"))?;

    let identity_envs = common::identity_envs(&identity_addr, &work_dir, "market-simulator");
    let _identity = ProcessGuard::spawn(
        "simulator identity",
        &binary("identity"),
        &identity_envs,
        &logs_dir.join("simulator-identity.log"),
    )?;
    common::wait_health(&client, &identity_url, Duration::from_secs(20)).await?;

    let _pod = ProcessGuard::spawn(
        "simulator engine-pod",
        &binary("engine-pod"),
        &pod_envs,
        &logs_dir.join("simulator-pod.log"),
    )?;
    wait_tcp(&pod_addr, Duration::from_secs(20)).await?;

    let _gateway = ProcessGuard::spawn(
        "simulator order-gateway",
        &binary("order-gateway"),
        &gateway_envs,
        &logs_dir.join("simulator-gateway.log"),
    )?;
    wait_health(&client, &gateway_url, Duration::from_secs(20)).await?;

    let _market_data = ProcessGuard::spawn(
        "simulator market-data",
        &binary("market-data"),
        &market_data_envs,
        &logs_dir.join("simulator-market-data.log"),
    )?;
    wait_health(&client, &market_data_url, Duration::from_secs(20)).await?;

    let ws_url = format!("ws://{market_data_addr}/v1/ws/market");
    let (ws, _) = connect_async(&ws_url)
        .await
        .map_err(|error| format!("connect public WS: {error}"))?;
    let (mut write, mut read) = ws.split();
    write
        .send(Message::Text(
            json!({
                "op": "subscribe",
                "id": "sim-sub",
                "symbol": "SIM-USD",
                "channels": ["book", "trades"]
            })
            .to_string()
            .into(),
        ))
        .await
        .map_err(|error| format!("subscribe WS: {error}"))?;

    let _simulator = ProcessGuard::spawn(
        "market-simulator",
        &binary("market-simulator"),
        &simulator_envs,
        &logs_dir.join("market-simulator.log"),
    )?;

    let trade = wait_for_trade(&mut read, Duration::from_secs(20)).await?;
    assert_eq!(trade["type"], "trade");
    assert_eq!(trade["symbol"], "SIM-USD");
    assert!(trade["price"].as_str().is_some());
    assert!(trade["quantity"].as_str().is_some());
    assert!(trade["offset"].as_u64().is_some());

    let book_url = format!("{market_data_url}/v1/book/SIM-USD?depth=5");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let response = client
            .get(&book_url)
            .send()
            .await
            .map_err(|error| format!("GET {book_url}: {error}"))?;
        if response.status().is_success() {
            let book = response
                .json::<Value>()
                .await
                .map_err(|error| format!("decode book: {error}"))?;
            let has_bids = book["bids"]
                .as_array()
                .is_some_and(|levels| !levels.is_empty());
            let has_asks = book["asks"]
                .as_array()
                .is_some_and(|levels| !levels.is_empty());
            if has_bids && has_asks {
                assert_eq!(book["symbol"], "SIM-USD");
                println!("market-simulator bots produced trades and book depth");
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for SIM-USD book depth; last={book_url}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_trade(read: &mut WsRead, timeout: Duration) -> Result<Value, String> {
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .ok_or_else(|| "timed out waiting for simulator trade".to_string())?;
        match tokio::time::timeout(remaining, read.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                let value: Value = serde_json::from_str(text.as_str())
                    .map_err(|error| format!("decode WS JSON: {error}"))?;
                if value["type"] == "trade" {
                    return Ok(value);
                }
            }
            Ok(Some(Ok(Message::Close(Some(frame))))) => {
                return Err(format!("WS closed: {}", frame.reason));
            }
            Ok(Some(Ok(Message::Close(None)))) => return Err("WS closed".to_string()),
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(error))) => return Err(format!("WS error: {error}")),
            Ok(None) => return Err("WS stream ended".to_string()),
            Err(_) => return Err("timed out waiting for simulator trade".to_string()),
        }
    }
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
