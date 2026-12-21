//! Public market-data E2E: lazy snapshot seeding + live-only WebSocket stream.

mod common;

use std::env;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use futures_util::stream::SplitStream;
use futures_util::{SinkExt, StreamExt};
use reqwest::StatusCode;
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
#[ignore = "requires ./scripts/e2e.sh (Docker Kafka/S3 and built binaries)"]
async fn public_market_data_lazy_snapshot_and_live_ws() {
    if let Err(error) = run_scenario().await {
        panic!("Market-data E2E failed: {error}");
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
    let pod_data_dir = work_dir.join("market-data-pod-data");
    if pod_data_dir.exists() {
        fs::remove_dir_all(&pod_data_dir)
            .map_err(|error| format!("clear {}: {error}", pod_data_dir.display()))?;
    }

    let pod_binary = bin_dir.join("engine-pod");
    let gateway_binary = bin_dir.join("order-gateway");
    let market_data_binary = bin_dir.join("market-data");
    let identity_binary = bin_dir.join("identity");
    for binary in [
        &pod_binary,
        &gateway_binary,
        &market_data_binary,
        &identity_binary,
    ] {
        if !binary.exists() {
            return Err(format!(
                "missing binary {}; run ./scripts/e2e.sh",
                binary.display()
            ));
        }
    }

    let kafka_brokers =
        env::var("E2E_KAFKA_BROKERS").unwrap_or_else(|_| "127.0.0.1:9092".to_string());
    let database_url = env::var("E2E_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://exchange:exchange@127.0.0.1:55432/identity".to_string());
    let s3_endpoint =
        env::var("E2E_S3_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_string());
    let pod_addr = "127.0.0.1:50063".to_string();
    let gateway_addr = "127.0.0.1:18086".to_string();
    let market_data_addr = "127.0.0.1:18087".to_string();
    let identity_addr = "127.0.0.1:18082".to_string();
    let pod_url = format!("http://{pod_addr}");
    let gateway_url = format!("http://{gateway_addr}");
    let market_data_url = format!("http://{market_data_addr}");
    let identity_url = format!("http://{identity_addr}");

    let pod_envs = vec![
        ("ENGINE_POD_ADDR", pod_addr.clone()),
        ("ENGINE_POD_SYMBOLS", "ETH-USD".to_string()),
        ("ENGINE_POD_MAILBOX_CAPACITY", "1024".to_string()),
        ("ENGINE_POD_DATA_DIR", pod_data_dir.display().to_string()),
        (
            "ENGINE_POD_CHECKPOINT_URL",
            "s3://exchange-checkpoints/e2e-market-data".to_string(),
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
        (
            "ORDER_GATEWAY_SYMBOLS",
            "BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001".to_string(),
        ),
        ("ORDER_GATEWAY_REQUEST_TIMEOUT_MS", "5000".to_string()),
    ];
    let market_data_envs = vec![
        ("MARKET_DATA_ADDR", market_data_addr.clone()),
        ("MARKET_DATA_ENGINE_URL", pod_url.clone()),
        ("MARKET_DATA_KAFKA_BROKERS", kafka_brokers),
        ("MARKET_DATA_KAFKA_TOPIC", "market.events".to_string()),
        ("MARKET_DATA_DATABASE_URL", database_url),
        (
            "MARKET_DATA_HISTORY_GROUP_ID",
            "market-data-e2e-history".to_string(),
        ),
        (
            "MARKET_DATA_SYMBOLS",
            "BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001".to_string(),
        ),
        ("MARKET_DATA_MAX_SUBSCRIPTIONS", "100".to_string()),
        ("MARKET_DATA_SLOW_QUEUE", "64".to_string()),
        ("MARKET_DATA_IDLE_TIMEOUT_SECONDS", "60".to_string()),
        ("MARKET_DATA_SNAPSHOT_TIMEOUT_MS", "5000".to_string()),
    ];

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| format!("build HTTP client: {error}"))?;
    let identity_envs = common::identity_envs(&identity_addr, &work_dir, "market-data");
    let _identity = ProcessGuard::spawn(
        "market-data identity",
        &identity_binary,
        &identity_envs,
        &logs_dir.join("market-data-identity.log"),
    )?;
    common::wait_health(&client, &identity_url, Duration::from_secs(20)).await?;
    let md1 = common::seeded_client_session(&client, &identity_url, common::E2E_CLIENT_1).await?;
    let md2 = common::seeded_client_session(&client, &identity_url, common::E2E_CLIENT_2).await?;

    let _pod = ProcessGuard::spawn(
        "market-data engine-pod",
        &pod_binary,
        &pod_envs,
        &logs_dir.join("market-data-pod.log"),
    )?;
    wait_tcp(&pod_addr, Duration::from_secs(20)).await?;

    let _gateway = ProcessGuard::spawn(
        "market-data order-gateway",
        &gateway_binary,
        &gateway_envs,
        &logs_dir.join("market-data-gateway.log"),
    )?;
    wait_health(&client, &gateway_url, Duration::from_secs(20)).await?;

    let market_data = ProcessGuard::spawn(
        "market-data service",
        &market_data_binary,
        &market_data_envs,
        &logs_dir.join("market-data.log"),
    )?;
    wait_health(&client, &market_data_url, Duration::from_secs(20)).await?;

    let orders_url = format!("{gateway_url}/v1/orders");
    let book_url = format!("{market_data_url}/v1/book/ETH-USD?depth=5");
    let ws_url = format!("ws://{market_data_addr}/v1/ws/market");

    let (ws, _) = connect_async(&ws_url)
        .await
        .map_err(|error| format!("WS connect: {error}"))?;
    let (mut write, mut read) = ws.split();
    send_json(
        &mut write,
        json!({
            "op": "subscribe",
            "id": "sub-1",
            "symbol": "ETH-USD",
            "channels": ["book", "trades"]
        }),
    )
    .await?;
    send_json(&mut write, json!({"op": "ping", "id": "p-0"})).await?;
    let pong = read_ws_json(&mut read, Duration::from_secs(5)).await?;
    assert_eq!(pong["type"], "pong");
    assert_eq!(pong["id"], "p-0");

    // Unloaded symbol WS subscription receives live events without any REST snapshot call.
    let (status, body) = post_order(
        &client,
        &orders_url,
        &md1.access_token,
        json!({
            "request_id": "md-1",
            "symbol": "ETH-USD",
            "side": "buy",
            "price": "2000.50",
            "quantity": "1.0"
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "submit buy: {body}");

    let first = read_ws_json(&mut read, Duration::from_secs(5)).await?;
    assert_eq!(first["type"], "delta");
    assert_eq!(first["channel"], "book");
    assert_eq!(first["offset"], 1);
    assert_eq!(first["changes"][0]["side"], "buy");
    assert_eq!(first["changes"][0]["price"], "2000.50");
    assert_eq!(first["changes"][0]["quantity"], "1.0000");
    assert_public_only(&first);

    let second = read_ws_json(&mut read, Duration::from_secs(5)).await?;
    assert_eq!(second["type"], "delta");
    assert_eq!(second["offset"], 2);
    assert_eq!(second["changes"], json!([]));
    assert_eq!(second["bbo"]["bid"], json!(["2000.50", "1.0000"]));
    assert_eq!(second["bbo"]["ask"], Value::Null);

    let (status, body) = post_order(
        &client,
        &orders_url,
        &md2.access_token,
        json!({
            "request_id": "md-2",
            "symbol": "ETH-USD",
            "side": "sell",
            "price": "2000.50",
            "quantity": "0.4"
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "submit sell: {body}");

    let trade = read_ws_json(&mut read, Duration::from_secs(5)).await?;
    assert_eq!(trade["type"], "trade");
    assert_eq!(trade["channel"], "trades");
    assert_eq!(trade["offset"], 3);
    assert_eq!(trade["price"], "2000.50");
    assert_eq!(trade["quantity"], "0.4000");
    assert_eq!(trade["taker_side"], "sell");
    assert_public_only(&trade);

    let level = read_ws_json(&mut read, Duration::from_secs(5)).await?;
    assert_eq!(level["type"], "delta");
    assert_eq!(level["offset"], 4);
    assert_eq!(level["changes"][0]["quantity"], "0.6000");

    let bbo = read_ws_json(&mut read, Duration::from_secs(5)).await?;
    assert_eq!(bbo["type"], "delta");
    assert_eq!(bbo["offset"], 5);
    assert_eq!(bbo["bbo"]["bid"], json!(["2000.50", "0.6000"]));

    // Public trade history is projected durably and served as OHLCV candles.
    let candles = wait_candles(&client, &market_data_url, "ETH-USD").await?;
    assert_eq!(candles["symbol"], "ETH-USD");
    assert_eq!(candles["interval"], "1m");
    let candle = &candles["candles"][0];
    assert_eq!(candle["open"], "2000.50");
    assert_eq!(candle["high"], "2000.50");
    assert_eq!(candle["low"], "2000.50");
    assert_eq!(candle["close"], "2000.50");
    assert_eq!(candle["volume"], "0.4000");
    assert!(candle["ts"].as_str().is_some());
    let bad_interval = client
        .get(format!("{market_data_url}/v1/candles/ETH-USD?interval=3m"))
        .send()
        .await
        .map_err(|error| format!("GET bad candles: {error}"))?;
    assert_eq!(bad_interval.status(), StatusCode::BAD_REQUEST);
    let unknown_symbol = client
        .get(format!("{market_data_url}/v1/candles/SOL-USD"))
        .send()
        .await
        .map_err(|error| format!("GET unknown candles: {error}"))?;
    assert_eq!(unknown_symbol.status(), StatusCode::NOT_FOUND);

    // First GET lazily seeds from engine snapshot and returns the current book.
    let snapshot = client
        .get(&book_url)
        .send()
        .await
        .map_err(|error| format!("GET book: {error}"))?;
    assert_eq!(snapshot.status(), StatusCode::OK);
    let snapshot: Value = snapshot
        .json()
        .await
        .map_err(|error| format!("decode book: {error}"))?;
    assert_eq!(snapshot["symbol"], "ETH-USD");
    assert_eq!(snapshot["offset"], 5);
    assert_eq!(snapshot["bids"], json!([["2000.50", "0.6000"]]));
    assert_eq!(snapshot["asks"], json!([]));

    // Subsequent GET is served from the same in-memory projection.
    let snapshot2: Value = client
        .get(&book_url)
        .send()
        .await
        .map_err(|error| format!("GET book 2: {error}"))?
        .json()
        .await
        .map_err(|error| format!("decode book 2: {error}"))?;
    assert_eq!(snapshot2["offset"], 5);
    assert_eq!(snapshot2["bids"], snapshot["bids"]);

    send_json(
        &mut write,
        json!({
            "op": "subscribe",
            "id": "bad-symbol",
            "symbol": "SOL-USD",
            "channels": ["book"]
        }),
    )
    .await?;
    let error = read_ws_json(&mut read, Duration::from_secs(5)).await?;
    assert_eq!(error["type"], "error");
    assert_eq!(error["code"], "unknown_symbol");
    send_json(&mut write, json!({"op": "ping", "id": "p-1"})).await?;
    let pong = read_ws_json(&mut read, Duration::from_secs(5)).await?;
    assert_eq!(pong["id"], "p-1");

    // Restart market-data: WS live works immediately; first GET lazily re-seeds book.
    drop(market_data);
    let _market_data_restarted = ProcessGuard::spawn(
        "market-data service restarted",
        &market_data_binary,
        &market_data_envs,
        &logs_dir.join("market-data-restart.log"),
    )?;
    wait_health(&client, &market_data_url, Duration::from_secs(20)).await?;

    let (ws, _) = connect_async(&ws_url)
        .await
        .map_err(|error| format!("WS reconnect: {error}"))?;
    let (mut write, mut read) = ws.split();
    send_json(
        &mut write,
        json!({
            "op": "subscribe",
            "id": "sub-restart",
            "symbol": "ETH-USD",
            "channels": ["book", "trades"]
        }),
    )
    .await?;
    send_json(&mut write, json!({"op": "ping", "id": "p-restart"})).await?;
    let pong = read_ws_json(&mut read, Duration::from_secs(5)).await?;
    assert_eq!(pong["id"], "p-restart");

    // PostgreSQL trade history survives market-data restart.
    let candles = wait_candles(&client, &market_data_url, "ETH-USD").await?;
    assert_eq!(candles["candles"][0]["volume"], "0.4000");

    let (status, body) = post_order(
        &client,
        &orders_url,
        &md1.access_token,
        json!({
            "request_id": "md-3",
            "symbol": "ETH-USD",
            "side": "buy",
            "price": "2000.00",
            "quantity": "0.2"
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "submit after restart: {body}");
    let delta = read_ws_json(&mut read, Duration::from_secs(5)).await?;
    assert_eq!(delta["type"], "delta");
    assert_eq!(delta["offset"], 6);
    assert_eq!(delta["changes"][0]["price"], "2000.00");
    assert_eq!(delta["changes"][0]["quantity"], "0.2000");

    let snapshot: Value = client
        .get(&book_url)
        .send()
        .await
        .map_err(|error| format!("GET book after restart: {error}"))?
        .json()
        .await
        .map_err(|error| format!("decode book after restart: {error}"))?;
    assert_eq!(snapshot["offset"], 6);
    assert_eq!(
        snapshot["bids"],
        json!([["2000.50", "0.6000"], ["2000.00", "0.2000"]])
    );

    // A second trade at a different price verifies OHLCV aggregation in SQL.
    let (status, body) = post_order(
        &client,
        &orders_url,
        &md2.access_token,
        json!({
            "request_id": "md-4",
            "symbol": "ETH-USD",
            "side": "sell",
            "price": "2000.00",
            "quantity": "0.7"
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "submit crossing sell: {body}");
    let day_candles = wait_day_candle(&client, &market_data_url).await?;
    let candle = &day_candles["candles"][0];
    assert_eq!(candle["open"], "2000.50");
    assert_eq!(candle["high"], "2000.50");
    assert_eq!(candle["low"], "2000.00");
    assert_eq!(candle["close"], "2000.00");
    assert_eq!(candle["volume"], "1.1000");

    println!("public market-data lazy snapshot + live WS + candles ok");
    Ok(())
}

fn assert_public_only(message: &Value) {
    let object = message.as_object().expect("message object");
    for private_key in [
        "participant",
        "order_id",
        "request_id",
        "fill_id",
        "client_id",
    ] {
        assert!(
            !object.contains_key(private_key),
            "public message exposed {private_key}: {message}"
        );
    }
    assert!(!message.to_string().contains("acct-"));
}

async fn send_json(
    write: &mut futures_util::stream::SplitSink<
        WebSocketStream<MaybeTlsStream<TcpStream>>,
        Message,
    >,
    value: Value,
) -> Result<(), String> {
    write
        .send(Message::Text(value.to_string().into()))
        .await
        .map_err(|error| format!("WS send: {error}"))
}

async fn read_ws_json(read: &mut WsRead, timeout: Duration) -> Result<Value, String> {
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .ok_or_else(|| "timed out waiting for WS message".to_string())?;
        match tokio::time::timeout(remaining, read.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                let value: Value = serde_json::from_str(text.as_str())
                    .map_err(|error| format!("decode WS JSON: {error}"))?;
                return Ok(value);
            }
            Ok(Some(Ok(Message::Close(_)))) => return Err("WS closed".to_string()),
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(error))) => return Err(format!("WS error: {error}")),
            Ok(None) => return Err("WS stream ended".to_string()),
            Err(_) => return Err("timed out waiting for WS message".to_string()),
        }
    }
}

async fn post_order(
    client: &reqwest::Client,
    url: &str,
    access_token: &str,
    body: Value,
) -> Result<(StatusCode, Value), String> {
    let response = client
        .post(url)
        .header("authorization", format!("Bearer {access_token}"))
        .json(&body)
        .send()
        .await
        .map_err(|error| format!("POST {url}: {error}"))?;
    let status = response.status();
    let body = response
        .json::<Value>()
        .await
        .map_err(|error| format!("decode response from {url}: {error}"))?;
    Ok((status, body))
}

async fn wait_day_candle(client: &reqwest::Client, market_data_url: &str) -> Result<Value, String> {
    let url = format!("{market_data_url}/v1/candles/ETH-USD?interval=1d&limit=10");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(response) = client.get(&url).send().await
            && response.status().is_success()
        {
            let body: Value = response
                .json()
                .await
                .map_err(|error| format!("decode day candles: {error}"))?;
            if body["candles"][0]["volume"] == "1.1000" {
                return Ok(body);
            }
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for day candle at {url}"));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_candles(
    client: &reqwest::Client,
    market_data_url: &str,
    symbol: &str,
) -> Result<Value, String> {
    let url = format!("{market_data_url}/v1/candles/{symbol}?interval=1m&limit=10");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(response) = client.get(&url).send().await
            && response.status().is_success()
        {
            let body: Value = response
                .json()
                .await
                .map_err(|error| format!("decode candles: {error}"))?;
            if body["candles"]
                .as_array()
                .is_some_and(|candles| !candles.is_empty())
            {
                return Ok(body);
            }
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for candles at {url}"));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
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
