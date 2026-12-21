//! Private market-data E2E: JWT auth, participant isolation and live reports.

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
type WsWrite = futures_util::stream::SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;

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
async fn private_market_data_auth_isolation_and_reports() {
    if let Err(error) = run_scenario().await {
        panic!("Private market-data E2E failed: {error}");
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
    let pod_data_dir = work_dir.join("private-data-pod-data");
    if pod_data_dir.exists() {
        fs::remove_dir_all(&pod_data_dir)
            .map_err(|error| format!("clear {}: {error}", pod_data_dir.display()))?;
    }

    let pod_binary = bin_dir.join("engine-pod");
    let gateway_binary = bin_dir.join("order-gateway");
    let private_binary = bin_dir.join("private-market-data");
    let identity_binary = bin_dir.join("identity");
    for binary in [
        &pod_binary,
        &gateway_binary,
        &private_binary,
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
    let s3_endpoint =
        env::var("E2E_S3_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_string());
    let pod_addr = "127.0.0.1:50064".to_string();
    let gateway_addr = "127.0.0.1:18088".to_string();
    let private_addr = "127.0.0.1:18089".to_string();
    let identity_addr = "127.0.0.1:18083".to_string();
    let database_url = env::var("E2E_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://exchange:exchange@127.0.0.1:55432/identity".to_string());
    let pod_url = format!("http://{pod_addr}");
    let gateway_url = format!("http://{gateway_addr}");
    let private_url = format!("http://{private_addr}");
    let identity_url = format!("http://{identity_addr}");

    let pod_envs = vec![
        ("ENGINE_POD_ADDR", pod_addr.clone()),
        ("ENGINE_POD_SYMBOLS", "SOL-USD".to_string()),
        ("ENGINE_POD_MAILBOX_CAPACITY", "1024".to_string()),
        ("ENGINE_POD_DATA_DIR", pod_data_dir.display().to_string()),
        (
            "ENGINE_POD_CHECKPOINT_URL",
            "s3://exchange-checkpoints/e2e-private-data".to_string(),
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
        ("ORDER_GATEWAY_SYMBOLS", "SOL-USD:0.01:0.0001".to_string()),
        ("ORDER_GATEWAY_REQUEST_TIMEOUT_MS", "5000".to_string()),
    ];
    let private_envs = vec![
        ("PRIVATE_DATA_ADDR", private_addr.clone()),
        ("PRIVATE_DATA_KAFKA_BROKERS", kafka_brokers),
        ("PRIVATE_DATA_KAFKA_TOPIC", "private.reports".to_string()),
        ("PRIVATE_DATA_DATABASE_URL", database_url),
        (
            "PRIVATE_DATA_HISTORY_GROUP_ID",
            "private-data-e2e-history".to_string(),
        ),
        ("PRIVATE_DATA_SYMBOLS", "SOL-USD:0.01:0.0001".to_string()),
        (
            "PRIVATE_DATA_JWKS_URL",
            format!("{identity_url}/.well-known/jwks.json"),
        ),
        ("PRIVATE_DATA_JWT_ISSUER", identity_url.clone()),
        ("PRIVATE_DATA_AUTH_TIMEOUT_SECONDS", "1".to_string()),
        ("PRIVATE_DATA_IDLE_TIMEOUT_SECONDS", "60".to_string()),
        ("PRIVATE_DATA_SLOW_QUEUE", "64".to_string()),
    ];

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| format!("build HTTP client: {error}"))?;
    let identity_envs = common::identity_envs(&identity_addr, &work_dir, "private-data");
    let _identity = ProcessGuard::spawn(
        "private-data identity",
        &identity_binary,
        &identity_envs,
        &logs_dir.join("private-data-identity.log"),
    )?;
    common::wait_health(&client, &identity_url, Duration::from_secs(20)).await?;
    let alice = common::seeded_client_session(&client, &identity_url, common::E2E_CLIENT_1).await?;
    let bob = common::seeded_client_session(&client, &identity_url, common::E2E_CLIENT_2).await?;

    let _pod = ProcessGuard::spawn(
        "private-data engine-pod",
        &pod_binary,
        &pod_envs,
        &logs_dir.join("private-data-pod.log"),
    )?;
    wait_tcp(&pod_addr, Duration::from_secs(20)).await?;

    let _gateway = ProcessGuard::spawn(
        "private-data order-gateway",
        &gateway_binary,
        &gateway_envs,
        &logs_dir.join("private-data-gateway.log"),
    )?;
    wait_health(&client, &gateway_url, Duration::from_secs(20)).await?;

    let _private = ProcessGuard::spawn(
        "private-market-data service",
        &private_binary,
        &private_envs,
        &logs_dir.join("private-data.log"),
    )?;
    wait_health(&client, &private_url, Duration::from_secs(20)).await?;

    let ws_url = format!("ws://{private_addr}/v1/ws/private");
    auth_failures(&ws_url).await?;

    let (mut alice_write, mut alice_read) =
        connect_private(&ws_url, &alice.access_token, &alice.participant_id).await?;
    let (_bob_write, mut bob_read) =
        connect_private(&ws_url, &bob.access_token, &bob.participant_id).await?;
    let read_only =
        common::seeded_client_session(&client, &identity_url, common::E2E_CLIENT_READ).await?;
    let (_read_write, _read_stream) =
        connect_private(&ws_url, &read_only.access_token, &read_only.participant_id).await?;

    // Post-auth ping/pong and second-auth rejection.
    send_json(&mut alice_write, json!({"op": "ping", "id": "p-1"})).await?;
    let pong = read_ws_json(&mut alice_read, Duration::from_secs(5)).await?;
    assert_eq!(pong["type"], "pong");
    assert_eq!(pong["id"], "p-1");
    send_json(
        &mut alice_write,
        json!({"op": "auth", "token": bob.access_token}),
    )
    .await?;
    let error = read_ws_json(&mut alice_read, Duration::from_secs(5)).await?;
    assert_eq!(error["type"], "error");
    assert_eq!(error["code"], "invalid_request");

    let orders_url = format!("{gateway_url}/v1/orders");

    let (status, body) = post_json(
        &client,
        &orders_url,
        Some(&alice.access_token),
        json!({
            "request_id": "priv-sell",
            "symbol": "SOL-USD",
            "side": "sell",
            "price": "2000.50",
            "quantity": "1.0"
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "submit alice sell: {body}");
    let sell_order_id = body["order"]["order_id"]
        .as_str()
        .expect("sell order id")
        .to_string();

    let alice_ack = read_ws_json(&mut alice_read, Duration::from_secs(5)).await?;
    assert_eq!(alice_ack["type"], "ack");
    assert_eq!(alice_ack["request_id"], "priv-sell");
    assert_eq!(alice_ack["order"]["order_id"], sell_order_id);
    assert_eq!(alice_ack["order"]["symbol"], "SOL-USD");
    assert_eq!(alice_ack["order"]["side"], "sell");
    assert_eq!(alice_ack["order"]["price"], "2000.50");
    assert_eq!(alice_ack["order"]["quantity"], "1.0000");
    assert_eq!(alice_ack["order"]["time_in_force"], "gtc");
    assert_private_shape(&alice_ack);

    let (status, body) = post_json(
        &client,
        &orders_url,
        Some(&bob.access_token),
        json!({
            "request_id": "priv-buy",
            "symbol": "SOL-USD",
            "side": "buy",
            "price": "2000.50",
            "quantity": "0.4"
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "submit bob buy: {body}");
    let buy_order_id = body["order"]["order_id"]
        .as_str()
        .expect("buy order id")
        .to_string();

    // Bob must see only his own ack/fill/done, never Alice's order or maker fill.
    let bob_ack = read_ws_json(&mut bob_read, Duration::from_secs(5)).await?;
    assert_eq!(bob_ack["type"], "ack");
    assert_eq!(bob_ack["request_id"], "priv-buy");
    assert_eq!(bob_ack["order"]["order_id"], buy_order_id);
    assert_eq!(bob_ack["order"]["side"], "buy");
    assert_eq!(bob_ack["order"]["price"], "2000.50");
    assert_eq!(bob_ack["order"]["quantity"], "0.4000");
    assert_private_shape(&bob_ack);

    let bob_fill = read_ws_json(&mut bob_read, Duration::from_secs(5)).await?;
    assert_eq!(bob_fill["type"], "fill");
    assert_eq!(bob_fill["request_id"], "priv-buy");
    assert_eq!(bob_fill["order_id"], buy_order_id);
    assert_eq!(bob_fill["symbol"], "SOL-USD");
    assert_eq!(bob_fill["price"], "2000.50");
    assert_eq!(bob_fill["quantity"], "0.4000");
    assert_eq!(bob_fill["side"], "buy");
    assert_eq!(bob_fill["role"], "taker");
    assert_eq!(bob_fill["taker_side"], "buy");
    assert_private_shape(&bob_fill);

    let bob_done = read_ws_json(&mut bob_read, Duration::from_secs(5)).await?;
    assert_eq!(bob_done["type"], "done");
    assert_eq!(bob_done["order_id"], buy_order_id);
    assert_eq!(bob_done["symbol"], "SOL-USD");
    assert_eq!(bob_done["reason"], "filled");
    assert_eq!(bob_done["filled_quantity"], "0.4000");
    assert_eq!(bob_done["remaining_quantity"], "0.0000");
    assert_private_shape(&bob_done);
    assert_no_private_leak(&bob_ack, &sell_order_id, "priv-sell");
    assert_no_private_leak(&bob_fill, &sell_order_id, "priv-sell");
    assert_no_private_leak(&bob_done, &sell_order_id, "priv-sell");

    // Alice sees only the maker fill for her order, never Bob's ack/done.
    let alice_fill = read_ws_json(&mut alice_read, Duration::from_secs(5)).await?;
    assert_eq!(alice_fill["type"], "fill");
    assert_eq!(alice_fill["request_id"], "priv-sell");
    assert_eq!(alice_fill["order_id"], sell_order_id);
    assert_eq!(alice_fill["symbol"], "SOL-USD");
    assert_eq!(alice_fill["price"], "2000.50");
    assert_eq!(alice_fill["quantity"], "0.4000");
    assert_eq!(alice_fill["side"], "sell");
    assert_eq!(alice_fill["role"], "maker");
    assert_eq!(alice_fill["taker_side"], "buy");
    assert_private_shape(&alice_fill);
    assert_eq!(alice_fill["fill_id"], bob_fill["fill_id"]);
    assert_no_private_leak(&alice_ack, &buy_order_id, "priv-buy");
    assert_no_private_leak(&alice_fill, &buy_order_id, "priv-buy");

    // Cancel the remaining Alice order: cancel_ack + done(cancelled), both only to Alice.
    let cancel_url = format!("{orders_url}/{sell_order_id}/cancel");
    let (status, body) = post_json(
        &client,
        &cancel_url,
        Some(&alice.access_token),
        json!({"request_id": "priv-cancel", "symbol": "SOL-USD"}),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "cancel alice order: {body}");

    let cancel_ack = read_ws_json(&mut alice_read, Duration::from_secs(5)).await?;
    assert_eq!(cancel_ack["type"], "cancel_ack");
    assert_eq!(cancel_ack["request_id"], "priv-cancel");
    assert_eq!(cancel_ack["order"]["order_id"], sell_order_id);
    assert_eq!(cancel_ack["order"]["side"], "sell");
    assert_private_shape(&cancel_ack);

    let done = read_ws_json(&mut alice_read, Duration::from_secs(5)).await?;
    assert_eq!(done["type"], "done");
    assert_eq!(done["order_id"], sell_order_id);
    assert_eq!(done["reason"], "cancelled");
    assert_eq!(done["filled_quantity"], "0.4000");
    assert_eq!(done["remaining_quantity"], "0.6000");
    assert_private_shape(&done);

    // Durable history projection: REST order queries serve the same lifecycle.
    let bob_order = wait_order(
        &client,
        &private_url,
        &bob.access_token,
        "SOL-USD",
        &buy_order_id,
        ("filled", "0.4000", "0.0000"),
    )
    .await?;
    assert_eq!(bob_order["request_id"], "priv-buy");
    assert_eq!(bob_order["side"], "buy");
    assert_eq!(bob_order["price"], "2000.50");
    assert_eq!(bob_order["quantity"], "0.4000");
    assert_eq!(bob_order["time_in_force"], "gtc");
    assert!(bob_order["created_at"].as_str().is_some());
    assert!(bob_order["updated_at"].as_str().is_some());

    let alice_order = wait_order(
        &client,
        &private_url,
        &alice.access_token,
        "SOL-USD",
        &sell_order_id,
        ("cancelled", "0.4000", "0.6000"),
    )
    .await?;
    assert_eq!(alice_order["request_id"], "priv-sell");
    assert_eq!(alice_order["side"], "sell");
    assert_eq!(alice_order["price"], "2000.50");
    assert_eq!(alice_order["quantity"], "1.0000");

    let cancelled = get_json(
        &client,
        &format!("{private_url}/v1/orders?symbol=SOL-USD&status=cancelled"),
        Some(&alice.access_token),
    )
    .await?;
    assert_eq!(cancelled.0, StatusCode::OK);
    let cancelled_orders = cancelled.1["orders"].as_array().expect("orders");
    assert_eq!(cancelled_orders.len(), 1);
    assert_eq!(cancelled_orders[0]["order_id"], sell_order_id);

    let partial = get_json(
        &client,
        &format!("{private_url}/v1/orders?symbol=SOL-USD&status=open"),
        Some(&alice.access_token),
    )
    .await?;
    assert_eq!(partial.0, StatusCode::OK);
    assert!(partial.1["orders"].as_array().expect("orders").is_empty());

    let filled = get_json(
        &client,
        &format!("{private_url}/v1/orders?symbol=SOL-USD&status=filled"),
        Some(&bob.access_token),
    )
    .await?;
    assert_eq!(filled.0, StatusCode::OK);
    let filled_orders = filled.1["orders"].as_array().expect("orders");
    assert_eq!(filled_orders.len(), 1);
    assert_eq!(filled_orders[0]["order_id"], buy_order_id);

    // A second Alice order verifies SQL keyset pagination against PostgreSQL.
    let (status, body) = post_json(
        &client,
        &orders_url,
        Some(&alice.access_token),
        json!({
            "request_id": "priv-sell-2",
            "symbol": "SOL-USD",
            "side": "sell",
            "price": "2001.00",
            "quantity": "1.0"
        }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "submit alice sell 2: {body}");
    let second_sell_order_id = body["order"]["order_id"]
        .as_str()
        .expect("second sell order id")
        .to_string();
    let second_ack = read_ws_json(&mut alice_read, Duration::from_secs(5)).await?;
    assert_eq!(second_ack["type"], "ack");
    assert_eq!(second_ack["request_id"], "priv-sell-2");
    wait_order(
        &client,
        &private_url,
        &alice.access_token,
        "SOL-USD",
        &second_sell_order_id,
        ("open", "0.0000", "1.0000"),
    )
    .await?;
    let (page_status, page1) = get_json(
        &client,
        &format!("{private_url}/v1/orders?symbol=SOL-USD&limit=1"),
        Some(&alice.access_token),
    )
    .await?;
    assert_eq!(page_status, StatusCode::OK);
    assert_eq!(page1["orders"].as_array().expect("orders").len(), 1);
    assert_eq!(page1["orders"][0]["order_id"], sell_order_id);
    let cursor = page1["next_cursor"]
        .as_str()
        .expect("first page cursor")
        .to_string();
    let (page_status, page2) = get_json(
        &client,
        &format!("{private_url}/v1/orders?symbol=SOL-USD&limit=1&after={cursor}"),
        Some(&alice.access_token),
    )
    .await?;
    assert_eq!(page_status, StatusCode::OK);
    assert_eq!(page2["orders"].as_array().expect("orders").len(), 1);
    assert_eq!(page2["orders"][0]["order_id"], second_sell_order_id);
    assert!(page2["next_cursor"].is_null());

    // Participant isolation and query errors use the standard REST envelope.
    let hidden = get_json(
        &client,
        &format!("{private_url}/v1/orders/{sell_order_id}?symbol=SOL-USD"),
        Some(&bob.access_token),
    )
    .await?;
    assert_eq!(hidden.0, StatusCode::NOT_FOUND);
    assert_eq!(hidden.1["error"]["code"], "order_not_found");

    let unauthorized = get_json(
        &client,
        &format!("{private_url}/v1/orders/{sell_order_id}?symbol=SOL-USD"),
        None,
    )
    .await?;
    assert_eq!(unauthorized.0, StatusCode::UNAUTHORIZED);
    assert_eq!(unauthorized.1["error"]["code"], "unauthorized");

    let missing_symbol = get_json(
        &client,
        &format!("{private_url}/v1/orders/{sell_order_id}"),
        Some(&alice.access_token),
    )
    .await?;
    assert_eq!(missing_symbol.0, StatusCode::BAD_REQUEST);
    assert_eq!(missing_symbol.1["error"]["code"], "invalid_request");

    println!("private market-data auth + isolation + reports + history queries ok");
    Ok(())
}

async fn wait_order(
    client: &reqwest::Client,
    private_url: &str,
    access_token: &str,
    symbol: &str,
    order_id: &str,
    expected: (&str, &str, &str),
) -> Result<Value, String> {
    let (status, filled, remaining) = expected;
    let url = format!("{private_url}/v1/orders/{order_id}?symbol={symbol}");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (code, body) = get_json(client, &url, Some(access_token)).await?;
        if code == StatusCode::OK
            && body["status"] == status
            && body["filled_quantity"] == filled
            && body["remaining_quantity"] == remaining
        {
            return Ok(body);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for order {order_id} projection: {code} {body}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn get_json(
    client: &reqwest::Client,
    url: &str,
    access_token: Option<&str>,
) -> Result<(StatusCode, Value), String> {
    let mut request = client.get(url);
    if let Some(access_token) = access_token {
        request = request.header("authorization", format!("Bearer {access_token}"));
    }
    let response = request
        .send()
        .await
        .map_err(|error| format!("GET {url}: {error}"))?;
    let status = response.status();
    let body = response
        .json::<Value>()
        .await
        .map_err(|error| format!("decode GET {url}: {error}"))?;
    Ok((status, body))
}

async fn auth_failures(ws_url: &str) -> Result<(), String> {
    let (ws, _) = connect_async(ws_url)
        .await
        .map_err(|error| format!("WS connect for invalid token: {error}"))?;
    let (mut write, mut read) = ws.split();
    send_json(&mut write, json!({"op": "auth", "token": "bad-token"})).await?;
    let code = read_ws_close_code(&mut read, Duration::from_secs(5)).await?;
    assert_eq!(code, 4401, "invalid token close code");

    let (ws, _) = connect_async(ws_url)
        .await
        .map_err(|error| format!("WS connect for auth timeout: {error}"))?;
    let (_write, mut read) = ws.split();
    let code = read_ws_close_code(&mut read, Duration::from_secs(3)).await?;
    assert_eq!(code, 4408, "auth timeout close code");
    Ok(())
}

async fn connect_private(
    ws_url: &str,
    token: &str,
    expected_participant: &str,
) -> Result<(WsWrite, WsRead), String> {
    let (ws, _) = connect_async(ws_url)
        .await
        .map_err(|error| format!("WS connect: {error}"))?;
    let (mut write, mut read) = ws.split();
    send_json(&mut write, json!({"op": "auth", "token": token})).await?;
    let auth = read_ws_json(&mut read, Duration::from_secs(5)).await?;
    assert_eq!(auth["type"], "auth_ok");
    assert_eq!(auth["participant"], expected_participant);
    assert!(auth["ts"].as_str().is_some());
    Ok((write, read))
}

fn assert_private_shape(message: &Value) {
    let object = message.as_object().expect("message object");
    assert!(
        !object.contains_key("participant"),
        "private message must not include participant: {message}"
    );
    assert!(message["event_id"].as_str().is_some());
    assert!(message["ts"].as_str().is_some());
}

fn assert_no_private_leak(message: &Value, other_order_id: &str, other_request_id: &str) {
    let text = message.to_string();
    assert!(
        !text.contains(other_request_id),
        "leaked other request id `{other_request_id}`: {message}"
    );
    assert!(
        !text.contains(&format!("\"order_id\":\"{other_order_id}\"")),
        "leaked other order id `{other_order_id}`: {message}"
    );
}

async fn send_json(write: &mut WsWrite, value: Value) -> Result<(), String> {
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
                return serde_json::from_str(text.as_str())
                    .map_err(|error| format!("decode WS JSON: {error}"));
            }
            Ok(Some(Ok(Message::Close(Some(frame))))) => {
                return Err(format!("WS closed: {}", frame.reason));
            }
            Ok(Some(Ok(Message::Close(None)))) => return Err("WS closed".to_string()),
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(error))) => return Err(format!("WS error: {error}")),
            Ok(None) => return Err("WS stream ended".to_string()),
            Err(_) => return Err("timed out waiting for WS message".to_string()),
        }
    }
}

async fn read_ws_close_code(read: &mut WsRead, timeout: Duration) -> Result<u16, String> {
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .ok_or_else(|| "timed out waiting for WS close".to_string())?;
        match tokio::time::timeout(remaining, read.next()).await {
            Ok(Some(Ok(Message::Close(Some(frame))))) => return Ok(frame.code.into()),
            Ok(Some(Ok(Message::Close(None)))) => {
                return Err("WS closed without a close code".to_string());
            }
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(error))) => return Err(format!("WS error: {error}")),
            Ok(None) => return Err("WS stream ended waiting for close".to_string()),
            Err(_) => return Err("timed out waiting for WS close".to_string()),
        }
    }
}

async fn post_json(
    client: &reqwest::Client,
    url: &str,
    access_token: Option<&str>,
    body: Value,
) -> Result<(StatusCode, Value), String> {
    let mut request = client.post(url).json(&body);
    if let Some(access_token) = access_token {
        request = request.header("authorization", format!("Bearer {access_token}"));
    }
    let response = request
        .send()
        .await
        .map_err(|error| format!("POST {url}: {error}"))?;
    let status = response.status();
    let value = response
        .json::<Value>()
        .await
        .map_err(|error| format!("decode response from {url}: {error}"))?;
    Ok((status, value))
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
