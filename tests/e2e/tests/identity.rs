//! Identity E2E: registration, login, JWT/JWKS, refresh rotation/reuse, logout.

mod common;

use std::env;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::StatusCode;
use serde_json::{Value, json};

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
#[ignore = "requires ./scripts/e2e.sh (Docker PostgreSQL and built binaries)"]
async fn identity_register_login_refresh_logout_and_jwks() {
    if let Err(error) = run_scenario().await {
        panic!("Identity E2E failed: {error}");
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
    std::fs::create_dir_all(&logs_dir)
        .map_err(|error| format!("create {}: {error}", logs_dir.display()))?;
    let identity_binary = bin_dir.join("identity");
    if !identity_binary.exists() {
        return Err(format!(
            "missing binary {}; run ./scripts/e2e.sh",
            identity_binary.display()
        ));
    }

    let identity_addr = "127.0.0.1:18085".to_string();
    let identity_url = format!("http://{identity_addr}");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| format!("build HTTP client: {error}"))?;
    let envs = common::identity_envs(&identity_addr, &work_dir, "identity");
    let _identity = ProcessGuard::spawn(
        "identity service",
        &identity_binary,
        &envs,
        &logs_dir.join("identity-e2e.log"),
    )?;
    common::wait_health(&client, &identity_url, Duration::from_secs(20)).await?;

    // JWKS is public and exposes an EdDSA Ed25519 key with a kid.
    let jwks: Value = get_json(&client, &format!("{identity_url}/.well-known/jwks.json")).await?;
    let key = &jwks["keys"][0];
    assert_eq!(key["kty"], "OKP");
    assert_eq!(key["crv"], "Ed25519");
    assert_eq!(key["alg"], "EdDSA");
    assert!(key["kid"].as_str().is_some_and(|kid| !kid.is_empty()));
    assert!(key["x"].as_str().is_some());

    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let username = format!("ident_{suffix}");
    let password = "password-123";

    let (status, body) = post_json(
        &client,
        &format!("{identity_url}/v1/auth/register"),
        None,
        json!({"username": username, "password": password}),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "register: {body}");
    let participant_id = body["participant_id"]
        .as_str()
        .ok_or_else(|| format!("register missing participant_id: {body}"))?
        .to_string();
    assert_eq!(body["username"], username);

    // Duplicate username and bad password are rejected without issuing tokens.
    let (status, body) = post_json(
        &client,
        &format!("{identity_url}/v1/auth/register"),
        None,
        json!({"username": username, "password": password}),
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT, "duplicate register: {body}");
    assert_eq!(body["error"]["code"], "username_taken");

    let (status, body) = post_json(
        &client,
        &format!("{identity_url}/v1/auth/login"),
        None,
        json!({"username": username, "password": "wrong-password"}),
    )
    .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "bad login: {body}");
    assert_eq!(body["error"]["code"], "invalid_credentials");

    let session = common::login(&client, &identity_url, &username, password).await?;
    assert_eq!(session.participant_id, participant_id);
    assert!(!session.access_token.is_empty());
    assert!(!session.refresh_token.is_empty());

    // /me requires a valid Bearer JWT and returns the participant identity.
    let me_url = format!("{identity_url}/v1/auth/me");
    let me: Value = client
        .get(&me_url)
        .bearer_auth(&session.access_token)
        .send()
        .await
        .map_err(|error| format!("GET me: {error}"))?
        .json()
        .await
        .map_err(|error| format!("decode me: {error}"))?;
    assert_eq!(me["participant_id"], participant_id);
    assert_eq!(me["username"], username);
    assert_eq!(me["scopes"], json!(["read", "trade"]));

    let unauthenticated = client
        .get(&me_url)
        .send()
        .await
        .map_err(|error| format!("GET me without token: {error}"))?;
    assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);

    // Refresh rotates the opaque token; reusing the old token revokes the family.
    let refresh_url = format!("{identity_url}/v1/auth/refresh");
    let (status, refreshed) = post_json(
        &client,
        &refresh_url,
        None,
        json!({"refresh_token": session.refresh_token}),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "refresh: {refreshed}");
    let new_access = refreshed["access_token"]
        .as_str()
        .ok_or_else(|| format!("refresh missing access_token: {refreshed}"))?
        .to_string();
    let new_refresh = refreshed["refresh_token"]
        .as_str()
        .ok_or_else(|| format!("refresh missing refresh_token: {refreshed}"))?
        .to_string();
    assert_ne!(new_refresh, session.refresh_token);

    let (status, body) = post_json(
        &client,
        &refresh_url,
        None,
        json!({"refresh_token": session.refresh_token}),
    )
    .await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "refresh reuse: {body}");
    let (status, body) = post_json(
        &client,
        &refresh_url,
        None,
        json!({"refresh_token": new_refresh}),
    )
    .await?;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "family revoked after reuse: {body}"
    );

    // Logout revokes the current session family.
    let fresh = common::login(&client, &identity_url, &username, password).await?;
    let logout = client
        .post(format!("{identity_url}/v1/auth/logout"))
        .json(&json!({"refresh_token": fresh.refresh_token}))
        .send()
        .await
        .map_err(|error| format!("POST logout: {error}"))?;
    assert_eq!(logout.status(), StatusCode::NO_CONTENT);
    let (status, body) = post_json(
        &client,
        &refresh_url,
        None,
        json!({"refresh_token": fresh.refresh_token}),
    )
    .await?;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "refresh after logout: {body}"
    );

    // JWT remains verifiable via /me until expiry.
    let me: Value = client
        .get(&me_url)
        .bearer_auth(&new_access)
        .send()
        .await
        .map_err(|error| format!("GET me with refreshed token: {error}"))?
        .json()
        .await
        .map_err(|error| format!("decode refreshed me: {error}"))?;
    assert_eq!(me["participant_id"], participant_id);

    println!("identity register/login/refresh/logout/JWKS ok");
    Ok(())
}

async fn get_json(client: &reqwest::Client, url: &str) -> Result<Value, String> {
    let response = client
        .get(url)
        .send()
        .await
        .map_err(|error| format!("GET {url}: {error}"))?;
    let status = response.status();
    let body = response
        .json::<Value>()
        .await
        .map_err(|error| format!("decode {url}: {error}"))?;
    if !status.is_success() {
        return Err(format!("GET {url} failed: {status} {body}"));
    }
    Ok(body)
}

async fn post_json(
    client: &reqwest::Client,
    url: &str,
    token: Option<&str>,
    body: Value,
) -> Result<(StatusCode, Value), String> {
    let mut request = client.post(url).json(&body);
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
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
