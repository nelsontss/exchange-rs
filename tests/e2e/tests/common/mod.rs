#![allow(dead_code)]
//! Shared E2E identity helpers: spawn configuration, registration, login.

use std::env;
use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

/// Authenticated identity session returned by register/login.
#[allow(dead_code)]
pub struct Session {
    pub participant_id: String,
    pub username: String,
    pub access_token: String,
    pub refresh_token: String,
}

/// Environment for spawning an identity binary against the E2E PostgreSQL.
pub fn identity_envs(addr: &str, work_dir: &Path, scenario: &str) -> Vec<(&'static str, String)> {
    let database_url = env::var("E2E_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://exchange:exchange@127.0.0.1:55432/identity".to_string());
    let data_dir = work_dir.join(format!("identity-{scenario}"));
    let _ = std::fs::remove_dir_all(&data_dir);
    vec![
        ("IDENTITY_ADDR", addr.to_string()),
        ("IDENTITY_DATABASE_URL", database_url),
        ("IDENTITY_ISSUER", format!("http://{addr}")),
        ("IDENTITY_AUDIENCE", "exchange".to_string()),
        ("IDENTITY_ACCESS_TTL_SECONDS", "900".to_string()),
        ("IDENTITY_REFRESH_TTL_SECONDS", "3600".to_string()),
        ("IDENTITY_LEEWAY_SECONDS", "30".to_string()),
        ("IDENTITY_DATA_DIR", data_dir.display().to_string()),
    ]
}

/// Waits until `GET /v1/health` succeeds.
pub async fn wait_health(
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

/// Registers a user and asserts `201`.
pub async fn register(
    client: &reqwest::Client,
    identity_url: &str,
    username: &str,
    password: &str,
) -> Result<Value, String> {
    let url = format!("{identity_url}/v1/auth/register");
    let response = client
        .post(&url)
        .json(&json!({"username": username, "password": password}))
        .send()
        .await
        .map_err(|error| format!("POST {url}: {error}"))?;
    let status = response.status();
    let body = response
        .json::<Value>()
        .await
        .map_err(|error| format!("decode {url}: {error}"))?;
    if status != reqwest::StatusCode::CREATED {
        return Err(format!("register {username} failed: {status} {body}"));
    }
    Ok(body)
}

/// Logs in and returns the parsed token response.
pub async fn login(
    client: &reqwest::Client,
    identity_url: &str,
    username: &str,
    password: &str,
) -> Result<Session, String> {
    let url = format!("{identity_url}/v1/auth/login");
    let response = client
        .post(&url)
        .json(&json!({"username": username, "password": password}))
        .send()
        .await
        .map_err(|error| format!("POST {url}: {error}"))?;
    let status = response.status();
    let body = response
        .json::<Value>()
        .await
        .map_err(|error| format!("decode {url}: {error}"))?;
    if status != reqwest::StatusCode::OK {
        return Err(format!("login {username} failed: {status} {body}"));
    }
    session_from_value(username, &body)
}

fn session_from_value(username: &str, body: &Value) -> Result<Session, String> {
    Ok(Session {
        participant_id: body["participant_id"]
            .as_str()
            .ok_or_else(|| format!("login response missing participant_id: {body}"))?
            .to_string(),
        username: username.to_string(),
        access_token: body["access_token"]
            .as_str()
            .ok_or_else(|| format!("login response missing access_token: {body}"))?
            .to_string(),
        refresh_token: body["refresh_token"]
            .as_str()
            .ok_or_else(|| format!("login response missing refresh_token: {body}"))?
            .to_string(),
    })
}

/// Registers a fresh user and logs in.
pub async fn register_and_login(
    client: &reqwest::Client,
    identity_url: &str,
    username: &str,
    password: &str,
) -> Result<Session, String> {
    register(client, identity_url, username, password).await?;
    login(client, identity_url, username, password).await
}
