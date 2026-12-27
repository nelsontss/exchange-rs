//! OAuth client-credentials token provider and gateway order client.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use exchange_domain::{Side, SymbolSpec};
use reqwest::StatusCode;
use serde_json::{Value, json};

use crate::config::{ClientCredentials, SimulatorConfig};

/// Shared simulator traffic counters.
#[derive(Default)]
pub struct Stats {
    pub tokens_ok: AtomicU64,
    pub tokens_err: AtomicU64,
    pub submits_ok: AtomicU64,
    pub submits_err: AtomicU64,
    pub cancels_ok: AtomicU64,
    pub cancels_err: AtomicU64,
    pub feed_updates: AtomicU64,
}

/// Gateway submit failure.
#[derive(Debug)]
pub enum SubmitError {
    /// Token endpoint or transport failure.
    Transport(String),
    /// Gateway rejected the request (4xx/5xx) with an error code.
    Rejected {
        status: u16,
        code: String,
        message: String,
    },
}

impl std::fmt::Display for SubmitError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(message) => write!(formatter, "transport: {message}"),
            Self::Rejected {
                status,
                code,
                message,
            } => write!(formatter, "rejected {status} {code}: {message}"),
        }
    }
}

/// Outcome of cancelling an order.
#[derive(Debug)]
pub enum CancelOutcome {
    /// Cancel accepted; order is gone.
    Cancelled,
    /// Order was already filled/cancelled or no longer exists.
    Gone,
    /// Transient failure; caller may keep tracking and retry.
    Transient(String),
}

struct CachedToken {
    value: String,
    refresh_at: Instant,
}

/// Per-bot HTTP client with cached OAuth token and gateway submit/cancel methods.
pub struct ApiClient {
    http: reqwest::Client,
    token_url: String,
    gateway_url: String,
    credentials: ClientCredentials,
    role: String,
    cached_token: tokio::sync::Mutex<Option<CachedToken>>,
    request_seq: AtomicU64,
    stats: Arc<Stats>,
}

impl ApiClient {
    /// Builds a client for one OAuth role.
    pub fn new(
        config: &SimulatorConfig,
        credentials: ClientCredentials,
        role: &str,
        stats: Arc<Stats>,
    ) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .timeout(crate::config::millis(config.http_timeout_ms))
            .build()
            .map_err(|error| format!("build simulator HTTP client: {error}"))?;
        let identity_url = config.identity_url.trim_end_matches('/');
        let gateway_url = config.gateway_url.trim_end_matches('/').to_string();
        Ok(Self {
            http,
            token_url: format!("{identity_url}/v1/oauth/token"),
            gateway_url,
            credentials,
            role: role.to_string(),
            cached_token: tokio::sync::Mutex::new(None),
            request_seq: AtomicU64::new(1),
            stats,
        })
    }

    /// Credential/client id for logging.
    pub fn client_id(&self) -> &str {
        &self.credentials.client_id
    }

    /// Role label for logs.
    pub fn role(&self) -> &str {
        &self.role
    }

    /// Returns a cached access token, refreshing when near expiry.
    pub async fn access_token(&self) -> Result<String, String> {
        {
            let cache = self.cached_token.lock().await;
            if let Some(token) = cache.as_ref()
                && Instant::now() < token.refresh_at
            {
                return Ok(token.value.clone());
            }
        }
        let response = self
            .http
            .post(&self.token_url)
            .basic_auth(
                &self.credentials.client_id,
                Some(&self.credentials.client_secret),
            )
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body("grant_type=client_credentials")
            .send()
            .await
            .map_err(|error| format!("token request failed: {error}"))?;
        let status = response.status();
        let body = response
            .json::<Value>()
            .await
            .map_err(|error| format!("decode token response: {error}"))?;
        if !status.is_success() {
            self.stats.tokens_err.fetch_add(1, Ordering::Relaxed);
            return Err(format!("token endpoint returned {status}: {body}"));
        }
        let access_token = body["access_token"]
            .as_str()
            .ok_or_else(|| format!("token response missing access_token: {body}"))?
            .to_string();
        let expires_in = body["expires_in"].as_u64().unwrap_or(900);
        let refresh_after = expires_in.saturating_sub(30).max(1);
        let mut cache = self.cached_token.lock().await;
        *cache = Some(CachedToken {
            value: access_token.clone(),
            refresh_at: Instant::now() + Duration::from_secs(refresh_after),
        });
        self.stats.tokens_ok.fetch_add(1, Ordering::Relaxed);
        Ok(access_token)
    }

    async fn invalidate_token(&self) {
        *self.cached_token.lock().await = None;
    }

    fn request_id(&self, kind: &str) -> String {
        let sequence = self.request_seq.fetch_add(1, Ordering::Relaxed);
        let role = self.role.chars().take(16).collect::<String>();
        let id = format!("sim-{role}-{kind}-{sequence}");
        id.chars().take(64).collect()
    }

    /// Submits one order to the gateway and returns its order id.
    pub async fn submit_order(
        &self,
        symbol: &str,
        spec: &SymbolSpec,
        side: Side,
        price_ticks: i64,
        quantity_lots: u64,
        time_in_force: &str,
    ) -> Result<String, SubmitError> {
        let price = spec
            .format_price(price_ticks)
            .map_err(|error| SubmitError::Transport(format!("format price: {error}")))?;
        let quantity = spec
            .format_quantity(quantity_lots)
            .map_err(|error| SubmitError::Transport(format!("format quantity: {error}")))?;
        let request_id = self.request_id("sub");
        let url = format!("{}/v1/orders", self.gateway_url);
        let body = json!({
            "request_id": request_id,
            "symbol": symbol,
            "side": side.as_str(),
            "price": price,
            "quantity": quantity,
            "time_in_force": time_in_force,
        });
        let mut refreshed = false;
        loop {
            let token = self.access_token().await.map_err(SubmitError::Transport)?;
            exchange_telemetry::record();
            let response = match self
                .http
                .post(&url)
                .bearer_auth(&token)
                .json(&body)
                .send()
                .await
            {
                Ok(response) => response,
                Err(error) => {
                    self.stats.submits_err.fetch_add(1, Ordering::Relaxed);
                    return Err(SubmitError::Transport(error.to_string()));
                }
            };
            let status = response.status();
            if status == StatusCode::UNAUTHORIZED && !refreshed {
                refreshed = true;
                self.invalidate_token().await;
                continue;
            }
            let value = response.json::<Value>().await.unwrap_or(Value::Null);
            if status.is_success() {
                let order_id = value["order"]["order_id"]
                    .as_str()
                    .ok_or_else(|| SubmitError::Transport(format!("missing order_id: {value}")))?
                    .to_string();
                self.stats.submits_ok.fetch_add(1, Ordering::Relaxed);
                return Ok(order_id);
            }
            self.stats.submits_err.fetch_add(1, Ordering::Relaxed);
            let code = value["error"]["code"].as_str().unwrap_or("http_error");
            let message = value["error"]["message"]
                .as_str()
                .unwrap_or("request failed");
            return Err(SubmitError::Rejected {
                status: status.as_u16(),
                code: code.to_string(),
                message: message.to_string(),
            });
        }
    }

    /// Cancels an order by id using the gateway REST API.
    pub async fn cancel_order(&self, symbol: &str, order_id: &str) -> CancelOutcome {
        let request_id = self.request_id("cx");
        let url = format!("{}/v1/orders/{order_id}/cancel", self.gateway_url);
        let body = json!({"request_id": request_id, "symbol": symbol});
        let mut refreshed = false;
        loop {
            let token = match self.access_token().await {
                Ok(token) => token,
                Err(error) => return CancelOutcome::Transient(error),
            };
            exchange_telemetry::record();
            let response = match self
                .http
                .post(&url)
                .bearer_auth(&token)
                .json(&body)
                .send()
                .await
            {
                Ok(response) => response,
                Err(error) => {
                    self.stats.cancels_err.fetch_add(1, Ordering::Relaxed);
                    return CancelOutcome::Transient(error.to_string());
                }
            };
            let status = response.status();
            if status == StatusCode::UNAUTHORIZED && !refreshed {
                refreshed = true;
                self.invalidate_token().await;
                continue;
            }
            let value = response.json::<Value>().await.unwrap_or(Value::Null);
            if status.is_success() {
                self.stats.cancels_ok.fetch_add(1, Ordering::Relaxed);
                return CancelOutcome::Cancelled;
            }
            let code = value["error"]["code"].as_str().unwrap_or("");
            if matches!(code, "order_not_found" | "order_not_active") {
                self.stats.cancels_ok.fetch_add(1, Ordering::Relaxed);
                return CancelOutcome::Gone;
            }
            self.stats.cancels_err.fetch_add(1, Ordering::Relaxed);
            return CancelOutcome::Transient(format!("cancel order returned {status}: {value}"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_ids_are_bounded_and_unique() {
        let config = SimulatorConfig::from_lookup(|_| None).expect("config");
        let client = ApiClient::new(
            &config,
            ClientCredentials::parse("id:secret").expect("credentials"),
            "a-very-long-role-name-that-is-truncated",
            Arc::new(Stats::default()),
        )
        .expect("client");
        let first = client.request_id("sub");
        let second = client.request_id("sub");
        assert_ne!(first, second);
        assert!(first.len() <= 64);
        assert!(first.starts_with("sim-"));
    }
}
