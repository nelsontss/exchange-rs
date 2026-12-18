//! Environment-based configuration for the identity service.

use std::collections::HashSet;
use std::env;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use exchange_auth::Scopes;

/// Default HTTP listen address.
pub const DEFAULT_ADDR: &str = "127.0.0.1:8084";
/// Default PostgreSQL URL for local development.
pub const DEFAULT_DATABASE_URL: &str = "postgres://exchange:exchange@127.0.0.1:55432/identity";
/// Default issuer value embedded in JWTs and checked by verifiers.
pub const DEFAULT_ISSUER: &str = "http://127.0.0.1:8084";
/// Default audience for JWTs.
pub const DEFAULT_AUDIENCE: &str = "exchange";
/// Default access-token TTL (15 minutes).
pub const DEFAULT_ACCESS_TTL_SECONDS: u64 = 900;
/// Default refresh-token TTL (30 days).
pub const DEFAULT_REFRESH_TTL_SECONDS: u64 = 2_592_000;
/// Default verifier clock-skew leeway.
pub const DEFAULT_LEEWAY_SECONDS: u64 = 30;
/// Default local directory for persisted signing-key material.
pub const DEFAULT_DATA_DIR: &str = ".dev/identity";

/// Development/test-only OAuth client seeded at startup.
#[derive(Clone)]
pub struct SeedClient {
    /// OAuth client id.
    pub client_id: String,
    /// OAuth client secret (hashed before storage).
    pub client_secret: String,
    /// Owner participant id.
    pub participant_id: String,
    /// Scopes granted to the client; must be a subset of owner scopes.
    pub scopes: Scopes,
}

impl fmt::Debug for SeedClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SeedClient")
            .field("client_id", &self.client_id)
            .field("client_secret", &"<redacted>")
            .field("participant_id", &self.participant_id)
            .field("scopes", &self.scopes)
            .finish()
    }
}

/// Identity service configuration.
#[derive(Clone)]
pub struct IdentityConfig {
    /// HTTP listen address (`IDENTITY_ADDR`).
    pub bind_addr: String,
    /// PostgreSQL connection string (`IDENTITY_DATABASE_URL`).
    pub database_url: String,
    /// JWT issuer (`IDENTITY_ISSUER`).
    pub issuer: String,
    /// JWT audience (`IDENTITY_AUDIENCE`).
    pub audience: String,
    /// Access-token lifetime (`IDENTITY_ACCESS_TTL_SECONDS`).
    pub access_ttl: Duration,
    /// Refresh-token lifetime (`IDENTITY_REFRESH_TTL_SECONDS`).
    pub refresh_ttl: Duration,
    /// JWT clock-skew leeway (`IDENTITY_LEEWAY_SECONDS`).
    pub leeway: Duration,
    /// Directory for persisted signing-key material (`IDENTITY_DATA_DIR`).
    pub data_dir: PathBuf,
    /// Optional base64url 32-byte Ed25519 seed (`IDENTITY_SIGNING_KEY`).
    pub signing_key: Option<String>,
    /// Optional explicit key id (`IDENTITY_KEY_ID`).
    pub key_id: Option<String>,
    /// Development/test-only seeded OAuth clients (`IDENTITY_SEED_CLIENTS`).
    pub seed_clients: Vec<SeedClient>,
}

impl fmt::Debug for IdentityConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IdentityConfig")
            .field("bind_addr", &self.bind_addr)
            .field("database_url", &"<redacted>")
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("access_ttl", &self.access_ttl)
            .field("refresh_ttl", &self.refresh_ttl)
            .field("leeway", &self.leeway)
            .field("data_dir", &self.data_dir)
            .field(
                "signing_key",
                &self.signing_key.as_ref().map(|_| "<redacted>"),
            )
            .field("key_id", &self.key_id)
            .field(
                "seed_clients",
                &format!("{} seeded", self.seed_clients.len()),
            )
            .finish()
    }
}

impl IdentityConfig {
    /// Loads configuration from environment variables with local-dev defaults.
    pub fn from_env() -> Result<Self, String> {
        let bind_addr = env_string("IDENTITY_ADDR", DEFAULT_ADDR);
        let database_url = env_string("IDENTITY_DATABASE_URL", DEFAULT_DATABASE_URL);
        let issuer = env_string("IDENTITY_ISSUER", DEFAULT_ISSUER);
        let audience = env_string("IDENTITY_AUDIENCE", DEFAULT_AUDIENCE);
        let access_ttl_seconds =
            env_u64("IDENTITY_ACCESS_TTL_SECONDS", DEFAULT_ACCESS_TTL_SECONDS)?;
        let refresh_ttl_seconds =
            env_u64("IDENTITY_REFRESH_TTL_SECONDS", DEFAULT_REFRESH_TTL_SECONDS)?;
        let leeway_seconds = env_u64("IDENTITY_LEEWAY_SECONDS", DEFAULT_LEEWAY_SECONDS)?;
        if access_ttl_seconds == 0 {
            return Err("IDENTITY_ACCESS_TTL_SECONDS must be positive".to_string());
        }
        if refresh_ttl_seconds == 0 {
            return Err("IDENTITY_REFRESH_TTL_SECONDS must be positive".to_string());
        }
        let data_dir = env_path("IDENTITY_DATA_DIR", DEFAULT_DATA_DIR);
        let signing_key = optional_env("IDENTITY_SIGNING_KEY");
        let key_id = optional_env("IDENTITY_KEY_ID");
        let seed_clients = parse_seed_clients(optional_env("IDENTITY_SEED_CLIENTS").as_deref())?;
        Ok(Self {
            bind_addr,
            database_url,
            issuer,
            audience,
            access_ttl: Duration::from_secs(access_ttl_seconds),
            refresh_ttl: Duration::from_secs(refresh_ttl_seconds),
            leeway: Duration::from_secs(leeway_seconds),
            data_dir,
            signing_key,
            key_id,
            seed_clients,
        })
    }
}

fn optional_env(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.trim().is_empty())
}

fn env_string(name: &str, default: &str) -> String {
    optional_env(name).unwrap_or_else(|| default.to_string())
}

fn env_path(name: &str, default: &str) -> PathBuf {
    PathBuf::from(env_string(name, default))
}

fn env_u64(name: &str, default: u64) -> Result<u64, String> {
    match optional_env(name) {
        Some(value) => value
            .parse::<u64>()
            .map_err(|error| format!("invalid {name}: {error}")),
        None => Ok(default),
    }
}

fn parse_seed_clients(raw: Option<&str>) -> Result<Vec<SeedClient>, String> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let mut clients = Vec::new();
    let mut client_ids = HashSet::new();
    for (index, entry) in raw
        .split(';')
        .map(str::trim)
        .filter(|e| !e.is_empty())
        .enumerate()
    {
        let mut parts = entry.splitn(4, ':');
        let client_id = parts.next().unwrap_or_default().trim();
        let client_secret = parts.next().unwrap_or_default().trim();
        let participant_id = parts.next().unwrap_or_default().trim();
        let scopes_raw = parts.next().unwrap_or_default().trim();
        if client_id.is_empty()
            || client_secret.is_empty()
            || participant_id.is_empty()
            || scopes_raw.is_empty()
            || parts.next().is_some()
        {
            return Err(format!(
                "invalid IDENTITY_SEED_CLIENTS entry {}: expected client_id:client_secret:participant_id:scopes",
                index + 1
            ));
        }
        let scopes = Scopes::parse_claim(scopes_raw).map_err(|_| {
            format!(
                "invalid IDENTITY_SEED_CLIENTS scopes in entry {}",
                index + 1
            )
        })?;
        if scopes == Scopes::none() {
            return Err(format!(
                "invalid IDENTITY_SEED_CLIENTS scopes in entry {}",
                index + 1
            ));
        }
        if !client_ids.insert(client_id.to_string()) {
            return Err(format!(
                "duplicate client_id in IDENTITY_SEED_CLIENTS entry {}",
                index + 1
            ));
        }
        clients.push(SeedClient {
            client_id: client_id.to_string(),
            client_secret: client_secret.to_string(),
            participant_id: participant_id.to_string(),
            scopes,
        });
    }
    Ok(clients)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_signing_key() {
        let config = IdentityConfig {
            bind_addr: "127.0.0.1:0".to_string(),
            database_url: "postgres://localhost/identity".to_string(),
            issuer: "http://127.0.0.1:8084".to_string(),
            audience: "exchange".to_string(),
            access_ttl: Duration::from_secs(900),
            refresh_ttl: Duration::from_secs(100),
            leeway: Duration::from_secs(30),
            data_dir: PathBuf::from(".dev/identity"),
            signing_key: Some("secret-seed-material".to_string()),
            key_id: None,
            seed_clients: vec![SeedClient {
                client_id: "cli_test".to_string(),
                client_secret: "super-secret-client".to_string(),
                participant_id: "acct_test".to_string(),
                scopes: Scopes::read(),
            }],
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains("secret-seed-material"));
        assert!(!debug.contains("super-secret-client"));
        assert!(debug.contains("<redacted>"));
    }

    #[test]
    fn parses_seed_clients_and_rejects_invalid_entries() {
        let clients = parse_seed_clients(Some(
            "cli_bot:secret-1:acct_bot:read trade; cli_read:secret-2:acct_ro:read",
        ))
        .expect("clients");
        assert_eq!(clients.len(), 2);
        assert_eq!(clients[0].client_id, "cli_bot");
        assert_eq!(clients[0].participant_id, "acct_bot");
        assert_eq!(clients[0].scopes, Scopes::all());
        assert_eq!(clients[1].scopes, Scopes::read());
        assert!(parse_seed_clients(None).expect("none").is_empty());
        assert!(parse_seed_clients(Some("")).expect("empty").is_empty());
        assert!(parse_seed_clients(Some("missing")).is_err());
        assert!(parse_seed_clients(Some("cli:s:p:admin")).is_err());
        assert!(parse_seed_clients(Some("cli:s:p:read;cli:s2:p2:read")).is_err());
    }
}
