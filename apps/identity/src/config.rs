//! Environment-based configuration for the identity service.

use std::env;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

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
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains("secret-seed-material"));
        assert!(debug.contains("<redacted>"));
    }
}
