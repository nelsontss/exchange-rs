//! Shared application state and startup initialization.

use std::sync::Arc;

use exchange_auth::{StaticTokenVerifier, TokenVerifier, VerifierConfig};
use sqlx::PgPool;

use crate::config::IdentityConfig;
use crate::keys::SigningKeys;
use crate::security;
use crate::store;

/// Shared state for HTTP handlers.
#[derive(Clone)]
pub struct AppState {
    pub(crate) pool: PgPool,
    pub(crate) keys: Arc<SigningKeys>,
    pub(crate) config: Arc<IdentityConfig>,
    pub(crate) verifier: Arc<dyn TokenVerifier>,
    pub(crate) dummy_password_hash: Arc<String>,
}

/// Loads keys, connects/migrates PostgreSQL, and builds the state.
pub async fn initialize(config: IdentityConfig) -> Result<AppState, String> {
    let keys = Arc::new(SigningKeys::load(&config)?);
    let pool = store::connect_and_migrate(&config.database_url).await?;
    let dummy_password_hash =
        tokio::task::spawn_blocking(|| security::hash_password("dummy-password-for-timing"))
            .await
            .map_err(|error| format!("join dummy password hash task: {error}"))??;
    let verifier_config = VerifierConfig {
        issuer: config.issuer.clone(),
        audience: config.audience.clone(),
        leeway_secs: config.leeway.as_secs(),
    };
    let verifier: Arc<dyn TokenVerifier> = Arc::new(StaticTokenVerifier::new(
        keys.decoding_key.clone(),
        verifier_config,
    ));
    Ok(AppState {
        pool,
        keys,
        config: Arc::new(config),
        verifier,
        dummy_password_hash: Arc::new(dummy_password_hash),
    })
}
