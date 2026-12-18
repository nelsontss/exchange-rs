//! Shared application state and startup initialization.

use std::sync::Arc;

use exchange_auth::{Scopes, StaticTokenVerifier, TokenVerifier, VerifierConfig};
use sqlx::PgPool;

use crate::config::{IdentityConfig, SeedClient};
use crate::keys::{SigningKeys, now_secs};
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
    seed_clients(&pool, &config.seed_clients).await?;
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

async fn seed_clients(pool: &PgPool, seeds: &[SeedClient]) -> Result<(), String> {
    for seed in seeds {
        let username = seed_username(&seed.participant_id);
        let normalized = username.to_ascii_lowercase();
        let exists = store::find_user_by_participant(pool, &seed.participant_id)
            .await
            .map_err(|error| format!("check seeded user: {error}"))?;
        if exists.is_none() {
            let password_hash = tokio::task::spawn_blocking(|| {
                let secret = security::random_token(32)?;
                security::hash_password(&secret)
            })
            .await
            .map_err(|error| format!("join seed password hash task: {error}"))??;
            store::insert_seed_user(
                pool,
                &seed.participant_id,
                &username,
                &normalized,
                &password_hash,
                Scopes::all(),
                now_secs() as i64,
            )
            .await
            .map_err(|error| format!("insert seeded user: {error}"))?;
        }
        let secret_hash = security::hash_token(&seed.client_secret);
        store::upsert_seed_client(
            pool,
            &seed.client_id,
            &seed.participant_id,
            &format!("seed:{}", seed.client_id),
            &secret_hash,
            seed.scopes,
            now_secs() as i64,
        )
        .await
        .map_err(|error| format!("upsert seeded OAuth client: {error}"))?;
    }
    if !seeds.is_empty() {
        tracing::info!(count = seeds.len(), "seeded development OAuth clients");
    }
    Ok(())
}

fn seed_username(participant_id: &str) -> String {
    let mut username = String::from("seed_");
    for ch in participant_id.chars() {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() || matches!(lower, '_' | '-' | '.') {
            username.push(lower);
        } else {
            username.push('_');
        }
    }
    username.truncate(32);
    username
}
