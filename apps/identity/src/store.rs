//! PostgreSQL schema setup and user/token persistence helpers.

use exchange_auth::Scopes;
use exchange_domain::ParticipantId;
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::{PgConnection, Row};

/// User record loaded from PostgreSQL.
#[derive(Clone, Debug)]
pub struct UserRow {
    pub participant_id: String,
    pub username: String,
    pub password_hash: String,
    pub scopes: String,
}

/// Connects to PostgreSQL and applies the idempotent schema migration.
pub async fn connect_and_migrate(database_url: &str) -> Result<PgPool, String> {
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(database_url)
        .await
        .map_err(|error| format!("connect to PostgreSQL: {error}"))?;
    for migration in [
        include_str!("../migrations/0001_init.sql"),
        include_str!("../migrations/0002_oauth_clients.sql"),
    ] {
        sqlx::raw_sql(migration)
            .execute(&pool)
            .await
            .map_err(|error| format!("apply identity schema: {error}"))?;
    }
    Ok(pool)
}

fn user_from_row(row: &sqlx::postgres::PgRow) -> Result<UserRow, sqlx::Error> {
    Ok(UserRow {
        participant_id: row.try_get("participant_id")?,
        username: row.try_get("username")?,
        password_hash: row.try_get("password_hash")?,
        scopes: row.try_get("scopes")?,
    })
}

/// Looks up a user by normalized username.
pub async fn find_user_by_username(
    pool: &PgPool,
    normalized: &str,
) -> Result<Option<UserRow>, sqlx::Error> {
    let row = sqlx::query(
        "SELECT participant_id, username, password_hash, scopes \
         FROM users WHERE username_normalized = $1",
    )
    .bind(normalized)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(user_from_row).transpose()
}

/// Looks up a user by participant ID.
pub async fn find_user_by_participant(
    pool: &PgPool,
    participant_id: &str,
) -> Result<Option<UserRow>, sqlx::Error> {
    let row = sqlx::query(
        "SELECT participant_id, username, password_hash, scopes \
         FROM users WHERE participant_id = $1",
    )
    .bind(participant_id)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(user_from_row).transpose()
}

/// Inserts a user, returning `false` when the normalized username already exists.
#[allow(clippy::too_many_arguments)]
pub async fn insert_user(
    pool: &PgPool,
    participant_id: &str,
    username: &str,
    username_normalized: &str,
    password_hash: &str,
    scopes: Scopes,
    created_at: i64,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "INSERT INTO users \
         (participant_id, username, username_normalized, password_hash, scopes, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (username_normalized) DO NOTHING",
    )
    .bind(participant_id)
    .bind(username)
    .bind(username_normalized)
    .bind(password_hash)
    .bind(scopes.as_claim())
    .bind(created_at)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Loads a user inside a refresh-token transaction.
pub async fn find_user_in_connection(
    connection: &mut PgConnection,
    participant_id: &str,
) -> Result<Option<UserRow>, sqlx::Error> {
    let row = sqlx::query(
        "SELECT participant_id, username, password_hash, scopes \
         FROM users WHERE participant_id = $1",
    )
    .bind(participant_id)
    .fetch_optional(connection)
    .await?;
    row.as_ref().map(user_from_row).transpose()
}

/// Parses stored user scopes; corrupt rows are rejected.
pub fn user_scopes(user: &UserRow) -> Result<(ParticipantId, Scopes), String> {
    let scopes = Scopes::parse_claim(&user.scopes)
        .map_err(|_| format!("user {} has invalid stored scopes", user.participant_id))?;
    Ok((ParticipantId::new(user.participant_id.clone()), scopes))
}

/// OAuth client record loaded from PostgreSQL.
#[derive(Clone, Debug)]
pub struct OAuthClientRow {
    pub client_id: String,
    pub owner_participant_id: String,
    pub name: String,
    pub secret_hash: String,
    pub scopes: String,
    pub created_at: i64,
    pub revoked_at: Option<i64>,
}

fn oauth_client_from_row(row: &sqlx::postgres::PgRow) -> Result<OAuthClientRow, sqlx::Error> {
    Ok(OAuthClientRow {
        client_id: row.try_get("client_id")?,
        owner_participant_id: row.try_get("owner_participant_id")?,
        name: row.try_get("name")?,
        secret_hash: row.try_get("secret_hash")?,
        scopes: row.try_get("scopes")?,
        created_at: row.try_get("created_at")?,
        revoked_at: row.try_get("revoked_at")?,
    })
}

/// Inserts an OAuth client.
#[allow(clippy::too_many_arguments)]
pub async fn insert_oauth_client(
    pool: &PgPool,
    client_id: &str,
    owner_participant_id: &str,
    name: &str,
    secret_hash: &str,
    scopes: Scopes,
    created_at: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO oauth_clients \
         (client_id, owner_participant_id, name, secret_hash, scopes, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(client_id)
    .bind(owner_participant_id)
    .bind(name)
    .bind(secret_hash)
    .bind(scopes.as_claim())
    .bind(created_at)
    .execute(pool)
    .await?;
    Ok(())
}

/// Lists active OAuth clients owned by a participant.
pub async fn list_oauth_clients(
    pool: &PgPool,
    owner_participant_id: &str,
) -> Result<Vec<OAuthClientRow>, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT client_id, owner_participant_id, name, secret_hash, scopes, created_at, revoked_at \
         FROM oauth_clients \
         WHERE owner_participant_id = $1 AND revoked_at IS NULL \
         ORDER BY created_at, client_id",
    )
    .bind(owner_participant_id)
    .fetch_all(pool)
    .await?;
    rows.iter().map(oauth_client_from_row).collect()
}

/// Looks up an OAuth client by id, including revoked rows.
pub async fn find_oauth_client(
    pool: &PgPool,
    client_id: &str,
) -> Result<Option<OAuthClientRow>, sqlx::Error> {
    let row = sqlx::query(
        "SELECT client_id, owner_participant_id, name, secret_hash, scopes, created_at, revoked_at \
         FROM oauth_clients WHERE client_id = $1",
    )
    .bind(client_id)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(oauth_client_from_row).transpose()
}

/// Revokes an OAuth client owned by a participant; returns false if not owned/found.
pub async fn revoke_oauth_client(
    pool: &PgPool,
    owner_participant_id: &str,
    client_id: &str,
    revoked_at: i64,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE oauth_clients SET revoked_at = COALESCE(revoked_at, $1) \
         WHERE client_id = $2 AND owner_participant_id = $3",
    )
    .bind(revoked_at)
    .bind(client_id)
    .bind(owner_participant_id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Inserts a non-login owner user for seeded development OAuth clients.
#[allow(clippy::too_many_arguments)]
pub async fn insert_seed_user(
    pool: &PgPool,
    participant_id: &str,
    username: &str,
    username_normalized: &str,
    password_hash: &str,
    scopes: Scopes,
    created_at: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO users \
         (participant_id, username, username_normalized, password_hash, scopes, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (participant_id) DO NOTHING",
    )
    .bind(participant_id)
    .bind(username)
    .bind(username_normalized)
    .bind(password_hash)
    .bind(scopes.as_claim())
    .bind(created_at)
    .execute(pool)
    .await?;
    Ok(())
}

/// Upserts a seeded development OAuth client.
#[allow(clippy::too_many_arguments)]
pub async fn upsert_seed_client(
    pool: &PgPool,
    client_id: &str,
    owner_participant_id: &str,
    name: &str,
    secret_hash: &str,
    scopes: Scopes,
    created_at: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO oauth_clients \
         (client_id, owner_participant_id, name, secret_hash, scopes, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (client_id) DO UPDATE SET \
            owner_participant_id = EXCLUDED.owner_participant_id, \
            name = EXCLUDED.name, \
            secret_hash = EXCLUDED.secret_hash, \
            scopes = EXCLUDED.scopes, \
            revoked_at = NULL",
    )
    .bind(client_id)
    .bind(owner_participant_id)
    .bind(name)
    .bind(secret_hash)
    .bind(scopes.as_claim())
    .bind(created_at)
    .execute(pool)
    .await?;
    Ok(())
}
