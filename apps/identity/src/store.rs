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
    sqlx::raw_sql(include_str!("../migrations/0001_init.sql"))
        .execute(&pool)
        .await
        .map_err(|error| format!("apply identity schema: {error}"))?;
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
