//! Registration, password login, refresh rotation, logout, and `/me`.

use axum::Json;
use axum::extract::State;
use axum::extract::rejection::JsonRejection;
use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION};
use axum::response::{IntoResponse, Response};
use exchange_auth::{AuthError, Principal, Scope, Scopes};
use serde::{Deserialize, Serialize};
use sqlx::Row;

use super::error::ApiError;
use crate::keys::now_secs;
use crate::security;
use crate::state::AppState;
use crate::store::{self, UserRow};

#[derive(Deserialize)]
pub(crate) struct RegisterBody {
    username: String,
    password: String,
}

#[derive(Deserialize)]
pub(crate) struct LoginBody {
    username: String,
    password: String,
}

#[derive(Deserialize)]
pub(crate) struct RefreshBody {
    refresh_token: String,
}

#[derive(Deserialize)]
pub(crate) struct LogoutBody {
    refresh_token: String,
}

#[derive(Serialize)]
struct RegisterResponse {
    participant_id: String,
    username: String,
}

#[derive(Serialize)]
struct TokenResponse {
    participant_id: String,
    access_token: String,
    token_type: &'static str,
    expires_in: u64,
    refresh_token: String,
}

#[derive(Serialize)]
struct MeResponse {
    participant_id: String,
    username: String,
    scopes: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    client_id: Option<String>,
}

fn json_rejection(_rejection: JsonRejection) -> ApiError {
    ApiError::invalid_request("invalid JSON request body")
}

fn internal_db(error: sqlx::Error) -> ApiError {
    tracing::error!(%error, "identity database operation failed");
    ApiError::internal()
}

fn internal_other(error: impl std::fmt::Display) -> ApiError {
    tracing::error!(%error, "identity operation failed");
    ApiError::internal()
}

/// `POST /v1/auth/register`.
pub(crate) async fn register(
    State(state): State<AppState>,
    payload: Result<Json<RegisterBody>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(body) = payload.map_err(json_rejection)?;
    let username =
        security::validate_username(&body.username).map_err(ApiError::invalid_request)?;
    let normalized = username.to_ascii_lowercase();
    security::validate_password(&body.password).map_err(ApiError::invalid_request)?;
    let password = body.password;
    let password_hash = tokio::task::spawn_blocking(move || security::hash_password(&password))
        .await
        .map_err(internal_other)?
        .map_err(internal_other)?;
    let participant_id = security::random_participant_id().map_err(internal_other)?;
    let inserted = store::insert_user(
        &state.pool,
        &participant_id,
        &username,
        &normalized,
        &password_hash,
        Scopes::all(),
        now_secs() as i64,
    )
    .await
    .map_err(internal_db)?;
    if !inserted {
        return Err(ApiError::username_taken());
    }
    Ok((
        StatusCode::CREATED,
        Json(RegisterResponse {
            participant_id,
            username,
        }),
    )
        .into_response())
}

/// `POST /v1/auth/login`.
pub(crate) async fn login(
    State(state): State<AppState>,
    payload: Result<Json<LoginBody>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(body) = payload.map_err(json_rejection)?;
    let username =
        security::validate_username(&body.username).map_err(ApiError::invalid_request)?;
    security::validate_password(&body.password).map_err(ApiError::invalid_request)?;
    let normalized = username.to_ascii_lowercase();
    let user = store::find_user_by_username(&state.pool, &normalized)
        .await
        .map_err(internal_db)?;
    let hash = user
        .as_ref()
        .map(|user| user.password_hash.clone())
        .unwrap_or_else(|| state.dummy_password_hash.as_ref().clone());
    let password = body.password.clone();
    let valid = tokio::task::spawn_blocking(move || security::verify_password(&password, &hash))
        .await
        .map_err(internal_other)?;
    let Some(user) = user else {
        return Err(ApiError::invalid_credentials());
    };
    if !valid {
        return Err(ApiError::invalid_credentials());
    }
    let family_id = security::random_id("fam").map_err(internal_other)?;
    let response = create_session(&state, &user, &family_id, &state.pool).await?;
    Ok((StatusCode::OK, Json(response)).into_response())
}

async fn create_session(
    state: &AppState,
    user: &UserRow,
    family_id: &str,
    pool: &sqlx::PgPool,
) -> Result<TokenResponse, ApiError> {
    let now = now_secs();
    let refresh_raw = security::random_token(32).map_err(internal_other)?;
    let refresh_id = security::random_id("rt").map_err(internal_other)?;
    let token_hash = security::hash_token(&refresh_raw);
    let expires_at = now as i64 + state.config.refresh_ttl.as_secs() as i64;
    sqlx::query(
        "INSERT INTO refresh_tokens \
         (id, family_id, participant_id, token_hash, expires_at, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(&refresh_id)
    .bind(family_id)
    .bind(&user.participant_id)
    .bind(&token_hash)
    .bind(expires_at)
    .bind(now as i64)
    .execute(pool)
    .await
    .map_err(internal_db)?;
    let (participant, scopes) = store::user_scopes(user).map_err(internal_other)?;
    let (access_token, expires_in) = state
        .keys
        .issue_access(&state.config, &participant, scopes, now)
        .map_err(internal_other)?;
    Ok(TokenResponse {
        participant_id: user.participant_id.clone(),
        access_token,
        token_type: "Bearer",
        expires_in,
        refresh_token: refresh_raw,
    })
}

/// `POST /v1/auth/refresh`.
pub(crate) async fn refresh(
    State(state): State<AppState>,
    payload: Result<Json<RefreshBody>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(body) = payload.map_err(json_rejection)?;
    if body.refresh_token.trim().is_empty() {
        return Err(ApiError::unauthorized("invalid refresh token"));
    }
    let token_hash = security::hash_token(body.refresh_token.trim());
    let now = now_secs();
    let mut tx = state.pool.begin().await.map_err(internal_db)?;
    let row = sqlx::query(
        "SELECT id, family_id, participant_id, expires_at, revoked_at, replaced_by \
         FROM refresh_tokens WHERE token_hash = $1 FOR UPDATE",
    )
    .bind(&token_hash)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal_db)?;
    let Some(row) = row else {
        return Err(ApiError::unauthorized("invalid refresh token"));
    };
    let id: String = row.try_get("id").map_err(internal_db)?;
    let family_id: String = row.try_get("family_id").map_err(internal_db)?;
    let participant_id: String = row.try_get("participant_id").map_err(internal_db)?;
    let expires_at: i64 = row.try_get("expires_at").map_err(internal_db)?;
    let revoked_at: Option<i64> = row.try_get("revoked_at").map_err(internal_db)?;
    let replaced_by: Option<String> = row.try_get("replaced_by").map_err(internal_db)?;

    if revoked_at.is_some() || replaced_by.is_some() {
        if replaced_by.is_some() {
            sqlx::query(
                "UPDATE refresh_tokens SET revoked_at = $1 \
                 WHERE family_id = $2 AND revoked_at IS NULL",
            )
            .bind(now as i64)
            .bind(&family_id)
            .execute(&mut *tx)
            .await
            .map_err(internal_db)?;
            tx.commit().await.map_err(internal_db)?;
        }
        return Err(ApiError::unauthorized("invalid refresh token"));
    }
    if expires_at <= now as i64 {
        return Err(ApiError::unauthorized("invalid refresh token"));
    }
    let Some(user) = store::find_user_in_connection(&mut tx, &participant_id)
        .await
        .map_err(internal_db)?
    else {
        return Err(ApiError::unauthorized("invalid refresh token"));
    };

    let refresh_raw = security::random_token(32).map_err(internal_other)?;
    let refresh_id = security::random_id("rt").map_err(internal_other)?;
    let new_hash = security::hash_token(&refresh_raw);
    let new_expires_at = now as i64 + state.config.refresh_ttl.as_secs() as i64;
    sqlx::query(
        "INSERT INTO refresh_tokens \
         (id, family_id, participant_id, token_hash, expires_at, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(&refresh_id)
    .bind(&family_id)
    .bind(&participant_id)
    .bind(&new_hash)
    .bind(new_expires_at)
    .bind(now as i64)
    .execute(&mut *tx)
    .await
    .map_err(internal_db)?;
    sqlx::query("UPDATE refresh_tokens SET revoked_at = $1, replaced_by = $2 WHERE id = $3")
        .bind(now as i64)
        .bind(&refresh_id)
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(internal_db)?;
    tx.commit().await.map_err(internal_db)?;

    let (participant, scopes) = store::user_scopes(&user).map_err(internal_other)?;
    let (access_token, expires_in) = state
        .keys
        .issue_access(&state.config, &participant, scopes, now)
        .map_err(internal_other)?;
    Ok((
        StatusCode::OK,
        Json(TokenResponse {
            participant_id,
            access_token,
            token_type: "Bearer",
            expires_in,
            refresh_token: refresh_raw,
        }),
    )
        .into_response())
}

/// `POST /v1/auth/logout` — revokes the refresh-token session family.
pub(crate) async fn logout(
    State(state): State<AppState>,
    payload: Result<Json<LogoutBody>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(body) = payload.map_err(json_rejection)?;
    let token = body.refresh_token.trim();
    if !token.is_empty() {
        let token_hash = security::hash_token(token);
        let row = sqlx::query("SELECT family_id FROM refresh_tokens WHERE token_hash = $1")
            .bind(&token_hash)
            .fetch_optional(&state.pool)
            .await
            .map_err(internal_db)?;
        if let Some(row) = row {
            let family_id: String = row.try_get("family_id").map_err(internal_db)?;
            sqlx::query(
                "UPDATE refresh_tokens SET revoked_at = $1 \
                 WHERE family_id = $2 AND revoked_at IS NULL",
            )
            .bind(now_secs() as i64)
            .bind(family_id)
            .execute(&state.pool)
            .await
            .map_err(internal_db)?;
        }
    }
    Ok(StatusCode::NO_CONTENT.into_response())
}

/// `GET /v1/auth/me`.
pub(crate) async fn me(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let principal = authenticate(&state, &headers).await?;
    let user = store::find_user_by_participant(&state.pool, principal.participant.as_str())
        .await
        .map_err(internal_db)?
        .ok_or_else(|| ApiError::unauthorized("unknown participant"))?;
    Ok((
        StatusCode::OK,
        Json(MeResponse {
            participant_id: user.participant_id,
            username: user.username,
            scopes: scope_names(principal.scopes),
            client_id: principal.client_id,
        }),
    )
        .into_response())
}

/// Authenticates any valid user or OAuth-client Bearer JWT.
pub(crate) async fn authenticate(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, ApiError> {
    let Some(token) = bearer_token(headers) else {
        return Err(ApiError::unauthorized("missing bearer token"));
    };
    match state.verifier.verify(token).await {
        Ok(principal) => Ok(principal),
        Err(AuthError::InvalidToken) => Err(ApiError::unauthorized("invalid bearer token")),
        Err(AuthError::Unavailable) => Err(ApiError::service_unavailable()),
    }
}

/// Authenticates a human user access token; OAuth client tokens may not manage clients.
pub(crate) async fn require_user(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Principal, ApiError> {
    let principal = authenticate(state, headers).await?;
    if principal.client_id.is_some() {
        return Err(ApiError::forbidden(
            "user access token required for OAuth client management",
        ));
    }
    Ok(principal)
}

/// Converts a scope bitmask into the client API array form.
pub(crate) fn scope_names(scopes: Scopes) -> Vec<String> {
    let mut names = Vec::new();
    if scopes.contains(Scope::Read) {
        names.push(exchange_auth::SCOPE_READ.to_string());
    }
    if scopes.contains(Scope::Trade) {
        names.push(exchange_auth::SCOPE_TRADE.to_string());
    }
    names
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let header = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = header.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("Bearer") {
        return None;
    }
    let token = token.trim();
    if token.is_empty() { None } else { Some(token) }
}
