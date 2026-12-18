//! OAuth client management and client-credentials token issuance.

use axum::Json;
use axum::extract::rejection::{FormRejection, JsonRejection};
use axum::extract::{Form, Path, State};
use axum::http::header::{AUTHORIZATION, WWW_AUTHENTICATE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, SecondsFormat, Utc};
use exchange_auth::{Scope, Scopes};
use serde::{Deserialize, Serialize};

use super::auth::{require_user, scope_names};
use super::error::ApiError;
use crate::keys::now_secs;
use crate::security;
use crate::state::AppState;
use crate::store::{self, OAuthClientRow};

#[derive(Deserialize)]
pub(crate) struct CreateClientBody {
    name: String,
    #[serde(default)]
    scopes: Option<Vec<String>>,
}

#[derive(Serialize)]
struct ClientResponse {
    client_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    client_secret: Option<String>,
    name: String,
    scopes: Vec<String>,
    created_at: String,
}

#[derive(Serialize)]
struct ClientListResponse {
    clients: Vec<ClientResponse>,
}

#[derive(Deserialize)]
pub(crate) struct TokenForm {
    grant_type: String,
    #[serde(default)]
    scope: Option<String>,
}

#[derive(Serialize)]
struct OAuthTokenResponse {
    access_token: String,
    token_type: &'static str,
    expires_in: u64,
    scope: String,
}

/// OAuth 2.0 token-endpoint error response.
pub(crate) struct OAuthError {
    status: StatusCode,
    error: &'static str,
    description: String,
    authenticate: bool,
}

impl OAuthError {
    fn new(status: StatusCode, error: &'static str, description: impl Into<String>) -> Self {
        Self {
            status,
            error,
            description: description.into(),
            authenticate: false,
        }
    }

    fn invalid_request(description: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request", description)
    }

    fn invalid_client(description: impl Into<String>) -> Self {
        Self {
            authenticate: true,
            ..Self::new(StatusCode::UNAUTHORIZED, "invalid_client", description)
        }
    }

    fn unsupported_grant_type() -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "unsupported_grant_type",
            "only grant_type=client_credentials is supported",
        )
    }

    fn invalid_scope(description: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_scope", description)
    }

    fn server_error() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "identity service failed to issue a token",
        )
    }
}

impl IntoResponse for OAuthError {
    fn into_response(self) -> Response {
        let body = serde_json::json!({
            "error": self.error,
            "error_description": self.description,
        });
        let mut response = (self.status, Json(body)).into_response();
        if self.authenticate {
            response.headers_mut().insert(
                WWW_AUTHENTICATE,
                HeaderValue::from_static("Basic realm=\"identity\""),
            );
        }
        response
    }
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

/// `POST /v1/oauth/clients` — create an OAuth client owned by the user.
pub(crate) async fn create_client(
    State(state): State<AppState>,
    headers: HeaderMap,
    payload: Result<Json<CreateClientBody>, JsonRejection>,
) -> Result<Response, ApiError> {
    let principal = require_user(&state, &headers).await?;
    let Json(body) = payload.map_err(json_rejection)?;
    let name = validate_client_name(&body.name)?;
    let user = store::find_user_by_participant(&state.pool, principal.participant.as_str())
        .await
        .map_err(internal_db)?
        .ok_or_else(|| ApiError::unauthorized("unknown participant"))?;
    let (_, owner_scopes) = store::user_scopes(&user).map_err(internal_other)?;
    let scopes = match body.scopes {
        Some(requested) => parse_requested_scopes(&requested, owner_scopes)?,
        None => owner_scopes,
    };
    let client_id = security::random_id("cli").map_err(internal_other)?;
    let client_secret = security::random_token(32).map_err(internal_other)?;
    let secret_hash = security::hash_token(&client_secret);
    let now = now_secs();
    store::insert_oauth_client(
        &state.pool,
        &client_id,
        principal.participant.as_str(),
        &name,
        &secret_hash,
        scopes,
        now as i64,
    )
    .await
    .map_err(internal_db)?;
    Ok((
        StatusCode::CREATED,
        Json(ClientResponse {
            client_id,
            client_secret: Some(client_secret),
            name,
            scopes: scope_names(scopes),
            created_at: format_timestamp(now as i64),
        }),
    )
        .into_response())
}

/// `GET /v1/oauth/clients` — list active OAuth clients owned by the user.
pub(crate) async fn list_clients(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let principal = require_user(&state, &headers).await?;
    let rows = store::list_oauth_clients(&state.pool, principal.participant.as_str())
        .await
        .map_err(internal_db)?;
    let clients = rows
        .into_iter()
        .map(client_response)
        .collect::<Result<Vec<_>, _>>()
        .map_err(internal_other)?;
    Ok((StatusCode::OK, Json(ClientListResponse { clients })).into_response())
}

/// `DELETE /v1/oauth/clients/{client_id}` — revoke an owned client.
pub(crate) async fn revoke_client(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(client_id): Path<String>,
) -> Result<Response, ApiError> {
    let principal = require_user(&state, &headers).await?;
    let revoked = store::revoke_oauth_client(
        &state.pool,
        principal.participant.as_str(),
        &client_id,
        now_secs() as i64,
    )
    .await
    .map_err(internal_db)?;
    if !revoked {
        return Err(ApiError::client_not_found());
    }
    Ok(StatusCode::NO_CONTENT.into_response())
}

/// `POST /v1/oauth/token` — OAuth 2.0 client-credentials grant.
pub(crate) async fn token(
    State(state): State<AppState>,
    headers: HeaderMap,
    form: Result<Form<TokenForm>, FormRejection>,
) -> Result<Response, OAuthError> {
    let (client_id, client_secret) = parse_basic_auth(&headers)?;
    let Form(form) = form.map_err(|_| {
        OAuthError::invalid_request("expected application/x-www-form-urlencoded body")
    })?;
    if form.grant_type != "client_credentials" {
        return Err(OAuthError::unsupported_grant_type());
    }
    let client = store::find_oauth_client(&state.pool, &client_id)
        .await
        .map_err(|error| {
            tracing::error!(%error, "lookup OAuth client failed");
            OAuthError::server_error()
        })?
        .ok_or_else(|| OAuthError::invalid_client("invalid client credentials"))?;
    if client.revoked_at.is_some() {
        return Err(OAuthError::invalid_client("invalid client credentials"));
    }
    let expected_hash = security::hash_token(&client_secret);
    if !security::constant_time_eq(&expected_hash, &client.secret_hash) {
        return Err(OAuthError::invalid_client("invalid client credentials"));
    }
    let allowed_scopes = Scopes::parse_claim(&client.scopes).map_err(|_| {
        tracing::error!(client_id = %client.client_id, "stored OAuth client scopes are invalid");
        OAuthError::server_error()
    })?;
    let selected_scopes = match form.scope {
        None => allowed_scopes,
        Some(raw) => {
            let raw = raw.trim();
            if raw.is_empty() {
                return Err(OAuthError::invalid_scope("scope must not be empty"));
            }
            let requested =
                Scopes::parse_claim(raw).map_err(|_| OAuthError::invalid_scope("unknown scope"))?;
            if !scopes_subset(requested, allowed_scopes) {
                return Err(OAuthError::invalid_scope(
                    "requested scope exceeds the client's allowed scopes",
                ));
            }
            requested
        }
    };
    let participant = exchange_domain::ParticipantId::new(&client.owner_participant_id);
    let now = now_secs();
    let (access_token, expires_in) = state
        .keys
        .issue_client_access(
            &state.config,
            &participant,
            selected_scopes,
            now,
            &client.client_id,
        )
        .map_err(|error| {
            tracing::error!(%error, "issue OAuth client access token failed");
            OAuthError::server_error()
        })?;
    Ok((
        StatusCode::OK,
        Json(OAuthTokenResponse {
            access_token,
            token_type: "Bearer",
            expires_in,
            scope: selected_scopes.as_claim(),
        }),
    )
        .into_response())
}

fn parse_basic_auth(headers: &HeaderMap) -> Result<(String, String), OAuthError> {
    let header = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| OAuthError::invalid_client("missing client authentication"))?;
    let (scheme, encoded) = header
        .split_once(' ')
        .ok_or_else(|| OAuthError::invalid_client("invalid client authentication"))?;
    if !scheme.eq_ignore_ascii_case("Basic") {
        return Err(OAuthError::invalid_client(
            "client authentication must use HTTP Basic",
        ));
    }
    let decoded = STANDARD
        .decode(encoded.trim())
        .map_err(|_| OAuthError::invalid_client("invalid client authentication"))?;
    let decoded = String::from_utf8(decoded)
        .map_err(|_| OAuthError::invalid_client("invalid client authentication"))?;
    let (client_id, client_secret) = decoded
        .split_once(':')
        .ok_or_else(|| OAuthError::invalid_client("invalid client authentication"))?;
    if client_id.is_empty() || client_secret.is_empty() {
        return Err(OAuthError::invalid_client("invalid client credentials"));
    }
    Ok((client_id.to_string(), client_secret.to_string()))
}

fn validate_client_name(raw: &str) -> Result<String, ApiError> {
    let name = raw.trim();
    if !(1..=64).contains(&name.len()) {
        return Err(ApiError::invalid_request(
            "client name must be 1-64 characters",
        ));
    }
    if name.chars().any(char::is_control) {
        return Err(ApiError::invalid_request(
            "client name must not contain control characters",
        ));
    }
    Ok(name.to_string())
}

fn parse_requested_scopes(requested: &[String], owner_scopes: Scopes) -> Result<Scopes, ApiError> {
    if requested.is_empty() {
        return Err(ApiError::invalid_request("scopes must not be empty"));
    }
    let mut read = false;
    let mut trade = false;
    for raw in requested {
        let parsed = Scope::parse(raw.trim())
            .ok_or_else(|| ApiError::invalid_request(format!("unknown scope `{raw}`")))?;
        if !owner_scopes.contains(parsed) {
            return Err(ApiError::invalid_request(format!(
                "scope `{}` is not granted to this user",
                parsed.as_str()
            )));
        }
        match parsed {
            Scope::Read => read = true,
            Scope::Trade => trade = true,
        }
    }
    Ok(match (read, trade) {
        (true, true) => Scopes::all(),
        (true, false) => Scopes::read(),
        (false, true) => Scopes::trade(),
        (false, false) => return Err(ApiError::invalid_request("scopes must not be empty")),
    })
}

fn scopes_subset(requested: Scopes, allowed: Scopes) -> bool {
    (!requested.contains(Scope::Read) || allowed.contains(Scope::Read))
        && (!requested.contains(Scope::Trade) || allowed.contains(Scope::Trade))
}

fn client_response(client: OAuthClientRow) -> Result<ClientResponse, String> {
    let scopes = Scopes::parse_claim(&client.scopes).map_err(|_| {
        format!(
            "OAuth client {} has invalid stored scopes",
            client.client_id
        )
    })?;
    Ok(ClientResponse {
        client_id: client.client_id,
        client_secret: None,
        name: client.name,
        scopes: scope_names(scopes),
        created_at: format_timestamp(client.created_at),
    })
}

fn format_timestamp(secs: i64) -> String {
    DateTime::<Utc>::from_timestamp(secs, 0)
        .map(|ts| ts.to_rfc3339_opts(SecondsFormat::Secs, true))
        .unwrap_or_default()
}
