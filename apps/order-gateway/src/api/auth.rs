//! Bearer JWT authentication and scope checks for gateway endpoints.

use axum::http::{HeaderMap, header::AUTHORIZATION};
use exchange_auth::{AuthError, Principal, Scope, TokenVerifier};
use exchange_domain::ParticipantId;

use super::AppState;
use super::error::ApiError;

/// Authenticated caller identity and granted scopes.
#[derive(Clone, Debug)]
pub(crate) struct Authenticated {
    pub participant: ParticipantId,
}

/// Verifies the request's Bearer JWT and checks the required scope.
pub(crate) async fn require(
    state: &AppState,
    headers: &HeaderMap,
    required: Scope,
) -> Result<Authenticated, ApiError> {
    let token =
        bearer_token(headers).ok_or_else(|| ApiError::unauthorized("missing bearer token"))?;
    let principal = verify(state.verifier.as_ref(), token).await?;
    if !principal.scopes.contains(required) {
        return Err(ApiError::forbidden(format!(
            "token lacks required `{}` scope",
            required.as_str()
        )));
    }
    Ok(Authenticated {
        participant: principal.participant,
    })
}

async fn verify(verifier: &dyn TokenVerifier, token: &str) -> Result<Principal, ApiError> {
    match verifier.verify(token).await {
        Ok(principal) => Ok(principal),
        Err(AuthError::InvalidToken) => {
            Err(ApiError::unauthorized("invalid or expired bearer token"))
        }
        Err(AuthError::Unavailable) => Err(ApiError::service_unavailable(
            "identity verification is unavailable",
        )),
    }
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
