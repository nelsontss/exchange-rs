//! Bearer JWT authentication and scope checks for private REST queries.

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

/// Verifies the request's Bearer JWT and requires the `read` scope.
pub(crate) async fn require_read(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Authenticated, ApiError> {
    let token =
        bearer_token(headers).ok_or_else(|| ApiError::unauthorized("missing bearer token"))?;
    let principal = verify(state.verifier.as_ref(), token).await?;
    if !principal.scopes.contains(Scope::Read) {
        return Err(ApiError::forbidden("token lacks required `read` scope"));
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
