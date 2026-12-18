//! HTTP API for registration, login, token lifecycle, JWKS, and health.

mod auth;
pub(crate) mod error;
mod http;
mod oauth;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::routing::{delete, get, post};

use crate::state::AppState;

/// Builds the identity HTTP router.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/auth/register", post(auth::register))
        .route("/v1/auth/login", post(auth::login))
        .route("/v1/auth/refresh", post(auth::refresh))
        .route("/v1/auth/logout", post(auth::logout))
        .route("/v1/auth/me", get(auth::me))
        .route(
            "/v1/oauth/clients",
            get(oauth::list_clients).post(oauth::create_client),
        )
        .route(
            "/v1/oauth/clients/{client_id}",
            delete(oauth::revoke_client),
        )
        .route("/v1/oauth/token", post(oauth::token))
        .route("/.well-known/jwks.json", get(http::jwks))
        .route("/v1/health", get(http::health))
        .layer(DefaultBodyLimit::max(4096))
        .with_state(state)
}
