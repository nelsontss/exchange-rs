//! HTTP API for registration, login, token lifecycle, JWKS, and health.

mod auth;
pub(crate) mod error;
mod http;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};

use crate::state::AppState;

/// Builds the identity HTTP router.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/auth/register", post(auth::register))
        .route("/v1/auth/login", post(auth::login))
        .route("/v1/auth/refresh", post(auth::refresh))
        .route("/v1/auth/logout", post(auth::logout))
        .route("/v1/auth/me", get(auth::me))
        .route("/.well-known/jwks.json", get(http::jwks))
        .route("/v1/health", get(http::health))
        .layer(DefaultBodyLimit::max(4096))
        .with_state(state)
}
