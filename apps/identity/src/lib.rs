//! Identity provider: registration, password login, JWT/JWKS, refresh/logout.

mod api;
pub mod config;
mod keys;
mod security;
mod state;
mod store;

pub use api::router;
pub use config::IdentityConfig;
pub use state::{AppState, initialize};
