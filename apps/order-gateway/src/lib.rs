//! Order gateway: stateless REST edge over engine-pod command RPCs.
//!
//! This slice exposes submit/cancel with a single pod target, JWT Bearer
//! authentication via cached identity JWKS, and temporary symbol tick/lot
//! configuration.

mod api;
mod client;
mod config;

pub use api::{AppState, router};
pub use client::{PodCommandClient, PodRpcError, TonicPodClient};
pub use config::GatewayConfig;
pub use exchange_domain::{DecimalError, SymbolSpec, SymbolSpecs};
