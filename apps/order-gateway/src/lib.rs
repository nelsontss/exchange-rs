//! Order gateway: stateless REST edge over engine-pod command RPCs.
//!
//! This first slice exposes submit/cancel with a single pod target, a temporary
//! dev participant header and temporary symbol tick/lot configuration.

mod api;
mod client;
mod config;
mod money;
mod rate_limit;

pub use api::{AppState, router, router_with_rate_limit};
pub use client::{PodCommandClient, PodRpcError, TonicPodClient};
pub use config::{GatewayConfig, RateLimitConfig};
pub use money::{DecimalError, SymbolSpec, SymbolSpecs};
pub use rate_limit::{GatewayRateLimitLayer, build_rate_limit_layer};
