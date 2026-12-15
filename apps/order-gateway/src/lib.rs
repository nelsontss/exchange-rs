//! Order gateway: stateless REST edge over engine-pod command RPCs.
//!
//! This first slice exposes submit/cancel with a single pod target, a temporary
//! dev participant header and temporary symbol tick/lot configuration.

mod api;
mod client;
mod config;
mod money;

pub use api::{AppState, router};
pub use client::{PodCommandClient, PodRpcError, TonicPodClient};
pub use config::GatewayConfig;
pub use money::{DecimalError, SymbolSpec, SymbolSpecs};
