//! gRPC adapters exposing the pod's command and public snapshot surfaces.

mod market_data_service;
mod symbol_service;
#[cfg(test)]
mod tests;

pub use market_data_service::MarketDataGrpcService;
pub use symbol_service::SymbolService;
