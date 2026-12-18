//! Engine-pod gRPC snapshot client used for lazy book seeding.

use std::time::Duration;

use exchange_proto::exchange::v1::{
    GetBookSnapshotRequest, GetBookSnapshotResponse,
    market_data_service_client::MarketDataServiceClient,
};
use tonic::transport::{Channel, Endpoint};

/// Tonic client for the engine pod's public snapshot service.
pub(crate) struct EngineSnapshotClient {
    client: MarketDataServiceClient<Channel>,
    timeout: Duration,
}

impl EngineSnapshotClient {
    pub(crate) fn new(engine_url: &str, timeout: Duration) -> Result<Self, String> {
        let endpoint = Endpoint::from_shared(engine_url.to_string())
            .map_err(|error| format!("invalid engine URL `{engine_url}`: {error}"))?;
        Ok(Self {
            client: MarketDataServiceClient::new(endpoint.connect_lazy()),
            timeout,
        })
    }

    pub(crate) async fn get_book_snapshot(
        &self,
        symbol: &str,
    ) -> Result<GetBookSnapshotResponse, String> {
        let mut client = self.client.clone();
        let mut request = tonic::Request::new(GetBookSnapshotRequest {
            symbol: symbol.to_string(),
        });
        request.set_timeout(self.timeout);
        client
            .get_book_snapshot(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| format!("{:?}: {}", status.code(), status.message()))
    }
}
