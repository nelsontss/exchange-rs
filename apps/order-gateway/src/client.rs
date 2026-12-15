//! Pod command client seam and tonic gRPC adapter.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use exchange_proto::exchange::v1::{
    CancelOrderRequest, CancelOrderResponse, SubmitOrderRequest, SubmitOrderResponse,
    symbol_service_client::SymbolServiceClient,
};
use tonic::Code;
use tonic::transport::{Channel, Endpoint};

/// Transport-level failure calling the pod command service.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PodRpcError {
    /// The pod rejected malformed wire input.
    InvalidArgument(String),
    /// The command deadline elapsed; outcome is unknown.
    DeadlineExceeded(String),
    /// The pod or symbol is unavailable.
    Unavailable(String),
    /// Unexpected gRPC/transport failure.
    Other(String),
}

impl fmt::Display for PodRpcError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument(message) => write!(formatter, "invalid argument: {message}"),
            Self::DeadlineExceeded(message) => write!(formatter, "deadline exceeded: {message}"),
            Self::Unavailable(message) => write!(formatter, "unavailable: {message}"),
            Self::Other(message) => write!(formatter, "rpc error: {message}"),
        }
    }
}

impl std::error::Error for PodRpcError {}

/// Synchronous command client for one engine pod.
#[async_trait]
pub trait PodCommandClient: Send + Sync + 'static {
    /// Sends a submit command and returns the pod's disposition.
    async fn submit_order(
        &self,
        request: SubmitOrderRequest,
    ) -> Result<SubmitOrderResponse, PodRpcError>;

    /// Sends a cancel command and returns the pod's disposition.
    async fn cancel_order(
        &self,
        request: CancelOrderRequest,
    ) -> Result<CancelOrderResponse, PodRpcError>;
}

/// Tonic-backed command client for a single pod.
pub struct TonicPodClient {
    client: SymbolServiceClient<Channel>,
    timeout: Duration,
}

impl TonicPodClient {
    /// Builds a lazy channel so the gateway can start before the pod is up.
    pub fn new(pod_url: &str, timeout: Duration) -> Result<Self, String> {
        let endpoint = Endpoint::from_shared(pod_url.to_string())
            .map_err(|error| format!("invalid pod URL `{pod_url}`: {error}"))?;
        Ok(Self {
            client: SymbolServiceClient::new(endpoint.connect_lazy()),
            timeout,
        })
    }
}

#[async_trait]
impl PodCommandClient for TonicPodClient {
    async fn submit_order(
        &self,
        request: SubmitOrderRequest,
    ) -> Result<SubmitOrderResponse, PodRpcError> {
        let mut client = self.client.clone();
        let mut request = tonic::Request::new(request);
        request.set_timeout(self.timeout);
        client
            .submit_order(request)
            .await
            .map(|response| response.into_inner())
            .map_err(map_status)
    }

    async fn cancel_order(
        &self,
        request: CancelOrderRequest,
    ) -> Result<CancelOrderResponse, PodRpcError> {
        let mut client = self.client.clone();
        let mut request = tonic::Request::new(request);
        request.set_timeout(self.timeout);
        client
            .cancel_order(request)
            .await
            .map(|response| response.into_inner())
            .map_err(map_status)
    }
}

fn map_status(status: tonic::Status) -> PodRpcError {
    let message = status.message().to_string();
    match status.code() {
        Code::InvalidArgument => PodRpcError::InvalidArgument(message),
        Code::DeadlineExceeded => PodRpcError::DeadlineExceeded(message),
        Code::Unavailable => PodRpcError::Unavailable(message),
        _ => PodRpcError::Other(format!("{:?}: {message}", status.code())),
    }
}
