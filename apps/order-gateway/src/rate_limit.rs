//! Shared Redis-backed GCRA rate limiting for order-entry endpoints.

use axum::body::Body;
use axum::http::{Request, Response};
use fred::clients::Pool;
use fred::interfaces::ClientLike;
use fred::prelude::Config as FredConfig;
use fred::types::Builder;
use tower_rate_limit_fred::{Key, KeyResolver, RateLimitLayer};

use crate::config::GatewayConfig;

/// Redis key prefix for the participant order-entry budget.
pub const RATE_LIMIT_KEY_PREFIX: &str = "order-gateway:rate-limit:orders";
const RATE_LIMIT_POOL_SIZE: usize = 4;

/// Resolves the rate-limit key from the temporary dev participant header.
#[derive(Clone, Debug)]
pub struct ParticipantKeyResolver {
    dev_participant: String,
}

impl ParticipantKeyResolver {
    /// Creates a resolver with the fallback dev participant.
    pub fn new(dev_participant: impl Into<String>) -> Self {
        Self {
            dev_participant: dev_participant.into(),
        }
    }

    /// Resolves the participant and Redis key for one request.
    pub fn resolve<T>(&self, request: &Request<T>) -> (String, Key) {
        let participant = request
            .headers()
            .get("x-participant-id")
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or(&self.dev_participant)
            .to_string();
        let key = Key::from(format!("{RATE_LIMIT_KEY_PREFIX}:{participant}"));
        (participant, key)
    }
}

impl KeyResolver for ParticipantKeyResolver {
    type ErrorBody = Body;

    fn key<T>(&self, request: &Request<T>) -> Result<Option<Key>, Response<Self::ErrorBody>> {
        Ok(Some(self.resolve(request).1))
    }
}

/// Concrete middleware layer used by the gateway server.
pub type GatewayRateLimitLayer = RateLimitLayer<Pool, ParticipantKeyResolver>;

/// Builds the shared Redis GCRA layer.
///
/// When `fail_open` is enabled and Redis is unavailable during startup, the
/// pool/layer are still installed and requests fail open until Redis recovers.
pub async fn build_rate_limit_layer(
    config: &GatewayConfig,
) -> Result<GatewayRateLimitLayer, String> {
    let redis_config = FredConfig::from_url(&config.rate_limit.redis_url)
        .map_err(|error| format!("invalid Redis rate-limit URL: {error}"))?;
    let mut builder = Builder::from_config(redis_config);
    builder.with_performance_config(|performance| {
        performance.default_command_timeout = config.rate_limit.timeout;
    });
    let pool = builder
        .build_pool(RATE_LIMIT_POOL_SIZE)
        .map_err(|error| format!("create Redis rate-limit pool: {error}"))?;
    if let Err(error) = pool.init().await {
        if config.rate_limit.fail_open {
            tracing::warn!(
                %error,
                "Redis rate limiter unavailable at startup; failing open until Redis recovers"
            );
        } else {
            return Err(format!("connect Redis rate limiter: {error}"));
        }
    }

    Ok(RateLimitLayer::builder()
        .conn(pool)
        .key_resolver(ParticipantKeyResolver::new(config.dev_participant.clone()))
        .capacity(config.rate_limit.burst)
        .emission_interval(config.rate_limit.emission_interval())
        .fail_open(config.rate_limit.fail_open)
        .build())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request_with_participant(participant: Option<&str>) -> Request<Body> {
        let mut builder = Request::builder().uri("/v1/orders");
        if let Some(participant) = participant {
            builder = builder.header("x-participant-id", participant);
        }
        builder.body(Body::empty()).expect("request")
    }

    #[test]
    fn key_resolver_uses_header_or_dev_default() {
        let resolver = ParticipantKeyResolver::new("dev-user");
        let (participant, key) = resolver.resolve(&request_with_participant(Some("acct-7")));
        assert_eq!(participant, "acct-7");
        assert_eq!(key.as_bytes(), b"order-gateway:rate-limit:orders:acct-7");

        let (participant, key) = resolver.resolve(&request_with_participant(None));
        assert_eq!(participant, "dev-user");
        assert_eq!(key.as_bytes(), b"order-gateway:rate-limit:orders:dev-user");
    }
}
