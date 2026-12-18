//! Token verification seam for private WebSocket authentication.

use std::collections::HashMap;

use async_trait::async_trait;
use exchange_domain::ParticipantId;

/// Why a token could not be accepted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthError {
    /// Token is missing, malformed or maps to no participant.
    InvalidToken,
    /// Verification backend is temporarily unavailable.
    Unavailable,
}

/// Resolves an opaque client token to a participant identity.
#[async_trait]
pub trait TokenVerifier: Send + Sync {
    async fn verify(&self, token: &str) -> Result<ParticipantId, AuthError>;
}

/// Development verifier backed by `token=participant,...` config.
#[derive(Clone, Debug, Default)]
pub struct DevTokenVerifier {
    tokens: HashMap<String, ParticipantId>,
}

impl DevTokenVerifier {
    /// Parses and validates `token=participant,...` pairs.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let mut tokens = HashMap::new();
        for entry in raw.split(',') {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            let Some((token, participant)) = entry.split_once('=') else {
                return Err(format!("invalid dev token entry `{entry}`"));
            };
            if token.is_empty() || participant.is_empty() {
                return Err(format!("invalid dev token entry `{entry}`"));
            }
            if tokens.contains_key(token) {
                return Err(format!("duplicate dev token `{token}`"));
            }
            tokens.insert(token.to_string(), ParticipantId::new(participant));
        }
        if tokens.is_empty() {
            return Err("at least one dev token mapping is required".to_string());
        }
        Ok(Self { tokens })
    }
}

#[async_trait]
impl TokenVerifier for DevTokenVerifier {
    async fn verify(&self, token: &str) -> Result<ParticipantId, AuthError> {
        self.tokens
            .get(token)
            .cloned()
            .ok_or(AuthError::InvalidToken)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PrivateDataConfig;

    #[tokio::test]
    async fn parses_and_verifies_dev_tokens() {
        let verifier = DevTokenVerifier::parse("alice-token=acct-7,dev-token=dev").expect("parse");
        assert_eq!(
            verifier.verify("alice-token").await.expect("alice"),
            ParticipantId::new("acct-7")
        );
        assert_eq!(
            verifier.verify("dev-token").await.expect("dev"),
            ParticipantId::new("dev")
        );
        assert_eq!(
            verifier.verify("unknown").await.unwrap_err(),
            AuthError::InvalidToken
        );
    }

    #[test]
    fn rejects_invalid_token_config() {
        assert!(DevTokenVerifier::parse("").is_err());
        assert!(DevTokenVerifier::parse("missing-participant").is_err());
        assert!(DevTokenVerifier::parse("a=one,a=two").is_err());
        assert!(DevTokenVerifier::parse("=one").is_err());
    }

    #[test]
    fn config_debug_redacts_tokens() {
        let config = PrivateDataConfig {
            bind_addr: "127.0.0.1:0".to_string(),
            kafka_brokers: "127.0.0.1:1".to_string(),
            kafka_topic: "private.reports".to_string(),
            symbols: exchange_domain::SymbolSpecs::parse("BTC-USD:0.01:0.0001").expect("symbols"),
            dev_tokens: "secret-token=acct-7".to_string(),
            auth_timeout: std::time::Duration::from_secs(5),
            idle_timeout: std::time::Duration::from_secs(60),
            slow_queue: 8,
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains("secret-token"));
    }
}
