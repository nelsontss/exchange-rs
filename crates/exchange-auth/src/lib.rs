//! Shared JWT claims, scopes, JWKS fetching, and token verification.
//!
//! Claims are signed by the identity provider and verified offline by the order
//! gateway and private market-data service using cached public keys.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use exchange_domain::ParticipantId;
use jsonwebtoken::jwk::{Jwk, JwkSet, KeyAlgorithm};
use jsonwebtoken::{Algorithm, DecodingKey, Header, Validation, decode, decode_header};
use serde::{Deserialize, Serialize};

/// Scope required to read private/market queries.
pub const SCOPE_READ: &str = "read";
/// Scope required to submit/cancel orders.
pub const SCOPE_TRADE: &str = "trade";

/// A single client capability carried in the JWT `scope` claim.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Scope {
    Read,
    Trade,
}

impl Scope {
    /// Wire name in the `scope` claim.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => SCOPE_READ,
            Self::Trade => SCOPE_TRADE,
        }
    }

    /// Parses a scope name.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            SCOPE_READ => Some(Self::Read),
            SCOPE_TRADE => Some(Self::Trade),
            _ => None,
        }
    }
}

/// Parsed capability bitmask from a JWT `scope` claim.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Scopes(u8);

impl Scopes {
    const READ: u8 = 0b01;
    const TRADE: u8 = 0b10;

    /// Empty scope set.
    pub const fn none() -> Self {
        Self(0)
    }

    /// `read` only.
    pub const fn read() -> Self {
        Self(Self::READ)
    }

    /// `trade` only.
    pub const fn trade() -> Self {
        Self(Self::TRADE)
    }

    /// Default user scopes: `read trade`.
    pub const fn all() -> Self {
        Self(Self::READ | Self::TRADE)
    }

    /// Parses a space-separated `scope` claim. Unknown scope names are rejected.
    pub fn parse_claim(raw: &str) -> Result<Self, AuthError> {
        let mut scopes = 0u8;
        for name in raw.split_whitespace() {
            match Scope::parse(name) {
                Some(Scope::Read) => scopes |= Self::READ,
                Some(Scope::Trade) => scopes |= Self::TRADE,
                None => return Err(AuthError::InvalidToken),
            }
        }
        Ok(Self(scopes))
    }

    /// Serializes as the space-separated `scope` claim.
    pub fn as_claim(self) -> String {
        let mut names = Vec::new();
        if self.contains(Scope::Read) {
            names.push(SCOPE_READ);
        }
        if self.contains(Scope::Trade) {
            names.push(SCOPE_TRADE);
        }
        names.join(" ")
    }

    /// Returns whether the scope set contains `scope`.
    pub const fn contains(self, scope: Scope) -> bool {
        match scope {
            Scope::Read => self.0 & Self::READ != 0,
            Scope::Trade => self.0 & Self::TRADE != 0,
        }
    }
}

/// JWT access-token claims issued by the identity service.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Claims {
    /// Issuer URL/identifier.
    pub iss: String,
    /// Participant ID.
    pub sub: String,
    /// Intended audience (`exchange` by default).
    pub aud: String,
    /// Space-separated scopes (`read trade`).
    pub scope: String,
    /// Expiration time (Unix seconds).
    pub exp: u64,
    /// Issued-at time (Unix seconds).
    pub iat: u64,
    /// Unique token id.
    pub jti: String,
    /// OAuth client id for client-credentials tokens; omitted for user tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
}

impl Claims {
    /// Parses the participant ID from `sub`.
    pub fn participant(&self) -> Result<ParticipantId, AuthError> {
        if self.sub.trim().is_empty() {
            return Err(AuthError::InvalidToken);
        }
        Ok(ParticipantId::new(self.sub.clone()))
    }

    /// Parses the scope claim.
    pub fn scopes(&self) -> Result<Scopes, AuthError> {
        Scopes::parse_claim(&self.scope)
    }
}

/// Verified participant identity and capabilities.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Principal {
    /// Participant resolved from the JWT `sub`.
    pub participant: ParticipantId,
    /// Scopes granted by the token.
    pub scopes: Scopes,
    /// Token expiration time (Unix seconds).
    pub expires_at: u64,
    /// OAuth client id when the token was issued to an OAuth client.
    pub client_id: Option<String>,
}

/// Why a token could not be accepted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthError {
    /// Token is missing, malformed, expired, or fails validation.
    InvalidToken,
    /// Verification keys could not be retrieved.
    Unavailable,
}

/// Resolves a bearer token to an authenticated participant.
#[async_trait]
pub trait TokenVerifier: Send + Sync {
    async fn verify(&self, token: &str) -> Result<Principal, AuthError>;
}

/// Validation settings shared by identity and verifying services.
#[derive(Clone, Debug)]
pub struct VerifierConfig {
    /// Expected `iss`.
    pub issuer: String,
    /// Expected `aud`.
    pub audience: String,
    /// Clock skew leeway in seconds.
    pub leeway_secs: u64,
}

impl VerifierConfig {
    /// Builds a jsonwebtoken validation requiring `iss`, `aud`, `sub`, `exp`, `iat`.
    pub fn validation(&self) -> Validation {
        let mut validation = Validation::new(Algorithm::EdDSA);
        validation.leeway = self.leeway_secs;
        validation.validate_nbf = true;
        validation.set_issuer(&[self.issuer.as_str()]);
        validation.set_audience(&[self.audience.as_str()]);
        validation.required_spec_claims = HashSet::from([
            "iss".to_string(),
            "sub".to_string(),
            "aud".to_string(),
            "exp".to_string(),
            "iat".to_string(),
        ]);
        validation
    }

    /// Converts verified claims into a principal.
    pub fn principal(&self, claims: Claims) -> Result<Principal, AuthError> {
        let participant = claims.participant()?;
        let scopes = claims.scopes()?;
        Ok(Principal {
            participant,
            scopes,
            expires_at: claims.exp,
            client_id: claims.client_id,
        })
    }
}

/// Verifies a JWT using a local decoding key and validation config.
pub fn decode_claims(
    token: &str,
    key: &DecodingKey,
    validation: &Validation,
) -> Result<Claims, AuthError> {
    let data = decode::<Claims>(token, key, validation).map_err(|_| AuthError::InvalidToken)?;
    Ok(data.claims)
}

/// JWT verifier backed by a single static public key.
pub struct StaticTokenVerifier {
    key: DecodingKey,
    config: VerifierConfig,
    validation: Validation,
}

impl StaticTokenVerifier {
    /// Creates a verifier for tokens signed by the given public key.
    pub fn new(key: DecodingKey, config: VerifierConfig) -> Self {
        let validation = config.validation();
        Self {
            key,
            config,
            validation,
        }
    }
}

#[async_trait]
impl TokenVerifier for StaticTokenVerifier {
    async fn verify(&self, token: &str) -> Result<Principal, AuthError> {
        let header = decode_header(token).map_err(|_| AuthError::InvalidToken)?;
        if header.alg != Algorithm::EdDSA {
            return Err(AuthError::InvalidToken);
        }
        let claims = decode_claims(token, &self.key, &self.validation)?;
        self.config.principal(claims)
    }
}

/// JWT verifier that fetches and caches JWKS public keys from the identity service.
pub struct JwksTokenVerifier {
    client: reqwest::Client,
    jwks_url: String,
    config: VerifierConfig,
    validation: Validation,
    keys: RwLock<HashMap<String, Jwk>>,
    refresh_lock: tokio::sync::Mutex<()>,
    last_attempt: Mutex<Option<Instant>>,
    refresh_cooldown: Duration,
}

impl JwksTokenVerifier {
    /// Creates a lazy verifier; keys are fetched on first verification or
    /// unknown `kid`, and cached for subsequent offline checks.
    pub fn new(jwks_url: impl Into<String>, config: VerifierConfig) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|error| format!("build JWKS HTTP client: {error}"))?;
        let validation = config.validation();
        Ok(Self {
            client,
            jwks_url: jwks_url.into(),
            config,
            validation,
            keys: RwLock::new(HashMap::new()),
            refresh_lock: tokio::sync::Mutex::new(()),
            last_attempt: Mutex::new(None),
            refresh_cooldown: Duration::from_secs(30),
        })
    }

    /// Fetches JWKS once (optional startup warm-up).
    pub async fn prefetch(&self) -> Result<(), AuthError> {
        self.refresh().await
    }

    async fn refresh(&self) -> Result<(), AuthError> {
        let _guard = self.refresh_lock.lock().await;
        {
            let last = self.last_attempt.lock().expect("last attempt lock");
            if last.is_some_and(|attempt| attempt.elapsed() < self.refresh_cooldown) {
                return Ok(());
            }
        }
        *self.last_attempt.lock().expect("last attempt lock") = Some(Instant::now());
        let response = self
            .client
            .get(&self.jwks_url)
            .send()
            .await
            .map_err(|_| AuthError::Unavailable)?;
        if !response.status().is_success() {
            return Err(AuthError::Unavailable);
        }
        let set = response
            .json::<JwkSet>()
            .await
            .map_err(|_| AuthError::Unavailable)?;
        let mut keys = HashMap::new();
        for jwk in set.keys {
            if let Some(kid) = jwk.common.key_id.clone()
                && jwk.common.key_algorithm == Some(KeyAlgorithm::EdDSA)
            {
                keys.insert(kid, jwk);
            }
        }
        *self.keys.write().expect("keys lock") = keys;
        Ok(())
    }

    fn cached_key(&self, kid: &str) -> Option<Jwk> {
        self.keys.read().expect("keys lock").get(kid).cloned()
    }

    async fn key_for(&self, kid: &str) -> Result<DecodingKey, AuthError> {
        if let Some(jwk) = self.cached_key(kid) {
            return DecodingKey::from_jwk(&jwk).map_err(|_| AuthError::InvalidToken);
        }
        let had_keys = !self.keys.read().expect("keys lock").is_empty();
        let refresh_result = self.refresh().await;
        if let Some(jwk) = self.cached_key(kid) {
            return DecodingKey::from_jwk(&jwk).map_err(|_| AuthError::InvalidToken);
        }
        if !had_keys && self.keys.read().expect("keys lock").is_empty() {
            return Err(match refresh_result {
                Err(error) => error,
                Ok(()) => AuthError::Unavailable,
            });
        }
        Err(AuthError::InvalidToken)
    }
}

#[async_trait]
impl TokenVerifier for JwksTokenVerifier {
    async fn verify(&self, token: &str) -> Result<Principal, AuthError> {
        let header = decode_header(token).map_err(|_| AuthError::InvalidToken)?;
        if header.alg != Algorithm::EdDSA {
            return Err(AuthError::InvalidToken);
        }
        let kid = header.kid.ok_or(AuthError::InvalidToken)?;
        let key = self.key_for(&kid).await?;
        let claims = decode_claims(token, &key, &self.validation)?;
        self.config.principal(claims)
    }
}

/// Signs claims into a compact JWT with an explicit `kid` header.
pub fn encode_claims(
    claims: &Claims,
    key: &jsonwebtoken::EncodingKey,
    kid: &str,
) -> Result<String, String> {
    let mut header = Header::new(Algorithm::EdDSA);
    header.kid = Some(kid.to_string());
    jsonwebtoken::encode(&header, claims, key).map_err(|error| format!("encode JWT: {error}"))
}

/// Builds an Ed25519 JWK for a raw 32-byte public key.
pub fn jwk_for_public_key(public_key: &[u8], kid: &str) -> Result<Jwk, String> {
    if public_key.len() != 32 {
        return Err("Ed25519 public key must be 32 bytes".to_string());
    }
    use base64::Engine as _;
    let x = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(public_key);
    Ok(Jwk {
        common: jsonwebtoken::jwk::CommonParameters {
            public_key_use: Some(jsonwebtoken::jwk::PublicKeyUse::Signature),
            key_algorithm: Some(KeyAlgorithm::EdDSA),
            key_id: Some(kid.to_string()),
            ..Default::default()
        },
        algorithm: jsonwebtoken::jwk::AlgorithmParameters::OctetKeyPair(
            jsonwebtoken::jwk::OctetKeyPairParameters {
                key_type: jsonwebtoken::jwk::OctetKeyPairType::OctetKeyPair,
                curve: jsonwebtoken::jwk::EllipticCurve::Ed25519,
                x,
            },
        ),
    })
}

/// Builds a verifier config with a default 30-second leeway.
pub fn config(
    issuer: impl Into<String>,
    audience: impl Into<String>,
    leeway_secs: u64,
) -> VerifierConfig {
    VerifierConfig {
        issuer: issuer.into(),
        audience: audience.into(),
        leeway_secs,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::SigningKey;
    use ed25519_dalek::pkcs8::EncodePrivateKey as _;
    use jsonwebtoken::EncodingKey;

    fn key_pair() -> (EncodingKey, DecodingKey) {
        let mut seed = [0u8; 32];
        getrandom::fill(&mut seed).expect("random seed");
        let signing = SigningKey::from_bytes(&seed);
        let der = signing.to_pkcs8_der().expect("pkcs8");
        let pubkey = signing.verifying_key().to_bytes();
        use base64::Engine as _;
        let x = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(pubkey);
        (
            EncodingKey::from_ed_der(der.as_bytes()),
            DecodingKey::from_ed_components(&x).expect("decoding key"),
        )
    }

    fn claims(now: u64, exp: u64, scope: &str) -> Claims {
        Claims {
            iss: "http://identity".to_string(),
            sub: "acct_1".to_string(),
            aud: "exchange".to_string(),
            scope: scope.to_string(),
            exp,
            iat: now,
            jti: "jti-1".to_string(),
            client_id: None,
        }
    }

    fn now() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time")
            .as_secs()
    }

    #[tokio::test]
    async fn verifies_valid_token_and_scopes() {
        let (encoding, decoding) = key_pair();
        let token = encode_claims(&claims(now(), now() + 600, "read trade"), &encoding, "k1")
            .expect("token");
        let verifier = StaticTokenVerifier::new(decoding, config("http://identity", "exchange", 0));
        let principal = verifier.verify(&token).await.expect("verified");
        assert_eq!(principal.participant, ParticipantId::new("acct_1"));
        assert!(principal.scopes.contains(Scope::Read));
        assert!(principal.scopes.contains(Scope::Trade));
        assert_eq!(principal.client_id, None);
    }

    #[tokio::test]
    async fn rejects_expired_wrong_audience_and_bad_signature() {
        let (encoding, decoding) = key_pair();
        let verifier = StaticTokenVerifier::new(decoding, config("http://identity", "exchange", 0));
        let expired =
            encode_claims(&claims(now() - 100, now() - 1, "read"), &encoding, "k1").expect("token");
        assert_eq!(
            verifier.verify(&expired).await.unwrap_err(),
            AuthError::InvalidToken
        );

        let (other_encoding, _) = key_pair();
        let forged = encode_claims(&claims(now(), now() + 600, "read"), &other_encoding, "k1")
            .expect("token");
        assert_eq!(
            verifier.verify(&forged).await.unwrap_err(),
            AuthError::InvalidToken
        );

        let wrong_aud = Claims {
            aud: "other".to_string(),
            ..claims(now(), now() + 600, "read")
        };
        let token = encode_claims(&wrong_aud, &encoding, "k1").expect("token");
        assert_eq!(
            verifier.verify(&token).await.unwrap_err(),
            AuthError::InvalidToken
        );
    }

    #[tokio::test]
    async fn verifies_client_token_with_client_id_and_scoped_claims() {
        let (encoding, decoding) = key_pair();
        let claims = Claims {
            sub: "acct_owner".to_string(),
            scope: "read".to_string(),
            client_id: Some("cli_bot".to_string()),
            ..claims(now(), now() + 600, "read")
        };
        let token = encode_claims(&claims, &encoding, "k1").expect("token");
        let verifier = StaticTokenVerifier::new(decoding, config("http://identity", "exchange", 0));
        let principal = verifier.verify(&token).await.expect("verified");
        assert_eq!(principal.participant, ParticipantId::new("acct_owner"));
        assert!(principal.scopes.contains(Scope::Read));
        assert!(!principal.scopes.contains(Scope::Trade));
        assert_eq!(principal.client_id.as_deref(), Some("cli_bot"));
    }

    #[test]
    fn parses_scopes_and_rejects_unknown() {
        assert_eq!(
            Scopes::parse_claim("read trade").expect("scopes"),
            Scopes::all()
        );
        assert_eq!(Scopes::parse_claim("read").expect("scopes"), Scopes::read());
        assert_eq!(
            Scopes::parse_claim("admin").unwrap_err(),
            AuthError::InvalidToken
        );
        assert_eq!(Scopes::all().as_claim(), "read trade");
    }

    #[tokio::test]
    async fn jwk_roundtrip_and_jwks_verifier() {
        let (encoding, decoding) = key_pair();
        let _ = (&encoding, &decoding);
        let (encoding, _decoding) = {
            let mut seed = [0u8; 32];
            getrandom::fill(&mut seed).expect("random seed");
            let signing = SigningKey::from_bytes(&seed);
            (
                EncodingKey::from_ed_der(signing.to_pkcs8_der().expect("der").as_bytes()),
                signing.verifying_key().to_bytes(),
            )
        };
        let jwk = jwk_for_public_key(&_decoding, "k1").expect("jwk");
        let jwks = JwkSet { keys: vec![jwk] };
        let app = axum::Router::new().route(
            "/.well-known/jwks.json",
            axum::routing::get(move || {
                let jwks = jwks.clone();
                async move { axum::Json(jwks) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve");
        });

        let verifier = JwksTokenVerifier::new(
            format!("http://{addr}/.well-known/jwks.json"),
            config("http://identity", "exchange", 0),
        )
        .expect("verifier");
        let token =
            encode_claims(&claims(now(), now() + 600, "read"), &encoding, "k1").expect("token");
        let principal = verifier.verify(&token).await.expect("verified");
        assert_eq!(principal.participant, ParticipantId::new("acct_1"));
        server.abort();
    }
}
