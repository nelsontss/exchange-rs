//! Ed25519 signing key loading/persistence, JWKS, and access-token issuance.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ed25519_dalek::{SigningKey, pkcs8::EncodePrivateKey};
use exchange_auth::{Claims, Scopes, encode_claims};
use exchange_domain::ParticipantId;
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{DecodingKey, EncodingKey};

use crate::config::IdentityConfig;
use crate::security;

/// Loaded signing identity and public JWKS.
pub struct SigningKeys {
    /// Key id used in JWT headers and JWKS entries.
    pub kid: String,
    /// Private signing key.
    pub encoding_key: EncodingKey,
    /// Public verifying key.
    pub decoding_key: DecodingKey,
    /// Public JWKS served at `/.well-known/jwks.json`.
    pub jwks: JwkSet,
}

impl SigningKeys {
    /// Loads the signing seed from config or the data-dir key file.
    pub fn load(config: &IdentityConfig) -> Result<Self, String> {
        let seed = if let Some(raw) = &config.signing_key {
            decode_seed(raw.trim())?
        } else {
            load_or_create_seed(&config.data_dir.join("signing.key"))?
        };
        let signing = SigningKey::from_bytes(&seed);
        let public_key = signing.verifying_key().to_bytes();
        let kid = config
            .key_id
            .clone()
            .filter(|kid| !kid.trim().is_empty())
            .unwrap_or_else(|| security::key_id_for(&public_key));
        let der = signing
            .to_pkcs8_der()
            .map_err(|error| format!("encode signing key as PKCS#8: {error}"))?;
        let encoding_key = EncodingKey::from_ed_der(der.as_bytes());
        let x = URL_SAFE_NO_PAD.encode(public_key);
        let decoding_key = DecodingKey::from_ed_components(&x)
            .map_err(|error| format!("derive Ed25519 verifying key: {error}"))?;
        let jwk = exchange_auth::jwk_for_public_key(&public_key, &kid)?;
        Ok(Self {
            kid,
            encoding_key,
            decoding_key,
            jwks: JwkSet { keys: vec![jwk] },
        })
    }

    /// Issues a short-lived JWT access token for a participant.
    pub fn issue_access(
        &self,
        config: &IdentityConfig,
        participant: &ParticipantId,
        scopes: Scopes,
        now_secs: u64,
    ) -> Result<(String, u64), String> {
        self.issue_access_inner(config, participant, scopes, now_secs, None)
    }

    /// Issues a short-lived JWT access token for an OAuth client acting for its owner.
    pub fn issue_client_access(
        &self,
        config: &IdentityConfig,
        participant: &ParticipantId,
        scopes: Scopes,
        now_secs: u64,
        client_id: &str,
    ) -> Result<(String, u64), String> {
        self.issue_access_inner(config, participant, scopes, now_secs, Some(client_id))
    }

    fn issue_access_inner(
        &self,
        config: &IdentityConfig,
        participant: &ParticipantId,
        scopes: Scopes,
        now_secs: u64,
        client_id: Option<&str>,
    ) -> Result<(String, u64), String> {
        let ttl = config.access_ttl.as_secs();
        let claims = Claims {
            iss: config.issuer.clone(),
            sub: participant.as_str().to_string(),
            aud: config.audience.clone(),
            scope: scopes.as_claim(),
            exp: now_secs + ttl,
            iat: now_secs,
            jti: security::random_id("jti")?,
            client_id: client_id.map(str::to_string),
        };
        let token = encode_claims(&claims, &self.encoding_key, &self.kid)?;
        Ok((token, ttl))
    }
}

fn decode_seed(raw: &str) -> Result<[u8; 32], String> {
    let bytes = URL_SAFE_NO_PAD
        .decode(raw)
        .map_err(|error| format!("decode IDENTITY_SIGNING_KEY: {error}"))?;
    bytes
        .try_into()
        .map_err(|_| "IDENTITY_SIGNING_KEY must decode to 32 bytes".to_string())
}

fn load_or_create_seed(path: &Path) -> Result<[u8; 32], String> {
    if path.exists() {
        let raw = fs::read_to_string(path)
            .map_err(|error| format!("read signing key {}: {error}", path.display()))?;
        decode_seed(raw.trim())
    } else {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .map_err(|error| format!("create {}: {error}", parent.display()))?;
        }
        let seed = security::random_bytes::<32>()?;
        let encoded = URL_SAFE_NO_PAD.encode(seed);
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(path) {
            Ok(mut file) => {
                file.write_all(encoded.as_bytes())
                    .map_err(|error| format!("write signing key {}: {error}", path.display()))?;
                Ok(seed)
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                let raw = fs::read_to_string(path)
                    .map_err(|error| format!("read signing key {}: {error}", path.display()))?;
                decode_seed(raw.trim())
            }
            Err(error) => Err(format!("create signing key {}: {error}", path.display())),
        }
    }
}

/// Current Unix timestamp in seconds.
pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::Duration;

    fn config(data_dir: PathBuf, issuer: &str) -> IdentityConfig {
        IdentityConfig {
            bind_addr: "127.0.0.1:0".to_string(),
            database_url: "postgres://localhost/identity".to_string(),
            issuer: issuer.to_string(),
            audience: "exchange".to_string(),
            access_ttl: Duration::from_secs(900),
            refresh_ttl: Duration::from_secs(3600),
            leeway: Duration::from_secs(30),
            data_dir,
            signing_key: None,
            key_id: None,
            seed_clients: Vec::new(),
        }
    }

    #[test]
    fn persists_key_and_serves_matching_jwks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = config(dir.path().to_path_buf(), "http://identity");
        let keys = SigningKeys::load(&config).expect("keys");
        let loaded = SigningKeys::load(&config).expect("reload");
        assert_eq!(keys.kid, loaded.kid);
        assert_eq!(keys.jwks, loaded.jwks);
        assert_eq!(keys.jwks.keys.len(), 1);
        let key = &keys.jwks.keys[0];
        assert_eq!(key.common.key_id.as_deref(), Some(keys.kid.as_str()));
        assert_eq!(
            key.common.key_algorithm,
            Some(jsonwebtoken::jwk::KeyAlgorithm::EdDSA)
        );
    }

    #[test]
    fn issues_claims_with_expected_participant_and_scopes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = config(dir.path().to_path_buf(), "http://identity");
        let keys = SigningKeys::load(&config).expect("keys");
        let now = now_secs();
        let (token, ttl) = keys
            .issue_access(&config, &ParticipantId::new("acct_1"), Scopes::all(), now)
            .expect("token");
        assert_eq!(ttl, 900);
        let decoded = jsonwebtoken::dangerous::insecure_decode::<Claims>(&token)
            .expect("claims")
            .claims;
        assert_eq!(decoded.iss, "http://identity");
        assert_eq!(decoded.sub, "acct_1");
        assert_eq!(decoded.aud, "exchange");
        assert_eq!(decoded.scope, "read trade");
        assert_eq!(decoded.exp, now + 900);
        assert_eq!(decoded.client_id, None);
    }

    #[test]
    fn issues_client_claims_with_client_id_and_owner_subject() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = config(dir.path().to_path_buf(), "http://identity");
        let keys = SigningKeys::load(&config).expect("keys");
        let now = now_secs();
        let (token, ttl) = keys
            .issue_client_access(
                &config,
                &ParticipantId::new("acct_owner"),
                Scopes::read(),
                now,
                "cli_bot",
            )
            .expect("token");
        assert_eq!(ttl, 900);
        let decoded = jsonwebtoken::dangerous::insecure_decode::<Claims>(&token)
            .expect("claims")
            .claims;
        assert_eq!(decoded.sub, "acct_owner");
        assert_eq!(decoded.scope, "read");
        assert_eq!(decoded.client_id.as_deref(), Some("cli_bot"));
    }
}
