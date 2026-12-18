//! Password hashing and cryptographic token/key material helpers.

use argon2::Argon2;
use argon2::password_hash::{PasswordHasher, PasswordVerifier, phc::PasswordHash};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use sha2::{Digest, Sha256};

/// Minimum password length in bytes.
pub const MIN_PASSWORD_BYTES: usize = 8;
/// Maximum password length in bytes.
pub const MAX_PASSWORD_BYTES: usize = 128;

/// Generates `N` cryptographically random bytes.
pub fn random_bytes<const N: usize>() -> Result<[u8; N], String> {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).map_err(|error| format!("read OS randomness: {error}"))?;
    Ok(bytes)
}

/// Generates a URL-safe base64url random token with `bytes` entropy.
pub fn random_token(bytes: usize) -> Result<String, String> {
    let mut buf = vec![0u8; bytes];
    getrandom::fill(&mut buf).map_err(|error| format!("read OS randomness: {error}"))?;
    Ok(URL_SAFE_NO_PAD.encode(buf))
}

/// Generates an opaque participant ID (`acct_...`).
pub fn random_participant_id() -> Result<String, String> {
    Ok(format!("acct_{}", random_token(12)?))
}

/// Generates a prefixed random identifier.
pub fn random_id(prefix: &str) -> Result<String, String> {
    Ok(format!("{prefix}_{}", random_token(12)?))
}

/// Hashes an opaque high-entropy token (refresh token) with SHA-256.
pub fn hash_token(token: &str) -> String {
    let digest = Sha256::digest(token.as_bytes());
    URL_SAFE_NO_PAD.encode(digest)
}

/// Compares two strings without short-circuiting on differing bytes.
pub fn constant_time_eq(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (left_byte, right_byte) in left.iter().zip(right.iter()) {
        difference |= left_byte ^ right_byte;
    }
    difference == 0
}

/// Derives a stable key id from a public key.
pub fn key_id_for(public_key: &[u8]) -> String {
    let digest = Sha256::digest(public_key);
    format!("identity-{}", URL_SAFE_NO_PAD.encode(&digest[..8]))
}

/// Hashes a password with Argon2id, returning a PHC string.
pub fn hash_password(password: &str) -> Result<String, String> {
    let hash = Argon2::default()
        .hash_password(password.as_bytes())
        .map_err(|error| format!("hash password: {error}"))?;
    Ok(hash.to_string())
}

/// Verifies a password against an Argon2id PHC string.
pub fn verify_password(password: &str, password_hash: &str) -> bool {
    let Ok(parsed) = PasswordHash::new(password_hash) else {
        return false;
    };
    Argon2::default()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok()
}

/// Validates username syntax and returns the trimmed username.
pub fn validate_username(raw: &str) -> Result<String, String> {
    let username = raw.trim();
    let len = username.len();
    if !(3..=32).contains(&len) {
        return Err("username must be 3-32 characters".to_string());
    }
    if !username
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err("username may contain only ASCII letters, digits, `_`, `-`, `.`".to_string());
    }
    Ok(username.to_string())
}

/// Validates password length bounds before hashing/verifying.
pub fn validate_password(password: &str) -> Result<(), String> {
    if !(MIN_PASSWORD_BYTES..=MAX_PASSWORD_BYTES).contains(&password.len()) {
        return Err(format!(
            "password must be {MIN_PASSWORD_BYTES}-{MAX_PASSWORD_BYTES} bytes"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_and_verifies_passwords() {
        let hash = hash_password("correct horse battery staple").expect("hash");
        assert!(hash.starts_with("$argon2id$"));
        assert!(verify_password("correct horse battery staple", &hash));
        assert!(!verify_password("wrong password", &hash));
        assert!(!verify_password("anything", "not-a-phc-string"));
    }

    #[test]
    fn validates_usernames_and_passwords() {
        assert_eq!(validate_username("  Alice_1 ").expect("valid"), "Alice_1");
        assert!(validate_username("ab").is_err());
        assert!(validate_username("bad name").is_err());
        assert!(validate_password("short").is_err());
        assert!(validate_password("12345678").is_ok());
        assert!(validate_password(&"x".repeat(129)).is_err());
    }

    #[test]
    fn tokens_and_ids_are_url_safe_and_distinct() {
        let first = random_token(32).expect("token");
        let second = random_token(32).expect("token");
        assert_ne!(first, second);
        assert!(!first.contains('='));
        assert!(random_participant_id().expect("id").starts_with("acct_"));
        assert_eq!(hash_token(&first), hash_token(&first));
        assert_ne!(hash_token(&first), hash_token(&second));
        assert!(constant_time_eq("same", "same"));
        assert!(!constant_time_eq("same", "different"));
    }
}
