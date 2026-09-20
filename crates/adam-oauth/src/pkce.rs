//! PKCE (RFC 7636) code verifiers and challenges.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;
use sha2::{Digest, Sha256};

/// A generated verifier and its `S256` challenge.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PkcePair {
    pub verifier: String,
    pub challenge: String,
    pub method: &'static str,
}

/// 32 bytes of entropy: a 43-character base64url verifier, the RFC's minimum.
const VERIFIER_BYTES: usize = 32;

/// Generates a fresh verifier and its challenge.
pub fn generate_pkce() -> PkcePair {
    let mut bytes = [0u8; VERIFIER_BYTES];
    rand::thread_rng().fill_bytes(&mut bytes);
    pkce_from_bytes(&bytes)
}

/// Builds the pair from caller-supplied entropy (deterministic in tests).
pub fn pkce_from_bytes(bytes: &[u8]) -> PkcePair {
    let verifier = URL_SAFE_NO_PAD.encode(bytes);
    let challenge = code_challenge(&verifier);
    PkcePair {
        verifier,
        challenge,
        method: "S256",
    }
}

/// The `S256` challenge for a verifier: base64url(SHA-256(verifier)), unpadded.
pub fn code_challenge(verifier: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

/// A random URL-safe token used for `state` and device-flow correlation.
pub fn random_token(bytes: usize) -> String {
    let mut buffer = vec![0u8; bytes];
    rand::thread_rng().fill_bytes(&mut buffer);
    URL_SAFE_NO_PAD.encode(buffer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_the_s256_challenge_from_the_rfc_example() {
        // RFC 7636 appendix B.
        assert_eq!(
            code_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }

    #[test]
    fn generates_a_verifier_of_the_minimum_legal_length() {
        let pair = generate_pkce();
        assert_eq!(pair.verifier.len(), 43);
        assert_eq!(pair.method, "S256");
        assert_eq!(pair.challenge, code_challenge(&pair.verifier));
        assert!(
            pair.verifier
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        );
    }

    #[test]
    fn two_generated_verifiers_differ() {
        assert_ne!(generate_pkce().verifier, generate_pkce().verifier);
    }

    #[test]
    fn a_random_token_is_url_safe_and_unpadded() {
        let token = random_token(24);
        assert_eq!(token.len(), 32);
        assert!(!token.contains('='));
    }
}
