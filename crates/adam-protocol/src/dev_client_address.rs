//! Parent-stamped client provenance for requests an `adam dev` host forwards to its worker
//! (`internal/nitro/dev-client-address.ts`), plus the names of the local-dev capability
//! environment the host publishes to that worker (`runtime/local-dev-capability.ts`).
//!
//! The dev host and its worker live in different crates (`adam-cli` and the agent's own
//! binary), so the header names, the environment names and the signature both sides must agree
//! on live here. Signature verification is shared by request authentication and runtime context.

use base64::Engine;
use hmac::{Hmac, Mac};
use sha2::Sha256;

/// The accepted socket's peer address, stamped by the dev host.
pub const DEVELOPMENT_CLIENT_ADDRESS_HEADER: &str = "x-eve-dev-client-address";
/// HMAC of [`DEVELOPMENT_CLIENT_ADDRESS_HEADER`] under the dev transport secret.
pub const DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER: &str = "x-eve-dev-client-address-signature";
/// Sent as `1` by the dev TUI's client: it can answer questions in its terminal.
pub const LOCAL_DEV_INTERACTIVE_CLIENT_HEADER: &str = "x-eve-dev-interactive-client";
/// Per-process dev transport secret shared between the dev host and its worker.
pub const DEVELOPMENT_WORKFLOW_SECRET_ENV: &str = "EVE_DEV_WORKFLOW_TRANSPORT_SECRET";
/// Authored application root, published by the `adam dev` host that owns the watcher.
pub const LOCAL_DEV_APP_ROOT_ENV: &str = "EVE_DEV_APP_ROOT";
/// Origin of the dev host's control plane, which owns the watcher handle.
pub const LOCAL_DEV_CONTROL_URL_ENV: &str = "EVE_DEV_CONTROL_URL";

/// Signs a client address with the dev transport secret (`signClientAddress`): base64url
/// HMAC-SHA256, unpadded.
pub fn sign_client_address(address: &str, secret: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("hmac accepts any key length");
    mac.update(address.as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
}

/// Verifies the dev host's HMAC stamp without trusting client-supplied address metadata.
pub fn is_trusted_development_client_address(
    address: &str,
    signature: &str,
    secret: Option<&str>,
) -> bool {
    let Some(secret) = secret.filter(|secret| !secret.is_empty()) else {
        return false;
    };
    if address.is_empty() {
        return false;
    }
    let Ok(signature) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(signature) else {
        return false;
    };
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("hmac accepts any key length");
    mac.update(address.as_bytes());
    mac.verify_slice(&signature).is_ok()
}

/// The headers `stampDevelopmentClientAddress` sets for `address`, or `None` when either the
/// address or the secret is missing or empty. Callers drop any client-supplied copies of both
/// headers first, whether or not this returns a stamp.
pub fn development_client_address_headers(
    address: Option<&str>,
    secret: Option<&str>,
) -> Option<[(&'static str, String); 2]> {
    let address = address.filter(|address| !address.is_empty())?;
    let secret = secret.filter(|secret| !secret.is_empty())?;
    Some([
        (DEVELOPMENT_CLIENT_ADDRESS_HEADER, address.to_string()),
        (
            DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER,
            sign_client_address(address, secret),
        ),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stamps_a_signed_address_only_with_both_inputs() {
        assert!(development_client_address_headers(None, Some("s")).is_none());
        assert!(development_client_address_headers(Some(""), Some("s")).is_none());
        assert!(development_client_address_headers(Some("127.0.0.1"), None).is_none());
        assert!(development_client_address_headers(Some("127.0.0.1"), Some("")).is_none());
        let [address, signature] =
            development_client_address_headers(Some("127.0.0.1"), Some("s")).unwrap();
        assert_eq!(
            address,
            (DEVELOPMENT_CLIENT_ADDRESS_HEADER, "127.0.0.1".to_string())
        );
        assert_eq!(
            signature,
            (
                DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER,
                sign_client_address("127.0.0.1", "s")
            )
        );
        assert_ne!(
            sign_client_address("127.0.0.1", "s"),
            sign_client_address("127.0.0.1", "t")
        );
    }

    #[test]
    fn verifies_only_the_signed_peer_address() {
        let signature = sign_client_address("192.168.50.8", "secret");
        assert!(is_trusted_development_client_address(
            "192.168.50.8",
            &signature,
            Some("secret")
        ));
        for (address, stamp, secret) in [
            ("127.0.0.1", signature.as_str(), Some("secret")),
            ("192.168.50.8", signature.as_str(), Some("other")),
            ("192.168.50.8", signature.as_str(), None),
            ("192.168.50.8", "forged", Some("secret")),
            ("", signature.as_str(), Some("secret")),
        ] {
            assert!(!is_trusted_development_client_address(
                address, stamp, secret
            ));
        }
    }
}
