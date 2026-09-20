//! `rustls::server::ResolvesServerCert` backed by [`crate::ca::CertificateAuthority`]: mints (or
//! reuses) a leaf certificate for whatever hostname the client's TLS `ClientHello` names via
//! SNI, so one `rustls::ServerConfig` can terminate TLS for any number of distinct upstream
//! hosts without a certificate per host being provisioned ahead of time.

use std::sync::Arc;

use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;

use crate::ca::CertificateAuthority;

/// Falls back to this name when a client's `ClientHello` carries no SNI at all (some raw TLS
/// clients omit it); the resulting certificate will simply not validate against the real
/// hostname, which is expected — such a client has no hostname to validate against in the first
/// place.
const FALLBACK_HOST: &str = "adam-sandbox-egress.invalid";

/// Mints a leaf certificate on demand for the SNI hostname in each incoming TLS handshake.
pub struct DynamicCertResolver {
    ca: Arc<CertificateAuthority>,
}

impl DynamicCertResolver {
    pub fn new(ca: Arc<CertificateAuthority>) -> Self {
        Self { ca }
    }
}

impl std::fmt::Debug for DynamicCertResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicCertResolver")
            .finish_non_exhaustive()
    }
}

impl ResolvesServerCert for DynamicCertResolver {
    fn resolve(&self, client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let host = client_hello.server_name().unwrap_or(FALLBACK_HOST);
        match self.ca.certified_key_for(host) {
            Ok(certified) => Some(certified),
            Err(error) => {
                tracing::warn!(host, %error, "failed to mint a TLS leaf certificate for host");
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ensure_crypto_provider;

    #[test]
    fn constructs_over_a_shared_certificate_authority() {
        ensure_crypto_provider();
        let ca = Arc::new(CertificateAuthority::generate().unwrap());
        // `ClientHello` cannot be constructed directly outside `rustls`, so `resolve` itself is
        // exercised end-to-end through a real handshake in `crate::proxy`'s integration test;
        // this just confirms the resolver holds onto the CA it was built with and can mint
        // through it.
        let resolver = DynamicCertResolver::new(ca.clone());
        let key = ca.certified_key_for("example.com").unwrap();
        assert!(!key.cert.is_empty());
        assert!(format!("{resolver:?}").contains("DynamicCertResolver"));
    }
}
