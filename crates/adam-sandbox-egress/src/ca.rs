//! The adam CA: a self-signed root generated once per proxy instance (or loaded from a
//! persisted PEM pair, so a long-lived deployment doesn't mint a new root — and therefore make
//! every sandbox re-trust a new CA — on every restart), plus per-host leaf certificates minted
//! on the fly and cached for reuse ([`CertificateAuthority::certified_key_for`], consumed by
//! [`crate::cert_resolver::DynamicCertResolver`]).

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use adam_definitions::BoxError;
use parking_lot::Mutex;
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, PKCS_ECDSA_P384_SHA384,
};
use rustls::sign::CertifiedKey;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

/// The organization name baked into the generated root's subject, purely cosmetic (shown in a
/// browser's/OS's certificate trust UI if the bundle is ever installed there).
const CA_COMMON_NAME: &str = "adam sandbox egress CA";

/// A generated (or loaded) root certificate authority that mints per-host leaf certificates.
pub struct CertificateAuthority {
    ca_cert_der: CertificateDer<'static>,
    ca_cert_pem: String,
    issuer: Issuer<'static, KeyPair>,
    cache: Mutex<HashMap<String, Arc<CertifiedKey>>>,
}

impl CertificateAuthority {
    /// Generates a fresh root CA key pair and self-signed certificate.
    pub fn generate() -> Result<Self, BoxError> {
        let mut params = CertificateParams::new(Vec::<String>::new())?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, CA_COMMON_NAME);
        dn.push(DnType::OrganizationName, "adam");
        params.distinguished_name = dn;

        let ca_key = KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384)?;
        let ca_cert = params.self_signed(&ca_key)?;
        let ca_cert_der = ca_cert.der().clone();
        let ca_cert_pem = ca_cert.pem();
        let issuer = Issuer::new(params, ca_key);

        Ok(Self {
            ca_cert_der,
            ca_cert_pem,
            issuer,
            cache: Mutex::new(HashMap::new()),
        })
    }

    /// Loads a previously generated root from a PEM certificate and PKCS8 private key pair
    /// (as written by [`CertificateAuthority::write_ca_pair`]).
    pub fn load(cert_pem: &str, key_pem: &str) -> Result<Self, BoxError> {
        let ca_key = KeyPair::from_pem(key_pem)?;
        // `Issuer::from_ca_cert_pem` recovers exactly what's needed to *issue* further
        // certificates (subject, key usages, key identifier method) from the existing
        // certificate; it does not hand back a full `Certificate`/DER we could reuse for the
        // chain, so that is parsed out of `cert_pem` directly instead, alongside the original
        // PEM text (kept verbatim so `ca_cert_pem()` round-trips byte-for-byte after a reload).
        let issuer = Issuer::from_ca_cert_pem(cert_pem, ca_key)?;
        let mut der_reader = cert_pem.as_bytes();
        let ca_cert_der = rustls_pemfile::certs(&mut der_reader)
            .next()
            .ok_or("no certificate found in the provided PEM text")??;

        Ok(Self {
            ca_cert_der,
            ca_cert_pem: cert_pem.to_string(),
            issuer,
            cache: Mutex::new(HashMap::new()),
        })
    }

    /// The root certificate in PEM form — what a backend installs as the sandbox's trusted CA
    /// bundle (`SSL_CERT_FILE`/`NODE_EXTRA_CA_CERTS`; see [`crate::env`]).
    pub fn ca_cert_pem(&self) -> &str {
        &self.ca_cert_pem
    }

    /// Writes the root certificate and private key as a PEM pair, so a restarted process can
    /// [`CertificateAuthority::load`] the same root instead of minting a new one every time.
    pub fn write_ca_pair(&self, cert_path: &Path, key_path: &Path) -> std::io::Result<()> {
        std::fs::write(cert_path, &self.ca_cert_pem)?;
        std::fs::write(key_path, self.issuer.key().serialize_pem())?;
        Ok(())
    }

    /// Returns a cached leaf certificate for `host`, minting and caching a new one on first use.
    pub fn certified_key_for(&self, host: &str) -> Result<Arc<CertifiedKey>, BoxError> {
        if let Some(cached) = self.cache.lock().get(host) {
            return Ok(cached.clone());
        }

        let mut leaf_params = CertificateParams::new(vec![host.to_string()])?;
        leaf_params.is_ca = IsCa::NoCa;
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, host);
        leaf_params.distinguished_name = dn;

        let leaf_key = KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384)?;
        let leaf_cert = leaf_params.signed_by(&leaf_key, &self.issuer)?;

        let provider = crate::crypto_provider();
        let private_key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der()));
        let certified = Arc::new(CertifiedKey::from_der(
            vec![leaf_cert.der().clone(), self.ca_cert_der.clone()],
            private_key,
            &provider,
        )?);

        self.cache
            .lock()
            .insert(host.to_string(), certified.clone());
        Ok(certified)
    }
}

impl std::fmt::Debug for CertificateAuthority {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CertificateAuthority")
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ensure_crypto_provider;

    #[test]
    fn mints_a_leaf_certificate_for_a_host() {
        ensure_crypto_provider();
        let ca = CertificateAuthority::generate().unwrap();
        let key1 = ca.certified_key_for("example.com").unwrap();
        assert!(!key1.cert.is_empty());
        assert_eq!(ca.issuer.key().algorithm(), &PKCS_ECDSA_P384_SHA384);
        assert!(
            key1.key
                .choose_scheme(&[rustls::SignatureScheme::ECDSA_NISTP384_SHA384])
                .is_some()
        );
        assert!(
            key1.key
                .choose_scheme(&[rustls::SignatureScheme::ECDSA_NISTP256_SHA256])
                .is_none()
        );
    }

    #[test]
    fn reuses_a_cached_leaf_for_the_same_host() {
        ensure_crypto_provider();
        let ca = CertificateAuthority::generate().unwrap();
        let key1 = ca.certified_key_for("example.com").unwrap();
        let key2 = ca.certified_key_for("example.com").unwrap();
        assert!(Arc::ptr_eq(&key1, &key2));
    }

    #[test]
    fn mints_distinct_leaves_for_distinct_hosts() {
        ensure_crypto_provider();
        let ca = CertificateAuthority::generate().unwrap();
        let key1 = ca.certified_key_for("a.example.com").unwrap();
        let key2 = ca.certified_key_for("b.example.com").unwrap();
        assert!(!Arc::ptr_eq(&key1, &key2));
    }

    #[test]
    fn load_round_trips_a_generated_ca() {
        ensure_crypto_provider();
        let ca = CertificateAuthority::generate().unwrap();
        let cert_pem = ca.ca_cert_pem().to_string();
        let key_pem = ca.issuer.key().serialize_pem();
        let loaded = CertificateAuthority::load(&cert_pem, &key_pem).unwrap();
        assert_eq!(loaded.ca_cert_pem().trim(), cert_pem.trim());
        // The loaded CA can still mint leaves.
        loaded.certified_key_for("example.com").unwrap();
    }

    #[test]
    fn preserves_a_persisted_root_until_its_trust_rollout() {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let cert = params.self_signed(&key).unwrap();
        let loaded = CertificateAuthority::load(&cert.pem(), &key.serialize_pem()).unwrap();
        assert_eq!(loaded.ca_cert_pem(), cert.pem());
        assert_eq!(
            loaded.issuer.key().algorithm(),
            &rcgen::PKCS_ECDSA_P256_SHA256
        );
        let leaf = loaded.certified_key_for("example.com").unwrap();
        assert!(
            leaf.key
                .choose_scheme(&[rustls::SignatureScheme::ECDSA_NISTP384_SHA384])
                .is_some()
        );
    }

    #[test]
    fn write_ca_pair_writes_both_files() {
        ensure_crypto_provider();
        let ca = CertificateAuthority::generate().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join("ca.pem");
        let key_path = dir.path().join("ca.key.pem");
        ca.write_ca_pair(&cert_path, &key_path).unwrap();
        let loaded = CertificateAuthority::load(
            &std::fs::read_to_string(&cert_path).unwrap(),
            &std::fs::read_to_string(&key_path).unwrap(),
        )
        .unwrap();
        assert_eq!(loaded.ca_cert_pem().trim(), ca.ca_cert_pem().trim());
    }
}
