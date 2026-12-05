//! `adam-sandbox-egress`: the TLS-terminating egress proxy every sandbox backend shares
//! (decision 10).
//!
//! eve has no single equivalent module for this — network policy is spread across each backend
//! (`sandbox/backends/{docker,just-bash}.ts`, `execution/sandbox/bindings/vercel*.ts`), and only
//! the Vercel/microsandbox backends can actually broker credentials onto outbound requests (via
//! their hosted platforms' own egress proxies); the Docker backend only tells `allow-all` from
//! `deny-all` apart (see `adam-sandbox-docker`'s `network.rs`), and the just-bash backend has no
//! network policy story at all beyond "fixed at creation, no live update" (see
//! `adam-sandbox-shell`'s `set_network_policy`, which rejects the call outright for the same
//! reason). Decision 10 closes that gap for every *local* backend by giving them all one shared
//! proxy component instead of reimplementing credential brokering per backend.
//!
//! Injected headers are restricted to HTTPS on port 443 unless an operator explicitly adds
//! another trusted port in [`EgressProxyOptions`]. Every tunneled request uses the current
//! policy, and shutting down a proxy revokes its accepted connections. Request and response
//! bodies stream with backpressure without a total-byte cap. Resource limits are 30 minutes
//! per body, 32 concurrent requests, and 64 connections per proxy. A body deadline terminates
//! the transfer; callers must treat an incomplete transfer as a failure.
//!
//! Both TLS legs prefer X25519MLKEM768 with P-384 as the classical fallback. Newly generated
//! roots and leaves use P-384 signatures; persisted roots remain unchanged until their trust
//! bundles are replaced through the owning deployment.
//!
//! # Modules
//!
//! - [`ca`]: the generated adam root CA and its per-host leaf certificate minting.
//! - [`cert_resolver`]: wires the CA into `rustls` as a `ResolvesServerCert` keyed by SNI.
//! - [`policy`]: evaluates `adam_definitions::sandbox::NetworkPolicy` (allow/deny, default deny)
//!   against a request's host and produces the headers a matching rule injects.
//! - [`proxy`]: the actual CONNECT + plain-HTTP forward proxy server.
//! - [`env`](mod@env): the `HTTP_PROXY`/`HTTPS_PROXY`/`SSL_CERT_FILE`/`NODE_EXTRA_CA_CERTS` env and CA
//!   bundle a backend installs into a sandbox to route it through the proxy.

// Concrete network/crypto backend crate: talks to real sockets, a real CA-signing keypair, and a
// real clock (certificate `not_before`/`not_after`), per the plan's carve-out for backend crates
// (see crates/adam-sandbox-process/src/lib.rs for the exact pattern this follows).
#![allow(clippy::disallowed_methods)]

pub mod ca;
pub mod cert_resolver;
pub mod env;
pub mod policy;
pub mod proxy;

#[cfg(test)]
mod crypto_tests;

pub use ca::CertificateAuthority;
pub use policy::PolicyDecision;
pub use proxy::{
    CONNECTION_TOKEN_PREAMBLE, EgressLogEntry, EgressProxy, EgressProxyOptions, LogFn,
    PROXY_USERNAME, proxy_authorization_value,
};

/// Keep both proxy TLS legs independent of another library's process-wide provider.
pub(crate) fn crypto_provider() -> std::sync::Arc<rustls::crypto::CryptoProvider> {
    use rustls::crypto::aws_lc_rs::{default_provider, kx_group};
    use std::sync::{Arc, OnceLock};

    static PROVIDER: OnceLock<Arc<rustls::crypto::CryptoProvider>> = OnceLock::new();
    Arc::clone(PROVIDER.get_or_init(|| {
        Arc::new(rustls::crypto::CryptoProvider {
            kx_groups: vec![kx_group::X25519MLKEM768, kx_group::SECP384R1],
            ..default_provider()
        })
    }))
}

/// A fresh 32-byte random token, hex-encoded, from the installed `rustls` provider's secure
/// random source (for [`EgressProxyOptions::connection_token`]).
pub fn random_token() -> Result<String, adam_definitions::BoxError> {
    ensure_crypto_provider();
    let provider = rustls::crypto::CryptoProvider::get_default()
        .ok_or("no rustls crypto provider is installed")?;
    let mut bytes = [0u8; 32];
    provider
        .secure_random
        .fill(&mut bytes)
        .map_err(|_| "the secure random source failed")?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Installs a process-wide default `rustls` `CryptoProvider` (`ring`) if one is not already
/// installed. Idempotent and safe to call from every entry point that needs one (`EgressProxy`
/// construction, and this crate's own tests): a `CryptoProvider` can only be installed once per
/// process, and another dependency (for example a `reqwest` client elsewhere in the same binary)
/// may have already installed a different one — that is fine, `rustls` only needs *a* default
/// provider to exist, not specifically this crate's choice of one.
pub fn ensure_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}
