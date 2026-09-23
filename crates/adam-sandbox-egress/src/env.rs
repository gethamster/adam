//! Produces the environment variables and CA bundle a sandbox backend installs so processes
//! running inside it route outbound traffic through the egress proxy and trust its minted
//! certificates.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

/// The environment variables a backend should set inside a sandbox so common HTTP clients (curl,
/// Node's `https`/`fetch`, Python's `requests`, Rust's `reqwest`) route through the proxy at
/// `proxy_addr` and trust the CA bundle at `ca_bundle_path`.
///
/// `HTTP_PROXY`/`HTTPS_PROXY` are the de facto standard proxy env vars; `SSL_CERT_FILE` is
/// honored by OpenSSL-linked clients (curl, Python); `NODE_EXTRA_CA_CERTS` is Node.js's
/// equivalent (Node does not read `SSL_CERT_FILE`).
pub fn sandbox_env(proxy_addr: SocketAddr, ca_bundle_path: &Path) -> BTreeMap<String, String> {
    sandbox_env_with_password(proxy_addr, ca_bundle_path, None)
}

/// [`sandbox_env`] for a proxy started with
/// [`EgressProxyOptions::proxy_password`](crate::EgressProxyOptions::proxy_password): the proxy
/// URLs carry `adam:<password>@` so clients send the matching `Proxy-Authorization`. The
/// password must be URL-safe (a [`random_token`](crate::random_token) is hex).
pub fn sandbox_env_with_password(
    proxy_addr: SocketAddr,
    ca_bundle_path: &Path,
    password: Option<&str>,
) -> BTreeMap<String, String> {
    let proxy_url = match password {
        Some(password) => format!(
            "http://{}:{password}@{proxy_addr}",
            crate::proxy::PROXY_USERNAME
        ),
        None => format!("http://{proxy_addr}"),
    };
    let ca_bundle = ca_bundle_path.display().to_string();
    let mut env = BTreeMap::new();
    env.insert("HTTP_PROXY".to_string(), proxy_url.clone());
    env.insert("HTTPS_PROXY".to_string(), proxy_url.clone());
    // Lowercase variants: some tools (notably curl on some platforms, and many non-Node
    // JavaScript HTTP libraries) only honor the lowercase form.
    env.insert("http_proxy".to_string(), proxy_url.clone());
    env.insert("https_proxy".to_string(), proxy_url);
    env.insert("SSL_CERT_FILE".to_string(), ca_bundle.clone());
    // Clients that ignore `SSL_CERT_FILE` in favor of their own variable: curl built against a
    // non-OpenSSL TLS library, Python `requests`, and git over HTTPS.
    env.insert("CURL_CA_BUNDLE".to_string(), ca_bundle.clone());
    env.insert("REQUESTS_CA_BUNDLE".to_string(), ca_bundle.clone());
    env.insert("GIT_SSL_CAINFO".to_string(), ca_bundle.clone());
    env.insert("NODE_EXTRA_CA_CERTS".to_string(), ca_bundle);
    env
}

/// Writes `ca_cert_pem` to `dir/adam-sandbox-ca.pem` and returns the path, for a backend to pass
/// straight into [`sandbox_env`].
pub fn install_ca_bundle(dir: &Path, ca_cert_pem: &str) -> std::io::Result<PathBuf> {
    std::fs::create_dir_all(dir)?;
    let path = dir.join("adam-sandbox-ca.pem");
    std::fs::write(&path, ca_cert_pem)?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sandbox_env_carries_both_proxy_vars_and_cert_paths() {
        let addr: SocketAddr = "127.0.0.1:8443".parse().unwrap();
        let env = sandbox_env(addr, Path::new("/ca/adam.pem"));
        assert_eq!(env.get("HTTP_PROXY").unwrap(), "http://127.0.0.1:8443");
        assert_eq!(env.get("HTTPS_PROXY").unwrap(), "http://127.0.0.1:8443");
        assert_eq!(env.get("SSL_CERT_FILE").unwrap(), "/ca/adam.pem");
        assert_eq!(env.get("NODE_EXTRA_CA_CERTS").unwrap(), "/ca/adam.pem");
    }

    #[test]
    fn a_password_is_carried_in_every_proxy_url() {
        let addr: SocketAddr = "127.0.0.1:8443".parse().unwrap();
        let env = sandbox_env_with_password(addr, Path::new("/ca/adam.pem"), Some("abc123"));
        for key in ["HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"] {
            assert_eq!(env.get(key).unwrap(), "http://adam:abc123@127.0.0.1:8443");
        }
    }

    #[test]
    fn install_ca_bundle_writes_the_pem() {
        let dir = tempfile::tempdir().unwrap();
        let path = install_ca_bundle(dir.path(), "-----BEGIN CERTIFICATE-----\n...\n").unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "-----BEGIN CERTIFICATE-----\n...\n"
        );
    }
}
