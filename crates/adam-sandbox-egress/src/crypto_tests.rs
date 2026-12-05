//! Exercise both proxy TLS legs with an independently selected client and upstream group.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::sandbox::SandboxNetworkPolicy;
use rustls::crypto::SupportedKxGroup;
use rustls::crypto::aws_lc_rs::{default_provider, kx_group};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::cert_resolver::DynamicCertResolver;
use crate::{CertificateAuthority, EgressProxy};

async fn through_proxy(
    group: &'static dyn SupportedKxGroup,
    version: &'static rustls::SupportedProtocolVersion,
) -> Result<String, reqwest::Error> {
    crate::ensure_crypto_provider();
    let ca = Arc::new(CertificateAuthority::generate().unwrap());
    let provider = Arc::new(rustls::crypto::CryptoProvider {
        kx_groups: vec![group],
        ..default_provider()
    });
    let server = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[version])
        .unwrap()
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(DynamicCertResolver::new(ca.clone())));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let listener_v6 = TcpListener::bind(("::1", address.port())).await.ok();
    let upstream = tokio::spawn(async move {
        let (stream, _) = tokio::select! {
            accepted = listener.accept() => accepted.unwrap(),
            accepted = async {
                match listener_v6 {
                    Some(listener) => listener.accept().await,
                    None => std::future::pending().await,
                }
            } => accepted.unwrap(),
        };
        let mut tls = tokio_rustls::TlsAcceptor::from(Arc::new(server))
            .accept(stream)
            .await
            .unwrap();
        let chosen = format!(
            "{:?}",
            tls.get_ref()
                .1
                .negotiated_key_exchange_group()
                .unwrap()
                .name()
        );
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(tls.read_u8().await.unwrap());
        }
        tls.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{chosen}",
                chosen.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        tls.shutdown().await.unwrap();
    });
    let proxy = EgressProxy::spawn(
        "127.0.0.1:0".parse().unwrap(),
        SandboxNetworkPolicy::Allow {
            allow: BTreeMap::from([("localhost".into(), vec![])]),
        },
        ca.clone(),
        None,
        Some(ca.ca_cert_pem()),
    )
    .await
    .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut ca.ca_cert_pem().as_bytes()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let client = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[version])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let result = reqwest::Client::builder()
        .use_preconfigured_tls(client)
        .proxy(reqwest::Proxy::all(format!("http://{}", proxy.local_addr())).unwrap())
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap()
        .get(format!("https://localhost:{}/", address.port()))
        .send()
        .await;
    let result = match result {
        Ok(response) => response.text().await,
        Err(error) => Err(error),
    };
    upstream.abort();
    result
}

#[tokio::test]
async fn both_tls_legs_support_hybrid_and_p384_fallback() {
    for (group, version) in [
        (kx_group::X25519MLKEM768, &rustls::version::TLS13),
        (kx_group::SECP384R1, &rustls::version::TLS13),
        (kx_group::SECP384R1, &rustls::version::TLS12),
    ] {
        let response = through_proxy(group, version).await.unwrap();
        assert_eq!(response, format!("{:?}", group.name()));
    }
}

#[tokio::test]
async fn tls_rejects_peers_offering_only_weaker_classical_groups() {
    for group in [kx_group::X25519, kx_group::SECP256R1] {
        assert!(through_proxy(group, &rustls::version::TLS13).await.is_err());
    }
}
