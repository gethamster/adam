use std::collections::BTreeMap;

use adam_definitions::sandbox::DomainRule;

use super::*;

struct UnclaimedDocker {
    docker: Arc<Docker>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for UnclaimedDocker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn unclaimed_docker() -> UnclaimedDocker {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut request = vec![0; 4096];
            let size = socket.read(&mut request).await.unwrap();
            assert!(String::from_utf8_lossy(&request[..size]).contains("/containers/"));
            let body = r#"{"Config":{"Labels":{}}}"#;
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        }
    });
    UnclaimedDocker {
        docker: Arc::new(
            Docker::connect_with_http(
                &format!("http://{address}"),
                2,
                bollard::API_DEFAULT_VERSION,
            )
            .unwrap(),
        ),
        task,
    }
}

#[test]
fn only_a_non_empty_allow_list_needs_the_proxy() {
    assert!(!is_domain_policy(&SandboxNetworkPolicy::ALLOW_ALL));
    assert!(!is_domain_policy(&SandboxNetworkPolicy::DENY_ALL));
    assert!(!is_domain_policy(&SandboxNetworkPolicy::Allow {
        allow: BTreeMap::new()
    }));
    assert!(is_domain_policy(&SandboxNetworkPolicy::Allow {
        allow: BTreeMap::from([("github.com".to_string(), vec![DomainRule::default()])]),
    }));
}

#[test]
fn exec_env_points_every_client_at_the_relay_and_the_ca() {
    let env = egress_exec_env();
    for key in ["HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"] {
        assert_eq!(
            env.get(key).map(String::as_str),
            Some("http://adam-egress-proxy:3128")
        );
    }
    assert_eq!(
        env.get("SSL_CERT_FILE").map(String::as_str),
        Some(EGRESS_CA_PATH)
    );
}

#[test]
fn resource_names_derive_from_the_short_container_id() {
    let (network, relay) = resource_names("0123456789abcdef0123");
    assert_eq!(network, "adam-sandbox-egress-0123456789ab");
    assert_eq!(relay, "adam-sandbox-egress-relay-0123456789ab");
}
#[tokio::test]
async fn active_credentials_never_enter_docker_capture_policy_and_base_updates_preserve_them() {
    let fixture = unclaimed_docker().await;
    let egress = DockerEgress::new(fixture.docker.clone(), "unused-in-existing-proxy-test");
    let base = SandboxNetworkPolicy::Allow {
        allow: BTreeMap::from([("github.com".into(), vec![])]),
    };
    let proxy = EgressProxy::spawn(
        "127.0.0.1:0".parse().unwrap(),
        base.clone(),
        Arc::new(CertificateAuthority::generate().unwrap()),
        None,
        None,
    )
    .await
    .unwrap();
    egress.sessions.lock().insert(
        "test-container".into(),
        SessionEgress {
            proxy,
            owner: "test-owner".into(),
        },
    );
    egress
        .remembered
        .lock()
        .insert("test-container".into(), base.clone());
    let SandboxNetworkPolicy::Allow { allow } = serde_json::from_value(serde_json::json!({"allow":{"github.com":[{
        "match":{"headers":[{"key":{"exact":"authorization"},"value":{"exact":"private-placeholder"}}]},
        "transform":[{"headers":{"authorization":"private-real-secret"}}]
    }]}})).unwrap() else { unreachable!() };
    let overlay = |lease_id: &str| SandboxCredentialOverlay {
        owner: "git".into(),
        lease_id: lease_id.into(),
        rules: allow.clone(),
    };
    egress
        .install_credential_overlay("test-container", overlay("old"))
        .await
        .unwrap();
    egress
        .install_credential_overlay("test-container", overlay("new"))
        .await
        .unwrap();
    egress
        .remove_credential_overlay("test-container", "git", "old")
        .await
        .unwrap();
    assert_eq!(
        egress.remembered_policy("test-container"),
        Some(base.clone())
    );
    assert!(
        !serde_json::to_string(&egress.remembered_policy("test-container"))
            .unwrap()
            .contains("private")
    );
    egress
        .apply("test-container", &SandboxNetworkPolicy::DENY_ALL)
        .await
        .unwrap();
    assert!(egress.is_active("test-container"));
    assert!(
        egress.sessions.lock()["test-container"]
            .proxy
            .has_credential_overlays()
    );
    assert_eq!(
        egress.remembered_policy("test-container"),
        Some(SandboxNetworkPolicy::DENY_ALL)
    );
    // Restore a domain base so cleanup needs no Docker daemon in this focused state test.
    egress.apply("test-container", &base).await.unwrap();
    egress
        .remove_credential_overlay("test-container", "git", "new")
        .await
        .unwrap();
    assert!(
        !egress.sessions.lock()["test-container"]
            .proxy
            .has_credential_overlays()
    );
    let session = egress.sessions.lock().remove("test-container").unwrap();
    session.proxy.shutdown().await;
}
#[tokio::test]
async fn foreign_provider_generation_is_never_deleted_by_reopen_or_stale_cleanup() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let seen = requests.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let mut bytes = vec![0; 8192];
            let count = socket.read(&mut bytes).await.unwrap();
            let request = String::from_utf8_lossy(&bytes[..count]);
            seen.lock()
                .push(request.lines().next().unwrap().to_string());
            if request.contains("/volumes/") {
                let body = r#"{"message":"no credential owner claim"}"#;
                socket.write_all(format!("HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
                continue;
            }
            let body = if request.contains("/containers/") {
                serde_json::json!({"Id":"successor-relay-id","Config":{"Labels":{(EGRESS_OWNER_LABEL):"successor"}}})
            } else {
                serde_json::json!({"Id":"successor-network-id","Labels":{(EGRESS_OWNER_LABEL):"successor"}})
            };
            let body = body.to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let docker = Docker::connect_with_http(
        &format!("http://{address}"),
        2,
        bollard::API_DEFAULT_VERSION,
    )
    .unwrap();
    let egress = DockerEgress::new(Arc::new(docker), "unused");
    let proxy = EgressProxy::spawn(
        "127.0.0.1:0".parse().unwrap(),
        SandboxNetworkPolicy::ALLOW_ALL,
        Arc::new(CertificateAuthority::generate().unwrap()),
        None,
        None,
    )
    .await
    .unwrap();
    egress.sessions.lock().insert(
        "shared".into(),
        SessionEgress {
            proxy,
            owner: "old-generation".into(),
        },
    );
    assert!(
        egress
            .suspend("shared")
            .await
            .unwrap_err()
            .to_string()
            .contains("generation")
    );
    assert!(
        egress
            .apply(
                "shared",
                &SandboxNetworkPolicy::Allow {
                    allow: BTreeMap::from([("github.com".into(), vec![])])
                }
            )
            .await
            .unwrap_err()
            .to_string()
            .contains("generation")
    );
    assert!(
        requests
            .lock()
            .iter()
            .all(|request| request.starts_with("GET ")),
        "only read ownership checks may reach the Docker daemon"
    );
    assert!(!requests.lock().is_empty());
    let (network, relay) = egress
        .owned_resources("shared", Some("successor"))
        .await
        .unwrap();
    assert_eq!(network.as_deref(), Some("successor-network-id"));
    assert_eq!(relay.as_deref(), Some("successor-relay-id"));
    task.abort();
}

#[tokio::test]
async fn source_revocation_reaches_existing_child_tls_tunnel_without_capturing_lease() {
    use adam_sandbox_egress::cert_resolver::DynamicCertResolver;
    use http_body_util::{BodyExt, Full};
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::convert::Infallible;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    adam_sandbox_egress::ensure_crypto_provider();
    let ca = Arc::new(CertificateAuthority::generate().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = listener.local_addr().unwrap();
    let tls_config = Arc::new(
        rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(DynamicCertResolver::new(ca.clone()))),
    );
    let upstream = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let tls_config = tls_config.clone();
            tokio::spawn(async move {
                let stream = tokio_rustls::TlsAcceptor::from(tls_config)
                    .accept(stream)
                    .await
                    .unwrap();
                let service = hyper::service::service_fn(
                    |request: Request<hyper::body::Incoming>| async move {
                        let value = request
                            .headers()
                            .get("authorization")
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .to_string();
                        Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(value))))
                    },
                );
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    let fixture = unclaimed_docker().await;
    let egress = DockerEgress::new(fixture.docker.clone(), "unused");
    let base = SandboxNetworkPolicy::Allow {
        allow: BTreeMap::from([("localhost".into(), vec![])]),
    };
    for id in ["source", "child"] {
        let proxy = EgressProxy::spawn_with_options(
            "127.0.0.1:0".parse().unwrap(),
            base.clone(),
            ca.clone(),
            None,
            Some(ca.ca_cert_pem()),
            EgressProxyOptions {
                credential_ports: vec![upstream_addr.port()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        egress.sessions.lock().insert(
            id.into(),
            SessionEgress {
                proxy,
                owner: "test".into(),
            },
        );
        egress.remembered.lock().insert(id.into(), base.clone());
    }
    egress
        .credential_children
        .lock()
        .insert("source".into(), HashSet::from(["child".into()]));
    let SandboxNetworkPolicy::Allow { allow } = serde_json::from_value(serde_json::json!({"allow":{"localhost":[{
        "match":{"headers":[{"key":{"exact":"authorization"},"value":{"exact":"synthetic-placeholder"}}]},
        "transform":[{"headers":{"authorization":"synthetic-secret"}}]
    }]}})).unwrap() else { unreachable!() };
    for id in ["source", "child"] {
        egress
            .install_credential_overlay(
                id,
                SandboxCredentialOverlay {
                    owner: "test".into(),
                    lease_id: "generation".into(),
                    rules: allow.clone(),
                },
            )
            .await
            .unwrap();
    }
    let address = egress.sessions.lock()["child"].proxy.local_addr();
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream
        .write_all(
            format!(
                "CONNECT localhost:{} HTTP/1.1\r\nHost: localhost\r\n\r\n",
                upstream_addr.port()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    while !response.ends_with(b"\r\n\r\n") {
        response.push(stream.read_u8().await.unwrap());
    }
    assert!(response.starts_with(b"HTTP/1.1 200"));
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut ca.ca_cert_pem().as_bytes()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let client = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let tls = tokio_rustls::TlsConnector::from(Arc::new(client))
        .connect(
            rustls_pki_types::ServerName::try_from("localhost").unwrap(),
            stream,
        )
        .await
        .unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
        .await
        .unwrap();
    let connection = tokio::spawn(async {
        let _ = connection.await;
    });
    let request = || {
        Request::builder()
            .uri("/")
            .header("host", "localhost")
            .header("authorization", "synthetic-placeholder")
            .body(Full::new(Bytes::new()))
            .unwrap()
    };
    let response = sender.send_request(request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "synthetic-secret"
    );
    assert!(
        egress
            .apply("child", &SandboxNetworkPolicy::ALLOW_ALL)
            .await
            .is_err()
    );
    egress
        .apply("source", &SandboxNetworkPolicy::DENY_ALL)
        .await
        .unwrap();
    let response = sender.send_request(request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        egress.remembered_policy("child"),
        Some(SandboxNetworkPolicy::DENY_ALL)
    );
    assert!(
        !serde_json::to_string(&egress.remembered_policy("source"))
            .unwrap()
            .contains("synthetic")
    );
    assert!(
        !serde_json::to_string(&egress.remembered_policy("child"))
            .unwrap()
            .contains("synthetic")
    );
    assert!(
        egress.sessions.lock()["child"]
            .proxy
            .has_credential_overlays()
    );
    connection.abort();
    let sessions = std::mem::take(&mut *egress.sessions.lock());
    for (_, session) in sessions {
        session.proxy.shutdown().await;
    }
    upstream.abort();
}

#[tokio::test]
async fn foreign_volume_source_refuses_policy_before_forwarding_without_live_children() {
    use crate::credential_command::{CREDENTIAL_OWNER_LABEL, WORKSPACE_VOLUME_LABEL};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let seen = requests.clone();
    let task = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut request = vec![0; 4096];
            let count = socket.read(&mut request).await.unwrap();
            seen.lock().push(
                String::from_utf8_lossy(&request[..count])
                    .lines()
                    .next()
                    .unwrap()
                    .to_string(),
            );
            let body = serde_json::json!({"Id":"source","Config":{"Labels":{
                (WORKSPACE_VOLUME_LABEL):"workspace", (CREDENTIAL_OWNER_LABEL):"foreign-owner"
            }}})
            .to_string();
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        }
    });
    let docker = Docker::connect_with_http(
        &format!("http://{address}"),
        2,
        bollard::API_DEFAULT_VERSION,
    )
    .unwrap();
    let egress = DockerEgress::new(Arc::new(docker), "unused");
    assert!(
        egress
            .apply("source", &SandboxNetworkPolicy::DENY_ALL)
            .await
            .is_err()
    );
    assert!(egress.suspend("source").await.is_err());
    assert!(
        egress
            .initialize_credential_control("source")
            .await
            .is_err()
    );
    assert_eq!(requests.lock().len(), 3);
    assert!(
        requests
            .lock()
            .iter()
            .all(|line| line.starts_with("GET ") && line.contains("/containers/source/json"))
    );
    task.abort();
}
