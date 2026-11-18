use std::collections::BTreeMap;

use adam_definitions::sandbox::DomainRule;

use super::*;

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
    let docker = Arc::new(
        Docker::connect_with_http("http://127.0.0.1:1", 2, bollard::API_DEFAULT_VERSION).unwrap(),
    );
    let egress = DockerEgress::new(docker, "unused-in-existing-proxy-test");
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
