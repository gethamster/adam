use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

fn input(
    server: &MockServer,
    repository: Option<&str>,
    permission: &str,
) -> ScopedGitHubInstallationTokenInput {
    ScopedGitHubInstallationTokenInput {
        api: Some(GitHubAuthApiOptions {
            api_base_url: Some(server.uri()),
            ..Default::default()
        }),
        app_id: Some("42".into()),
        private_key: Some(include_str!("../tests/fixtures/test_rsa_private_key.pem").into()),
        owner: "Acme".into(),
        scope: GitHubInstallationScope {
            repository: repository.map(str::to_string),
            permissions: BTreeMap::from([("contents".into(), permission.into())]),
        },
    }
}

async fn owner(server: &MockServer, login: &str) {
    Mock::given(method("GET"))
        .and(path("/orgs/acme/installation"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"id":99,"account":{"login":login}})),
        )
        .mount(server)
        .await;
}

#[tokio::test]
async fn scoped_mint_and_cache_partition_repository_permission_and_owner_scope() {
    let _guard = installation_token_test_lock().await;
    clear_github_installation_token_cache();
    let server = MockServer::start().await;
    owner(&server, "acme").await;
    let count = Arc::new(AtomicUsize::new(0));
    let observed = count.clone();
    Mock::given(method("POST"))
        .and(path("/app/installations/99/access_tokens"))
        .respond_with(move |request: &wiremock::Request| {
            let n = observed.fetch_add(1, Ordering::SeqCst);
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            let expected = [
                json!({"repositories":["one"],"permissions":{"contents":"read"}}),
                json!({"repositories":["two"],"permissions":{"contents":"read"}}),
                json!({"repositories":["one"],"permissions":{"contents":"write"}}),
                json!({"permissions":{"contents":"read"}}),
            ];
            assert_eq!(body, expected[n]);
            ResponseTemplate::new(200).set_body_json(
                json!({"token":format!("scoped-{n}"),"expires_at":"2099-01-01T00:00:00Z"}),
            )
        })
        .expect(4)
        .mount(&server)
        .await;
    let a = resolve_scoped_github_installation_token(input(&server, Some("ONE"), "read"))
        .await
        .unwrap();
    let reused = resolve_scoped_github_installation_token(input(&server, Some("one"), "read"))
        .await
        .unwrap();
    assert_eq!(a.token, reused.token);
    assert_eq!(a.owner, "acme");
    assert_eq!(a.repository.as_deref(), Some("acme/one"));
    for (repo, level) in [
        (Some("two"), "read"),
        (Some("one"), "write"),
        (None, "read"),
    ] {
        let next = resolve_scoped_github_installation_token(input(&server, repo, level))
            .await
            .unwrap();
        assert_ne!(next.token, a.token);
    }
    assert_eq!(count.load(Ordering::SeqCst), 4);
    assert!(!format!("{a:?}").contains("scoped-0"));
}

#[tokio::test]
async fn owner_mismatch_and_bad_scope_refuse_before_token_mint() {
    let server = MockServer::start().await;
    owner(&server, "different-owner").await;
    assert!(
        resolve_scoped_github_installation_token(input(&server, Some("one"), "read"))
            .await
            .unwrap_err()
            .to_string()
            .contains("owner does not match")
    );
    for value in ["../other", "owner/repo", "."] {
        assert!(
            resolve_scoped_github_installation_token(input(&server, Some(value), "read"))
                .await
                .is_err()
        );
    }
    assert!(
        resolve_scoped_github_installation_token(input(&server, Some("one"), "root"))
            .await
            .is_err()
    );
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.method == "GET")
    );
}

#[tokio::test]
async fn refuses_redirect_before_jwt_reaches_another_destination() {
    let first = MockServer::start().await;
    let other = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(302).insert_header("Location", other.uri()))
        .mount(&first)
        .await;
    let error = resolve_scoped_github_installation_token(input(&first, Some("one"), "read"))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("HTTP 302"));
    assert!(!error.to_string().contains("Bearer"));
    assert!(other.received_requests().await.unwrap().is_empty());
}
