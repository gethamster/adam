//! The repeated-slash discovery fix must retain the issuer through the real code exchange.
use super::*;
use base64::Engine;

#[tokio::test]
async fn public_and_confidential_code_exchanges_keep_the_repeated_slash_issuer_binding() {
    for confidential in [false, true] {
        let h = harness().await;
        let issuer = format!("{}//", h.server.uri());
        Mock::given(method("GET"))
            .and(path("/.well-known/oauth-protected-resource/mcp"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "resource": format!("{}/mcp", h.server.uri()),
                "authorization_servers": [&issuer],
            })))
            .with_priority(1)
            .mount(&h.server)
            .await;
        Mock::given(method("GET"))
            .and(path("//.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "issuer": issuer,
                "authorization_endpoint": format!("{}/authorize", h.server.uri()),
                "token_endpoint": format!("{}/token", h.server.uri()),
                "code_challenge_methods_supported": ["S256"],
            })))
            .expect(1)
            .mount(&h.server)
            .await;
        mount_token(
            &h.server,
            json!({"access_token":"synthetic-access","token_type":"Bearer"}),
        )
        .await;
        let broker = OAuthBroker::new(
            BrokerConfig::new("linear", "https://agent.example")
                .with_resource(format!("{}/mcp", h.server.uri()))
                .with_client(
                    "synthetic-client",
                    confidential.then(|| "synthetic-secret".into()),
                )
                .with_client_issuer(&issuer),
            h.vault.clone(),
            h.pending.clone(),
        )
        .with_clock(h.clock.clone());
        let (authorization, resume) = broker.start(&principal(), HOOK_URL).await.unwrap();
        let authorization = url::Url::parse(authorization.url.as_deref().unwrap()).unwrap();
        assert_eq!(
            authorization.origin(),
            url::Url::parse(&h.server.uri()).unwrap().origin()
        );
        let pending = h.pending.get(&resume.state).await.unwrap().unwrap();
        assert_eq!(pending.issuer.as_deref(), Some(issuer.as_str()));
        let token = broker
            .complete(
                &principal(),
                Some(&serde_json::to_value(&resume).unwrap()),
                &callback(&[("code", "synthetic-code"), ("iss", &issuer)]),
            )
            .await
            .unwrap();
        let binding = token.authorization_server.unwrap();
        assert_eq!(binding.issuer, issuer);
        assert_eq!(binding.token_endpoint, format!("{}/token", h.server.uri()));
        let requests = h.server.received_requests().await.unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method == "POST")
                .count(),
            1
        );
        let token_request = requests
            .iter()
            .find(|request| request.method == "POST")
            .unwrap();
        assert_eq!(token_request.url.path(), "/token");
        let body = url::form_urlencoded::parse(&token_request.body)
            .into_owned()
            .collect::<BTreeMap<_, _>>();
        assert_eq!(body.get("code").map(String::as_str), Some("synthetic-code"));
        assert_eq!(body.get("code_verifier"), pending.code_verifier.as_ref());
        // The existing native broker uses HTTP Basic for confidential clients.
        if confidential {
            let expected = format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD
                    .encode("synthetic-client:synthetic-secret")
            );
            assert_eq!(
                token_request
                    .headers
                    .get("authorization")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                expected
            );
            assert!(!body.contains_key("client_id"));
        } else {
            assert_eq!(
                body.get("client_id").map(String::as_str),
                Some("synthetic-client")
            );
            assert!(token_request.headers.get("authorization").is_none());
        }
        assert!(!body.contains_key("client_secret"));
        assert!(
            requests
                .iter()
                .filter(|request| request.method == "GET")
                .all(|request| request.headers.get("authorization").is_none())
        );
    }
}
