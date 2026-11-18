use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use adam_channel::http::ChannelRequest;
use adam_channel::testing::{RecordingRuntime, fire_route};
use http::{Method, StatusCode};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde_json::{Value, json};
use wiremock::matchers::{any, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::test_support::ConnectorServer;
use crate::*;

fn signed_claims(algorithm: Algorithm, service_url: Option<Value>) -> (String, Value) {
    let key =
        EncodingKey::from_rsa_pem(include_bytes!("../tests/fixtures/rsa_test_key.pem")).unwrap();
    let mut claims = json!({
        "aud": "APP", "iss": "https://api.botframework.com", "nbf": 0,
        "exp": SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() + 300,
    });
    if let Some(service_url) = service_url {
        claims["serviceurl"] = service_url;
    }
    let mut header = Header::new(algorithm);
    header.kid = Some("kid-1".into());
    let token = encode(&header, &claims, &key).unwrap();
    let jwk = json!({
        "kty": "RSA", "kid": "kid-1", "use": "sig",
        "n": include_str!("../tests/fixtures/rsa_test_key_n.txt").trim(),
        "e": include_str!("../tests/fixtures/rsa_test_key_e.txt").trim(),
    });
    (token, jwk)
}

async fn verification_options(jwk: Value) -> (MockServer, TeamsVerifyOptions) {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/jwks"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"keys": [jwk]})))
        .mount(&server)
        .await;
    let options = TeamsVerifyOptions {
        app_id: Some(TeamsAppId::from("APP")),
        jwks_url: Some(format!("{}/jwks", server.uri())),
        ..Default::default()
    };
    (server, options)
}

#[tokio::test]
async fn binds_signed_service_url_before_route_dispatch() {
    let service_url = "https://smba.example.test/teams/";
    let cases = [
        (Some(json!(service_url)), Some(json!(service_url)), true),
        (None, Some(json!(service_url)), false),
        (Some(Value::Null), Some(json!(service_url)), false),
        (Some(json!(42)), Some(json!(service_url)), false),
        (Some(json!(service_url)), None, false),
        (Some(json!(service_url)), Some(json!(42)), false),
        (
            Some(json!(service_url)),
            Some(json!("https://smba.example.test/teams")),
            false,
        ),
        (
            Some(json!(service_url)),
            Some(json!("https://attacker.invalid/secret-destination")),
            false,
        ),
    ];
    for (claim, activity_url, accepted) in cases {
        let (token, jwk) = signed_claims(Algorithm::RS256, claim);
        let (_server, options) = verification_options(jwk).await;
        // Exercise the same verifier used by the default route with local JWKS, then feed
        // its accepted body through the route's trusted-forwarder seam to real dispatch.
        let expected_token = token.clone();
        let verifier: TeamsWebhookVerifier = Arc::new(move |request, _| {
            let request = request.clone();
            let options = options.clone();
            let token = expected_token.clone();
            Box::pin(async move {
                match verify_teams_request(&request, &options).await {
                    Ok(body) => TeamsWebhookVerifierOutcome::AcceptWithBody(body),
                    Err(error) => {
                        let message = error.to_string();
                        assert!(!message.contains("secret-destination"));
                        assert!(!message.contains(&token));
                        TeamsWebhookVerifierOutcome::Reject
                    }
                }
            })
        });
        let channel = teams_channel(TeamsChannelConfig {
            credentials: Some(TeamsChannelCredentials {
                webhook_verifier: Some(verifier),
                ..Default::default()
            }),
            on_message: Some(Arc::new(|_, _| {
                Box::pin(async {
                    Ok(Some(TeamsInboundResultValue {
                        auth: None,
                        context: None,
                        title: None,
                    }))
                })
            })),
            ..Default::default()
        });
        let mut body = json!({
            "type": "message", "id": "ACTIVITY", "text": "hello",
            "conversation": {"id": "CONV", "conversationType": "personal"},
            "from": {"id": "USER"}, "recipient": {"id": "BOT"},
            "channelData": {"tenant": {"id": "TENANT"}},
        });
        if let Some(activity_url) = activity_url {
            body["serviceUrl"] = activity_url;
        }
        let request = ChannelRequest::new(
            Method::POST,
            url::Url::parse("https://adam.test/eve/v1/teams").unwrap(),
        )
        .with_header("authorization", &format!("Bearer {token}"))
        .with_body(serde_json::to_vec(&body).unwrap());
        let runtime = Arc::new(RecordingRuntime::default());
        let response = fire_route(&channel, "teams", request, runtime.clone())
            .await
            .unwrap();
        assert_eq!(
            response.status,
            if accepted {
                StatusCode::OK
            } else {
                StatusCode::UNAUTHORIZED
            }
        );
        assert_eq!(runtime.sends().len(), usize::from(accepted));
        if accepted {
            assert_eq!(
                runtime.sends()[0].1["payload"]["state"]["serviceUrl"],
                service_url
            );
        }
    }
}

#[tokio::test]
async fn rejects_other_rsa_signature_algorithms() {
    for algorithm in [Algorithm::RS384, Algorithm::RS512] {
        let (token, jwk) = signed_claims(algorithm, Some(json!("https://smba.example.test/")));
        let (server, options) = verification_options(jwk).await;
        let error = verify_teams_jwt(
            &token,
            &TeamsJwtVerifyOptions {
                app_id: options.app_id,
                jwks_url: options.jwks_url,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "teamsChannel: inbound JWT must use RS256."
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

fn api_with_token() -> TeamsApiOptions {
    TeamsApiOptions {
        credentials: Some(TeamsCredentials {
            token_provider: Some(TeamsTokenProvider::new(|| async {
                Ok(TeamsAccessTokenResult::Token("connector-secret".into()))
            })),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn refuses_invalid_destinations_before_resolving_tokens() {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let api = TeamsApiOptions {
        credentials: Some(TeamsCredentials {
            token_provider: Some(TeamsTokenProvider::new(move || {
                observed.fetch_add(1, Ordering::SeqCst);
                async { Ok(TeamsAccessTokenResult::Token("secret-token".into())) }
            })),
            ..Default::default()
        }),
        ..Default::default()
    };
    let sink = MockServer::start().await;
    for url in [
        sink.uri(),
        "invalid-destination".into(),
        "/relative".into(),
        "http://smba.example.test/".into(),
        "https://username:secret-password@smba.example.test/".into(),
        "https://:secret-password@smba.example.test/".into(),
        "https://smba.example.test/?secret-query".into(),
        "https://smba.example.test/#secret-fragment".into(),
        "https://smba.example.test/?".into(),
        "https://smba.example.test/#".into(),
    ] {
        let error = call_teams_connector_api(
            &url,
            "/v3/conversations/C/activities",
            Method::POST,
            None,
            &api,
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Teams Connector service URL must be an absolute HTTPS URL without credentials, query, or fragment."
        );
    }
    let error = call_teams_connector_api(
        "https://smba.example.test",
        "/path?secret-query",
        Method::GET,
        None,
        &api,
    )
    .await
    .unwrap_err();
    assert!(!error.to_string().contains("secret-query"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(sink.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn refuses_same_origin_connector_redirects_without_forwarding_credentials() {
    let server = ConnectorServer::start().await;
    Mock::given(any())
        .and(path("/credential-sink"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;
    for status in [301, 302, 303, 307, 308] {
        let redirect_path = format!("/redirect-{status}");
        Mock::given(path(redirect_path.clone()))
            .and(header("authorization", "Bearer connector-secret"))
            .respond_with(
                ResponseTemplate::new(status).insert_header("location", "/credential-sink"),
            )
            .expect(1)
            .mount(&server)
            .await;
        let error = call_teams_connector_api(
            &server.uri(),
            &redirect_path,
            Method::POST,
            None,
            &api_with_token(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Teams Connector redirects are not allowed."
        );
    }
}

#[tokio::test]
async fn keeps_credential_and_transport_failures_content_free() {
    let api = TeamsApiOptions {
        credentials: Some(TeamsCredentials {
            token_provider: Some(TeamsTokenProvider::new(|| async {
                Err("private-token-provider-secret".into())
            })),
            ..Default::default()
        }),
        ..Default::default()
    };
    let error = call_teams_connector_api(
        "https://destination-secret.invalid",
        "/v3",
        Method::GET,
        None,
        &api,
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.to_string(),
        "Teams Connector access-token resolution failed."
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "https://{}/destination-secret",
        listener.local_addr().unwrap()
    );
    drop(listener);
    let error = call_teams_connector_api(&url, "/v3", Method::GET, None, &api_with_token())
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "Teams Connector request failed.");
}
