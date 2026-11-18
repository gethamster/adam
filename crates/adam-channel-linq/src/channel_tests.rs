//! Cases ported 1:1 from eve `public/channels/linq/linqChannel.test.ts`.
//!
//! eve mocks `chatSdkChannel()` and invokes the registered `onDirectMessage` handler by hand.
//! Here the same handlers ([`register_handlers`]) are registered on a Chat SDK bridge over the
//! in-memory [`TestAdapter`], and the bridge's webhook route delivers the message, so
//! `bridge.send` runs against [`RecordingRuntime`].

use adam_channel::http::ChannelRequest;
use adam_channel::testing::{RecordingRuntime, fire_route};
use adam_channel_chat::channel::{ChatSdkChannelBridge, ChatSdkChannelConfig};
use adam_chat_adapter::test_adapter::TestAdapter;
use serde_json::json;

use super::*;

const THREAD_ID: &str = "test:C01:1700000000.000001";

fn bridge(adapter: Arc<TestAdapter>, on_message: LinqOnMessage) -> Arc<ChatSdkChannelBridge> {
    let mut config = ChatSdkChannelConfig::new("eve", Arc::new(MemoryState::new()));
    config
        .adapters
        .insert("test".to_string(), adapter as Arc<dyn ChatAdapter>);
    config.streaming = Some(false);
    config.concurrency = Concurrency::Concurrent;
    let bridge = Arc::new(chat_channel(config));
    register_handlers(&bridge, on_message);
    bridge
}

async fn deliver(bridge: &ChatSdkChannelBridge, text: &str) -> Arc<RecordingRuntime> {
    let runtime = Arc::new(RecordingRuntime::default());
    let request = ChannelRequest::new(
        http::Method::POST,
        url::Url::parse("https://example.com/eve/v1/test").unwrap(),
    )
    .with_header("content-type", "application/json")
    .with_body(serde_json::to_vec(&json!({ "text": text })).unwrap());
    fire_route(&bridge.channel, "linq", request, runtime.clone())
        .await
        .unwrap();
    runtime
}

#[tokio::test]
async fn dispatches_direct_messages_to_eve() {
    let adapter = Arc::new(TestAdapter::new("test").with_dm(true));
    let bridge = bridge(adapter.clone(), default_on_message());

    let runtime = deliver(&bridge, "Hello Linq").await;

    assert_eq!(
        adapter.marked_read(),
        vec![(THREAD_ID.to_string(), "message-1".to_string())]
    );
    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    let (token, send) = &sends[0];
    assert_eq!(token, &format!("linq:{THREAD_ID}"));
    assert!(
        send["payload"]["message"]
            .to_string()
            .contains("Hello Linq"),
        "{send}"
    );
    assert_eq!(
        send["auth"],
        json!({
            "attributes": { "user_name": "alice" },
            "authenticator": "linq-message",
            "issuer": "linq",
            "principalId": "linq:user-1",
            "principalType": "user",
            "subject": "user-1",
        })
    );
    assert_eq!(send["payload"]["state"]["thread"]["id"], THREAD_ID);
}

#[tokio::test]
async fn failed_quote_lookup_still_preserves_the_replied_to_message_identity() {
    let adapter = TestAdapter::new("test");
    let message = Message {
        thread_id: THREAD_ID.into(),
        raw: json!({"reply_to":{"message_id":"earlier"}}),
        ..Default::default()
    };
    let quote = linq_quoted_message(&adapter, &message).await.unwrap();
    assert_eq!(quote.id, "earlier");
    assert_eq!(quote.text, None);
}

#[tokio::test]
async fn missing_quoted_text_still_reaches_the_model_as_a_reply() {
    let bridge = bridge(
        Arc::new(TestAdapter::new("test").with_dm(true)),
        default_on_message(),
    );
    let runtime = Arc::new(RecordingRuntime::default());
    let request = ChannelRequest::new(
        http::Method::POST,
        url::Url::parse("https://example.com/eve/v1/test").unwrap(),
    )
    .with_json_body(&json!({"text":"yes","reply_to":{"message_id":"earlier"}}));
    fire_route(&bridge.channel, "linq", request, runtime.clone())
        .await
        .unwrap();
    let sends = runtime.sends();
    let context = sends[0].1["payload"]["context"].to_string();
    assert!(context.contains("earlier"));
    assert!(context.contains("text is not available"));
    assert!(sends[0].1["payload"]["message"].to_string().contains("yes"));
}

#[tokio::test]
async fn uses_lazy_credentials_and_the_managed_credential_verifier() {
    struct Managed;
    #[async_trait::async_trait]
    impl LinqWebhookVerifier for Managed {
        async fn verify(
            &self,
            _request: &adam_channel::http::ChannelRequest,
        ) -> Result<bool, adam_chat_adapter_linq::BoxError> {
            Ok(true)
        }
    }
    let api_key = LinqCredentialValue::Resolver(Arc::new(|| {
        Box::pin(async { "rotating-token".to_string() })
    }));
    let signing_secret = LinqCredentialValue::Resolver(Arc::new(|| {
        Box::pin(async { "rotating-secret".to_string() })
    }));

    let (provider, verifier) = normalize_credentials(Some(LinqChannelCredentials {
        api_key: Some(api_key),
        signing_secret: Some(signing_secret),
        webhook_verifier: Some(Arc::new(Managed)),
    }));

    // The managed verifier is used as-is (not an HMAC verifier over the signing secret).
    let unsigned = adam_channel::http::ChannelRequest::new(
        http::Method::POST,
        url::Url::parse("https://example.com/eve/v1/linq").unwrap(),
    );
    assert!(verifier.verify(&unsigned).await.unwrap());
    let credentials = provider.expect("api key configured")().await.unwrap();
    assert_eq!(credentials.api_key, "rotating-token");
    assert_eq!(
        credentials.signing_secret.as_deref(),
        Some("rotating-secret")
    );
}

#[tokio::test]
async fn drops_blank_inbound_messages() {
    let adapter = Arc::new(TestAdapter::new("test").with_dm(true));
    let bridge = bridge(adapter.clone(), default_on_message());

    let runtime = deliver(&bridge, "  \n").await;

    assert_eq!(
        adapter.marked_read(),
        vec![(THREAD_ID.to_string(), "message-1".to_string())]
    );
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn default_oidc_webhook_verifier_accepts_only_the_current_runtime() {
    use adam_channel_auth::{
        CurrentVercelProject, ResolvedOidcAuthStrategy, ResolvedTokenClaimMatchers,
        RouteStrategyAuthenticationResult, authenticate_verified_oidc_payload,
        create_runtime_session_auth_context,
    };

    // Exercise the Vercel principal classification before applying the webhook's policy.
    for (current_environment, token_environment, user_claims, expected_type) in [
        ("production", "production", json!({}), Some("runtime")),
        ("production", "preview", json!({}), Some("service")),
        (
            "production",
            "production",
            json!({"external_sub": "user-1", "external_iss": "https://idp.example"}),
            Some("user"),
        ),
        (
            "production",
            "preview",
            json!({"external_sub": "user-1", "external_iss": "https://idp.example"}),
            None,
        ),
        (
            "development",
            "development",
            json!({"user_id": "user-1"}),
            Some("user"),
        ),
        (
            "production",
            "development",
            json!({"user_id": "user-1"}),
            Some("service"),
        ),
    ] {
        let mut claims = json!({
            "iss": "https://oidc.vercel.com/acme",
            "sub": "owner:acme:project:test",
            "project_id": "prj_1",
            "environment": token_environment,
        })
        .as_object()
        .unwrap()
        .clone();
        claims.extend(user_claims.as_object().unwrap().clone());
        let result = authenticate_verified_oidc_payload(
            claims,
            &ResolvedOidcAuthStrategy {
                accept_current_vercel_project: true,
                audiences: vec!["https://vercel.com/acme".into()],
                clock_skew_seconds: 30,
                current_vercel_project: Some(CurrentVercelProject {
                    environment: Some(current_environment.into()),
                    project_id: "prj_1".into(),
                }),
                discovery_url: "https://oidc.vercel.com/acme/.well-known/openid-configuration"
                    .into(),
                issuer: "https://oidc.vercel.com/acme".into(),
                matchers: ResolvedTokenClaimMatchers {
                    claims: None,
                    subjects: Some(Vec::new()),
                },
            },
        );
        let session_auth: Option<SessionAuthContext> = match result {
            RouteStrategyAuthenticationResult::Authenticated(principal) => Some(
                serde_json::from_value(
                    serde_json::to_value(create_runtime_session_auth_context(&principal)).unwrap(),
                )
                .unwrap(),
            ),
            RouteStrategyAuthenticationResult::CallerNotAllowed => None,
            other => panic!("unexpected classification: {other:?}"),
        };
        assert_eq!(
            session_auth
                .as_ref()
                .map(|auth| auth.principal_type.as_str()),
            expected_type,
        );
        let verifier = VercelOidcWebhookVerifier {
            auth: AuthFn::new(move |_| {
                let session_auth = session_auth.clone();
                async move { Ok(session_auth) }
            }),
        };
        let request = ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("https://example.com/eve/v1/linq").unwrap(),
        );
        assert_eq!(
            verifier.verify(&request).await.unwrap(),
            expected_type == Some("runtime"),
            "current={current_environment}, token={token_environment}, type={expected_type:?}",
        );
    }
}
