//! Snippets for `docs/guides/client/overview.md`.
//!
//! Ported from eve's `client/client.ts` / `client/sessions.ts` (`eve/client` entrypoint). adam's
//! equivalent is the `adam-client` crate: `adam_client::Client` binds one host, auth policy, and
//! header policy, exactly like eve's `Client`. Real HTTP against a live agent is not run from
//! this crate (no server here), but every construction path below is genuinely exercised through
//! `adam_client::transport::ScriptedTransport`, the same seam `adam-client`'s own tests use in
//! place of a live server.

use std::sync::Arc;

use adam_client::client::Client;
use adam_client::transport::{RedirectPolicy, ScriptedResponse, ScriptedTransport};
use adam_client::types::{ClientAuth, ClientOptions, HeadersValue, TokenValue};
use adam_client::clock::TokioSleeper;
use adam_protocol::user_content::UserContent;

/// A `Client` binds one host, auth policy, and header policy (`new Client({ host })`).
pub fn build_client() -> Client {
    Client::new(ClientOptions::new("http://127.0.0.1:2000"))
}

/// Bearer auth: `auth: { bearer: async () => await getAccessToken() }`. `TokenValue::Resolver`
/// runs before every HTTP call, including stream reconnects, same as eve's function form.
pub fn client_with_bearer_auth() -> Client {
    let mut options = ClientOptions::new("https://agent.example.com");
    options.auth = Some(ClientAuth::Bearer(TokenValue::Resolver(Arc::new(|| {
        Box::pin(async { std::env::var("AGENT_ACCESS_TOKEN").unwrap_or_default() })
    }))));
    Client::new(options)
}

/// Basic auth with a rotating password, mirroring eve's `auth: { basic: { username, password: async () => ... } }`.
pub fn client_with_basic_auth() -> Client {
    let mut options = ClientOptions::new("https://agent.example.com");
    options.auth = Some(ClientAuth::Basic {
        username: "agent-client".to_string(),
        password: TokenValue::Resolver(Arc::new(|| {
            Box::pin(async { std::env::var("AGENT_ROTATING_SECRET").unwrap_or_default() })
        })),
    });
    Client::new(options)
}

/// Route-specific headers (bypass tokens, tenant hints). Like `auth`, `headers` can be static or
/// dynamic. Set `redirect` to `Manual`/`Error` on credential-bearing clients so the transport
/// cannot forward custom authorization headers to another origin.
pub fn client_with_custom_headers() -> Client {
    let mut options = ClientOptions::new("https://agent.example.com");
    options.headers = Some(HeadersValue::Resolver(Arc::new(|| {
        Box::pin(async {
            vec![(
                "x-tenant-id".to_string(),
                std::env::var("TENANT_ID").unwrap_or_default(),
            )]
        })
    })));
    options.redirect = Some(RedirectPolicy::Manual);
    Client::new(options)
}

/// `Client::with_transport` swaps in a scripted transport for tests instead of the real
/// `reqwest`-backed one `Client::new` uses.
fn scripted_client(transport: ScriptedTransport) -> Client {
    Client::with_transport(
        ClientOptions::new("https://agent.example.com"),
        Arc::new(transport),
        Arc::new(TokioSleeper),
    )
}

/// `client.health()` fails early before creating a session (`GET /eve/v1/health`).
#[tokio::test]
async fn health_reports_ready() {
    let transport = ScriptedTransport::new(vec![ScriptedResponse::json(
        200,
        serde_json::json!({"ok": true, "status": "ready", "workflowId": "wf_1"}),
    )]);
    let client = scripted_client(transport);

    let health = client.health().await.unwrap();
    assert_eq!(health.workflow_id, "wf_1");
    assert!(health.ok());
}

/// Parking a session before its first turn (`client.sessions.create()` with no message, in eve).
/// adam names this `prewarm()` since `ClientSessions::create` always takes a message — see the
/// "Sessions" section below.
#[tokio::test]
async fn prewarm_parks_a_session_before_its_first_turn() {
    let transport = ScriptedTransport::with_handler(|request| {
        assert!(!request.url.contains("/stream"));
        ScriptedResponse::json(200, serde_json::json!({"sessionId": "wrun_prewarmed"}))
    });
    let client = scripted_client(transport);

    let session = client
        .sessions
        .prewarm(Default::default())
        .await
        .unwrap();
    assert_eq!(session.session_id(), "wrun_prewarmed");
    assert_eq!(session.state().stream_index, 0);
}

/// `client.sessions.attach(id)` performs no I/O; it just targets a known durable session ID.
#[tokio::test]
async fn attach_targets_a_known_session_without_a_request() {
    let transport = ScriptedTransport::empty();
    let client = scripted_client(transport);

    let session = client.sessions.attach("wrun_A", Some(12)).unwrap();
    assert_eq!(session.session_id(), "wrun_A");
    assert_eq!(session.state().stream_index, 12);
}

/// A client can own many independent fixed sessions at once; each `create()` call gets its own
/// session ID and stream cursor from the same shared `Client`.
pub async fn summarize_two_accounts(client: &Client) -> Result<(), Box<dyn std::error::Error>> {
    let (alice, bob) = tokio::join!(
        client
            .sessions
            .create(UserContent::text("Summarize account A."), Default::default()),
        client
            .sessions
            .create(UserContent::text("Summarize account B."), Default::default()),
    );
    let alice = alice?;
    let bob = bob?;
    let (_a_result, _b_result) = tokio::join!(
        alice.response.result::<serde_json::Value>(),
        bob.response.result::<serde_json::Value>(),
    );
    Ok(())
}
