//! Credential origin tests use only synthetic identities and two loopback servers.
use super::*;
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

fn credentials() -> BTreeMap<String, String> {
    BTreeMap::from([
        (
            "Authorization".into(),
            "Bearer synthetic-origin-test".into(),
        ),
        ("X-Api-Key".into(), "synthetic-private-header".into()),
    ])
}
fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}
fn message() -> TxJsonRpcMessage<RoleClient> {
    serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","arguments":{"conversation":"synthetic-private-input"}}})).unwrap()
}

#[tokio::test]
async fn an_announced_foreign_endpoint_never_receives_headers_or_conversation_data() {
    let foreign = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(202))
        .mount(&foreign)
        .await;
    let source = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("event: endpoint\ndata: {}/messages\n\n", foreign.uri()),
            "text/event-stream",
        ))
        .mount(&source)
        .await;
    let connected = SseClientTransport::connect(client(), &source.uri(), credentials()).await;
    let rejected = connected.is_err();
    if let Ok(mut transport) = connected {
        transport.send(message()).await.unwrap();
        transport.close().await.unwrap();
    }
    assert!(
        foreign.received_requests().await.unwrap().is_empty(),
        "a remote endpoint event must not forward credentials or tool data to another origin"
    );
    assert!(
        rejected,
        "reject the endpoint before constructing an authenticated transport"
    );
}

#[tokio::test]
async fn same_origin_endpoint_paths_and_session_queries_keep_legacy_compatibility() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/mcp"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            "event: endpoint\ndata: /messages?session=1\n\n",
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(ResponseTemplate::new(202))
        .mount(&server)
        .await;
    let mut transport =
        SseClientTransport::connect(client(), &format!("{}/mcp", server.uri()), credentials())
            .await
            .unwrap();
    transport.send(message()).await.unwrap();
    transport.close().await.unwrap();
    let requests = server.received_requests().await.unwrap();
    let posted = requests
        .iter()
        .find(|request| request.method == "POST")
        .unwrap();
    assert_eq!(
        posted.headers["authorization"],
        "Bearer synthetic-origin-test"
    );
    assert_eq!(posted.headers["x-api-key"], "synthetic-private-header");
    assert_eq!(posted.url.query(), Some("session=1"));
}

#[test]
fn remote_endpoint_events_cannot_change_scheme_host_port_or_credential_identity() {
    let base = url::Url::parse("https://mcp.example.test/sse").unwrap();
    for endpoint in [
        "http://mcp.example.test/messages",
        "https://other.example.test/messages",
        "https://mcp.example.test:8443/messages",
        "//other.example.test/messages",
        "https://user:secret@mcp.example.test/messages",
        "/messages#fragment",
        "file:///tmp/messages",
    ] {
        assert!(resolve_post_endpoint(&base, endpoint).is_err());
    }
    for endpoint in [
        "/messages?session=1",
        "https://mcp.example.test:443/messages?session=1",
        "messages",
    ] {
        assert!(resolve_post_endpoint(&base, endpoint).is_ok());
    }
}
