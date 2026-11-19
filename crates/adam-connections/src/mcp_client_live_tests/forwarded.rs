//! Actual modern and legacy sends use native current identity without freezing a handshake user.
use super::*;
use adam_channel::mcp_forwarded_principal::{
    FORWARDED_PRINCIPAL_HEADER, decode_forwarded_principal_header,
};
use adam_context::keys::INITIATOR_AUTH_KEY;

fn forwarded(headers: &BTreeMap<String, String>) -> Option<JsonValue> {
    headers
        .get(FORWARDED_PRINCIPAL_HEADER)
        .map(|value| decode_forwarded_principal_header(value).unwrap())
}
fn forwarding_connection(url: &str) -> ResolvedConnection {
    make_connection(
        url,
        Overrides {
            auth: Some(static_token(
                "synthetic-service-token",
                CredentialOwner::App,
            )),
            forward_principal: Some(true),
            ..Default::default()
        },
    )
}

#[tokio::test]
async fn forwarded_principal_every_send_uses_current_scope_and_respects_explicit_absence_on_http_and_sse()
 {
    for legacy in [false, true] {
        let server = McpTestServer::start(ServerConfig {
            reject_streamable: legacy.then_some(405),
            sse: legacy,
            handler: handler(lookup_tool(), ok_call),
        })
        .await;
        let client = McpConnectionClient::new(forwarding_connection(&server.url));
        let mut native = session_container(Some(user_auth("alice")));
        native.set(&INITIATOR_AUTH_KEY, Some(user_auth("bob")));
        let context = share(native);
        for (index, current, initiator) in [
            (0, Some(user_auth("alice")), Some(user_auth("bob"))),
            (1, None, Some(user_auth("bob"))),
            (
                2,
                Some(SessionAuthContext {
                    principal_type: "anonymous".into(),
                    ..user_auth("anonymous")
                }),
                None,
            ),
            (3, Some(user_auth("carol")), None),
        ] {
            context.lock().set(&AUTH_KEY, current);
            context.lock().set(&INITIATOR_AUTH_KEY, initiator);
            adam_context::scoped(
                context.clone(),
                client.execute_tool(
                    "do_thing",
                    json!({"index":index}),
                    execute_options(&format!("call-{index}")),
                ),
            )
            .await
            .unwrap();
        }
        // Only deleting keys permits fallback to the existing Session projection.
        context.lock().delete(&AUTH_KEY);
        context.lock().delete(&INITIATOR_AUTH_KEY);
        adam_context::scoped(
            context.clone(),
            client.execute_tool("do_thing", json!({"index":4}), execute_options("fallback")),
        )
        .await
        .unwrap();
        let tools: Vec<_> = server
            .requests()
            .into_iter()
            .filter(|request| request.rpc_method() == Some("tools/call"))
            .collect();
        assert_eq!(tools.len(), 5, "legacy={legacy}");
        assert_eq!(
            forwarded(&tools[0].headers).unwrap()["current"]["principalId"],
            "alice"
        );
        assert_eq!(
            forwarded(&tools[0].headers).unwrap()["initiator"]["principalId"],
            "bob"
        );
        assert!(
            forwarded(&tools[1].headers).is_none(),
            "explicit null must not restore session Alice"
        );
        assert!(
            forwarded(&tools[2].headers).is_none(),
            "anonymous current must not forward session Alice or initiator"
        );
        let carol = forwarded(&tools[3].headers).unwrap();
        assert_eq!(carol["current"]["principalId"], "carol");
        assert!(
            carol.get("initiator").is_none(),
            "explicit null initiator must not restore session Alice"
        );
        let fallback = forwarded(&tools[4].headers).unwrap();
        assert_eq!(fallback["current"]["principalId"], "alice");
        assert!(fallback.get("initiator").is_none());
        assert!(tools.iter().all(
            |request| request.headers.get("authorization").map(String::as_str)
                == Some("Bearer synthetic-service-token")
        ));
        // The native service's context owner changes, so its retained requester must change too.
        let other = share(session_container(Some(user_auth("dave"))));
        adam_context::scoped(
            other,
            client.execute_tool("do_thing", json!({"index":5}), execute_options("new-owner")),
        )
        .await
        .unwrap();
        let final_call = server
            .requests()
            .into_iter()
            .rev()
            .find(|request| request.rpc_method() == Some("tools/call"))
            .unwrap();
        assert_eq!(
            forwarded(&final_call.headers).unwrap()["current"]["principalId"],
            "dave"
        );
    }
}

#[tokio::test]
async fn forwarding_is_opt_in_and_oversized_identity_refuses_before_http_dispatch() {
    for flag in [None, Some(false)] {
        let server = McpTestServer::start(ServerConfig {
            reject_streamable: None,
            sse: false,
            handler: handler(lookup_tool(), ok_call),
        })
        .await;
        let client = McpConnectionClient::new(make_connection(
            &server.url,
            Overrides {
                forward_principal: flag,
                ..Default::default()
            },
        ));
        adam_context::scoped(
            share(session_container(Some(user_auth("alice")))),
            client.get_tool_metadata(),
        )
        .await
        .unwrap();
        assert!(
            server
                .requests()
                .iter()
                .all(|request| !request.headers.contains_key(FORWARDED_PRINCIPAL_HEADER))
        );
    }
    let server = McpTestServer::start(ServerConfig {
        reject_streamable: None,
        sse: false,
        handler: handler(lookup_tool(), ok_call),
    })
    .await;
    let client = McpConnectionClient::new(forwarding_connection(&server.url));
    let mut huge = user_auth("alice");
    huge.attributes.insert(
        "blob".into(),
        adam_protocol::AuthAttributeValue::One("x".repeat(16 * 1024)),
    );
    let _error = adam_context::scoped(
        share(session_container(Some(huge))),
        client.get_tool_metadata(),
    )
    .await
    .unwrap_err();
    assert!(
        server.requests().is_empty(),
        "unrepresentable header must fail before the request"
    );
}

#[test]
fn missing_context_and_null_current_preserve_only_the_established_authored_header_fallback() {
    let connection = forwarding_connection("https://mcp.example.test");
    let authored = BTreeMap::from([("Eve-Forwarded-Principal".into(), "operator-authored".into())]);
    let mut headers = authored.clone();
    apply_forwarded_principal_header(&connection, &mut headers).unwrap();
    assert_eq!(headers, authored);
    let context = share(session_container(Some(user_auth("old-session"))));
    context.lock().set(&AUTH_KEY, None);
    let mut headers = authored.clone();
    adam_context::with_context(&context, || {
        apply_forwarded_principal_header(&connection, &mut headers)
    })
    .unwrap();
    assert_eq!(headers, authored);
    context.lock().set(&AUTH_KEY, Some(user_auth("actual")));
    adam_context::with_context(&context, || {
        apply_forwarded_principal_header(&connection, &mut headers)
    })
    .unwrap();
    assert_eq!(
        headers.len(),
        1,
        "generated header must replace every case of authored duplicate"
    );
    assert_eq!(
        forwarded(&headers).unwrap()["current"]["principalId"],
        "actual"
    );
}

#[tokio::test]
async fn a_redirect_never_receives_forwarded_identity_or_service_credentials() {
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::any};
    let destination = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200))
        .mount(&destination)
        .await;
    let source = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(302)
                .insert_header("location", format!("{}/elsewhere", destination.uri())),
        )
        .mount(&source)
        .await;
    let client = McpConnectionClient::new(forwarding_connection(&source.uri()));
    assert!(
        adam_context::scoped(
            share(session_container(Some(user_auth("alice")))),
            client.get_tool_metadata()
        )
        .await
        .is_err()
    );
    assert!(destination.received_requests().await.unwrap().is_empty());
    let source = source.received_requests().await.unwrap();
    assert!(!source.is_empty());
    assert!(
        source
            .iter()
            .all(|request| request.headers.contains_key(FORWARDED_PRINCIPAL_HEADER))
    );
}
