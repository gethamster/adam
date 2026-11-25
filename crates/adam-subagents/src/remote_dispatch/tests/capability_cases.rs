//! Input readiness is copied from the native parent, never from tool input or credentials.
use super::*;
use adam_protocol::SessionCapabilities;

#[tokio::test]
async fn every_create_contract_preserves_exact_parent_readiness() {
    for capabilities in [
        None,
        Some(SessionCapabilities::default()),
        Some(SessionCapabilities {
            request_input: Some(false),
        }),
        Some(SessionCapabilities {
            request_input: Some(true),
        }),
    ] {
        for contract in [
            RemoteCreateRequestContract::NativeUnversioned,
            RemoteCreateRequestContract::Protocol2,
            RemoteCreateRequestContract::Protocol3,
        ] {
            let mut receipt = json!({"ok":true,"sessionId":"child-1","status":"accepted"});
            if let Some(version) = contract.version() {
                receipt["protocolVersion"] = json!(version);
            }
            let http = FakeRemoteHttp::constant(200, receipt.to_string());
            let remote = remote("https://remote.example");
            let mut action = action("go");
            if let RuntimeAgentDispatchRequest::RemoteAgentCall { input, .. } = &mut action {
                input.insert("capabilities".into(), json!({"requestInput":true}));
            }
            let session = session();
            let parent = parent();
            let mut input = start(&remote, &action, &session, &parent);
            input.capabilities = capabilities;
            start_remote_agent_session_with_contract(&http, input, contract)
                .await
                .unwrap();
            assert_eq!(http.requests().len(), 1);
            let body = http.last_body().unwrap();
            assert_eq!(
                body["capabilities"],
                serde_json::to_value(capabilities.unwrap_or_default()).unwrap()
            );
            assert_eq!(body["operationId"], "op-1");
            assert_eq!(body["callback"]["token"], "parent-token");
        }
    }
}

#[tokio::test]
async fn clean_downgrade_preserves_capabilities_and_resolves_fresh_headers() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for request_input in [None, Some(false), Some(true)] {
        let capabilities = SessionCapabilities { request_input };
        let http = FakeRemoteHttp::responding(|request| {
            let body: JsonValue = serde_json::from_str(request.body.as_deref().unwrap()).unwrap();
            let (status, body) = if body["protocolVersion"] == 3 {
                (
                    409,
                    json!({"ok":false,"code":"REMOTE_AGENT_PROTOCOL_MISMATCH","protocolVersion":2}),
                )
            } else {
                (
                    200,
                    json!({"ok":true,"sessionId":"child-1","status":"accepted","protocolVersion":2}),
                )
            };
            Ok(HttpResponse {
                status,
                body: body.to_string(),
            })
        });
        let resolutions = Arc::new(AtomicUsize::new(0));
        let count = resolutions.clone();
        let mut remote = remote("https://remote.example");
        remote.headers = Some(HeadersValue::Resolver(Arc::new(move || {
            let attempt = count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(BTreeMap::from([("x-attempt".into(), attempt.to_string())])) })
        })));
        let action = action("go");
        let session = session();
        let parent = parent();
        let mut input = start(&remote, &action, &session, &parent);
        input.capabilities = Some(capabilities);
        // This wire fixture acknowledges the boundary; owner persistence and refusal
        // faults are covered by child_binding::current_tests.
        input.before_dispatch = Some(Arc::new(|_| Box::pin(async { Ok(()) })));
        let child = start_remote_agent_session_with_contract(
            &http,
            input,
            RemoteCreateRequestContract::Protocol3,
        )
        .await
        .unwrap();
        assert_eq!(child.protocol_version, Some(2));
        assert_eq!(resolutions.load(Ordering::SeqCst), 2);
        let requests = http.requests();
        assert_eq!(requests.len(), 2);
        for (index, request) in requests.iter().enumerate() {
            let body: JsonValue = serde_json::from_str(request.body.as_deref().unwrap()).unwrap();
            assert_eq!(
                body["capabilities"],
                serde_json::to_value(capabilities).unwrap()
            );
            assert_eq!(body["operationId"], "op-1");
            assert_eq!(body["callback"]["token"], "parent-token");
            assert_eq!(request.headers.get("x-attempt"), Some(&index.to_string()));
        }
    }
}
