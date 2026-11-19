//! Receipt compatibility does not enable protocol negotiation or change request wire versions.
use super::*;

#[tokio::test]
async fn accepts_modern_create_receipts_and_preserves_absent_version_native_compatibility() {
    for body in [
        json!({"ok":true,"sessionId":"child-1","deliveryId":"delivery-1"}),
        json!({"ok":true,"sessionId":"child-1","status":"accepted"}),
    ] {
        let http = FakeRemoteHttp::constant(200, body.to_string());
        let remote = remote("https://remote.example");
        let child = start_remote_agent_session(
            &http,
            start(&remote, &action("open"), &session(), &parent()),
        )
        .await
        .unwrap();
        assert_eq!(child.session_id, "child-1");
        assert_eq!(http.requests().len(), 1);
        assert!(http.last_body().unwrap().get("protocolVersion").is_none());
    }
}

#[tokio::test]
async fn invalid_successful_create_is_typed_unconfirmed_and_retains_a_safe_known_child() {
    for (body, expected_child) in [
        ("not-json".to_string(), None),
        (
            json!({"ok":true,"sessionId":"known-child"}).to_string(),
            Some("known-child"),
        ),
    ] {
        let http = FakeRemoteHttp::constant(200, body);
        let remote = remote("https://remote.example");
        let error = start_remote_agent_session(
            &http,
            start(&remote, &action("open"), &session(), &parent()),
        )
        .await
        .unwrap_err();
        assert!(is_ambiguous_remote_agent_start_error(&error));
        assert!(error.to_string().contains("Do not retry automatically"));
        if let RemoteDispatchError::Start(error) = &error {
            assert_eq!(error.remote_session_id.as_deref(), expected_child);
        }
        assert_eq!(http.requests().len(), 1);
    }
}

#[tokio::test]
async fn modern_cancel_and_reset_receipts_bind_the_exact_requested_child() {
    let remote = remote("https://remote.example");
    let accepted = json!({"ok":true,"sessionId":"child-1","deliveryId":"control-1"});
    let http = FakeRemoteHttp::constant(200, accepted.to_string());
    assert_eq!(
        cancel_remote_agent_turn(&http, &remote, "child-1", None, None, None, None)
            .await
            .unwrap(),
        CancelTurnResult::Accepted {
            session_id: "child-1".into()
        }
    );
    assert_eq!(
        reset_remote_agent_session(&http, &remote, "child-1", None)
            .await
            .unwrap(),
        ResetSessionResult::Reset {
            previous_session_id: "child-1".into()
        }
    );
    assert_eq!(http.requests().len(), 2);

    for body in [
        json!({"ok":true,"sessionId":"other","deliveryId":"control-1"}),
        json!({"ok":true,"sessionId":"child-1","deliveryId":""}),
        json!({"ok":true,"sessionId":"","deliveryId":"control-1"}),
        json!({"ok":true,"sessionId":"child-1","deliveryId":3}),
        json!({"ok":false,"sessionId":"child-1","deliveryId":"control-1"}),
    ] {
        let http = FakeRemoteHttp::constant(200, body.to_string());
        let cancel = cancel_remote_agent_turn(&http, &remote, "child-1", None, None, None, None)
            .await
            .unwrap_err();
        assert!(!is_retryable_remote_agent_cancel_error(&cancel));
        assert!(
            reset_remote_agent_session(&http, &remote, "child-1", None)
                .await
                .is_err()
        );
        assert_eq!(
            http.requests().len(),
            2,
            "each caller dispatches once, never to repair a receipt"
        );
    }
}
