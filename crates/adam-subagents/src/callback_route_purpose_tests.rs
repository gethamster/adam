//! Actual HTTP callbacks preserve purpose, sender identity and FIFO delivery.
use super::tests::pending_hook;
use super::*;
use serde_json::json;

fn callback_args(token: &str) -> RouteHandlerArgs {
    RouteHandlerArgs {
        from: Arc::new(|_| panic!("callback must not dispatch through a channel address")),
        resolve_session: Arc::new(|_| panic!("callback must not resolve another session")),
        attach_session: Arc::new(|_| panic!("callback must not attach another session")),
        to: Arc::new(|_, _| panic!("callback must not send across channels")),
        params: std::collections::BTreeMap::from([("token".into(), token.into())]),
        wait_until: Arc::new(|_| panic!("callback must not start background work")),
        request_ip: None,
        extensions: Default::default(),
    }
}

async fn post_callback(engine: &Engine, token: &str, call: &str) -> ChannelResponse {
    let request = ChannelRequest::new(
        http::Method::POST,
        "https://parent.example/eve/v1/callback/capability"
            .parse()
            .unwrap(),
    )
    .with_body(
        serde_json::to_vec(&json!({
            "kind":"session.completed","callId":call,"subagentName":"child",
            "sessionId":format!("child-{call}"),"output":{"message":call},
        }))
        .unwrap(),
    );
    handle_session_callback_request(engine, &request, &callback_args(token)).await
}

#[tokio::test]
async fn callback_http_rejects_ordinary_and_wrong_purpose_hooks_without_effects() {
    for (system, webhook, purpose) in [
        (false, false, None),
        (false, false, Some(HookPurpose::ConnectionAuthorization)),
        (true, false, Some(HookPurpose::SessionInbox)),
        (true, false, Some(HookPurpose::RemoteReply)),
        (false, true, Some(HookPurpose::RemoteReply)),
    ] {
        let (engine, run_id, token) = pending_hook(system, webhook, purpose, 1).await;
        let before = engine.store().list_events(&run_id, 0, 100).await.unwrap();
        let response = post_callback(&engine, &token, "forged").await;
        assert_eq!(response.status, StatusCode::NOT_FOUND);
        let body: JsonValue = response.body_json().unwrap();
        assert_eq!(
            body["code"],
            crate::callback_step::REMOTE_CALLBACK_NOT_PENDING
        );
        assert_eq!(
            before,
            engine.store().list_events(&run_id, 0, 100).await.unwrap()
        );
    }
}

#[tokio::test]
async fn callback_http_preserves_each_message_identity_and_delivery_order() {
    let (engine, run_id, token) =
        pending_hook(false, false, Some(HookPurpose::RemoteReply), 2).await;
    for call in ["first", "second"] {
        assert_eq!(
            post_callback(&engine, &token, call).await.status,
            StatusCode::ACCEPTED
        );
    }
    engine.execute_once(&run_id).await.unwrap();
    let messages = engine.get_run(&run_id).return_value().await.unwrap();
    for (index, call) in ["first", "second"].into_iter().enumerate() {
        assert_eq!(messages[index]["results"][0]["callId"], call);
        assert_eq!(
            messages[index]["results"][0]["output"],
            json!({"message":call})
        );
    }
}
