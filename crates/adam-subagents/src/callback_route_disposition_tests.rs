//! Actual callback responses distinguish settled targets from unconfirmed writes.
use super::tests::pending_hook;
use super::*;
use adam_workflow::testing::{ChaosMode, ChaosStore};
use serde_json::json;

fn args(token: &str) -> RouteHandlerArgs {
    RouteHandlerArgs {
        from: Arc::new(|_| panic!("callback must not dispatch through channel addresses")),
        resolve_session: Arc::new(|_| panic!("callback must not resolve another session")),
        attach_session: Arc::new(|_| panic!("callback must not attach another session")),
        to: Arc::new(|_, _| panic!("callback must not send across channels")),
        params: std::collections::BTreeMap::from([("token".into(), token.into())]),
        wait_until: Arc::new(|_| panic!("callback must not start background work")),
        request_ip: None,
        extensions: Default::default(),
    }
}

async fn post(engine: &Engine, token: &str) -> ChannelResponse {
    let request = ChannelRequest::new(
        http::Method::POST,
        "https://parent.example/eve/v1/callback/capability"
            .parse()
            .unwrap(),
    )
    .with_body(
        serde_json::to_vec(&json!({
            "kind":"session.completed","callId":"call","subagentName":"child","output":"done",
        }))
        .unwrap(),
    );
    handle_session_callback_request(engine, &request, &args(token)).await
}

#[tokio::test]
async fn missing_callback_hook_returns_only_the_documented_settled_response() {
    let (engine, run_id, _) = pending_hook(false, false, Some(HookPurpose::RemoteReply), 1).await;
    let before = engine.store().list_events(&run_id, 0, 100).await.unwrap();
    let response = post(&engine, "unknown-capability").await;
    assert_eq!(response.status, StatusCode::NOT_FOUND);
    let body: JsonValue = response.body_json().unwrap();
    assert_eq!(
        body["code"],
        crate::callback_step::REMOTE_CALLBACK_NOT_PENDING
    );
    assert_eq!(
        body["error"],
        crate::callback_step::REMOTE_CALLBACK_NOT_PENDING_MESSAGE
    );
    assert_eq!(
        before,
        engine.store().list_events(&run_id, 0, 100).await.unwrap()
    );
}

#[tokio::test]
async fn storage_failures_before_and_after_commit_never_claim_a_settled_target() {
    for mode in [ChaosMode::BeforeCommit, ChaosMode::AfterCommit] {
        let (engine, run_id, token) =
            pending_hook(false, false, Some(HookPurpose::RemoteReply), 1).await;
        let before = engine.store().list_events(&run_id, 0, 100).await.unwrap();
        let chaos = Arc::new(ChaosStore::new(engine.store().clone(), 1, mode));
        let failing = Engine::new(
            chaos.clone(),
            adam_workflow::WorkflowRegistry::new(),
            Default::default(),
        );
        let response = post(&failing, &token).await;
        assert_eq!(response.status, StatusCode::INTERNAL_SERVER_ERROR);
        let body: JsonValue = response.body_json().unwrap();
        assert!(body.get("code").is_none());
        let text = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert!(!text.contains(&token) && !text.contains("chaos"));
        assert_eq!(chaos.failures(), 1);
        let after = engine.store().list_events(&run_id, 0, 100).await.unwrap();
        match mode {
            ChaosMode::BeforeCommit => assert_eq!(before, after),
            ChaosMode::AfterCommit => {
                assert_eq!(
                    after
                        .iter()
                        .filter(|event| matches!(
                            event.data,
                            adam_workflow::EventData::HookReceived { .. }
                        ))
                        .count(),
                    1
                );
                engine.execute_once(&run_id).await.unwrap();
                assert_eq!(
                    engine.get_run(&run_id).return_value().await.unwrap()["results"][0]["output"],
                    "done"
                );
            }
        }
    }
}
