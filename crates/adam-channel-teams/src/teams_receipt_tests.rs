//! Chat #1012: the result of a channel root post must retain a replyable address, while
//! explicit group/personal types override historical channel-id suffix heuristics.

use super::*;

#[test]
#[allow(clippy::disallowed_methods)] // Bounded synthetic HTTP/runtime-lifetime fixture.
fn connector_requests_survive_a_previous_test_runtime_exiting() {
    let first_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let server = first_runtime.block_on(connector("ROOT"));
    let harness = defaults_harness(
        &server,
        json!({"conversationId":"CONV","conversationType":"groupChat"}),
    );
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let stop = std::sync::Mutex::new(Some(stop));
    let (exited, dropped) = std::sync::mpsc::sync_channel(1);
    let dropped = std::sync::Mutex::new(dropped);
    first_runtime.block_on(async {
        Mock::given(wiremock::matchers::body_partial_json(
            json!({"text":"Second"}),
        ))
        .respond_with(move |_: &wiremock::Request| {
            // Once the second POST has reached the server, end the runtime
            // that owns the first connection's HTTP dispatch task.
            if let Some(stop) = stop.lock().unwrap().take() {
                stop.send(()).unwrap();
            }
            dropped
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("previous runtime did not acknowledge exit");
            ResponseTemplate::new(200)
                .insert_header("connection", "close")
                .set_body_json(json!({"id":"ROOT"}))
        })
        .with_priority(1)
        .mount(&server)
        .await;
        harness
            .channel
            .channel
            .teams
            .post_channel_message("First")
            .await
            .unwrap();
        tokio::task::yield_now().await;
    });
    let (ready, started) = std::sync::mpsc::sync_channel(1);
    let (shutdown, teardown) = tokio::sync::oneshot::channel();
    let owner = std::thread::spawn(move || {
        first_runtime.block_on(async {
            ready.send(()).unwrap();
            tokio::select! {
                result = stopped => result.unwrap(),
                _ = teardown => {},
            }
        });
        drop(first_runtime);
        let _ = exited.send(());
    });
    started
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    let second_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let sent = second_runtime.block_on(async {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            harness.channel.channel.teams.post_channel_message("Second"),
        )
        .await
    });
    let _ = shutdown.send(());
    owner.join().unwrap();
    let sent = sent
        .expect("second runtime request stalled")
        .expect("request retained the previous runtime's dispatch task");
    assert_eq!(sent.activity.id, "ROOT");
    let recorded = second_runtime.block_on(requests(&server));
    assert_eq!(recorded.len(), 2);
    for (method, path, _) in &recorded {
        assert_eq!(method, "POST");
        assert_eq!(path, "/v3/conversations/CONV/activities");
    }
    assert_eq!(recorded[0].2["text"], "First");
    assert_eq!(recorded[1].2["text"], "Second");
}

#[tokio::test]
async fn channel_root_receipts_reply_to_the_created_text_or_card_root() {
    for card in [false, true] {
        let server = connector("ROOT").await;
        let harness = defaults_harness(
            &server,
            json!({
                "conversationId": "19:channel@thread.tacv2;messageid=OLDER",
                "conversationType": "channel", "replyToActivityId": "OLDER",
                "tenantId": "TENANT"
            }),
        );
        let message = if card {
            TeamsPostInput::Body(TeamsMessageBody {
                attachments: Some(vec![crate::api::TeamsAttachment {
                    content_type: "application/vnd.microsoft.card.adaptive".to_string(),
                    content: Some(
                        json!({"type":"AdaptiveCard","version":"1.5","body":[]})
                            .as_object()
                            .unwrap()
                            .clone(),
                    ),
                    ..Default::default()
                }]),
                ..Default::default()
            })
        } else {
            TeamsPostInput::Text("Root".to_string())
        };
        let sent = harness
            .channel
            .channel
            .teams
            .post_channel_message(message.clone())
            .await
            .unwrap();
        assert_eq!(sent.activity.id, "ROOT");
        assert_eq!(
            sent.thread.continuation_token(),
            "TENANT:19%3Achannel%40thread.tacv2:ROOT"
        );
        sent.thread.post("Follow-up").await.unwrap();
        sent.edit("Edited").await.unwrap();
        sent.thread.post_channel_message(message).await.unwrap();
        let requests = requests(&server).await;
        assert_eq!(requests.len(), 4);
        assert_eq!(
            requests[0].1,
            "/v3/conversations/19%3Achannel%40thread.tacv2/activities"
        );
        assert_eq!(
            requests[1].1,
            "/v3/conversations/19%3Achannel%40thread.tacv2/activities/ROOT"
        );
        assert_eq!(requests[2].0, "PUT");
        assert_eq!(requests[2].1, requests[1].1);
        assert_eq!(requests[2].2["text"], "Edited");
        assert_eq!(requests[3].1, requests[0].1);
        assert_eq!(requests[0].2.get("replyToId"), None);
        assert_eq!(requests[1].2["replyToId"], "ROOT");
        if card {
            assert_eq!(
                requests[0].2["attachments"][0]["content"]["type"],
                "AdaptiveCard"
            );
        } else {
            assert_eq!(requests[0].2["text"], "Root");
        }
        assert_eq!(
            harness.state().reply_to_activity_id.as_deref(),
            Some("OLDER")
        );
    }
}

#[tokio::test]
async fn typing_or_an_empty_base_cannot_create_a_root_receipt() {
    let server = connector("ROOT").await;
    for id in ["CONV", ";messageid=ROOT"] {
        let harness = defaults_harness(
            &server,
            json!({
                "conversationId": id, "conversationType": "channel"
            }),
        );
        let message = if id == "CONV" {
            TeamsPostInput::Typing
        } else {
            TeamsPostInput::Text("Root".into())
        };
        assert!(
            harness
                .channel
                .channel
                .teams
                .post_channel_message(message)
                .await
                .is_err()
        );
    }
    assert!(requests(&server).await.is_empty());
}

#[tokio::test]
async fn receipts_respect_explicit_types_and_preserve_missing_ids() {
    for (id, kind, response_id, expected_root) in [
        ("19:opaque", Some("channel"), "ROOT", Some("ROOT")),
        ("a:channel", Some("channel"), "ROOT", Some("ROOT")),
        ("19:channel@thread.tacv2", None, "ROOT", Some("ROOT")),
        ("19:group@thread.tacv2", Some("groupChat"), "ROOT", None),
        ("19:personal@thread.tacv2", Some("personal"), "ROOT", None),
        ("19:group@thread.v2", None, "ROOT", None),
        ("a:personal", None, "ROOT", None),
        ("19:channel@thread.tacv2", Some("channel"), "", None),
    ] {
        let server = connector(response_id).await;
        let harness = defaults_harness(
            &server,
            json!({
                "conversationId": id, "conversationType": kind,
                "replyToActivityId": null, "tenantId": "TENANT"
            }),
        );
        let sent = harness
            .channel
            .channel
            .teams
            .post_channel_message("Root")
            .await
            .unwrap();
        assert_eq!(sent.activity.id, response_id);
        if response_id.is_empty() {
            assert!(sent.edit("Cannot edit").await.is_err());
        }
        assert_eq!(
            sent.thread.continuation_token(),
            teams_continuation_token(id, expected_root, Some("TENANT"))
        );
        sent.thread.post("Follow-up").await.unwrap();
        sent.thread.post("Another follow-up").await.unwrap();
        let requests = requests(&server).await;
        assert_eq!(
            requests[1].2.get("replyToId").and_then(Value::as_str),
            expected_root,
            "{id} {kind:?}"
        );
        assert_eq!(
            requests[2].2.get("replyToId").and_then(Value::as_str),
            expected_root,
            "{id} {kind:?}"
        );
    }
}

#[tokio::test]
async fn proactive_group_messages_keep_the_conversation_address_after_an_initial_post() {
    let server = connector("ROOT").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        ..Default::default()
    });
    let runtime = Arc::new(RecordingRuntime::default());
    fire_receive(
        &channel,
        "teams",
        ReceiveInput {
            history: None,
            context: None,
            title: None,
            output_schema: None,
            idempotency_key: None,
            message: adam_protocol::UserContent::text("Begin"),
            target: json!({
                "conversationId": "19:group@thread.tacv2",
                "conversationType": "groupChat", "initialMessage": "Root",
                "serviceUrl": server.uri(), "tenantId": "TENANT"
            }),
            auth: None,
        },
        runtime.clone(),
    )
    .await
    .unwrap();
    let created = runtime.created.lock();
    assert_eq!(created.len(), 1);
    assert_eq!(
        created[0].continuation_token.as_deref(),
        Some("teams:TENANT:19%3Agroup%40thread.tacv2:")
    );
    assert_eq!(
        created[0].adapter.state.as_ref().unwrap()["replyToActivityId"],
        Value::Null
    );
    assert!(runtime.sends().is_empty());
}
