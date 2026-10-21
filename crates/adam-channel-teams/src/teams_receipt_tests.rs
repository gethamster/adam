//! Chat #1012: the result of a channel root post must retain a replyable address, while
//! explicit group/personal types override historical channel-id suffix heuristics.

use super::*;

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
    assert_eq!(
        runtime.sends()[0].0,
        "teams:TENANT:19%3Agroup%40thread.tacv2:"
    );
    assert_eq!(
        runtime.sends()[0].1["payload"]["state"]["replyToActivityId"],
        Value::Null
    );
}
