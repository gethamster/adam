//! Raw typed answers and displayed Slack messages travel separately through signed ingress.
use super::*;
use pretty_assertions::assert_eq;

fn answer_event(text: &str, files: JsonValue) -> String {
    event_body(
        json!({
            "type":"app_mention", "channel":"C01", "user":"U01",
            "ts":"1700000000.000981", "text":text, "files":files,
        }),
        Some(json!([{"is_bot":true,"team_id":"T01","user_id":"U_BOT"}])),
        "T01",
    )
}

#[tokio::test]
async fn signed_slack_text_keeps_attribution_but_matches_only_the_raw_answer() {
    for (typed, expected) in [
        ("  <@U_BOT> yes  ", "yes"),
        ("<@U_BOT|Eve> yes <@U_BOT>", "yes"),
        ("<@U_SIBLING> <@U_BOT|Eve> yes", "<@U_SIBLING>  yes"),
        ("<@U_BOT-extra> yes", "<@U_BOT-extra> yes"),
        ("<@U_BOT|unclosed yes", "<@U_BOT|unclosed yes"),
    ] {
        let server = slack_server().await;
        let channel = slack_channel(config(&server));
        let body = answer_event(typed, json!([]));
        let fired = fire_post(&channel, signed_event_request(&body)).await;
        let created = fired.runtime.create_calls.lock();
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].input.input_text.as_deref(), Some(expected));
        let Some(UserContent::Text(display)) = &created[0].input.message else {
            panic!("expected attributed text");
        };
        assert!(display.starts_with("<slack_message>"));
        assert!(display.contains("sender_id: U01"));
        assert!(display.contains("yes"));
        let auth = created[0].auth.as_ref().unwrap();
        assert_eq!(auth.principal_id, "slack:T01:U01");
        assert_eq!(auth.authenticator, "slack-webhook");
    }
}

#[tokio::test]
async fn signed_slack_text_without_a_known_bot_id_is_not_trimmed_or_rewritten() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let (body, _, _) = direct_message_body(DirectMessageOverrides {
        text: Some("  <@U_OTHER> yes  "),
        ..Default::default()
    });
    let fired = fire_post(&channel, signed_event_request(&body)).await;
    let created = fired.runtime.create_calls.lock();
    assert_eq!(created.len(), 1);
    assert_eq!(
        created[0].input.input_text.as_deref(),
        Some("  <@U_OTHER> yes  ")
    );
}

#[tokio::test]
async fn signed_slack_files_do_not_promote_their_accompanying_text_to_an_answer() {
    for disabled in [false, true] {
        let server = slack_server().await;
        let mut options = config(&server);
        if disabled {
            options.upload_policy = adam_channel::upload_policy::UploadPolicyInput::Disabled;
        }
        let channel = slack_channel(options);
        let body = answer_event(
            "<@U_BOT> yes",
            json!([{
                "id":"F01", "name":"notes.txt", "mimetype":"text/plain", "size":4,
                "url_private":"https://files.slack.com/files-pri/T01-F01/notes.txt",
            }]),
        );
        let fired = fire_post(&channel, signed_event_request(&body)).await;
        let (adapter, payload) = {
            let created = fired.runtime.create_calls.lock();
            assert_eq!(created.len(), 1);
            assert_eq!(
                created[0].auth.as_ref().unwrap().principal_id,
                "slack:T01:U01"
            );
            if disabled {
                assert_eq!(created[0].input.input_text.as_deref(), Some(""));
                let Some(UserContent::Text(text)) = &created[0].input.message else {
                    panic!("expected file-free attributed text under disabled uploads");
                };
                assert!(text.contains("yes"));
            } else {
                assert!(created[0].input.input_text.is_none());
                let Some(UserContent::Parts(parts)) = &created[0].input.message else {
                    panic!("expected text and file parts");
                };
                assert!(
                    parts
                        .iter()
                        .any(|part| matches!(part, adam_protocol::UserContentPart::File { .. }))
                );
            }
            (
                created[0].adapter.clone(),
                created[0]
                    .continuation_conflict_command
                    .as_ref()
                    .unwrap()
                    .payload
                    .clone(),
            )
        };
        let ctx = adam_channel::adapter_context::build_adapter_context(
            &adapter,
            adam_context::share(adam_context::ContextContainer::new()),
        );
        let delivered = adapter
            .behavior
            .deliver(&payload, &ctx)
            .await
            .unwrap()
            .unwrap();
        assert!(delivered.input_responses.is_none());
        assert!(delivered.attributed_input_responses.is_none());
        if disabled {
            assert_eq!(delivered.answer_text(), Some(""));
        } else {
            assert!(delivered.answer_text().is_none());
        }
    }
}

#[tokio::test]
async fn signed_slack_text_policy_cannot_be_enabled_by_the_raw_answer_field() {
    for approval_destination in [false, true] {
        let server = slack_server().await;
        let mut options = config(&server);
        if approval_destination {
            options.approval_channel = Some(Arc::new(|_, _| {
                Box::pin(async { crate::slack_channel::SlackApprovalChannel::Thread })
            }));
        } else {
            options.on_input_response = Some(Arc::new(|_, _| Box::pin(async { Ok(None) })));
        }
        let channel = slack_channel(options);
        let body = answer_event("<@U_BOT> yes", json!([]));
        let fired = fire_post(&channel, signed_event_request(&body)).await;
        let created = fired.runtime.create_calls.lock();
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].input.input_text.as_deref(), Some(""));
        assert_eq!(
            created[0].auth.as_ref().unwrap().principal_id,
            "slack:T01:U01"
        );
    }
}

#[tokio::test]
async fn signed_slack_edit_cannot_answer_a_pending_prompt() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let body = event_body(
        json!({
            "type":"message", "subtype":"message_changed", "channel_type":"im",
            "channel":"D01", "user":"U01", "ts":"1700000000.000982", "text":"yes",
            "message":{"user":"U01","text":"yes","ts":"1700000000.000980"},
        }),
        Some(json!([{"is_bot":true,"team_id":"T01","user_id":"U_BOT"}])),
        "T01",
    );
    let fired = fire_post(&channel, signed_event_request(&body)).await;
    assert!(fired.runtime.create_calls.lock().is_empty());
    assert!(fired.runtime.dispatch_calls.lock().is_empty());
}
