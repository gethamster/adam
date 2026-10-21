use super::*;
use pretty_assertions::assert_eq;

#[tokio::test]
async fn signed_layout_body_reaches_the_model_with_literal_text_and_stable_user_tokens() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(on_mention_auth_null()),
        ..config(&server)
    });
    let body = event_body(
        json!({
            "type":"app_mention", "channel":"C01", "user":"U01", "ts":"1700000000.000001",
            "text":"New request", "blocks":[
                {"type":"header","text":{"type":"plain_text","text":"Deploy *prod*"}},
                {"type":"section","text":{"type":"mrkdwn","text":"<@U_BOT> please check <https://status.example.com|status>"}},
                {"type":"actions","elements":[{"type":"button","text":{"type":"plain_text","text":"Approve"}}]}
            ]
        }),
        Some(json!([{"is_bot":true,"user_id":"U_BOT","team_id":"T01"}])),
        "T01",
    );
    let fired = fire_post(&channel, signed_event_request(&body)).await;
    let messages = sent_messages(&fired);
    assert_eq!(messages.len(), 1);
    let UserContent::Text(text) = &messages[0].1 else {
        panic!("text delivery expected");
    };
    assert!(text.contains("Deploy \\*prod\\*"), "{text}");
    assert!(text.contains("<@U_BOT> please check [status](https://status.example.com)"));
    assert!(text.contains("[Approve]"));
    assert!(!text.contains("New request"));
    assert!(text.contains("sender_id: U01"));
    assert!(text.contains("is_mentioned: true"));
}

#[tokio::test]
async fn signed_source_matrix_routes_only_rendered_bot_invocations() {
    let server = slack_server().await;
    for (index, (name, event, bot, expected)) in crate::inbound_mentions::upstream_tests::cases()
        .into_iter()
        .enumerate()
    {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mention_calls = calls.clone();
        let message_calls = calls.clone();
        let channel = slack_channel(SlackChannelConfig {
            on_app_mention: Some(on_mention(move |_, _| {
                let calls = mention_calls.clone();
                async move {
                    calls.lock().push("mention");
                    Ok(None)
                }
            })),
            on_message: Some(on_mention(move |_, _| {
                let calls = message_calls.clone();
                async move {
                    calls.lock().push("message");
                    Ok(None)
                }
            })),
            ..config(&server)
        });
        let mut payload = event.as_object().unwrap().clone();
        payload.insert("user".into(), json!("U_SENDER"));
        payload.insert("channel".into(), json!("C456"));
        payload.insert("ts".into(), json!(format!("1700000000.{index:06}")));
        let authorizations = bot.map(|bot| json!([{"is_bot":true,"user_id":bot,"team_id":"T01"}]));
        let body = event_body(JsonValue::Object(payload), authorizations, "T01");
        let fired = fire_post(&channel, signed_event_request(&body)).await;
        assert_eq!(fired.response.status, http::StatusCode::OK);
        assert_eq!(
            *calls.lock(),
            vec![if expected { "mention" } else { "message" }],
            "{name}"
        );
        assert!(sent_messages(&fired).is_empty());
    }
}
