use super::*;
use pretty_assertions::assert_eq;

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
