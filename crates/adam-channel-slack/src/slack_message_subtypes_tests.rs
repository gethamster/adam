//! New posts reach on_message; edits/system events remain available to raw on_event.
use super::*;
use pretty_assertions::assert_eq;

#[tokio::test]
async fn dispatches_only_posted_subtypes_to_on_message() {
    let server = slack_server().await;
    let posted = Arc::new(AtomicUsize::new(0));
    let raw_events = Arc::new(AtomicUsize::new(0));
    let channel = slack_channel(SlackChannelConfig {
        on_message: Some({
            let posted = posted.clone();
            on_mention(move |_, _| {
                posted.fetch_add(1, Ordering::SeqCst);
                async { Ok(Some(SlackMentionOutcome::default())) }
            })
        }),
        on_event: Some({
            let raw_events = raw_events.clone();
            on_event(move |_, _| {
                raw_events.fetch_add(1, Ordering::SeqCst);
                async { Ok(()) }
            })
        }),
        ..config(&server)
    });
    for subtype in [
        None,
        Some(""),
        Some("bot_message"),
        Some("file_share"),
        Some("me_message"),
        Some("thread_broadcast"),
    ] {
        let mut event = json!({
            "type":"message", "channel":"C01", "channel_type":"channel",
            "user":"U_OTHER", "text":"a new post", "ts":"1700000000.000901",
        });
        if let Some(subtype) = subtype {
            event["subtype"] = json!(subtype);
        }
        if subtype == Some("bot_message") {
            event["bot_id"] = json!("B_OTHER");
        }
        let body = event_body(
            event,
            Some(json!([{"is_bot":true,"user_id":"U_BOT"}])),
            "T01",
        );
        let fired = fire_post(&channel, signed_event_request(&body)).await;
        assert_eq!(fired.runtime.create_calls.lock().len(), 1, "{subtype:?}");
    }
    assert_eq!(posted.load(Ordering::SeqCst), 6);
    assert_eq!(raw_events.load(Ordering::SeqCst), 0);
    for channel_type in ["channel", "im"] {
        for subtype in [
            json!("message_changed"),
            json!("message_deleted"),
            json!("channel_join"),
            json!("channel_leave"),
            json!("channel_topic"),
            json!("future_system_event"),
            json!(null),
            json!(42),
        ] {
            let body = event_body(
                json!({
                    "type":"message", "subtype":subtype, "channel":"C01", "channel_type":channel_type,
                    "user":"U_OTHER", "text":"a system event", "ts":"1700000000.000902",
                }),
                None,
                "T01",
            );
            let fired = fire_post(&channel, signed_event_request(&body)).await;
            assert!(fired.runtime.create_calls.lock().is_empty(), "{subtype}");
            assert!(fired.runtime.dispatch_calls.lock().is_empty(), "{subtype}");
        }
    }
    assert_eq!(posted.load(Ordering::SeqCst), 6);
    assert_eq!(raw_events.load(Ordering::SeqCst), 16);
}
