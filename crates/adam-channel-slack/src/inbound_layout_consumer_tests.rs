use crate::inbound::{SlackEventEnvelope, parse_message_event};
use serde_json::json;

#[test]
fn native_message_markdown_preserves_literal_layout_text_and_eve_context_extensions() {
    let envelope = SlackEventEnvelope { raw: json!({
        "type":"event_callback", "team_id":"T01", "event": {
            "type":"message", "channel":"C01", "user":"U01", "ts":"1700000000.000001",
            "text":"Notification summary", "blocks":[
                {"type":"header","text":{"type":"plain_text","text":"Deploy *prod* &amp; <literal>"}},
                {"type":"section","text":{"type":"mrkdwn","text":"*Status:* ready"}},
                {"type":"actions","elements":[{"type":"button","text":{"type":"plain_text","text":"Approve"}}]},
                {"type":"image","alt_text":"deployment diagram"}
            ]
        }
    }).as_object().unwrap().clone() };
    let message = parse_message_event(&envelope).unwrap();
    assert!(
        message
            .markdown
            .contains("Deploy \\*prod\\* &amp;amp; \\<literal\\>"),
        "{}",
        message.markdown
    );
    assert!(message.markdown.contains("**Status:** ready"));
    assert!(message.markdown.contains("[Approve]"));
    assert!(message.markdown.contains("deployment diagram"));
    assert!(!message.markdown.contains("Notification summary"));
    assert_eq!(message.raw, envelope.event().clone());
    assert_eq!(message.ts, "1700000000.000001");
}
