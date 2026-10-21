use super::*;
use pretty_assertions::assert_eq;

#[tokio::test]
async fn refresh_and_both_history_directions_share_typed_layout_markdown() {
    let server = MockServer::start().await;
    let raw = json!({
        "text":"New chart", "ts":"1700000000.000002", "thread_ts":"1700000000.000001",
        "user":"U01", "blocks":[
            {"type":"header","text":{"type":"plain_text","text":"Deploy *prod* &amp; <literal>"}},
            {"type":"section","text":{"type":"mrkdwn","text":"See <https://status.example.com|status>"}},
            {"type":"image","alt_text":"deployment diagram"}
        ]
    });
    mount_default_mocks(&server, json!([raw.clone()])).await;
    let thread = build_binding(transport(&server), "C01", "1700000000.000001").thread;
    thread.refresh().await;
    let recent = thread.recent_messages();
    let before = thread.history_before(None, 10).await.unwrap();
    let forward = thread.history_forward(None, 10).await.unwrap();
    for messages in [&recent, &before.messages, &forward.messages] {
        assert_eq!(messages.len(), 1);
        let message = &messages[0];
        assert!(
            message
                .markdown
                .contains("Deploy \\*prod\\* &amp;amp; \\<literal\\>")
        );
        assert!(
            message
                .markdown
                .contains("[status](https://status.example.com)")
        );
        assert!(message.markdown.contains("deployment diagram"));
        assert!(!message.markdown.contains("New chart"));
        assert_eq!(message.raw, raw.as_object().unwrap().clone());
        assert_eq!(message.ts, "1700000000.000002");
    }
}
