//! Signed callback requests privately reveal only a still-active attempt.
use super::*;

#[tokio::test]
async fn authorization_callback_retires_completed_attempts_and_preserves_other_active_attempts() {
    let required = |attempt: &str, url: &str| {
        serde_json::from_value::<StreamEvent>(json!({"type":"authorization.required","data":{
        "authorization":{"url":url,"userCode":format!("code-{attempt}")},"description":"connect","name":"notion","attemptId":attempt,"sequence":0,"stepIndex":0,"turnId":"turn"
    }})).unwrap()
    };
    let completed = |name: &str, attempt: &str| {
        serde_json::from_value::<StreamEvent>(json!({"type":"authorization.completed","data":{
        "name":name,"attemptId":attempt,"outcome":"authorized","sequence":0,"stepIndex":0,"turnId":"turn"
    }})).unwrap()
    };
    for (events, sender, active) in [
        (
            vec![
                required("first", "https://private.example/active"),
                completed("notion", "first"),
            ],
            "U1",
            false,
        ),
        (
            vec![
                required("first", "https://private.example/active"),
                required("second", "https://private.example/retired"),
                completed("notion", "second"),
                completed("other", "first"),
            ],
            "U1",
            true,
        ),
        (
            vec![required("first", "https://private.example/active")],
            "OTHER",
            false,
        ),
    ] {
        let server = fake_telegram().await;
        let channel = telegram_channel(config(&server));
        let body = json!({"callback_query":{"id":"cb-auth","from":{"id":sender,"is_bot":false},"data":"eve_auth:U1","message":{"message_id":55,"chat":{"id":-1001,"type":"supergroup"}}}});
        fire_request_with(
            &channel,
            signed_request(&body, SECRET),
            RecordingRuntime {
                session_events: Some(events),
                ..Default::default()
            },
        )
        .await;
        let bodies = request_bodies(&server).await;
        let text = serde_json::to_string(&bodies).unwrap();
        assert_eq!(text.contains("private.example/active"), active, "{text}");
        assert_eq!(text.contains("code-first"), active);
        assert!(!text.contains("private.example/retired"));
        assert!(!text.contains("code-second"));
        if active {
            assert_eq!(
                bodies[0].1["ephemeral_message_parameters"]["receiver_user_id"],
                "U1"
            );
            assert_eq!(
                bodies[0].1["ephemeral_message_parameters"]["callback_query_id"],
                "cb-auth"
            );
        } else {
            assert!(
                bodies
                    .iter()
                    .all(|(method, _)| method == "answerCallbackQuery")
            );
            assert_eq!(bodies.len(), 1);
        }
    }
}
