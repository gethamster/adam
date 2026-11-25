//! Signed callback requests privately reveal only a still-active attempt.
use super::*;

#[tokio::test]
async fn private_authorization_requires_the_verified_callback_actors_full_identity() {
    let owned = json!({"type":"authorization.required","data":{
        "authorization":{"url":"https://private.example/owned","userCode":"owned-code"},
        "description":"connect","name":"notion","attemptId":"owned",
        "sequence":0,"stepIndex":0,"turnId":"turn",
        "principalId":"telegram:-1001:U1","principalIdentity":{
            "authenticator":"telegram-webhook","issuer":"telegram:-1001",
            "principalId":"telegram:-1001:U1","principalType":"user"
        }
    }});
    let mut cases = vec![("own", vec![owned.clone()], true)];
    for (field, value) in [
        ("authenticator", json!("other-authenticator")),
        ("issuer", json!("telegram:other-chat")),
        ("principalId", json!("telegram:-1001:OTHER")),
        ("principalType", json!("service")),
    ] {
        let mut foreign = owned.clone();
        foreign["data"]["principalIdentity"][field] = value;
        foreign["data"]["authorization"]["url"] = json!("https://private.example/foreign");
        cases.push((field, vec![foreign], false));
    }
    for field in ["principalId", "principalIdentity"] {
        let mut unbound = owned.clone();
        unbound["data"].as_object_mut().unwrap().remove(field);
        cases.push((field, vec![unbound], false));
    }
    let mut other = owned.clone();
    other["data"]["attemptId"] = json!("other");
    other["data"]["principalId"] = json!("telegram:-1001:OTHER");
    other["data"]["principalIdentity"]["principalId"] = json!("telegram:-1001:OTHER");
    other["data"]["authorization"]["url"] = json!("https://private.example/foreign");
    cases.push(("newer other requester", vec![owned.clone(), other], true));
    let mut candidate = owned.clone();
    candidate["data"]["candidateId"] = json!("approval-candidate");
    cases.push(("candidate", vec![candidate], false));
    for (label, events, active) in cases {
        let server = fake_telegram().await;
        let channel = telegram_channel(config(&server));
        let body = json!({"callback_query":{"id":"cb-auth","from":{"id":"U1","is_bot":false},"data":"eve_auth:U1","message":{"message_id":55,"chat":{"id":-1001,"type":"supergroup"}}}});
        fire_request_with(
            &channel,
            signed_request(&body, SECRET),
            RecordingRuntime {
                session_events: Some(
                    events
                        .into_iter()
                        .map(|e| serde_json::from_value(e).unwrap())
                        .collect(),
                ),
                ..Default::default()
            },
        )
        .await;
        let text = serde_json::to_string(&request_bodies(&server).await).unwrap();
        assert_eq!(
            text.contains("private.example/owned"),
            active,
            "{label}: {text}"
        );
        assert_eq!(text.contains("owned-code"), active, "{label}: {text}");
        assert!(!text.contains("private.example/foreign"), "{label}: {text}");
    }
}

#[tokio::test]
async fn authorization_callback_retires_completed_attempts_and_preserves_other_active_attempts() {
    let required = |attempt: &str, url: &str| {
        serde_json::from_value::<StreamEvent>(json!({"type":"authorization.required","data":{
        "authorization":{"url":url,"userCode":format!("code-{attempt}")},"description":"connect","name":"notion","attemptId":attempt,"sequence":0,"stepIndex":0,"turnId":"turn","principalId":"telegram:-1001:U1","principalIdentity":{"authenticator":"telegram-webhook","issuer":"telegram:-1001","principalId":"telegram:-1001:U1","principalType":"user"}
    }})).unwrap()
    };
    let completed = |name: &str, attempt: &str| {
        serde_json::from_value::<StreamEvent>(json!({"type":"authorization.completed","data":{
        "name":name,"attemptId":attempt,"outcome":"authorized","sequence":0,"stepIndex":0,"turnId":"turn"
    }})).unwrap()
    };
    for (events, sender, active) in [
        (vec![required("first", "https://private.example/active"), serde_json::from_value(json!({"type":"session.completed"})).unwrap()], "U1", false),
        (vec![required("first", "https://private.example/active"), serde_json::from_value(json!({"type":"session.failed","data":{"code":"FAILED","message":"failed","sessionId":"s1"}})).unwrap()], "U1", false),
        (vec![serde_json::from_value(json!({"type":"session.completed"})).unwrap(), required("first", "https://private.example/active")], "U1", false),
        (vec![required("first", "https://private.example/active"), serde_json::from_value(json!({"type":"turn.completed","data":{"sequence":0,"turnId":"turn"}})).unwrap()], "U1", true),
        (vec![required("first", "https://private.example/active"), serde_json::from_value(json!({"type":"session.failed","data":{"code":"FAILED","message":"failed","sessionId":"other-session"}})).unwrap()], "U1", true),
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
