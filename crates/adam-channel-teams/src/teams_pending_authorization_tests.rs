//! Private reveal state and the shared label follow the exact sign-in attempt and approver.
use super::*;

#[tokio::test]
async fn authorization_labels_name_the_requested_approver_without_falling_back_to_the_requester() {
    for (candidate, principal, expected) in [
        (Some("candidate"), Some("teams:TENANT:BOB"), Some("Bob")),
        (None, Some("teams:TENANT:BOB"), Some("Bob")),
        (Some("candidate"), Some("unknown"), None),
        (None, Some("unknown"), Some("Alice")),
    ] {
        let server = connector("act1").await;
        let harness = defaults_harness(
            &server,
            json!({"conversationType":"channel",
                "triggeringUser":{"id":"ALICE","name":"Alice"},
                "approvalResponderAccounts":{"teams:TENANT:BOB":{"id":"BOB","name":"Bob"}}
            }),
        );
        let mut data = auth_required_event(None);
        data["candidateId"] = json!(candidate);
        data["principalId"] = json!(principal);
        data["authorization"]["userCode"] = json!("private-code");
        (default_events().authorization_required.unwrap())(
            event(data),
            harness.channel.clone(),
            harness.session.clone(),
        )
        .await
        .unwrap();
        let posted = requests(&server).await;
        let card = posted[0].2.to_string();
        assert!(!card.contains("private-code"));
        assert!(!card.contains("connect.example.com"));
        match expected {
            Some(name) => assert!(card.contains(&format!("{name} must sign in")), "{card}"),
            None => {
                assert!(!card.contains("Alice"));
                assert!(!card.contains("Bob"));
                assert!(card.contains("Only the person who needs to sign in"));
            }
        }
        if expected == Some("Bob") {
            assert!(!card.contains("Alice"));
        }
    }
}

#[tokio::test]
async fn authorization_reveal_keeps_interleaved_active_attempts_and_names_separate() {
    let required = json!({"type":"authorization.required","data":{"description":"connect","name":"notion","sequence":0,"stepIndex":0,"turnId":"turn","attemptId":"first","principalId":"teams:TENANT:USER","principalIdentity":{"authenticator":"teams-activity","issuer":"teams:TENANT","principalId":"teams:TENANT:USER","principalType":"user"},"authorization":{"url":"https://private.example/active","userCode":"active-code"}}});
    let mut second = required.clone();
    second["data"]["attemptId"] = json!("second");
    second["data"]["authorization"]["url"] = json!("https://private.example/retired");
    let completed = |name: &str, attempt: &str| json!({"type":"authorization.completed","data":{"name":name,"attemptId":attempt,"outcome":"authorized","sequence":1,"stepIndex":0,"turnId":"turn"}});
    for (events, active) in [
        (
            vec![
                required.clone(),
                second,
                completed("notion", "second"),
                completed("other", "first"),
            ],
            true,
        ),
        (vec![required.clone(), completed("notion", "first")], false),
        (
            vec![required.clone(), json!({"type":"session.completed"})],
            false,
        ),
        (
            vec![
                required.clone(),
                json!({"type":"session.failed","data":{"code":"FAILED","message":"failed","sessionId":"session-1"}}),
            ],
            false,
        ),
        (
            vec![json!({"type":"session.completed"}), required.clone()],
            false,
        ),
        (
            vec![
                required.clone(),
                json!({"type":"turn.completed","data":{"sequence":0,"turnId":"turn"}}),
            ],
            true,
        ),
        (
            vec![
                required.clone(),
                json!({"type":"session.failed","data":{"code":"FAILED","message":"failed","sessionId":"other-session"}}),
            ],
            true,
        ),
    ] {
        let server = connector("act1").await;
        let channel = teams_channel(TeamsChannelConfig {
            credentials: Some(credentials()),
            ..Default::default()
        });
        let mut raw = invoke_activity(&server.uri(), json!({}));
        raw["value"] =
            json!({"action":{"data":{"eve_authorization":{"name":"notion","attemptId":"first"}}}});
        let (response, runtime) = fire_post_with(
            &channel,
            &raw,
            RecordingRuntime {
                session_events: Some(
                    events
                        .into_iter()
                        .map(|event| serde_json::from_value(event).unwrap())
                        .collect(),
                ),
                ..Default::default()
            },
        )
        .await;
        let body = response.body_json::<Value>().unwrap().to_string();
        assert_eq!(body.contains("private.example/active"), active, "{body}");
        assert!(!body.contains("private.example/retired"));
        assert!(runtime.sends().is_empty());
    }
}
