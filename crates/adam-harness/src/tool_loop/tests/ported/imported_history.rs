use super::*;
use adam_protocol::{SessionHistoryMessage, SessionHistoryRole};

fn imported() -> Vec<SessionHistoryMessage> {
    vec![
        SessionHistoryMessage {
            id: Some("app-1".into()),
            role: SessionHistoryRole::User,
            text: "prior user".into(),
        },
        SessionHistoryMessage {
            id: None,
            role: SessionHistoryRole::Assistant,
            text: "prior assistant".into(),
        },
    ]
}

#[tokio::test]
async fn imports_roles_before_context_and_message_and_retains_once_on_later_turn() {
    let model = ok_model();
    let harness = ok_harness(RunMode::Conversation, &model);
    let first = harness
        .run_step(
            test_session(),
            Some(StepInput {
                history: Some(imported()),
                context: Some(vec!["current context".into()]),
                ..user_input("current user")
            }),
        )
        .await
        .unwrap();
    let prompt = prompt_json(&model);
    let labels: Vec<_> = prompt
        .iter()
        .filter_map(|m| m["content"].as_str())
        .collect();
    assert_eq!(
        labels,
        [
            "prior user",
            "prior assistant",
            "current context",
            "current user"
        ]
    );
    assert_eq!(prompt[0]["role"], "user");
    assert_eq!(prompt[0]["kind"], "user");
    assert_eq!(prompt[0]["metadata"]["eve.imported"], true);
    assert_eq!(
        prompt[1],
        json!({"role":"assistant","content":"prior assistant"})
    );
    let second = harness
        .run_step(first.session, Some(user_input("later user")))
        .await
        .unwrap();
    let history = history_json(&second.session);
    assert_eq!(
        history
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["content"] == "prior user")
            .count(),
        1
    );
    assert_eq!(
        history
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["content"] == "prior assistant")
            .count(),
        1
    );
}

#[tokio::test]
async fn rejects_invalid_authored_history_before_any_provider_call() {
    let model = ok_model();
    let invalid = SessionHistoryMessage {
        id: None,
        role: SessionHistoryRole::User,
        text: " ".into(),
    };
    let error = ok_harness(RunMode::Conversation, &model)
        .run_step(
            test_session(),
            Some(StepInput {
                history: Some(vec![invalid]),
                ..user_input("hi")
            }),
        )
        .await
        .expect_err("invalid imported text");
    assert!(error.to_string().contains("non-empty"));
    assert!(model.requests.lock().is_empty());
}

#[test]
fn coalesced_deliveries_reuse_app_ids_without_becoming_execution_ids() {
    let a = StepInput {
        history: Some(imported()),
        ..user_input("a")
    };
    let merged = crate::messages::coalesce_turn_inputs(&a, &a);
    let decoded: StepInput =
        serde_json::from_value(serde_json::to_value(&merged).unwrap()).unwrap();
    assert_eq!(decoded.history.unwrap(), [imported(), imported()].concat());
    assert!(decoded.native_approval_receipts.is_empty());
    assert!(decoded.message_auth.is_none());
}
