use super::*;
use crate::pending_input_batches::{PENDING_INPUT_BATCHES_KEY, consume_deferred_step_input};
use crate::session_limit_continuation::create_session_limit_continuation_request;
use crate::session_usage_limits::SessionUsageLimitViolation;
use adam_protocol::{AttributedInputResponse, SessionAuthContext, UserContent};
use serde_json::json;

fn pending() -> HarnessSession {
    let session = HarnessSession {
        session_id: "budget-order".into(),
        ..Default::default()
    };
    let request = create_session_limit_continuation_request(
        "budget-order",
        7,
        &SessionUsageLimitViolation::Input {
            limit: 12,
            used_tokens: 12,
        },
    );
    let session = append_pending_input_batch(&session, None, None, vec![request], None, Vec::new());
    queue_deferred_step_input(
        &session,
        &StepInput {
            message: Some("Queued work".into()),
            ..Default::default()
        },
    )
}
fn request_id(session: &HarnessSession) -> String {
    get_pending_input_batches(session.state.as_ref())[0].requests[0]
        .request_id
        .clone()
}
fn actor(name: &str) -> SessionAuthContext {
    serde_json::from_value(json!({"authenticator":"fixture","principalId":name,"principalType":"user","attributes":{}})).unwrap()
}
fn text(value: &str) -> StepInput {
    StepInput {
        message: Some(UserContent::text(value)),
        ..Default::default()
    }
}

#[test]
fn fresh_budget_label_becomes_a_response_before_queued_text_is_joined() {
    for (answer, option) in [
        (" approve ", "continue"),
        ("continue", "continue"),
        ("STOP", "stop"),
    ] {
        let session = pending();
        let answered = answer_session_limit_before_deferred_input(
            InputTextPolicy::HumanResponses,
            &session,
            Some(&text(answer)),
        )
        .unwrap()
        .unwrap();
        assert!(answered.message.is_none());
        assert_eq!(
            answered.input_responses.as_ref().unwrap(),
            &[InputResponse {
                request_id: request_id(&session),
                option_id: Some(option.into()),
                text: None
            }]
        );
        let (combined, cleared) = consume_deferred_step_input(&session, Some(answered), false);
        assert!(get_deferred_step_input(&cleared).is_none());
        assert_eq!(
            combined.as_ref().unwrap().message,
            Some("Queued work".into())
        );
        let resolved =
            resolve_pending_input(false, None, None, None, false, &cleared, combined.as_ref())
                .unwrap();
        assert_eq!(resolved.limit_continuation, Some(option == "continue"));
    }
}

#[test]
fn fresh_authenticated_budget_answer_keeps_its_own_principal_and_source() {
    let session = pending();
    let input = StepInput {
        message: Some("DISPLAY is not an option".into()),
        input_text: Some("approve".into()),
        message_auth: Some(Some(actor("fresh-responder"))),
        message_source_delivery_id: Some("fresh-source".into()),
        ..Default::default()
    };
    let answered = answer_session_limit_before_deferred_input(
        InputTextPolicy::HumanResponses,
        &session,
        Some(&input),
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        answered.attributed_input_responses,
        Some(vec![AttributedInputResponse {
            auth: Some(actor("fresh-responder")),
            source_delivery_id: Some("fresh-source".into()),
            response: InputResponse {
                request_id: request_id(&session),
                option_id: Some("continue".into()),
                text: None
            }
        }])
    );
    let (combined, _) = consume_deferred_step_input(&session, Some(answered.clone()), false);
    assert_eq!(
        combined.as_ref().unwrap().attributed_input_responses,
        answered.attributed_input_responses
    );
    assert_eq!(combined.unwrap().message, Some("Queued work".into()));
}

#[test]
fn budget_preprocessing_preserves_policy_controls_and_structured_answer_precedence() {
    let session = pending();
    let mut disabled = text("approve");
    disabled.text_responses_disabled = true;
    let mut framework = text("approve");
    framework.framework_message_kind = Some(adam_protocol::UserMessageKind::ExecutionContinuation);
    for (policy, input) in [
        (InputTextPolicy::DelegatedMessages, text("approve")),
        (InputTextPolicy::HumanResponses, disabled),
        (InputTextPolicy::HumanResponses, framework),
        (InputTextPolicy::HumanResponses, text("More work")),
    ] {
        assert_eq!(
            answer_session_limit_before_deferred_input(policy, &session, Some(&input)).unwrap(),
            Some(input)
        );
    }
    let explicit = StepInput {
        message: Some("approve".into()),
        input_responses: Some(vec![InputResponse {
            request_id: request_id(&session),
            option_id: Some("stop".into()),
            text: None,
        }]),
        ..Default::default()
    };
    assert_eq!(
        answer_session_limit_before_deferred_input(
            InputTextPolicy::HumanResponses,
            &session,
            Some(&explicit)
        )
        .unwrap(),
        Some(explicit)
    );
    let stale = StepInput {
        input_responses: Some(vec![InputResponse {
            request_id: "budget-order:6:limit:input:12".into(),
            option_id: Some("continue".into()),
            text: None,
        }]),
        ..Default::default()
    };
    let result = answer_session_limit_before_deferred_input(
        InputTextPolicy::HumanResponses,
        &session,
        Some(&stale),
    )
    .unwrap()
    .unwrap();
    assert_eq!(result, stale);
}

#[test]
fn legacy_text_cannot_bypass_a_budget_batch_response_auth_requirement() {
    let mut session = pending();
    let mut batches = try_get_pending_input_batches(session.state.as_ref()).unwrap();
    batches[0].response_auth_required_request_ids = Some(vec![request_id(&session)]);
    session = session.with_state_entry(
        PENDING_INPUT_BATCHES_KEY,
        serde_json::to_value(batches).unwrap(),
    );
    let input = text("approve");
    assert_eq!(
        answer_session_limit_before_deferred_input(
            InputTextPolicy::HumanResponses,
            &session,
            Some(&input)
        )
        .unwrap(),
        Some(input)
    );
}

#[test]
fn budget_preprocessing_does_not_hide_invalid_pending_ownership() {
    let session = pending();
    let mut batches = try_get_pending_input_batches(session.state.as_ref()).unwrap();
    let mut mixed = batches[0].requests[0].clone();
    mixed.kind = adam_protocol::InputRequestKind::ToolApproval;
    mixed.request_id = "foreign-approval".into();
    batches[0].requests.push(mixed);
    let bad = session.with_state_entry(
        PENDING_INPUT_BATCHES_KEY,
        serde_json::to_value(batches).unwrap(),
    );
    assert!(
        answer_session_limit_before_deferred_input(
            InputTextPolicy::HumanResponses,
            &bad,
            Some(&text("approve"))
        )
        .is_err()
    );
    // The canonical reader supports legacy fallback for non-array values. Its strict
    // ownership invariant is duplicate request IDs across otherwise valid batches.
    let original = try_get_pending_input_batches(session.state.as_ref()).unwrap();
    let duplicate = session.with_state_entry(
        PENDING_INPUT_BATCHES_KEY,
        serde_json::to_value(vec![original[0].clone(), original[0].clone()]).unwrap(),
    );
    assert!(try_get_pending_input_batches(duplicate.state.as_ref()).is_err());
    assert!(
        answer_session_limit_before_deferred_input(
            InputTextPolicy::HumanResponses,
            &duplicate,
            Some(&text("approve"))
        )
        .is_err()
    );
}

#[test]
fn a_fresh_budget_answer_cannot_also_approve_an_independent_batch() {
    let session = pending();
    let mut approval = get_pending_input_batches(session.state.as_ref())[0].requests[0].clone();
    approval.kind = adam_protocol::InputRequestKind::ToolApproval;
    approval.request_id = "independent-approval".into();
    approval.action.tool_name = "publish".into();
    let session =
        append_pending_input_batch(&session, None, None, vec![approval], None, Vec::new());
    let answered = answer_session_limit_before_deferred_input(
        InputTextPolicy::HumanResponses,
        &session,
        Some(&text("approve")),
    )
    .unwrap();
    let (combined, cleared) = consume_deferred_step_input(&session, answered, false);
    let resolved =
        resolve_pending_input(false, None, None, None, false, &cleared, combined.as_ref()).unwrap();
    assert_eq!(resolved.limit_continuation, Some(true));
    let remaining = get_pending_input_batches(resolved.session.state.as_ref());
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].requests[0].request_id, "independent-approval");
    let ordinary = text("approve");
    assert_eq!(
        answer_session_limit_before_deferred_input(
            InputTextPolicy::HumanResponses,
            &HarnessSession::default(),
            Some(&ordinary)
        )
        .unwrap(),
        Some(ordinary)
    );
}

#[test]
fn consuming_a_budget_label_preserves_unrelated_attributed_answers() {
    let session = pending();
    let unrelated = AttributedInputResponse {
        auth: Some(actor("other-responder")),
        source_delivery_id: Some("other-source".into()),
        response: InputResponse {
            request_id: "separate-approval".into(),
            option_id: Some("cancel".into()),
            text: None,
        },
    };
    let input = StepInput {
        message: Some("approve".into()),
        attributed_input_responses: Some(vec![unrelated.clone()]),
        context: Some(vec!["retained context".into()]),
        ..Default::default()
    };
    let answered = answer_session_limit_before_deferred_input(
        InputTextPolicy::HumanResponses,
        &session,
        Some(&input),
    )
    .unwrap()
    .unwrap();
    assert_eq!(answered.attributed_input_responses, Some(vec![unrelated]));
    assert_eq!(answered.context, input.context);
    assert!(answered.message.is_none());
    assert_eq!(
        answered.input_responses.unwrap()[0].request_id,
        request_id(&session)
    );
}
