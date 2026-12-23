use super::*;
use crate::approval_delivery_coordinator::coordinate_approval_delivery;
use crate::input_requests::resolve_pending_input;
use crate::pending_input_batches::{
    append_pending_input_batch, consume_deferred_step_input, get_deferred_step_input,
    set_pending_input_batches,
};
use serde_json::json;

fn request(id: &str) -> InputRequest {
    serde_json::from_value(json!({"kind":"question","requestId":id,"prompt":id,
        "allowFreeform":false,"options":[{"id":"yes","label":"Yes"},{"id":"no","label":"No"}],
        "action":{"kind":"tool-call","callId":id,"toolName":"ask","input":{"id":id}}}))
    .unwrap()
}
fn pending() -> HarnessSession {
    append_pending_input_batch(
        &HarnessSession {
            session_id: "native-questions".into(),
            ..Default::default()
        },
        Some(crate::pending_input_batches::PendingInputBatchEvent {
            sequence: 2,
            step_index: 3,
            turn_id: "turn_2".into(),
        }),
        None,
        vec![request("a"), request("b")],
        None,
        Vec::new(),
    )
}
fn raw(actor: &str, source: &str) -> StepInput {
    StepInput {message:Some("DISPLAY is not a choice".into()),input_text:Some("yes".into()),
        message_source_delivery_id:Some(source.into()),
        message_auth:Some(Some(serde_json::from_value(json!({"authenticator":"fixture","principalId":actor,"principalType":"user","attributes":{}})).unwrap())),
        ..Default::default()}
}
async fn deliver(session: &HarnessSession, input: &StepInput) -> (HarnessSession, StepInput) {
    let (session, fresh) =
        prepare_fresh_typed_input(InputTextPolicy::HumanResponses, session, Some(input)).unwrap();
    let (input, session) = consume_deferred_step_input(&session, fresh, false);
    let result = coordinate_approval_delivery(1, &session, input.as_ref(), &Default::default())
        .await
        .unwrap();
    (result.session, result.step_input.unwrap())
}

#[tokio::test]
async fn partial_typed_questions_preserve_original_provenance_and_advance_after_reopen() {
    let runtime_result =
        adam_protocol::RuntimeActionResult::ToolResult(adam_protocol::ToolResultActionResult {
            call_id: "workflow-owned".into(),
            parent_call_id: None,
            is_error: None,
            kind: Default::default(),
            output: json!({"committed":true}),
            tool_name: "workflow".into(),
        });
    let input_with_result = StepInput {
        runtime_action_results: Some(vec![runtime_result.clone()]),
        ..raw("alice", "source-a")
    };
    let queued = queue_deferred_step_input(
        &pending(),
        &StepInput {
            message: Some("Existing deferred work".into()),
            ..Default::default()
        },
    );
    let (prepared_session, prepared) = prepare_fresh_typed_input(
        InputTextPolicy::HumanResponses,
        &queued,
        Some(&input_with_result),
    )
    .unwrap();
    assert_eq!(
        get_deferred_step_input(&prepared_session).unwrap().message,
        Some("Existing deferred work".into())
    );
    let prepared = prepared.unwrap();
    assert_eq!(prepared.runtime_action_results, Some(vec![runtime_result]));
    let compacted = crate::hitl::pending_input_resolution::compact_step_input(Some(
        &crate::hitl::pending_input_resolution::ResolvedStepInput {
            input: prepared,
            message_consumed: true,
        },
    ))
    .input;
    assert!(
        compacted.runtime_action_results.is_none(),
        "an already coordinated runtime result is not queued for replay"
    );
    assert_eq!(
        compacted.attributed_input_responses.as_ref().unwrap()[0]
            .source_delivery_id
            .as_deref(),
        Some("source-a")
    );
    let (session, input) = deliver(&pending(), &raw("alice", "source-a")).await;
    let first =
        resolve_pending_input(false, None, None, None, false, &session, Some(&input)).unwrap();
    assert_eq!(
        first.outcome,
        crate::hitl::pending_input_resolution::ResolutionOutcome::Unresolved
    );
    assert_eq!(
        next_request(&first.session).unwrap().unwrap().request_id,
        "b"
    );
    let stored = get_deferred_step_input(&first.session).unwrap();
    let wrappers = stored.attributed_input_responses.as_ref().unwrap();
    assert_eq!(wrappers.len(), 1);
    assert_eq!(wrappers[0].auth.as_ref().unwrap().principal_id, "alice");
    assert_eq!(wrappers[0].source_delivery_id.as_deref(), Some("source-a"));
    let classification = first
        .session
        .state_value(TYPED_QUESTIONS)
        .unwrap()
        .to_string();
    assert!(!classification.contains("alice"));
    assert!(!classification.contains("source-a"));
    let reopened: HarnessSession =
        serde_json::from_value(serde_json::to_value(first.session).unwrap()).unwrap();
    let (session, input) = deliver(&reopened, &raw("bob", "source-b")).await;
    let wrappers = input.attributed_input_responses.as_ref().unwrap();
    assert_eq!(wrappers.len(), 2);
    assert_eq!(wrappers[0].auth.as_ref().unwrap().principal_id, "alice");
    assert_eq!(wrappers[1].auth.as_ref().unwrap().principal_id, "bob");
    let done =
        resolve_pending_input(false, None, None, None, false, &session, Some(&input)).unwrap();
    assert!(next_request(&done.session).unwrap().is_none());
    assert_eq!(
        done.resolved_inputs
            .iter()
            .map(|batch| batch.inputs.len())
            .sum::<usize>(),
        2
    );
    assert!(
        prune(&done.session)
            .unwrap()
            .state_value(TYPED_QUESTIONS)
            .is_none()
    );
}

#[tokio::test]
async fn structured_answers_keep_precedence_and_their_existing_partial_batch_behavior() {
    let mut input = raw("alice", "source");
    input.input_responses = Some(vec![InputResponse {
        request_id: "b".into(),
        option_id: Some("no".into()),
        text: None,
    }]);
    let (session, fresh) =
        prepare_fresh_typed_input(InputTextPolicy::HumanResponses, &pending(), Some(&input))
            .unwrap();
    assert_eq!(fresh, Some(input.clone()));
    assert!(session.state_value(TYPED_QUESTIONS).is_none());
    let result =
        resolve_pending_input(false, None, None, None, false, &session, Some(&input)).unwrap();
    assert!(next_request(&result.session).unwrap().is_none());
}

#[tokio::test]
async fn stale_owner_and_foreign_wrappers_cannot_replace_a_waiting_typed_answer() {
    let (session, input) = deliver(&pending(), &raw("alice", "source-a")).await;
    let first =
        resolve_pending_input(false, None, None, None, false, &session, Some(&input)).unwrap();
    let mut foreign = get_deferred_step_input(&first.session).unwrap();
    foreign.attributed_input_responses.as_mut().unwrap()[0].source_delivery_id =
        Some("foreign".into());
    assert!(
        hold_partial_questions(
            &first.session,
            Some(&foreign),
            foreign.input_responses.as_deref().unwrap()
        )
        .is_err()
    );
    let mut duplicate = get_deferred_step_input(&first.session).unwrap();
    let wrapper = duplicate.attributed_input_responses.as_ref().unwrap()[0].clone();
    duplicate
        .attributed_input_responses
        .as_mut()
        .unwrap()
        .push(wrapper);
    assert!(
        hold_partial_questions(
            &first.session,
            Some(&duplicate),
            duplicate.input_responses.as_deref().unwrap()
        )
        .is_err()
    );
    let mut replacement = batches(&first.session).unwrap();
    replacement[0].event.as_mut().unwrap().turn_id = "turn_99".into();
    let changed = set_pending_input_batches(&first.session, replacement);
    let changed = prune(&changed).unwrap();
    assert!(changed.state_value(TYPED_QUESTIONS).is_none());
    let deferred = get_deferred_step_input(&changed).unwrap();
    assert!(deferred.input_responses.as_ref().unwrap().is_empty());
    assert!(
        deferred
            .attributed_input_responses
            .as_ref()
            .unwrap()
            .is_empty()
    );
    assert_eq!(next_request(&changed).unwrap().unwrap().request_id, "a");
}

#[test]
fn public_display_metadata_cannot_retarget_native_matching_and_invalid_owners_fail_closed() {
    let session = pending();
    let mut context = adam_context::ContextContainer::new();
    adam_channel::next_prompt::bind_prompt_view(
        &mut context,
        vec![adam_channel::next_prompt::PromptViewEntry {
            request: request("forged"),
            owner_key: "display-only".into(),
            event: Some(adam_channel::next_prompt::PromptEventCoordinates {
                sequence: 0,
                step_index: 0,
                turn_id: "untrusted".into(),
            }),
        }],
        BTreeSet::new(),
        BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(
        adam_channel::next_prompt(&context)
            .unwrap()
            .unwrap()
            .request_id,
        "forged"
    );
    assert_eq!(next_request(&session).unwrap().unwrap().request_id, "a");
    let bad = session.with_state_entry(PENDING_INPUT_BATCHES_KEY, json!({"not":"an owner"}));
    assert!(next_request(&bad).is_err());
    let bad = session.with_state_entry(APPROVAL_STATE_KEY, json!({"activeCandidates":"invalid"}));
    assert!(next_request(&bad).is_err());
    let empty = StepInput {
        input_text: Some(String::new()),
        ..raw("alice", "filtered-file")
    };
    let (_, prepared) =
        prepare_fresh_typed_input(InputTextPolicy::HumanResponses, &session, Some(&empty)).unwrap();
    let prepared = prepared.unwrap();
    assert!(prepared.input_responses.is_none());
    assert!(prepared.attributed_input_responses.is_none());
    assert_eq!(prepared.answer_text(), Some(""));
    for (policy, disabled) in [
        (InputTextPolicy::DelegatedMessages, false),
        (InputTextPolicy::HumanResponses, true),
    ] {
        let input = StepInput {
            text_responses_disabled: disabled,
            ..raw("alice", "source")
        };
        let (_, prepared) = prepare_fresh_typed_input(policy, &session, Some(&input)).unwrap();
        assert_eq!(prepared, Some(input));
    }
}

#[test]
fn native_waiting_candidates_and_budget_prompts_choose_the_same_display_head() {
    use crate::approval_candidates::{CreateApprovalCandidateInput, create_approval_candidate};
    use crate::hitl::session_limit_input_requests::clear_pending_session_limit_prompt;
    use crate::session_limit_continuation::create_session_limit_continuation_request;
    use crate::session_usage_limits::SessionUsageLimitViolation;
    let mut approvals = batches(&pending()).unwrap();
    for request in &mut approvals[0].requests {
        request.kind = InputRequestKind::ToolApproval;
    }
    let session = set_pending_input_batches(&pending(), approvals);
    let transition = create_approval_candidate(CreateApprovalCandidateInput {
        candidate_id_prefix: "candidate-a".into(),
        created_at: 1,
        expires_at: 50,
        request_id: "a".into(),
        responder: raw("alice", "source").message_auth.unwrap().unwrap(),
        state: session.state.as_ref(),
    })
    .unwrap();
    let session = session.with_state(transition.state);
    assert_eq!(next_request(&session).unwrap().unwrap().request_id, "b");
    let limit = create_session_limit_continuation_request(
        "native-questions",
        3,
        &SessionUsageLimitViolation::Input {
            limit: 10,
            used_tokens: 10,
        },
    );
    let with_limit =
        append_pending_input_batch(&session, None, None, vec![limit.clone()], None, Vec::new());
    assert_eq!(
        next_request(&with_limit).unwrap().unwrap().request_id,
        limit.request_id
    );
    let context = adam_context::share(adam_context::ContextContainer::new());
    publish_prompt_view_in(&context, &with_limit).unwrap();
    assert_eq!(
        adam_channel::next_prompt(&*context.lock()).unwrap(),
        next_request(&with_limit).unwrap()
    );
    let without_limit = clear_pending_session_limit_prompt(&with_limit);
    assert_eq!(
        next_request(&without_limit).unwrap().unwrap().request_id,
        "b"
    );
}

#[test]
fn proxy_order_regression_legacy_local_owner_without_event_keeps_matching_and_display() {
    let legacy = append_pending_input_batch(
        &HarnessSession {
            session_id: "legacy-local".into(),
            ..Default::default()
        },
        None,
        None,
        vec![request("a"), request("b")],
        None,
        Vec::new(),
    );
    assert_eq!(next_request(&legacy).unwrap().unwrap().request_id, "a");
    let context = adam_context::share(adam_context::ContextContainer::new());
    publish_prompt_view_in(&context, &legacy).unwrap();
    assert_eq!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .unwrap()
            .request_id,
        "a"
    );
    adam_channel::next_prompt::observe_prompt_event(
        &mut context.lock(),
        &adam_protocol::StreamEventBody::InputResolved(
            serde_json::from_value(json!({
                "sequence":0,"stepIndex":0,"turnId":"turn_0",
                "resolutions":[{"requestId":"a","kind":"question","outcome":"answered"}]
            }))
            .unwrap(),
        ),
    );
    assert_eq!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .unwrap()
            .request_id,
        "a"
    );
    let removed = set_pending_input_batches(&legacy, Vec::new());
    publish_prompt_view_in(&context, &removed).unwrap();
    assert!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .is_none()
    );
}

#[test]
fn legacy_local_queue_after_retired_publication_keeps_native_head() {
    let recorded = record_local_requests(&pending()).unwrap();
    let retired = set_pending_input_batches(&recorded, Vec::new());
    let current =
        append_pending_input_batch(&retired, None, None, vec![request("c")], None, Vec::new());
    assert_eq!(next_request(&current).unwrap().unwrap().request_id, "c");
    let context = adam_context::share(adam_context::ContextContainer::new());
    publish_prompt_view_in(&context, &current).unwrap();
    assert_eq!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .unwrap()
            .request_id,
        "c"
    );
}

#[test]
fn legacy_local_queue_accepts_new_native_publication_without_inventing_coordinates() {
    let legacy = append_pending_input_batch(
        &HarnessSession {
            session_id: "legacy-then-current".into(),
            ..Default::default()
        },
        None,
        None,
        vec![request("a")],
        None,
        Vec::new(),
    );
    let current = append_pending_input_batch(
        &legacy,
        Some(crate::pending_input_batches::PendingInputBatchEvent {
            sequence: 7,
            step_index: 8,
            turn_id: "native-turn".into(),
        }),
        None,
        vec![request("b")],
        None,
        Vec::new(),
    );
    let recorded = record_local_requests(&current).unwrap();
    assert_eq!(next_request(&recorded).unwrap().unwrap().request_id, "a");
    let rows = crate::prompt_origins::rows(&recorded, &batches(&recorded).unwrap()).unwrap();
    assert!(rows[0].event.is_none());
    assert_eq!(rows[1].event.as_ref().unwrap().turn_id, "native-turn");
    let context = adam_context::share(adam_context::ContextContainer::new());
    publish_prompt_view_in(&context, &recorded).unwrap();
    assert_eq!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .unwrap()
            .request_id,
        "a"
    );
    let remaining = set_pending_input_batches(&recorded, batches(&recorded).unwrap()[1..].to_vec());
    assert_eq!(next_request(&remaining).unwrap().unwrap().request_id, "b");
    publish_prompt_view_in(&context, &remaining).unwrap();
    assert_eq!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .unwrap()
            .request_id,
        "b"
    );
    let resolved = observe_proxy_prompt_event(
        &remaining,
        &adam_protocol::StreamEventBody::InputResolved(
            serde_json::from_value(json!({
                "sequence":7,"stepIndex":8,"turnId":"native-turn",
                "resolutions":[{"requestId":"b","kind":"question","outcome":"answered"}]
            }))
            .unwrap(),
        ),
    )
    .unwrap();
    assert!(
        next_request(&record_local_requests(&resolved).unwrap())
            .unwrap()
            .is_none()
    );

    let route = serde_json::from_value(json!({
        "kind":"question","childContinuationToken":"child-token",
        "requestOwner":{"callId":"child-call","childSessionId":"child","turnId":"child-turn"}
    }))
    .unwrap();
    let mut mixed = crate::proxy_input_requests::upsert_proxy_input_requests(
        &recorded,
        &[("child-question".into(), route)],
        "child-token",
    );
    let event = crate::pending_input_batches::PendingInputBatchEvent {
        sequence: 9,
        step_index: 10,
        turn_id: "child-turn".into(),
    };
    mixed.state = crate::clear_context::remember_proxy_coordinates(
        mixed.state.as_ref(),
        &["child-question".into()],
        event.clone(),
    )
    .unwrap();
    let mixed = record_proxy_requests(&mixed, &[request("child-question")], event).unwrap();
    assert!(next_prompt_head(&mixed, &BTreeSet::new()).is_err());
    publish_prompt_view_in(&context, &mixed).unwrap();
    assert!(adam_channel::next_prompt(&*context.lock()).is_err());
}

#[test]
fn proxy_order_regression_unknown_publication_does_not_block_explicit_or_no_text_input() {
    use crate::proxy_input_requests::{get_proxy_input_requests, upsert_proxy_input_requests};
    let route = serde_json::from_value(json!({
        "kind":"question","childContinuationToken":"unknown-child",
        "requestOwner":{"callId":"parent-call","childSessionId":"child","turnId":"child-turn"}
    }))
    .unwrap();
    let unknown = upsert_proxy_input_requests(
        &pending(),
        &[("child-question".into(), route)],
        "unknown-child",
    );
    assert!(next_prompt_head(&unknown, &BTreeSet::new()).is_err());
    assert!(resolve_pending_input(false, None, None, None, false, &unknown, None).is_ok());
    for answer_text in [None, Some(String::new()), Some("yes".into())] {
        let input = StepInput {
            message: Some("Unrelated parent context".into()),
            input_text: answer_text,
            input_responses: Some(vec![InputResponse {
                request_id: "b".into(),
                option_id: Some("no".into()),
                text: None,
            }]),
            ..Default::default()
        };
        let resolved =
            resolve_pending_input(false, None, None, None, false, &unknown, Some(&input)).unwrap();
        assert!(batches(&resolved.session).unwrap().is_empty());
        assert_eq!(
            get_proxy_input_requests(resolved.session.state.as_ref()).len(),
            1
        );
        let b = resolved
            .resolved_inputs
            .iter()
            .flat_map(|batch| &batch.inputs)
            .find(|item| item.request.request_id == "b")
            .unwrap();
        assert_eq!(
            b.response.as_ref().unwrap().option_id.as_deref(),
            Some("no")
        );
    }
}

/// Plain text, as most channels deliver it: only the message itself names its writer.
fn typed(writer: &str, word: &str) -> StepInput {
    StepInput {
        message: Some(word.into()),
        input_text: None,
        message_source_delivery_id: None,
        session_delivery_carriers: Some(Box::new(adam_protocol::SessionDeliveryCarriers {
            message: Some(adam_protocol::SessionDeliveryCarrier {
                source_event_id: "typed".into(),
                payload_index: 0,
                response_index: None,
                kind: adam_protocol::SessionDeliveryCarrierKind::Message,
            }),
            ..Default::default()
        })),
        ..raw(writer, "unused")
    }
}

#[tokio::test]
async fn a_typed_decision_counts_as_from_the_person_who_wrote_it() {
    let alice = raw("alice", "unused").message_auth.unwrap();
    for (kind, word) in [("tool-approval", "approve"), ("session-limit", "continue")] {
        // The step runs for Alice, who was asked. Bob's words are his, not hers.
        for (writer, accepted) in [("alice", 1), ("bob", 0)] {
            let context = adam_context::share(adam_context::ContextContainer::new());
            context
                .lock()
                .set(&adam_context::keys::AUTH_KEY, alice.clone());
            let decided = adam_context::scoped(context, async {
                let asked = serde_json::from_value(json!({
                    "kind": kind, "requestId": "decision", "prompt": "Go on?",
                    "options": [{"id": word, "label": word}],
                    "action": {"kind": "tool-call", "callId": "decision", "toolName": "gate", "input": {}}
                }))
                .unwrap();
                let session = append_pending_input_batch(
                    &HarnessSession {
                        session_id: "typed-decision".into(),
                        ..Default::default()
                    },
                    None,
                    None,
                    vec![asked],
                    None,
                    Vec::new(),
                );
                let (session, fresh) = prepare_fresh_typed_input(
                    InputTextPolicy::HumanResponses,
                    &session,
                    Some(&typed(writer, word)),
                )
                .unwrap();
                let result =
                    coordinate_approval_delivery(1, &session, fresh.as_ref(), &Default::default())
                        .await
                        .unwrap();
                if kind == "tool-approval" {
                    crate::approval_candidates::get_approval_audit_state(
                        result.session.state.as_ref(),
                    )
                    .settlements
                    .len()
                } else {
                    result
                        .step_input
                        .and_then(|input| input.input_responses)
                        .map_or(0, |responses| responses.len())
                }
            })
            .await;
            assert_eq!(decided, accepted, "{kind} typed by {writer}");
        }
    }
}
