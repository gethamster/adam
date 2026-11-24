use super::*;

fn fixtures() -> Value {
    serde_json::from_str(include_str!("../../tests/fixtures/current-history.json")).unwrap()
}
fn differential(name: &str) {
    let fixtures = fixtures();
    let fixture = &fixtures[name];
    let records = fixture["records"].as_array().unwrap();
    let actual = current_history_lines(records, 0);
    let expected = fixture["lines"].as_array().unwrap();
    assert_eq!(actual.len(), expected.len());
    for (position, (actual, expected)) in actual.iter().zip(expected).enumerate() {
        assert_eq!(actual, expected, "{name} slot {position}");
    }
    // Every cursor must reconstruct its prefix; a new reader beginning at the cursor is wrong.
    for from in 0..=records.len() {
        assert_eq!(
            current_history_lines(records, from as u64),
            actual[from..],
            "{name} cursor {from}"
        );
    }
}

#[test]
fn complete_conversation_matches_pinned_eve() {
    differential("KITCHEN_SINK");
}
#[test]
fn cancellation_and_steering_match_pinned_eve() {
    differential("STEER_AND_CANCEL");
}
#[test]
fn unfinished_approval_matches_pinned_eve() {
    differential("PENDING_APPROVAL");
}
#[test]
fn unavailable_attachments_match_pinned_eve() {
    differential("ATTACHMENT");
}

fn event(name: &str, data: Value) -> Value {
    json!({"type":name,"data":data,"meta":{"at":"2026-10-01T00:00:00.000Z"}})
}
fn base() -> Vec<Value> {
    vec![
        event("session.started", json!({})),
        event("turn.started", json!({"turnId":"t"})),
        event("message.received", json!({"turnId":"t","message":"hello"})),
        event(
            "step.started",
            json!({"turnId":"t","stepIndex":0,"modelId":"m"}),
        ),
    ]
}
fn delegate() -> Vec<Value> {
    let mut records = base();
    records.extend([
        event("actions.requested",json!({"turnId":"t","stepIndex":0,"actions":[{"kind":"subagent-call","name":"helper","callId":"parent","input":null}]})),
        event("step.completed",json!({"turnId":"t","stepIndex":0,"finishReason":"tool-calls"})),
        event("task.started",json!({"turnId":"t","callId":"parent","taskId":"task","kind":"agent"})),
        event("agent.started",json!({"callId":"parent","taskId":"task","sessionId":"child"})),
    ]);
    records
}

#[test]
fn relayed_child_approval_cannot_clear_parent_call() {
    let mut records = delegate();
    records.extend([
        event("input.requested",json!({"turnId":"t","callId":"parent","taskId":"task","requests":[{"requestId":"approval","kind":"tool-approval","action":{"callId":"child-call","toolName":"write","input":null}}]})),
        event("input.resolved",json!({"turnId":"t","resolutions":[{"requestId":"approval","outcome":"approved","response":{"optionId":"yes"}}]})),
        event("task.settled",json!({"callId":"parent","taskId":"task","status":"completed","output":null})),
    ]);
    let facts = convert_legacy_events(&records).unwrap();
    let opened = &facts
        .iter()
        .find(|f| f.record.record_type == "interaction.opened")
        .unwrap()
        .record
        .data;
    assert_eq!(opened["subject"], json!({"callId":"parent"}));
    assert_eq!(
        opened["origin"],
        json!({"call":{"callId":"child-call","name":"write","input":null},"interactionId":"approval","sessionId":"child"})
    );
    for fact in facts
        .iter()
        .filter(|f| f.record.record_type == "call.started")
    {
        assert!(fact.record.data.get("clearedBy").is_none());
    }
    assert!(facts.iter().any(|f| f.record.record_type == "call.settled"
        && f.record.data.get("output") == Some(&Value::Null)));
}

#[test]
fn own_approval_clears_only_its_recorded_call() {
    let mut records = base();
    records.extend([
        event("actions.requested",json!({"turnId":"t","stepIndex":0,"actions":[{"callId":"gate","toolName":"write"}]})),
        event("input.requested",json!({"turnId":"t","requests":[{"requestId":"approval","kind":"tool-approval","action":{"callId":"gate"}}]})),
        event("input.resolved",json!({"turnId":"t","resolutions":[{"requestId":"approval","outcome":"approved"}]})),
        event("action.result",json!({"status":"completed","result":{"callId":"gate","output":null}})),
    ]);
    let facts = convert_legacy_events(&records).unwrap();
    let start = &facts
        .iter()
        .find(|f| f.record.record_type == "call.started")
        .unwrap()
        .record
        .data;
    assert_eq!(start["clearedBy"], json!({"interactionId":"approval"}));
    let opened = &facts
        .iter()
        .find(|f| f.record.record_type == "interaction.opened")
        .unwrap()
        .record
        .data;
    assert!(opened.get("origin").is_none());
}

#[test]
fn saved_arrays_preserve_unknown_slots_and_reject_mixed_or_positioned_input() {
    let mut records = base();
    records.push(event("future.unknown", json!({})));
    records.push(event("message.appended", json!({})));
    let facts = convert_legacy_events(&records).unwrap();
    let last = facts.last().unwrap();
    assert_eq!(last.meta.next, Some(6));
    assert_eq!(last.meta.position.line, 3);
    assert!(last.meta.end_of_line);
    assert_eq!(
        current_history_lines(&records, 4),
        vec![
            json!({"$eve":"position","next":5}),
            json!({"$eve":"position","next":6})
        ]
    );
    assert_eq!(
        convert_legacy_events(&records[1..]),
        Err(HistoryConversionError::MissingSessionStart)
    );
    records.push(event("session.started", json!({})));
    assert_eq!(
        convert_legacy_events(&records),
        Err(HistoryConversionError::MixedSessions { position: 6 })
    );
    records.pop();
    records[2]["meta"]["position"] = json!(2);
    assert_eq!(
        convert_legacy_events(&records),
        Err(HistoryConversionError::InvalidSavedEvent { position: 2 })
    );
    records[2] = json!({"at":"a","facts":[]});
    assert_eq!(
        convert_legacy_events(&records),
        Err(HistoryConversionError::InvalidSavedEvent { position: 2 })
    );
}

#[test]
fn current_commits_pass_through_and_keep_unknown_fact_indexes() {
    let line = json!({"at":"a","facts":[{"type":"unknown","data":{}},{"type":"model.requested","data":{"runId":"r","owner":{"turnId":"t"}}},{"type":"call.input","data":{"callId":"c"}}]});
    let mut reader = CurrentHistoryReader::default();
    let stored = reader.read(&line, 17).unwrap();
    assert_eq!(serde_json::to_value(&stored).unwrap(), line);
    let facts = materialize_history_line(&stored, 17);
    assert_eq!(facts.len(), 2);
    assert_eq!(
        facts[0].meta.position,
        SessionFactPosition { line: 17, index: 1 }
    );
    assert!(!facts[0].meta.end_of_line);
    assert!(facts[1].meta.end_of_line);
    assert!(
        crate::materialize_session_line(&stored, 17, "a").is_empty(),
        "receipt subset stays unchanged"
    );
}

#[test]
fn trace_is_structurally_validated_and_execution_identity_is_not_published() {
    let trace = json!({"traceId":"trace","spanId":"span","traceFlags":1});
    let mut records = base();
    records[0]["data"] = json!({"auth":{"principalId":"credential-owner"},"trace":trace,"invocation":{"parentSessionId":"p","parentCallId":"c"}});
    records[1]["data"]["trace"] = trace.clone();
    let facts = convert_legacy_events(&records).unwrap();
    assert_eq!(
        facts[0].record.data,
        json!({"trace":trace,"parent":{"sessionId":"p","callId":"c"}})
    );
    assert_eq!(
        facts
            .iter()
            .find(|f| f.record.record_type == "turn.started")
            .unwrap()
            .record
            .data["trace"],
        trace
    );
    records[1]["data"]["trace"]["traceFlags"] = json!(1.5);
    assert!(
        convert_legacy_events(&records)
            .unwrap()
            .iter()
            .find(|f| f.record.record_type == "turn.started")
            .unwrap()
            .record
            .data
            .get("trace")
            .is_none()
    );
}

#[test]
fn sign_in_and_null_results_remain_recorded_without_granting_credentials() {
    let mut records = base();
    records.extend([
        event("result.completed",json!({"turnId":"t","stepIndex":0.0,"result":null})),
        event("authorization.required",json!({"turnId":"t","attemptId":"auth","name":"drive","principalId":"user","authorization":{"url":"https://example.com/sign-in","userCode":"DISPLAY"}})),
        event("authorization.completed",json!({"attemptId":"auth","outcome":"timed-out","reason":"expired"})),
        event("turn.completed",json!({"turnId":"t"})),
    ]);
    let facts = convert_legacy_events(&records).unwrap();
    assert!(
        facts
            .iter()
            .any(|f| f.record.record_type == "content.completed"
                && f.record.data.get("value") == Some(&Value::Null))
    );
    let ended = &facts
        .iter()
        .find(|f| f.record.record_type == "interaction.settled")
        .unwrap()
        .record
        .data;
    assert_eq!(ended["outcome"], "expired");
    assert_eq!(ended["reason"], "expired");
}

#[test]
fn a_later_serving_call_keeps_the_recorded_task_child_origin() {
    let mut records = delegate();
    records.extend([
        event("turn.completed", json!({"turnId":"t"})),
        event("turn.started", json!({"turnId":"next"})),
        event("message.received", json!({"turnId":"next","message":"continue"})),
        event("step.started", json!({"turnId":"next","stepIndex":0})),
        event("actions.requested", json!({"turnId":"next","stepIndex":0,"actions":[{"callId":"continued","kind":"subagent-call","name":"helper"}]})),
        event("step.completed", json!({"turnId":"next","stepIndex":0,"finishReason":"tool-calls"})),
        event("task.started", json!({"turnId":"next","taskId":"task","callId":"continued","kind":"agent"})),
        event("input.requested", json!({"turnId":"next","callId":"continued","requests":[{"kind":"question","requestId":"child-question","action":{"callId":"child-ask","toolName":"ask_question","input":{"question":"Which?"}}}]})),
    ]);
    let facts = convert_legacy_events(&records).unwrap();
    let question = &facts
        .iter()
        .find(|f| f.record.record_type == "interaction.opened")
        .unwrap()
        .record
        .data;
    assert_eq!(question["subject"], json!({"callId":"continued"}));
    assert_eq!(
        question["origin"],
        json!({"call":{"callId":"child-ask","name":"ask_question","input":{"question":"Which?"}},"interactionId":"child-question","sessionId":"child"})
    );
}

#[test]
fn recorded_stranded_reset_closes_pending_work_with_its_recorded_cause() {
    let mut records = base();
    records.push(event(
        "session.failed",
        json!({"code":"session_stranded","message":"retired","details":{"trigger":"reset"}}),
    ));
    let facts = convert_legacy_events(&records).unwrap();
    assert!(
        facts.iter().any(|f| f.record.record_type == "model.settled"
            && f.record.data["outcome"] == "interrupted")
    );
    assert!(
        facts
            .iter()
            .any(|f| f.record.record_type == "turn.settled"
                && f.record.data["outcome"] == "cancelled")
    );
    let ended = &facts
        .iter()
        .find(|f| f.record.record_type == "session.ended")
        .unwrap()
        .record
        .data;
    assert_eq!(ended["cause"], json!({"deliveryId":"v26_4"}));
    assert_eq!(ended["error"]["code"], "session_stranded");
    assert!(
        !facts
            .iter()
            .any(|f| f.record.record_type == "turn.started" && f.record.data["turnId"] != "t")
    );
}
