use super::*;
use adam_context::keys::SESSION_ID_KEY;

const INPUT: &str = "REENTRY_PRIVATE_ARGUMENT";
const OUTPUT: &str = "REENTRY_PRIVATE_RESULT";
const ERROR: &str = "REENTRY_PRIVATE_ERROR";

fn diagnostic_directory() -> Option<tempfile::TempDir> {
    let root = std::env::var_os("ADAM_TRACE_REENTRY_DIAGNOSTIC_OUTPUT")?;
    let mut directory = tempfile::Builder::new()
        .prefix("trace-reentry-")
        .tempdir_in(root)
        .unwrap();
    eprintln!(
        "native_trace_reentry_directory={}",
        directory.path().display()
    );
    directory.disable_cleanup(true);
    Some(directory)
}

fn save(directory: &Option<tempfile::TempDir>, name: &str, data: impl AsRef<[u8]>) {
    if let Some(directory) = directory {
        std::fs::write(directory.path().join(name), data).unwrap();
    }
}

async fn reentry_capture(cold: bool, inputs: bool, outputs: bool) {
    let diagnostic = diagnostic_directory();
    let first = create_runtime(context_store_options());
    let context = share(ContextContainer::new());
    context
        .lock()
        .set(&SESSION_ID_KEY, "reentry-session".into());
    let scope = scope_json("reentry-session", "turn-1", Some("public"), false);
    let success = action_key("reentry-session", "turn-1", "success");
    let failed = action_key("reentry-session", "turn-1", "failed");
    let store = ContextAgentTraceStateStore::new();
    let (session, turn, action) = scoped(context.clone(), async {
        publish_turn_started(&first.hooks, "reentry-session", "turn-1", 0, TurnStart::default()).await;
        start_attempt(&first.hooks, &scope).await;
        for (id, key) in [("success", &success), ("failed", &failed)] {
            publish(&first.hooks, json!({"type":"action.started","callId":id,"idempotencyKey":key,"input":{"secret":INPUT},"kind":"tool-call","name":"weather","scope":scope})).await;
            publish(&first.hooks, json!({"type":"tool.call.started","callId":id,"idempotencyKey":format!("tool:{id}"),"input":{"secret":INPUT},"toolName":"weather","scope":scope})).await;
        }
        let session = store.get_session("reentry-session").await.unwrap();
        let turn = store.get_turn("reentry-session", "turn-1").await.unwrap();
        let action = store.get_action(&success).await.unwrap();
        assert!(action.input_attribute.as_ref().unwrap().contains(INPUT));
        let foreign = AgentActionTraceState {
            session_id: "other-session".into(),
            root_session_id: "other-session".into(),
            call_id: "foreign".into(),
            input_attribute: Some("FOREIGN_CONSENTED_ARGUMENT".into()),
            ..action.clone()
        };
        store.set_action("foreign-action", foreign).await;
        store.set_invocation("retained-invocation", AgentInvocationTraceState {
            attempt_index: action.attempt_index, call_id: "retained-child".into(), channel_audience: action.channel_audience,
            kind: adam_tracing::agent_trace_state::AgentInvocationKind::SubagentCall,
            name: "retained-child".into(), parent: action.parent.clone(), parent_action_call_id: action.call_id.clone(),
            record_outputs: Some(true), root_session_id: action.root_session_id.clone(), session_id: action.session_id.clone(),
            span_id: "f".repeat(16), start_time_ms: action.start_time_ms, step_index: action.step_index, turn_id: action.turn_id.clone(),
            terminal: Some(adam_tracing::agent_trace_state::AgentActionTraceTerminalState {
                accepted_at_ms: None, error: Some(json!({"name":"Error","message":ERROR})),
                outcome: adam_instrumentation::lifecycle::InstrumentationActionOutcome::Failed, usage: None,
            }),
        }).await;
        (session, turn, action)
    }).await;
    save(
        &diagnostic,
        "before.json",
        serde_json::to_vec_pretty(&serialize_context(&context.lock()).unwrap()).unwrap(),
    );
    let restored = if cold {
        reload(&context).await
    } else {
        context.clone()
    };
    let replacement = cold.then(|| create_runtime(context_store_options()));
    let runtime = replacement.as_ref().unwrap_or(&first);
    let decision = InstrumentationDecision::Record {
        record_inputs: inputs,
        record_outputs: outputs,
    };
    let incoming = json!({
        "traceId":session.context.trace_id().to_string(),"spanId":session.context.span_id().to_string(),"traceFlags":1,
        "decision":decision,
        "forwardedTracePolicy":{"ceiling":{"recordInputs":inputs,"recordOutputs":outputs},"originAudience":"public"}
    });
    restored.lock().set(
        &SESSION_TRACE_SEED_KEY,
        serde_json::from_value(incoming.clone()).unwrap(),
    );
    scoped(restored.clone(), async {
        let prepared = runtime.prepare_session_trace(session_event("reentry-session", json!({"traceSeed":incoming}))).await;
        assert_eq!(prepared["decision"], json!(decision), "existing preparation must honor the accepted ceiling: cold={cold}, inputs={inputs}, outputs={outputs}");
        let prepared_turn = runtime.prepare_turn_trace(turn_event("reentry-session", "turn-1")).await;
        assert_eq!(prepared_turn["traceId"], turn.context.trace_id().to_string());
        assert_eq!(prepared_turn["spanId"], turn.context.span_id().to_string());
        let retained = store.get_action(&success).await.unwrap();
        assert_eq!(retained.span_id, action.span_id);
        assert_eq!(retained.call_id, action.call_id);
        assert_eq!(retained.parent, action.parent);
        assert_eq!(retained.input_attribute.is_some(), inputs);
        assert_eq!(store.get_action("foreign-action").await.unwrap().input_attribute.as_deref(), Some("FOREIGN_CONSENTED_ARGUMENT"));
        save(&diagnostic, "narrowed.json", serde_json::to_vec_pretty(&serialize_context(&restored.lock()).unwrap()).unwrap());
        let mut wider = incoming.clone();
        wider["decision"] = json!({"action":"record","recordInputs":true,"recordOutputs":true});
        wider["forwardedTracePolicy"]["ceiling"] = json!({"recordInputs":true,"recordOutputs":true});
        restored.lock().set(&SESSION_TRACE_SEED_KEY, serde_json::from_value(wider.clone()).unwrap());
        let prepared = runtime.prepare_session_trace(session_event("reentry-session", json!({"traceSeed":wider}))).await;
        assert_eq!(prepared["decision"], json!(decision), "a later broader seed cannot widen the retained session capture ceiling");
        if cold {
            for id in ["success", "failed"] {
                publish(&runtime.hooks, json!({"type":"tool.call.started","callId":id,"idempotencyKey":format!("tool:{id}"),"input":{"secret":INPUT},"toolName":"weather","scope":scope})).await;
            }
        }
        publish(&runtime.hooks, json!({"type":"tool.call.completed","idempotencyKey":"tool:success","output":{"type":"result","output":{"secret":OUTPUT}},"scope":scope})).await;
        publish(&runtime.hooks, json!({"type":"action.completed","idempotencyKey":success,"outcome":"completed","output":{"type":"result","output":{"secret":OUTPUT}},"scope":scope})).await;
        publish(&runtime.hooks, json!({"type":"tool.call.failed","idempotencyKey":"tool:failed","error":{"name":"Error","message":ERROR,"stack":ERROR},"scope":scope})).await;
        publish(&runtime.hooks, json!({"type":"action.failed","idempotencyKey":failed,"outcome":"failed","error":{"name":"Error","message":ERROR,"stack":ERROR},"errorCode":"NATIVE_FAILURE","scope":scope})).await;
    }).await;
    let spans = runtime.spans();
    let actions = by_name(&spans, "agent.action");
    assert_eq!(actions.len(), 2);
    assert!(
        actions
            .iter()
            .any(|span| span.span_context.span_id().to_string() == action.span_id)
    );
    assert_eq!(by_name(&spans, "execute_tool weather").len(), 2);
    let exported = format!("{spans:?}");
    save(&diagnostic, "exported-spans.txt", &exported);
    assert_eq!(
        exported.contains(INPUT),
        inputs,
        "input capture cold={cold}"
    );
    assert_eq!(
        exported.contains(OUTPUT),
        outputs,
        "result capture cold={cold}"
    );
    assert_eq!(
        exported.contains(ERROR),
        inputs && outputs,
        "error capture cold={cold}"
    );
    let saved = serde_json::to_string(&serialize_context(&restored.lock()).unwrap()).unwrap();
    save(&diagnostic, "after.json", &saved);
    save(&diagnostic, "case.json", serde_json::to_vec_pretty(&json!({"cold":cold,"inputs":inputs,"outputs":outputs,"actionSpanId":action.span_id,"turnSpanId":turn.context.span_id().to_string(),"traceId":turn.context.trace_id().to_string()})).unwrap());
    if !inputs {
        assert!(
            !saved.contains(INPUT),
            "declined arguments must not survive in retained operation state"
        );
    }
    if !outputs {
        assert!(!saved.contains(OUTPUT));
    }
    if !(inputs && outputs) {
        assert!(!saved.contains(ERROR));
    }
    assert!(saved.contains("FOREIGN_CONSENTED_ARGUMENT"));
}

#[tokio::test]
async fn accepted_capture_ceiling_narrows_existing_live_and_cold_turn_operations() {
    for cold in [false, true] {
        for (inputs, outputs) in [(false, false), (false, true), (true, false), (true, true)] {
            reentry_capture(cold, inputs, outputs).await;
        }
    }
}
