use super::*;

fn recorded(run: &str, operation: &str, token: &str) -> Event {
    Event {
        event_id: "event".into(),
        slot: 1,
        run_id: run.into(),
        correlation_id: Some(operation.into()),
        created_at: chrono::DateTime::from_timestamp(0, 0).unwrap(),
        resume_id: None,
        spec_version: SPEC_VERSION,
        data: EventData::HookCreated {
            token: token.into(),
            purpose: Some(HookPurpose::RemoteReply),
            metadata: None,
            is_system: false,
            is_webhook: false,
            token_retention_until: None,
        },
    }
}

#[test]
fn callback_hook_replay_keeps_exact_current_run_and_operation_tokens() {
    let first = recorded("run", "hook-run-1", "private-first");
    let second = recorded("run", "hook-run-2", "private-second");
    let tokens = recorded_hook_tokens("run", &[first.clone(), first, second]).unwrap();
    assert_eq!(tokens.len(), 2);
    assert_eq!(tokens["hook-run-1"], "private-first");
    assert_eq!(tokens["hook-run-2"], "private-second");
}

#[test]
fn callback_hook_replay_refuses_conflicting_or_foreign_capabilities() {
    for events in [
        vec![
            recorded("run", "hook-run-1", "first"),
            recorded("run", "hook-run-1", "replacement"),
        ],
        vec![recorded("foreign", "hook-run-1", "private")],
    ] {
        let error = recorded_hook_tokens("run", &events)
            .unwrap_err()
            .to_string();
        assert!(!error.contains("private") && !error.contains("replacement"));
    }
}

#[test]
fn callback_hook_purpose_is_closed_and_absent_wire_remains_unchanged() {
    let mut event = recorded("run", "hook-run-1", "private");
    let EventData::HookCreated { purpose, .. } = &mut event.data else {
        unreachable!()
    };
    *purpose = None;
    let mut wire = serde_json::to_value(&event).unwrap();
    assert!(wire.get("purpose").is_none());
    wire["purpose"] = serde_json::json!("unknown-purpose");
    assert!(serde_json::from_value::<Event>(wire).is_err());

    let received = EventData::HookReceived {
        token: Some("ordinary-token".into()),
        expected_purpose: None,
        payload: serde_json::json!("message"),
    };
    let wire = serde_json::to_value(&received).unwrap();
    assert!(wire.get("expectedPurpose").is_none());
    assert_eq!(serde_json::from_value::<EventData>(wire).unwrap(), received);
}
