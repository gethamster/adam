//! The real approval boundary must introduce a call before it can begin effects.
use super::*;

pub(super) async fn facts(runtime: &Arc<SessionRuntime>, id: &str) -> Vec<Value> {
    let tail = runtime.get_session_line_tail(id).await.unwrap();
    let mut reader = runtime
        .get_session_lines(id, Default::default())
        .await
        .unwrap();
    let mut facts = Vec::new();
    for _ in 0..=tail {
        let line: Value = serde_json::from_slice(&reader.next().await.unwrap().unwrap()).unwrap();
        facts.extend(line["facts"].as_array().unwrap().iter().cloned());
    }
    facts
}

pub(super) async fn check(audit: Arc<Audit>, gates: Arc<Gates>) {
    audit.models.store(0, Ordering::SeqCst);
    audit.effects.lock().unwrap().clear();
    audit.policies.lock().unwrap().clear();
    audit.requests.lock().unwrap().clear();
    gates.block_model.store(false, Ordering::SeqCst);
    gates.block_hook.store(false, Ordering::SeqCst);
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("current-call.sqlite");
    let fixture = Fixture::open(&database).await;
    let accepted = fixture
        .runtime
        .create_delivery(RunInput {
            continuation_token: Some("http:current-call-lifecycle".into()),
            capabilities: Some(SessionCapabilities {
                request_input: Some(true),
            }),
            ..RunInput::new(
                ChannelAdapter::bare("http"),
                Some(actor("alice")),
                RunInputMessage {
                    message: Some(UserContent::text("Start protected work")),
                    ..Default::default()
                },
                RunMode::Conversation,
            )
        })
        .await
        .unwrap();
    let id = accepted.receipt.session_id;
    drive(fixture.engine.clone(), id.clone()).await;
    let request = prompt(&fixture.events(&id).await);
    assert_untouched(&audit);
    let before = facts(&fixture.runtime, &id).await;
    let calls: Vec<_> = before
        .iter()
        .filter(|f| f["type"] == "call.requested")
        .collect();
    assert_eq!(
        calls.len(),
        1,
        "an actual pending tool call must be introduced; types={:?}",
        before.iter().map(|f| &f["type"]).collect::<Vec<_>>()
    );
    assert_eq!(calls[0]["data"]["callId"], "call-guarded");
    let run = calls[0]["data"]["owner"]["runId"].as_str().unwrap();
    assert!(
        before
            .iter()
            .any(|f| f["type"] == "model.requested" && f["data"]["runId"] == run)
    );
    assert!(
        !before.iter().any(|f| f["type"] == "call.started"),
        "approval-pending work has not cleared execution"
    );
    fixture.close().await;
    let fixture = Fixture::open(&database).await;
    assert_eq!(facts(&fixture.runtime, &id).await, before);
    *audit.effect_history.lock().unwrap() = Some((Arc::downgrade(&fixture.runtime), id.clone()));
    let deciding = fixture
        .send(
            &id,
            "bob",
            "current-call-decides",
            DeliverPayload {
                input_responses: Some(vec![InputResponse {
                    request_id: request,
                    option_id: Some("approve".into()),
                    text: None,
                }]),
                ..Default::default()
            },
        )
        .await;
    drive(fixture.engine.clone(), id.clone()).await;
    assert_decision(&audit, &fixture.events(&id).await, "bob", Some(&deciding));
    let at_effect = audit.current_at_effect.lock().unwrap().clone();
    assert_eq!(
        at_effect
            .iter()
            .filter(|f| f["type"] == "call.started" && f["data"]["callId"] == "call-guarded")
            .count(),
        1,
        "the start must commit before the actual tool effect"
    );
    let after = facts(&fixture.runtime, &id).await;
    assert_eq!(
        after
            .iter()
            .filter(|f| f["type"] == "call.requested" && f["data"]["callId"] == "call-guarded")
            .count(),
        1
    );
    assert_eq!(
        after
            .iter()
            .filter(|f| f["type"] == "call.started" && f["data"]["callId"] == "call-guarded")
            .count(),
        1
    );
    assert_eq!(
        after
            .iter()
            .filter(|f| f["type"] == "call.settled"
                && f["data"]["callId"] == "call-guarded"
                && f["data"]["outcome"] == "completed")
            .count(),
        1
    );
    let started = after.iter().find(|f| f["type"] == "call.started").unwrap();
    let interaction = started["data"]["clearedBy"]["interactionId"]
        .as_str()
        .unwrap();
    assert_eq!(
        at_effect
            .iter()
            .filter(|f| f["type"] == "interaction.settled"
                && f["data"]["interactionId"] == interaction
                && f["data"]["outcome"] == "approved")
            .count(),
        1,
        "clearance and start must commit before effect"
    );
    *audit.effect_history.lock().unwrap() = None;
    fixture.close().await;
    declined(audit, gates).await;
}

async fn declined(audit: Arc<Audit>, gates: Arc<Gates>) {
    let mut artifacts = adam_runtime::runtime_session::read_bundled_compiled_artifacts().unwrap();
    Arc::make_mut(&mut artifacts.manifest)
        .node
        .config
        .experimental = Some(
        adam_compiler::manifest::CompiledAgentExperimentalDefinition {
            workflow: Some(adam_compiler::manifest::CompiledAgentWorkflowDefinition {
                retention: Some(adam_definitions::agent::WorkflowRetention::Default),
                ..Default::default()
            }),
        },
    );
    adam_runtime::runtime_session::with_bundled_compiled_artifacts(
        artifacts,
        Some("retained-declined-current-call"),
        Box::pin(declined_inner(audit, gates)),
    )
    .await;
}
async fn declined_inner(audit: Arc<Audit>, gates: Arc<Gates>) {
    audit.models.store(0, Ordering::SeqCst);
    audit.effects.lock().unwrap().clear();
    audit.policies.lock().unwrap().clear();
    audit.requests.lock().unwrap().clear();
    gates.block_model.store(false, Ordering::SeqCst);
    gates.block_hook.store(false, Ordering::SeqCst);
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("declined-current-call.sqlite");
    let fixture = Fixture::open(&database).await;
    let accepted = fixture
        .runtime
        .create_delivery(RunInput {
            continuation_token: Some("http:declined-current-call".into()),
            capabilities: Some(SessionCapabilities {
                request_input: Some(true),
            }),
            ..RunInput::new(
                ChannelAdapter::bare("http"),
                Some(actor("alice")),
                RunInputMessage {
                    message: Some(UserContent::text("Start protected work")),
                    ..Default::default()
                },
                RunMode::Conversation,
            )
        })
        .await
        .unwrap();
    let id = accepted.receipt.session_id;
    let outcome = Box::pin(fixture.engine.drive(&id)).await.unwrap();
    assert!(
        matches!(outcome, ExecutionOutcome::Parked { .. }),
        "{outcome:?}: {:?}",
        fixture
            .engine
            .store()
            .list_steps(&id)
            .await
            .map(|steps| steps
                .into_iter()
                .filter_map(|s| s.error.map(|error| (s.step_name, error)))
                .collect::<Vec<_>>())
    );
    let request = prompt(&fixture.events(&id).await);
    let before = facts(&fixture.runtime, &id).await;
    fixture.close().await;
    let fixture = Fixture::open(&database).await;
    assert_eq!(facts(&fixture.runtime, &id).await, before);
    fixture
        .send(
            &id,
            "bob",
            "declined-current-call-answer",
            DeliverPayload {
                input_responses: Some(vec![InputResponse {
                    request_id: request.clone(),
                    option_id: Some("deny".into()),
                    text: Some("  keep the exact denial note  ".into()),
                }]),
                ..Default::default()
            },
        )
        .await;
    let outcome = Box::pin(fixture.engine.drive(&id)).await.unwrap();
    assert!(
        matches!(outcome, ExecutionOutcome::Parked { .. }),
        "{outcome:?}: {:?}",
        fixture
            .engine
            .store()
            .list_steps(&id)
            .await
            .map(|steps| steps
                .into_iter()
                .filter_map(|s| s.error.map(|error| (s.step_name, error)))
                .collect::<Vec<_>>())
    );
    assert!(
        audit.effects.lock().unwrap().is_empty(),
        "declined work cannot execute"
    );
    let after = facts(&fixture.runtime, &id).await;
    assert!(!after.iter().any(|f| f["type"] == "call.started"));
    let ended: Vec<_> = after
        .iter()
        .filter(|f| f["type"] == "call.settled")
        .collect();
    assert_eq!(ended.len(), 1, "{after:?}");
    assert_eq!(ended[0]["data"]["outcome"], "rejected");
    fixture.close().await;
    let fixture = Fixture::open(&database).await;
    assert_eq!(
        facts(&fixture.runtime, &id).await,
        after,
        "rejected call facts survive a second cold reopen"
    );
    fixture
        .send(
            &id,
            "bob",
            "declined-current-call-answer",
            DeliverPayload {
                input_responses: Some(vec![InputResponse {
                    request_id: request,
                    option_id: Some("deny".into()),
                    text: Some("  keep the exact denial note  ".into()),
                }]),
                ..Default::default()
            },
        )
        .await;
    drive(fixture.engine.clone(), id.clone()).await;
    assert_eq!(
        facts(&fixture.runtime, &id).await,
        after,
        "a repeated declined delivery cannot add lifecycle effects"
    );
    assert!(audit.effects.lock().unwrap().is_empty());

    fixture.close().await;
}
