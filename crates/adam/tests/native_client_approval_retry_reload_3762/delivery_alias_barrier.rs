//! Holds one real completed model callback before its native turn step can finish.
use super::super::*;

pub(super) fn hold_completed_alias_turn(
    app: TestApp,
    observed: Arc<Observations>,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Semaphore>,
    captured: Arc<Mutex<Option<adam_protocol::StreamEventBody>>>,
) -> TestApp {
    let mut definition = app
        .tools
        .iter()
        .find(|(name, _)| name == TOOL)
        .unwrap()
        .1
        .as_ref()
        .clone();
    let Some(Approval::Configured { response, .. }) = &mut definition.approval else {
        unreachable!()
    };
    let policy = observed.clone();
    *response = Some(Arc::new(move |ctx| {
        let observed = policy.clone();
        Box::pin(async move {
            assert_eq!(ctx.request.tool_name, TOOL);
            assert_eq!(
                ctx.session.initiator.as_ref().unwrap().principal_id,
                "alice"
            );
            observed.policies.lock().unwrap().push(PolicyObservation {
                request: ctx.request.request_id.clone(),
                call: ctx.request.call_id.clone(),
                requester: ctx
                    .request
                    .principal
                    .as_ref()
                    .map(|auth| auth.principal_id.clone()),
                responder: ctx.responder.principal_id.clone(),
                decision: ctx.response.decision,
            });
            Ok(
                if ctx.responder.principal_id == "alice"
                    && ctx.response.decision == ApprovalResponseKind::Approve
                {
                    ApprovalResponseDecision::Allowed
                } else {
                    ApprovalResponseDecision::Rejected {
                        reason: "Only Alice approves this fixture.".into(),
                    }
                },
            )
        })
    }));
    let tools = app
        .tools
        .iter()
        .filter(|(name, _)| name != TOOL)
        .cloned()
        .collect();
    let app = TestApp { tools, ..app }.with_tool(TOOL, definition);
    let agent = adam_definitions::agent::AgentDefinition {
        experimental: Some(adam_definitions::agent::Experimental {
            workflow: Some(adam_definitions::agent::WorkflowConfig {
                retention: Some(adam_definitions::agent::WorkflowRetention::Default),
                ..Default::default()
            }),
        }),
        ..adam_definitions::agent::AgentDefinition::new(app.model.clone())
    };
    let once = std::sync::atomic::AtomicBool::new(false);
    let hook = Arc::new(adam_definitions::hook::HookDefinition {
        events: std::collections::BTreeMap::from([(
            adam_definitions::hook::HookEventKey::Event("step.completed"),
            Arc::new(
                move |event: adam_protocol::StreamEvent,
                      _ctx: adam_definitions::hook::HookContext| {
                    let finished = matches!(&event.body,
                        adam_protocol::StreamEventBody::StepCompleted(data)
                        if data.finish_reason == adam_protocol::AssistantStepFinishReason::Stop);
                    let hold = finished
                        && observed.effects.load(Ordering::SeqCst) == 1
                        && !once.swap(true, Ordering::SeqCst);
                    let (entered, release, captured) =
                        (entered.clone(), release.clone(), captured.clone());
                    Box::pin(async move {
                        assert!(matches!(
                            event.body,
                            adam_protocol::StreamEventBody::StepCompleted(_)
                        ));
                        if hold {
                            *captured.lock().unwrap() = Some(event.body.clone());
                            entered.notify_one();
                            release.acquire().await.unwrap().forget();
                        }
                        Ok(())
                    })
                        as adam_definitions::BoxFuture<
                            'static,
                            Result<(), adam_definitions::BoxError>,
                        >
                },
            ) as adam_definitions::hook::HookHandler,
        )]),
    });
    app.with_agent(agent).with_module(
        adam_compiler::source_graph::ProgrammaticAgentModule::default_export(
            "hooks/alias_completion_barrier.rs",
            move || Ok(adam_definitions::Export::Hook(hook.clone())),
        ),
    )
}

/// Finds the actual publication that is synchronously inside the held authored callback.
pub(super) async fn held_callback_producer(
    fixture: &Fixture,
    session_id: &str,
    logical_owner: &str,
    callback: &adam_protocol::StreamEventBody,
) -> String {
    use adam_workflow::{
        WorldStore,
        store::{PUBLICATION_RECEIPTS_STREAM, SessionJournalRecord},
    };
    let chunks = fixture
        .database
        .stream_chunks(session_id, PUBLICATION_RECEIPTS_STREAM, 0, 1000)
        .await
        .unwrap();
    let mut matches = Vec::new();
    for (index, bytes) in chunks.chunks.iter().enumerate() {
        let SessionJournalRecord::Publication(record) =
            SessionJournalRecord::decode(bytes, index as u64).unwrap()
        else {
            continue;
        };
        let binding: Value = serde_json::from_slice(&record.binding).unwrap();
        if binding["detail"]["kind"] != "normalized"
            || binding["detail"]["owner_turn"] != logical_owner
        {
            continue;
        }
        let event: adam_protocol::StreamEvent =
            serde_json::from_value(binding["detail"]["event"].clone()).unwrap();
        if &event.body != callback {
            continue;
        }
        assert_eq!(binding["run_id"], session_id);
        assert_eq!(binding["publisher_step_id"], record.key.step_id);
        assert_eq!(record.receipt.key, record.key);
        let producer = fixture
            .database
            .get_step(session_id, &record.key.step_id)
            .await
            .unwrap();
        assert_eq!(producer.run_id, session_id);
        assert_eq!(producer.step_name, "turnStep");
        assert_eq!(Some(producer.attempt), record.key.attempt);
        assert_eq!(producer.attempt, record.receipt.committed_attempt);
        assert_eq!(producer.input, binding["original_input"]);
        matches.push(record.key.step_id);
    }
    assert_eq!(
        matches.len(),
        1,
        "the held actual Stop callback has one matching native publication"
    );
    matches.pop().unwrap()
}
