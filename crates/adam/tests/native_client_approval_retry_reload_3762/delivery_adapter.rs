//! Real custom adapter mappings retain native answer origin; map data never grants approval.

use super::*;
use adam_channel::adapter::{
    AdapterBehavior, AdapterDelivery, ChannelAdapter, DeliveryInputIndices, default_deliver_result,
};
use adam_channel::adapter_context::AdapterContext;
use adam_protocol::DeliverPayload;

const SECOND_CALL: &str = "call-native-delivery-second";
const FOREIGN_CALLS: [&str; 2] = [
    "call-native-delivery-foreign-first",
    "call-native-delivery-foreign-second",
];
const FOREIGN_MESSAGE: &str = "Prepare two actual foreign approvals.";

#[derive(Clone, Default)]
enum Mapping {
    #[default]
    Identity,
    Reverse,
    KeepSecond,
    Foreign(InputResponse),
    Unmapped,
}
#[derive(Default)]
struct AdapterState {
    mapping: Mutex<Mapping>,
    observations: Mutex<Vec<Value>>,
    executed_calls: Mutex<Vec<String>>,
    fail_compaction_hook: std::sync::atomic::AtomicBool,
    compaction_callbacks: Mutex<Vec<adam_protocol::StreamEvent>>,
    summary_calls: AtomicUsize,
    summary_requests: Mutex<Vec<Value>>,
}
struct AnswerAdapter(Arc<AdapterState>);
impl AdapterBehavior for AnswerAdapter {
    fn has_deliver(&self) -> bool {
        true
    }
    fn deliver_with_source_indices<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        _ctx: &'a AdapterContext,
    ) -> adam_channel::BoxFuture<'a, Result<AdapterDelivery, adam_channel::BoxError>> {
        Box::pin(async move {
            let mut input = default_deliver_result(payload);
            let originals = payload.input_responses.clone().unwrap_or_default();
            let mapping = self.0.mapping.lock().unwrap().clone();
            let mut indices: Vec<_> = (0..originals.len()).map(Some).collect();
            if !originals.is_empty() {
                let projected = match mapping {
                    Mapping::Identity => originals.clone(),
                    Mapping::Reverse => {
                        indices.reverse();
                        originals.iter().rev().cloned().collect()
                    }
                    Mapping::KeepSecond => {
                        assert_eq!(
                            originals.len(),
                            2,
                            "drop fixture carries two actual native answers"
                        );
                        indices = vec![Some(1)];
                        vec![originals[1].clone()]
                    }
                    Mapping::Foreign(answer) => {
                        indices = vec![Some(0)];
                        vec![answer]
                    }
                    Mapping::Unmapped => {
                        indices = vec![None; originals.len()];
                        originals.clone()
                    }
                };
                input.as_mut().expect("answer input").input_responses = Some(projected.clone());
                let record =
                    json!({"original":originals,"projected":projected,"sourceIndices":indices});
                eprintln!("native_custom_adapter_mapping={record}");
                self.0.observations.lock().unwrap().push(record);
            }
            Ok(AdapterDelivery {
                input,
                source_indices: Some(DeliveryInputIndices {
                    message: payload.message.is_some(),
                    input_responses: indices,
                }),
            })
        })
    }
}

async fn fixture(state: Arc<AdapterState>) -> Fixture {
    let adapter = ChannelAdapter::new(
        "native-delivery-source-fixture",
        None,
        Arc::new(AnswerAdapter(state.clone())),
    );
    let declared_adapter = adapter.clone();
    let fixture = Fixture::start_with_routes_and_adapter(
        move |app, observed| {
            let mut app = configure_delivery_app(app, observed.clone(), None);
            let original = app
                .tools
                .iter()
                .find(|(name, _)| name == TOOL)
                .unwrap()
                .1
                .clone();
            let calls = state.clone();
            let effects = observed.clone();
            let mut tool = ToolDefinition::new(
                original.description.clone(),
                original.input_schema.clone(),
                Arc::new(move |input, ctx| {
                    let calls = calls.clone();
                    let effects = effects.clone();
                    Box::pin(async move {
                        assert_eq!(input, json!({"service":"api"}));
                        calls
                            .executed_calls
                            .lock()
                            .unwrap()
                            .push(ctx.call_id().to_string());
                        effects.effects.fetch_add(1, Ordering::SeqCst);
                        Ok(ToolOutcome::Value(json!({"changed":"api"})))
                    })
                }),
            );
            tool.approval = original.approval.clone();
            let tools = app
                .tools
                .into_iter()
                .filter(|(name, _)| name != TOOL)
                .collect();
            app = TestApp { tools, ..app }.with_tool(TOOL, tool);
            let hook_state = state.clone();
            let hook = Arc::new(adam_definitions::hook::HookDefinition {
                events: std::collections::BTreeMap::from([(
                    adam_definitions::hook::HookEventKey::Event("compaction.completed"),
                    Arc::new(move |event: adam_protocol::StreamEvent, _ctx: adam_definitions::hook::HookContext| {
                        let state = hook_state.clone();
                        Box::pin(async move {
                            state.compaction_callbacks.lock().unwrap().push(event);
                            if state.fail_compaction_hook.swap(false, Ordering::SeqCst) {
                                return Err(Box::new(std::io::Error::other("fixture compaction completed callback failed")) as adam_definitions::BoxError);
                            }
                            Ok(())
                        }) as adam_definitions::BoxFuture<'static, Result<(), adam_definitions::BoxError>>
                    }) as adam_definitions::hook::HookHandler,
                )]),
            });
            app = app.with_module(adam_compiler::source_graph::ProgrammaticAgentModule::default_export(
                "hooks/delivery_compaction_fault.rs", move || Ok(adam_definitions::Export::Hook(hook.clone())),
            ));
            let summary_state = state.clone();
            let model = MockModel::respond(move |request| {
                observed.models.fetch_add(1, Ordering::SeqCst);
                if request.messages.iter().any(|message| message.role == "system" && message.text.contains("CONTEXT CHECKPOINT COMPACTION")) {
                    summary_state.summary_calls.fetch_add(1, Ordering::SeqCst);
                    summary_state.summary_requests.lock().unwrap().push(json!({
                        "messages": request.messages.iter().map(|message| json!({"role":message.role,"text":message.text})).collect::<Vec<_>>(),
                        "inputTokens":17,"outputTokens":5,
                    }));
                    return MockModelResponse { text:Some("Actual paid compaction checkpoint.".into()),
                        usage:Some(adam_model::mock::MockModelUsage { input_tokens:Some(17),output_tokens:Some(5) }),
                        ..Default::default() };
                }
                if request
                    .tool_results
                    .iter()
                    .any(|result| result.name == TOOL)
                {
                    MockModelResponse::from("CHANGE-SETTLED")
                } else {
                    MockModelResponse {
                        tool_calls: (if request.messages.iter().any(|message| message.role == "user" && message.text == FOREIGN_MESSAGE) {
                            FOREIGN_CALLS
                        } else {
                            [CALL, SECOND_CALL]
                        })
                            .into_iter()
                            .map(|call| MockModelToolCall {
                                name: TOOL.into(),
                                input: Some(json!({"service":"api"})),
                                id: Some(call.into()),
                            })
                            .collect(),
                        ..Default::default()
                    }
                }
            });
            let original = routes(true)[0].definition.as_ref().unwrap().clone();
            let authored = Arc::new(adam_channel::compiled_channel::CompiledChannel::new(
                original.routes.clone(),
                declared_adapter.clone(),
                original.cors.clone(),
                original.receive.clone(),
                original.turn_policy,
            ));
            app.with_model(Arc::new(model) as SharedModel).with_module(
                adam_compiler::source_graph::ProgrammaticAgentModule::default_export(
                    "channels/native-delivery-fixture.rs",
                    move || Ok(adam_definitions::Export::Channel(authored.clone())),
                ),
            )
        },
        true,
        Some(tempfile::tempdir().unwrap()),
        Some(adapter),
    )
    .await;
    let bundle = fixture.runtime.as_ref().unwrap().bundle().await;
    let resolved_kind = "channel:native-delivery-fixture";
    assert!(
        bundle
            .adapter_registry
            .adapters_by_kind
            .contains_key(resolved_kind)
    );
    assert!(bundle.all_channels().iter().any(|channel| {
        channel.method.as_str() == "POST"
            && channel.url_path == adam_protocol::routes::EVE_SESSION_ROUTE_PATH
            && channel.logical_path == "channels/native-delivery-fixture.rs"
            && channel
                .adapter
                .as_ref()
                .is_some_and(|adapter| adapter.kind == resolved_kind)
    }));
    fixture
}

async fn pending(fixture: &Fixture) -> (Client, adam_client::DeliverySession, Vec<String>) {
    pending_with_calls(
        fixture,
        "Prepare two actual approvals.",
        [CALL, SECOND_CALL],
    )
    .await
}

async fn pending_with_calls(
    fixture: &Fixture,
    message: &str,
    calls: [&str; 2],
) -> (Client, adam_client::DeliverySession, Vec<String>) {
    let alice = client(fixture, Some("alice"));
    let (delivery, session) = bounded(
        alice
            .delivery_sessions()
            .create(message.into(), DeliverySendOptions::default()),
    )
    .await
    .unwrap();
    let waiting = result(&delivery).await;
    assert_eq!(waiting.outcome, DeliveryOutcome::AwaitingInput);
    owner_is_alice(fixture, session.id()).await;
    let stream = facts(&delivery).await;
    let ids = calls
        .iter()
        .map(|call| {
            stream
                .iter()
                .find(|fact| {
                    fact.record.record_type == "interaction.opened"
                        && fact.record.data["subject"]["callId"] == *call
                })
                .expect("actual native approval for each model tool call")
                .record
                .data["interactionId"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    (alice, session, ids)
}
async fn respond(session: &adam_client::DeliverySession, ids: &[String], key: &str) -> Delivery {
    bounded(
        session.respond(
            ids.iter()
                .map(|id| DeliveryAnswer {
                    interaction_id: id.clone(),
                    option_id: Some("approve".into()),
                    text: None,
                })
                .collect(),
            DeliveryRespondOptions {
                command: command(key),
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap()
}
fn calls(state: &AdapterState) -> Vec<String> {
    let mut calls = state.executed_calls.lock().unwrap().clone();
    calls.sort();
    calls
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn custom_adapter_reorders_and_drops_real_answers_without_stealing_native_approval() {
    for reverse in [true, false] {
        let state = Arc::new(AdapterState::default());
        let fixture = fixture(state.clone()).await;
        let (alice, session, ids) = pending(&fixture).await;
        *state.mapping.lock().unwrap() = if reverse {
            Mapping::Reverse
        } else {
            Mapping::KeepSecond
        };
        let adapted = respond(&session, &ids, "mapped-actual-answers").await;
        let adapted_result = result(&adapted).await;
        let log = state.observations.lock().unwrap().last().unwrap().clone();
        assert_eq!(
            log["original"],
            serde_json::to_value(
                ids.iter()
                    .flat_map(|id| response(id, "approve"))
                    .collect::<Vec<_>>()
            )
            .unwrap()
        );
        if reverse {
            assert_eq!(log["sourceIndices"], json!([1, 0]));
            assert_eq!(log["projected"][0], log["original"][1]);
            assert_eq!(log["projected"][1], log["original"][0]);
            assert_eq!(adapted_result.outcome, DeliveryOutcome::Handled);
            assert_eq!(adapted_result.reply.as_deref(), Some("CHANGE-SETTLED"));
        } else {
            assert_eq!(log["sourceIndices"], json!([1]));
            assert_eq!(log["projected"], json!([log["original"][1].clone()]));
            assert_eq!(adapted_result.outcome, DeliveryOutcome::AwaitingInput);
            let policy = fixture.observed.policies.lock().unwrap().clone();
            assert_eq!(
                policy
                    .iter()
                    .map(|entry| entry.request.as_str())
                    .collect::<Vec<_>>(),
                vec![ids[1].as_str()]
            );
            assert!(
                !calls(&state).iter().any(|call| call == CALL),
                "dropped first answer never authorizes its native tool"
            );
            assert!(
                adapted_result
                    .interactions
                    .iter()
                    .any(|entry| entry.interaction_id == ids[0])
            );
            *state.mapping.lock().unwrap() = Mapping::Identity;
            let remaining = respond(&session, &ids[..1], "explicit-remaining-answer").await;
            let final_result = result(&remaining).await;
            assert_eq!(final_result.outcome, DeliveryOutcome::Handled);
            assert_eq!(final_result.reply.as_deref(), Some("CHANGE-SETTLED"));
        }
        assert_eq!(
            calls(&state),
            vec![CALL.to_string(), SECOND_CALL.to_string()]
        );
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 2);
        let policy = fixture.observed.policies.lock().unwrap().clone();
        assert_eq!(policy.len(), ids.len());
        for id in &ids {
            assert_eq!(
                policy
                    .iter()
                    .filter(|entry| entry.request == *id && entry.responder == "alice")
                    .count(),
                1
            );
        }
        let ended = bounded(session.end(None, command("end-mapped-adapter")))
            .await
            .unwrap();
        assert!(result(&ended).await.session_ended);
        terminal(&fixture, session.id()).await;
        assert_terminal_source(&fixture, session.id(), EventType::RunCompleted).await;
        drop((adapted, ended, session, alice));
        fixture.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn custom_adapter_foreign_or_unmapped_answer_cannot_reach_policy_or_tool_effects() {
    for foreign in [true, false] {
        let state = Arc::new(AdapterState::default());
        let fixture = fixture(state.clone()).await;
        let (alice, session, ids) = pending(&fixture).await;
        let (other_alice, other, other_ids) =
            pending_with_calls(&fixture, FOREIGN_MESSAGE, FOREIGN_CALLS).await;
        assert_ne!(session.id(), other.id());
        assert_ne!(
            ids[0], other_ids[0],
            "foreign answer identity comes from another actual native Session"
        );
        *state.mapping.lock().unwrap() = if foreign {
            Mapping::Foreign(response(&other_ids[0], "approve").remove(0))
        } else {
            Mapping::Unmapped
        };
        let baseline = fixture.observed.models.load(Ordering::SeqCst);
        let rejected = respond(&session, &ids[..1], "invalid-native-mapping").await;
        let outcome = result(&rejected).await;
        assert!(matches!(
            outcome.outcome,
            DeliveryOutcome::Refused | DeliveryOutcome::Failed
        ));
        assert_eq!(outcome.status, RequestStatus::Failed);
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), baseline);
        assert!(
            fixture.observed.policies.lock().unwrap().is_empty(),
            "mapping data never reaches authorization as a native answer"
        );
        assert!(calls(&state).is_empty());
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
        let log = state.observations.lock().unwrap().last().unwrap().clone();
        if foreign {
            assert_eq!(log["sourceIndices"], json!([0]));
            assert_ne!(log["projected"][0], log["original"][0]);
            assert_eq!(log["projected"][0]["requestId"], other_ids[0]);
        } else {
            assert_eq!(log["sourceIndices"], json!([null]));
        }
        terminal(&fixture, session.id()).await;
        assert_terminal_source(&fixture, session.id(), EventType::RunFailed).await;
        evidence(&fixture, session.id(), "refused-custom-native-mapping").await;
        assert!(
            other.delivery(rejected.receipt().clone()).is_err(),
            "a refused carrier remains pinned to its actual Session"
        );
        drop((rejected, session, other, alice, other_alice));
        fixture.close().await;
    }
}

fn raw_lifetime_usage(events: &[Event]) -> Value {
    events.iter().rev().find_map(|event| match &event.data {
        EventData::StepCompleted { result,.. } => {
            let totals = &result["sessionState"]["snapshot"]["session"]["state"]["eve.harness.turnUsage"]["session"];
            totals.is_object().then(|| totals.clone())
        }
        _ => None,
    }).expect("actual completed native step retains raw lifetime usage")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_compaction_callback_settles_failed_without_losing_paid_usage_or_live_session() {
    let state = Arc::new(AdapterState::default());
    let fixture = fixture(state.clone()).await;
    let (alice, session, ids) = pending(&fixture).await;
    let approved = respond(&session, &ids, "approve-before-compact").await;
    assert_eq!(
        result(&approved).await.reply.as_deref(),
        Some("CHANGE-SETTLED")
    );
    let before_events = native(&fixture, session.id()).await;
    let before_usage = raw_lifetime_usage(&before_events);
    let before_models = fixture.observed.models.load(Ordering::SeqCst);
    let before_effects = fixture.observed.effects.load(Ordering::SeqCst);
    let before_legacy = fixture.history(session.id()).await;
    state.fail_compaction_hook.store(true, Ordering::SeqCst);
    let compact = bounded(session.compact(command("failed-compact-callback")))
        .await
        .unwrap();
    let failed = result(&compact).await;
    assert_eq!(failed.outcome, DeliveryOutcome::Failed);
    assert_eq!(failed.status, RequestStatus::Failed);
    assert!(!failed.session_ended);
    assert!(failed.reply.is_none());
    assert!(matches!(
        &failed.data,
        adam_protocol::OutputPresence::Absent
    ));
    let failure = failed
        .error
        .as_ref()
        .expect("failed delivery exposes its real safe failure");
    assert_eq!(failure.code, "DELIVERY_FAILED");
    assert_eq!(failure.message, "Session compaction failed.");
    assert_eq!(state.summary_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.observed.models.load(Ordering::SeqCst),
        before_models + 1
    );
    assert_eq!(
        fixture.observed.effects.load(Ordering::SeqCst),
        before_effects
    );
    let callbacks = state.compaction_callbacks.lock().unwrap().clone();
    assert_eq!(
        callbacks.len(),
        1,
        "the failure came from the actual authored callback"
    );
    let after_legacy = fixture.history(session.id()).await;
    assert_eq!(
        &after_legacy[..before_legacy.len()],
        before_legacy.as_slice()
    );
    let written = serde_json::to_value(&callbacks[0]).unwrap();
    assert!(
        after_legacy[before_legacy.len()..].contains(&written),
        "legacy bytes were durably written before the ordinary hook threw"
    );
    assert_eq!(
        after_legacy.last().unwrap()["type"],
        "session.waiting",
        "legacy catch still parks its live Session"
    );
    assert!(matching(&after_legacy[before_legacy.len()..], "session.failed").is_empty());
    assert!(
        !fixture
            .database
            .get_run(session.id())
            .await
            .unwrap()
            .is_terminal()
    );
    let after_events = native(&fixture, session.id()).await;
    let compact_sources: Vec<_> = after_events
        .iter()
        .filter(|event| {
            matches!(&event.data,
            EventData::StepCreated { input, .. } if input["input"]["control"] == "compact")
        })
        .collect();
    assert_eq!(
        compact_sources.len(),
        1,
        "no native/provider retry for this paid maintenance operation"
    );
    let source = compact_sources[0];
    let step_id = source.correlation_id.as_ref().unwrap();
    let completed: Vec<_> = after_events
        .iter()
        .filter(|event| {
            event.correlation_id.as_ref() == Some(step_id)
                && matches!(event.data, EventData::StepCompleted { .. })
        })
        .collect();
    assert_eq!(completed.len(), 1);
    let EventData::StepCompleted {
        result: completed_result,
        ..
    } = &completed[0].data
    else {
        unreachable!()
    };
    assert_eq!(
        completed_result["action"], "park",
        "manual callback failure preserves the old control result"
    );
    let paid = raw_lifetime_usage(&after_events);
    assert_eq!(
        paid["inputTokens"].as_u64().unwrap(),
        before_usage["inputTokens"].as_u64().unwrap() + 17
    );
    assert_eq!(
        paid["outputTokens"].as_u64().unwrap(),
        before_usage["outputTokens"].as_u64().unwrap() + 5
    );
    let mut actual_failure = false;
    let mut completed_settlement = false;
    for (position, bytes) in chunks(&fixture, session.id(), PUBLICATION_RECEIPTS_STREAM)
        .await
        .iter()
        .enumerate()
    {
        let SessionJournalRecord::Publication(publication) =
            SessionJournalRecord::decode(bytes, position as u64).unwrap()
        else {
            continue;
        };
        let binding: Value = serde_json::from_slice(&publication.binding).unwrap();
        if binding["detail"]["kind"] == "maintenance" && binding["publisher_step_id"] == *step_id {
            assert_eq!(
                binding["detail"]["decision"],
                json!({"kind":"compact","outcome":{"failed":{"code":"COMPACTION_FAILED","message":"Session compaction failed."}}})
            );
            actual_failure = true;
        }
        let settles = publication
            .appends
            .iter()
            .filter(|append| append.name == SESSION_LINES_STREAM)
            .flat_map(|append| &append.chunks)
            .any(|bytes| {
                serde_json::from_slice::<Value>(bytes).unwrap()["facts"]
                    .as_array()
                    .is_some_and(|facts| {
                        facts.iter().any(|fact| {
                            fact["type"] == "delivery.settled"
                                && fact["data"]["deliveryId"] == compact.delivery_id()
                        })
                    })
            });
        if settles {
            assert!(
                binding["completed"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|completed| completed["step_id"] == *step_id
                        && completed["output"] == *completed_result),
                "modern failure derives from the actual completed compact step"
            );
            completed_settlement = true;
        }
    }
    assert!(actual_failure && completed_settlement);
    let retry = bounded(session.compact(command("failed-compact-callback")))
        .await
        .unwrap();
    assert_eq!(retry.receipt(), compact.receipt());
    assert_eq!(result(&retry).await, failed);
    assert_eq!(state.summary_calls.load(Ordering::SeqCst), 1);
    let later = bounded(session.clear(command("later-clear-after-failed-compact")))
        .await
        .unwrap();
    assert_eq!(result(&later).await.outcome, DeliveryOutcome::Applied);
    assert_eq!(
        raw_lifetime_usage(&native(&fixture, session.id()).await),
        paid,
        "a later real control retains the paid raw totals"
    );
    assert_eq!(
        fixture.observed.models.load(Ordering::SeqCst),
        before_models + 1
    );
    assert_eq!(
        fixture.observed.effects.load(Ordering::SeqCst),
        before_effects
    );
    evidence(&fixture, session.id(), "failed-compaction-live-followup").await;
    eprintln!(
        "native_failed_compaction_summary={}",
        json!({"requests":*state.summary_requests.lock().unwrap(),"before":before_usage,"after":paid,"compactStep":step_id,"completedSlot":completed[0].slot})
    );
    let ended = bounded(session.end(None, command("end-after-failed-compact")))
        .await
        .unwrap();
    assert!(result(&ended).await.session_ended);
    terminal(&fixture, session.id()).await;
    assert_terminal_source(&fixture, session.id(), EventType::RunCompleted).await;
    drop((approved, compact, retry, later, ended, session, alice));
    fixture.close().await;
}
