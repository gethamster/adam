//! Actual compiled Session/SQLite collision, approval, retained-tail and paid-retry contracts.
#[path = "provider_call_ids/bundle.rs"]
mod bundle;
#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "provider_call_ids/host.rs"]
mod host;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use adam_context::ContextReaderExt;
use adam_context::keys::{RuntimeModelReference, SESSION_ID_KEY};
use adam_definitions::BoxFuture;
use adam_definitions::agent::ModelInstance;
use adam_harness::pending_input_batches::get_pending_input_batches;
use adam_harness::turn_tag_state::get_turn_usage_state;
use adam_model::resolve::ModelResolver;
use adam_model::{
    FinishReason, LanguageModel, ModelError, ModelRequest, ModelStream, ModelStreamPart,
    ModelUsage, ResponseMetadata,
};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, InputRequest, ModelMessage, SessionAuthContext,
    ToolContentPart,
};
use adam_session::session::turn_step_types::{DurableStepResult, TurnStepJournalInput};
use adam_workflow::{RunStatus, StepStatus, WorldStore};
use serde_json::{Value, json};

#[derive(Clone, Debug, Default)]
struct Observation {
    scenario: String,
    requests: Vec<Vec<ModelMessage>>,
    effects: BTreeMap<u64, usize>,
    summary_calls: usize,
}
#[derive(Default)]
struct Model {
    observations: Mutex<BTreeMap<String, Observation>>,
}
impl Model {
    fn observe(&self, id: &str) -> Observation {
        self.observations.lock().unwrap()[id].clone()
    }
    fn effect(&self, id: &str, slot: u64) {
        *self
            .observations
            .lock()
            .unwrap()
            .get_mut(id)
            .unwrap()
            .effects
            .entry(slot)
            .or_default() += 1;
    }
    fn request(&self, id: &str, request: &ModelRequest) -> (String, usize, bool) {
        let summary = serde_json::to_string(&request.system)
            .unwrap()
            .contains(&adam_harness::compaction_prompt::COMPACTION_SYSTEM_PROMPT[..40]);
        let serialized = serde_json::to_string(&request.messages).unwrap();
        let mut observations = self.observations.lock().unwrap();
        let observed = observations
            .entry(id.into())
            .or_insert_with(|| Observation {
                scenario: ["collision", "approval", "physical", "abandoned"]
                    .into_iter()
                    .find(|case| serialized.contains(&format!("CASE:{case}")))
                    .unwrap()
                    .into(),
                ..Default::default()
            });
        if summary {
            observed.summary_calls += 1;
        } else {
            observed.requests.push(request.messages.clone());
        }
        (observed.scenario.clone(), observed.requests.len(), summary)
    }
}
fn actor(principal: &str) -> SessionAuthContext {
    serde_json::from_value(
        json!({"attributes":{},"authenticator":"provider-id-fixture",
        "principalId":principal,"principalType":"user"}),
    )
    .unwrap()
}
fn tool(id: &str, name: &str, slot: u64, provider: bool) -> ModelStreamPart {
    ModelStreamPart::ToolCall {
        tool_call_id: id.into(),
        tool_name: name.into(),
        input: json!({"slot":slot}),
        raw_input: format!("{{ \"slot\" : {slot} }}"),
        provider_executed: provider,
        invalid: None,
        provider_metadata: Some(
            json!({"fixture":{"opaque":"UNCHANGED-CALL-METADATA"}})
                .as_object()
                .unwrap()
                .clone(),
        ),
    }
}
fn streamed(parts: &mut Vec<ModelStreamPart>, id: &str, name: &str, slot: u64, final_call: bool) {
    parts.extend([
        ModelStreamPart::ToolInputStart {
            id: id.into(),
            tool_name: name.into(),
            provider_executed: false,
        },
        ModelStreamPart::ToolInputDelta {
            id: id.into(),
            delta: format!("{{\"slot\":{slot}}}"),
        },
        ModelStreamPart::ToolInputEnd { id: id.into() },
    ]);
    if final_call {
        parts.push(tool(id, name, slot, false));
    }
}
fn text(parts: &mut Vec<ModelStreamPart>, value: &str) {
    parts.extend([
        ModelStreamPart::TextStart {
            id: "text".into(),
            provider_metadata: None,
        },
        ModelStreamPart::TextDelta {
            id: "text".into(),
            delta: value.into(),
        },
        ModelStreamPart::TextEnd {
            id: "text".into(),
            provider_metadata: None,
        },
    ]);
}
impl LanguageModel for Model {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "provider-call-identities"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn verified_terminal_usage(&self, part: &ModelStreamPart) -> Option<ModelUsage> {
        match part {
            ModelStreamPart::Finish { usage, .. } => Some(*usage),
            _ => None,
        }
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let id = adam_context::current_context()
            .unwrap()
            .lock()
            .get(&SESSION_ID_KEY)
            .cloned()
            .unwrap();
        let (scenario, call, summary) = self.request(&id, &request);
        let input = serde_json::to_string(&request.messages).unwrap();
        if !summary && scenario == "approval" && call == 2 {
            return Box::pin(async {
                Err(ModelError::other(
                    "actual provider-open failure after approved inline work",
                ))
            });
        }
        let mut parts = vec![
            ModelStreamPart::StreamStart {
                warnings: vec!["UNCHANGED-WARNING".into()],
            },
            ModelStreamPart::ResponseMetadata(ResponseMetadata {
                id: Some(format!("original-response-{call}")),
                model_id: Some("original-transport-model".into()),
                timestamp: None,
            }),
            ModelStreamPart::Custom {
                kind: "fixture.original".into(),
                provider_metadata: Some(
                    json!({"signature":"OPAQUE-UNMODIFIED"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            },
        ];
        let has_tools = if summary {
            text(
                &mut parts,
                "Earlier work completed with its recorded tool results.",
            );
            false
        } else {
            match (scenario.as_str(), call) {
                ("collision", 1) => {
                    // A legitimate provider call reserves the otherwise available _2 suffix.
                    parts.push(tool("dup_2", "provider_effect", 90, true));
                    parts.push(ModelStreamPart::ToolResult {
                        tool_call_id: "dup_2".into(),
                        tool_name: "provider_effect".into(),
                        result: json!({"providerSlot":90}),
                        is_error: false,
                    });
                    streamed(&mut parts, "dup", "effect", 1, true);
                    parts.push(tool("dup", "effect", 2, false));
                    true
                }
                ("collision", 2) => {
                    parts.push(tool("dup", "effect", 3, false));
                    true
                }
                ("collision", _)
                    if input.contains("AFTER-COMPACTION-REUSE")
                        && !self.observe(&id).effects.contains_key(&4) =>
                {
                    parts.push(tool("dup", "effect", 4, false));
                    true
                }
                ("approval" | "physical", 1) => {
                    streamed(&mut parts, "approved", "guarded", 1, true);
                    parts.push(tool("approved", "guarded", 2, false));
                    true
                }
                ("abandoned", 1) => {
                    // The physical public stream retains this partial ID; it is not an executor.
                    streamed(&mut parts, "partial", "effect", 0, false);
                    text(&mut parts, "Paid response with an abandoned input stream.");
                    false
                }
                ("abandoned", 2) => {
                    parts.push(tool("partial", "effect", 1, false));
                    true
                }
                _ => {
                    text(&mut parts, "Completed recorded work.");
                    false
                }
            }
        };
        parts.push(ModelStreamPart::Finish {
            finish_reason: if has_tools {
                FinishReason::ToolCalls
            } else {
                FinishReason::Stop
            },
            usage: ModelUsage {
                input_tokens: 10,
                output_tokens: 2,
                cache_read_tokens: 3,
                cache_write_tokens: 1,
                ..Default::default()
            },
            provider_metadata: Some(
                json!({"gateway":{"cost":0.125},"fixture":{"finish":"UNCHANGED-FINISH"}})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        });
        Box::pin(async move {
            Ok(Box::pin(futures::stream::iter(parts.into_iter().map(Ok))) as ModelStream)
        })
    }
}
struct Resolver(Arc<Model>);
impl ModelResolver for Resolver {
    fn resolve(
        &self,
        _: &RuntimeModelReference,
        _: Option<&ModelInstance>,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(model as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(model as adam_model::SharedModel) })
    }
}
fn history_calls(messages: &[ModelMessage]) -> Vec<(String, String, Value)> {
    messages
        .iter()
        .filter_map(|message| match message {
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                ..
            } => Some(parts),
            _ => None,
        })
        .flatten()
        .filter_map(|part| match part {
            AssistantContentPart::ToolCall {
                tool_call_id,
                tool_name,
                input,
                ..
            } => Some((tool_call_id.clone(), tool_name.clone(), input.clone())),
            _ => None,
        })
        .collect()
}
fn history_results(messages: &[ModelMessage]) -> BTreeSet<String> {
    let mut ids = BTreeSet::new();
    for message in messages {
        match message {
            ModelMessage::Tool { content, .. } => {
                for part in content {
                    if let ToolContentPart::ToolResult { tool_call_id, .. } = part {
                        ids.insert(tool_call_id.clone());
                    }
                }
            }
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(parts),
                ..
            } => {
                for part in parts {
                    if let AssistantContentPart::ToolResult { tool_call_id, .. } = part {
                        ids.insert(tool_call_id.clone());
                    }
                }
            }
            _ => {}
        }
    }
    ids
}
fn public_call_ids(events: &[Value]) -> BTreeSet<String> {
    let mut ids = BTreeSet::new();
    for event in events {
        match event["type"].as_str() {
            Some("actions.requested") => {
                for action in event["data"]["actions"].as_array().unwrap() {
                    ids.insert(action["callId"].as_str().unwrap().into());
                }
            }
            Some("action.input.appended") => {
                ids.insert(event["data"]["callId"].as_str().unwrap().into());
            }
            Some("action.result") => {
                ids.insert(event["data"]["result"]["callId"].as_str().unwrap().into());
            }
            _ => {}
        }
    }
    ids
}
fn pending(state: &adam_session::durable_session_store::DurableSessionState) -> Vec<InputRequest> {
    let batches = get_pending_input_batches(state.session_state());
    assert!(!batches.is_empty());
    for batch in &batches {
        assert_eq!(batch.requester.as_ref().unwrap().principal_id, "alice");
    }
    batches
        .into_iter()
        .flat_map(|batch| batch.requests)
        .collect()
}
async fn collision_and_compaction(directory: &std::path::Path, model: &Arc<Model>) {
    let path = directory.join("collision.sqlite");
    let host = host::Host::open(&path).await;
    let id = host.start("collision").await;
    let observed = model.observe(&id);
    assert_eq!(observed.effects, BTreeMap::from([(1, 1), (2, 1), (3, 1)]));
    assert_eq!(observed.requests.len(), 3);
    let checkpoint = host.checkpoint(&id).await;
    let initial_usage = get_turn_usage_state(checkpoint.session_state()).unwrap();
    assert_eq!(initial_usage.session.input_tokens, 42);
    assert_eq!(initial_usage.session.cache_read_tokens, 9);
    assert_eq!(initial_usage.session.cache_write_tokens, 3);
    assert_eq!(initial_usage.session.output_tokens, 6);
    assert_eq!(initial_usage.session.cost_usd, 0.375);
    let calls = history_calls(&checkpoint.session().history);
    let local: BTreeMap<_, _> = calls
        .iter()
        .filter(|(_, name, _)| name == "effect")
        .map(|(id, _, input)| (input["slot"].as_u64().unwrap(), id.as_str()))
        .collect();
    assert_eq!(
        local,
        BTreeMap::from([(1, "dup"), (2, "dup_3"), (3, "dup_4")])
    );
    assert!(
        calls
            .iter()
            .any(|(id, name, _)| id == "dup_2" && name == "provider_effect")
    );
    for message in &checkpoint.session().history {
        if let ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            ..
        } = message
        {
            for part in parts {
                if let AssistantContentPart::ToolCall {
                    provider_options, ..
                } = part
                {
                    assert_eq!(
                        provider_options.as_ref().unwrap()["fixture"]["opaque"],
                        "UNCHANGED-CALL-METADATA"
                    );
                }
            }
        }
    }
    let results = history_results(&checkpoint.session().history);
    for id in ["dup", "dup_2", "dup_3", "dup_4"] {
        assert!(results.contains(id));
    }
    assert_eq!(
        history_results(&observed.requests[1]),
        BTreeSet::from(["dup".into(), "dup_2".into(), "dup_3".into()])
    );
    assert!(history_results(&observed.requests[2]).contains("dup_4"));
    let public = public_call_ids(&host.events(&id).await);
    for expected in ["dup", "dup_2", "dup_3", "dup_4"] {
        assert!(public.contains(expected));
    }
    let journal = host.inline_records(&id).await;
    let bound: BTreeSet<_> = journal
        .iter()
        .filter(|r| r["record"] == "begin")
        .map(|r| r["binding"]["tool_call_id"].as_str().unwrap())
        .collect();
    assert_eq!(bound, BTreeSet::from(["dup", "dup_3", "dup_4"]));
    for turn in 0..14 {
        host.send(&id, &format!("Follow-up turn {turn} without new tools"))
            .await;
    }
    host.compact(&id).await;
    let compacted = host.checkpoint(&id).await;
    assert!(
        history_calls(&compacted.session().history).is_empty(),
        "old tool IDs must actually be absent from retained raw history/prompt"
    );
    assert_eq!(model.observe(&id).summary_calls, 1);
    host.close().await;
    let host = host::Host::open(&path).await;
    host.send(&id, "AFTER-COMPACTION-REUSE").await;
    let after = host.checkpoint(&id).await;
    let calls = history_calls(&after.session().history);
    assert!(
        calls
            .iter()
            .any(|(id, name, input)| id == "dup_5" && name == "effect" && input["slot"] == 4)
    );
    assert_eq!(
        model.observe(&id).effects,
        BTreeMap::from([(1, 1), (2, 1), (3, 1), (4, 1)])
    );
    assert!(public_call_ids(&host.events(&id).await).contains("dup_5"));
    host.close().await;
}
async fn approvals_keep_original_ids(directory: &std::path::Path, model: &Arc<Model>) {
    let path = directory.join("approval.sqlite");
    let host = host::Host::open(&path).await;
    let id = host.start("approval").await;
    let parked = host.checkpoint(&id).await;
    let requests = pending(&parked);
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests
            .iter()
            .map(|r| r.action.call_id.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["approved", "approved_2"])
    );
    assert_eq!(
        requests
            .iter()
            .map(|r| r.request_id.as_str())
            .collect::<BTreeSet<_>>()
            .len(),
        2
    );
    assert!(model.observe(&id).effects.is_empty());
    let answers: Vec<_> = requests
        .iter()
        .map(|r| (r.request_id.as_str(), "approve"))
        .collect();
    host.answer(&id, &answers, "bob").await;
    host.drive(&id).await;
    assert!(model.observe(&id).effects.is_empty());
    assert_eq!(pending(&host.checkpoint(&id).await), requests);
    host.close().await;
    let host = host::Host::open(&path).await;
    host.answer(&id, &answers, "alice").await;
    host.drive(&id).await;
    let observed = model.observe(&id);
    assert_eq!(observed.effects, BTreeMap::from([(1, 1), (2, 1)]));
    let checkpoint = host.checkpoint(&id).await;
    let calls = history_calls(&checkpoint.session().history);
    assert_eq!(
        calls
            .iter()
            .filter(|(_, name, _)| name == "guarded")
            .map(|(id, _, _)| id.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["approved", "approved_2"])
    );
    assert_eq!(
        history_results(&checkpoint.session().history),
        BTreeSet::from(["approved".into(), "approved_2".into()])
    );
    assert!(get_pending_input_batches(checkpoint.session_state()).is_empty());
    let public = host.events(&id).await;
    let records = host.inline_records(&id).await;
    assert_eq!(records.iter().filter(|r| r["record"] == "begin").count(), 2);
    host.close().await;
    let host = host::Host::open(&path).await;
    host.drive(&id).await;
    assert_eq!(model.observe(&id).effects, observed.effects);
    assert_eq!(model.observe(&id).requests.len(), observed.requests.len());
    assert_eq!(host.inline_records(&id).await, records);
    assert_eq!(host.events(&id).await, public);
    host.close().await;
}
async fn physical_result_refusal_does_not_replay(directory: &std::path::Path, model: &Arc<Model>) {
    let path = directory.join("physical.sqlite");
    let host = host::Host::open(&path).await;
    let id = host.start("physical").await;
    let requests = pending(&host.checkpoint(&id).await);
    assert_eq!(
        requests
            .iter()
            .map(|r| r.action.call_id.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["approved", "approved_2"]),
        "the earlier approval Session cannot reserve IDs in this distinct Session"
    );
    let answers: Vec<_> = requests
        .iter()
        .map(|r| (r.request_id.as_str(), "approve"))
        .collect();
    host.answer(&id, &answers, "alice").await;
    host.refuse_once("action.result");
    let _ = host.drive_result(&id).await;
    assert!(
        host.store
            .log()
            .iter()
            .any(|entry| entry.faulted && entry.token.as_deref() == Some("default")),
        "actual public result write must reach the physical refusal"
    );
    let observed = model.observe(&id);
    assert!(!observed.effects.is_empty());
    assert!(
        observed.effects.values().all(|count| *count == 1),
        "actual physical-refusal effects={:?}; provider_requests={}",
        observed.effects,
        observed.requests.len()
    );
    assert_eq!(host.status(&id).await, RunStatus::Running);
    let checkpoint = host.turn_result(&id).await;
    assert!(checkpoint.is_park());
    let original_checkpoint = serde_json::to_value(&checkpoint).unwrap();
    let public = host.events(&id).await;
    assert!(public.iter().any(|event| event["type"] == "step.failed"
        && event["data"]["code"] == "MODEL_CALL_FAILED"
        && event["data"]["details"]["name"] == "BoundaryHookError"
        && event["data"]["message"]
            == "An earlier inline tool operation cannot be executed again from this checkpoint."));
    assert!(!public.iter().any(|event| event["type"] == "action.result" && event["data"]["status"] == "completed"));
    let records = host.inline_records(&id).await;
    assert_eq!(
        records
            .iter()
            .filter(|record| record["record"] == "begin")
            .count(),
        2,
        "a refused result cannot start a second lease for either recorded call"
    );
    assert_eq!(
        records
            .iter()
            .filter(|record| record["record"] == "begin")
            .map(|record| record["binding"]["tool_call_id"].as_str().unwrap())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["approved", "approved_2"])
    );
    host.close().await;
    let host = host::Host::open(&path).await;
    let _ = host.drive_result(&id).await;
    assert_eq!(host.status(&id).await, RunStatus::Running);
    assert!(host.turn_result(&id).await.is_park());
    assert_eq!(model.observe(&id).effects, observed.effects);
    assert_eq!(model.observe(&id).requests.len(), observed.requests.len());
    assert_eq!(
        serde_json::to_value(host.turn_result(&id).await).unwrap(),
        original_checkpoint
    );
    assert_eq!(host.events(&id).await, public);
    assert_eq!(host.inline_records(&id).await, records);
    host.close().await;
}
async fn retained_partial_survives_paid_retry(directory: &std::path::Path, model: &Arc<Model>) {
    let path = directory.join("abandoned.sqlite");
    let host = host::Host::open(&path).await;
    host.refuse_once("step.completed");
    let id = host.start("abandoned").await;
    assert!(
        host.store
            .log()
            .iter()
            .any(|entry| entry.faulted && entry.token.as_deref() == Some("default"))
    );
    let observed = model.observe(&id);
    assert_eq!(observed.effects, BTreeMap::from([(1, 1)]));
    assert_eq!(observed.requests.len(), 3);
    assert!(
        history_calls(&observed.requests[1]).is_empty(),
        "the abandoned ID is absent from the actual retry prompt"
    );
    let events = host.events(&id).await;
    assert!(
        events
            .iter()
            .any(|event| event["type"] == "action.input.appended"
                && event["data"]["callId"] == "partial")
    );
    let checkpoint = host.checkpoint(&id).await;
    let calls = history_calls(&checkpoint.session().history);
    assert!(
        calls
            .iter()
            .any(|(id, name, input)| id == "partial_2" && name == "effect" && input["slot"] == 1)
    );
    assert!(!calls.iter().any(|(id, _, _)| id == "partial"));
    let receipts = host.receipts(&id).await;
    let paid = receipts
        .iter()
        .find(|r| {
            r["observations"]
                .as_array()
                .is_some_and(|obs| obs.iter().any(|o| o["input_tokens"] == 14))
        })
        .unwrap();
    assert_eq!(paid["version"], 2);
    assert_eq!(paid["session_id"], id);
    assert_eq!(paid["run_id"], id);
    let step = host
        .database
        .get_step(&id, paid["step_id"].as_str().unwrap())
        .await
        .unwrap();
    assert_eq!(step.attempt, 2);
    assert_eq!(step.status, StepStatus::Completed);
    assert_eq!(step.run_id, id);
    assert_eq!(step.step_id, paid["step_id"]);
    assert_eq!(step.step_name, "turnStep");
    fn canonical(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let ordered: BTreeMap<_, _> = map
                    .iter()
                    .map(|(key, value)| (key.clone(), canonical(value)))
                    .collect();
                Value::Object(ordered.into_iter().collect())
            }
            Value::Array(values) => Value::Array(values.iter().map(canonical).collect()),
            other => other.clone(),
        }
    }
    use sha2::Digest;
    let original_digest = hex::encode(sha2::Sha256::digest(
        serde_json::to_vec(&canonical(&step.input)).unwrap(),
    ));
    assert_eq!(paid["input_sha256"], original_digest);
    let journal: TurnStepJournalInput = serde_json::from_value(step.input.clone()).unwrap();
    assert!(history_calls(&journal.session_state.session().history).is_empty());
    let result: DurableStepResult = serde_json::from_value(step.output.clone().unwrap()).unwrap();
    let usage = get_turn_usage_state(result.fields.session_state.session_state()).unwrap();
    // The explicitly configured five-call native batch retains the retry and its
    // tool-result follow-up in the same Park checkpoint, including the failed spend.
    assert!(result.is_park());
    assert_eq!(usage.session.input_tokens, 42);
    assert_eq!(usage.session.output_tokens, 6);
    assert_eq!(usage.session.cache_read_tokens, 9);
    assert_eq!(usage.session.cache_write_tokens, 3);
    assert_eq!(usage.session.cost_usd, 0.375);
    let earlier_output = step.output.clone();
    let final_usage = get_turn_usage_state(checkpoint.session_state()).unwrap();
    assert_eq!(final_usage.session.input_tokens, 42);
    assert_eq!(final_usage.session.output_tokens, 6);
    assert_eq!(final_usage.session.cache_read_tokens, 9);
    assert_eq!(final_usage.session.cache_write_tokens, 3);
    assert_eq!(final_usage.session.cost_usd, 0.375);
    assert_eq!(usage.session, final_usage.session);
    let recorded = host.inline_records(&id).await;
    assert_eq!(
        recorded.iter().filter(|r| r["record"] == "begin").count(),
        1
    );
    host.close().await;
    let host = host::Host::open(&path).await;
    host.drive(&id).await;
    assert_eq!(model.observe(&id).effects, observed.effects);
    assert_eq!(model.observe(&id).requests.len(), observed.requests.len());
    assert_eq!(host.events(&id).await, events);
    assert_eq!(
        host.database
            .get_step(&id, &step.step_id)
            .await
            .unwrap()
            .output,
        earlier_output
    );
    assert_eq!(
        get_turn_usage_state(host.checkpoint(&id).await.session_state())
            .unwrap()
            .session,
        final_usage.session
    );
    assert_eq!(host.receipts(&id).await, receipts);
    assert_eq!(host.inline_records(&id).await, recorded);
    host.close().await;
}

#[tokio::test]
async fn actual_session_ids_route_collisions_approvals_retained_history_and_paid_retry() {
    Box::pin(run_matrix()).await;
}
async fn run_matrix() {
    let directory = tempfile::tempdir().unwrap().keep();
    eprintln!("provider-id fixture directory: {}", directory.display());
    let model = Arc::new(Model::default());
    bundle::install(model.clone()).await;
    collision_and_compaction(&directory, &model).await;
    approvals_keep_original_ids(&directory, &model).await;
    physical_result_refusal_does_not_replay(&directory, &model).await;
    retained_partial_survives_paid_retry(&directory, &model).await;
    std::fs::remove_dir_all(directory).unwrap();
}
