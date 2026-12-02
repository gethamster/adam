//! Cases ported 1:1 from eve `internal/invocation/workflow-execution.test.ts`.
//!
//! eve mocks `#internal/workflow/runtime.js` (`getWorld().runs.get`, `getRun(id)`); adam's
//! execution reaches the run store through the [`InvocationRuns`] seam, so [`FakeRuns`] plays
//! the same role. eve's `from()` mock returns a source whose `INTERNAL_CHANNEL_DELIVER` is a
//! `vi.fn()`; here `from` is a real channel operation over [`RecordingRuntime`] (recording the
//! raw address it was called with), and the delivered `SendCommand`s are the `deliver` calls.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use adam_protocol::input::InputResponse;
use adam_protocol::{SessionAuthContext, UserContent};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use parking_lot::Mutex;
use serde_json::{Value as JsonValue, json};

use crate::BoxError;
use crate::channel_address::ChannelAddressInput;
use crate::channel_operations::{ChannelFrom, create_channel_operations};
use crate::http_adapter::http_adapter;
use crate::invocation::agent_invocation::{
    AgentInvocationMutationResult, AgentInvocationState, AgentInvocationStatus,
};
use crate::invocation::metadata::{
    INVOCATION_OWNER_ATTRIBUTE, build_invocation_attributes, invocation_input_request_id,
    invocation_owner_key,
};
use crate::invocation::workflow_execution::{
    InvocationReadable, InvocationRun, InvocationRunError, InvocationRunStatus, InvocationRuns,
    WorkflowAgentInvocationExecution, WorkflowAgentInvocationExecutionInput,
};
use crate::route_context::{RouteSessionCreator, RouteSessionInput};
use crate::runtime::{ExternalInvocation, RunHandle};
use crate::testing::RecordingRuntime;

#[path = "workflow_execution_tests/turn_projection.rs"]
mod turn_projection;

#[path = "workflow_execution_tests/expired_tombstone.rs"]
mod expired_tombstone;

fn auth() -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "test".to_string(),
        issuer: None,
        principal_id: "alice".to_string(),
        principal_type: "user".to_string(),
        subject: None,
    }
}

/// eve's `runsGet` / `getReadable` / `returnValue` / `cancel` mocks.
#[derive(Default)]
struct FakeRuns {
    /// `mockResolvedValueOnce` queue; the last entry doubles as `mockResolvedValue`.
    runs: Mutex<VecDeque<InvocationRun>>,
    events: Mutex<VecDeque<Vec<JsonValue>>>,
    trailing_newline: Mutex<bool>,
    readable_calls: Mutex<Vec<i64>>,
    raw_history: Mutex<Option<(i64, Vec<Bytes>, bool)>>,
    return_value: Mutex<Option<JsonValue>>,
    cancels: Mutex<usize>,
    /// A run purged at its terminal commit: `get` reports it expired and `metadata` returns
    /// this payload-free tombstone.
    tombstone: Mutex<Option<InvocationRun>>,
}

impl FakeRuns {
    fn new() -> Arc<Self> {
        let runs = Self::default();
        *runs.trailing_newline.lock() = true;
        Arc::new(runs)
    }
    fn resolve_run(&self, run: InvocationRun) {
        let mut runs = self.runs.lock();
        runs.clear();
        runs.push_back(run);
    }
    fn resolve_runs(&self, sequence: Vec<InvocationRun>) {
        *self.runs.lock() = sequence.into();
    }
    fn set_events(&self, events: Vec<JsonValue>) {
        *self.events.lock() = VecDeque::from([events]);
    }
    fn readable_calls(&self) -> Vec<i64> {
        self.readable_calls.lock().clone()
    }
}

#[async_trait]
impl InvocationRuns for FakeRuns {
    async fn get(&self, run_id: &str) -> Result<InvocationRun, InvocationRunError> {
        if self.tombstone.lock().is_some() {
            return Err(InvocationRunError::Expired(run_id.to_string()));
        }
        let mut runs = self.runs.lock();
        let run = if runs.len() > 1 {
            runs.pop_front()
        } else {
            runs.front().cloned()
        };
        run.ok_or_else(|| InvocationRunError::NotFound(run_id.to_string()))
    }

    async fn metadata(&self, run_id: &str) -> Result<InvocationRun, InvocationRunError> {
        if let Some(tombstone) = self.tombstone.lock().clone() {
            return Ok(tombstone);
        }
        let mut run = self.get(run_id).await?;
        run.attributes
            .retain(|key, _| key == INVOCATION_OWNER_ATTRIBUTE);
        Ok(run)
    }

    async fn readable(
        &self,
        _run_id: &str,
        start_index: i64,
    ) -> Result<InvocationReadable, BoxError> {
        self.readable_calls.lock().push(start_index);
        if let Some((tail_index, chunks, held)) = self.raw_history.lock().clone() {
            let chunks = futures::stream::iter(chunks.into_iter().map(Ok)).boxed();
            return Ok(InvocationReadable {
                tail_index,
                chunks: if held {
                    chunks.chain(futures::stream::pending()).boxed()
                } else {
                    chunks
                },
            });
        }
        let events = {
            let mut snapshots = self.events.lock();
            if snapshots.len() > 1 {
                snapshots.pop_front()
            } else {
                snapshots.front().cloned()
            }
            .unwrap_or_default()
        };
        let trailing_newline = *self.trailing_newline.lock();
        let count = events.len();
        let chunks: Vec<Result<Bytes, BoxError>> = events
            .iter()
            .enumerate()
            .map(|(index, event)| {
                let newline = if !trailing_newline && index + 1 == count {
                    ""
                } else {
                    "\n"
                };
                Ok(Bytes::from(format!("{event}{newline}")))
            })
            .collect();
        Ok(InvocationReadable {
            tail_index: count as i64 - 1,
            chunks: futures::stream::iter(chunks).boxed(),
        })
    }

    async fn return_value(&self, _run_id: &str) -> Result<JsonValue, BoxError> {
        self.return_value
            .lock()
            .clone()
            .ok_or_else(|| "returnValue not mocked".into())
    }

    async fn cancel(&self, _run_id: &str) -> Result<(), InvocationRunError> {
        *self.cancels.lock() += 1;
        Ok(())
    }
}

/// Everything one test observes.
struct Harness {
    runs: Arc<FakeRuns>,
    runtime: Arc<RecordingRuntime>,
    created: Arc<Mutex<Vec<RouteSessionInput>>>,
    from_calls: Arc<Mutex<Vec<String>>>,
    env: Arc<Mutex<BTreeMap<String, String>>>,
}

impl Harness {
    fn new() -> Self {
        Self {
            runs: FakeRuns::new(),
            runtime: Arc::new(RecordingRuntime::default()),
            created: Arc::default(),
            from_calls: Arc::default(),
            env: Arc::default(),
        }
    }

    fn execution(&self) -> WorkflowAgentInvocationExecution {
        let created = self.created.clone();
        let create_session = RouteSessionCreator::new(move |input: RouteSessionInput| {
            created.lock().push(input);
            async {
                Ok(RunHandle {
                    session_id: "wrun_invocation".to_string(),
                    events: futures::stream::empty().boxed(),
                })
            }
        });
        let operations = create_channel_operations(ChannelAddressInput {
            task_delivery_policy: None,
            adapter: http_adapter(),
            channel_name: "mcp".to_string(),
            metadata: None,
            runtime: self.runtime.clone(),
            turn_policy: None,
        });
        let from_calls = self.from_calls.clone();
        let inner = operations.from;
        let from: ChannelFrom = Arc::new(move |address: &str| {
            from_calls.lock().push(address.to_string());
            inner(address)
        });
        let env = self.env.clone();
        WorkflowAgentInvocationExecution::new(WorkflowAgentInvocationExecutionInput {
            create_session: Arc::new(create_session),
            from,
            runs: self.runs.clone(),
        })
        .with_env(Arc::new(move |name| env.lock().get(name).cloned()))
    }

    /// The `inputResponses` of every delivered send (eve's `deliver` mock calls).
    fn delivered(&self) -> Vec<JsonValue> {
        self.runtime
            .sends()
            .into_iter()
            .map(|(_, send)| send["payload"]["inputResponses"].clone())
            .collect()
    }

    /// The `auth` of every delivered send.
    fn delivered_auth(&self) -> Vec<JsonValue> {
        self.runtime
            .sends()
            .into_iter()
            .map(|(_, send)| send["auth"].clone())
            .collect()
    }
}

fn created_at() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-07-20T00:00:00.000Z")
        .unwrap()
        .with_timezone(&Utc)
}

fn run_with(status: InvocationRunStatus, owner_key: Option<String>) -> InvocationRun {
    InvocationRun {
        run_id: "wrun_invocation".to_string(),
        status,
        attributes: BTreeMap::from([
            (
                "$eve.invocation_owner".to_string(),
                owner_key.unwrap_or_else(|| invocation_owner_key(Some(&auth()))),
            ),
            (
                "$eve.invocation_token".to_string(),
                "invocation:token".to_string(),
            ),
        ]),
        created_at: created_at(),
        expired_at: None,
    }
}

fn run(status: InvocationRunStatus) -> InvocationRun {
    run_with(status, None)
}

fn meta(id: &str, at: &str) -> JsonValue {
    json!({ "at": at, "id": id })
}

fn turn_started(id: &str, sequence: u64, turn_id: &str) -> JsonValue {
    json!({
        "type": "turn.started",
        "data": { "sequence": sequence, "turnId": turn_id },
        "meta": meta(id, "2026-07-20T00:00:01.000Z"),
    })
}

fn input_requested_event(id: &str, request_ids: &[&str]) -> JsonValue {
    let requests: Vec<JsonValue> = request_ids
        .iter()
        .map(|request_id| {
            json!({
                "action": {
                    "callId": request_id,
                    "input": {},
                    "kind": "tool-call",
                    "toolName": "ask_question",
                },
                "kind": "question",
                "prompt": format!("Answer {request_id}"),
                "requestId": request_id,
            })
        })
        .collect();
    json!({
        "data": { "requests": requests, "sequence": 0, "stepIndex": 0, "turnId": "turn_1" },
        "meta": meta(id, "2026-07-20T00:00:00.000Z"),
        "type": "input.requested",
    })
}

fn input_resolved_event(id: &str, responses: &[JsonValue]) -> JsonValue {
    let resolutions: Vec<JsonValue> = responses
        .iter()
        .map(|response| {
            json!({
                "kind": "question",
                "outcome": "answered",
                "requestId": response["requestId"],
                "response": response,
            })
        })
        .collect();
    json!({
        "data": { "resolutions": resolutions, "sequence": 0, "stepIndex": 0, "turnId": "turn_1" },
        "meta": meta(id, "2026-07-20T00:00:01.000Z"),
        "type": "input.resolved",
    })
}

fn input_withdrawn_event(id: &str, request_id: &str) -> JsonValue {
    json!({
        "type": "input.resolved",
        "data": {
            "resolutions": [{ "kind": "question", "outcome": "ignored", "requestId": request_id }],
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn_1",
        },
        "meta": meta(id, "2026-07-20T00:00:01.000Z"),
    })
}

fn question_requested_with_options(id: &str, at: &str) -> JsonValue {
    json!({
        "type": "input.requested",
        "data": {
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn_1",
            "requests": [
                {
                    "action": {
                        "callId": "call_1",
                        "input": {},
                        "kind": "tool-call",
                        "toolName": "ask_question",
                    },
                    "kind": "question",
                    "options": [{ "id": "yes", "label": "Yes" }],
                    "prompt": "Proceed?",
                    "requestId": "question",
                },
            ],
        },
        "meta": meta(id, at),
    })
}

fn response(request_id: &str, option_id: Option<&str>, text: Option<&str>) -> InputResponse {
    InputResponse {
        option_id: option_id.map(str::to_string),
        request_id: request_id.to_string(),
        text: text.map(str::to_string),
    }
}

fn to_json<T: serde::Serialize>(value: &T) -> JsonValue {
    serde_json::to_value(value).unwrap()
}

#[tokio::test]
async fn seeds_invocation_metadata_when_starting_a_persistent_session() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let invocation = harness
        .execution()
        .create(Some(&auth()), UserContent::text("work"), None)
        .await
        .unwrap();

    let created = harness.created.lock();
    assert_eq!(created.len(), 1);
    let input = &created[0];
    assert_eq!(
        input.capabilities,
        Some(adam_protocol::SessionCapabilities {
            request_input: Some(true)
        })
    );
    let token = input.continuation_token.clone().unwrap();
    assert!(token.starts_with("invocation:"));
    assert_eq!(input.mode, adam_protocol::RunMode::Conversation);
    assert_eq!(
        input
            .external_invocation
            .as_ref()
            .unwrap()
            .continuation_token,
        token
    );
    assert_eq!(invocation.created_at, "2026-07-20T00:00:00.000Z");
    assert_eq!(invocation.invocation_id, "wrun_invocation");
    assert_eq!(invocation.status(), AgentInvocationStatus::Working);
}

#[tokio::test]
async fn requires_the_same_authenticated_principal_for_invocation_access() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let other = SessionAuthContext {
        principal_id: "other".to_string(),
        ..auth()
    };

    assert_eq!(
        harness
            .execution()
            .read(Some(&other), "wrun_invocation")
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn preserves_principal_ownership_through_workflow_attribute_normalization() {
    // eve also runs the attributes through `normalizeEveAttributes`; that normalization lives in
    // the runtime tier, so adam-session's `invocation_attributes_survive_normalization` covers
    // it. Here: the owner key is fixed-width regardless of the principal's size.
    let harness = Harness::new();
    let long_auth = SessionAuthContext {
        attributes: Default::default(),
        authenticator: "jwt-ecdsa".to_string(),
        issuer: Some(format!("https://login.example/{}", "tenant".repeat(64))),
        principal_id: "principal".repeat(64),
        principal_type: "user".to_string(),
        subject: Some("subject".repeat(64)),
    };
    let owner_key = invocation_owner_key(Some(&long_auth));
    let attributes = build_invocation_attributes(&ExternalInvocation {
        request_fingerprint: None,
        continuation_token: "invocation:token".to_string(),
        owner_key: owner_key.clone(),
    });
    assert_eq!(owner_key.len(), 64);
    assert_eq!(attributes[INVOCATION_OWNER_ATTRIBUTE], owner_key);
    harness.runs.resolve_run(run_with(
        InvocationRunStatus::Running,
        Some(owner_key.clone()),
    ));

    let read = harness
        .execution()
        .read(Some(&long_auth), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.status(), AgentInvocationStatus::Working);
    let other_subject = SessionAuthContext {
        subject: Some(format!("{}-other", long_auth.subject.clone().unwrap())),
        ..long_auth.clone()
    };
    assert_eq!(
        harness
            .execution()
            .read(Some(&other_subject), "wrun_invocation")
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn rejects_a_workflow_run_without_invocation_metadata() {
    let harness = Harness::new();
    harness.runs.resolve_run(InvocationRun {
        attributes: BTreeMap::new(),
        ..run(InvocationRunStatus::Running)
    });

    assert_eq!(
        harness
            .execution()
            .read(Some(&auth()), "wrun_invocation")
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn replays_the_existing_event_stream_to_reconstruct_pending_input() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    // eve's fixture omits `turn.started`'s `sequence`; adam's typed events require it.
    harness.runs.set_events(vec![
        json!({
            "type": "turn.started",
            "data": { "sequence": 0, "turnId": "turn_1" },
            "meta": meta("event_1", "2026-07-20T00:00:00.000Z"),
        }),
        question_requested_with_options("event_2", "2026-07-20T00:00:01.000Z"),
    ]);

    let request_id = invocation_input_request_id("event_2", "question");
    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let AgentInvocationState::InputRequired { input_requests, .. } = &invocation.state else {
        panic!("expected input_required, got {invocation:?}");
    };
    assert_eq!(input_requests.len(), 1);
    assert_eq!(input_requests[&request_id].prompt, "Proceed?");
    assert_eq!(input_requests[&request_id].request_id, request_id);
    assert_eq!(harness.runs.readable_calls(), vec![0]);
}

#[tokio::test]
async fn returns_working_immediately_after_accepting_pending_input() {
    let harness = Harness::new();
    let request_id = invocation_input_request_id("event_1", "question");
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    harness
        .runs
        .set_events(vec![question_requested_with_options(
            "event_1",
            "2026-07-20T00:00:00.000Z",
        )]);

    let result = harness
        .execution()
        .update(
            Some(&auth()),
            "wrun_invocation",
            &[response(&request_id, Some("yes"), None)],
        )
        .await
        .unwrap();
    let AgentInvocationMutationResult::Success { invocation } = result else {
        panic!("expected success, got {result:?}");
    };
    assert_eq!(
        invocation.state,
        AgentInvocationState::Working {
            poll_after_ms: 1_000,
            result: None
        }
    );
    assert_eq!(*harness.from_calls.lock(), vec!["invocation:token"]);
    assert_eq!(
        harness.delivered(),
        vec![json!([{ "optionId": "yes", "requestId": "question" }])]
    );
    assert_eq!(harness.delivered_auth(), vec![to_json(&auth())]);
    assert!(
        harness
            .runs
            .readable_calls()
            .iter()
            .all(|start| *start == 0)
    );
}

#[tokio::test]
async fn requires_one_update_to_answer_the_complete_pending_input_batch() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let requested = input_requested_event("event_split", &["one", "two"]);
    harness.runs.set_events(vec![requested.clone()]);

    let one = invocation_input_request_id("event_split", "one");
    let two = invocation_input_request_id("event_split", "two");
    let execution = harness.execution();
    let answer = [
        response(&one, Some("yes"), None),
        response(&two, Some("yes"), None),
    ];
    assert_eq!(
        execution
            .update(Some(&auth()), "wrun_invocation", &answer[..1])
            .await
            .unwrap(),
        AgentInvocationMutationResult::Conflict {
            message: "Responses must answer the complete pending input batch exactly once."
                .to_string()
        }
    );
    assert!(matches!(
        execution
            .update(Some(&auth()), "wrun_invocation", &answer)
            .await
            .unwrap(),
        AgentInvocationMutationResult::Success { .. }
    ));
    harness.runs.set_events(vec![
        requested,
        input_resolved_event(
            "event_resolved",
            &[
                json!({ "optionId": "yes", "requestId": "one" }),
                json!({ "optionId": "yes", "requestId": "two" }),
            ],
        ),
    ]);
    assert!(matches!(
        execution
            .update(Some(&auth()), "wrun_invocation", &answer)
            .await
            .unwrap(),
        AgentInvocationMutationResult::Success { .. }
    ));
    assert!(matches!(
        execution
            .update(Some(&auth()), "wrun_invocation", &answer[..1])
            .await
            .unwrap(),
        AgentInvocationMutationResult::Conflict { .. }
    ));
    assert_eq!(
        harness.delivered(),
        vec![json!([
            { "optionId": "yes", "requestId": "one" },
            { "optionId": "yes", "requestId": "two" },
        ])]
    );
    assert_eq!(harness.delivered_auth(), vec![to_json(&auth())]);
}

#[tokio::test]
async fn keeps_first_question_stable() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let mut first = input_requested_event("event_drink", &["drink"]);
    first["data"]["requests"][0]["prompt"] = json!("Tea or coffee?");
    let mut second = input_requested_event("event_seat", &["seat"]);
    second["data"]["requests"][0]["prompt"] = json!("Window or aisle?");
    let drink = invocation_input_request_id("event_drink", "drink");
    let seat = invocation_input_request_id("event_seat", "seat");
    let mut events = vec![turn_started("event_turn", 0, "turn_1"), first];
    let execution = harness.execution();
    let caller = auth();

    harness.runs.set_events(events.clone());
    let before = execution
        .read(Some(&caller), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    events.push(second);
    harness.runs.set_events(events.clone());
    let concurrent = execution
        .read(Some(&caller), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let AgentInvocationState::InputRequired { input_requests, .. } = &concurrent.state else {
        panic!("expected the current question, got {:?}", concurrent.state);
    };
    assert_eq!(input_requests.keys().collect::<Vec<_>>(), vec![&drink]);
    assert_eq!(input_requests[&drink].prompt, "Tea or coffee?");
    assert_eq!(concurrent, before);

    let drink_answer = [response(&drink, None, Some("Tea"))];
    assert!(matches!(
        execution
            .update(Some(&caller), "wrun_invocation", &drink_answer)
            .await
            .unwrap(),
        AgentInvocationMutationResult::Success { .. }
    ));
    events.push(input_resolved_event(
        "event_drink_resolved",
        &[json!({ "requestId": "drink", "text": "Tea" })],
    ));
    harness.runs.set_events(events.clone());
    let next = execution
        .read(Some(&caller), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let AgentInvocationState::InputRequired { input_requests, .. } = &next.state else {
        panic!("expected the next question, got {:?}", next.state);
    };
    assert_eq!(input_requests.keys().collect::<Vec<_>>(), vec![&seat]);
    assert_eq!(input_requests[&seat].prompt, "Window or aisle?");
    assert_eq!(
        execution
            .update(Some(&caller), "wrun_invocation", &drink_answer)
            .await
            .unwrap(),
        AgentInvocationMutationResult::Success { invocation: next }
    );
    assert!(matches!(
        execution
            .update(
                Some(&caller),
                "wrun_invocation",
                &[response(&drink, None, Some("Coffee"))]
            )
            .await
            .unwrap(),
        AgentInvocationMutationResult::Conflict { .. }
    ));
    assert_eq!(
        harness.delivered(),
        vec![json!([{ "requestId": "drink", "text": "Tea" }])]
    );

    assert!(matches!(
        execution
            .update(
                Some(&caller),
                "wrun_invocation",
                &[response(&seat, None, Some("Window"))]
            )
            .await
            .unwrap(),
        AgentInvocationMutationResult::Success { .. }
    ));
    assert_eq!(
        harness.delivered(),
        vec![
            json!([{ "requestId": "drink", "text": "Tea" }]),
            json!([{ "requestId": "seat", "text": "Window" }]),
        ]
    );
    assert_eq!(harness.delivered_auth(), vec![to_json(&caller); 2]);
}

#[tokio::test]
async fn replays_after_queued_withdrawal() {
    assert_queued_replay(input_withdrawn_event("event_snack_withdrawn", "snack")).await;
}

#[tokio::test]
async fn replays_after_queued_answer() {
    assert_queued_replay(input_resolved_event(
        "event_snack_resolved",
        &[json!({ "requestId": "snack", "text": "Fruit" })],
    ))
    .await;
}

async fn assert_queued_replay(resolution: JsonValue) {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let mut events = vec![
        turn_started("event_turn", 0, "turn_1"),
        input_requested_event("event_drink", &["drink"]),
        input_requested_event("event_seat", &["seat"]),
        input_requested_event("event_snack", &["snack"]),
    ];
    harness.runs.set_events(events.clone());
    let drink = invocation_input_request_id("event_drink", "drink");
    let seat = invocation_input_request_id("event_seat", "seat");
    let answer = [response(&drink, None, Some("Tea"))];
    let caller = auth();
    let execution = harness.execution();

    assert!(matches!(
        execution
            .update(Some(&caller), "wrun_invocation", &answer)
            .await
            .unwrap(),
        AgentInvocationMutationResult::Success { .. }
    ));
    events.push(input_resolved_event(
        "event_drink_resolved",
        &[json!({ "requestId": "drink", "text": "Tea" })],
    ));
    events.push(resolution);
    harness.runs.set_events(events);

    let current = execution
        .read(Some(&caller), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let AgentInvocationState::InputRequired { input_requests, .. } = &current.state else {
        panic!("expected the seat question to stay pending");
    };
    assert_eq!(input_requests.keys().collect::<Vec<_>>(), vec![&seat]);
    assert_eq!(
        execution
            .update(Some(&caller), "wrun_invocation", &answer)
            .await
            .unwrap(),
        AgentInvocationMutationResult::Success {
            invocation: current
        }
    );
    assert_eq!(
        harness.delivered(),
        vec![json!([{ "requestId": "drink", "text": "Tea" }])]
    );
    assert_eq!(harness.delivered_auth(), vec![to_json(&caller)]);
}

#[tokio::test]
async fn replays_from_one_history_snapshot() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let accepted = vec![
        turn_started("event_turn", 0, "turn_1"),
        input_requested_event("event_drink", &["drink"]),
        input_resolved_event(
            "event_drink_resolved",
            &[json!({ "requestId": "drink", "text": "Tea" })],
        ),
    ];
    let mut later = accepted.clone();
    later.push(input_requested_event("event_seat", &["seat"]));
    *harness.runs.events.lock() = VecDeque::from([accepted, later]);
    let execution = harness.execution();
    let caller = auth();
    let drink = invocation_input_request_id("event_drink", "drink");

    let replay = execution
        .update(
            Some(&caller),
            "wrun_invocation",
            &[response(&drink, None, Some("Tea"))],
        )
        .await
        .unwrap();
    let AgentInvocationMutationResult::Success { invocation } = replay else {
        panic!("expected exact replay, got {replay:?}");
    };
    assert_eq!(invocation.status(), AgentInvocationStatus::Working);
    assert_eq!(harness.runs.readable_calls(), vec![0]);
    assert_eq!(
        execution
            .read(Some(&caller), "wrun_invocation")
            .await
            .unwrap()
            .unwrap()
            .status(),
        AgentInvocationStatus::InputRequired
    );
    assert!(harness.delivered().is_empty());
}

#[tokio::test]
async fn fences_question_withdrawals() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let withdrawn = input_withdrawn_event("event_withdrawn", "drink");
    let mut stale = withdrawn.clone();
    stale["data"]["sequence"] = json!(1);

    let drink = invocation_input_request_id("event_drink", "drink");
    let seat = invocation_input_request_id("event_seat", "seat");
    let mut events = vec![
        turn_started("event_turn", 0, "turn_1"),
        input_requested_event("event_drink", &["drink"]),
        input_requested_event("event_seat", &["seat"]),
        stale,
    ];

    let execution = harness.execution();
    for (request_id, withdrawal) in [(&drink, None), (&seat, Some(withdrawn))] {
        events.extend(withdrawal);
        harness.runs.set_events(events.clone());
        let invocation = execution
            .read(Some(&auth()), "wrun_invocation")
            .await
            .unwrap()
            .unwrap();
        let AgentInvocationState::InputRequired { input_requests, .. } = invocation.state else {
            panic!("expected a pending question");
        };
        assert_eq!(input_requests.keys().collect::<Vec<_>>(), vec![request_id]);
    }
    assert!(matches!(
        execution
            .update(
                Some(&auth()),
                "wrun_invocation",
                &[response(&drink, None, None)]
            )
            .await
            .unwrap(),
        AgentInvocationMutationResult::Conflict { .. }
    ));
    assert!(harness.delivered().is_empty());
}

#[tokio::test]
async fn rejects_delayed_retries_when_a_later_batch_reuses_an_internal_request_id() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    harness
        .runs
        .set_events(vec![input_requested_event("event_first", &["question"])]);
    let execution = harness.execution();

    let first_request_id = invocation_input_request_id("event_first", "question");
    execution
        .update(
            Some(&auth()),
            "wrun_invocation",
            &[response(&first_request_id, Some("yes"), None)],
        )
        .await
        .unwrap();
    let mut second_request = input_requested_event("event_second", &["question"]);
    second_request["data"]["sequence"] = json!(1);
    second_request["data"]["turnId"] = json!("turn_2");
    harness.runs.set_events(vec![
        input_requested_event("event_first", &["question"]),
        input_resolved_event(
            "event_first_resolved",
            &[json!({ "requestId": "question", "optionId": "yes" })],
        ),
        turn_started("event_turn", 1, "turn_2"),
        second_request,
    ]);
    assert_eq!(
        execution
            .update(
                Some(&auth()),
                "wrun_invocation",
                &[response(&first_request_id, Some("yes"), None)],
            )
            .await
            .unwrap(),
        AgentInvocationMutationResult::Conflict {
            message: format!("Unknown input request: {first_request_id}")
        }
    );

    let second_request_id = invocation_input_request_id("event_second", "question");
    assert!(matches!(
        execution
            .update(
                Some(&auth()),
                "wrun_invocation",
                &[response(&second_request_id, Some("no"), None)],
            )
            .await
            .unwrap(),
        AgentInvocationMutationResult::Success { .. }
    ));

    assert_eq!(harness.delivered().len(), 2);
}

#[tokio::test]
async fn stops_reporting_input_required_once_the_answer_is_resolved() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    harness.runs.set_events(vec![
        input_requested_event("event_1", &["question"]),
        input_resolved_event(
            "event_2",
            &[json!({ "optionId": "yes", "requestId": "question" })],
        ),
    ]);

    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(invocation.status(), AgentInvocationStatus::Working);
}

#[tokio::test]
async fn acknowledges_a_repeated_answer_that_eve_already_accepted() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let request_id = invocation_input_request_id("event_1", "question");
    harness.runs.set_events(vec![
        input_requested_event("event_1", &["question"]),
        input_resolved_event(
            "event_2",
            &[json!({ "optionId": "yes", "requestId": "question" })],
        ),
    ]);
    let execution = harness.execution();

    let result = execution
        .update(
            Some(&auth()),
            "wrun_invocation",
            &[response(&request_id, Some("yes"), None)],
        )
        .await
        .unwrap();
    let AgentInvocationMutationResult::Success { invocation } = result else {
        panic!("expected success, got {result:?}");
    };
    assert_eq!(invocation.status(), AgentInvocationStatus::Working);
    assert!(harness.delivered().is_empty());

    assert_eq!(
        execution
            .update(
                Some(&auth()),
                "wrun_invocation",
                &[response(&request_id, Some("no"), None)],
            )
            .await
            .unwrap(),
        AgentInvocationMutationResult::Conflict {
            message: "Invocation is not waiting for input.".to_string()
        }
    );
    assert!(matches!(
        execution
            .update(
                Some(&auth()),
                "wrun_invocation",
                &[response(&request_id, None, Some("yes"))],
            )
            .await
            .unwrap(),
        AgentInvocationMutationResult::Conflict { .. }
    ));
    assert!(harness.delivered().is_empty());
}

#[tokio::test]
async fn replays_a_recorded_response() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let request_id = invocation_input_request_id("event_drink", "drink");
    let mut recorded = input_resolved_event(
        "event_drink_resolved",
        &[json!({ "requestId": "drink", "text": "Tea" })],
    );
    recorded["data"]["resolutions"][0]["outcome"] = json!("invalid");
    harness.runs.set_events(vec![
        input_requested_event("event_drink", &["drink"]),
        recorded,
    ]);
    let execution = harness.execution();
    let caller = auth();
    let current = execution
        .read(Some(&caller), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        execution
            .update(
                Some(&caller),
                "wrun_invocation",
                &[response(&request_id, None, Some("Tea"))],
            )
            .await
            .unwrap(),
        AgentInvocationMutationResult::Success {
            invocation: current
        }
    );
    assert!(harness.delivered().is_empty());
    assert!(harness.from_calls.lock().is_empty());
}

#[tokio::test]
async fn acknowledges_a_repeated_answer_after_the_run_completes() {
    let harness = Harness::new();
    harness
        .runs
        .resolve_run(run(InvocationRunStatus::Completed));
    *harness.runs.return_value.lock() = Some(json!({ "output": "done" }));
    let request_id = invocation_input_request_id("event_1", "question");
    harness.runs.set_events(vec![
        input_requested_event("event_1", &["question"]),
        input_resolved_event(
            "event_2",
            &[json!({ "requestId": "question", "text": "go" })],
        ),
    ]);

    let result = harness
        .execution()
        .update(
            Some(&auth()),
            "wrun_invocation",
            &[response(&request_id, None, Some("go"))],
        )
        .await
        .unwrap();
    let AgentInvocationMutationResult::Success { invocation } = result else {
        panic!("expected success, got {result:?}");
    };
    assert_eq!(
        invocation.state,
        AgentInvocationState::Completed {
            result: Some(json!("done"))
        }
    );
    assert!(harness.delivered().is_empty());
}

#[tokio::test]
async fn projects_and_clears_pending_connection_authorization() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let required = json!({
        "type": "authorization.required",
        "data": {
            "authorization": {
                "displayName": "Linear",
                "url": "https://linear.example/authorize",
            },
            "description": "Sign in to Linear",
            "name": "linear",
            "sequence": 0,
            "stepIndex": 1,
            "turnId": "turn_1",
            "webhookUrl": "https://agent.example/connections/linear/callback/token",
        },
        "meta": meta("event_1", "2026-07-20T00:00:00.000Z"),
    });
    harness.runs.set_events(vec![required.clone()]);
    let execution = harness.execution();

    let invocation = execution
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let projected = to_json(&invocation);
    assert_eq!(projected["status"], "authorization_required");
    assert_eq!(projected["pollAfterMs"], 1_000);
    assert_eq!(
        projected["authorizations"][0]["authorization"],
        json!({ "displayName": "Linear", "url": "https://linear.example/authorize" })
    );
    assert_eq!(
        projected["authorizations"][0]["description"],
        "Sign in to Linear"
    );
    assert_eq!(projected["authorizations"][0]["name"], "linear");

    harness.runs.set_events(vec![
        required,
        json!({
            "type": "authorization.completed",
            "data": {
                "name": "linear",
                "outcome": "authorized",
                "sequence": 0,
                "stepIndex": 2,
                "turnId": "turn_1",
            },
            "meta": meta("event_2", "2026-07-20T00:00:01.000Z"),
        }),
    ]);
    let invocation = execution
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(invocation.status(), AgentInvocationStatus::Working);
}

fn message_completed(finish_reason: &str, message: &str) -> JsonValue {
    json!({
        "type": "message.completed",
        "data": {
            "finishReason": finish_reason,
            "message": message,
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn_1",
        },
        "meta": meta("event_1", "2026-07-20T00:00:00.000Z"),
    })
}

#[tokio::test]
async fn does_not_project_intermediate_tool_call_narration_as_a_result() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    harness.runs.set_events(vec![message_completed(
        "tool-calls",
        "I'll search for that.",
    )]);

    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();

    assert_eq!(invocation.status(), AgentInvocationStatus::Working);
    assert_eq!(invocation.result(), None);
}

#[tokio::test]
async fn decodes_a_final_persisted_event_without_a_trailing_newline() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    harness
        .runs
        .set_events(vec![message_completed("stop", "Done.")]);
    *harness.runs.trailing_newline.lock() = false;

    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        invocation.state,
        AgentInvocationState::Working {
            poll_after_ms: 1_000,
            result: Some(json!("Done."))
        }
    );
}

#[tokio::test]
async fn uses_workflow_return_value_as_terminal_result() {
    for mut events in [vec![], vec![turn_started("opening", 0, "turn_1")]] {
        let harness = Harness::new();
        harness
            .runs
            .resolve_run(run(InvocationRunStatus::Completed));
        events.push(json!({ "type": "session.completed" }));
        harness.runs.set_events(events);
        *harness.runs.return_value.lock() = Some(json!({ "output": { "answer": 42 } }));

        let invocation = harness
            .execution()
            .read(Some(&auth()), "wrun_invocation")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            invocation.state,
            AgentInvocationState::Completed {
                result: Some(json!({ "answer": 42 }))
            }
        );
        assert_eq!(harness.runs.readable_calls(), vec![0]);
    }
}

fn session_failed(data: JsonValue) -> JsonValue {
    json!({
        "type": "session.failed",
        "data": data,
        "meta": meta("event_1", "2026-07-20T00:00:00.000Z"),
    })
}

#[tokio::test]
async fn projects_the_workflow_run_reference_without_private_error_data() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Failed));
    harness.runs.set_events(vec![session_failed(json!({
        "code": "MODEL_CALL_FAILED",
        "details": {
            "errorId": "err_123",
            "hint": "Try again shortly.",
            "message": "AI Gateway rate-limited the request.",
            "name": "AI Gateway rate limit exceeded",
            "semanticErrorId": "gateway-rate-limited",
            "upstreamMessage": "private provider detail",
        },
        "message": "AI Gateway rate-limited the request.",
        "sessionId": "wrun_invocation",
    }))]);

    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        to_json(&invocation),
        json!({
            "createdAt": "2026-07-20T00:00:00.000Z",
            "error": {
                "code": -32603,
                "data": {
                    "errorId": "err_123",
                    "eveCode": "MODEL_CALL_FAILED",
                    "hint": "Try again shortly.",
                    "name": "AI Gateway rate limit exceeded",
                    "runId": "wrun_invocation",
                    "semanticErrorId": "gateway-rate-limited",
                },
                "message": "AI Gateway rate-limited the request.",
            },
            "invocationId": "wrun_invocation",
            "status": "failed",
        })
    );
}

#[tokio::test]
async fn projects_a_bounded_unknown_failure_message_and_correlation_id() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Failed));
    harness.runs.set_events(vec![session_failed(json!({
        "code": "MODEL_CALL_FAILED",
        "details": { "errorId": "err_unknown", "upstreamMessage": "private provider detail" },
        "message": "private provider detail",
        "sessionId": "wrun_invocation",
    }))]);

    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let AgentInvocationState::Failed { error } = &invocation.state else {
        panic!("expected failed, got {invocation:?}");
    };
    assert_eq!(
        error.data,
        Some(json!({
            "errorId": "err_unknown",
            "eveCode": "MODEL_CALL_FAILED",
            "runId": "wrun_invocation",
        }))
    );
    assert_eq!(error.message, "private provider detail");
}

#[tokio::test]
async fn truncates_an_unknown_failure_message_to_slacks_display_bound() {
    let harness = Harness::new();
    let message = "x".repeat(200);
    harness.runs.resolve_run(run(InvocationRunStatus::Failed));
    harness.runs.set_events(vec![session_failed(json!({
        "code": "MODEL_CALL_FAILED",
        "message": message,
        "sessionId": "wrun_invocation",
    }))]);

    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let AgentInvocationState::Failed { error } = &invocation.state else {
        panic!("expected failed, got {invocation:?}");
    };
    assert_eq!(error.message, format!("{}…", "x".repeat(159)));
}

#[tokio::test]
async fn includes_the_vercel_deployment_reference_only_on_vercel() {
    let harness = Harness::new();
    harness.env.lock().extend([
        ("VERCEL".to_string(), "1".to_string()),
        ("VERCEL_DEPLOYMENT_ID".to_string(), "dpl_123".to_string()),
    ]);
    harness.runs.resolve_run(run(InvocationRunStatus::Failed));

    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let AgentInvocationState::Failed { error } = &invocation.state else {
        panic!("expected failed, got {invocation:?}");
    };
    assert_eq!(
        error.data,
        Some(json!({ "runId": "wrun_invocation", "vercelDeploymentId": "dpl_123" }))
    );
    assert_eq!(error.message, "Invocation failed.");

    harness.env.lock().remove("VERCEL");
    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let AgentInvocationState::Failed { error } = &invocation.state else {
        panic!("expected failed, got {invocation:?}");
    };
    assert_eq!(error.data, Some(json!({ "runId": "wrun_invocation" })));
}

#[tokio::test]
async fn keeps_terminal_failures_generic_when_no_failure_event_was_persisted() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Failed));

    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let AgentInvocationState::Failed { error } = &invocation.state else {
        panic!("expected failed, got {invocation:?}");
    };
    assert_eq!(error.code, -32603);
    assert_eq!(error.data, Some(json!({ "runId": "wrun_invocation" })));
    assert_eq!(error.message, "Invocation failed.");
}

#[tokio::test]
async fn does_not_kill_the_workflow_when_cooperative_cancellation_is_unavailable() {
    for owner in [None, Some("wrun_invocation".to_string())] {
        let harness = Harness {
            runtime: Arc::new(RecordingRuntime {
                unsupported_delivery: true,
                resolve_to: owner.clone(),
                ..Default::default()
            }),
            ..Harness::new()
        };
        harness.runs.resolve_run(run(InvocationRunStatus::Running));
        let error = harness
            .execution()
            .cancel(Some(&auth()), "wrun_invocation")
            .await
            .unwrap_err();
        if owner.is_none() {
            assert!(
                error
                    .downcast_ref::<crate::inactive_prompt::SessionNotActiveError>()
                    .is_some()
            );
        } else {
            assert!(
                error
                    .downcast_ref::<crate::delivery::DeliveryRuntimeError>()
                    .is_some()
            );
        }
        assert_eq!(*harness.runs.cancels.lock(), 0);
        assert_eq!(harness.from_calls.lock().len(), 1);
        assert!(harness.runtime.created.lock().is_empty());
        assert!(harness.runtime.commands.lock().is_empty());
    }
}

#[tokio::test]
async fn terminal_invocation_cancel_returns_the_existing_outcome_without_a_control() {
    for status in [
        InvocationRunStatus::Completed,
        InvocationRunStatus::Failed,
        InvocationRunStatus::Cancelled,
    ] {
        let harness = Harness::new();
        harness.runs.resolve_run(run(status));
        *harness.runs.return_value.lock() = Some(json!({"output":"retained"}));
        let current = harness
            .execution()
            .read(Some(&auth()), "wrun_invocation")
            .await
            .unwrap();
        assert_eq!(
            harness
                .execution()
                .cancel(Some(&auth()), "wrun_invocation")
                .await
                .unwrap(),
            current
        );
        assert!(harness.from_calls.lock().is_empty());
        assert_eq!(*harness.runs.cancels.lock(), 0);
    }
}

#[tokio::test]
async fn invocation_cancel_rechecks_caller_ownership_before_entering_the_channel() {
    let harness = Harness::new();
    harness.runs.resolve_runs(vec![
        run(InvocationRunStatus::Running),
        run_with(
            InvocationRunStatus::Running,
            Some(invocation_owner_key(Some(&SessionAuthContext {
                principal_id: "bob".into(),
                ..auth()
            }))),
        ),
    ]);
    assert!(
        harness
            .execution()
            .cancel(Some(&auth()), "wrun_invocation")
            .await
            .unwrap()
            .is_none()
    );
    assert!(harness.from_calls.lock().is_empty());
    assert_eq!(*harness.runs.cancels.lock(), 0);
}

#[tokio::test]
async fn keyed_create_returns_current_completed_state_when_recovering() {
    let h = Harness::new();
    h.runs.resolve_run(run(InvocationRunStatus::Completed));
    *h.runs.return_value.lock() =
        Some(json!({"output": {"artifactId": "artifact-1", "version": "v1"}}));
    let result = h
        .execution()
        .create_with_key(
            Some(&auth()),
            UserContent::text("build"),
            None,
            Some("key-1"),
        )
        .await
        .unwrap();
    assert_eq!(result.status(), AgentInvocationStatus::Completed);
    assert_eq!(
        result.result(),
        Some(&json!({"artifactId": "artifact-1", "version": "v1"}))
    );
    let metadata = h.created.lock()[0].external_invocation.clone().unwrap();
    assert!(metadata.request_fingerprint.is_some());
}

#[tokio::test]
async fn external_agent_owner_is_scoped_to_project_but_survives_reconnection() {
    let h = Harness::new();
    let original = SessionAuthContext {
        authenticator: "external-agent".into(),
        attributes: serde_json::from_value(json!({
            "browser_tenant_id": "tenant-1",
            "browser_project_id": "project-1",
            "agent_connection_id": "connection-1",
        }))
        .unwrap(),
        ..auth()
    };
    h.runs.resolve_run(run_with(
        InvocationRunStatus::Running,
        Some(invocation_owner_key(Some(&original))),
    ));
    let mut reconnected = original.clone();
    reconnected.attributes.insert(
        "agent_connection_id".into(),
        adam_protocol::AuthAttributeValue::One("connection-2".into()),
    );
    assert!(
        h.execution()
            .read(Some(&reconnected), "wrun_invocation")
            .await
            .unwrap()
            .is_some()
    );
    for field in ["browser_project_id", "browser_tenant_id"] {
        let mut foreign = original.clone();
        foreign.attributes.insert(
            field.into(),
            adam_protocol::AuthAttributeValue::One("elsewhere".into()),
        );
        assert!(
            h.execution()
                .read(Some(&foreign), "wrun_invocation")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            h.execution()
                .cancel(Some(&foreign), "wrun_invocation")
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            h.execution()
                .update(Some(&foreign), "wrun_invocation", &[])
                .await
                .unwrap(),
            AgentInvocationMutationResult::NotFound
        ));
        assert_ne!(
            super::prepare_invocation_metadata(
                Some(&foreign),
                &UserContent::text("build"),
                None,
                Some("key")
            )
            .unwrap()
            .continuation_token,
            super::prepare_invocation_metadata(
                Some(&original),
                &UserContent::text("build"),
                None,
                Some("key")
            )
            .unwrap()
            .continuation_token
        );
    }
}

#[tokio::test]
async fn physical_history_decodes_every_event_packed_into_the_recorded_chunk() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let events = [
        turn_started("started", 0, "turn_1"),
        question_requested_with_options("question-source", "2026-07-20T00:00:01.000Z"),
    ];
    let chunk = events
        .iter()
        .map(|event| format!("{event}\n"))
        .collect::<String>();
    *harness.runs.raw_history.lock() = Some((0, vec![Bytes::from(chunk)], true));
    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let AgentInvocationState::InputRequired { input_requests, .. } = invocation.state else {
        panic!("a packed current request must remain visible: {invocation:?}")
    };
    let id = invocation_input_request_id("question-source", "question");
    assert_eq!(input_requests[&id].prompt, "Proceed?");
    assert!(harness.delivered().is_empty());
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "bounded fixture observation outside workflow execution"
)]
async fn physical_history_stops_at_a_split_unicode_record_tail_without_waiting_for_live_eof() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let mut event = question_requested_with_options("question-source", "2026-07-20T00:00:01.000Z");
    event["data"]["requests"][0]["prompt"] = json!("Proceed with 秘密?");
    let raw = format!("{event}\n").into_bytes();
    let split = raw
        .windows("秘密".len())
        .position(|part| part == "秘密".as_bytes())
        .unwrap()
        + 1;
    *harness.runs.raw_history.lock() = Some((
        2,
        vec![
            Bytes::copy_from_slice(&raw[..split]),
            Bytes::copy_from_slice(&raw[split..split + 1]),
            Bytes::copy_from_slice(&raw[split + 1..]),
        ],
        true,
    ));
    let execution = harness.execution();
    let invocation = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        execution.read(Some(&auth()), "wrun_invocation"),
    )
    .await
    .expect("recorded tail ends the read")
    .unwrap()
    .unwrap();
    let AgentInvocationState::InputRequired { input_requests, .. } = invocation.state else {
        panic!("split record lost: {invocation:?}")
    };
    assert_eq!(
        input_requests.values().next().unwrap().prompt,
        "Proceed with 秘密?"
    );
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "bounded fixture observation outside workflow execution"
)]
async fn physical_history_flushes_a_saved_unterminated_record_without_following_the_live_stream() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let event = question_requested_with_options("question-source", "2026-07-20T00:00:01.000Z");
    *harness.runs.raw_history.lock() = Some((0, vec![Bytes::from(event.to_string())], true));
    let execution = harness.execution();
    let invocation = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        execution.read(Some(&auth()), "wrun_invocation"),
    )
    .await
    .expect("unterminated recorded tail ends the read")
    .unwrap()
    .unwrap();
    assert!(matches!(
        invocation.state,
        AgentInvocationState::InputRequired { .. }
    ));
}

#[tokio::test]
async fn physical_history_never_consumes_a_later_chunk_beyond_the_captured_tail() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    let question = question_requested_with_options("question-source", "2026-07-20T00:00:01.000Z");
    let later = turn_started("later", 1, "turn_2");
    *harness.runs.raw_history.lock() = Some((
        0,
        vec![
            Bytes::from(format!("{question}\n")),
            Bytes::from(format!("{later}\n")),
        ],
        true,
    ));
    let invocation = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        invocation.state,
        AgentInvocationState::InputRequired { .. }
    ));
}

#[tokio::test]
async fn physical_history_refuses_a_short_prefix_instead_of_projecting_false_absence() {
    let harness = Harness::new();
    harness.runs.resolve_run(run(InvocationRunStatus::Running));
    *harness.runs.raw_history.lock() = Some((1, vec![Bytes::from_static(b"\n")], false));
    let error = harness
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "Invocation history ended before its recorded tail."
    );
    assert!(harness.delivered().is_empty());
}

#[tokio::test]
async fn physical_history_validates_its_tail_before_polling_a_live_source() {
    for tail in [-2, i64::MAX] {
        let harness = Harness::new();
        harness.runs.resolve_run(run(InvocationRunStatus::Running));
        *harness.runs.raw_history.lock() = Some((tail, Vec::new(), true));
        let error = harness
            .execution()
            .read(Some(&auth()), "wrun_invocation")
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Invocation history has an invalid recorded tail."
        );
    }
}
