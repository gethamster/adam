//! Native committed step-stream terminals when a same-owner delivery supersedes generation.
//! One real SQLite Session runtime; provider parts are gated rather than terminal events fabricated.
#![allow(clippy::disallowed_methods)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage};
use adam_channel::session::{
    Session, SessionDeliveryOptions, SessionHandleMetadata, SessionSendOptions,
    create_attach_session_fn,
};
use adam_definitions::BoxFuture;
use adam_model::{
    FinishReason, LanguageModel, ModelRequest, ModelResult, ModelStream, ModelStreamPart,
    ModelUsage,
};
use adam_protocol::{
    CancelCommand, RunMode, SessionAuthContext, SessionSendCommandResult, UserContent,
};
use adam_test_runtime::{TestApp, TestRuntime, TestSession};
use futures::FutureExt;
use serde_json::{Value, json};

const NORMAL_INPUT: u64 = 7;
const NORMAL_OUTPUT: u64 = 11;
const OBSERVED_INPUT: u64 = 31;
const OBSERVED_OUTPUT: u64 = 17;

struct Gate {
    observe_finish: bool,
    entered: AtomicBool,
    dropped: AtomicBool,
    stale_tail_reached: AtomicBool,
    release: tokio::sync::Semaphore,
}

impl Gate {
    fn new(observe_finish: bool) -> Arc<Self> {
        Arc::new(Self {
            observe_finish,
            entered: AtomicBool::new(false),
            dropped: AtomicBool::new(false),
            stale_tail_reached: AtomicBool::new(false),
            release: tokio::sync::Semaphore::new(0),
        })
    }
}

struct Scenario {
    label: &'static str,
    gates: Vec<Arc<Gate>>,
    requests: Mutex<Vec<ModelRequest>>,
}
impl Scenario {
    fn new(label: &'static str, finishes: &[bool]) -> Arc<Self> {
        Arc::new(Self {
            label,
            gates: finishes.iter().map(|finish| Gate::new(*finish)).collect(),
            requests: Mutex::default(),
        })
    }
    fn input(&self, stage: usize) -> String {
        format!("OPEN-{}-stage-{stage}", self.label)
    }
    fn correction(&self, stage: usize) -> String {
        format!("CORRECT-{}-stage-{stage}", self.label)
    }
}

struct DropStream(Arc<Gate>);
impl Drop for DropStream {
    fn drop(&mut self) {
        self.0.dropped.store(true, Ordering::Release);
    }
}

struct GatedStream {
    parts: VecDeque<ModelStreamPart>,
    emitted: usize,
    gate_at: usize,
    gate: Arc<Gate>,
    _drop: DropStream,
}

fn finish(input: u64, output: u64, read: u64, write: u64) -> ModelStreamPart {
    ModelStreamPart::Finish {
        finish_reason: FinishReason::Stop,
        usage: ModelUsage {
            input_tokens: input,
            output_tokens: output,
            cache_read_tokens: read,
            cache_write_tokens: write,
            ..Default::default()
        },
        provider_metadata: None,
    }
}

fn observed_input_total() -> u64 {
    ModelUsage {
        input_tokens: OBSERVED_INPUT,
        cache_read_tokens: 5,
        cache_write_tokens: 3,
        ..Default::default()
    }
    .total_input_tokens()
}

fn text(text: String) -> Vec<ModelStreamPart> {
    vec![
        ModelStreamPart::TextStart {
            id: "answer".into(),
            provider_metadata: None,
        },
        ModelStreamPart::TextDelta {
            id: "answer".into(),
            delta: text,
        },
        ModelStreamPart::TextEnd {
            id: "answer".into(),
            provider_metadata: None,
        },
    ]
}

fn pending_stream(gate: Arc<Gate>) -> ModelStream {
    let mut parts = vec![ModelStreamPart::StreamStart { warnings: vec![] }];
    if gate.observe_finish {
        // A genuine typed receipt is yielded and consumed before the stream's next poll parks.
        // No text or tool effect has been admitted, and the stream has not ended successfully.
        parts.push(finish(OBSERVED_INPUT, OBSERVED_OUTPUT, 5, 3));
    }
    let gate_at = parts.len();
    parts.extend(text("STALE-PROVIDER-TAIL-MUST-NEVER-BE-PUBLISHED".into()));
    parts.push(finish(999, 999, 999, 999));
    let state = GatedStream {
        parts: parts.into(),
        emitted: 0,
        gate_at,
        _drop: DropStream(gate.clone()),
        gate,
    };
    Box::pin(futures::stream::unfold(state, |mut state| async move {
        if state.emitted == state.gate_at {
            state.gate.entered.store(true, Ordering::Release);
            state.gate.release.acquire().await.unwrap().forget();
            state.gate.stale_tail_reached.store(true, Ordering::Release);
        }
        let part = state.parts.pop_front()?;
        state.emitted += 1;
        Some((Ok(part), state))
    }))
}

struct ControlledModel(Vec<Arc<Scenario>>);
impl LanguageModel for ControlledModel {
    fn provider(&self) -> &str {
        "eve-mock"
    }
    fn model_id(&self) -> &str {
        "native-steered-step-completion"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        let prompt = serde_json::to_string(&request.messages).unwrap();
        let scenario = self
            .0
            .iter()
            .find(|scenario| prompt.contains(scenario.label))
            .expect("the actual provider request belongs to one fixture session")
            .clone();
        let index = {
            let mut requests = scenario.requests.lock().unwrap();
            requests.push(request);
            requests.len() - 1
        };
        let stream = if index.is_multiple_of(2) {
            pending_stream(
                scenario
                    .gates
                    .get(index / 2)
                    .expect("unexpected extra provider generation")
                    .clone(),
            )
        } else {
            let mut parts = text(format!("FINAL-{}-stage-{}", scenario.label, index / 2));
            parts.push(finish(NORMAL_INPUT, NORMAL_OUTPUT, 0, 0));
            Box::pin(futures::stream::iter(parts.into_iter().map(Ok))) as ModelStream
        };
        Box::pin(async move { Ok(stream) })
    }
}

fn actor() -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{}, "authenticator":"fixture", "principalType":"user", "principalId":"alice"})).unwrap()
}

async fn wait(label: &str, ready: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {label}"));
}

async fn create(runtime: &TestRuntime, scenario: &Scenario) -> (TestSession, Session) {
    let session = runtime
        .create_session(RunInput::new(
            ChannelAdapter::bare("http"),
            Some(actor()),
            RunInputMessage {
                message: Some(UserContent::text(scenario.input(0))),
                ..Default::default()
            },
            RunMode::Conversation,
        ))
        .await;
    let attach =
        create_attach_session_fn(runtime.runtime.clone(), SessionHandleMetadata::default());
    let handle = attach(&session.session_id);
    (session, handle)
}

async fn send_and_append(runtime: &TestRuntime, handle: &Session, message: String) {
    let before = adam_workflow::store::load_all_events(runtime.engine.store().as_ref(), &handle.id)
        .await
        .unwrap()
        .last()
        .map(|event| event.slot)
        .unwrap_or(0);
    let accepted = handle
        .send(
            message.clone(),
            SessionSendOptions {
                delivery: SessionDeliveryOptions {
                    auth: Some(actor()),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(accepted, SessionSendCommandResult::Accepted { session_id, .. } if session_id == handle.id)
    );
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let events = adam_workflow::store::load_all_events(runtime.engine.store().as_ref(), &handle.id).await.unwrap();
            if events.iter().any(|event| event.slot > before && matches!(&event.data,
                adam_workflow::EventData::HookReceived { payload, .. } if payload.to_string().contains(&message))) { break; }
            tokio::task::yield_now().await;
        }
    }).await.expect("the same-owner SessionHandle command must actually append before the stream is released");
}

fn kind<'a>(events: &'a [Value], name: &str) -> Vec<&'a Value> {
    events
        .iter()
        .filter(|event| event["type"] == name)
        .collect()
}

async fn usage(
    runtime: &TestRuntime,
    id: &str,
    expected_steps: usize,
) -> adam_harness::turn_tag_state::TurnUsageState {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let steps = runtime.steps(id).await;
            let completed: Vec<_> = steps
                .iter()
                .filter(|step| {
                    step.step_name == "turnStep"
                        && step.status == adam_workflow::StepStatus::Completed
                })
                .collect();
            if completed.len() < expected_steps {
                tokio::task::yield_now().await;
                continue;
            }
            let output = completed.last().unwrap().output.as_ref().unwrap();
            let output = output.get("ok").unwrap_or(output);
            let durable: adam_session::durable_session_store::DurableSessionState =
                serde_json::from_value(output["sessionState"].clone()).unwrap();
            return adam_harness::turn_tag_state::get_turn_usage_state(
                durable.session().state.as_ref(),
            )
            .unwrap();
        }
    })
    .await
    .expect("actual owning turn steps commit their once-only usage")
}

async fn steered_turn(
    runtime: &TestRuntime,
    session: &mut TestSession,
    handle: &Session,
    scenario: &Arc<Scenario>,
    stage: usize,
) {
    let gate = &scenario.gates[stage];
    let mut events = session
        .next_until("actual announced provider step", |event| {
            event["type"] == "step.started" && event["data"]["stepIndex"] == 0
        })
        .await;
    let started = kind(&events, "step.started")[0];
    let turn = started["data"]["turnId"].as_str().unwrap().to_owned();
    let sequence = started["data"]["sequence"].clone();
    wait(
        "provider stream's genuine receipt/no-receipt boundary",
        || gate.entered.load(Ordering::Acquire),
    )
    .await;
    let correction = scenario.correction(stage);
    send_and_append(runtime, handle, correction.clone()).await;
    wait(
        "interrupted provider stream drops and next request starts",
        || {
            gate.dropped.load(Ordering::Acquire)
                && scenario.requests.lock().unwrap().len() == (stage + 1) * 2
        },
    )
    .await;
    gate.release.add_permits(1);
    events.extend(session.next_turn().await);
    let started = kind(&events, "step.started");
    let ended = kind(&events, "step.completed");
    assert_eq!(started.len(), 2, "one original and one corrected step");
    assert_eq!(
        ended.len(),
        2,
        "every announced step has exactly one terminal"
    );
    assert_eq!(ended[0]["data"]["finishReason"], "other");
    assert_eq!(ended[0]["data"]["stepIndex"], 0);
    assert_eq!(ended[1]["data"]["finishReason"], "stop");
    assert_eq!(ended[1]["data"]["stepIndex"], 1);
    for event in started.into_iter().chain(ended.iter().copied()) {
        assert_eq!(event["data"]["turnId"], turn);
        assert_eq!(event["data"]["sequence"], sequence);
    }
    let old_terminal = events
        .iter()
        .position(|event| event["type"] == "step.completed" && event["data"]["stepIndex"] == 0)
        .unwrap();
    let correction_received = events
        .iter()
        .position(|event| {
            event["type"] == "message.received" && event["data"]["message"] == correction
        })
        .unwrap();
    let new_started = events
        .iter()
        .position(|event| event["type"] == "step.started" && event["data"]["stepIndex"] == 1)
        .unwrap();
    assert!(old_terminal < correction_received && correction_received < new_started);
    let complete = kind(&events, "turn.completed");
    assert_eq!(complete.len(), 1);
    assert_eq!(complete[0]["data"]["turnId"], turn);
    assert!(!events.iter().any(|event| matches!(
        event["type"].as_str(),
        Some("turn.failed" | "step.failed" | "turn.cancelled" | "session.failed")
    )));
    assert!(
        !serde_json::to_string(&events)
            .unwrap()
            .contains("STALE-PROVIDER-TAIL")
    );
    assert!(!gate.stale_tail_reached.load(Ordering::Acquire));
    if gate.observe_finish {
        assert_eq!(
            ended[0]["data"]["usage"]["inputTokens"],
            observed_input_total()
        );
        assert_eq!(ended[0]["data"]["usage"]["outputTokens"], OBSERVED_OUTPUT);
        assert_eq!(ended[0]["data"]["usage"]["cacheReadTokens"], 5);
        assert_eq!(ended[0]["data"]["usage"]["cacheWriteTokens"], 3);
    } else {
        assert!(
            ended[0]["data"]["usage"].is_null(),
            "no typed Finish is not estimated/zero usage"
        );
    }
    assert_eq!(ended[1]["data"]["usage"]["inputTokens"], NORMAL_INPUT);
    assert_eq!(ended[1]["data"]["usage"]["outputTokens"], NORMAL_OUTPUT);
    let requests = scenario.requests.lock().unwrap();
    let prompt = serde_json::to_string(&requests[stage * 2 + 1].messages).unwrap();
    assert!(prompt.contains(&correction));
    assert!(!prompt.contains("STALE-PROVIDER-TAIL"));
}

async fn cancel_control(runtime: &TestRuntime, scenario: &Arc<Scenario>) {
    let (mut session, handle) = create(runtime, scenario).await;
    let mut events = session
        .next_until("open step before explicit cancel", |event| {
            event["type"] == "step.started"
        })
        .await;
    let turn = kind(&events, "step.started")[0]["data"]["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    wait("pending provider before explicit cancel", || {
        scenario.gates[0].entered.load(Ordering::Acquire)
    })
    .await;
    handle
        .cancel(CancelCommand {
            turn_id: Some(turn.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    events.extend(session.next_turn().await);
    wait("explicit turn abort drops provider stream", || {
        scenario.gates[0].dropped.load(Ordering::Acquire)
    })
    .await;
    scenario.gates[0].release.add_permits(1);
    assert_eq!(scenario.requests.lock().unwrap().len(), 1);
    assert_eq!(kind(&events, "step.started").len(), 1);
    assert!(
        events
            .iter()
            .any(|event| event["type"] == "turn.cancelled" && event["data"]["turnId"] == turn)
    );
    assert!(
        !events
            .iter()
            .any(|event| event["type"] == "step.completed"
                && event["data"]["finishReason"] == "other"),
        "explicit cancellation must not masquerade as steering completion"
    );
    assert!(!scenario.gates[0].stale_tail_reached.load(Ordering::Acquire));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_steering_closes_the_announced_step_before_correction_and_charges_only_observed_usage()
 {
    let absent = Scenario::new("no-finish-case", &[false]);
    let observed = Scenario::new("observed-finish-case", &[true, false]);
    let cancelled = Scenario::new("explicit-cancel-case", &[false]);
    let directory = tempfile::tempdir().unwrap();
    let sqlite = Arc::new(
        adam_workflow::SqliteStore::open(directory.path().join("session.sqlite"))
            .await
            .unwrap(),
    );
    let runtime = TestRuntime::start(
        TestApp::named("steered-step-completion")
            .with_model(Arc::new(ControlledModel(vec![
                absent.clone(),
                observed.clone(),
                cancelled.clone(),
            ])))
            .with_store({
                let sqlite = sqlite.clone();
                move |_| sqlite
            }),
    )
    .await;
    let outcome = std::panic::AssertUnwindSafe(async {
        let (mut session, handle) = create(&runtime, &absent).await;
        steered_turn(&runtime, &mut session, &handle, &absent, 0).await;
        let totals = usage(&runtime, &session.session_id, 2).await;
        assert_eq!(totals.session.input_tokens, NORMAL_INPUT);
        assert_eq!(totals.session.output_tokens, NORMAL_OUTPUT);
        assert_eq!(totals.session.cache_read_tokens, 0);
        assert_eq!(totals.session.cache_write_tokens, 0);

        let (mut session, handle) = create(&runtime, &observed).await;
        steered_turn(&runtime, &mut session, &handle, &observed, 0).await;
        let totals = usage(&runtime, &session.session_id, 2).await;
        assert_eq!(
            totals.session.input_tokens,
            observed_input_total() + NORMAL_INPUT
        );
        assert_eq!(
            totals.session.output_tokens,
            OBSERVED_OUTPUT + NORMAL_OUTPUT
        );
        assert_eq!(totals.session.cache_read_tokens, 5);
        assert_eq!(totals.session.cache_write_tokens, 3);
        // A genuinely later turn in this same session retains old paid totals, but its new
        // interrupted attempt has no Finish. Its terminal must not borrow those earlier totals.
        send_and_append(&runtime, &handle, observed.input(1)).await;
        steered_turn(&runtime, &mut session, &handle, &observed, 1).await;
        let totals = usage(&runtime, &session.session_id, 4).await;
        assert_eq!(
            totals.session.input_tokens,
            observed_input_total() + NORMAL_INPUT * 2
        );
        assert_eq!(
            totals.session.output_tokens,
            OBSERVED_OUTPUT + NORMAL_OUTPUT * 2
        );
        assert_eq!(totals.session.cache_read_tokens, 5);
        assert_eq!(totals.session.cache_write_tokens, 3);
        cancel_control(&runtime, &cancelled).await;
    })
    .catch_unwind()
    .await;
    runtime.shutdown().await;
    sqlite.pool().close().await;
    if let Err(error) = outcome {
        let retained = directory.keep();
        eprintln!(
            "QUIESCENT_FAILED_STEERED_STEP_SQLITE {}",
            retained.display()
        );
        std::panic::resume_unwind(error);
    }
}
