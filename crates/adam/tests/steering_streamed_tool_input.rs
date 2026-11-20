//! Native SQLite/Session steering against actual partially streamed local tool input (#6257).
//! A gated language-model stream supplies provider parts; only the registered tool owns effects.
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
use adam_definitions::tool::{ToolDefinition, ToolOutcome};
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

const TOOL: &str = "save_script";
const CALL: &str = "streamed-script-call";
const PREFIX: &str = r#"{"script":"print("#;
const RESULT: &str = "ACTUAL-SCRIPT-SAVED";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Timing {
    LocalInput,
    StartOnly,
    ProviderInput,
    ExplicitCancel,
}

struct Case {
    label: &'static str,
    timing: Timing,
    gate: tokio::sync::Semaphore,
    waiting_at_gate: AtomicBool,
    first_stream_dropped: AtomicBool,
    first_stream_finished: AtomicBool,
    requests: Mutex<Vec<ModelRequest>>,
}

impl Case {
    fn new(label: &'static str, timing: Timing) -> Arc<Self> {
        Arc::new(Self {
            label,
            timing,
            gate: tokio::sync::Semaphore::new(0),
            waiting_at_gate: AtomicBool::new(false),
            first_stream_dropped: AtomicBool::new(false),
            first_stream_finished: AtomicBool::new(false),
            requests: Mutex::default(),
        })
    }
    fn opening(&self) -> String {
        format!("OPEN-{}", self.label)
    }
    fn correction(&self) -> String {
        format!(
            "CORRECT-{}: preserve the original script and use this instruction next",
            self.label
        )
    }
}

struct StreamDrop(Arc<Case>);
impl Drop for StreamDrop {
    fn drop(&mut self) {
        self.0.first_stream_dropped.store(true, Ordering::Release);
    }
}

struct Script {
    parts: VecDeque<ModelStreamPart>,
    prefix_parts: usize,
    emitted: usize,
    gate_passed: bool,
    case: Arc<Case>,
    _drop: StreamDrop,
}

fn original_input() -> Value {
    json!({"script":"print('original')\n"})
}

fn finish(reason: FinishReason) -> ModelStreamPart {
    ModelStreamPart::Finish {
        finish_reason: reason,
        usage: ModelUsage {
            input_tokens: 3,
            output_tokens: 5,
            ..Default::default()
        },
        provider_metadata: None,
    }
}

fn first_stream(case: Arc<Case>) -> ModelStream {
    let provider = case.timing == Timing::ProviderInput;
    let mut parts = vec![ModelStreamPart::ToolInputStart {
        id: CALL.into(),
        tool_name: TOOL.into(),
        provider_executed: provider,
    }];
    if case.timing != Timing::StartOnly {
        parts.push(ModelStreamPart::ToolInputDelta {
            id: CALL.into(),
            delta: PREFIX.into(),
        });
    }
    let prefix_parts = parts.len();
    let raw = serde_json::to_string(&original_input()).unwrap();
    assert!(raw.starts_with(PREFIX));
    parts.extend([
        ModelStreamPart::ToolInputDelta {
            id: CALL.into(),
            delta: if case.timing == Timing::StartOnly {
                raw.clone()
            } else {
                raw[PREFIX.len()..].into()
            },
        },
        ModelStreamPart::ToolInputEnd { id: CALL.into() },
        ModelStreamPart::ToolCall {
            tool_call_id: CALL.into(),
            tool_name: TOOL.into(),
            input: original_input(),
            raw_input: raw,
            provider_executed: provider,
            invalid: None,
            provider_metadata: None,
        },
        finish(FinishReason::ToolCalls),
    ]);
    let script = Script {
        parts: parts.into(),
        prefix_parts,
        emitted: 0,
        gate_passed: false,
        _drop: StreamDrop(case.clone()),
        case,
    };
    Box::pin(futures::stream::unfold(script, |mut script| async move {
        if script.emitted == script.prefix_parts && !script.gate_passed {
            script.case.waiting_at_gate.store(true, Ordering::Release);
            script.case.gate.acquire().await.unwrap().forget();
            script.gate_passed = true;
        }
        let part = script.parts.pop_front()?;
        script.emitted += 1;
        if matches!(part, ModelStreamPart::Finish { .. }) {
            script
                .case
                .first_stream_finished
                .store(true, Ordering::Release);
        }
        Some((Ok(part), script))
    }))
}

struct NativeModel(Vec<Arc<Case>>);
impl LanguageModel for NativeModel {
    fn provider(&self) -> &str {
        "eve-mock"
    }
    fn model_id(&self) -> &str {
        "native-streamed-tool-input"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        let prompt = serde_json::to_string(&request.messages).unwrap();
        let case = self
            .0
            .iter()
            .find(|case| prompt.contains(case.label))
            .expect("the actual model request retains its case's human input")
            .clone();
        let first = {
            let mut requests = case.requests.lock().unwrap();
            requests.push(request);
            requests.len() == 1
        };
        let stream = if first {
            first_stream(case)
        } else {
            Box::pin(futures::stream::iter([
                Ok(ModelStreamPart::TextStart {
                    id: "final".into(),
                    provider_metadata: None,
                }),
                Ok(ModelStreamPart::TextDelta {
                    id: "final".into(),
                    delta: format!("FINAL-{}", case.label),
                }),
                Ok(ModelStreamPart::TextEnd {
                    id: "final".into(),
                    provider_metadata: None,
                }),
                Ok(finish(FinishReason::Stop)),
            ])) as ModelStream
        };
        Box::pin(async move { Ok(stream) })
    }
}

fn actor() -> SessionAuthContext {
    serde_json::from_value(
        json!({"attributes":{}, "authenticator":"fixture", "principalId":"alice", "principalType":"user"}),
    )
    .unwrap()
}

async fn until(label: &str, ready: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {label}"));
}

async fn session(runtime: &TestRuntime, case: &Case) -> (TestSession, Session) {
    let session = runtime
        .create_session(RunInput::new(
            ChannelAdapter::bare("http"),
            Some(actor()),
            RunInputMessage {
                message: Some(UserContent::text(case.opening())),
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

async fn send_and_confirm_inbox(runtime: &TestRuntime, handle: &Session, case: &Case) {
    let before = adam_workflow::store::load_all_events(runtime.engine.store().as_ref(), &handle.id)
        .await
        .unwrap()
        .last()
        .map(|event| event.slot)
        .unwrap_or(0);
    let correction = case.correction();
    let accepted = handle
        .send(
            correction.clone(),
            SessionSendOptions {
                delivery: SessionDeliveryOptions {
                    auth: Some(actor()),
                    delivery_id: Some(format!("steering-{}", case.label)),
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
            let events =
                adam_workflow::store::load_all_events(runtime.engine.store().as_ref(), &handle.id)
                    .await
                    .unwrap();
            if events.iter().any(|event| {
                event.slot > before
                    && matches!(&event.data,
                adam_workflow::EventData::HookReceived { payload, .. }
                    if payload.to_string().contains(&correction))
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("actual same-owner steering must append to this Session inbox before gate release");
}

fn assert_one_turn(events: &[Value], expected: &str) {
    let started: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "turn.started")
        .collect();
    let completed: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "turn.completed")
        .collect();
    assert_eq!(started.len(), 1);
    assert_eq!(completed.len(), 1);
    assert_eq!(started[0]["data"]["turnId"], expected);
    assert_eq!(completed[0]["data"]["turnId"], expected);
    assert!(!events.iter().any(|event| matches!(
        event["type"].as_str(),
        Some("turn.failed" | "session.failed" | "turn.cancelled")
    )));
}

fn tool_results(request: &ModelRequest) -> Vec<Value> {
    request
        .messages
        .iter()
        .filter_map(|message| {
            let message = serde_json::to_value(message).unwrap();
            (message["role"] == "tool").then_some(message)
        })
        .flat_map(|message| message["content"].as_array().unwrap().clone())
        .filter(|part| part["toolCallId"] == CALL && part["toolName"] == TOOL)
        .collect()
}

async fn protected_input(runtime: &TestRuntime, case: &Arc<Case>, executed: &Mutex<Vec<Value>>) {
    let (mut session, handle) = session(runtime, case).await;
    let mut events = session
        .next_until("committed local input prefix", |event| {
            event["type"] == "action.input.appended" && event["data"]["inputTextDelta"] == PREFIX
        })
        .await;
    let prefix = events
        .iter()
        .find(|event| event["type"] == "action.input.appended")
        .unwrap();
    let turn = prefix["data"]["turnId"].as_str().unwrap().to_owned();
    assert_eq!(prefix["data"]["callId"], CALL);
    assert_eq!(prefix["data"]["toolName"], TOOL);
    until("first stream gated after input publication", || {
        case.waiting_at_gate.load(Ordering::Acquire)
    })
    .await;
    assert!(executed.lock().unwrap().is_empty());
    send_and_confirm_inbox(runtime, &handle, case).await;
    assert_eq!(case.requests.lock().unwrap().len(), 1);
    assert!(!case.first_stream_finished.load(Ordering::Acquire));
    case.gate.add_permits(1);
    events.extend(session.next_turn().await);
    assert_one_turn(&events, &turn);
    assert_eq!(executed.lock().unwrap().as_slice(), &[original_input()]);
    assert!(case.first_stream_finished.load(Ordering::Acquire));
    let requests = case.requests.lock().unwrap();
    assert_eq!(
        requests.len(),
        2,
        "one original input generation and one next-step answer"
    );
    assert!(
        serde_json::to_string(&requests[1].messages)
            .unwrap()
            .contains(&case.correction())
    );
    let results = tool_results(&requests[1]);
    assert_eq!(results.len(), 1);
    assert!(results[0].to_string().contains(RESULT));
    let input: String = events
        .iter()
        .filter(|event| event["type"] == "action.input.appended")
        .map(|event| event["data"]["inputTextDelta"].as_str().unwrap())
        .collect();
    assert_eq!(
        serde_json::from_str::<Value>(&input).unwrap(),
        original_input()
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "action.result")
            .count(),
        1
    );
}

async fn interruptible_input(
    runtime: &TestRuntime,
    case: &Arc<Case>,
    executed: &Mutex<Vec<Value>>,
) {
    let (mut session, handle) = session(runtime, case).await;
    until(
        "provider has yielded start/prefix and reached its gate",
        || case.waiting_at_gate.load(Ordering::Acquire),
    )
    .await;
    send_and_confirm_inbox(runtime, &handle, case).await;
    until(
        "native steering drops unprotected stream and admits the corrected generation",
        || {
            case.first_stream_dropped.load(Ordering::Acquire)
                && case.requests.lock().unwrap().len() == 2
        },
    )
    .await;
    case.gate.add_permits(1);
    let events = session.next_turn().await;
    let turn = events
        .iter()
        .find(|event| event["type"] == "turn.started")
        .unwrap()["data"]["turnId"]
        .as_str()
        .unwrap();
    assert_one_turn(&events, turn);
    assert!(
        !events
            .iter()
            .any(|event| event["type"] == "action.input.appended")
    );
    assert!(!case.first_stream_finished.load(Ordering::Acquire));
    assert_eq!(executed.lock().unwrap().as_slice(), &[original_input()]);
    let requests = case.requests.lock().unwrap();
    assert!(
        serde_json::to_string(&requests[1].messages)
            .unwrap()
            .contains(&case.correction())
    );
    assert!(tool_results(&requests[1]).is_empty());
}

async fn explicit_cancel(runtime: &TestRuntime, case: &Arc<Case>, executed: &Mutex<Vec<Value>>) {
    let (mut session, handle) = session(runtime, case).await;
    let mut events = session
        .next_until("local input before explicit cancellation", |event| {
            event["type"] == "action.input.appended" && event["data"]["inputTextDelta"] == PREFIX
        })
        .await;
    let turn = events
        .iter()
        .find(|event| event["type"] == "turn.started")
        .unwrap()["data"]["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    handle
        .cancel(CancelCommand {
            turn_id: Some(turn.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    events.extend(session.next_turn().await);
    assert!(
        events
            .iter()
            .any(|event| event["type"] == "turn.cancelled" && event["data"]["turnId"] == turn)
    );
    until(
        "explicit cancellation drops even the protected input stream",
        || case.first_stream_dropped.load(Ordering::Acquire),
    )
    .await;
    case.gate.add_permits(1);
    assert!(!case.first_stream_finished.load(Ordering::Acquire));
    assert_eq!(case.requests.lock().unwrap().len(), 1);
    assert_eq!(executed.lock().unwrap().as_slice(), &[original_input()]);
    // Native cancellation settles the admitted partial call as unknown, without execution.
    let results: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "action.result")
        .collect();
    assert_eq!(results.len(), 1);
    let result = &results[0]["data"];
    assert_eq!(result["status"], "failed");
    assert_eq!(result["error"]["code"], "MODEL_CALL_ATTEMPT_ABANDONED");
    assert_eq!(result["result"]["callId"], CALL);
    assert_eq!(result["result"]["toolName"], TOOL);
    assert_eq!(result["result"]["isError"], true);
    assert_eq!(result["turnId"], turn);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_streamed_local_tool_input_defers_steering_but_preserves_interrupt_and_cancel_controls()
 {
    let cases = vec![
        Case::new("protected-local-input", Timing::LocalInput),
        Case::new("start-only-control", Timing::StartOnly),
        Case::new("provider-input-control", Timing::ProviderInput),
        Case::new("cancel-local-input", Timing::ExplicitCancel),
    ];
    let executed: Arc<Mutex<Vec<Value>>> = Arc::default();
    let recorded = executed.clone();
    let tool = ToolDefinition::new("Save the complete original script exactly once", json!({
        "type":"object", "properties":{"script":{"type":"string"}}, "required":["script"], "additionalProperties":false
    }).as_object().unwrap().clone(), Arc::new(move |input, _ctx| {
        let recorded = recorded.clone();
        Box::pin(async move {
            recorded.lock().unwrap().push(input.clone());
            Ok(ToolOutcome::Value(json!({"saved":RESULT,"input":input})))
        })
    }));
    let directory = tempfile::tempdir().unwrap();
    let sqlite = Arc::new(
        adam_workflow::SqliteStore::open(directory.path().join("session.sqlite"))
            .await
            .unwrap(),
    );
    let runtime = TestRuntime::start(
        TestApp::named("streamed-local-tool-input")
            .with_model(Arc::new(NativeModel(cases.clone())))
            .with_tool(TOOL, tool)
            .with_store({
                let sqlite = sqlite.clone();
                move |_| sqlite
            }),
    )
    .await;
    let outcome = std::panic::AssertUnwindSafe(async {
        protected_input(&runtime, &cases[0], &executed).await;
        interruptible_input(&runtime, &cases[1], &executed).await;
        interruptible_input(&runtime, &cases[2], &executed).await;
        explicit_cancel(&runtime, &cases[3], &executed).await;
    })
    .catch_unwind()
    .await;
    runtime.shutdown().await;
    sqlite.pool().close().await;
    if let Err(error) = outcome {
        let retained = directory.keep();
        eprintln!(
            "QUIESCENT_FAILED_STREAMED_INPUT_SQLITE {}",
            retained.display()
        );
        std::panic::resume_unwind(error);
    }
}
