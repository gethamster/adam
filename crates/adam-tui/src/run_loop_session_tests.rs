//! Ports of eve's `runner.test.ts` session-plumbing cases that need the whole runner loop — the
//! idle session follow (`EveTUIRunner idle session follow`), connection authorization
//! (`EveTUIRunner connection authorization`), registry handoffs (`registryHandoffAddress`), the
//! subagent child-stream pump, and `/traces` — driven through the live
//! [`ClientTurnSource`] over a scripted HTTP transport.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adam_client::transport::{Method, ScriptedResponse, ScriptedTransport, TransportRequest};
use adam_client::types::ClientOptions;
use parking_lot::Mutex;
use serde_json::{Value, json};

use crate::client_turns::{ClientTurnSource, registry_handoff_address};
use crate::runner::{
    AgentTUIInputQuestion, AgentTUIInputQuestionResponse, AgentTUIRenderer, AgentTUISessionOptions,
    AgentTUIStreamEvent, AgentTUIStreamResult, AgentTUIToolApprovalRequest,
    AgentTUIToolApprovalResponse, ConnectionAuthUpdate, RendererFuture, RunnerOptions,
};
use crate::subagent_pump::{SubagentStepUpdate, SubagentToolUpdate, SubagentView};
use crate::target::{DevelopmentTargetBase, DevelopmentTuiTarget};

// ---- a scripted eve server ----------------------------------------------------------------

type Recorded = (Method, String, Option<Value>);

/// Streams are keyed by `(session, startIndex, POSTs to that session so far)`, so the idle
/// follow and a later send can read the same cursor position and see different content.
#[derive(Default)]
struct Server {
    ids: Mutex<Vec<String>>,
    streams: HashMap<(String, i64, usize), Vec<Value>>,
    posts: Mutex<HashMap<String, usize>>,
    requests: Mutex<Vec<Recorded>>,
}

impl Server {
    fn new(ids: &[&str], streams: Vec<((&str, i64, usize), Vec<Value>)>) -> Arc<Self> {
        Arc::new(Self {
            ids: Mutex::new(ids.iter().map(|id| (*id).to_string()).collect()),
            streams: streams
                .into_iter()
                .map(|((id, start, posts), events)| ((id.to_string(), start, posts), events))
                .collect(),
            ..Self::default()
        })
    }

    fn respond(&self, request: &TransportRequest) -> ScriptedResponse {
        let body = request
            .body
            .as_ref()
            .and_then(|body| serde_json::from_slice(body).ok());
        self.requests
            .lock()
            .push((request.method, request.url.clone(), body));
        let path = request.url.split('?').next().unwrap_or_default();
        if !path.contains("/eve/v1/session") {
            // `/eve/v1/info` and the rest: this server only speaks sessions.
            return ScriptedResponse::text(404, "not found");
        }
        let rest = path
            .split("/eve/v1/session")
            .nth(1)
            .unwrap_or_default()
            .trim_start_matches('/');
        let segments: Vec<&str> = rest.split('/').filter(|s| !s.is_empty()).collect();
        match segments.as_slice() {
            [] => {
                let mut ids = self.ids.lock();
                if ids.is_empty() {
                    return ScriptedResponse::text(500, "no session ids left");
                }
                let id = ids.remove(0);
                *self.posts.lock().entry(id.clone()).or_default() += 1;
                ScriptedResponse::json(
                    202,
                    json!({"sessionId": id, "deliveryId": format!("{id}-d0")}),
                )
            }
            [id] => {
                *self.posts.lock().entry((*id).to_string()).or_default() += 1;
                ScriptedResponse::json(
                    202,
                    json!({"sessionId": id, "deliveryId": format!("{id}-d")}),
                )
            }
            [id, "stream"] => {
                let start: i64 = request
                    .url
                    .split("startIndex=")
                    .nth(1)
                    .and_then(|rest| rest.split('&').next())
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(0);
                let posts = self.posts.lock().get(*id).copied().unwrap_or(0);
                let lines: Vec<String> = self
                    .streams
                    .get(&((*id).to_string(), start, posts))
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .enumerate()
                    .map(|(index, mut value)| {
                        if value.get("meta").is_none() {
                            value["meta"] = json!({
                                "at": "t",
                                "id": format!("{id}-{start}-{posts}-{index}"),
                                "deliveryIds": [format!("{id}-d0"), format!("{id}-d")],
                            });
                        }
                        value.to_string()
                    })
                    .collect();
                ScriptedResponse::ndjson(
                    200,
                    vec![("x-eve-stream-version".into(), "25".into())],
                    lines.iter().map(String::as_str).collect(),
                )
            }
            [id, "cancel"] => ScriptedResponse::json(
                200,
                json!({"ok": true, "status": "accepted", "sessionId": id}),
            ),
            _ => ScriptedResponse::text(404, "not found"),
        }
    }

    fn posts(&self) -> Vec<(String, Option<Value>)> {
        self.requests
            .lock()
            .iter()
            .filter(|(method, _, _)| matches!(method, Method::Post))
            .map(|(_, url, body)| {
                (
                    url.trim_start_matches("https://agent.example.com")
                        .to_string(),
                    body.clone(),
                )
            })
            .collect()
    }
}

fn source(server: Arc<Server>) -> Arc<ClientTurnSource> {
    let transport = ScriptedTransport::with_handler(move |request| server.respond(request));
    let client = adam_client::Client::with_transport(
        ClientOptions::new("https://agent.example.com"),
        Arc::new(transport),
        Arc::new(adam_client::clock::TokioSleeper),
    );
    Arc::new(ClientTurnSource::new(
        client,
        Arc::new(crate::env::ManualSleeper),
        true,
    ))
}

fn waiting() -> Value {
    json!({"type": "session.waiting", "data": {"continuationToken": "session-id", "wait": "next-user-message"}})
}

// ---- a recording renderer -----------------------------------------------------------------

type Condition = Box<dyn Fn(&Log) -> bool + Send + Sync>;

/// One scripted prompt read.
enum Step {
    /// Submits the text.
    Submit(&'static str),
    /// Closes the prompt (eve's `readPrompt` resolving `undefined`).
    Close,
    /// Keeps the prompt open until the condition holds (then submits or closes), or until the
    /// runner suspends it for a server-initiated request.
    Hold(Condition, Option<&'static str>),
}

#[derive(Default)]
struct Log {
    stream_events: Vec<AgentTUIStreamEvent>,
    idle_events: Vec<AgentTUIStreamEvent>,
    approvals: Vec<String>,
    auth_updates: Vec<(String, String)>,
    pending_counts: Vec<usize>,
    suspends: usize,
    results: Vec<String>,
    subagent: Vec<String>,
}

struct Recording {
    steps: Mutex<VecDeque<Step>>,
    log: Arc<Mutex<Log>>,
    suspended: AtomicBool,
    view: Arc<RecordingView>,
    setup: Arc<crate::tui_prompter::TuiPrompter>,
}

impl Recording {
    fn new(steps: Vec<Step>) -> Arc<Self> {
        let log: Arc<Mutex<Log>> = Arc::default();
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            view: Arc::new(RecordingView(log.clone())),
            log,
            suspended: AtomicBool::new(false),
            setup: Arc::new(crate::tui_prompter::TuiPrompter::new()),
        })
    }
}

struct RecordingView(Arc<Mutex<Log>>);

impl SubagentView for RecordingView {
    fn begin(&self, call_id: &str, name: &str) {
        self.0
            .lock()
            .subagent
            .push(format!("begin {call_id} {name}"));
    }
    fn background(&self, call_id: &str) {
        self.0.lock().subagent.push(format!("background {call_id}"));
    }
    fn upsert_step(&self, update: SubagentStepUpdate) {
        self.0.lock().subagent.push(format!(
            "step {} {:?} finalized={}",
            update.call_id, update.message, update.finalized
        ));
    }
    fn upsert_tool(&self, update: SubagentToolUpdate) {
        self.0
            .lock()
            .subagent
            .push(format!("tool {} {}", update.call_id, update.child_call_id));
    }
    fn remove_tool(&self, _call_id: &str, _child_call_id: &str) {}
    fn complete(&self, call_id: &str, authoritative: bool) {
        self.0
            .lock()
            .subagent
            .push(format!("complete {call_id} authoritative={authoritative}"));
    }
    fn mark_child_tool_call_id(&self, _call_id: &str) {}
}

impl AgentTUIRenderer for Recording {
    fn read_prompt<'a>(
        &'a self,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, Option<String>> {
        Box::pin(async move {
            let step = self.steps.lock().pop_front();
            match step {
                None | Some(Step::Close) => None,
                Some(Step::Submit(text)) => Some(text.to_string()),
                Some(Step::Hold(condition, then)) => {
                    for _ in 0..200_000 {
                        if self.suspended.swap(false, Ordering::SeqCst) {
                            return None;
                        }
                        if condition(&self.log.lock()) {
                            return then.map(str::to_string);
                        }
                        tokio::task::yield_now().await;
                    }
                    panic!("a held prompt never released");
                }
            }
        })
    }

    fn read_tool_approval<'a>(
        &'a self,
        request: AgentTUIToolApprovalRequest,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, AgentTUIToolApprovalResponse> {
        self.log.lock().approvals.push(request.approval_id);
        Box::pin(std::future::ready(AgentTUIToolApprovalResponse {
            approved: true,
            reason: None,
        }))
    }

    fn read_input_question<'a>(
        &'a self,
        _question: AgentTUIInputQuestion,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, Option<AgentTUIInputQuestionResponse>> {
        Box::pin(std::future::ready(None))
    }

    fn render_stream<'a>(
        &'a self,
        events: Vec<AgentTUIStreamEvent>,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, ()> {
        self.log.lock().stream_events.extend(events);
        Box::pin(std::future::ready(()))
    }

    fn render_idle_stream<'a>(
        &'a self,
        result: AgentTUIStreamResult,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, ()> {
        Box::pin(async move {
            use futures::StreamExt;
            let mut events = result.events;
            while let Some(event) = events.next().await {
                self.log.lock().idle_events.push(event);
            }
        })
    }

    fn render_command_result(&self, text: &str, _tone: crate::runner::ResultTone) {
        self.log.lock().results.push(text.to_string());
    }

    fn upsert_connection_auth(&self, update: ConnectionAuthUpdate) {
        self.log
            .lock()
            .auth_updates
            .push((update.name, update.state.to_string()));
    }

    fn set_connection_auth_pending_count(&self, count: usize) {
        self.log.lock().pending_counts.push(count);
    }

    fn suspend_prompt_for_input(&self) {
        self.log.lock().suspends += 1;
        self.suspended.store(true, Ordering::SeqCst);
    }

    fn subagents(&self) -> Option<&dyn SubagentView> {
        Some(self.view.as_ref())
    }

    fn renders_idle_streams(&self) -> bool {
        true
    }

    fn subagent_view(&self) -> Option<Arc<dyn SubagentView>> {
        Some(self.view.clone())
    }

    fn setup_flow(&self) -> Option<&dyn crate::setup_flow::SetupFlowRenderer> {
        Some(self.setup.as_ref())
    }
}

fn local_target() -> DevelopmentTuiTarget {
    DevelopmentTuiTarget::Local(DevelopmentTargetBase {
        server_url: "https://agent.example.com".into(),
        workspace_root: "/tmp/weather-agent".into(),
        agent_root: None,
    })
}

async fn run(renderer: Arc<Recording>, turns: Arc<ClientTurnSource>) {
    let mut options = RunnerOptions::new(local_target());
    options.renderer = Some(renderer);
    options.turns = Some(turns);
    options.ambient = crate::env::Ambient::fake(0, std::collections::BTreeMap::new());
    // A test's own deadline, so a regression fails instead of hanging.
    #[allow(clippy::disallowed_methods)]
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::runner::Runner::new(options).run(),
    )
    .await
    .expect("the runner finishes")
    .expect("run");
}

fn assistant_deltas(events: &[AgentTUIStreamEvent]) -> Vec<(String, String)> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentTUIStreamEvent::AssistantDelta { id, delta } => Some((id.clone(), delta.clone())),
            _ => None,
        })
        .collect()
}

// ---- registryHandoffAddress ---------------------------------------------------------------

#[test]
fn accepts_only_a_terminal_handoff_from_the_self_modification_registry_tool() {
    let handoff = json!({"status": "needs-terminal", "address": "channel/slack"});
    assert_eq!(
        registry_handoff_address(
            Some("self-modification__agent"),
            Some("registry_add"),
            &handoff
        )
        .as_deref(),
        Some("channel/slack")
    );
    assert_eq!(
        registry_handoff_address(Some("other__agent"), Some("registry_add"), &handoff),
        None
    );
    assert_eq!(
        registry_handoff_address(
            Some("self-modification__agent"),
            Some("registry_add"),
            &json!({"status": "installed", "address": "extension/browserbase"}),
        ),
        None
    );
    assert_eq!(
        registry_handoff_address(
            Some("self-modification__agent"),
            Some("other_tool"),
            &handoff
        ),
        None
    );
    assert_eq!(
        registry_handoff_address(None, Some("selfmod__registry_add"), &handoff).as_deref(),
        Some("channel/slack")
    );
}

/// A setup bridge recording every `/add` it is asked to open.
#[derive(Default)]
struct AddRecorder(Mutex<Vec<String>>);

impl crate::setup_bridge::SetupBridge for AddRecorder {
    fn login<'a>(
        &'a self,
        _renderer: &'a dyn crate::setup_flow::SetupFlowRenderer,
    ) -> crate::setup_bridge::BridgeFuture<'a, crate::setup_bridge::SetupOutcome> {
        Box::pin(std::future::ready(
            crate::setup_bridge::SetupOutcome::Cancelled,
        ))
    }
    fn add<'a>(
        &'a self,
        _renderer: &'a dyn crate::setup_flow::SetupFlowRenderer,
        query: &'a str,
    ) -> crate::setup_bridge::BridgeFuture<'a, crate::setup_bridge::SetupOutcome> {
        self.0.lock().push(query.to_string());
        Box::pin(std::future::ready(
            crate::setup_bridge::SetupOutcome::Completed {
                summary: format!("Added {query}."),
                requires_restart: false,
            },
        ))
    }
    fn deploy<'a>(
        &'a self,
        _renderer: &'a dyn crate::setup_flow::SetupFlowRenderer,
    ) -> crate::setup_bridge::BridgeFuture<'a, crate::setup_bridge::SetupOutcome> {
        Box::pin(std::future::ready(
            crate::setup_bridge::SetupOutcome::Cancelled,
        ))
    }
    fn run_wizard<'a>(
        &'a self,
        _renderer: &'a dyn crate::setup_flow::SetupFlowRenderer,
    ) -> crate::setup_bridge::BridgeFuture<'a, crate::setup_bridge::SetupOutcome> {
        Box::pin(std::future::ready(
            crate::setup_bridge::SetupOutcome::Cancelled,
        ))
    }
    fn refresh_credentials<'a>(
        &'a self,
        _renderer: &'a dyn crate::setup_flow::SetupFlowRenderer,
        _provider: &'a str,
    ) -> crate::setup_bridge::BridgeFuture<'a, crate::setup_bridge::SetupOutcome> {
        Box::pin(std::future::ready(
            crate::setup_bridge::SetupOutcome::Cancelled,
        ))
    }
    fn setup_issues(
        &self,
    ) -> crate::setup_bridge::BridgeFuture<'_, Vec<crate::setup_issues::SetupIssue>> {
        Box::pin(std::future::ready(Vec::new()))
    }
    fn registry_entries<'a>(
        &'a self,
        _query: &'a str,
    ) -> crate::setup_bridge::BridgeFuture<'a, Vec<crate::setup_bridge::RegistryEntry>> {
        Box::pin(std::future::ready(Vec::new()))
    }
}

fn registry_add(call_id: &str, address: &str) -> (Value, Value) {
    (
        json!({"type": "actions.requested", "data": {"actions": [{
            "callId": call_id, "input": {"address": address}, "kind": "tool-call",
            "toolName": "selfmod__registry_add",
        }], "sequence": 0, "stepIndex": 0, "turnId": "turn_0"}}),
        json!({"type": "action.result", "data": {"result": {
            "callId": call_id, "kind": "tool-result", "toolName": "selfmod__registry_add",
            "output": {"status": "needs-terminal", "address": address},
        }, "sequence": 0, "status": "completed", "stepIndex": 0, "turnId": "turn_0"}}),
    )
}

/// eve's "opens every distinct registry handoff in result order".
#[tokio::test]
async fn opens_every_distinct_registry_handoff_in_result_order() {
    let (slack_call, slack_result) = registry_add("slack-add", "channel/slack");
    let (linear_call, linear_result) = registry_add("linear-add", "connection/linear");
    let server = Server::new(
        &["sess_1"],
        vec![(
            ("sess_1", 0, 1),
            vec![
                slack_call,
                linear_call,
                slack_result.clone(),
                linear_result,
                // A re-delivered handoff is not opened twice.
                slack_result,
                json!({"type": "session.completed"}),
            ],
        )],
    );
    let renderer = Recording::new(vec![Step::Submit("add integrations"), Step::Close]);
    let bridge = Arc::new(AddRecorder::default());
    let mut options = RunnerOptions::new(local_target());
    options.renderer = Some(renderer.clone());
    options.turns = Some(source(server));
    options.setup = bridge.clone();
    options.ambient = crate::env::Ambient::fake(0, std::collections::BTreeMap::new());
    crate::runner::Runner::new(options)
        .run()
        .await
        .expect("run");
    assert_eq!(
        *bridge.0.lock(),
        vec!["channel/slack".to_string(), "connection/linear".to_string()]
    );
}

/// Registry handoffs open the setup flow only in local sessions (eve gates them on `appRoot`).
#[tokio::test]
async fn a_remote_session_never_opens_registry_setup() {
    let (call, result) = registry_add("slack-add", "channel/slack");
    let server = Server::new(
        &["sess_1"],
        vec![(
            ("sess_1", 0, 1),
            vec![call, result, json!({"type": "session.completed"})],
        )],
    );
    let renderer = Recording::new(vec![Step::Submit("add slack"), Step::Close]);
    let bridge = Arc::new(AddRecorder::default());
    let mut options = RunnerOptions::new(DevelopmentTuiTarget::Remote(DevelopmentTargetBase {
        server_url: "https://agent.example.com".into(),
        workspace_root: "/tmp/weather-agent".into(),
        agent_root: None,
    }));
    options.renderer = Some(renderer.clone());
    options.turns = Some(source(server));
    options.setup = bridge.clone();
    options.ambient = crate::env::Ambient::fake(0, std::collections::BTreeMap::new());
    crate::runner::Runner::new(options)
        .run()
        .await
        .expect("run");
    assert!(bridge.0.lock().is_empty());
}

// ---- EveTUIRunner idle session follow -----------------------------------------------------

fn wake_turn_events() -> Vec<Value> {
    vec![
        json!({"type": "actions.requested", "data": {"actions": [{
            "callId": "cancel-1", "input": {"taskIds": ["task_123"]}, "kind": "tool-call",
            "toolName": "task_cancel",
        }], "sequence": 1, "stepIndex": 0, "turnId": "wake-turn"}}),
        json!({"type": "action.result", "data": {"result": {
            "callId": "cancel-1", "kind": "tool-result", "toolName": "task_cancel",
            "output": {"tasks": [{"status": "cancelled", "taskId": "task_123"}]},
        }, "sequence": 1, "status": "completed", "stepIndex": 0, "turnId": "wake-turn"}}),
        json!({"type": "message.appended", "data": {"messageDelta": "Background research finished.", "sequence": 1, "stepIndex": 1, "turnId": "wake-turn"}}),
        json!({"type": "message.completed", "data": {"finishReason": "stop", "message": "Background research finished.", "sequence": 1, "stepIndex": 1, "turnId": "wake-turn"}}),
        json!({"type": "turn.completed", "data": {"sequence": 1, "turnId": "wake-turn"}}),
        waiting(),
    ]
}

/// eve's "renders a wake turn while prompting, then stops before send without replay".
#[tokio::test]
async fn renders_a_wake_turn_while_prompting_then_sends_without_replay() {
    let server = Server::new(
        &[],
        vec![
            (("sess_1", 0, 0), wake_turn_events()),
            (
                ("sess_1", 6, 1),
                vec![
                    json!({"type": "message.appended", "data": {"messageDelta": "Follow-up answer.", "sequence": 2, "stepIndex": 0, "turnId": "follow-up-turn"}}),
                    waiting(),
                ],
            ),
        ],
    );
    let turns = source(server.clone());
    turns.resume("sess_1").expect("resume");
    let renderer = Recording::new(vec![
        Step::Hold(
            Box::new(|log: &Log| !assistant_deltas(&log.idle_events).is_empty()),
            Some("What else?"),
        ),
        Step::Close,
    ]);
    run(renderer.clone(), turns).await;

    let log = renderer.log.lock();
    assert_eq!(
        assistant_deltas(&log.idle_events),
        vec![(
            "text:wake-turn:1".to_string(),
            "Background research finished.".to_string()
        )]
    );
    assert_eq!(
        assistant_deltas(&log.stream_events),
        vec![(
            "text:follow-up-turn:0".to_string(),
            "Follow-up answer.".to_string()
        )]
    );
    let sends: Vec<_> = server
        .posts()
        .into_iter()
        .filter(|(url, _)| url == "/eve/v1/session/sess_1")
        .collect();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].1.as_ref().unwrap()["message"], json!("What else?"));
}

/// eve's "answers a background-task approval that arrives while the prompt is idle".
#[tokio::test]
async fn answers_a_background_task_approval_that_arrives_while_the_prompt_is_idle() {
    let request_id = "task_123:approval-1";
    let server = Server::new(
        &[],
        vec![
            (
                ("sess_1", 0, 0),
                vec![
                    json!({"type": "input.requested", "data": {
                        "sequence": 1, "stepIndex": 0, "turnId": "wake-turn",
                        "requests": [{
                            "action": {"callId": "call-1", "input": {"summary": "Return LOCAL-OK"}, "kind": "tool-call", "toolName": "confirm_local_task"},
                            "display": "confirmation", "kind": "tool-approval",
                            "options": [{"id": "approve", "label": "Approve"}, {"id": "cancel", "label": "Cancel"}],
                            "prompt": "Approve tool call: confirm_local_task",
                            "requestId": request_id,
                        }],
                    }}),
                    waiting(),
                ],
            ),
            (("sess_1", 2, 1), vec![waiting()]),
        ],
    );
    let turns = source(server.clone());
    turns.resume("sess_1").expect("resume");
    let renderer = Recording::new(vec![
        Step::Hold(Box::new(|_: &Log| false), None),
        Step::Close,
    ]);
    run(renderer.clone(), turns).await;

    let log = renderer.log.lock();
    assert_eq!(log.suspends, 1);
    assert_eq!(log.approvals, vec![request_id.to_string()]);
    let posts = server.posts();
    assert_eq!(posts.len(), 1, "one respond, no send: {posts:?}");
    assert_eq!(
        posts[0].1.as_ref().unwrap()["inputResponses"],
        json!([{"optionId": "approve", "requestId": request_id}])
    );
    assert!(posts[0].1.as_ref().unwrap().get("message").is_none());
}

fn authorization_required(turn: &str) -> Value {
    json!({"type": "authorization.required", "data": {
        "authorization": {"url": "https://connect.vercel.com/authorize/linear"},
        "description": "Authorization required for linear",
        "name": "linear", "sequence": 1, "stepIndex": 0, "turnId": turn,
        "webhookUrl": "https://eve.test/connections/linear/callback",
    }})
}

fn authorization_completed(turn: &str) -> Value {
    json!({"type": "authorization.completed", "data": {
        "name": "linear", "outcome": "authorized", "sequence": 2, "stepIndex": 0, "turnId": turn,
    }})
}

/// eve's "parks idle authorization wake turns until their callback completes".
#[tokio::test]
async fn parks_idle_authorization_wake_turns_until_their_callback_completes() {
    let server = Server::new(
        &[],
        vec![(
            ("sess_1", 0, 0),
            vec![
                authorization_required("wake-turn"),
                waiting(),
                authorization_completed("wake-turn"),
                waiting(),
            ],
        )],
    );
    let turns = source(server);
    turns.resume("sess_1").expect("resume");
    let renderer = Recording::new(vec![Step::Hold(
        Box::new(|log: &Log| {
            log.auth_updates
                .iter()
                .any(|(_, state)| state == "authorized")
        }),
        None,
    )]);
    run(renderer.clone(), turns).await;

    let log = renderer.log.lock();
    assert_eq!(
        log.auth_updates,
        vec![
            ("linear".to_string(), "required".to_string()),
            ("linear".to_string(), "pending".to_string()),
            ("linear".to_string(), "authorized".to_string()),
        ]
    );
    assert_eq!(log.pending_counts, vec![1, 0]);
}

// ---- EveTUIRunner connection authorization ------------------------------------------------

/// eve's "continues a parked interactive authorization session until the callback completes":
/// a prompted turn that parks on a framework-owned OAuth callback keeps following the session
/// (no new send) until the callback turn completes the authorization.
#[tokio::test]
async fn continues_a_parked_authorization_session_until_the_callback_completes() {
    let server = Server::new(
        &["sess_1"],
        vec![
            (
                ("sess_1", 0, 1),
                vec![
                    json!({"type": "turn.started", "data": {"sequence": 0, "turnId": "turn_0"}}),
                    authorization_required("turn_0"),
                    waiting(),
                ],
            ),
            (
                ("sess_1", 3, 1),
                vec![
                    authorization_completed("turn_0"),
                    json!({"type": "message.completed", "data": {"finishReason": "stop", "message": "Linear is connected.", "sequence": 3, "stepIndex": 1, "turnId": "turn_0"}}),
                    waiting(),
                ],
            ),
        ],
    );
    let renderer = Recording::new(vec![Step::Submit("list my issues"), Step::Close]);
    run(renderer.clone(), source(server.clone())).await;

    let log = renderer.log.lock();
    assert_eq!(
        log.auth_updates,
        vec![
            ("linear".to_string(), "required".to_string()),
            ("linear".to_string(), "pending".to_string()),
            ("linear".to_string(), "authorized".to_string()),
        ]
    );
    assert_eq!(log.pending_counts, vec![1, 0]);
    assert!(
        log.stream_events
            .contains(&AgentTUIStreamEvent::AssistantComplete {
                id: "text:turn_0:1".into(),
                text: Some("Linear is connected.".into()),
            })
    );
    assert_eq!(
        server.posts().len(),
        1,
        "the callback turn is followed, not sent"
    );
}

// ---- subagent child-stream pump -----------------------------------------------------------

fn subagent_called(call_id: &str, turn: &str) -> Value {
    json!({"type": "subagent.called", "data": {
        "callId": call_id, "childSessionId": "child-session",
        "childStreamPath": "/eve/v1/session/child-session/stream",
        "name": "weather-child", "sequence": 0, "sessionId": "sess_1",
        "toolName": "delegate_weather", "turnId": turn, "workflowId": "workflow-parent",
    }})
}

fn child_answer() -> Vec<Value> {
    vec![
        json!({"type": "message.completed", "data": {"finishReason": "stop", "message": "final answer", "sequence": 0, "stepIndex": 0, "turnId": "turn-child"}}),
        waiting(),
    ]
}

/// eve's "finishes the section on the child's own turn boundary, before subagent.completed".
#[tokio::test]
async fn finishes_a_subagent_section_on_the_childs_own_boundary() {
    let server = Server::new(
        &["sess_1"],
        vec![
            (
                ("sess_1", 0, 1),
                vec![
                    subagent_called("call-child", "turn-parent"),
                    json!({"type": "turn.completed", "data": {"sequence": 0, "turnId": "turn-parent"}}),
                    waiting(),
                ],
            ),
            (("child-session", 0, 0), child_answer()),
        ],
    );
    let renderer = Recording::new(vec![
        Step::Submit("delegate"),
        // Exiting the run loop aborts the child pump, so hold the prompt until it completes.
        Step::Hold(
            Box::new(|log: &Log| {
                log.subagent
                    .iter()
                    .any(|entry| entry.starts_with("complete"))
            }),
            None,
        ),
    ]);
    run(renderer.clone(), source(server)).await;

    let log = renderer.log.lock();
    assert_eq!(log.subagent[0], "begin call-child weather-child");
    assert!(
        log.subagent
            .iter()
            .any(|entry| entry.contains("\"final answer\"")),
        "{:?}",
        log.subagent
    );
    assert!(
        log.subagent
            .contains(&"complete call-child authoritative=true".to_string()),
        "{:?}",
        log.subagent
    );
}

/// eve's "settles subagent sections when the turn is explicitly cancelled".
#[tokio::test]
async fn settles_subagent_sections_when_the_turn_is_cancelled() {
    let server = Server::new(
        &["sess_1"],
        vec![(
            ("sess_1", 0, 1),
            vec![
                subagent_called("call-child", "turn-parent"),
                json!({"type": "turn.cancelled", "data": {"sequence": 0, "turnId": "turn-parent"}}),
                waiting(),
            ],
        )],
    );
    let renderer = Recording::new(vec![Step::Submit("delegate"), Step::Close]);
    run(renderer.clone(), source(server)).await;

    let log = renderer.log.lock();
    assert!(
        log.subagent
            .contains(&"complete call-child authoritative=true".to_string()),
        "{:?}",
        log.subagent
    );
}

/// eve's "does not settle a subagent section when completed carries a background receipt".
#[tokio::test]
async fn keeps_a_backgrounded_subagent_section_open() {
    let server = Server::new(
        &["sess_1"],
        vec![(
            ("sess_1", 0, 1),
            vec![
                subagent_called("call-child", "turn-parent"),
                json!({"type": "subagent.completed", "data": {
                    "backgroundTask": {"taskId": "task_1", "status": "working"},
                    "callId": "call-child", "output": "", "subagentName": "weather-child",
                }}),
                waiting(),
            ],
        )],
    );
    let renderer = Recording::new(vec![Step::Submit("delegate"), Step::Close]);
    run(renderer.clone(), source(server)).await;

    let log = renderer.log.lock();
    assert!(
        log.subagent.contains(&"background call-child".to_string()),
        "{:?}",
        log.subagent
    );
    assert!(
        !log.subagent
            .iter()
            .any(|entry| entry.starts_with("complete")),
        "{:?}",
        log.subagent
    );
}

/// A child's approval is proxied onto the parent stream: the runner answers it through the
/// parent session's `respond` (the responder that owns the proxied request id), while the
/// child's own stream shows the tool row parked on approval inside the subagent section.
#[tokio::test]
async fn routes_a_proxied_child_approval_through_the_parent_session() {
    let request_id = "call-child:approval-1";
    let approval = |turn: &str, id: &str| {
        json!({"type": "input.requested", "data": {
            "sequence": 1, "stepIndex": 0, "turnId": turn,
            "requests": [{
                "action": {"callId": "child-write", "input": {"path": "notes.md"}, "kind": "tool-call", "toolName": "write_file"},
                "display": "confirmation", "kind": "tool-approval",
                "options": [{"id": "approve", "label": "Approve"}, {"id": "cancel", "label": "Cancel"}],
                "prompt": "Approve tool call: write_file", "requestId": id,
            }],
        }})
    };
    let server = Server::new(
        &["sess_1"],
        vec![
            (
                ("sess_1", 0, 1),
                vec![
                    subagent_called("call-child", "turn-parent"),
                    approval("turn-parent", request_id),
                    waiting(),
                ],
            ),
            (
                ("sess_1", 3, 2),
                vec![
                    json!({"type": "subagent.completed", "data": {
                        "callId": "call-child", "output": "done", "subagentName": "weather-child",
                    }}),
                    waiting(),
                ],
            ),
            (
                ("child-session", 0, 0),
                vec![approval("turn-child", "approval-1"), waiting()],
            ),
        ],
    );
    let renderer = Recording::new(vec![
        Step::Submit("delegate"),
        Step::Hold(
            Box::new(|log: &Log| {
                log.subagent
                    .iter()
                    .any(|entry| entry.starts_with("tool call-child child-write"))
            }),
            None,
        ),
    ]);
    run(renderer.clone(), source(server.clone())).await;

    let log = renderer.log.lock();
    assert_eq!(log.approvals, vec![request_id.to_string()]);
    let posts = server.posts();
    assert_eq!(posts[1].0, "/eve/v1/session/sess_1");
    assert_eq!(
        posts[1].1.as_ref().unwrap()["inputResponses"],
        json!([{"optionId": "approve", "requestId": request_id}])
    );
    assert!(
        log.subagent
            .iter()
            .any(|entry| entry.starts_with("tool call-child child-write")),
        "{:?}",
        log.subagent
    );
}

/// eve's "suspends the idle prompt before opening a subagent registry handoff": a
/// `registry_add` handoff completed inside the `self-modification__agent` child suspends the
/// idle prompt and opens `/add` for its address.
#[tokio::test]
async fn opens_registry_setup_from_a_self_modification_child_handoff() {
    let mut called = subagent_called("call-selfmod", "turn-parent");
    called["data"]["name"] = json!("self-modification__agent");
    let server = Server::new(
        &["sess_1"],
        vec![
            (("sess_1", 0, 1), vec![called, waiting()]),
            (
                ("child-session", 0, 0),
                vec![
                    json!({"type": "actions.requested", "data": {"actions": [{
                        "callId": "registry-add", "input": {"address": "channel/slack"},
                        "kind": "tool-call", "toolName": "registry_add",
                    }], "sequence": 1, "stepIndex": 0, "turnId": "child-turn"}}),
                    json!({"type": "action.result", "data": {"result": {
                        "callId": "registry-add", "kind": "tool-result", "toolName": "registry_add",
                        "output": {"status": "needs-terminal", "address": "channel/slack"},
                    }, "sequence": 1, "status": "completed", "stepIndex": 0, "turnId": "child-turn"}}),
                    waiting(),
                ],
            ),
        ],
    );
    let renderer = Recording::new(vec![
        Step::Submit("add slack"),
        Step::Hold(Box::new(|_: &Log| false), None),
        Step::Close,
    ]);
    let bridge = Arc::new(AddRecorder::default());
    let mut options = RunnerOptions::new(local_target());
    options.renderer = Some(renderer.clone());
    options.turns = Some(source(server));
    options.setup = bridge.clone();
    options.ambient = crate::env::Ambient::fake(0, std::collections::BTreeMap::new());
    #[allow(clippy::disallowed_methods)]
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::runner::Runner::new(options).run(),
    )
    .await
    .expect("the runner finishes")
    .expect("run");
    assert_eq!(renderer.log.lock().suspends, 1);
    assert_eq!(*bridge.0.lock(), vec!["channel/slack".to_string()]);
}
