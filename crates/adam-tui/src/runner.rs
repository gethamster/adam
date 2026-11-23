//! Port of eve's `cli/dev/tui/runner.ts`: the TUI's event loop and the renderer contract.
//!
//! The runner owns the session lifecycle. It connects through [`adam_client`]'s agent store,
//! translates the wire stream into the [`AgentTUIStreamEvent`] vocabulary the renderer speaks,
//! reads keys, dispatches slash commands, drives the HITL panels, and pumps subagent child
//! sessions. Everything it paints goes through the [`AgentTUIRenderer`] trait object, so the
//! scripted scenarios can substitute a recording renderer for the real
//! [`crate::terminal_renderer::TerminalRenderer`].

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use adam_protocol::json::JsonValue;

use crate::env::Ambient;
use crate::errors::TuiResult;
use crate::log_display_mode::LogDisplayMode;
use crate::mock::MockUserInput;
use crate::prompt_commands::PromptCommandSpec;
use crate::remote_connection_types::RemoteConnectionSnapshot;
use crate::screen::Screen;
use crate::setup_bridge::SharedSetupBridge;
use crate::setup_flow::SetupFlowRenderer;
use crate::setup_issues::BootDetection;
use crate::subagent_pump::SubagentView;
use crate::target::DevelopmentTuiTarget;
use crate::theme::Theme;
use crate::trace_store::SharedTraceStore;
use crate::types::{AssistantResponseStatsMode, TerminalPartDisplayMode, TuiDisplayOptions};
use crate::vercel_status::VercelStatusSnapshot;

/// A boxed future returned by a renderer call.
pub type RendererFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The challenge payload an MCP connection's authorization carries (eve's
/// `ConnectionAuthChallenge`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConnectionAuthChallenge {
    /// The URL the user must open.
    pub url: Option<String>,
    /// The code the user must enter there.
    pub user_code: Option<String>,
    /// When the challenge expires, as the server stated it.
    pub expires_at: Option<String>,
    /// Extra instructions from the connection.
    pub instructions: Option<String>,
}

/// Where one connection's authorization currently stands (eve's `ConnectionAuthState`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionAuthState {
    /// Authorization is needed but the challenge has not been issued.
    Required,
    /// The challenge is out and the agent is parked on the callback.
    Pending,
    /// A terminal outcome from the wire.
    Settled(adam_protocol::message::AuthorizationOutcome),
}

impl ConnectionAuthState {
    /// The spelling the section header shows.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        use adam_protocol::message::AuthorizationOutcome;
        match self {
            Self::Required => "required",
            Self::Pending => "pending",
            Self::Settled(AuthorizationOutcome::Authorized) => "authorized",
            Self::Settled(AuthorizationOutcome::Declined) => "declined",
            Self::Settled(AuthorizationOutcome::Failed) => "failed",
            Self::Settled(AuthorizationOutcome::TimedOut) => "timed-out",
        }
    }

    /// Whether the lifecycle has reached a terminal outcome, which is what
    /// `connectionAuth: auto-collapsed` collapses on.
    #[must_use]
    pub fn is_settled(self) -> bool {
        matches!(self, Self::Settled(_))
    }
}

impl std::fmt::Display for ConnectionAuthState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One out-of-band update for an MCP connection's authorization lifecycle (eve's
/// `ConnectionAuthUpdate`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionAuthUpdate {
    /// The connection's catalog name.
    pub name: String,
    /// The connection's description.
    pub description: String,
    /// Where the lifecycle stands.
    pub state: ConnectionAuthState,
    /// The challenge, once issued.
    pub challenge: Option<ConnectionAuthChallenge>,
    /// Why a terminal outcome happened, when the server said.
    pub reason: Option<String>,
}

/// Token usage reported by one step or by a finished turn.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AgentTUIStreamUsage {
    /// Prompt tokens.
    pub input_tokens: Option<u64>,
    /// Response tokens.
    pub output_tokens: Option<u64>,
}

/// The renderer-facing projection of one streaming turn (eve's `AgentTUIStreamEvent`).
#[derive(Clone, Debug, PartialEq)]
pub enum AgentTUIStreamEvent {
    /// `turn.started`.
    TurnStart {
        /// The turn's id.
        turn_id: String,
    },
    /// A model step began.
    StepStart {
        /// The model the step used, when the server named one.
        model_id: Option<String>,
    },
    /// A model step ended.
    StepFinish {
        /// The step's usage.
        usage: Option<AgentTUIStreamUsage>,
    },
    /// A chunk of assistant text.
    AssistantDelta {
        /// The part id.
        id: String,
        /// The chunk.
        delta: String,
    },
    /// An assistant part finished.
    AssistantComplete {
        /// The part id.
        id: String,
        /// The whole text, when the server restated it.
        text: Option<String>,
    },
    /// A chunk of reasoning text.
    ReasoningDelta {
        /// The part id.
        id: String,
        /// The chunk.
        delta: String,
    },
    /// A reasoning part finished.
    ReasoningComplete {
        /// The part id.
        id: String,
    },
    /// A tool call is being assembled.
    ToolCallPreparing {
        /// The call id.
        tool_call_id: String,
        /// The tool's name.
        tool_name: String,
    },
    /// A tool call with its arguments.
    ToolCall {
        /// The call id.
        tool_call_id: String,
        /// The tool's name.
        tool_name: String,
        /// The arguments.
        input: JsonValue,
    },
    /// A tool call needs human approval.
    ToolApprovalRequest {
        /// The approval's id.
        approval_id: String,
        /// The call it gates.
        tool_call_id: String,
    },
    /// Native task receipt/outcome, retaining its owner through separate turn streams.
    TaskResult {
        result: adam_protocol::ActionResultData,
    },
    /// A tool call returned.
    ToolResult {
        /// The call id.
        tool_call_id: String,
        /// The result.
        output: JsonValue,
    },
    /// A tool call failed.
    ToolError {
        /// The call id.
        tool_call_id: String,
        /// The failure text.
        error_text: String,
    },
    /// A tool call was denied.
    ToolRejected {
        /// The call id.
        tool_call_id: String,
        /// Why.
        reason: String,
    },
    /// The turn failed.
    Error {
        /// The headline.
        error_text: String,
        /// The catalog's remediation hint, when there is one.
        hint: Option<String>,
        /// The diagnostic dump, for unrecognized failures.
        detail: Option<String>,
    },
    /// The turn was cancelled cooperatively.
    TurnCancelled,
    /// The stream reached its boundary.
    Finish {
        /// The turn's usage.
        usage: Option<AgentTUIStreamUsage>,
    },
}

/// Which boundary event settled a turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnBoundaryEvent {
    /// `session.completed`.
    SessionCompleted,
    /// `session.failed`.
    SessionFailed,
    /// `session.waiting`.
    SessionWaiting,
}

/// One tool call awaiting human approval (eve's `AgentTUIToolApprovalRequest`).
#[derive(Clone, Debug, PartialEq)]
pub struct AgentTUIToolApprovalRequest {
    /// The approval's id.
    pub approval_id: String,
    /// The call it gates.
    pub tool_call_id: String,
    /// The tool's name.
    pub tool_name: String,
    /// A human title for the call, when the tool supplies one.
    pub title: Option<String>,
    /// The call's arguments.
    pub input: JsonValue,
}

/// A boxed stream of turn events.
pub type AgentTUIEventStream =
    Pin<Box<dyn futures::Stream<Item = AgentTUIStreamEvent> + Send + 'static>>;

/// A turn control the renderer may fire from a key (eve's `cancel` / `abort` members).
pub type TurnControlFn = Arc<dyn Fn() + Send + Sync>;

/// Submits one steering message to the active session (eve's `steer`); resolves once the
/// session admitted it, or with the failure text.
pub type TurnSteerFn =
    Arc<dyn Fn(String) -> RendererFuture<'static, Result<(), String>> + Send + Sync>;

/// One streaming turn as the renderer consumes it (eve's `AgentTUIStreamResult`): the events,
/// plus the controls mid-turn keys reach for.
pub struct AgentTUIStreamResult {
    /// The turn's events, in order; the stream ending is the turn's boundary.
    pub events: AgentTUIEventStream,
    /// Requests cooperative server-side cancellation (Esc / Ctrl+C on an empty queue,
    /// `/cancel` mid-turn). The stream still reaches its boundary normally.
    pub cancel: Option<TurnControlFn>,
    /// Abandons the stream (a hard Ctrl+C while a cancel is already pending).
    pub abort: Option<TurnControlFn>,
    /// Sends a mid-turn message to the running turn instead of queueing it.
    pub steer: Option<TurnSteerFn>,
}

impl std::fmt::Debug for AgentTUIStreamResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentTUIStreamResult")
            .field("cancel", &self.cancel.is_some())
            .field("abort", &self.abort.is_some())
            .field("steer", &self.steer.is_some())
            .finish_non_exhaustive()
    }
}

impl AgentTUIStreamResult {
    /// A result over already-collected events, with no controls.
    #[must_use]
    pub fn from_events(events: Vec<AgentTUIStreamEvent>) -> Self {
        Self::from_stream(Box::pin(futures::stream::iter(events)))
    }

    /// A result over a live event stream, with no controls.
    #[must_use]
    pub fn from_stream(events: AgentTUIEventStream) -> Self {
        Self {
            events,
            cancel: None,
            abort: None,
            steer: None,
        }
    }
}

/// How a rendered turn ended, as far as the runner needs to know.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AgentTUIStreamOutcome {
    /// The stream reached its boundary (including a cooperative cancel).
    #[default]
    Completed,
    /// The user interrupted the stream (eve's `#interrupted`): the turn was abandoned, so queued
    /// mid-turn input is not submitted; the next prompt restores it as a draft instead.
    Interrupted,
}

/// Human input the server parked a turn on (eve's `turnState.pendingApprovals` /
/// `pendingQuestions`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PendingTurnInput {
    /// Tool calls awaiting approval.
    pub approvals: Vec<AgentTUIToolApprovalRequest>,
    /// Agent-asked questions awaiting an answer.
    pub questions: Vec<AgentTUIInputQuestion>,
}

impl PendingTurnInput {
    /// Whether nothing is parked.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.approvals.is_empty() && self.questions.is_empty()
    }
}

/// One answer to a parked request, posted back to resume the turn (eve's `InputResponse`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AgentTUIInputResponse {
    /// The approval or question request id.
    pub request_id: String,
    /// The chosen option (`approve` / `cancel` for an approval).
    pub option_id: Option<String>,
    /// The typed answer, for a text or freeform question.
    pub text: Option<String>,
}

/// What the user decided about a tool call (eve's `AgentTUIToolApprovalResponse`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentTUIToolApprovalResponse {
    /// Whether the call may proceed.
    pub approved: bool,
    /// The reason, when the user gave one.
    pub reason: Option<String>,
}

/// One option in an agent-asked question (eve's `AgentTUIInputOption`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentTUIInputOption {
    /// The option's id.
    pub id: String,
    /// The option's label.
    pub label: String,
    /// Dim copy under the label.
    pub description: Option<String>,
    /// How the option is emphasized.
    pub style: AgentTUIInputOptionStyle,
}

/// How an option is emphasized.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AgentTUIInputOptionStyle {
    /// The recommended choice.
    Primary,
    /// A destructive choice.
    Danger,
    /// Anything else.
    #[default]
    Default,
}

/// How a question is answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AgentTUIInputDisplay {
    /// Pick one of the options.
    Select,
    /// Type an answer.
    Text,
}

/// A question the agent asked (eve's `AgentTUIInputQuestion`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentTUIInputQuestion {
    /// The request id the answer is posted against.
    pub request_id: String,
    /// The question.
    pub prompt: String,
    /// How it is answered.
    pub display: AgentTUIInputDisplay,
    /// The options, for a select.
    pub options: Vec<AgentTUIInputOption>,
    /// Whether a select also accepts typed text.
    pub allow_freeform: bool,
}

/// The answer to a question (eve's `AgentTUIInputQuestionResponse`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AgentTUIInputQuestionResponse {
    /// The chosen option, for a select.
    pub option_id: Option<String>,
    /// The typed answer, for text or freeform.
    pub text: Option<String>,
}

/// The header the renderer commits before the first prompt (eve's `AgentTUIAgentHeader`).
#[derive(Clone, Debug)]
pub struct AgentTUIAgentHeader {
    /// The title.
    pub name: String,
    /// The server the session talks to.
    pub server_url: String,
    /// Best-effort agent truth from `/info`.
    pub info: Option<adam_client::agent_info::AgentInfoResult>,
}

/// Per-session display overrides (eve's `AgentTUISessionOptions`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AgentTUISessionOptions {
    /// The title shown in the header.
    pub title: Option<String>,
    /// Text to seed the editable prompt buffer with before the user types.
    pub initial_draft: Option<String>,
    /// The prompt already submitted, echoed above the turn.
    pub submitted_prompt: Option<String>,
    /// Whether this turn continues the existing session.
    pub continue_session: bool,
    /// How tool calls render.
    pub tools: Option<TerminalPartDisplayMode>,
    /// How reasoning renders.
    pub reasoning: Option<TerminalPartDisplayMode>,
    /// How subagent sections render.
    pub subagents: Option<TerminalPartDisplayMode>,
    /// How connection-authorization sections render.
    pub connection_auth: Option<TerminalPartDisplayMode>,
    /// Which assistant statistic is shown.
    pub assistant_response_stats: Option<AssistantResponseStatsMode>,
    /// The model's context window.
    pub context_size: Option<u64>,
}

/// The startup phase the renderer shows before the first prompt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartupPhase {
    /// The process is coming up.
    Starting,
    /// The client is reaching the server.
    Connecting,
    /// Local dev artifacts are rebuilding.
    Updating,
}

/// The tone of a committed command-result line.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ResultTone {
    /// Neutral.
    #[default]
    Neutral,
    /// `✓`.
    Success,
    /// `⨯`.
    Error,
}

/// How a live command echo settles (eve's `CommandPresentation`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommandFinish {
    /// The user backed out before the command produced anything to show (eve's `{kind:
    /// "dismiss"}`): the pending echo is simply removed, as if it had never been typed.
    Dismiss,
    /// The command ran to some conclusion (eve's `{kind: "result", message, summary}`).
    Result {
        /// Hung under the (now settled) invocation with the elbow connector; absent or empty
        /// renders nothing.
        message: Option<String>,
        /// Replaces the echoed invocation text once the command settles; absent leaves the
        /// original invocation text in place, just no longer pulsing.
        summary: Option<String>,
    },
}

/// Everything the runner paints through (eve's `AgentTUIRenderer`).
///
/// eve makes almost every member optional so a headless renderer can exist. adam gives each one
/// a default no-op body for the same reason, and the scripted scenarios override only what they
/// assert on.
pub trait AgentTUIRenderer: Send + Sync {
    /// Commits the startup card to the transcript before the first prompt, and refreshes it
    /// after local dev artifact changes.
    fn render_agent_header(&self, _header: AgentTUIAgentHeader) {}

    /// Keeps preliminary connection diagnostics out of the startup presentation.
    fn set_startup_phase(&self, _phase: Option<StartupPhase>) {}

    /// Commits a single informational line. Used for session recovery and slash-command results.
    fn render_notice(&self, _text: &str) {}

    /// Commits the session boundary (`┌── Session restarted, clear context.`) when a dead
    /// session is replaced mid-conversation.
    fn render_session_boundary(&self) {}

    /// Commits one development sandbox lifecycle line.
    fn render_sandbox_log(&self, _text: &str) {}

    /// Sets the setup attention line.
    fn render_setup_warning(&self, _text: &str) {}

    /// Clears the setup attention line once its issue is resolved.
    fn clear_setup_warning(&self) {}

    /// Commits a slash command's echoed invocation, invocation and outcome together in one shot
    /// — for a command dispatched synchronously, with no async "running" phase to show live.
    fn render_command_invocation(&self, _text: &str, _failed: bool) {}

    /// Commits a slash command's outcome line, for the synchronous [`Self::render_command_invocation`].
    fn render_command_result(&self, _text: &str, _tone: ResultTone) {}

    /// Echoes a slash-command invocation live and pulsing until [`Self::finish_command`] settles
    /// it (eve's `renderCommandInvocation`, current signature — for a command whose own work runs
    /// after the echo, unlike the synchronous [`Self::render_command_invocation`] above).
    fn begin_command_echo(&self, _text: &str) {}

    /// Settles the live command echo [`Self::begin_command_echo`] started (eve's `finishCommand`).
    fn finish_command(&self, _outcome: CommandFinish) {}

    /// Lets `/help` choose a command without leaving a transcript row (eve's
    /// `choosePromptCommand`): a transient drawer over the full command list, resolving to the
    /// chosen command's composer text, or `None` on Esc/Ctrl+C/shutdown.
    fn choose_prompt_command<'a>(
        &'a self,
        _commands: Vec<&'static crate::prompt_commands::PromptCommandSpec>,
    ) -> RendererFuture<'a, Option<String>> {
        Box::pin(async { None })
    }

    /// Shows local application metadata without retaining it in the transcript (eve's
    /// `showInfoPanel`): a transient, scrollable drawer that resolves once dismissed.
    fn show_info_panel<'a>(&'a self, _text: &str) -> RendererFuture<'a, ()> {
        Box::pin(async {})
    }

    /// Whether [`Self::choose_prompt_command`]/[`Self::show_info_panel`] are real, interactive
    /// drawers rather than the default no-op (eve's `renderer.choosePromptCommand !==
    /// undefined`/`renderer.showInfoPanel !== undefined`): `/help`/`/info` fall back to
    /// committing plain text when this is `false`, so a renderer that never overrides the two
    /// methods above still answers them somehow.
    fn supports_transient_panels(&self) -> bool {
        false
    }

    /// The renderer's setup-question surface, when it has one.
    fn setup_flow(&self) -> Option<&dyn SetupFlowRenderer> {
        None
    }

    /// The renderer's setup-question surface as an owned handle, for flows that outlive one
    /// borrow of the renderer (the remote deployment-access repair).
    fn setup_flow_handle(&self) -> Option<Arc<dyn SetupFlowRenderer>> {
        None
    }

    /// The renderer's subagent surface — sections, nested steps and tools, ghost sweeps,
    /// completion. One optional capability with required members: a renderer either has a
    /// subagent view or it doesn't, and a type-legal partial implementation (which would ghost
    /// placeholders or duplicate parent tool rows) cannot exist.
    fn subagents(&self) -> Option<&dyn SubagentView> {
        None
    }

    /// The same subagent surface as an owned handle, for the runner's subagent pump, which
    /// outlives any one borrow of the renderer.
    fn subagent_view(&self) -> Option<Arc<dyn SubagentView>> {
        None
    }

    /// The `/traces` viewer capability (eve's `renderer.traceViewer`). A renderer without it
    /// gets eve's local-only notice instead.
    fn trace_viewer(
        &self,
    ) -> Option<&dyn crate::traces::trace_viewer_session::TraceViewerRenderer> {
        None
    }

    /// Reads the next prompt from the user.
    fn read_prompt<'a>(
        &'a self,
        options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, Option<String>>;

    /// Consumes the next prompt produced by mid-turn input: the Esc-popped steering message when
    /// one is staged, otherwise every message queued during the turn coalesced into one.
    fn take_queued_prompt(&self) -> Option<String> {
        None
    }

    /// Reports the server session id backing the conversation.
    ///
    /// Deliberately sticky across `/reset` and interrupt recovery: the terminal renderer echoes
    /// the LAST session this TUI talked to in the parting line on exit, so an interrupted
    /// conversation can still be found again.
    fn set_session_id(&self, _session_id: &str) {}

    /// Asks the user to approve one tool call.
    fn read_tool_approval<'a>(
        &'a self,
        request: AgentTUIToolApprovalRequest,
        options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, AgentTUIToolApprovalResponse>;

    /// Asks the user one agent-authored question.
    fn read_input_question<'a>(
        &'a self,
        question: AgentTUIInputQuestion,
        options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, Option<AgentTUIInputQuestionResponse>>;

    /// Renders one streaming turn to completion.
    fn render_stream<'a>(
        &'a self,
        events: Vec<AgentTUIStreamEvent>,
        options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, ()>;

    /// Renders one live turn to completion while owning the keys (eve's `renderStream`): typed
    /// text becomes a draft that Enter steers or queues, and Esc / Ctrl+C cancel or interrupt
    /// through the result's controls.
    ///
    /// The default collects the events and hands them to
    /// [`AgentTUIRenderer::render_stream`], for renderers with no key reader.
    fn render_stream_result<'a>(
        &'a self,
        result: AgentTUIStreamResult,
        options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, AgentTUIStreamOutcome> {
        Box::pin(async move {
            use futures::StreamExt;
            let events: Vec<AgentTUIStreamEvent> = result.events.collect().await;
            self.render_stream(events, options).await;
            AgentTUIStreamOutcome::Completed
        })
    }

    /// Whether this renderer implements [`AgentTUIRenderer::render_idle_stream`] (eve's optional
    /// `renderIdleStream`). The runner follows the session for server-initiated turns only when
    /// it does.
    fn renders_idle_streams(&self) -> bool {
        false
    }

    /// Renders a server-initiated turn while `read_prompt` still owns input.
    ///
    /// Unlike [`AgentTUIRenderer::render_stream`], this must not replace the active key consumer
    /// or clear the user's draft.
    fn render_idle_stream<'a>(
        &'a self,
        result: AgentTUIStreamResult,
        options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, ()> {
        Box::pin(async move {
            use futures::StreamExt;
            let events: Vec<AgentTUIStreamEvent> = result.events.collect().await;
            self.render_stream(events, options).await;
        })
    }

    /// Out-of-band update for one MCP connection authorization lifecycle.
    fn upsert_connection_auth(&self, _update: ConnectionAuthUpdate) {}

    /// Sets the number of connections currently awaiting an OAuth callback.
    ///
    /// The renderer overrides its bottom status bar with a "waiting for connection
    /// authorization" hint while this is above zero, so the user understands the agent is
    /// parked, not hung.
    fn set_connection_auth_pending_count(&self, _count: usize) {}

    /// The captured-log display mode currently in effect.
    fn log_display_mode(&self) -> Option<LogDisplayMode> {
        None
    }

    /// Switches which captured log sources the transcript shows.
    ///
    /// Captured output is buffered regardless of mode, so a change applies retroactively: hiding
    /// removes already-rendered log lines and showing restores buffered ones at their original
    /// positions.
    fn set_log_display_mode(&self, _mode: LogDisplayMode) {}

    /// Commits any delayed local dev build errors immediately before dispatching a user prompt.
    fn flush_delayed_dev_build_errors(&self) {}

    /// Sets the workspace-scoped project segment of the persistent bottom status line.
    fn set_vercel_status(&self, _status: VercelStatusSnapshot) {}

    /// Sets the remote deployment badge and its connection/authentication state.
    fn set_remote_connection_status(&self, _status: RemoteConnectionSnapshot) {}

    /// Clears the rendered transcript and resets per-conversation display state, leaving the UI
    /// interactive on a fresh screen.
    fn reset(&self) {}

    /// Tears down interactive mode and restores the terminal.
    fn shutdown(&self) {}

    /// Suspends an idle prompt so a server-initiated HITL request can own input.
    fn suspend_prompt_for_input(&self) {}

    /// Asks the renderer to interrupt whatever it is doing.
    fn request_interrupt(&self) {}

    /// Whether the user has asked to exit.
    fn exit_requested(&self) -> bool {
        false
    }

    /// Reads keys for as long as this future is polled, answering whatever setup-flow question
    /// (`setup_flow()`'s panel) is currently parked on the renderer.
    ///
    /// eve's `readline` listener is always live, so a setup flow's `read_select`/`read_text`/...
    /// call is answered by the same key stream the idle prompt uses. adam's `read_prompt` instead
    /// returns once a command is dispatched, so nothing reads keys while a dispatched command's
    /// bridge call is parked waiting on a question — this is the loop the caller races
    /// (`tokio::select!`) against that dispatch so the parked question still gets its keys.
    /// Resolves only if the renderer has no such loop to run (the default): callers that never
    /// override this never see it resolve, so racing it never mistakenly "completes" a command.
    fn pump_setup_input<'a>(&'a self) -> RendererFuture<'a, ()> {
        Box::pin(std::future::pending())
    }
}

/// Everything the runner needs (eve's `EveTUIRunnerOptions`).
pub struct RunnerOptions {
    /// The local server or remote URL.
    pub target: DevelopmentTuiTarget,
    /// Display options.
    pub display: TuiDisplayOptions,
    /// Additional request headers.
    pub headers: Vec<(String, String)>,
    /// Text to seed the first prompt with.
    pub initial_input: Option<String>,
    /// Fresh-agent onboarding handoff.
    pub onboard: bool,
    /// Glyphs and colors.
    pub theme: Theme,
    /// Clock, sleeper and environment.
    pub ambient: Ambient,
    /// The setup wizard / `/deploy` seam.
    pub setup: SharedSetupBridge,
    /// The `/traces` seam.
    pub traces: SharedTraceStore,
    /// The commands discovery offers for this session.
    pub available_prompt_commands: Vec<&'static PromptCommandSpec>,
    /// Boot-time installation-state checks; defaults to the built-ins.
    pub boot_detections: Vec<Box<dyn BootDetection>>,
    /// The surface to paint on. `None` means "open the real terminal".
    pub screen: Option<Box<dyn Screen + Send>>,
    /// A scripted key source. `None` means "read the real terminal".
    pub input: Option<MockUserInput>,
    /// A live terminal event source to read keys from in place of the host terminal's (ignored
    /// when `input` is scripted or `renderer` is supplied). `None` with no scripted `input` puts
    /// the host terminal in raw mode and reads its own events.
    pub events: Option<crate::terminal_input::TerminalEventStream>,
    /// The renderer to paint through. `None` builds a
    /// [`crate::terminal_renderer::TerminalRenderer`] over `screen`.
    pub renderer: Option<Arc<dyn AgentTUIRenderer>>,
    /// Where turns come from. `None` answers every prompt with an empty turn; `run_tui` (the
    /// `adam dev` entry) supplies a [`crate::client_turns::ClientTurnSource`] against `target`.
    pub turns: Option<Arc<dyn TurnSource>>,
    /// Where bare `/model` reads its model listing from. `None` fetches the live AI Gateway
    /// listing (eve's `fetchGatewayCatalog`).
    pub model_catalog: Option<crate::model_catalog::ModelCatalogFetch>,
    /// The absolute local application root (eve's `appRoot`); `None` for a remote `--url`
    /// session. Gates registry handoffs, boot setup detection, the Vercel status line, `/traces`
    /// and `/info`. [`RunnerOptions::new`] fills it from a local target's workspace root.
    pub app_root: Option<String>,
    /// The server the startup header names and whose `/eve/v1/info` the runner probes (eve's
    /// `serverUrl`). `None` skips the header. A local URL also enables the runtime-artifact
    /// refresher (HMR revisions). [`RunnerOptions::new`] fills it from the target.
    pub server_url: Option<String>,
    /// The client used for agent inspection and runtime-artifact revisions (eve's `client`).
    /// `None` falls back to [`TurnSource::client`].
    pub client: Option<Arc<adam_client::Client>>,
    /// Handles `/login`, `/model`, `/add` and `/deploy` (eve's `promptCommandHandler`). `None`
    /// builds eve's `createPromptCommandHandler` over [`RunnerOptions::setup`].
    pub prompt_command_handler:
        Option<Arc<dyn crate::prompt_command_handler::PromptCommandHandler>>,
    /// Editing-only startup state retained until the final agent header is ready to paint
    /// (eve's `startup`).
    pub startup: Option<Arc<dyn TuiStartup>>,
    /// The status line's Vercel link probe (eve's `detectProjectIdentity`). `None` disables the
    /// Vercel segment.
    pub detect_project_identity: Option<Arc<dyn crate::vercel_status::ProjectIdentityDetector>>,
    /// `/info`'s application inspector (eve's `inspectApplication` + `renderApplicationInfo`),
    /// returning the rendered report.
    pub inspect_application: Option<InspectApplicationFn>,
    /// The off-critical-path boot login probe (eve's `getVercelAuthStatus`).
    pub vercel_auth_status: Option<VercelAuthStatusFn>,
    /// Reports phases from this runner's initial local-dev connection (eve's `onBootProgress`).
    pub on_boot_progress: Option<BootProgressFn>,
    /// The command lifecycle (eve's `lifecycle`): its signal interrupts the runner, and `/exit`
    /// requests the stop.
    pub lifecycle: Option<RunnerLifecycle>,
    /// Remote target wiring for a `--url` session (eve's `remote`).
    pub remote: Option<RemoteRunnerOptions>,
    /// Gives setup subprocesses exclusive terminal ownership (eve's `withExclusiveTerminal`).
    pub with_exclusive_terminal: Option<crate::setup_commands::WithExclusiveTerminal>,
    /// Reloads the project's environment files after a model-access change (eve's
    /// `loadDevelopmentEnvironmentFiles`). `None` does nothing.
    pub reload_environment: Option<ReloadEnvironmentFn>,
    /// Timestamped fresh-agent onboarding steps (eve's `onOnboardingStep` /
    /// `onOnboardingTerminal`).
    pub on_onboarding: Option<OnboardingReporter>,
    /// The local dev host's captured output and diagnostic recorder, attached to the terminal
    /// renderer the runner opens (eve's `captureForeignOutput` + `diagnostics`).
    pub dev_host: crate::dev_host::DevHost,
}

/// `/info`'s application inspector: renders the local application report for `app_root`, or
/// says why it could not.
pub type InspectApplicationFn =
    Arc<dyn Fn(String) -> RendererFuture<'static, Result<String, String>> + Send + Sync>;

/// Reloads the project's environment files for `app_root`.
pub type ReloadEnvironmentFn = Arc<dyn Fn(String) -> RendererFuture<'static, ()> + Send + Sync>;

/// eve's `VercelAuthStatus`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VercelAuthStatus {
    /// Logged in.
    Authenticated,
    /// Logged out.
    LoggedOut,
    /// The `vercel` CLI is not installed.
    CliMissing,
    /// The probe could not tell.
    Unknown,
}

/// eve's `getVercelAuthStatus(appRoot, { signal })`; `Err` is a failed probe.
pub type VercelAuthStatusFn = Arc<
    dyn Fn(
            String,
            adam_client::cancel::CancelSignal,
        ) -> RendererFuture<'static, Result<VercelAuthStatus, String>>
        + Send
        + Sync,
>;

/// One event from the initial local-dev connection (eve's `DevBootProgressEvent`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BootProgressEvent {
    /// A named boot phase began.
    PhaseStarted(String),
    /// The named boot phase ended.
    PhaseFinished {
        /// The phase.
        phase: String,
        /// How long it took, per the runner's clock.
        elapsed_ms: i64,
    },
    /// The runner is about to paint its first frame.
    BeforeFirstPaint,
}

/// eve's `DevBootProgressReporter`.
pub type BootProgressFn = Arc<dyn Fn(BootProgressEvent) + Send + Sync>;

/// eve's fresh-agent onboarding telemetry (`onOnboardingStep` / `onOnboardingTerminal`).
#[derive(Clone)]
pub struct OnboardingReporter {
    /// A step was reached (`model_provider`, `connection_ready`, `first_response`).
    pub step: Arc<dyn Fn(&str) + Send + Sync>,
    /// The onboarding ended: the step and `completed`, `cancelled` or `error`.
    pub terminal: Arc<dyn Fn(&str, &str) + Send + Sync>,
}

impl std::fmt::Debug for OnboardingReporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OnboardingReporter").finish_non_exhaustive()
    }
}

/// What the editable startup composer held when the agent became ready (eve's
/// `TuiStartup.finish()` result).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StartupDraft {
    /// The unsent draft, restored into the first prompt.
    pub draft: String,
    /// Messages queued while the agent built, sent as the first turn.
    pub queued_prompt: Option<String>,
}

/// eve's `TuiStartup`: editing-only startup state retained until the final agent header is
/// ready to paint.
pub trait TuiStartup: Send + Sync {
    /// Ends the startup composer and hands back what it held.
    fn finish(&self) -> StartupDraft;
}

/// eve's `CommandLifecycle`, narrowed to what the runner reads.
#[derive(Clone)]
pub struct RunnerLifecycle {
    /// Aborted when the command is stopping.
    pub signal: adam_client::cancel::CancelSignal,
    /// Asks the command to stop (`/exit`).
    pub request_stop: Arc<dyn Fn() + Send + Sync>,
}

impl std::fmt::Debug for RunnerLifecycle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunnerLifecycle")
            .field("aborted", &self.signal.is_cancelled())
            .finish_non_exhaustive()
    }
}

/// Remote target wiring for a `--url` session (eve's `EveTUIRunnerOptions.remote`).
pub struct RemoteRunnerOptions {
    /// The remote target.
    pub target: crate::target::RemoteDevelopmentTarget,
    /// The credential authority requests are signed with.
    pub credentials: Arc<dyn crate::remote_connection_types::DevelopmentCredentialGate>,
    /// Resolves an ambient token once the target origin is proven.
    pub resolve_oidc_token: Option<
        Arc<
            dyn Fn(
                    crate::remote_connection_types::ResolvedDeploymentIdentity,
                ) -> crate::remote_connection_types::RemoteFuture<
                    'static,
                    crate::remote_connection_types::DevelopmentOidcTokenResolution,
                > + Send
                + Sync,
        >,
    >,
    /// Resolves the target's deployment identity.
    pub resolve_deployment: Option<
        Arc<
            dyn Fn(
                    adam_client::cancel::CancelSignal,
                ) -> crate::remote_connection_types::RemoteFuture<
                    'static,
                    crate::remote_connection_types::DeploymentResolution,
                > + Send
                + Sync,
        >,
    >,
    /// Overrides the consented deployment-access repair flow (tests).
    pub run_auth_flow: Option<crate::remote_startup::RemoteAuthFlow>,
    /// The services the default repair flow needs.
    pub auth_deps: Option<Arc<dyn crate::remote_auth::RemoteAuthDeps>>,
}

impl std::fmt::Debug for RemoteRunnerOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteRunnerOptions")
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for RunnerOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunnerOptions")
            .field("target", &self.target)
            .field("display", &self.display)
            .field("onboard", &self.onboard)
            .field("scripted", &self.input.is_some())
            .finish_non_exhaustive()
    }
}

impl RunnerOptions {
    /// Options for `target` with everything else defaulted.
    #[must_use]
    pub fn new(target: DevelopmentTuiTarget) -> Self {
        let command_target = if target.is_remote() {
            crate::prompt_commands::PromptCommandTarget::Remote
        } else {
            crate::prompt_commands::PromptCommandTarget::Local
        };
        let app_root = (!target.is_remote()).then(|| target.base().workspace_root.clone());
        let server_url = Some(target.server_url().to_string());
        Self {
            app_root,
            server_url,
            client: None,
            prompt_command_handler: None,
            startup: None,
            detect_project_identity: None,
            inspect_application: None,
            vercel_auth_status: None,
            on_boot_progress: None,
            lifecycle: None,
            remote: None,
            with_exclusive_terminal: None,
            reload_environment: None,
            on_onboarding: None,
            dev_host: crate::dev_host::DevHost::default(),
            target,
            display: TuiDisplayOptions::default(),
            headers: Vec::new(),
            initial_input: None,
            onboard: false,
            theme: Theme::new(),
            ambient: Ambient::system(),
            setup: crate::setup_bridge::unavailable_bridge(),
            traces: crate::trace_store::unavailable_trace_store(),
            available_prompt_commands: crate::prompt_commands::prompt_commands_for(command_target),
            boot_detections: crate::setup_issues::default_boot_detections(),
            screen: None,
            input: None,
            events: None,
            renderer: None,
            turns: None,
            model_catalog: None,
        }
    }
}

/// How the server answered an idle session command (`/cancel`, `/clear`, `/compact`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionCommandStatus {
    /// The command was admitted; the runner follows the session for its effects.
    Accepted,
    /// There was nothing to act on (`no_active_turn` / `no_active_session`).
    NothingActive,
}

/// What one streamed turn observed (eve's `AgentTUITurnState`, minus the parked input, which
/// [`TurnSource::pending_input`] reports).
#[derive(Clone, Debug, Default)]
pub struct TurnEndState {
    /// The boundary event that closed the stream, if one did.
    pub boundary: Option<TurnBoundaryEvent>,
    /// Whether the user abandoned the stream.
    pub aborted: bool,
    /// Whether the session that ran the turn is the one that failed terminally (eve's
    /// `this.#failedSession === this.#session`).
    pub session_failed: bool,
    /// The failure that stopped the turn from dispatching, for the remote connection state.
    pub dispatch_failure: Option<crate::remote_connection_probe::RemoteProbeError>,
}

impl TurnEndState {
    /// A turn that reached `session.waiting` normally.
    #[must_use]
    pub fn waiting() -> Self {
        Self {
            boundary: Some(TurnBoundaryEvent::SessionWaiting),
            ..Self::default()
        }
    }
}

/// Where the runner gets a turn's events.
///
/// eve's runner calls `session.send()` and folds the wire stream itself. adam puts that behind a
/// trait so the scripted scenarios can supply a canned turn without an HTTP server, and so the
/// `adam-client` session stays an implementation detail of one impl.
pub trait TurnSource: Send + Sync {
    /// Dispatches `prompt` and yields the turn's events in order.
    fn send<'a>(
        &'a self,
        prompt: &'a str,
    ) -> RendererFuture<'a, TuiResult<Vec<AgentTUIStreamEvent>>>;

    /// Requests cooperative server-side cancellation of the streaming turn.
    ///
    /// Unlike dropping the stream — which forces a fresh session — the server settles the turn as
    /// `turn.cancelled` → `session.waiting`, so the stream reaches its boundary normally and the
    /// session keeps its context. Best-effort and idempotent.
    fn cancel(&self) {}

    /// Dispatches `prompt` as a live stream (eve's `#streamTurn`), when this source can stream.
    ///
    /// `None` (the default) makes the runner fall back to [`TurnSource::send`], wrapped so the
    /// renderer still owns the keys while the send is in flight, with [`TurnSource::cancel`] as
    /// the cancel control.
    fn stream_turn(&self, _prompt: &str) -> Option<AgentTUIStreamResult> {
        None
    }

    /// Posts answers to parked requests as a live stream (eve's `#streamTurn({ inputResponses
    /// })`), when this source can stream. `None` (the default) falls back to
    /// [`TurnSource::respond`].
    fn stream_respond(
        &self,
        _responses: Vec<AgentTUIInputResponse>,
    ) -> Option<AgentTUIStreamResult> {
        None
    }

    /// Human input the last streamed turn parked on (eve's `result.turnState.pendingApprovals`
    /// and `pendingQuestions`), read once the turn's stream has ended.
    fn pending_input(&self) -> PendingTurnInput {
        PendingTurnInput::default()
    }

    /// Posts answers to parked requests and yields the resumed turn's events (eve's
    /// `#streamTurn({ inputResponses })`, with no prompt).
    fn respond<'a>(
        &'a self,
        _responses: Vec<AgentTUIInputResponse>,
    ) -> RendererFuture<'a, TuiResult<Vec<AgentTUIStreamEvent>>> {
        Box::pin(std::future::ready(Ok(Vec::new())))
    }

    /// Requests cooperative cancellation of the session's active turn from the idle prompt
    /// (`/cancel`, eve's `session.cancel()`).
    fn cancel_session(&self) -> RendererFuture<'_, TuiResult<SessionCommandStatus>> {
        self.cancel();
        Box::pin(std::future::ready(Ok(SessionCommandStatus::Accepted)))
    }

    /// Clears the session's context (`/clear`).
    fn clear(&self) -> RendererFuture<'_, TuiResult<SessionCommandStatus>> {
        Box::pin(std::future::ready(Ok(SessionCommandStatus::Accepted)))
    }

    /// Compacts the session's context (`/compact`).
    fn compact(&self) -> RendererFuture<'_, TuiResult<SessionCommandStatus>> {
        Box::pin(std::future::ready(Ok(SessionCommandStatus::Accepted)))
    }

    /// Retires the durable session (`/reset`, eve's `session.reset()`) and forgets it, so the
    /// next prompt creates a fresh one. A source with no session succeeds without a call.
    fn reset(&self) -> RendererFuture<'_, TuiResult<()>> {
        Box::pin(std::future::ready(Ok(())))
    }

    /// Forgets the current session without retiring it (eve's `#startNewSession`, the session
    /// half: `this.#session = undefined`).
    fn start_new_session(&self) {}

    /// Whether this exact session was definitively rejected as stranded. Keep its inputs
    /// recorded while allowing the user to enter an explicit new-session command.
    fn session_stranded(&self) -> bool {
        false
    }

    /// eve's `#recoverFailedSession` identity check: clears the failure marker and, when the
    /// failed session is still current, forgets it. Returns whether a session was replaced, so
    /// the runner can say so.
    fn recover_failed_session(&self) -> bool {
        false
    }

    /// What the most recently streamed turn observed (eve's `result.turnState`), read once its
    /// stream has ended. `None` when the source keeps no turn state.
    fn turn_end(&self) -> Option<TurnEndState> {
        None
    }

    /// The client the source talks through (eve's `client`), for agent inspection and
    /// runtime-artifact revisions.
    fn client(&self) -> Option<Arc<adam_client::Client>> {
        None
    }

    /// The session id backing the conversation, once a send has been accepted.
    fn session_id(&self) -> Option<String> {
        None
    }

    /// Routes the wire events with no block of their own — `subagent.*`,
    /// `authorization.*`, registry handoffs — to the runner (eve passes these as
    /// `eveEventsToTUIStream` callbacks). Sources with no wire stream ignore it.
    fn set_observer(&self, _observer: Arc<dyn crate::client_turns::StreamObserver>) {}

    /// The child-session stream the subagent pump follows for live subagent sections (eve's
    /// optional `client`). `None` still shows sections, without their child content.
    fn child_stream_source(
        &self,
        _ambient: &Ambient,
    ) -> Option<Arc<dyn crate::subagent_pump::ChildStreamSource>> {
        None
    }

    /// The boundary event the last streamed turn ended on (eve's
    /// `result.turnState.boundaryEvent`).
    fn turn_boundary(&self) -> Option<TurnBoundaryEvent> {
        None
    }

    /// Follows the current session without dispatching another turn (eve's
    /// `#streamCurrentSession`), e.g. while a framework-owned OAuth callback completes a parked
    /// connection authorization. `None` when the source cannot.
    fn stream_current(&self) -> Option<AgentTUIStreamResult> {
        None
    }

    /// Opens one boundary-blind follow of the current session for server-initiated turns while
    /// the prompt is idle (eve's `sourceSession.stream({ signal })` inside
    /// `#followIdleSession`). `None` when there is no accepted session to follow.
    fn follow_idle(
        &self,
        _signal: adam_client::cancel::CancelSignal,
    ) -> Option<Box<dyn IdleFollow>> {
        None
    }
}

/// One open idle follow over a session's durable stream (see [`TurnSource::follow_idle`]).
///
/// The underlying iterator is shared across turns: each [`IdleFollow::next_turn`] reads up to
/// and including the next current-turn boundary, advancing the session cursor, so the next send
/// starts after every wake event already rendered.
pub trait IdleFollow: Send + Sync {
    /// The next server-initiated turn. Drain its `result.events`, then read
    /// [`IdleTurn::outcome`].
    fn next_turn(&self) -> IdleTurn;

    /// Whether any event arrived on this follow (drives the reconnect backoff).
    fn delivered_event(&self) -> bool;
}

/// One server-initiated turn read off an [`IdleFollow`].
pub struct IdleTurn {
    /// The turn's events, for [`AgentTUIRenderer::render_idle_stream`].
    pub result: AgentTUIStreamResult,
    /// What the turn ended on; meaningful once `result.events` has been drained.
    pub outcome: Arc<dyn Fn() -> IdleTurnOutcome + Send + Sync>,
}

impl std::fmt::Debug for IdleTurn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IdleTurn").finish_non_exhaustive()
    }
}

/// What one idle turn ended on.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IdleTurnOutcome {
    /// Whether the turn read at least one event (an empty turn means the stream ended).
    pub consumed: bool,
    /// The boundary that closed it.
    pub boundary: Option<TurnBoundaryEvent>,
    /// Whether it parked on approvals or questions ([`TurnSource::pending_input`] now returns
    /// them).
    pub parked: bool,
}

/// A [`TurnSource`] that replays canned turns in order, for the scripted scenarios.
pub struct ScriptedTurnSource {
    turns: parking_lot::Mutex<std::collections::VecDeque<Vec<AgentTUIStreamEvent>>>,
    prompts: parking_lot::Mutex<Vec<String>>,
    cancelled: std::sync::atomic::AtomicBool,
    /// What each dispatched turn parks on, in dispatch order (sends and responses alike).
    parked: parking_lot::Mutex<std::collections::VecDeque<PendingTurnInput>>,
    /// What the most recently dispatched turn parked on.
    pending: parking_lot::Mutex<PendingTurnInput>,
    responses: parking_lot::Mutex<Vec<Vec<AgentTUIInputResponse>>>,
}

impl std::fmt::Debug for ScriptedTurnSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScriptedTurnSource")
            .field("remaining", &self.turns.lock().len())
            .finish_non_exhaustive()
    }
}

impl ScriptedTurnSource {
    /// A source that answers each prompt with the next canned turn.
    #[must_use]
    pub fn new(turns: Vec<Vec<AgentTUIStreamEvent>>) -> Self {
        Self {
            turns: parking_lot::Mutex::new(turns.into()),
            prompts: parking_lot::Mutex::new(Vec::new()),
            cancelled: std::sync::atomic::AtomicBool::new(false),
            parked: parking_lot::Mutex::new(std::collections::VecDeque::new()),
            pending: parking_lot::Mutex::new(PendingTurnInput::default()),
            responses: parking_lot::Mutex::new(Vec::new()),
        }
    }

    /// Scripts what each dispatched turn parks on: the `n`th entry is what the `n`th dispatch (a
    /// prompt or a set of responses) leaves pending; dispatches past the list park on nothing.
    #[must_use]
    pub fn with_pending_input(self, parked: Vec<PendingTurnInput>) -> Self {
        *self.parked.lock() = parked.into();
        self
    }

    /// Every set of responses the runner posted, in order.
    #[must_use]
    pub fn responses(&self) -> Vec<Vec<AgentTUIInputResponse>> {
        self.responses.lock().clone()
    }

    fn dispatch_next(&self) -> Vec<AgentTUIStreamEvent> {
        *self.pending.lock() = self.parked.lock().pop_front().unwrap_or_default();
        self.turns.lock().pop_front().unwrap_or_default()
    }

    /// Every prompt the runner dispatched, in order.
    #[must_use]
    pub fn prompts(&self) -> Vec<String> {
        self.prompts.lock().clone()
    }

    /// Whether a cooperative cancel was requested.
    #[must_use]
    pub fn cancelled(&self) -> bool {
        self.cancelled.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl TurnSource for ScriptedTurnSource {
    fn send<'a>(
        &'a self,
        prompt: &'a str,
    ) -> RendererFuture<'a, TuiResult<Vec<AgentTUIStreamEvent>>> {
        self.prompts.lock().push(prompt.to_string());
        let turn = self.dispatch_next();
        Box::pin(std::future::ready(Ok(turn)))
    }

    fn cancel(&self) {
        self.cancelled
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn pending_input(&self) -> PendingTurnInput {
        self.pending.lock().clone()
    }

    /// A canned turn is a complete turn: it always settles on `session.waiting`.
    fn turn_end(&self) -> Option<TurnEndState> {
        Some(TurnEndState::waiting())
    }

    fn respond<'a>(
        &'a self,
        responses: Vec<AgentTUIInputResponse>,
    ) -> RendererFuture<'a, TuiResult<Vec<AgentTUIStreamEvent>>> {
        self.responses.lock().push(responses);
        let turn = self.dispatch_next();
        Box::pin(std::future::ready(Ok(turn)))
    }
}

/// The TUI's event loop (eve's `EveTUIRunner`).
///
/// The runner owns the session lifecycle: it dispatches prompts through its [`TurnSource`],
/// feeds each turn's events to the [`AgentTUIRenderer`], dispatches slash commands through
/// [`crate::prompt_command_handler`], and drives the HITL panels.
pub struct Runner {
    options: RunnerOptions,
}

impl std::fmt::Debug for Runner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Runner")
            .field("options", &self.options)
            .finish()
    }
}

impl Runner {
    /// Builds a runner.
    #[must_use]
    pub fn new(options: RunnerOptions) -> Self {
        Self { options }
    }

    /// The options the runner was built with.
    #[must_use]
    pub fn options(&self) -> &RunnerOptions {
        &self.options
    }

    /// Runs until the user exits.
    pub async fn run(self) -> TuiResult<()> {
        crate::run_loop::run(self.options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_auth_states_spell_themselves_like_eve() {
        use adam_protocol::message::AuthorizationOutcome;
        assert_eq!(ConnectionAuthState::Required.as_str(), "required");
        assert_eq!(ConnectionAuthState::Pending.as_str(), "pending");
        assert_eq!(
            ConnectionAuthState::Settled(AuthorizationOutcome::TimedOut).as_str(),
            "timed-out"
        );
        assert!(!ConnectionAuthState::Pending.is_settled());
        assert!(ConnectionAuthState::Settled(AuthorizationOutcome::Declined).is_settled());
    }

    #[test]
    fn scripted_turns_are_replayed_in_order_and_record_prompts() {
        let source = ScriptedTurnSource::new(vec![
            vec![AgentTUIStreamEvent::TurnStart {
                turn_id: "turn_0".into(),
            }],
            vec![AgentTUIStreamEvent::Finish { usage: None }],
        ]);
        let first = futures::executor::block_on(source.send("hello")).expect("turn");
        assert_eq!(
            first,
            vec![AgentTUIStreamEvent::TurnStart {
                turn_id: "turn_0".into()
            }]
        );
        let second = futures::executor::block_on(source.send("again")).expect("turn");
        assert_eq!(second, vec![AgentTUIStreamEvent::Finish { usage: None }]);
        // Past the script, a send yields an empty turn rather than hanging.
        assert!(
            futures::executor::block_on(source.send("third"))
                .expect("turn")
                .is_empty()
        );
        assert_eq!(source.prompts(), vec!["hello", "again", "third"]);
        assert!(!source.cancelled());
        source.cancel();
        assert!(source.cancelled());
    }
}

#[cfg(test)]
pub(crate) mod harness;

#[cfg(test)]
mod eve_tests;
