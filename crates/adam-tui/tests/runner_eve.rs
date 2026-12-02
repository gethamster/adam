//! 1:1 ports of eve's `cli/dev/tui/runner.test.ts` runner-loop cases that adam's
//! [`adam_tui::runner::Runner`] can drive through its injected renderer and [`TurnSource`] seams.
//!
//! eve's tests stub `AgentTUIRenderer` with `vi.fn` spies and a `ClientSession` whose methods are
//! spied on. Here a recording renderer answers `read_prompt` from a queue and records every
//! outcome, and a recording turn source stands in for the session (`send`, `cancel`, `clear`,
//! `compact`, `reset`).

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;

use adam_tui::errors::TuiResult;
use adam_tui::log_display_mode::LogDisplayMode;
use adam_tui::runner::{
    AgentTUIInputQuestion, AgentTUIInputQuestionResponse, AgentTUIRenderer, AgentTUISessionOptions,
    AgentTUIStreamEvent, AgentTUIToolApprovalRequest, AgentTUIToolApprovalResponse, RendererFuture,
    ResultTone, Runner, RunnerOptions, SessionCommandStatus, TurnEndState, TurnSource,
};
use adam_tui::target::{DevelopmentTargetBase, DevelopmentTuiTarget};

/// eve's `fakeRenderer({ readPrompt, renderCommandResult, renderNotice, ... })`.
#[derive(Default)]
struct RecordingRenderer {
    prompts: Mutex<VecDeque<String>>,
    queued: Mutex<VecDeque<String>>,
    results: Mutex<Vec<String>>,
    notices: Mutex<Vec<String>>,
    streams: AtomicUsize,
    shutdowns: AtomicUsize,
    resets: AtomicUsize,
    /// `Some` when the renderer supports `/loglevel` (eve's optional `logDisplayMode`).
    log_mode: Mutex<Option<LogDisplayMode>>,
    modes: Mutex<Vec<LogDisplayMode>>,
}

impl RecordingRenderer {
    fn with_prompts(prompts: &[&str]) -> Arc<Self> {
        let renderer = Self::default();
        renderer
            .prompts
            .lock()
            .extend(prompts.iter().map(|prompt| (*prompt).to_string()));
        Arc::new(renderer)
    }
}

impl AgentTUIRenderer for RecordingRenderer {
    fn render_notice(&self, text: &str) {
        self.notices.lock().push(text.to_string());
    }

    fn render_command_result(&self, text: &str, _tone: ResultTone) {
        self.results.lock().push(text.to_string());
    }

    fn read_prompt<'a>(
        &'a self,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, Option<String>> {
        let next = self.prompts.lock().pop_front();
        Box::pin(std::future::ready(next))
    }

    fn take_queued_prompt(&self) -> Option<String> {
        self.queued.lock().pop_front()
    }

    fn read_tool_approval<'a>(
        &'a self,
        _request: AgentTUIToolApprovalRequest,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, AgentTUIToolApprovalResponse> {
        Box::pin(std::future::pending())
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
        _events: Vec<AgentTUIStreamEvent>,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, ()> {
        self.streams.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }

    fn log_display_mode(&self) -> Option<LogDisplayMode> {
        *self.log_mode.lock()
    }

    fn set_log_display_mode(&self, mode: LogDisplayMode) {
        self.modes.lock().push(mode);
    }

    fn reset(&self) {
        self.resets.fetch_add(1, Ordering::SeqCst);
    }

    fn shutdown(&self) {
        self.shutdowns.fetch_add(1, Ordering::SeqCst);
    }
}

/// eve's `sessionYielding([])` with its `send`/`cancel`/`clear`/`compact`/`reset` spies.
#[derive(Default)]
struct RecordingTurns {
    sends: Mutex<Vec<String>>,
    cancels: AtomicUsize,
    clears: AtomicUsize,
    compacts: AtomicUsize,
    resets: AtomicUsize,
    session: Mutex<Option<String>>,
    reset_error: Mutex<Option<String>>,
}

impl TurnSource for RecordingTurns {
    fn send<'a>(
        &'a self,
        prompt: &'a str,
    ) -> RendererFuture<'a, TuiResult<Vec<AgentTUIStreamEvent>>> {
        self.sends.lock().push(prompt.to_string());
        *self.session.lock() = Some("session_1".into());
        Box::pin(std::future::ready(Ok(vec![AgentTUIStreamEvent::Finish {
            usage: None,
        }])))
    }

    fn cancel(&self) {
        self.cancels.fetch_add(1, Ordering::SeqCst);
    }

    fn clear(&self) -> RendererFuture<'_, TuiResult<SessionCommandStatus>> {
        self.clears.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(SessionCommandStatus::Accepted)))
    }

    fn compact(&self) -> RendererFuture<'_, TuiResult<SessionCommandStatus>> {
        self.compacts.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(SessionCommandStatus::Accepted)))
    }

    fn reset(&self) -> RendererFuture<'_, TuiResult<()>> {
        self.resets.fetch_add(1, Ordering::SeqCst);
        let error = self.reset_error.lock().clone();
        Box::pin(std::future::ready(match error {
            Some(message) => Err(adam_tui::errors::TuiError::Other(message)),
            None => {
                self.session.lock().take();
                Ok(())
            }
        }))
    }

    /// eve's `sessionYielding` turns settle on their stream's boundary.
    fn turn_end(&self) -> Option<TurnEndState> {
        Some(TurnEndState::waiting())
    }

    fn session_id(&self) -> Option<String> {
        self.session.lock().clone()
    }
}

fn local_target() -> DevelopmentTuiTarget {
    DevelopmentTuiTarget::Local(DevelopmentTargetBase {
        server_url: "http://127.0.0.1:3000".into(),
        workspace_root: "/tmp/weather-agent".into(),
        agent_root: None,
    })
}

async fn run(renderer: &Arc<RecordingRenderer>, turns: &Arc<RecordingTurns>) -> TuiResult<()> {
    let mut options = RunnerOptions::new(local_target());
    options.renderer = Some(renderer.clone());
    options.turns = Some(turns.clone());
    options.ambient = adam_tui::env::Ambient::fake(0, Default::default());
    options.boot_detections = Vec::new();
    Runner::new(options).run().await
}

/// "answers /help with the command table even without a command handler"
#[tokio::test]
async fn answers_help_with_the_command_table_even_without_a_command_handler() {
    let renderer = RecordingRenderer::with_prompts(&["/help"]);
    let turns = Arc::new(RecordingTurns::default());
    run(&renderer, &turns).await.expect("run");
    let results = renderer.results.lock().clone();
    assert_eq!(results.len(), 1, "{results:?}");
    assert!(results[0].contains("/model"));
    assert!(!results[0].contains("/channels"));
    assert!(turns.sends.lock().is_empty());
}

/// "dispatches /loglevel to the renderer and reports the outcome"
#[tokio::test]
async fn dispatches_loglevel_to_the_renderer_and_reports_the_outcome() {
    let renderer = RecordingRenderer::with_prompts(&[
        "/loglevel none",
        "/loglevel bogus",
        "/loglevel sandbox",
    ]);
    *renderer.log_mode.lock() = Some(LogDisplayMode::All);
    let turns = Arc::new(RecordingTurns::default());
    run(&renderer, &turns).await.expect("run");
    assert_eq!(
        *renderer.modes.lock(),
        vec![LogDisplayMode::None, LogDisplayMode::Sandbox]
    );
    let results = renderer.results.lock().clone();
    assert_eq!(results.len(), 3, "{results:?}");
    assert!(results[0].contains("hidden"), "{results:?}");
    assert!(results[1].contains("Unknown log level \"bogus\""));
    assert!(results[2].contains("sandbox"));
    assert!(turns.sends.lock().is_empty());
}

/// "reports /loglevel as unavailable when the renderer cannot toggle logs"
#[tokio::test]
async fn reports_loglevel_as_unavailable_when_the_renderer_cannot_toggle_logs() {
    let renderer = RecordingRenderer::with_prompts(&["/loglevel none"]);
    let turns = Arc::new(RecordingTurns::default());
    run(&renderer, &turns).await.expect("run");
    assert_eq!(
        *renderer.results.lock(),
        vec!["/loglevel is not available in this session.".to_string()]
    );
    assert!(turns.sends.lock().is_empty());
}

/// "starts a fresh session only after an explicit /reset command"
#[tokio::test]
async fn starts_a_fresh_session_only_after_an_explicit_reset_command() {
    let renderer = RecordingRenderer::with_prompts(&["first", "/reset", "second"]);
    let turns = Arc::new(RecordingTurns::default());
    run(&renderer, &turns).await.expect("run");
    assert_eq!(turns.resets.load(Ordering::SeqCst), 1);
    assert_eq!(
        *turns.sends.lock(),
        vec!["first".to_string(), "second".to_string()]
    );
}

/// "compacts the active session without sending a prompt"
#[tokio::test]
async fn compacts_the_active_session_without_sending_a_prompt() {
    let renderer = RecordingRenderer::with_prompts(&["/compact"]);
    let turns = Arc::new(RecordingTurns::default());
    *turns.session.lock() = Some("session_1".into());
    run(&renderer, &turns).await.expect("run");
    assert_eq!(turns.compacts.load(Ordering::SeqCst), 1);
    assert!(turns.sends.lock().is_empty());
    assert_eq!(
        *renderer.results.lock(),
        vec!["Compaction requested.".to_string()]
    );
}

async fn clears_the_active_session_context(command: &str) {
    let renderer = RecordingRenderer::with_prompts(&[command]);
    let turns = Arc::new(RecordingTurns::default());
    *turns.session.lock() = Some("session_1".into());
    run(&renderer, &turns).await.expect("run");
    assert_eq!(turns.clears.load(Ordering::SeqCst), 1);
    assert!(turns.sends.lock().is_empty());
    assert_eq!(
        *renderer.results.lock(),
        vec!["Context clear requested.".to_string()]
    );
}

/// "%s clears the active session context without sending a prompt" (`/clear`)
#[tokio::test]
async fn clear_clears_the_active_session_context_without_sending_a_prompt() {
    clears_the_active_session_context("/clear").await;
}

/// `/new` starts a fresh session (the same reset as `/reset`) rather than clearing context.
#[tokio::test]
async fn new_starts_a_fresh_session_without_sending_a_prompt() {
    let renderer = RecordingRenderer::with_prompts(&["/new"]);
    let turns = Arc::new(RecordingTurns::default());
    *turns.session.lock() = Some("session_1".into());
    run(&renderer, &turns).await.expect("run");
    assert_eq!(turns.resets.load(Ordering::SeqCst), 1);
    assert_eq!(turns.clears.load(Ordering::SeqCst), 0);
    assert!(turns.sends.lock().is_empty());
}

/// "cancels an active turn without sending a prompt"
#[tokio::test]
async fn cancels_an_active_turn_without_sending_a_prompt() {
    let renderer = RecordingRenderer::with_prompts(&["/cancel"]);
    let turns = Arc::new(RecordingTurns::default());
    *turns.session.lock() = Some("session_1".into());
    run(&renderer, &turns).await.expect("run");
    assert_eq!(turns.cancels.load(Ordering::SeqCst), 1);
    assert!(turns.sends.lock().is_empty());
    assert_eq!(
        *renderer.results.lock(),
        vec!["Turn cancellation requested.".to_string()]
    );
}

/// "does not call the cancel API before a session has started"
#[tokio::test]
async fn does_not_call_the_cancel_api_before_a_session_has_started() {
    let renderer = RecordingRenderer::with_prompts(&["/cancel"]);
    let turns = Arc::new(RecordingTurns::default());
    run(&renderer, &turns).await.expect("run");
    assert_eq!(turns.cancels.load(Ordering::SeqCst), 0);
    assert_eq!(
        *renderer.results.lock(),
        vec!["No active turn to cancel.".to_string()]
    );
}

/// "keeps the current transcript and session when /reset cannot reset the owner"
#[tokio::test]
async fn keeps_the_current_transcript_and_session_when_reset_cannot_reset_the_owner() {
    let renderer = RecordingRenderer::with_prompts(&["/reset"]);
    let turns = Arc::new(RecordingTurns::default());
    *turns.reset_error.lock() = Some("World unavailable".into());
    run(&renderer, &turns).await.expect("run");
    assert_eq!(turns.resets.load(Ordering::SeqCst), 1);
    assert_eq!(renderer.resets.load(Ordering::SeqCst), 0);
    assert_eq!(
        *renderer.notices.lock(),
        vec!["Couldn't reset the session: World unavailable".to_string()]
    );
}

/// "resets rather than sending a queued /reset after a turn boundary"
#[tokio::test]
async fn resets_rather_than_sending_a_queued_reset_after_a_turn_boundary() {
    let renderer = RecordingRenderer::with_prompts(&["first"]);
    renderer.queued.lock().push_back("/reset".into());
    let turns = Arc::new(RecordingTurns::default());
    run(&renderer, &turns).await.expect("run");
    assert_eq!(turns.resets.load(Ordering::SeqCst), 1);
    assert_eq!(*turns.sends.lock(), vec!["first".to_string()]);
}

/// "renders a local-only notice when the session has no trace viewer"
#[tokio::test]
async fn renders_a_local_only_notice_when_the_session_has_no_trace_viewer() {
    let renderer = RecordingRenderer::with_prompts(&["/traces"]);
    let turns = Arc::new(RecordingTurns::default());
    run(&renderer, &turns).await.expect("run");
    // adapted: eve's fake renderer lacks `renderCommandResult`, so `#renderCommandOutcome` falls
    // back to a notice; adam's renderer trait always carries the elbow outcome, which it prefers
    // (eve's "prefers the elbow-styled command result over a plain notice").
    let notices = renderer.results.lock().clone();
    assert!(
        notices
            .iter()
            .any(|text| text.contains("/traces is only available")),
        "{notices:?}"
    );
}

/// "shuts the renderer down once when /exit ends the run loop"
#[tokio::test]
async fn shuts_the_renderer_down_once_when_exit_ends_the_run_loop() {
    let renderer = RecordingRenderer::with_prompts(&["/exit"]);
    let turns = Arc::new(RecordingTurns::default());
    run(&renderer, &turns).await.expect("run");
    assert_eq!(renderer.shutdowns.load(Ordering::SeqCst), 1);
}
