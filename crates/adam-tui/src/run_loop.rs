//! The runner's event loop body — the part of eve's `cli/dev/tui/runner.ts` that actually runs.
//!
//! Kept apart from [`crate::runner`] so the renderer contract and the option/event vocabulary
//! stay readable on their own, and so the loop can be exercised against a
//! [`crate::runner::ScriptedTurnSource`] without a server.

use std::sync::{Arc, Weak};

use adam_client::agent_info::AgentInfoResult;
use futures::StreamExt;
use parking_lot::Mutex;

use crate::errors::TuiResult;
use crate::log_display_mode::{LogDisplayMode, parse_log_display_mode};
use crate::prompt_command_handler::{
    ExtensionCommand, PromptCommandHandler, PromptCommandHandlerContext,
    PromptCommandHandlerOptions, PromptCommandOutcome, PromptCommandRenderer, PromptCommandTone,
    create_prompt_command_handler,
};
use crate::prompt_commands::{PromptCommand, parse_prompt_command};
use crate::remote_connection_types::{RemoteConnectionController, RemoteConnectionState};
use crate::runner::{
    AgentTUIAgentHeader, AgentTUIInputResponse, AgentTUIRenderer, AgentTUISessionOptions,
    AgentTUIStreamEvent, AgentTUIStreamOutcome, AgentTUIStreamResult, BootProgressEvent,
    BootProgressFn, InspectApplicationFn, OnboardingReporter, ReloadEnvironmentFn, ResultTone,
    RunnerLifecycle, RunnerOptions, ScriptedTurnSource, SessionCommandStatus, StartupPhase,
    TuiStartup, TurnBoundaryEvent, TurnSource, VercelAuthStatus, VercelAuthStatusFn,
};
use crate::runtime_artifacts::RuntimeArtifactRefresher;
use crate::session_hooks::SessionHooks;
use crate::setup_issues::{
    AgentModelSnapshot, BootDetection, BootDetectionContext, GatewayCredential, ModelEndpoint,
    ModelRouting, SetupIssue, format_setup_issues_line, ordered_setup_issues,
};

/// eve's `/traces` notice for sessions without a local trace viewer.
pub const TRACES_LOCAL_ONLY_MESSAGE: &str = "/traces is only available in local dev sessions.";

/// Runs the TUI until the user exits.
///
/// eve's `#run()` is one long loop: read a prompt, decide whether it is a slash command or a
/// turn, dispatch it, render the stream, and go round again. This is that loop.
pub async fn run(mut options: RunnerOptions) -> TuiResult<()> {
    let (renderer, _input) = open_renderer(&mut options)?;
    drive(renderer, options).await
}

/// The live key reader attached to a runner-built renderer, torn down when the run ends
/// (eve's `#stop`: detach the stdin listener, then leave raw mode).
///
/// Field order is drop order: the reader task is aborted before the terminal mode is restored,
/// so nothing reads stdin once the terminal is back in cooked mode.
struct InputAttachment {
    reader: Option<tokio::task::JoinHandle<()>>,
    /// Pumps the dev host's captured output into the renderer.
    output: Option<tokio::task::JoinHandle<()>>,
    _mode: Option<crate::screen::HostTerminalMode>,
}

impl Drop for InputAttachment {
    fn drop(&mut self) {
        if let Some(reader) = self.reader.take() {
            reader.abort();
        }
        if let Some(output) = self.output.take() {
            output.abort();
        }
    }
}

/// Picks the renderer the run paints through and wires its key source.
///
/// A caller that supplied its own renderer (the scripted scenarios, `adam-cli` wiring a prepared
/// startup surface) keeps it and feeds it itself. Otherwise the runner opens a
/// [`crate::terminal_renderer::TerminalRenderer`] over the supplied screen — or the host's
/// stdout when none was supplied — and attaches exactly one key source, eve's single stdin
/// listener: a scripted [`crate::mock::MockUserInput`] queued up front, else the injected
/// [`RunnerOptions::events`] stream, else the host terminal's own events (in raw mode). The
/// live sources run on a reader task that queues each key for whichever reader is active —
/// the prompt editor, or the setup pump while a dispatched command has a question parked.
fn open_renderer(
    options: &mut RunnerOptions,
) -> TuiResult<(Arc<dyn AgentTUIRenderer>, InputAttachment)> {
    let mut attachment = InputAttachment {
        reader: None,
        output: None,
        _mode: None,
    };
    if let Some(renderer) = options.renderer.clone() {
        return Ok((renderer, attachment));
    }
    let screen: Box<dyn crate::screen::Screen + Send> = match options.screen.take() {
        Some(screen) => screen,
        None => Box::new(crate::screen::TerminalScreen::stdout(options.theme.color)),
    };
    let terminal = Arc::new(crate::terminal_renderer::TerminalRenderer::new(
        crate::terminal_renderer::TerminalRendererOptions {
            screen,
            theme: options.theme,
            display: options.display.clone(),
            ambient: options.ambient.clone(),
            render_markdown: true,
            capture_foreign_output: !options.target.is_remote(),
            available_prompt_commands: options.available_prompt_commands.clone(),
            // No production catalog is wired to `/model`/`/add`'s live argument drawer yet; those
            // commands keep their existing dedicated pickers.
            argument_suggestions: None,
        },
    ));
    // The local dev host's recorder and captured output (eve's renderer `diagnostics` option and
    // `captureForeignOutput`): every chunk the supervisor forwards is painted as the agent
    // process's own output.
    if let Some(diagnostics) = options.dev_host.diagnostics.clone() {
        terminal.set_diagnostics(diagnostics);
    }
    if let Some(mut feed) = options
        .dev_host
        .output
        .as_ref()
        .and_then(crate::dev_host::CapturedOutputFeed::take)
    {
        let painter = terminal.clone();
        attachment.output = Some(tokio::spawn(async move {
            while let Some((source, text)) = feed.recv().await {
                painter.capture_output(source, &text);
            }
        }));
    }
    if let Some(input) = options.input.clone() {
        // A scripted run feeds its keys in up front, so the prompt reader finds them already
        // queued and the whole scenario replays without a live terminal.
        for event in input.remaining() {
            match event {
                crate::mock::InputEvent::Key(key) => {
                    terminal.push_key(crate::stream_format::terminal_key_from_event(key));
                }
                crate::mock::InputEvent::Paste(text) => {
                    terminal.push_key(crate::stream_format::terminal_key_from_paste(&text));
                }
                // Checkpoints and resizes are scenario-harness markers, not keys: the scenario
                // records the screen at each one itself.
                crate::mock::InputEvent::Checkpoint(..)
                | crate::mock::InputEvent::Resize(..)
                | crate::mock::InputEvent::OscReply(..) => {}
            }
        }
    } else {
        let events = match options.events.take() {
            Some(events) => events,
            None => {
                attachment._mode = Some(crate::screen::HostTerminalMode::enter());
                crate::terminal_input::host_event_stream()
            }
        };
        // Live before the reader task first runs, so a prompt read that starts first waits
        // for its first key instead of seeing an exhausted source.
        terminal.open_input();
        let reader = terminal.clone();
        attachment.reader = Some(tokio::spawn(async move {
            reader.attach_input(events).await;
        }));
    }
    Ok((terminal, attachment))
}

/// The loop body proper, over an already-opened renderer.
async fn drive(renderer: Arc<dyn AgentTUIRenderer>, options: RunnerOptions) -> TuiResult<()> {
    let runtime = Runtime::new(renderer, options);
    // eve's `run()` `finally`: whatever way the loop unwinds — a return, an error, or (in Rust)
    // a panicking renderer or command handler — the renderer is shut down exactly once and
    // nothing late paints into the torn-down terminal.
    let _teardown = Teardown(runtime.clone());
    let _interrupt = runtime.watch_lifecycle();
    runtime.run_loop().await
}

/// eve's `run()` `finally` block.
struct Teardown(Arc<Runtime>);

impl Drop for Teardown {
    fn drop(&mut self) {
        let runtime = &self.0;
        runtime.state.lock().disposed = true;
        runtime.auth_probe_abort.cancel();
        runtime.hooks.shutdown();
        runtime.renderer.shutdown();
        if let Some(tracker) = &runtime.vercel_status {
            use crate::vercel_status::VercelStatusTracker;
            tracker.dispose();
        }
        if let Some(connection) = &runtime.remote_connection {
            connection.dispose();
        }
    }
}

/// Aborts the lifecycle watcher when the run ends (eve removes its `abort` listener).
struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

/// Polls `future` once in place and spawns the remainder only if it is still pending.
///
/// eve fires `void this.#refreshAgentInfo()` and friends: the promise starts running
/// synchronously and only its awaited remainder is deferred. Spawning outright would defer the
/// whole body behind the caller's next await instead, so a mocked, already-settled inspection
/// would land after work eve runs it before.
pub(crate) fn spawn_eager(future: impl std::future::Future<Output = ()> + Send + 'static) {
    let mut future = Box::pin(future);
    let waker = futures::task::noop_waker();
    let mut context = std::task::Context::from_waker(&waker);
    if future.as_mut().poll(&mut context).is_pending() {
        tokio::spawn(future);
    }
}

/// The title eve's runner gives a registry setup opened by a tool-result handoff.
const REGISTRY_SETUP_TITLE: &str = "Add to your agent";

/// eve's `idleRuntimeArtifactPollMs`.
const IDLE_RUNTIME_ARTIFACT_POLL: std::time::Duration = std::time::Duration::from_millis(500);
/// eve's `idleChatGptAuthPollMs`.
const IDLE_CHATGPT_AUTH_POLL_MS: i64 = 5_000;
/// eve's `idleSessionReconnectBaseDelayMs`.
const IDLE_SESSION_RECONNECT_BASE_DELAY: std::time::Duration =
    std::time::Duration::from_millis(100);
/// eve's `idleSessionReconnectMaxDelayMs`.
const IDLE_SESSION_RECONNECT_MAX_DELAY: std::time::Duration =
    std::time::Duration::from_millis(2_000);
/// eve's startup inspection deadline (`probeAgentInfo({ client, timeoutMs: 2000 })`).
const STARTUP_INFO_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(2_000);
/// eve's `settleCommandOutcome` loading-status delay.
const MODEL_RELOAD_STATUS_DELAY: std::time::Duration = std::time::Duration::from_millis(150);

/// Where a slash command was triggered from (eve's `trigger`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Trigger {
    /// The fresh-agent onboarding the runner opens itself; its outcome is not echoed.
    Startup,
    /// A typed command or a registry handoff.
    Command,
}

/// eve's runner-owned mutable state.
#[derive(Default)]
struct RunState {
    /// eve's `#agentInfo`: the normalized inspection the header shows.
    agent_info: Option<AgentInfoResult>,
    /// eve's `#startupActive`: nothing paints the header or the attention line until the
    /// startup composer finishes.
    startup_active: bool,
    /// eve's `#startupPrompt`: messages queued while the agent built.
    startup_prompt: Option<String>,
    /// eve's `#bootIssues`.
    boot_issues: Vec<SetupIssue>,
    /// eve's `#authIssue`.
    auth_issue: Option<SetupIssue>,
    /// eve's `#setupAttentionRevision`.
    setup_attention_revision: u64,
    /// eve's `#agentInfoRevision`.
    agent_info_revision: u64,
    /// eve's `#authHintStale`.
    auth_hint_stale: bool,
    /// eve's `#disposed`.
    disposed: bool,
    /// eve's `#reportedFirstResponse`.
    reported_first_response: bool,
    /// A command chosen from `/help`'s drawer, seeded as the next prompt's draft (eve's
    /// `initialDraft = selected` after `choosePromptCommand` resolves).
    pending_initial_draft: Option<String>,
}

/// eve's `EveTUIRunner`: everything one run of the loop owns.
struct Runtime {
    weak: Weak<Runtime>,
    renderer: Arc<dyn AgentTUIRenderer>,
    turns: Arc<dyn TurnSource>,
    hooks: Arc<SessionHooks>,
    handler: Option<Arc<dyn PromptCommandHandler>>,
    /// eve's `#name`.
    title: String,
    display: AgentTUISessionOptions,
    app_root: Option<String>,
    server_url: Option<String>,
    client: Option<Arc<adam_client::Client>>,
    ambient: crate::env::Ambient,
    boot_detections: Arc<Vec<Box<dyn BootDetection>>>,
    vercel_status: Option<crate::vercel_status::DevelopmentVercelStatusTracker>,
    remote_connection: Option<Arc<dyn RemoteConnectionController>>,
    remote_auth_flow: Option<crate::remote_startup::RemoteAuthFlow>,
    remote_auth_deps: Option<Arc<dyn crate::remote_auth::RemoteAuthDeps>>,
    runtime_artifacts: Option<Arc<RuntimeArtifactRefresher>>,
    startup: Option<Arc<dyn TuiStartup>>,
    initial_input: Option<String>,
    onboard: bool,
    available_prompt_commands: Vec<&'static crate::prompt_commands::PromptCommandSpec>,
    traces: crate::trace_store::SharedTraceStore,
    inspect_application: Option<InspectApplicationFn>,
    vercel_auth_status: Option<VercelAuthStatusFn>,
    on_boot_progress: Mutex<Option<BootProgressFn>>,
    lifecycle: Option<RunnerLifecycle>,
    with_exclusive_terminal: Option<crate::setup_commands::WithExclusiveTerminal>,
    reload_environment: Option<ReloadEnvironmentFn>,
    on_onboarding: Option<OnboardingReporter>,
    state: Mutex<RunState>,
    /// eve's `#authProbeAbort`.
    auth_probe_abort: adam_client::cancel::CancelSignal,
}

/// How one prompt read ended (eve's `readPrompt` resolving, resolving `undefined`, or
/// rejecting with an interrupt when a server-initiated request suspended it).
enum PromptRead {
    /// The user submitted a draft.
    Submitted(String),
    /// The prompt closed (an exit) or was suspended.
    Closed,
    /// An idle wake turn parked on approvals or questions suspended the prompt (eve's
    /// `#idleInputResult`).
    Parked,
}

impl Runtime {
    fn new(renderer: Arc<dyn AgentTUIRenderer>, options: RunnerOptions) -> Arc<Self> {
        let turns: Arc<dyn TurnSource> = options
            .turns
            .clone()
            .unwrap_or_else(|| Arc::new(ScriptedTurnSource::new(Vec::new())));
        let client = options.client.clone().or_else(|| turns.client());
        let handler = options.prompt_command_handler.clone().or_else(|| {
            Some(create_prompt_command_handler(PromptCommandHandlerOptions {
                target: options.target.clone(),
                bridge: options.setup.clone(),
                apply_model: None,
                model_change_refusal: None,
                model_flow: None,
                model_catalog: options.model_catalog.clone(),
            }))
        });
        let title =
            crate::target::resolve_tui_title(options.display.name.as_deref(), &options.target)
                .unwrap_or_else(|| "adam".to_string());
        let display = AgentTUISessionOptions {
            title: Some(title.clone()),
            tools: Some(options.display.tools),
            reasoning: Some(options.display.reasoning),
            subagents: Some(options.display.subagents),
            connection_auth: Some(options.display.connection_auth),
            assistant_response_stats: Some(options.display.assistant_response_stats),
            context_size: options.display.context_size,
            ..AgentTUISessionOptions::default()
        };
        // eve's runner-owned session state: the subagent pump, the connection-authorization
        // lifecycle and the registry-setup queue, fed by every turn's translator.
        let hooks = SessionHooks::new(
            renderer.clone(),
            turns.child_stream_source(&options.ambient),
            options.ambient.sleeper.clone(),
            options.app_root.is_some(),
        );
        turns.set_observer(hooks.clone());

        let vercel_status = match (&options.app_root, &options.detect_project_identity) {
            (Some(app_root), Some(detect)) => {
                let painter = renderer.clone();
                Some(crate::vercel_status::create_vercel_status_tracker(
                    crate::vercel_status::VercelStatusTrackerOptions {
                        app_root: app_root.clone(),
                        on_change: Box::new(move |snapshot| painter.set_vercel_status(snapshot)),
                        detect_identity: detect.clone(),
                        resolve_team_slug: Arc::new(NoModelTeamSlug),
                    },
                ))
            }
            _ => None,
        };
        let (remote_connection, remote_auth_flow, remote_auth_deps) =
            match (options.remote, client.clone()) {
                (Some(remote), Some(client)) => {
                    let painter = renderer.clone();
                    let controller = crate::remote_connection::create_remote_connection_controller(
                        crate::remote_connection_types::RemoteConnectionControllerOptions {
                            client,
                            credentials: remote.credentials,
                            target: remote.target,
                            resolve_oidc_token: remote.resolve_oidc_token,
                            resolve_deployment: remote.resolve_deployment,
                            on_change: Box::new(move |snapshot| {
                                painter.set_remote_connection_status(snapshot);
                            }),
                        },
                        options.ambient.sleeper.clone(),
                    );
                    (
                        Some(Arc::new(controller) as Arc<dyn RemoteConnectionController>),
                        remote.run_auth_flow,
                        remote.auth_deps,
                    )
                }
                _ => (None, None, None),
            };
        let runtime_artifacts = match (&options.server_url, &client) {
            (Some(server_url), Some(client)) if remote_connection.is_none() => Some(Arc::new(
                RuntimeArtifactRefresher::new(server_url, client.sessions.context()),
            )),
            _ => None,
        };

        Arc::new_cyclic(|weak| Self {
            weak: weak.clone(),
            renderer,
            turns,
            hooks,
            handler,
            title,
            display,
            app_root: options.app_root,
            server_url: options.server_url,
            client,
            ambient: options.ambient,
            boot_detections: Arc::new(options.boot_detections),
            vercel_status,
            remote_connection,
            remote_auth_flow,
            remote_auth_deps,
            runtime_artifacts,
            startup: options.startup,
            initial_input: options.initial_input,
            onboard: options.onboard,
            available_prompt_commands: options.available_prompt_commands,
            traces: options.traces,
            inspect_application: options.inspect_application,
            vercel_auth_status: options.vercel_auth_status,
            on_boot_progress: Mutex::new(options.on_boot_progress),
            lifecycle: options.lifecycle,
            with_exclusive_terminal: options.with_exclusive_terminal,
            reload_environment: options.reload_environment,
            on_onboarding: options.on_onboarding,
            state: Mutex::new(RunState {
                startup_active: true,
                ..RunState::default()
            }),
            auth_probe_abort: adam_client::cancel::CancelSignal::new(),
        })
    }

    fn arc(&self) -> Arc<Self> {
        self.weak
            .upgrade()
            .expect("the runtime outlives every task it starts")
    }

    /// eve's `onStop` listener: the lifecycle's abort interrupts whatever the renderer is doing.
    fn watch_lifecycle(&self) -> AbortOnDrop {
        let Some(lifecycle) = &self.lifecycle else {
            return AbortOnDrop(None);
        };
        if lifecycle.signal.is_cancelled() {
            self.renderer.request_interrupt();
            return AbortOnDrop(None);
        }
        let signal = lifecycle.signal.clone();
        let renderer = self.renderer.clone();
        AbortOnDrop(Some(tokio::spawn(async move {
            signal.cancelled().await;
            renderer.request_interrupt();
        })))
    }

    fn lifecycle_aborted(&self) -> bool {
        self.lifecycle
            .as_ref()
            .is_some_and(|lifecycle| lifecycle.signal.is_cancelled())
    }

    /// eve's `devBootPhase`: runs `run` and reports its start and finish, timed by `clock`.
    /// A `None` reporter just runs `run`.
    async fn boot_phase<T>(
        clock: &dyn crate::env::Clock,
        phase: &str,
        run: impl std::future::Future<Output = T>,
        report: Option<BootProgressFn>,
    ) -> T {
        let Some(report) = report else {
            return run.await;
        };
        let started = clock.now_ms();
        report(BootProgressEvent::PhaseStarted(phase.to_string()));
        let result = run.await;
        report(BootProgressEvent::PhaseFinished {
            phase: phase.to_string(),
            elapsed_ms: clock.now_ms() - started,
        });
        result
    }

    /// eve's `#reportBeforeFirstPaint`: reported once, then the reporter is dropped.
    fn report_before_first_paint(&self) {
        let report = self.on_boot_progress.lock().take();
        if let Some(report) = report {
            report(BootProgressEvent::BeforeFirstPaint);
        }
    }

    // ---- agent inspection and the startup header -------------------------------------------

    /// eve's `#loadInitialAgentInfo`: fetches the agent inspection payload (best-effort) and
    /// renders the startup header. Never fails: a missing or unauthorized `/eve/v1/info` simply
    /// yields a header without the agent's configuration detail.
    async fn load_initial_agent_info(&self) {
        if self.server_url.is_none() {
            self.report_before_first_paint();
            if !self.onboard {
                self.render_setup_issues(None).await;
            }
            return;
        }
        let mut info = None;
        if let Some(connection) = &self.remote_connection {
            if let RemoteConnectionState::Ready { info: ready, .. } = connection.check().await {
                info = ready.map(|info| (*info).clone());
            }
        } else if let Some(client) = &self.client {
            const PHASE: &str = "connecting to agent";
            let report = self.on_boot_progress.lock().clone();
            let probe = Self::boot_phase(
                self.ambient.clock.as_ref(),
                PHASE,
                crate::remote_connection_probe::probe_agent_info(
                    client,
                    adam_client::cancel::CancelSignal::new(),
                    &self.ambient.sleeper,
                    STARTUP_INFO_TIMEOUT,
                ),
                report,
            )
            .await;
            info = probe.ok().map(|info| (*info).clone());
        }
        self.report_before_first_paint();
        let header_info = self.replace_agent_info(info);
        if !self.onboard {
            self.render_setup_issues(header_info).await;
        }
    }

    /// eve's `#replaceAgentInfo`: normalizes a locally loaded credential into the snapshot,
    /// caches it, and repaints the header once the startup composer is gone.
    fn replace_agent_info(&self, info: Option<AgentInfoResult>) -> Option<AgentInfoResult> {
        let header_info = if self.app_root.is_none() {
            info
        } else {
            normalize_agent_info(info, self.ambient.env.as_ref())
        };
        let startup_active = {
            let mut state = self.state.lock();
            state.agent_info = header_info.clone();
            state.startup_active
        };
        let Some(server_url) = self.server_url.clone() else {
            return header_info;
        };
        if startup_active {
            return header_info;
        }
        self.renderer.render_agent_header(AgentTUIAgentHeader {
            name: self.title.clone(),
            server_url,
            info: header_info.clone(),
        });
        header_info
    }

    fn agent_info(&self) -> Option<AgentInfoResult> {
        self.state.lock().agent_info.clone()
    }

    /// eve's `#finishStartup`.
    fn finish_startup(&self) -> Option<String> {
        let startup = self.startup.as_ref().map(|startup| startup.finish());
        self.state.lock().startup_prompt = startup
            .as_ref()
            .and_then(|startup| startup.queued_prompt.clone());
        match startup {
            Some(startup) => Some(startup.draft),
            None => self.initial_input.clone(),
        }
    }

    /// eve's `#refreshAgentInfo`.
    async fn refresh_agent_info(self: Arc<Self>) {
        let revision = {
            let mut state = self.state.lock();
            state.agent_info_revision += 1;
            state.agent_info_revision
        };
        let next = self.read_agent_info().await;
        {
            let state = self.state.lock();
            if state.disposed || revision != state.agent_info_revision {
                return;
            }
        }
        let Some(next) = next else { return };
        self.replace_agent_info(Some(next));
        let info = self.agent_info();
        spawn_eager(self.clone().refresh_setup_attention(info));
    }

    /// eve's `#readAgentInfo`.
    async fn read_agent_info(&self) -> Option<AgentInfoResult> {
        let client = self.client.as_ref()?;
        crate::remote_connection_probe::probe_agent_info(
            client,
            adam_client::cancel::CancelSignal::new(),
            &self.ambient.sleeper,
            crate::remote_connection_probe::DEFAULT_PROBE_TIMEOUT,
        )
        .await
        .ok()
        .map(|info| (*info).clone())
    }

    /// eve's `#handleRuntimeArtifactsChanged`.
    fn handle_runtime_artifacts_changed(&self) {
        spawn_eager(self.arc().refresh_agent_info());
    }

    /// eve's `#refreshHeaderFromRemoteConnection`.
    fn refresh_header_from_remote_connection(&self) {
        if self.state.lock().startup_active {
            return;
        }
        let Some(connection) = &self.remote_connection else {
            return;
        };
        let RemoteConnectionState::Ready {
            info: Some(info), ..
        } = connection.current().connection
        else {
            return;
        };
        let info = (*info).clone();
        if self
            .agent_info()
            .is_some_and(|current| same_agent_model(&current, &info))
        {
            return;
        }
        self.state.lock().agent_info = Some(info.clone());
        let Some(server_url) = self.server_url.clone() else {
            return;
        };
        self.renderer.render_agent_header(AgentTUIAgentHeader {
            name: self.title.clone(),
            server_url,
            info: Some(info),
        });
    }

    // ---- setup attention --------------------------------------------------------------------

    fn detection_context_issues(
        &self,
        info: Option<AgentInfoResult>,
    ) -> impl std::future::Future<Output = Vec<SetupIssue>> + Send + 'static {
        let detections = self.boot_detections.clone();
        let app_root = self.app_root.clone().unwrap_or_default();
        let env = self.ambient.env.clone();
        async move {
            let snapshot = info.as_ref().map(agent_model_snapshot);
            let exists = |path: &std::path::Path| path.exists();
            let context = BootDetectionContext {
                app_root: std::path::PathBuf::from(app_root),
                env: env.as_ref(),
                info: snapshot.as_ref(),
                path_exists: &exists,
            };
            crate::setup_issues::detect_setup_issues(&detections, &context).await
        }
    }

    /// eve's `#renderSetupIssues`.
    async fn render_setup_issues(&self, info: Option<AgentInfoResult>) {
        if self.app_root.is_none() {
            return;
        }
        let issues = self.detection_context_issues(info).await;
        self.state.lock().boot_issues = issues;
        self.paint_setup_attention();
        // Login state is a subprocess round-trip, too costly for the cheap boot detections
        // above, so it rides its own probe off the critical path.
        self.probe_auth_issue();
    }

    /// eve's `#paintSetupAttention`.
    fn paint_setup_attention(&self) {
        let issues = {
            let state = self.state.lock();
            if state.startup_active {
                return;
            }
            ordered_setup_issues(&state.boot_issues, state.auth_issue.as_ref())
        };
        let inspection_warning = self.remote_connection.as_ref().and_then(|connection| {
            match connection.current().connection {
                RemoteConnectionState::Ready { warning, .. } => warning,
                _ => None,
            }
        });
        if issues.is_empty() {
            if let Some(warning) = inspection_warning {
                self.renderer.render_setup_warning(&warning);
            } else {
                self.renderer.clear_setup_warning();
            }
        } else {
            self.renderer
                .render_setup_warning(&format_setup_issues_line(&issues));
        }
    }

    fn gateway_project_connection(&self) -> bool {
        self.ambient.env.var("EVE_MODEL_CONNECTION").as_deref() == Some("ai-gateway-project")
    }

    /// eve's `#probeAuthIssue`.
    fn probe_auth_issue(&self) {
        let (Some(app_root), Some(probe)) =
            (self.app_root.clone(), self.vercel_auth_status.clone())
        else {
            return;
        };
        if !self.gateway_project_connection() {
            return;
        }
        let runtime = self.arc();
        spawn_eager(async move {
            let Ok(status) = probe(app_root, runtime.auth_probe_abort.clone()).await else {
                return;
            };
            {
                let mut state = runtime.state.lock();
                if state.disposed || state.auth_hint_stale {
                    return;
                }
                state.auth_issue = auth_issue_for_status(status);
            }
            runtime.paint_setup_attention();
        });
    }

    /// eve's `#refreshSetupAttention`: authoritative re-read of detections and auth after a
    /// setup command changed local state.
    async fn refresh_setup_attention(self: Arc<Self>, info: Option<AgentInfoResult>) {
        let Some(app_root) = self.app_root.clone() else {
            return;
        };
        let revision = {
            let mut state = self.state.lock();
            state.setup_attention_revision += 1;
            state.setup_attention_revision
        };
        let detection = self.detection_context_issues(info);
        let auth = async {
            match (&self.vercel_auth_status, self.gateway_project_connection()) {
                (Some(probe), true) => Some(probe(app_root, self.auth_probe_abort.clone()).await),
                _ => None,
            }
        };
        let (issues, auth) = futures::future::join(detection, auth).await;
        let auth_issue = match auth {
            Some(Err(_)) => return,
            Some(Ok(status)) => auth_issue_for_status(status),
            None => None,
        };
        {
            let mut state = self.state.lock();
            if state.disposed || revision != state.setup_attention_revision {
                return;
            }
            state.boot_issues = issues;
            state.auth_issue = auth_issue;
        }
        self.paint_setup_attention();
    }

    // ---- command outcomes and effects -------------------------------------------------------

    /// eve's `#renderCommandOutcome`: one elbow-hung outcome under the echoed command.
    fn render_command_outcome(&self, text: Option<&str>, tone: Option<PromptCommandTone>) {
        let Some(text) = text else { return };
        let tone = match tone {
            Some(PromptCommandTone::Success) => ResultTone::Success,
            Some(PromptCommandTone::Error) => ResultTone::Error,
            None => ResultTone::Neutral,
        };
        self.renderer.render_command_result(text, tone);
    }

    /// eve's `#settleCommandOutcome`: applies a command's effect before the panel releases.
    async fn settle_command_outcome(
        &self,
        mut outcome: PromptCommandOutcome,
    ) -> PromptCommandOutcome {
        let Some(effect) = outcome.effect.take() else {
            return outcome;
        };
        let reload = matches!(
            effect,
            crate::setup_commands::SetupCommandEffect::ModelAccessChanged { reload: true, .. }
        );
        let apply = self.apply_command_effect(effect);
        if !reload {
            apply.await;
            return outcome;
        }
        tokio::pin!(apply);
        let status = self.ambient.sleeper.sleep(MODEL_RELOAD_STATUS_DELAY);
        tokio::pin!(status);
        tokio::select! {
            biased;
            () = &mut apply => return outcome,
            () = &mut status => {}
        }
        if self.state.lock().startup_active {
            self.renderer
                .set_startup_phase(Some(StartupPhase::Updating));
        }
        if let Some(flow) = self.renderer.setup_flow() {
            flow.set_status(Some(crate::setup_flow::SetupFlowStatus::Working(
                "Loading selected model…".to_string(),
            )));
        }
        apply.await;
        outcome
    }

    /// eve's `#applyCommandEffect`.
    async fn apply_command_effect(&self, effect: crate::setup_commands::SetupCommandEffect) {
        use crate::setup_commands::SetupCommandEffect;
        use crate::vercel_status::{VercelStatusEffect, VercelStatusTracker};
        match effect {
            SetupCommandEffect::ModelAccessChanged { reload, model } => {
                if let Some(tracker) = &self.vercel_status {
                    tracker.apply_effect(VercelStatusEffect::RefreshIdentity);
                }
                self.state.lock().auth_hint_stale = true;
                self.refresh_model_access(reload, model).await;
            }
            SetupCommandEffect::Deployed => {
                if let Some(tracker) = &self.vercel_status {
                    tracker.apply_effect(VercelStatusEffect::Deployed);
                }
                self.state.lock().auth_hint_stale = true;
                let info = self.agent_info();
                spawn_eager(self.arc().refresh_setup_attention(info));
            }
        }
    }

    /// eve's `#refreshModelAccess`.
    async fn refresh_model_access(
        &self,
        reload: bool,
        model: Option<crate::setup_commands::ModelAccessModel>,
    ) {
        let Some(app_root) = self.app_root.clone() else {
            return;
        };
        {
            // Invalidate inspections started before this selection, including watcher
            // notifications.
            let mut state = self.state.lock();
            state.agent_info_revision += 1;
            state.setup_attention_revision += 1;
        }
        if let Some(reload_environment) = &self.reload_environment {
            reload_environment(app_root).await;
        }
        if reload && let Some(artifacts) = &self.runtime_artifacts {
            artifacts.refresh_after_source_change().await;
        }
        let current = self.agent_info();
        match (model, current) {
            (Some(model), Some(mut info)) => {
                merge_model_access(&mut info, &model);
                self.replace_agent_info(Some(info));
            }
            (_, current) => {
                self.replace_agent_info(current);
            }
        }
        {
            let mut state = self.state.lock();
            state.boot_issues = Vec::new();
            state.auth_issue = None;
        }
        self.paint_setup_attention();
        spawn_eager(self.arc().refresh_agent_info());
    }

    /// eve's `#handleExtensionCommand` + `#executeExtensionCommand`.
    async fn execute_extension_command(
        &self,
        command: ExtensionCommand,
        title: &str,
        trigger: Trigger,
        initial_model_step: bool,
    ) -> Option<PromptCommandOutcome> {
        let pending = match &self.handler {
            None => PromptCommandOutcome {
                message: Some(format!(
                    "/{} is not available in this session.",
                    command.name
                )),
                tone: None,
                effect: None,
                cancelled: false,
            },
            Some(handler) => {
                struct Bridge<'a>(&'a dyn AgentTUIRenderer);
                impl PromptCommandRenderer for Bridge<'_> {
                    fn setup_flow(&self) -> Option<&dyn crate::setup_flow::SetupFlowRenderer> {
                        self.0.setup_flow()
                    }
                }
                let bridge = Bridge(self.renderer.as_ref());
                let endpoint = self
                    .agent_info()
                    .and_then(|info| info.agent.model.endpoint.clone());
                let chatgpt_account_label = endpoint.as_ref().and_then(|endpoint| {
                    (endpoint.get("kind").and_then(serde_json::Value::as_str) == Some("chatgpt")
                        && endpoint.get("state").and_then(serde_json::Value::as_str)
                            == Some("ready"))
                    .then(|| {
                        endpoint
                            .get("accountLabel")
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_string)
                    })
                    .flatten()
                });
                let weak = self.weak.clone();
                let settle_outcome: crate::prompt_command_handler::SettleOutcome =
                    Arc::new(move |outcome| {
                        let weak = weak.clone();
                        Box::pin(async move {
                            match weak.upgrade() {
                                Some(runtime) => runtime.settle_command_outcome(outcome).await,
                                None => outcome,
                            }
                        })
                    });
                let context = PromptCommandHandlerContext {
                    renderer: &bridge,
                    title: title.to_string(),
                    initial_model_step,
                    on_onboarding_screen: None,
                    chatgpt_account_label,
                    settle_outcome: Some(settle_outcome),
                    with_exclusive_terminal: self.with_exclusive_terminal.clone(),
                };
                race_setup_pump(self.renderer.as_ref(), handler.handle(command, context)).await
            }
        };
        let outcome = self.settle_command_outcome(pending).await;
        if trigger != Trigger::Startup {
            self.render_command_outcome(outcome.message.as_deref(), outcome.tone);
        }
        self.refresh_header_from_remote_connection();
        Some(outcome)
    }

    /// eve's `#runInitialAgentOnboarding`.
    async fn run_initial_agent_onboarding(&self) -> Option<PromptCommandOutcome> {
        if let Some(reporter) = &self.on_onboarding {
            (reporter.step)("model_provider");
        }
        let outcome = self
            .execute_extension_command(
                ExtensionCommand {
                    name: crate::prompt_commands::PromptCommandExtensionName::Login,
                    argument: String::new(),
                },
                &self.title,
                Trigger::Startup,
                true,
            )
            .await;
        let cancelled = outcome.as_ref().is_some_and(|outcome| outcome.cancelled);
        let failed = outcome
            .as_ref()
            .is_some_and(|outcome| outcome.tone == Some(PromptCommandTone::Error));
        if let Some(reporter) = &self.on_onboarding {
            if !cancelled && !failed {
                (reporter.step)("connection_ready");
            }
            let result = if cancelled {
                "cancelled"
            } else if failed {
                "error"
            } else {
                "completed"
            };
            (reporter.terminal)("model_provider", result);
        }
        outcome
    }

    /// eve's `#openRegistrySetup`.
    async fn open_registry_setup(&self, address: String) {
        self.execute_extension_command(
            ExtensionCommand {
                name: crate::prompt_commands::PromptCommandExtensionName::Add,
                argument: address,
            },
            REGISTRY_SETUP_TITLE,
            Trigger::Command,
            false,
        )
        .await;
    }

    /// eve's `#openTraceViewer`.
    async fn open_trace_viewer(&self, argument: &str) {
        let Some(viewer) = self
            .renderer
            .trace_viewer()
            .filter(|_| self.app_root.is_some())
        else {
            self.render_command_outcome(Some(TRACES_LOCAL_ONLY_MESSAGE), None);
            return;
        };
        viewer
            .open(
                self.traces.clone(),
                crate::traces::trace_viewer_session::TraceViewerOpenOptions {
                    session_id: self.turns.session_id(),
                    reference: (!argument.is_empty()).then(|| argument.to_string()),
                },
            )
            .await;
    }

    /// eve's `#showApplicationInfo`.
    async fn show_application_info(&self) {
        let Some(app_root) = self.app_root.clone() else {
            self.render_command_outcome(
                Some("/info is only available in local dev sessions."),
                None,
            );
            return;
        };
        let Some(inspect) = &self.inspect_application else {
            self.render_command_outcome(Some(&self.title), None);
            return;
        };
        match inspect(app_root).await {
            Ok(report) => {
                if self.renderer.supports_transient_panels() {
                    self.renderer.show_info_panel(&report).await;
                } else {
                    self.render_command_outcome(Some(&report), None);
                }
            }
            Err(error) => self.render_command_outcome(
                Some(&format!("Couldn't inspect the application: {error}")),
                Some(PromptCommandTone::Error),
            ),
        }
    }

    // ---- session lifecycle -----------------------------------------------------------------

    /// eve's `#startNewSession`.
    fn start_new_session(&self) {
        self.hooks.start_new_session();
        self.turns.start_new_session();
        if let Some(artifacts) = &self.runtime_artifacts {
            artifacts.clear();
        }
    }

    /// eve's `#recoverFailedSession`: clears one failure marker and replaces its source only by
    /// identity, saying why.
    fn recover_failed_session(&self, aborted: bool) {
        if !self.turns.recover_failed_session() {
            return;
        }
        self.start_new_session();
        if aborted {
            self.renderer.render_notice(
                "Stopped following the turn and started a new session. Earlier context was cleared; the interrupted turn may still be running on the server.",
            );
        } else {
            self.renderer.render_session_boundary();
        }
    }

    /// eve's `#resetCurrentSession`: resets the durable owner before clearing the local
    /// conversation view.
    async fn reset_current_session(&self) {
        if let Err(error) = self.turns.reset().await {
            self.renderer
                .render_notice(&format!("Couldn't reset the session: {error}"));
            return;
        }
        self.start_new_session();
        self.renderer.reset();
    }

    // ---- prompt reads and the idle follow --------------------------------------------------

    /// One idle refresh (eve's `refresh` inside `#readPromptWithIdleRefresh`).
    async fn idle_refresh(
        self: Arc<Self>,
        info_refresh_pending: Arc<std::sync::atomic::AtomicBool>,
        last_chatgpt_refresh: Arc<Mutex<i64>>,
    ) {
        use std::sync::atomic::Ordering;
        let Some(artifacts) = self.runtime_artifacts.clone() else {
            return;
        };
        if artifacts.refresh_idle().await.is_some() {
            self.handle_runtime_artifacts_changed();
        }
        if self.app_root.is_some()
            && self.agent_info().is_none()
            && !info_refresh_pending.swap(true, Ordering::SeqCst)
        {
            let runtime = self.clone();
            spawn_eager(async move {
                runtime.refresh_agent_info().await;
                info_refresh_pending.store(false, Ordering::SeqCst);
            });
        }
        let endpoint = self
            .agent_info()
            .and_then(|info| info.agent.model.endpoint.clone());
        let refresh_chatgpt = endpoint.is_some_and(|endpoint| {
            endpoint.get("kind").and_then(serde_json::Value::as_str) == Some("chatgpt")
                && matches!(
                    endpoint.get("state").and_then(serde_json::Value::as_str),
                    Some("signed-out" | "reauth-required")
                )
        });
        let now = self.ambient.now_ms();
        let due = {
            let mut last = last_chatgpt_refresh.lock();
            let due = refresh_chatgpt && now - *last >= IDLE_CHATGPT_AUTH_POLL_MS;
            if due {
                *last = now;
            }
            due
        };
        if due {
            spawn_eager(self.clone().refresh_agent_info());
        }
    }

    /// eve's `#readPromptWithIdleRefresh`: while the prompt is open, poll the runtime-artifact
    /// revision every 500ms; once it resolves, wait for the in-flight refresh before returning
    /// so the next send sees the refreshed agent.
    async fn read_prompt_with_idle_refresh(
        &self,
        options: AgentTUISessionOptions,
    ) -> Option<String> {
        let prompt = self.renderer.read_prompt(options);
        if self.runtime_artifacts.is_none() {
            return prompt.await;
        }
        let runtime = self.arc();
        let info_refresh_pending = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let last_chatgpt_refresh = Arc::new(Mutex::new(i64::MIN / 2));
        let start_refresh = || {
            Box::pin(
                runtime
                    .clone()
                    .idle_refresh(info_refresh_pending.clone(), last_chatgpt_refresh.clone()),
            )
        };
        let mut in_flight = Some(start_refresh());
        let mut tick = self.ambient.sleeper.sleep(IDLE_RUNTIME_ARTIFACT_POLL);
        tokio::pin!(prompt);
        loop {
            tokio::select! {
                biased;
                result = &mut prompt => {
                    if let Some(refresh) = in_flight.take() {
                        refresh.await;
                    }
                    return result;
                }
                () = async { in_flight.as_mut().expect("guarded").await }, if in_flight.is_some() => {
                    in_flight = None;
                }
                () = &mut tick => {
                    tick = self.ambient.sleeper.sleep(IDLE_RUNTIME_ARTIFACT_POLL);
                    if in_flight.is_none() {
                        in_flight = Some(start_refresh());
                    }
                    // A zero-delay sleeper must not starve the prompt it races.
                    tokio::task::yield_now().await;
                }
            }
        }
    }

    /// eve's `#readPromptFollowingSession`: while the prompt is open, follow the session for
    /// server-initiated turns (background-task completions, schedules, channel deliveries);
    /// once the prompt returns, stop the follow and wait for it before the next send, so both
    /// readers advance the same session cursor and nothing already rendered is replayed.
    async fn read_prompt_following_session(&self, options: AgentTUISessionOptions) -> PromptRead {
        self.hooks.set_reading_prompt(true);
        let read = self.read_prompt_following_session_inner(options).await;
        self.hooks.set_reading_prompt(false);
        read
    }

    async fn read_prompt_following_session_inner(
        &self,
        options: AgentTUISessionOptions,
    ) -> PromptRead {
        let prompt_future = self.read_prompt_with_idle_refresh(options.clone());
        if !self.renderer.renders_idle_streams() || self.turns.session_id().is_none() {
            return match prompt_future.await {
                Some(prompt) => PromptRead::Submitted(prompt),
                None => PromptRead::Closed,
            };
        }
        let signal = adam_client::cancel::CancelSignal::new();
        let follow_future = self.follow_idle_session(signal.clone(), options);
        tokio::pin!(prompt_future);
        tokio::pin!(follow_future);
        let mut parked: Option<bool> = None;
        let prompt = loop {
            tokio::select! {
                prompt = &mut prompt_future => break prompt,
                end = &mut follow_future, if parked.is_none() => parked = Some(end),
            }
        };
        signal.cancel();
        let parked = match parked {
            Some(parked) => parked,
            None => follow_future.await,
        };
        match prompt {
            _ if parked => PromptRead::Parked,
            Some(prompt) => PromptRead::Submitted(prompt),
            None => PromptRead::Closed,
        }
    }

    /// eve's `#followIdleSession`: holds one boundary-blind session stream open, splitting it
    /// into complete turns rendered through [`AgentTUIRenderer::render_idle_stream`]. Returns
    /// `true` when a wake turn parked on human input (the prompt was suspended so the runner
    /// can answer it). A stream that ends is reopened with eve's backoff (100ms doubling to 2s,
    /// reset whenever an event arrived).
    async fn follow_idle_session(
        &self,
        signal: adam_client::cancel::CancelSignal,
        options: AgentTUISessionOptions,
    ) -> bool {
        let mut delay = IDLE_SESSION_RECONNECT_BASE_DELAY;
        let idle_options = AgentTUISessionOptions {
            continue_session: true,
            ..options
        };
        while !signal.is_cancelled() {
            let Some(follow) = self.turns.follow_idle(signal.clone()) else {
                break;
            };
            while !signal.is_cancelled() {
                let turn = follow.next_turn();
                let render = self
                    .renderer
                    .render_idle_stream(turn.result, idle_options.clone());
                let cancelled = signal.clone();
                tokio::select! {
                    () = render => {}
                    () = cancelled.cancelled() => return false,
                }
                let outcome = (turn.outcome)();
                if self.turns.session_stranded() {
                    signal.cancelled().await;
                    return false;
                }
                self.hooks
                    .enter_pending_connection_authorization(outcome.boundary);
                if outcome.parked {
                    self.renderer.suspend_prompt_for_input();
                    return true;
                }
                if matches!(
                    outcome.boundary,
                    Some(TurnBoundaryEvent::SessionCompleted | TurnBoundaryEvent::SessionFailed)
                ) {
                    // Wait for the prompt: the follow is over, but it must not read as parked.
                    signal.cancelled().await;
                    return false;
                }
                if !outcome.consumed {
                    break;
                }
            }
            delay = if follow.delivered_event() {
                IDLE_SESSION_RECONNECT_BASE_DELAY
            } else {
                (delay * 2).min(IDLE_SESSION_RECONNECT_MAX_DELAY)
            };
            let sleep = self.ambient.sleeper.sleep(delay);
            let cancelled = signal.clone();
            tokio::select! {
                () = sleep => {}
                () = cancelled.cancelled() => return false,
            }
            // A zero-delay sleeper must not starve the prompt this races.
            tokio::task::yield_now().await;
        }
        signal.cancelled().await;
        false
    }

    // ---- turns ---------------------------------------------------------------------------------

    /// eve's `#streamTurn`: refreshes runtime artifacts before a new message, flushes delayed
    /// dev build errors, and opens the turn.
    async fn stream_turn(&self, request: TurnRequest) -> AgentTUIStreamResult {
        let has_message = matches!(request, TurnRequest::Prompt(_));
        let has_responses =
            matches!(&request, TurnRequest::Responses(responses) if !responses.is_empty());
        if let Some(artifacts) = &self.runtime_artifacts
            && artifacts
                .refresh(has_message, has_responses)
                .await
                .is_some()
        {
            self.handle_runtime_artifacts_changed();
        }
        if has_message && !has_responses {
            self.renderer.flush_delayed_dev_build_errors();
        }
        open_turn(&self.turns, request)
    }

    /// eve's `#run()`.
    async fn run_loop(&self) -> TuiResult<()> {
        let title = self.title.clone();
        self.renderer
            .set_startup_phase(Some(StartupPhase::Starting));
        self.load_initial_agent_info().await;
        // Fire-and-forget: the link identity is network-bound to resolve, and the first prompt
        // must not wait on it. The segment appears when it lands.
        if let Some(tracker) = &self.vercel_status {
            use crate::vercel_status::VercelStatusTracker;
            tracker.refresh_identity();
        }

        let disconnected_gateway = self.agent_info().is_some_and(|info| {
            info.agent.model.endpoint.as_ref().is_some_and(|endpoint| {
                endpoint.get("kind").and_then(serde_json::Value::as_str) == Some("gateway")
                    && endpoint
                        .get("connected")
                        .and_then(serde_json::Value::as_bool)
                        != Some(true)
            })
        });
        let initial_agent_onboarding = (self.onboard || disconnected_gateway)
            && self.app_root.is_some()
            && self.handler.is_some()
            && self.renderer.setup_flow().is_some();
        let mut startup_outcome: Option<PromptCommandOutcome> = None;
        if let (Some(connection), Some(setup_flow)) =
            (&self.remote_connection, self.renderer.setup_flow_handle())
        {
            let access = crate::remote_startup::prepare_remote_tui_access(
                crate::remote_startup::PrepareRemoteTuiAccessInput {
                    connection: connection.clone(),
                    renderer: setup_flow,
                    signal: self
                        .lifecycle
                        .as_ref()
                        .map(|lifecycle| lifecycle.signal.clone()),
                    run_auth_flow: self.remote_auth_flow.clone(),
                    deps: self.remote_auth_deps.clone().unwrap_or_else(|| {
                        Arc::new(crate::remote_auth::UnavailableRemoteAuthDeps)
                            as Arc<dyn crate::remote_auth::RemoteAuthDeps>
                    }),
                },
            )
            .await;
            startup_outcome = remote_startup_outcome(access, connection.as_ref(), self);
        }
        if initial_agent_onboarding {
            self.renderer
                .set_startup_phase(Some(StartupPhase::Connecting));
            startup_outcome = self.run_initial_agent_onboarding().await;
        }

        let mut initial_draft = self.finish_startup();
        let startup_prompt = self.state.lock().startup_prompt.clone();
        let startup_failed = startup_outcome.as_ref().is_some_and(|outcome| {
            outcome.cancelled || outcome.tone == Some(PromptCommandTone::Error)
        });
        let mut prompt: Option<String> = None;
        if startup_failed {
            let joined = [startup_prompt, initial_draft]
                .into_iter()
                .flatten()
                .filter(|text| !text.is_empty())
                .collect::<Vec<_>>()
                .join("\n\n");
            initial_draft = (!joined.is_empty()).then_some(joined);
        } else {
            prompt = startup_prompt;
        }
        self.state.lock().startup_active = false;
        self.replace_agent_info(self.agent_info());
        self.paint_setup_attention();
        self.renderer.set_startup_phase(None);
        if (!initial_agent_onboarding || startup_failed)
            && let Some(outcome) = &startup_outcome
        {
            self.render_command_outcome(outcome.message.as_deref(), outcome.tone);
        }

        let mut pending_responses: Option<Vec<AgentTUIInputResponse>> = None;
        let mut follow_current_session = false;
        let mut stream_without_prompt = false;
        // eve's `#idleInputResult`: an idle wake turn parked on approvals or questions, handed
        // from the prompt follower into the normal human-input loop.
        let mut idle_parked = false;
        loop {
            if self.lifecycle_aborted() || self.renderer.exit_requested() {
                return Ok(());
            }
            // eve opens a queued registry setup before anything else, but never between a
            // parked request and its answers.
            if pending_responses.is_none()
                && !idle_parked
                && let Some(address) = self.hooks.take_registry_setup()
            {
                self.open_registry_setup(address).await;
                self.hooks.finish_registry_setup();
                follow_current_session = false;
                stream_without_prompt = false;
                prompt = None;
                continue;
            }
            if !stream_without_prompt {
                if prompt.is_none() {
                    let options = AgentTUISessionOptions {
                        title: Some(title.clone()),
                        initial_draft: initial_draft.take(),
                        ..self.display.clone()
                    };
                    match self.read_prompt_following_session(options).await {
                        PromptRead::Submitted(text) => prompt = Some(text),
                        PromptRead::Parked => {
                            idle_parked = true;
                            stream_without_prompt = true;
                            prompt = Some(String::new());
                        }
                        PromptRead::Closed => {
                            if !self.hooks.has_pending_registry_setups() {
                                return Ok(());
                            }
                        }
                    }
                    if self.hooks.has_pending_registry_setups() && !idle_parked {
                        prompt = None;
                        continue;
                    }
                    if prompt.is_none() {
                        return Ok(());
                    }
                }

                let command = if idle_parked {
                    None
                } else {
                    prompt.as_deref().and_then(parse_prompt_command)
                };
                if let Some(command) = command {
                    match self.run_command(command, &title).await {
                        CommandFlow::Exit => {
                            if let Some(lifecycle) = &self.lifecycle {
                                (lifecycle.request_stop)();
                            }
                            return Ok(());
                        }
                        CommandFlow::Next { follow } => {
                            pending_responses = None;
                            follow_current_session = follow;
                            stream_without_prompt = false;
                            prompt = None;
                            // eve's `initialDraft = selected` after `/help`'s drawer resolves.
                            if let Some(draft) = self.state.lock().pending_initial_draft.take() {
                                initial_draft = Some(draft);
                            }
                            if !follow {
                                continue;
                            }
                        }
                    }
                }
            }

            let mut result = if idle_parked {
                idle_parked = false;
                None
            } else if follow_current_session {
                Some(open_turn(&self.turns, TurnRequest::Follow))
            } else {
                self.recover_failed_session(false);
                let request = match pending_responses.take() {
                    Some(responses) => TurnRequest::Responses(responses),
                    None if stream_without_prompt => TurnRequest::Follow,
                    None => TurnRequest::Prompt(prompt.clone().unwrap_or_default()),
                };
                Some(self.stream_turn(request).await)
            };
            let mut submitted_prompt = if stream_without_prompt || follow_current_session {
                None
            } else {
                prompt.clone()
            };
            let mut responded_to_input_request = false;
            let mut interrupted = false;
            loop {
                if let Some(stream) = result.take() {
                    let options = AgentTUISessionOptions {
                        title: Some(title.clone()),
                        submitted_prompt: submitted_prompt.take(),
                        continue_session: true,
                        ..self.display.clone()
                    };
                    let outcome = self.renderer.render_stream_result(stream, options).await;
                    // The session id becomes known once the send is accepted; keep the
                    // renderer's copy fresh so the parting line can name the session.
                    if let Some(session_id) = self.turns.session_id() {
                        self.renderer.set_session_id(&session_id);
                    }
                    interrupted = outcome == AgentTUIStreamOutcome::Interrupted;
                    self.report_first_response();
                }

                let pending = if self.turns.session_stranded() {
                    crate::runner::PendingTurnInput::default()
                } else {
                    self.turns.pending_input()
                };
                if !pending.is_empty() {
                    let session = AgentTUISessionOptions {
                        title: Some(title.clone()),
                        ..AgentTUISessionOptions::default()
                    };
                    let mut responses: Vec<AgentTUIInputResponse> = Vec::new();
                    for approval in pending.approvals {
                        let request_id = approval.approval_id.clone();
                        let response = self
                            .renderer
                            .read_tool_approval(approval, session.clone())
                            .await;
                        if self.renderer.exit_requested() {
                            return Ok(());
                        }
                        responses.push(AgentTUIInputResponse {
                            request_id,
                            option_id: Some(
                                if response.approved {
                                    "approve"
                                } else {
                                    "cancel"
                                }
                                .to_string(),
                            ),
                            text: None,
                        });
                    }
                    for question in pending.questions {
                        let request_id = question.request_id.clone();
                        let response = self
                            .renderer
                            .read_input_question(question, session.clone())
                            .await;
                        if self.renderer.exit_requested() {
                            return Ok(());
                        }
                        // A dismissed question sends nothing; the server records it as ignored
                        // when the user's next message resumes the turn.
                        let Some(response) = response else { continue };
                        responses.push(AgentTUIInputResponse {
                            request_id,
                            option_id: response.option_id,
                            text: response.text,
                        });
                    }
                    if responses.is_empty() {
                        // Every pending question was dismissed: the turn stays parked, and the
                        // user's next message resumes it.
                        break;
                    }
                    stream_without_prompt = true;
                    pending_responses = Some(responses);
                    prompt = None;
                    responded_to_input_request = true;
                    break;
                }

                if !self.turns.session_stranded()
                    && self
                        .hooks
                        .enter_pending_connection_authorization(self.turns.turn_boundary())
                {
                    result = Some(open_turn(&self.turns, TurnRequest::Follow));
                    submitted_prompt = None;
                    continue;
                }

                if let Some(end) = self.turns.turn_end()
                    && end.boundary.is_none()
                    && !end.aborted
                    && !self.turns.session_stranded()
                {
                    let notice = match self.turns.session_id() {
                        Some(session_id) => format!(
                            "Lost the event stream — the turn may still be running on the server (session {session_id}). Your next message resumes this session; use /cancel to stop the turn."
                        ),
                        None => "Lost the connection to the running turn.".to_string(),
                    };
                    self.renderer.render_notice(&notice);
                }
                break;
            }

            let end = self.turns.turn_end();
            if !self.turns.session_stranded()
                && let (Some(connection), Some(failure)) = (
                    &self.remote_connection,
                    end.as_ref().and_then(|end| end.dispatch_failure.clone()),
                )
            {
                connection.report_failure(failure);
            }

            if responded_to_input_request {
                continue;
            }

            follow_current_session = false;
            stream_without_prompt = false;
            pending_responses = None;
            prompt = None;

            // A staged key-driven steer message, or messages queued during the turn, submit
            // immediately as the next turn — but only across a clean turn boundary. A failed
            // session or a lost stream keeps them; the renderer restores them into the next
            // prompt's editable buffer instead.
            let clean_boundary = end.as_ref().is_some_and(|end| {
                !end.session_failed
                    && matches!(
                        end.boundary,
                        Some(
                            TurnBoundaryEvent::SessionWaiting | TurnBoundaryEvent::SessionCompleted
                        )
                    )
            });
            if clean_boundary && !interrupted {
                prompt = self.renderer.take_queued_prompt();
            }

            // The session ended terminally this turn (session.failed, a dispatch failure, or a
            // user interrupt). Replace it so the next prompt isn't sent into a dead session, but
            // keep the transcript on screen.
            let aborted = end.as_ref().is_some_and(|end| end.aborted) || interrupted;
            self.recover_failed_session(aborted);
        }
    }

    /// eve's `onAssistantResponse` onboarding telemetry: the first rendered turn after an
    /// onboarding launch.
    fn report_first_response(&self) {
        if !self.onboard {
            return;
        }
        let first = {
            let mut state = self.state.lock();
            !std::mem::replace(&mut state.reported_first_response, true)
        };
        if first && let Some(reporter) = &self.on_onboarding {
            (reporter.step)("first_response");
        }
    }

    /// Performs one parsed slash command from the prompt (the command branch of eve's
    /// `#run()`).
    async fn run_command(&self, command: PromptCommand, title: &str) -> CommandFlow {
        match command {
            PromptCommand::Exit => CommandFlow::Exit,
            PromptCommand::Cancel => {
                if self.turns.session_id().is_none() {
                    self.render_command_outcome(Some("No active turn to cancel."), None);
                    return CommandFlow::Next { follow: false };
                }
                match self.turns.cancel_session().await {
                    Ok(SessionCommandStatus::Accepted) => {
                        self.render_command_outcome(Some("Turn cancellation requested."), None);
                        CommandFlow::Next { follow: true }
                    }
                    Ok(SessionCommandStatus::NothingActive) => {
                        self.render_command_outcome(Some("No active turn to cancel."), None);
                        CommandFlow::Next { follow: false }
                    }
                    Err(error) => {
                        self.render_command_outcome(
                            Some(&format!("Couldn't cancel the turn: {error}")),
                            None,
                        );
                        CommandFlow::Next { follow: false }
                    }
                }
            }
            PromptCommand::Reset => {
                self.reset_current_session().await;
                CommandFlow::Next { follow: false }
            }
            PromptCommand::Compact => {
                if self.turns.session_id().is_none() {
                    self.render_command_outcome(Some("No active session to compact."), None);
                    return CommandFlow::Next { follow: false };
                }
                match self.turns.compact().await {
                    Ok(SessionCommandStatus::Accepted) => {
                        self.render_command_outcome(Some("Compaction requested."), None);
                        CommandFlow::Next { follow: true }
                    }
                    Ok(SessionCommandStatus::NothingActive) => {
                        self.render_command_outcome(Some("No active session to compact."), None);
                        CommandFlow::Next { follow: false }
                    }
                    Err(error) => {
                        self.render_command_outcome(
                            Some(&format!("Couldn't compact the session: {error}")),
                            None,
                        );
                        CommandFlow::Next { follow: false }
                    }
                }
            }
            PromptCommand::Clear => {
                if self.turns.session_id().is_none() {
                    self.render_command_outcome(Some("No active session to clear."), None);
                    return CommandFlow::Next { follow: false };
                }
                match self.turns.clear().await {
                    Ok(SessionCommandStatus::Accepted) => {
                        self.render_command_outcome(Some("Context clear requested."), None);
                        CommandFlow::Next { follow: true }
                    }
                    Ok(SessionCommandStatus::NothingActive) => {
                        self.render_command_outcome(Some("No active session to clear."), None);
                        CommandFlow::Next { follow: false }
                    }
                    Err(error) => {
                        self.render_command_outcome(
                            Some(&format!("Couldn't clear the session: {error}")),
                            None,
                        );
                        CommandFlow::Next { follow: false }
                    }
                }
            }
            // Help renders locally; unlike extension commands it must work even without a
            // prompt-command handler (e.g. remote --url sessions). A renderer with a working
            // transient drawer (eve's `renderer.choosePromptCommand !== undefined`) lets the user
            // pick a command right there instead of just printing the table.
            PromptCommand::Help => {
                if self.renderer.supports_transient_panels() {
                    if let Some(selected) = self
                        .renderer
                        .choose_prompt_command(self.available_prompt_commands.clone())
                        .await
                    {
                        self.state.lock().pending_initial_draft = Some(selected);
                    }
                } else {
                    self.render_command_outcome(
                        Some(&crate::prompt_commands::format_prompt_command_help(
                            &self.available_prompt_commands,
                        )),
                        None,
                    );
                }
                CommandFlow::Next { follow: false }
            }
            PromptCommand::Info => {
                self.show_application_info().await;
                CommandFlow::Next { follow: false }
            }
            // Like /help, /loglevel renders locally: it adjusts the renderer's own log filter.
            PromptCommand::LogLevel { argument } => {
                let outcome = apply_log_level_command(self.renderer.as_ref(), &argument);
                self.render_command_outcome(Some(&outcome), None);
                CommandFlow::Next { follow: false }
            }
            // /traces is renderer-local too: the viewer reads the local spool and owns the
            // screen until the user closes it.
            PromptCommand::Traces { argument } => {
                self.open_trace_viewer(&argument).await;
                CommandFlow::Next { follow: false }
            }
            PromptCommand::Extension { name, argument } => {
                self.execute_extension_command(
                    ExtensionCommand { name, argument },
                    title,
                    Trigger::Command,
                    false,
                )
                .await;
                CommandFlow::Next { follow: false }
            }
        }
    }
}

/// What the loop does after a slash command.
enum CommandFlow {
    /// `/exit`.
    Exit,
    /// Read the next prompt, or — `follow` — keep following the session for the command's
    /// effects (an accepted `/cancel`, `/compact` or `/clear`).
    Next {
        /// Stream the current session before the next prompt.
        follow: bool,
    },
}

/// Maps eve's `prepareRemoteTuiAccess` result onto the startup outcome.
fn remote_startup_outcome(
    access: Option<crate::remote_connection_types::RemoteAuthCompletion>,
    connection: &dyn RemoteConnectionController,
    runtime: &Runtime,
) -> Option<PromptCommandOutcome> {
    use crate::remote_connection_types::RemoteAuthCompletion;
    match access? {
        RemoteAuthCompletion::Authenticated => {
            if let RemoteConnectionState::Ready { info, .. } = connection.current().connection {
                runtime.replace_agent_info(info.map(|info| (*info).clone()));
            }
            None
        }
        RemoteAuthCompletion::Failed { message } => Some(PromptCommandOutcome {
            message: Some(message),
            tone: Some(PromptCommandTone::Error),
            effect: None,
            cancelled: false,
        }),
        RemoteAuthCompletion::Unavailable { failure } => Some(PromptCommandOutcome {
            message: Some(failure.message),
            tone: Some(PromptCommandTone::Error),
            effect: None,
            cancelled: false,
        }),
        RemoteAuthCompletion::Cancelled {
            completed_mutations,
        } => Some(PromptCommandOutcome {
            message: (!completed_mutations.is_empty()).then(|| {
                format!(
                    "Completed before cancellation: {}.",
                    crate::remote_auth_result::describe_remote_auth_completed_mutations(
                        &completed_mutations
                    )
                    .join(", ")
                )
            }),
            tone: None,
            effect: None,
            cancelled: true,
        }),
    }
}

/// eve's `authIssueForStatus`.
fn auth_issue_for_status(status: VercelAuthStatus) -> Option<SetupIssue> {
    match status {
        VercelAuthStatus::LoggedOut => Some(crate::setup_issues::login_setup_issue()),
        VercelAuthStatus::CliMissing => Some(crate::setup_issues::cli_missing_setup_issue()),
        VercelAuthStatus::Authenticated | VercelAuthStatus::Unknown => None,
    }
}

/// The status line's team-slug probe has no local implementation; the segment shows the
/// project alone.
struct NoModelTeamSlug;

impl crate::vercel_status::ModelTeamSlugResolver for NoModelTeamSlug {
    fn resolve(
        &self,
        _signal: adam_client::cancel::CancelSignal,
    ) -> crate::remote_connection_types::RemoteFuture<'_, Result<Option<String>, String>> {
        Box::pin(std::future::ready(Ok(None)))
    }
}

/// The slice of `/info`'s model the boot detections and normalization read.
fn agent_model_snapshot(info: &AgentInfoResult) -> AgentModelSnapshot {
    use adam_client::agent_info::ModelRouting as Wire;
    let model = &info.agent.model;
    AgentModelSnapshot {
        model_id: model.id.clone(),
        routing: match model.routing {
            Wire::Gateway { .. } => ModelRouting::Gateway,
            Wire::External { .. } => ModelRouting::External,
            Wire::Dynamic { .. } => ModelRouting::Dynamic,
        },
        endpoint: model.endpoint.as_ref().and_then(parse_model_endpoint),
    }
}

fn parse_model_endpoint(endpoint: &serde_json::Value) -> Option<ModelEndpoint> {
    match endpoint.get("kind").and_then(serde_json::Value::as_str)? {
        "gateway" => {
            let connected = endpoint
                .get("connected")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            let credential = match endpoint
                .get("credential")
                .and_then(serde_json::Value::as_str)
            {
                Some("oidc") => GatewayCredential::Oidc,
                Some("oauth") => GatewayCredential::OAuth,
                _ => GatewayCredential::ApiKey,
            };
            Some(ModelEndpoint::Gateway {
                connected,
                credential,
            })
        }
        "external" => Some(ModelEndpoint::External),
        _ => None,
    }
}

/// eve's `normalizeLocalModelEndpoint` over the full inspection payload.
fn normalize_agent_info(
    info: Option<AgentInfoResult>,
    env: &dyn crate::env::EnvReader,
) -> Option<AgentInfoResult> {
    let mut info = info?;
    let snapshot = agent_model_snapshot(&info);
    let normalized =
        crate::setup_issues::normalize_local_model_endpoint(Some(snapshot.clone()), env)?;
    if normalized.endpoint != snapshot.endpoint
        && let Some(ModelEndpoint::Gateway {
            connected: true,
            credential,
        }) = normalized.endpoint
    {
        info.agent.model.endpoint = Some(serde_json::json!({
            "connected": true,
            "credential": credential.as_str(),
            "kind": "gateway",
        }));
    }
    Some(info)
}

/// eve's `{ ...agentInfo.agent.model, ...effect.model }`.
fn merge_model_access(info: &mut AgentInfoResult, model: &crate::setup_commands::ModelAccessModel) {
    let target = &mut info.agent.model;
    if let Some(id) = &model.id {
        target.id = Some(id.clone());
    }
    if let Some(routing) = &model.routing
        && let Ok(routing) = serde_json::from_value(routing.clone())
    {
        target.routing = routing;
    }
    if let Some(endpoint) = &model.endpoint {
        target.endpoint = Some(endpoint.clone());
    }
}

/// eve compares inspection snapshots by identity; adam's are values, so this compares what the
/// header shows.
fn same_agent_model(left: &AgentInfoResult, right: &AgentInfoResult) -> bool {
    left.agent.name == right.agent.name
        && left.agent.model.id == right.agent.model.id
        && left.agent.model.endpoint == right.agent.model.endpoint
}

/// What a turn dispatch sends.
enum TurnRequest {
    /// The user's prompt.
    Prompt(String),
    /// Answers to parked requests.
    Responses(Vec<AgentTUIInputResponse>),
    /// Nothing: keep following the current session (eve's `#streamCurrentSession`), e.g. for
    /// the callback turn of a parked connection authorization.
    Follow,
}

/// Races a dispatched command against the renderer's setup-input pump.
///
/// A dispatched command may park on the renderer's setup flow (`/login`, `/add`, `/deploy`,
/// `/model`) waiting for a `TuiPrompter::answer_*` that only arrives from a key press — but
/// `read_prompt`'s own key loop already returned. Racing the dispatch against the pump lets a
/// real terminal's keys still reach the parked question; a renderer with nothing to pump (the
/// default) never resolves its side, so this is a no-op for every other command.
async fn race_setup_pump<T>(
    renderer: &dyn AgentTUIRenderer,
    work: impl std::future::Future<Output = T>,
) -> T {
    let pump_future = renderer.pump_setup_input();
    tokio::pin!(work);
    tokio::pin!(pump_future);
    tokio::select! {
        result = &mut work => result,
        () = &mut pump_future => unreachable!(
            "pump_setup_input resolves only if the renderer chooses to end it; the default and \
             TerminalRenderer's implementation never do"
        ),
    }
}

/// Opens one turn as a live stream.
///
/// A source that streams natively ([`TurnSource::stream_turn`]) is used as-is. Otherwise the
/// dispatch itself becomes the stream — the renderer owns the keys from the moment the prompt
/// is sent, so Esc / Ctrl+C / typed text reach it while the source is still working — with the
/// source's [`TurnSource::cancel`] as the cooperative cancel. A failed dispatch surfaces as the
/// stream's error event (eve's `renderStream` catch → error block).
fn open_turn(turns: &Arc<dyn TurnSource>, request: TurnRequest) -> AgentTUIStreamResult {
    let streamed = match &request {
        TurnRequest::Prompt(prompt) => turns.stream_turn(prompt),
        TurnRequest::Responses(responses) => turns.stream_respond(responses.clone()),
        TurnRequest::Follow => turns.stream_current(),
    };
    if let Some(mut result) = streamed {
        if result.cancel.is_none() {
            let source = turns.clone();
            result.cancel = Some(Arc::new(move || source.cancel()));
        }
        return result;
    }
    let source = turns.clone();
    let dispatch = async move {
        let outcome = match &request {
            TurnRequest::Prompt(prompt) => source.send(prompt).await,
            TurnRequest::Responses(responses) => source.respond(responses.clone()).await,
            TurnRequest::Follow => Ok(Vec::new()),
        };
        match outcome {
            Ok(events) => futures::stream::iter(events),
            Err(error) => futures::stream::iter(vec![AgentTUIStreamEvent::Error {
                error_text: error.to_string(),
                hint: None,
                detail: None,
            }]),
        }
    };
    let events = futures::stream::once(dispatch).flatten();
    let mut result = AgentTUIStreamResult::from_stream(Box::pin(events));
    let source = turns.clone();
    result.cancel = Some(Arc::new(move || source.cancel()));
    result
}

/// eve's `#applyLogLevelCommand`: applies `/loglevel [all|stderr|sandbox|none]` against the
/// renderer's buffered log filter and returns the one-line outcome. A bare `/loglevel` reports
/// the current mode instead of changing it.
fn apply_log_level_command(renderer: &dyn AgentTUIRenderer, argument: &str) -> String {
    let Some(current) = renderer.log_display_mode() else {
        return "/loglevel is not available in this session.".to_string();
    };
    if argument.is_empty() {
        return format!(
            "Logs: {current}. Use /loglevel all|stderr|sandbox|none — logs stay buffered, so switching also hides or restores past lines."
        );
    }
    let Some(mode) = parse_log_display_mode(argument) else {
        return format!("Unknown log level \"{argument}\". Use all, stderr, sandbox, or none.");
    };
    if mode == current {
        return format!("Logs already set to {mode}.");
    }
    renderer.set_log_display_mode(mode);
    match mode {
        LogDisplayMode::None => {
            "Logs hidden. Output stays buffered — /loglevel all restores it.".to_string()
        }
        LogDisplayMode::Stderr => "Showing stderr logs only.".to_string(),
        LogDisplayMode::Sandbox => "Showing sandbox logs only.".to_string(),
        LogDisplayMode::All => "Showing all logs.".to_string(),
    }
}

#[cfg(test)]
#[path = "run_loop_session_tests.rs"]
mod session_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::MockScreen;
    use crate::runner::{AgentTUIStreamEvent, AgentTUIStreamUsage, RendererFuture};
    use crate::target::{DevelopmentTargetBase, DevelopmentTuiTarget};
    use parking_lot::Mutex;

    /// A renderer that records what the loop asked it to do, and answers prompts from a script.
    #[derive(Default)]
    struct RecordingRenderer {
        prompts: Mutex<Vec<String>>,
        calls: Mutex<Vec<String>>,
        exit: std::sync::atomic::AtomicBool,
    }

    impl RecordingRenderer {
        fn with_prompts(prompts: Vec<&str>) -> Arc<Self> {
            Arc::new(Self {
                prompts: Mutex::new(prompts.into_iter().rev().map(String::from).collect()),
                ..Self::default()
            })
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().clone()
        }
    }

    impl AgentTUIRenderer for RecordingRenderer {
        fn read_prompt<'a>(
            &'a self,
            _options: AgentTUISessionOptions,
        ) -> RendererFuture<'a, Option<String>> {
            let next = self.prompts.lock().pop();
            Box::pin(std::future::ready(next))
        }

        fn read_tool_approval<'a>(
            &'a self,
            _request: crate::runner::AgentTUIToolApprovalRequest,
            _options: AgentTUISessionOptions,
        ) -> RendererFuture<'a, crate::runner::AgentTUIToolApprovalResponse> {
            Box::pin(std::future::ready(
                crate::runner::AgentTUIToolApprovalResponse {
                    approved: true,
                    reason: None,
                },
            ))
        }

        fn read_input_question<'a>(
            &'a self,
            _question: crate::runner::AgentTUIInputQuestion,
            _options: AgentTUISessionOptions,
        ) -> RendererFuture<'a, Option<crate::runner::AgentTUIInputQuestionResponse>> {
            Box::pin(std::future::ready(None))
        }

        fn render_stream<'a>(
            &'a self,
            events: Vec<AgentTUIStreamEvent>,
            options: AgentTUISessionOptions,
        ) -> RendererFuture<'a, ()> {
            self.calls.lock().push(format!(
                "stream({}, {} events)",
                options.submitted_prompt.unwrap_or_default(),
                events.len()
            ));
            Box::pin(std::future::ready(()))
        }

        fn render_command_invocation(&self, text: &str, _failed: bool) {
            self.calls.lock().push(format!("invoke({text})"));
        }

        fn render_command_result(&self, text: &str, _tone: crate::runner::ResultTone) {
            self.calls.lock().push(format!("result({text})"));
        }

        fn render_session_boundary(&self) {
            self.calls.lock().push("boundary".to_string());
        }

        fn reset(&self) {
            self.calls.lock().push("reset".to_string());
        }

        fn log_display_mode(&self) -> Option<crate::log_display_mode::LogDisplayMode> {
            Some(crate::log_display_mode::LogDisplayMode::All)
        }
        fn set_log_display_mode(&self, mode: crate::log_display_mode::LogDisplayMode) {
            self.calls.lock().push(format!("logs({mode})"));
        }

        fn shutdown(&self) {
            self.calls.lock().push("shutdown".to_string());
        }

        fn exit_requested(&self) -> bool {
            self.exit.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    fn options(renderer: Arc<RecordingRenderer>, turns: Arc<dyn TurnSource>) -> RunnerOptions {
        let mut options = RunnerOptions::new(DevelopmentTuiTarget::Local(DevelopmentTargetBase {
            server_url: "http://127.0.0.1:3000".into(),
            workspace_root: "/tmp/agent".into(),
            agent_root: None,
        }));
        options.renderer = Some(renderer);
        options.turns = Some(turns);
        options.screen = Some(Box::new(MockScreen::default_size()));
        options.ambient = crate::env::Ambient::fake(0, Default::default());
        options
    }

    #[tokio::test]
    async fn a_plain_prompt_becomes_one_turn() {
        let renderer = RecordingRenderer::with_prompts(vec!["hello"]);
        let turns = Arc::new(ScriptedTurnSource::new(vec![vec![
            AgentTUIStreamEvent::TurnStart {
                turn_id: "turn_0".into(),
            },
            AgentTUIStreamEvent::Finish {
                usage: Some(AgentTUIStreamUsage::default()),
            },
        ]]));
        run(options(renderer.clone(), turns.clone()))
            .await
            .expect("run");
        assert_eq!(
            renderer.calls(),
            vec![
                "stream(hello, 2 events)".to_string(),
                "shutdown".to_string()
            ]
        );
        assert_eq!(turns.prompts(), vec!["hello"]);
    }

    #[tokio::test]
    async fn slash_commands_never_reach_the_agent() {
        let renderer = RecordingRenderer::with_prompts(vec!["/clear", "/cancel", "hi"]);
        let turns = Arc::new(ScriptedTurnSource::new(vec![vec![
            AgentTUIStreamEvent::Finish { usage: None },
        ]]));
        run(options(renderer.clone(), turns.clone()))
            .await
            .expect("run");
        assert_eq!(turns.prompts(), vec!["hi"]);
        // Before any session exists, eve's `/clear` and `/cancel` report that there is nothing
        // to act on instead of calling the session API.
        assert!(!turns.cancelled());
        // The renderer echoes a submitted command itself (eve's `command` block on Enter); the
        // loop only hangs the outcome under it.
        let calls = renderer.calls();
        assert!(!calls.iter().any(|call| call.starts_with("invoke(")));
        assert!(calls.contains(&"result(No active session to clear.)".to_string()));
        assert!(calls.contains(&"result(No active turn to cancel.)".to_string()));
    }

    #[tokio::test]
    async fn exit_stops_the_loop_before_dispatching() {
        let renderer = RecordingRenderer::with_prompts(vec!["/exit", "never"]);
        let turns = Arc::new(ScriptedTurnSource::new(Vec::new()));
        run(options(renderer.clone(), turns.clone()))
            .await
            .expect("run");
        assert!(turns.prompts().is_empty());
        assert_eq!(
            renderer.calls().last().map(String::as_str),
            Some("shutdown")
        );
    }

    #[tokio::test]
    async fn an_unknown_log_level_reports_eves_message() {
        let renderer = RecordingRenderer::with_prompts(vec!["/loglevel loud"]);
        let turns = Arc::new(ScriptedTurnSource::new(Vec::new()));
        run(options(renderer.clone(), turns)).await.expect("run");
        assert!(renderer.calls().iter().any(|call| {
            call == "result(Unknown log level \"loud\". Use all, stderr, sandbox, or none.)"
        }));
    }

    #[tokio::test]
    async fn a_known_log_level_switches_the_mode() {
        let renderer = RecordingRenderer::with_prompts(vec!["/loglevel stderr"]);
        let turns = Arc::new(ScriptedTurnSource::new(Vec::new()));
        run(options(renderer.clone(), turns)).await.expect("run");
        assert!(renderer.calls().contains(&"logs(stderr)".to_string()));
    }

    #[tokio::test]
    async fn queued_mid_turn_input_runs_as_its_own_turn() {
        struct QueueOnce {
            inner: Arc<RecordingRenderer>,
            queued: Mutex<Option<String>>,
        }
        impl AgentTUIRenderer for QueueOnce {
            fn read_prompt<'a>(
                &'a self,
                options: AgentTUISessionOptions,
            ) -> RendererFuture<'a, Option<String>> {
                self.inner.read_prompt(options)
            }
            fn read_tool_approval<'a>(
                &'a self,
                request: crate::runner::AgentTUIToolApprovalRequest,
                options: AgentTUISessionOptions,
            ) -> RendererFuture<'a, crate::runner::AgentTUIToolApprovalResponse> {
                self.inner.read_tool_approval(request, options)
            }
            fn read_input_question<'a>(
                &'a self,
                question: crate::runner::AgentTUIInputQuestion,
                options: AgentTUISessionOptions,
            ) -> RendererFuture<'a, Option<crate::runner::AgentTUIInputQuestionResponse>>
            {
                self.inner.read_input_question(question, options)
            }
            fn render_stream<'a>(
                &'a self,
                events: Vec<AgentTUIStreamEvent>,
                options: AgentTUISessionOptions,
            ) -> RendererFuture<'a, ()> {
                self.inner.render_stream(events, options)
            }
            fn take_queued_prompt(&self) -> Option<String> {
                self.queued.lock().take()
            }
            fn shutdown(&self) {
                self.inner.shutdown();
            }
        }

        let inner = RecordingRenderer::with_prompts(vec!["first"]);
        let renderer = Arc::new(QueueOnce {
            inner: inner.clone(),
            queued: Mutex::new(Some("steered".to_string())),
        });
        let turns = Arc::new(ScriptedTurnSource::new(vec![
            vec![AgentTUIStreamEvent::Finish { usage: None }],
            vec![AgentTUIStreamEvent::Finish { usage: None }],
        ]));
        let mut options = options(inner.clone(), turns.clone());
        options.renderer = Some(renderer);
        run(options).await.expect("run");
        assert_eq!(turns.prompts(), vec!["first", "steered"]);
    }

    // ---- devBootPhase ---------------------------------------------------------------------

    /// "reports one phase to its own observer"
    #[tokio::test]
    async fn boot_phase_reports_one_phase_to_its_own_observer() {
        let clock = crate::env::FixedClock::new(1_000);
        let events: Arc<Mutex<Vec<BootProgressEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let report: BootProgressFn = {
            let events = events.clone();
            Arc::new(move |event| events.lock().push(event))
        };

        let result =
            Runtime::boot_phase(&clock, "compiling agent", async { 42 }, Some(report)).await;

        assert_eq!(result, 42);
        assert_eq!(
            events.lock().clone(),
            vec![
                BootProgressEvent::PhaseStarted("compiling agent".to_string()),
                BootProgressEvent::PhaseFinished {
                    phase: "compiling agent".to_string(),
                    elapsed_ms: 0,
                },
            ]
        );
    }

    /// "keeps concurrent observers isolated"
    #[tokio::test]
    async fn boot_phase_keeps_concurrent_observers_isolated() {
        let clock = crate::env::FixedClock::new(1_000);
        let first: Arc<Mutex<Vec<BootProgressEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let second: Arc<Mutex<Vec<BootProgressEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let first_report: BootProgressFn = {
            let first = first.clone();
            Arc::new(move |event| first.lock().push(event))
        };
        let second_report: BootProgressFn = {
            let second = second.clone();
            Arc::new(move |event| second.lock().push(event))
        };

        let (_, _) = tokio::join!(
            Runtime::boot_phase(&clock, "first", async {}, Some(first_report)),
            Runtime::boot_phase(&clock, "second", async {}, Some(second_report)),
        );

        assert_eq!(
            first.lock().clone(),
            vec![
                BootProgressEvent::PhaseStarted("first".to_string()),
                BootProgressEvent::PhaseFinished {
                    phase: "first".to_string(),
                    elapsed_ms: 0,
                },
            ]
        );
        assert_eq!(
            second.lock().clone(),
            vec![
                BootProgressEvent::PhaseStarted("second".to_string()),
                BootProgressEvent::PhaseFinished {
                    phase: "second".to_string(),
                    elapsed_ms: 0,
                },
            ]
        );
    }

    /// "does not observe an uninstrumented phase"
    #[tokio::test]
    async fn boot_phase_does_not_observe_an_uninstrumented_phase() {
        let clock = crate::env::FixedClock::new(1_000);

        let result = Runtime::boot_phase(&clock, "orphan", async { "ok" }, None).await;

        assert_eq!(result, "ok");
    }
}
