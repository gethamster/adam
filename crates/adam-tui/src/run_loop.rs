//! The runner's event loop body — the part of eve's `cli/dev/tui/runner.ts` that actually runs.
//!
//! Kept apart from [`crate::runner`] so the renderer contract and the option/event vocabulary
//! stay readable on their own, and so the loop can be exercised against a
//! [`crate::runner::ScriptedTurnSource`] without a server.

use std::sync::Arc;

use crate::errors::{TuiError, TuiResult};
use crate::log_display_mode::parse_log_display_mode;
use crate::prompt_command_handler::{
    ExtensionCommand, PromptCommandHandler, PromptCommandHandlerContext,
    PromptCommandHandlerOptions, PromptCommandRenderer, PromptCommandTone,
    create_prompt_command_handler,
};
use crate::prompt_commands::{PromptCommand, parse_prompt_command};
use futures::StreamExt;

use crate::runner::{
    AgentTUIInputResponse, AgentTUIRenderer, AgentTUISessionOptions, AgentTUIStreamEvent,
    AgentTUIStreamOutcome, AgentTUIStreamResult, RunnerOptions, ScriptedTurnSource, TurnSource,
};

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
    _mode: Option<crate::screen::HostTerminalMode>,
}

impl Drop for InputAttachment {
    fn drop(&mut self) {
        if let Some(reader) = self.reader.take() {
            reader.abort();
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
        },
    ));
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
    let turns: Arc<dyn TurnSource> = options
        .turns
        .clone()
        .unwrap_or_else(|| Arc::new(ScriptedTurnSource::new(Vec::new())));
    let handler = create_prompt_command_handler(PromptCommandHandlerOptions {
        target: options.target.clone(),
        bridge: options.setup.clone(),
        apply_model: None,
        model_change_refusal: None,
        model_flow: None,
        model_catalog: options.model_catalog.clone(),
    });
    let title = crate::target::resolve_tui_title(options.display.name.as_deref(), &options.target)
        .unwrap_or_else(|| "adam".to_string());

    // eve's `#run()` runs its fresh-agent onboarding (`#runInitialAgentOnboarding`) before the
    // prompt loop starts, whenever the caller passed `--onboard`. adam's equivalent is a
    // dedicated `SetupBridge::run_wizard` rather than a synthetic `/login` dispatch; nothing
    // called it, so `adam dev --onboard` never showed the wizard. Race it against the setup-input
    // pump for the same reason every other bridge call is raced: the wizard parks on the
    // renderer's setup-flow questions, and only the pump reads the keys that answer them.
    if options.onboard
        && let Some(setup_flow) = renderer.setup_flow()
    {
        let wizard_future = options.setup.run_wizard(setup_flow);
        let pump_future = renderer.pump_setup_input();
        tokio::pin!(wizard_future);
        tokio::pin!(pump_future);
        let outcome = tokio::select! {
            outcome = &mut wizard_future => outcome,
            () = &mut pump_future => unreachable!(
                "pump_setup_input resolves only if the renderer chooses to end it"
            ),
        };
        let tone = match &outcome {
            crate::setup_bridge::SetupOutcome::Completed { .. } => {
                crate::runner::ResultTone::Success
            }
            crate::setup_bridge::SetupOutcome::Failed { .. } => crate::runner::ResultTone::Error,
            crate::setup_bridge::SetupOutcome::NoChange { .. }
            | crate::setup_bridge::SetupOutcome::Cancelled => crate::runner::ResultTone::Neutral,
        };
        if let Some(summary) = outcome.summary() {
            renderer.render_command_result(summary, tone);
        }
    }

    let mut session = AgentTUISessionOptions {
        title: crate::target::resolve_tui_title(options.display.name.as_deref(), &options.target),
        initial_draft: options.initial_input.clone(),
        tools: Some(options.display.tools),
        reasoning: Some(options.display.reasoning),
        subagents: Some(options.display.subagents),
        connection_auth: Some(options.display.connection_auth),
        assistant_response_stats: Some(options.display.assistant_response_stats),
        context_size: options.display.context_size,
        ..AgentTUISessionOptions::default()
    };

    // A prompt produced by mid-turn input (eve's `prompt = takeQueuedPrompt()`), submitted
    // directly as the next turn without reading the prompt again.
    let mut queued_prompt: Option<String> = None;
    loop {
        if renderer.exit_requested() {
            break;
        }
        let prompt = match queued_prompt.take() {
            Some(prompt) => prompt,
            None => {
                let Some(prompt) = renderer.read_prompt(session.clone()).await else {
                    break;
                };
                prompt
            }
        };
        session.initial_draft = None;

        if let Some(command) = parse_prompt_command(&prompt) {
            renderer.render_command_invocation(&prompt, false);
            if matches!(command, PromptCommand::Exit) {
                break;
            }
            // A dispatched command may park on the renderer's setup flow (`/login`, `/add`,
            // `/deploy`, `/model`) waiting for a `TuiPrompter::answer_*` that only arrives from a
            // key press — but `read_prompt`'s own key loop already returned above. Race the
            // dispatch against the renderer's setup-input pump so a real terminal's keys still
            // reach the parked question; a renderer with nothing to pump (the default) never
            // resolves its side, so this is a no-op for every other command.
            let dispatch_future = dispatch(
                &command,
                handler.as_ref(),
                renderer.as_ref(),
                turns.as_ref(),
                &title,
                &options,
            );
            let pump_future = renderer.pump_setup_input();
            tokio::pin!(dispatch_future);
            tokio::pin!(pump_future);
            let dispatch_result = tokio::select! {
                result = &mut dispatch_future => result,
                () = &mut pump_future => unreachable!(
                    "pump_setup_input resolves only if the renderer chooses to end it; the \
                     default and TerminalRenderer's implementation never do"
                ),
            };
            match dispatch_result {
                Ok(()) => {}
                Err(error) => {
                    renderer.render_command_result(
                        &error.to_string(),
                        crate::runner::ResultTone::Error,
                    );
                }
            }
            continue;
        }

        renderer.flush_delayed_dev_build_errors();
        match run_turn(renderer.as_ref(), &turns, &session, prompt).await {
            TurnEnd::Exit => break,
            TurnEnd::Interrupted | TurnEnd::AwaitingPrompt => {}
            // eve drains mid-turn input only across a clean turn boundary and submits it as the
            // next turn; an interrupted turn leaves it for the next prompt to restore as a draft.
            TurnEnd::Clean => queued_prompt = renderer.take_queued_prompt(),
        }
    }

    renderer.shutdown();
    Ok(())
}

/// How one dispatched prompt — its turn plus any human-input rounds it parked on — ended.
enum TurnEnd {
    /// The stream(s) reached a clean boundary; queued mid-turn input may run next.
    Clean,
    /// The user interrupted a stream.
    Interrupted,
    /// Every parked question was dismissed; the turn stays parked until the next message.
    AwaitingPrompt,
    /// The user interrupted a human-input request: the TUI exits (eve's runner `return`s on
    /// an interrupted approval or question).
    Exit,
}

/// What a turn dispatch sends: the user's prompt, or answers to parked requests.
enum TurnRequest {
    Prompt(String),
    Responses(Vec<AgentTUIInputResponse>),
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

/// eve's per-prompt turn loop: stream the turn, then answer whatever it parked on — each tool
/// approval, then each question — and resume with the answers until the turn stops parking.
async fn run_turn(
    renderer: &dyn AgentTUIRenderer,
    turns: &Arc<dyn TurnSource>,
    session: &AgentTUISessionOptions,
    prompt: String,
) -> TurnEnd {
    let mut request = TurnRequest::Prompt(prompt);
    loop {
        let mut options = session.clone();
        if let TurnRequest::Prompt(prompt) = &request {
            options.submitted_prompt = Some(prompt.clone());
        }
        options.continue_session = true;
        let outcome = renderer
            .render_stream_result(open_turn(turns, request), options)
            .await;
        if let Some(session_id) = turns.session_id() {
            renderer.set_session_id(&session_id);
        }
        if outcome == AgentTUIStreamOutcome::Interrupted {
            return TurnEnd::Interrupted;
        }

        let pending = turns.pending_input();
        if pending.is_empty() {
            return TurnEnd::Clean;
        }
        let mut responses: Vec<AgentTUIInputResponse> = Vec::new();
        for approval in pending.approvals {
            let request_id = approval.approval_id.clone();
            let response = renderer.read_tool_approval(approval, session.clone()).await;
            if renderer.exit_requested() {
                return TurnEnd::Exit;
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
            let response = renderer
                .read_input_question(question, session.clone())
                .await;
            if renderer.exit_requested() {
                return TurnEnd::Exit;
            }
            // A dismissed question sends nothing; the server records it as ignored when the
            // user's next message resumes the turn.
            let Some(response) = response else {
                continue;
            };
            responses.push(AgentTUIInputResponse {
                request_id,
                option_id: response.option_id,
                text: response.text,
            });
        }
        if responses.is_empty() {
            return TurnEnd::AwaitingPrompt;
        }
        request = TurnRequest::Responses(responses);
    }
}

/// Performs one parsed slash command.
async fn dispatch(
    command: &PromptCommand,
    handler: &dyn PromptCommandHandler,
    renderer: &dyn AgentTUIRenderer,
    turns: &dyn TurnSource,
    title: &str,
    options: &RunnerOptions,
) -> TuiResult<()> {
    match command {
        PromptCommand::Exit => Ok(()),
        PromptCommand::Cancel => {
            turns.cancel();
            Ok(())
        }
        PromptCommand::Clear => {
            turns.clear().await?;
            renderer.render_session_boundary();
            Ok(())
        }
        PromptCommand::Compact => turns.compact().await,
        PromptCommand::Reset => {
            let session_id = turns.reset().await?;
            renderer.reset();
            if let Some(session_id) = session_id {
                renderer.set_session_id(&session_id);
            }
            renderer.render_session_boundary();
            Ok(())
        }
        PromptCommand::LogLevel { argument } => {
            if argument.is_empty() {
                let current = renderer.log_display_mode().unwrap_or_default();
                renderer.render_command_result(
                    &format!("Logs: {current}"),
                    crate::runner::ResultTone::Neutral,
                );
                return Ok(());
            }
            let Some(mode) = parse_log_display_mode(argument) else {
                return Err(TuiError::Command(format!(
                    "Unknown log level: {argument}. Expected all, stderr, sandbox or none."
                )));
            };
            renderer.set_log_display_mode(mode);
            Ok(())
        }
        PromptCommand::Help => {
            renderer.render_command_result(
                &crate::prompt_commands::format_prompt_command_help(
                    &options.available_prompt_commands,
                ),
                crate::runner::ResultTone::Neutral,
            );
            Ok(())
        }
        PromptCommand::Traces { argument } => {
            let entries = options.traces.list().await;
            if entries.is_empty() {
                renderer.render_command_result(
                    crate::trace_store::NO_TRACES_MESSAGE,
                    crate::runner::ResultTone::Neutral,
                );
                return Ok(());
            }
            let wanted = if argument.is_empty() {
                entries[0].trace_id.clone()
            } else {
                argument.clone()
            };
            match options.traces.read(&wanted).await {
                Some(trace) => {
                    renderer.render_command_result(
                        &format!("{} · {} spans", trace.trace_id, trace.spans.len()),
                        crate::runner::ResultTone::Neutral,
                    );
                    Ok(())
                }
                None => Err(TuiError::Command(format!("No trace found for {wanted}"))),
            }
        }
        PromptCommand::Info => {
            renderer.render_command_result(title, crate::runner::ResultTone::Neutral);
            Ok(())
        }
        PromptCommand::Extension { .. } => {
            let extension = ExtensionCommand::try_from(command.clone())
                .map_err(|_| TuiError::Command("not an extension command".to_string()))?;
            struct Bridge<'a>(&'a dyn AgentTUIRenderer);
            impl PromptCommandRenderer for Bridge<'_> {
                fn setup_flow(&self) -> Option<&dyn crate::setup_flow::SetupFlowRenderer> {
                    self.0.setup_flow()
                }
            }
            let bridge = Bridge(renderer);
            let context = PromptCommandHandlerContext {
                renderer: &bridge,
                title: title.to_string(),
                initial_model_step: false,
                on_onboarding_screen: None,
                chatgpt_account_label: None,
                settle_outcome: None,
                with_exclusive_terminal: None,
            };
            let outcome = handler.handle(extension, context).await;
            if let Some(message) = outcome.message.as_deref() {
                let tone = match outcome.tone {
                    Some(PromptCommandTone::Success) => crate::runner::ResultTone::Success,
                    Some(PromptCommandTone::Error) => crate::runner::ResultTone::Error,
                    None => crate::runner::ResultTone::Neutral,
                };
                renderer.render_command_result(message, tone);
            }
            Ok(())
        }
    }
}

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
        assert!(turns.cancelled());
        let calls = renderer.calls();
        assert!(calls.contains(&"invoke(/clear)".to_string()));
        assert!(calls.contains(&"boundary".to_string()));
        assert!(calls.contains(&"invoke(/cancel)".to_string()));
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
            call == "result(Unknown log level: loud. Expected all, stderr, sandbox or none.)"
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
}
