//! The renderer's key readers for everything that is not the idle prompt: a streaming turn
//! (eve's `#handleStreamingKey`), a tool approval (eve's `readToolApproval`) and an agent-asked
//! question (eve's `readInputQuestion`).
//!
//! eve swaps its single `#consumeKey` between these consumers; adam's renderer takes keys from
//! the same queue [`TerminalRenderer::attach_input`] fills, so whichever of these readers is
//! running when a key arrives is the one that sees it — exactly one consumer at a time, as in
//! eve. The state transitions live on [`RendererState`] (synchronous, under the lock); the
//! async readers here only wait for keys and fire the turn controls outside the lock, so a
//! control that calls back into the renderer cannot deadlock.

use futures::StreamExt;
use futures::stream::FuturesUnordered;

use super::{RendererState, STATUS_PROCESSING, TerminalRenderer, TransientPanel};
use crate::blocks::{Block, BlockKind, PromptOrigin, ToolStatus};
use crate::line_editor::{
    LineEditorOptions, LineState, PromptLineDirection, apply_line_editor_key, move_prompt_line,
};
use crate::prompt_commands::{PromptCommand, parse_prompt_command};
use crate::runner::{
    AgentTUIInputOption, AgentTUIInputOptionStyle, AgentTUIInputQuestion,
    AgentTUIInputQuestionResponse, AgentTUISessionOptions, AgentTUIStreamOutcome,
    AgentTUIStreamResult, AgentTUIToolApprovalRequest, AgentTUIToolApprovalResponse,
};
use crate::stream_format::{TerminalKey, TextFraming};
use crate::terminal_text::strip_terminal_controls;

/// eve's `STATUS.interrupted`-style headline a hard mid-turn Ctrl+C leaves on the status line.
const STATUS_INTERRUPTED: &str = "Interrupted";

/// The result line a mid-turn `/cancel` commits under its echoed invocation.
pub const TURN_CANCELLATION_REQUESTED: &str = "Turn cancellation requested.";

/// The notice committed when a turn is cancelled by something other than this prompt's keys.
pub const CANCELLED_FROM_OUTSIDE: &str =
    "The turn was cancelled from outside this prompt — the message was restored to the input.";

/// The reason a key-denied tool approval carries.
pub const DENIED_BY_USER: &str = "Denied by user.";

/// Which of the turn's controls this stream offers (eve's `#requestTurnCancel` /
/// `#sendSteering` being defined).
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct StreamControls {
    pub(super) can_cancel: bool,
    pub(super) can_steer: bool,
}

/// What a streaming key asks the reader to do once the lock is released.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum StreamKeyAction {
    /// Fire the cooperative cancel.
    Cancel,
    /// Send this message to the running turn.
    Steer(String),
    /// Abandon the stream (eve's `#resolveStreamInterrupt`).
    Interrupt,
}

/// How an open question is being answered (eve's `mode`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum QuestionMode {
    /// The option overlay pinned above the status line.
    Overlay,
    /// A question without options: a live transcript section plus the prompt editor.
    Text,
}

/// An open tool approval's drawer state (the mutable closure state of eve's `readToolApproval`):
/// its title and which row (`0` = Yes, `1` = No) the cursor rests on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct OpenApproval {
    pub(super) title: String,
    pub(super) cursor: usize,
}

/// An open agent-asked question and its interaction state (the mutable closure state of eve's
/// `readInputQuestion`).
#[derive(Clone, Debug)]
pub(super) struct OpenQuestion {
    question: AgentTUIInputQuestion,
    mode: QuestionMode,
    cursor: usize,
    editor: LineState,
}

impl OpenQuestion {
    fn new(question: AgentTUIInputQuestion) -> Self {
        let mode = if question.options.is_empty() {
            QuestionMode::Text
        } else {
            QuestionMode::Overlay
        };
        Self {
            question,
            mode,
            cursor: 0,
            editor: LineState::default(),
        }
    }

    fn has_options(&self) -> bool {
        !self.question.options.is_empty()
    }

    /// eve's `allowFreeform`: typed answers are accepted when the question says so, or when
    /// there is nothing to pick.
    fn allow_freeform(&self) -> bool {
        self.question.allow_freeform || !self.has_options()
    }

    /// eve's `hasFreeformRow`: the overlay's trailing "type your own answer" row.
    fn has_freeform_row(&self) -> bool {
        self.allow_freeform() && self.has_options()
    }

    fn total_rows(&self) -> usize {
        self.question.options.len() + usize::from(self.has_freeform_row())
    }

    fn is_on_freeform_row(&self) -> bool {
        self.has_freeform_row() && self.cursor == self.question.options.len()
    }

    fn section_id(&self) -> String {
        question_section_id(&self.question.request_id)
    }

    fn move_cursor(&mut self, delta: isize) {
        let total = self.total_rows();
        if total == 0 {
            return;
        }
        let total = isize::try_from(total).unwrap_or(isize::MAX);
        let current = isize::try_from(self.cursor).unwrap_or(0);
        self.cursor = usize::try_from((current + delta).rem_euclid(total)).unwrap_or(0);
    }
}

/// How a question settled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum QuestionResolution {
    /// Answered: the chosen option or typed text, and the label echoed into the transcript.
    Answer {
        option_id: Option<String>,
        text: Option<String>,
        label: String,
    },
    /// Esc with nothing to clear: no answer travels.
    Dismiss,
    /// Ctrl+C with nothing to clear: the TUI is interrupted.
    Interrupt,
}

/// One thing a human-input reader can be woken by.
enum HumanEvent {
    Key(TerminalKey),
    /// An answer pushed in by [`TerminalRenderer::answer_question`].
    External(Option<AgentTUIInputQuestionResponse>),
    /// The renderer shut down or an exit was requested.
    Closed,
}

/// eve's `questionSectionId`.
fn question_section_id(request_id: &str) -> String {
    format!("question:{request_id}")
}

/// eve's `matchQuestionOption`: by id, then label (case-insensitively), then 1-based number.
fn match_question_option<'a>(
    normalized: &str,
    options: &'a [AgentTUIInputOption],
) -> Option<&'a AgentTUIInputOption> {
    if let Some(option) = options
        .iter()
        .find(|option| option.id.to_lowercase() == normalized)
    {
        return Some(option);
    }
    if let Some(option) = options
        .iter()
        .find(|option| option.label.to_lowercase() == normalized)
    {
        return Some(option);
    }
    let index: usize = normalized.parse().ok()?;
    if index > 0 && index <= options.len() {
        return options.get(index - 1);
    }
    None
}

/// eve's `resolveQuestionText`: typed text resolves to a matching option, else (when the
/// question accepts it) to freeform text; blank text resolves to nothing.
pub(super) fn resolve_question_text(
    raw: &str,
    question: &AgentTUIInputQuestion,
) -> Option<QuestionResolution> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let normalized = trimmed.to_lowercase();
    if !question.options.is_empty()
        && let Some(option) = match_question_option(&normalized, &question.options)
    {
        return Some(QuestionResolution::Answer {
            option_id: Some(option.id.clone()),
            text: None,
            label: option.label.clone(),
        });
    }
    if question.allow_freeform || question.options.is_empty() {
        return Some(QuestionResolution::Answer {
            option_id: None,
            text: Some(trimmed.to_string()),
            label: trimmed.to_string(),
        });
    }
    None
}

fn is_unframed_digit(key: &TerminalKey) -> Option<usize> {
    match key {
        TerminalKey::Text {
            value,
            framing: TextFraming::Unframed,
        } if value.len() == 1 => {
            let digit = value.chars().next()?.to_digit(10)?;
            (digit >= 1).then(|| usize::try_from(digit).unwrap_or(0))
        }
        _ => None,
    }
}

impl RendererState {
    /// eve's `#handleStreamingKey`: a key pressed while a turn streams.
    ///
    /// Typed keys edit the inert mid-turn draft. Enter steers the draft into the running turn
    /// when the stream can steer, and otherwise queues it (a full queue keeps the draft); a
    /// mid-turn `/cancel` requests cancellation instead. Esc or Ctrl+C pop a queued message to
    /// steer, or — on an empty queue — cancel the turn; Ctrl+C while a cancellation is already
    /// pending is the hard escape hatch that abandons the stream and arms the next prompt's
    /// first Ctrl+C to exit.
    pub(super) fn handle_streaming_key(
        &mut self,
        key: &TerminalKey,
        controls: StreamControls,
    ) -> Vec<StreamKeyAction> {
        match key {
            TerminalKey::CtrlL | TerminalKey::CtrlR => Vec::new(),
            TerminalKey::Enter => {
                let message = self.stream_draft.text().to_string();
                if message.trim().is_empty() {
                    return Vec::new();
                }
                let command = parse_prompt_command(&message);
                if matches!(command, Some(PromptCommand::Cancel)) && controls.can_cancel {
                    self.stream_draft = LineState::default();
                    self.message_queue.request_cancellation();
                    self.cancel_requested_by_user = true;
                    self.push_block(Block {
                        kind: BlockKind::Command,
                        body: Some(strip_terminal_controls(message.trim())),
                        status: Some(ToolStatus::Done),
                        live: Some(false),
                        ..Block::default()
                    });
                    self.push_block(Block {
                        kind: BlockKind::Result,
                        body: Some(TURN_CANCELLATION_REQUESTED.to_string()),
                        live: Some(false),
                        ..Block::default()
                    });
                    return vec![StreamKeyAction::Cancel];
                }
                if controls.can_steer && command.is_none() {
                    self.stream_draft = LineState::default();
                    self.echo_steering(&message);
                    return vec![StreamKeyAction::Steer(message)];
                }
                if self.message_queue.enqueue(message) {
                    self.stream_draft = LineState::default();
                }
                Vec::new()
            }
            TerminalKey::CtrlC | TerminalKey::Escape => {
                if matches!(key, TerminalKey::CtrlC) && self.message_queue.view().cancelling {
                    self.interrupted = true;
                    self.arm_exit_on_next_prompt = true;
                    self.status = STATUS_INTERRUPTED.to_string();
                    return vec![StreamKeyAction::Interrupt];
                }
                // Without a cancel capability an empty queue leaves either key inert.
                if self.message_queue.idle() && !controls.can_cancel {
                    return Vec::new();
                }
                match self.message_queue.handle_escape() {
                    crate::message_queue::MessageQueueEscapeOutcome::Steer => {
                        if controls.can_steer
                            && let Some(message) = self.message_queue.take_steering()
                        {
                            self.echo_steering(&message);
                            return vec![StreamKeyAction::Steer(message)];
                        }
                        Vec::new()
                    }
                    crate::message_queue::MessageQueueEscapeOutcome::Cancel => {
                        self.cancel_requested_by_user = true;
                        vec![StreamKeyAction::Cancel]
                    }
                }
            }
            other => {
                if let Some(edited) = apply_line_editor_key(
                    &self.stream_draft,
                    other,
                    LineEditorOptions { multiline: true },
                ) {
                    self.stream_draft = edited;
                }
                Vec::new()
            }
        }
    }

    /// eve's `#submitSteering` echo: the steered message lands in the transcript at once, in the
    /// steering gutter.
    fn echo_steering(&mut self, message: &str) {
        self.push_block(Block {
            kind: BlockKind::User,
            body: Some(strip_terminal_controls(message)),
            prompt_origin: Some(PromptOrigin::Steer),
            live: Some(false),
            ..Block::default()
        });
    }

    /// A steering send settled; a rejected one is kept for a later retry (eve's
    /// `restoreSteering` + `Steering failed` error block).
    fn settle_steering(&mut self, message: String, outcome: Result<(), String>) {
        if let Err(error) = outcome {
            self.message_queue.restore_steering(message);
            self.push_block(Block {
                kind: BlockKind::Error,
                title: Some("Steering failed".to_string()),
                body: Some(strip_terminal_controls(&error)),
                live: Some(false),
                ..Block::default()
            });
        }
    }

    /// Opens `question` (eve's `enterOverlay` / `enterTextMode`).
    fn open_question(&mut self, question: AgentTUIInputQuestion) {
        let open = OpenQuestion::new(question);
        self.prompt_placeholder_active = false;
        self.typeahead = None;
        if open.mode == QuestionMode::Text {
            self.upsert_block(Block {
                kind: BlockKind::Question,
                id: Some(open.section_id()),
                title: Some(strip_terminal_controls(&open.question.prompt)),
                body: Some("  (type your answer)".to_string()),
                preformatted: Some(true),
                live: Some(true),
                ..Block::default()
            });
            self.editor = open.editor.clone();
            self.input_active = true;
        } else {
            self.input_active = false;
        }
        self.question = Some(open);
    }

    /// The overlay rows for an open option question (eve's `overlayPanel`), `None` otherwise.
    pub(super) fn question_overlay_rows(
        &self,
        width: usize,
    ) -> Option<Vec<ratatui::text::Line<'static>>> {
        let open = self.question.as_ref()?;
        if open.mode != QuestionMode::Overlay {
            return None;
        }
        let options = open
            .question
            .options
            .iter()
            .map(|option| crate::question_panel::QuestionPanelOption {
                id: option.id.clone(),
                label: option.label.clone(),
                description: option.description.clone(),
                style: match option.style {
                    AgentTUIInputOptionStyle::Primary => {
                        crate::question_panel::QuestionOptionStyle::Primary
                    }
                    AgentTUIInputOptionStyle::Danger => {
                        crate::question_panel::QuestionOptionStyle::Danger
                    }
                    AgentTUIInputOptionStyle::Default => {
                        crate::question_panel::QuestionOptionStyle::Default
                    }
                },
            })
            .collect();
        let panel = crate::question_panel::QuestionPanelState {
            prompt: strip_terminal_controls(&open.question.prompt),
            options,
            cursor: open.cursor,
            editor: open.editor.clone(),
            allow_freeform: open.has_freeform_row(),
            caret_visible: self.caret_visible,
        };
        Some(crate::question_panel::render_question_panel(
            &panel,
            &self.theme,
            width,
        ))
    }

    /// Mirrors a text-mode question's editor into the prompt rows it paints through.
    fn sync_question_input(&mut self) {
        if let Some(open) = &self.question
            && open.mode == QuestionMode::Text
        {
            self.editor = open.editor.clone();
        }
    }

    /// One key for the open question (eve's `readInputQuestion` `#consumeKey`); `Some` once the
    /// question settles.
    pub(super) fn handle_question_key(&mut self, key: &TerminalKey) -> Option<QuestionResolution> {
        let open = self.question.as_mut()?;
        if matches!(key, TerminalKey::CtrlC) {
            let editing = open.mode == QuestionMode::Text || open.is_on_freeform_row();
            if editing && !open.editor.is_empty() {
                open.editor = LineState::default();
                self.caret_visible = true;
                self.sync_question_input();
                return None;
            }
            return Some(QuestionResolution::Interrupt);
        }
        if matches!(key, TerminalKey::CtrlR) {
            return None;
        }

        if open.mode == QuestionMode::Overlay {
            let navigation = crate::setup_selection_input::setup_selection_intent(
                key,
                !open.is_on_freeform_row(),
            );
            if let Some(crate::setup_selection_input::SetupSelectionIntent::Move(direction)) =
                navigation
            {
                open.move_cursor(match direction {
                    crate::setup_selection_input::MoveDirection::Up => -1,
                    crate::setup_selection_input::MoveDirection::Down => 1,
                });
                return None;
            }
            match key {
                TerminalKey::Enter => {
                    if open.is_on_freeform_row() {
                        return resolve_question_text(open.editor.text(), &open.question);
                    }
                    let option = open.question.options.get(open.cursor)?;
                    return Some(QuestionResolution::Answer {
                        option_id: Some(option.id.clone()),
                        text: None,
                        label: option.label.clone(),
                    });
                }
                TerminalKey::Escape => {
                    if open.is_on_freeform_row() && !open.editor.is_empty() {
                        open.editor = LineState::default();
                        self.caret_visible = true;
                        return None;
                    }
                    return Some(QuestionResolution::Dismiss);
                }
                _ => {}
            }
            if open.is_on_freeform_row() {
                if let Some(edited) =
                    apply_line_editor_key(&open.editor, key, LineEditorOptions::default())
                {
                    open.editor = edited;
                    self.caret_visible = true;
                }
                return None;
            }
            // A number press selects its row directly; the freeform row's number moves focus
            // into its inline editor instead.
            if let Some(number) = is_unframed_digit(key) {
                let row = number - 1;
                if let Some(option) = open.question.options.get(row) {
                    return Some(QuestionResolution::Answer {
                        option_id: Some(option.id.clone()),
                        text: None,
                        label: option.label.clone(),
                    });
                }
                if row == open.question.options.len() && open.has_freeform_row() {
                    open.cursor = row;
                }
            }
            return None;
        }

        // Text mode: the prompt editor, multi-line.
        if let Some(edited) =
            apply_line_editor_key(&open.editor, key, LineEditorOptions { multiline: true })
        {
            open.editor = edited;
            self.caret_visible = true;
            self.sync_question_input();
            return None;
        }
        match key {
            TerminalKey::Up | TerminalKey::Down => {
                let direction = if matches!(key, TerminalKey::Up) {
                    PromptLineDirection::Up
                } else {
                    PromptLineDirection::Down
                };
                if let Some(moved) = move_prompt_line(&open.editor, direction) {
                    open.editor = moved;
                    self.caret_visible = true;
                    self.sync_question_input();
                }
                None
            }
            TerminalKey::Enter => resolve_question_text(open.editor.text(), &open.question),
            TerminalKey::Escape => {
                if !open.editor.is_empty() {
                    open.editor = LineState::default();
                    self.caret_visible = true;
                    self.sync_question_input();
                    return None;
                }
                Some(QuestionResolution::Dismiss)
            }
            _ => None,
        }
    }

    /// Closes the open question, recording `body` under its prompt in the transcript (eve's
    /// `finalize` / `dismiss`).
    fn close_question(&mut self, body: Option<String>) {
        let Some(open) = self.question.take() else {
            return;
        };
        if open.mode == QuestionMode::Text {
            self.editor = LineState::default();
        }
        self.input_active = false;
        if let Some(body) = body {
            self.upsert_block(Block {
                kind: BlockKind::Question,
                id: Some(open.section_id()),
                title: Some(strip_terminal_controls(&open.question.prompt)),
                body: Some(body),
                preformatted: Some(true),
                live: Some(false),
                ..Block::default()
            });
        }
    }

    /// eve's `finalize`: the chosen answer settles under the question.
    fn finalize_question(&mut self, label: &str) {
        let body = format!(
            "{}  {}",
            self.theme.glyph.elbow,
            strip_terminal_controls(label)
        );
        self.close_question(Some(body));
        self.status = STATUS_PROCESSING.to_string();
    }

    /// eve's `dismiss`: the question is recorded compactly, with no answer.
    fn dismiss_question(&mut self) {
        let body = format!("{}  Dismissed.", self.theme.glyph.elbow);
        self.close_question(Some(body));
    }

    /// eve's `#markToolDenied`: the denied call settles as `denied` at once — the server never
    /// runs it, so no result will arrive to settle it.
    fn mark_tool_denied(&mut self, tool_call_id: &str) {
        self.set_tool_status(tool_call_id, ToolStatus::Denied);
    }
}

impl TerminalRenderer {
    /// Answers whatever human-input request is open — a question's option or text, or a tool
    /// approval (`option_id: "approve"` approves; anything else, or `None`, denies/dismisses).
    ///
    /// Keys answer the same requests through the live key source; this is the programmatic
    /// path a driver without a key source uses.
    pub fn answer_question(&self, answer: Option<AgentTUIInputQuestionResponse>) {
        let mut state = self.state.lock();
        state.answer = Some(answer);
        if let Some(waker) = state.answer_waker.take() {
            waker.wake();
        }
    }

    /// Waits for the next key, a programmatic answer, or teardown — whichever comes first.
    ///
    /// Like eve's readers this never gives up on an idle timeout: it resolves only on a real
    /// event. When no live key source is attached and none is queued, only a programmatic
    /// answer (or teardown) can settle it.
    async fn next_human_event(&self) -> HumanEvent {
        let external = std::future::poll_fn(|cx| {
            let mut state = self.state.lock();
            if let Some(answer) = state.answer.take() {
                state.answer_waker = None;
                return std::task::Poll::Ready(HumanEvent::External(answer));
            }
            if state.shut_down || state.exit_requested {
                state.answer_waker = None;
                return std::task::Poll::Ready(HumanEvent::Closed);
            }
            state.answer_waker = Some(cx.waker().clone());
            std::task::Poll::Pending
        });
        let key = self.next_key();
        futures::pin_mut!(external);
        futures::pin_mut!(key);
        match futures::future::select(external, key).await {
            futures::future::Either::Left((event, _)) => event,
            futures::future::Either::Right((Some(key), _)) => HumanEvent::Key(key),
            futures::future::Either::Right((None, external)) => external.await,
        }
    }

    /// eve's `readToolApproval`: a selectable drawer (`Yes`/`No`, no ticking spinner); typed `y`
    /// approves and `n` denies directly (bracketed-paste text never does — terminal framing is
    /// not a signal of intent), the arrows move the cursor, Enter picks the cursor row, and
    /// Ctrl+C interrupts the TUI.
    pub(super) async fn read_approval_keys(
        &self,
        request: AgentTUIToolApprovalRequest,
    ) -> AgentTUIToolApprovalResponse {
        {
            let mut state = self.state.lock();
            state.answer = None;
            state.input_active = false;
            state.interrupted = false;
            let title = strip_terminal_controls(
                request
                    .title
                    .as_deref()
                    .unwrap_or(request.tool_name.as_str()),
            );
            state.open_approval = Some(OpenApproval { title, cursor: 0 });
            state.paint();
        }
        loop {
            let decision = match self.next_human_event().await {
                HumanEvent::Key(TerminalKey::Text {
                    value,
                    framing: TextFraming::Unframed,
                }) => match value.to_lowercase().as_str() {
                    "y" => Some(AgentTUIToolApprovalResponse {
                        approved: true,
                        reason: None,
                    }),
                    "n" => Some(AgentTUIToolApprovalResponse {
                        approved: false,
                        reason: Some(DENIED_BY_USER.to_string()),
                    }),
                    _ => None,
                },
                HumanEvent::Key(TerminalKey::Up | TerminalKey::CtrlP) => {
                    let mut state = self.state.lock();
                    if let Some(open) = state.open_approval.as_mut() {
                        open.cursor = 0;
                    }
                    state.paint();
                    None
                }
                HumanEvent::Key(TerminalKey::Down | TerminalKey::CtrlN) => {
                    let mut state = self.state.lock();
                    if let Some(open) = state.open_approval.as_mut() {
                        open.cursor = 1;
                    }
                    state.paint();
                    None
                }
                HumanEvent::Key(TerminalKey::Enter) => {
                    let cursor = self
                        .state
                        .lock()
                        .open_approval
                        .as_ref()
                        .map_or(0, |open| open.cursor);
                    Some(if cursor == 0 {
                        AgentTUIToolApprovalResponse {
                            approved: true,
                            reason: None,
                        }
                    } else {
                        AgentTUIToolApprovalResponse {
                            approved: false,
                            reason: Some(DENIED_BY_USER.to_string()),
                        }
                    })
                }
                HumanEvent::Key(TerminalKey::CtrlC) => {
                    let mut state = self.state.lock();
                    state.interrupted = true;
                    state.exit_requested = true;
                    state.open_approval = None;
                    state.paint();
                    return AgentTUIToolApprovalResponse {
                        approved: false,
                        reason: None,
                    };
                }
                HumanEvent::Key(TerminalKey::CtrlR) => {
                    self.state.lock().paint();
                    None
                }
                HumanEvent::Key(_) => None,
                // A dismissed approval is a denial: a tool must never run because a panel closed.
                HumanEvent::External(answer) => Some(AgentTUIToolApprovalResponse {
                    approved: answer
                        .as_ref()
                        .and_then(|answer| answer.option_id.as_deref())
                        == Some("approve"),
                    reason: answer.and_then(|answer| answer.text),
                }),
                HumanEvent::Closed => {
                    let mut state = self.state.lock();
                    state.open_approval = None;
                    state.paint();
                    return AgentTUIToolApprovalResponse {
                        approved: false,
                        reason: None,
                    };
                }
            };
            if let Some(response) = decision {
                let mut state = self.state.lock();
                state.open_approval = None;
                state.status = STATUS_PROCESSING.to_string();
                if !response.approved {
                    state.mark_tool_denied(&request.tool_call_id);
                }
                state.paint();
                return response;
            }
        }
    }

    /// eve's `readInputQuestion`: the option overlay (or, without options, a live question
    /// section over the prompt editor) answered from keys — arrows / `j` `k` / Ctrl+P Ctrl+N to
    /// move, a number to pick its row, Enter to choose, the freeform row's inline editor for a
    /// typed answer, Esc to clear and then dismiss, Ctrl+C to clear and then interrupt.
    pub(super) async fn read_question_keys(
        &self,
        question: AgentTUIInputQuestion,
    ) -> Option<AgentTUIInputQuestionResponse> {
        {
            let mut state = self.state.lock();
            state.answer = None;
            state.interrupted = false;
            state.open_question(question);
            state.paint();
        }
        loop {
            let resolution = match self.next_human_event().await {
                HumanEvent::Key(key) => {
                    let mut state = self.state.lock();
                    let resolution = state.handle_question_key(&key);
                    state.paint();
                    resolution
                }
                HumanEvent::External(Some(answer)) => {
                    let label = {
                        let state = self.state.lock();
                        let options = state
                            .question
                            .as_ref()
                            .map(|open| open.question.options.clone())
                            .unwrap_or_default();
                        answer
                            .option_id
                            .as_deref()
                            .and_then(|id| options.iter().find(|option| option.id == id))
                            .map(|option| option.label.clone())
                            .or_else(|| answer.text.clone())
                            .unwrap_or_default()
                    };
                    Some(QuestionResolution::Answer {
                        option_id: answer.option_id,
                        text: answer.text,
                        label,
                    })
                }
                HumanEvent::External(None) => Some(QuestionResolution::Dismiss),
                HumanEvent::Closed => {
                    let mut state = self.state.lock();
                    state.close_question(None);
                    state.paint();
                    return None;
                }
            };
            let Some(resolution) = resolution else {
                continue;
            };
            let mut state = self.state.lock();
            let response = match resolution {
                QuestionResolution::Answer {
                    option_id,
                    text,
                    label,
                } => {
                    state.finalize_question(&label);
                    Some(AgentTUIInputQuestionResponse { option_id, text })
                }
                QuestionResolution::Dismiss => {
                    state.dismiss_question();
                    None
                }
                QuestionResolution::Interrupt => {
                    state.close_question(None);
                    state.interrupted = true;
                    state.exit_requested = true;
                    None
                }
            };
            state.paint();
            return response;
        }
    }

    /// eve's `choosePromptCommand`: lets `/help` pick a command through a transient drawer over
    /// the full command list, resolving to the chosen command's composer text (a trailing space
    /// when it takes an argument, so `read_prompt`'s own argument drawer can open immediately),
    /// or `None` on Esc/Ctrl+C/shutdown.
    pub(super) async fn read_choose_prompt_command_keys(
        &self,
        commands: Vec<crate::prompt_commands::PromptCommandSpec>,
    ) -> Option<String> {
        {
            let mut state = self.state.lock();
            state.input_active = false;
            state.status = String::new();
            state.transient_panel = Some(TransientPanel::Choose(
                crate::command_typeahead::typeahead_for(&commands, "/", None),
            ));
            state.paint();
        }
        loop {
            let Some(key) = self.next_key().await else {
                let mut state = self.state.lock();
                state.close_transient_panel();
                state.paint();
                return None;
            };
            let mut state = self.state.lock();
            let Some(TransientPanel::Choose(typeahead)) = state.transient_panel.clone() else {
                return None;
            };
            match key {
                TerminalKey::Up | TerminalKey::CtrlP => {
                    state.transient_panel = Some(TransientPanel::Choose(
                        crate::command_typeahead::move_typeahead_selection(&typeahead, -1),
                    ));
                    state.paint();
                }
                TerminalKey::Down | TerminalKey::CtrlN => {
                    state.transient_panel = Some(TransientPanel::Choose(
                        crate::command_typeahead::move_typeahead_selection(&typeahead, 1),
                    ));
                    state.paint();
                }
                TerminalKey::Enter => {
                    let selection =
                        crate::command_typeahead::selected_typeahead_command(&typeahead)
                            .map(|spec| crate::command_typeahead::typeahead_completion(&spec));
                    state.close_transient_panel();
                    state.paint();
                    return selection;
                }
                TerminalKey::Escape | TerminalKey::CtrlC => {
                    state.close_transient_panel();
                    state.paint();
                    return None;
                }
                _ => {}
            }
        }
    }

    /// eve's `showInfoPanel`: shows local application metadata in a transient, scrollable drawer
    /// without retaining it in the transcript, resolving once dismissed.
    pub(super) async fn read_info_panel_keys(&self, text: String) {
        {
            let mut state = self.state.lock();
            state.input_active = false;
            state.status = String::new();
            state.transient_panel = Some(TransientPanel::Info { text, scroll: 0 });
            state.paint();
        }
        loop {
            let Some(key) = self.next_key().await else {
                let mut state = self.state.lock();
                state.close_transient_panel();
                state.paint();
                return;
            };
            let mut state = self.state.lock();
            match key {
                TerminalKey::Up | TerminalKey::CtrlP => {
                    if let Some(TransientPanel::Info { scroll, .. }) =
                        state.transient_panel.as_mut()
                    {
                        *scroll = scroll.saturating_sub(1);
                    }
                    state.paint();
                }
                TerminalKey::Down | TerminalKey::CtrlN => {
                    let width = state.width();
                    let visible = state.height().saturating_sub(7).max(1);
                    if let Some(TransientPanel::Info { text, scroll }) =
                        state.transient_panel.as_mut()
                    {
                        let rows = super::info_panel_rows(text, width).len();
                        *scroll = (*scroll + 1).min(rows.saturating_sub(visible));
                    }
                    state.paint();
                }
                TerminalKey::Escape | TerminalKey::CtrlC | TerminalKey::Enter => {
                    state.close_transient_panel();
                    state.paint();
                    return;
                }
                _ => {}
            }
        }
    }

    /// eve's `renderStream`: renders one live turn while owning the keys.
    ///
    /// Events and keys are read together, events first, so a stream that is already complete
    /// (a scripted turn) renders without consuming a single key meant for the next prompt, while
    /// a stream still waiting on its source leaves the keys to the mid-turn draft, the message
    /// queue and the cancel/steer controls. Steering sends run alongside; a rejected one is kept
    /// for a later retry. A hard interrupt abandons the stream (firing `abort`) and reports
    /// [`AgentTUIStreamOutcome::Interrupted`].
    pub(super) async fn render_live_stream(
        &self,
        result: AgentTUIStreamResult,
        options: AgentTUISessionOptions,
    ) -> AgentTUIStreamOutcome {
        self.state.lock().stream_modes = (options.tools, options.reasoning);
        self.begin_turn(options.submitted_prompt.clone());
        let AgentTUIStreamResult {
            mut events,
            cancel,
            abort,
            steer,
        } = result;
        let controls = StreamControls {
            can_cancel: cancel.is_some(),
            can_steer: steer.is_some(),
        };
        let mut steering = FuturesUnordered::new();
        let mut keys_open = true;
        let mut interrupted = false;
        loop {
            tokio::select! {
                biased;
                event = events.next() => match event {
                    Some(event) => self.apply_stream_event(&event),
                    None => break,
                },
                Some((message, outcome)) = steering.next(), if !steering.is_empty() => {
                    let mut state = self.state.lock();
                    state.settle_steering(message, outcome);
                    state.paint();
                }
                key = self.next_key(), if keys_open => {
                    let Some(key) = key else {
                        // eve's `requestInterrupt` resolves the stream interrupt: a lifecycle
                        // interruption abandons the stream (and fires `abort`) instead of
                        // waiting on events that may never come.
                        if self.state.lock().interrupted {
                            interrupted = true;
                            break;
                        }
                        keys_open = false;
                        continue;
                    };
                    let actions = {
                        let mut state = self.state.lock();
                        let actions = state.handle_streaming_key(&key, controls);
                        state.paint();
                        actions
                    };
                    for action in actions {
                        match action {
                            StreamKeyAction::Cancel => {
                                if let Some(cancel) = &cancel {
                                    cancel();
                                }
                            }
                            StreamKeyAction::Steer(message) => {
                                if let Some(steer) = &steer {
                                    let send = steer(message.clone());
                                    steering.push(async move { (message, send.await) });
                                }
                            }
                            StreamKeyAction::Interrupt => interrupted = true,
                        }
                    }
                    if interrupted {
                        break;
                    }
                }
            }
        }
        if interrupted {
            if let Some(abort) = &abort {
                abort();
            }
        } else {
            // Steering messages already sent settle before the turn does, so a rejected one is
            // restored in time for the runner's boundary drain.
            while let Some((message, outcome)) = steering.next().await {
                let mut state = self.state.lock();
                state.settle_steering(message, outcome);
            }
        }
        drop(events);
        self.settle_turn(options.continue_session);
        if interrupted {
            AgentTUIStreamOutcome::Interrupted
        } else {
            AgentTUIStreamOutcome::Completed
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::MockScreen;
    use crate::runner::{AgentTUIInputDisplay, AgentTUIRenderer, AgentTUIStreamEvent};
    use crate::terminal_renderer::TerminalRendererOptions;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn renderer(screen: MockScreen) -> Arc<TerminalRenderer> {
        let renderer = TerminalRenderer::new(TerminalRendererOptions {
            screen: Box::new(screen),
            theme: crate::theme::create_theme(crate::theme::CreateThemeOptions {
                color: false,
                unicode: true,
            }),
            display: crate::types::TuiDisplayOptions::default(),
            ambient: crate::env::Ambient::fake(0, Default::default()),
            render_markdown: false,
            capture_foreign_output: false,
            available_prompt_commands: crate::prompt_commands::all_prompt_commands(),
            argument_suggestions: None,
        });
        // A live key source: readers wait for keys instead of treating the queue as exhausted.
        renderer.open_input();
        Arc::new(renderer)
    }

    fn type_text(renderer: &TerminalRenderer, text: &str) {
        for character in text.chars() {
            renderer.push_key(TerminalKey::Text {
                value: character.to_string(),
                framing: TextFraming::Unframed,
            });
        }
    }

    async fn settle() {
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
    }

    type EventSender = futures::channel::mpsc::UnboundedSender<AgentTUIStreamEvent>;

    /// A live stream the test feeds, with a counting cancel and (optionally) a steer that
    /// resolves with `steer_outcome`.
    fn live_stream(
        steer_outcome: Option<Result<(), String>>,
    ) -> (
        EventSender,
        AgentTUIStreamResult,
        Arc<AtomicUsize>,
        Arc<parking_lot::Mutex<Vec<String>>>,
    ) {
        let (sender, receiver) = futures::channel::mpsc::unbounded();
        let mut result = AgentTUIStreamResult::from_stream(Box::pin(receiver));
        let cancels = Arc::new(AtomicUsize::new(0));
        let counted = cancels.clone();
        result.cancel = Some(Arc::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        }));
        let steered = Arc::new(parking_lot::Mutex::new(Vec::new()));
        if let Some(outcome) = steer_outcome {
            let recorded = steered.clone();
            result.steer = Some(Arc::new(move |message: String| {
                recorded.lock().push(message);
                let outcome = outcome.clone();
                Box::pin(async move { outcome })
            }));
        }
        (sender, result, cancels, steered)
    }

    fn turn_options(prompt: &str) -> AgentTUISessionOptions {
        AgentTUISessionOptions {
            submitted_prompt: Some(prompt.to_string()),
            continue_session: true,
            ..AgentTUISessionOptions::default()
        }
    }

    /// eve's "restores the submitted message when the turn is cancelled without an Esc"
    #[tokio::test]
    async fn restores_the_submitted_message_when_the_turn_is_cancelled_without_an_escape() {
        let screen = MockScreen::new(100, 40);
        let renderer = renderer(screen.clone());
        let (events, result, _, _) = live_stream(None);
        let rendering = renderer.render_live_stream(result, turn_options("go north"));
        let driver = async {
            settle().await;
            // A stale cancel from a previous turn (or /cancel from another client) lands here.
            events
                .unbounded_send(AgentTUIStreamEvent::TurnCancelled)
                .expect("event");
            drop(events);
        };
        let (outcome, ()) = tokio::join!(rendering, driver);
        assert_eq!(outcome, AgentTUIStreamOutcome::Completed);
        assert!(screen.contains("cancelled from outside this prompt"));
        renderer.begin_prompt(None);
        assert_eq!(renderer.draft(), "go north");
    }

    /// eve's "does not restore the message when the user's own Esc cancelled the turn"
    #[tokio::test]
    async fn does_not_restore_the_message_when_the_users_own_escape_cancelled_the_turn() {
        let screen = MockScreen::new(100, 40);
        let renderer = renderer(screen.clone());
        let (events, result, cancels, _) = live_stream(None);
        let rendering = renderer.render_live_stream(result, turn_options("go north"));
        let driver = async {
            settle().await;
            renderer.push_key(TerminalKey::Escape);
            settle().await;
            assert_eq!(cancels.load(Ordering::SeqCst), 1);
            events
                .unbounded_send(AgentTUIStreamEvent::TurnCancelled)
                .expect("event");
            drop(events);
        };
        tokio::join!(rendering, driver);
        assert!(!screen.contains("cancelled from outside this prompt"));
        renderer.begin_prompt(None);
        assert_eq!(renderer.draft(), "");
    }

    /// eve's "keeps slash commands out of the steering message"
    #[tokio::test]
    async fn keeps_slash_commands_out_of_the_steering_message() {
        let screen = MockScreen::new(100, 40);
        let renderer = renderer(screen.clone());
        let (events, result, _, steered) = live_stream(Some(Ok(())));
        let rendering = renderer.render_live_stream(result, turn_options("long task"));
        let driver = async {
            settle().await;
            type_text(&renderer, "/help");
            renderer.push_key(TerminalKey::Enter);
            settle().await;
            drop(events);
        };
        tokio::join!(rendering, driver);
        assert!(steered.lock().is_empty());
        assert_eq!(renderer.take_queued_prompt().as_deref(), Some("/help"));
    }

    /// eve's "preserves a rejected Enter steering message for recovery"
    #[tokio::test]
    async fn preserves_a_rejected_steering_message_for_recovery() {
        let screen = MockScreen::new(100, 40);
        let renderer = renderer(screen.clone());
        let (events, result, _, steered) = live_stream(Some(Err("session closed".into())));
        let rendering = renderer.render_live_stream(result, turn_options("long task"));
        let driver = async {
            settle().await;
            type_text(&renderer, "go north");
            renderer.push_key(TerminalKey::Enter);
            settle().await;
            drop(events);
        };
        tokio::join!(rendering, driver);
        assert_eq!(*steered.lock(), vec!["go north".to_string()]);
        assert!(screen.contains("Steering failed"));
        assert_eq!(renderer.take_queued_prompt().as_deref(), Some("go north"));
    }

    /// eve's "keeps the draft in place when the queue is full"
    #[tokio::test]
    async fn keeps_the_draft_in_place_when_the_queue_is_full() {
        let screen = MockScreen::new(100, 40);
        let renderer = renderer(screen.clone());
        let (events, result, _, _) = live_stream(None);
        let rendering = renderer.render_live_stream(result, turn_options("long task"));
        let driver = async {
            settle().await;
            for index in 0..=crate::message_queue::MESSAGE_QUEUE_LIMIT {
                type_text(&renderer, &format!("message {index}"));
                renderer.push_key(TerminalKey::Enter);
            }
            settle().await;
            assert!(screen.contains("queue full"), "{}", screen.snapshot());
            assert!(screen.contains("message 5"));
            drop(events);
        };
        tokio::join!(rendering, driver);
        assert_eq!(
            renderer.state.lock().stream_draft.text(),
            format!("message {}", crate::message_queue::MESSAGE_QUEUE_LIMIT)
        );
    }

    #[tokio::test]
    async fn an_interrupted_turn_restores_its_undrained_queue_into_the_next_prompt() {
        let screen = MockScreen::new(100, 40);
        let renderer = renderer(screen.clone());
        let (events, result, cancels, _) = live_stream(None);
        let rendering = renderer.render_live_stream(result, turn_options("long task"));
        let driver = async {
            settle().await;
            type_text(&renderer, "first follow-up");
            renderer.push_key(TerminalKey::Enter);
            type_text(&renderer, "/cancel");
            renderer.push_key(TerminalKey::Enter);
            settle().await;
            assert_eq!(cancels.load(Ordering::SeqCst), 1);
            renderer.push_key(TerminalKey::CtrlC);
            settle().await;
            drop(events);
        };
        let (outcome, ()) = tokio::join!(rendering, driver);
        assert_eq!(outcome, AgentTUIStreamOutcome::Interrupted);
        renderer.begin_prompt(None);
        assert_eq!(renderer.draft(), "first follow-up");
        // The pending-cancel interrupt arms the next prompt's first Ctrl+C to exit.
        assert!(renderer.state.lock().exit_armed);
    }

    #[tokio::test]
    async fn a_text_question_is_answered_from_the_prompt_editor() {
        let screen = MockScreen::new(100, 40);
        let renderer = renderer(screen.clone());
        let asking = renderer.read_question_keys(question(Vec::new(), false));
        let driver = async {
            settle().await;
            assert!(screen.contains("(type your answer)"));
            type_text(&renderer, "blue");
            settle().await;
            assert!(screen.contains("❯ blue"), "{}", screen.snapshot());
            renderer.push_key(TerminalKey::Enter);
        };
        let (answer, ()) = tokio::join!(asking, driver);
        assert_eq!(
            answer,
            Some(AgentTUIInputQuestionResponse {
                option_id: None,
                text: Some("blue".into()),
            })
        );
        assert!(!renderer.input_active());
    }

    /// eve's "clears non-empty freeform question input on Ctrl+C before interrupting", 1:1: the
    /// first Ctrl+C clears the typed answer and the question stays answerable; on an empty
    /// answer Ctrl+C interrupts.
    #[tokio::test]
    async fn clears_non_empty_freeform_question_input_on_ctrl_c_before_interrupting() {
        let screen = MockScreen::new(100, 40);
        let renderer = renderer(screen.clone());
        let asking = renderer.read_question_keys(question(Vec::new(), true));
        let driver = async {
            settle().await;
            type_text(&renderer, "New York");
            renderer.push_key(TerminalKey::CtrlC);
            settle().await;
            type_text(&renderer, "Boston");
            renderer.push_key(TerminalKey::Enter);
        };
        let (answer, ()) = tokio::join!(asking, driver);
        assert_eq!(
            answer,
            Some(AgentTUIInputQuestionResponse {
                option_id: None,
                text: Some("Boston".into()),
            })
        );

        let interrupted = renderer.read_question_keys(question(Vec::new(), true));
        let driver = async {
            settle().await;
            renderer.push_key(TerminalKey::CtrlC);
        };
        let (answer, ()) = tokio::join!(interrupted, driver);
        assert_eq!(answer, None);
        assert!(renderer.exit_requested());
    }

    #[tokio::test]
    async fn clears_non_empty_freeform_input_on_ctrl_c_before_interrupting() {
        let screen = MockScreen::new(100, 40);
        let renderer = renderer(screen.clone());
        let asking = renderer.read_question_keys(question(Vec::new(), false));
        let driver = async {
            settle().await;
            type_text(&renderer, "draft");
            renderer.push_key(TerminalKey::CtrlC);
            settle().await;
            assert!(!renderer.exit_requested());
            renderer.push_key(TerminalKey::CtrlC);
        };
        let (answer, ()) = tokio::join!(asking, driver);
        assert_eq!(answer, None);
        assert!(renderer.exit_requested());
    }

    #[tokio::test]
    async fn a_number_press_selects_its_row_directly() {
        let screen = MockScreen::new(100, 40);
        let renderer = renderer(screen.clone());
        let asking = renderer.read_question_keys(question(
            vec![option("a", "Alpha"), option("b", "Beta")],
            false,
        ));
        let driver = async {
            settle().await;
            type_text(&renderer, "2");
        };
        let (answer, ()) = tokio::join!(asking, driver);
        assert_eq!(
            answer.and_then(|answer| answer.option_id).as_deref(),
            Some("b")
        );
        assert!(screen.contains("⎿  Beta"));
    }

    #[tokio::test]
    async fn a_pasted_y_never_approves_and_ctrl_c_interrupts_an_approval() {
        let screen = MockScreen::new(100, 40);
        let renderer = renderer(screen.clone());
        let request = AgentTUIToolApprovalRequest {
            approval_id: "a1".into(),
            tool_call_id: "c1".into(),
            tool_name: "delete_files".into(),
            title: None,
            input: serde_json::json!({ "path": "/" }),
        };
        let approving = renderer.read_approval_keys(request);
        let driver = async {
            settle().await;
            assert!(screen.contains("Approve delete_files?"));
            renderer.push_key(TerminalKey::Text {
                value: "y".into(),
                framing: TextFraming::BracketedPaste,
            });
            settle().await;
            renderer.push_key(TerminalKey::CtrlC);
        };
        let (response, ()) = tokio::join!(approving, driver);
        assert!(!response.approved);
        assert!(renderer.exit_requested());
    }

    fn option(id: &str, label: &str) -> AgentTUIInputOption {
        AgentTUIInputOption {
            id: id.to_string(),
            label: label.to_string(),
            description: None,
            style: AgentTUIInputOptionStyle::Default,
        }
    }

    fn question(options: Vec<AgentTUIInputOption>, allow_freeform: bool) -> AgentTUIInputQuestion {
        AgentTUIInputQuestion {
            request_id: "q1".into(),
            prompt: "Pick one".into(),
            display: AgentTUIInputDisplay::Select,
            options,
            allow_freeform,
        }
    }

    #[test]
    fn typed_text_resolves_to_an_option_by_id_label_or_number() {
        let q = question(vec![option("yes", "Yes"), option("no", "No")], false);
        let answer = |raw: &str| match resolve_question_text(raw, &q) {
            Some(QuestionResolution::Answer { option_id, .. }) => option_id,
            _ => None,
        };
        assert_eq!(answer("YES").as_deref(), Some("yes"));
        assert_eq!(answer(" no ").as_deref(), Some("no"));
        assert_eq!(answer("2").as_deref(), Some("no"));
        assert_eq!(answer("3"), None);
        assert_eq!(resolve_question_text("   ", &q), None);
    }

    #[test]
    fn unmatched_text_is_freeform_only_when_the_question_accepts_it() {
        let closed = question(vec![option("yes", "Yes")], false);
        assert_eq!(resolve_question_text("maybe", &closed), None);
        let open = question(vec![option("yes", "Yes")], true);
        assert_eq!(
            resolve_question_text("maybe", &open),
            Some(QuestionResolution::Answer {
                option_id: None,
                text: Some("maybe".into()),
                label: "maybe".into(),
            })
        );
        let text_only = question(Vec::new(), false);
        assert!(matches!(
            resolve_question_text("anything", &text_only),
            Some(QuestionResolution::Answer { text: Some(_), .. })
        ));
    }

    #[test]
    fn the_cursor_wraps_through_the_freeform_row() {
        let mut open = OpenQuestion::new(question(vec![option("a", "A"), option("b", "B")], true));
        assert_eq!(open.total_rows(), 3);
        open.move_cursor(-1);
        assert!(open.is_on_freeform_row());
        open.move_cursor(1);
        assert_eq!(open.cursor, 0);
    }
}
