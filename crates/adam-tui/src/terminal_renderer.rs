//! Port of eve's `cli/dev/tui/terminal-renderer.ts`.
//!
//! The renderer owns the terminal. It keeps a list of transcript [`Block`]s, decides on every
//! paint which leading run of them has settled, *appends* those rows to scrollback (where they
//! can never be corrected again) and *repaints* everything still live into the pinned bottom
//! region together with the footer — the todo panel, the message queue, the prompt or the
//! activity line, and the persistent status line.
//!
//! eve hand-rolls ANSI and tracks the cursor itself. adam builds each row as a
//! [`ratatui::text::Line`] and hands it to a [`Screen`], which owns the escape sequences; the
//! screen-level behaviour — which rows settle, what the footer holds, how live rows are capped —
//! is eve's, function for function.
//!
//! Nothing here reads the clock, sleeps, or touches the environment directly: the caret blink,
//! the spinner and every elapsed-time readout go through the injected [`Ambient`].

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use parking_lot::Mutex;
use ratatui::text::{Line, Span};

use crate::agent_header::AgentHeaderInput;
use crate::blocks::{
    Block, BlockKind, COMMAND_ECHO_BLOCK_ID, DisplayBlock, LogVisibility, PreviousBlock,
    RenderBlockContext, ToolStatus, render_attention_rows, render_block_lines,
};
use crate::command_typeahead::{
    CommandTypeaheadState, inline_command_hint, is_typeahead_open, render_command_suggestions,
    typeahead_for,
};
use crate::env::Ambient;
use crate::line_editor::{
    LineState, PromptHistory, layout_prompt_input, visible_line as editor_visible_line,
};
use crate::log_display_mode::LogDisplayMode;
use crate::message_queue::{MessageQueue, MessageQueuePanelRowsInput, render_message_queue_rows};
use crate::prompt_commands::is_prompt_control_command;
use crate::rail::TOOL_COLUMN_LEAD;
use crate::remote_connection_types::RemoteConnectionSnapshot;
use crate::runner::{
    AgentTUIAgentHeader, AgentTUIInputQuestion, AgentTUIInputQuestionResponse, AgentTUIRenderer,
    AgentTUISessionOptions, AgentTUIStreamEvent, AgentTUIStreamOutcome, AgentTUIStreamResult,
    AgentTUIToolApprovalRequest, AgentTUIToolApprovalResponse, CommandFinish, ConnectionAuthState,
    ConnectionAuthUpdate, RendererFuture, ResultTone, StartupPhase,
};
use crate::screen::Screen;
use crate::setup_flow::SetupFlowRenderer;
use crate::subagent_pump::{
    SubagentStepUpdate, SubagentToolStatus, SubagentToolUpdate, SubagentView,
};
use crate::terminal_text::{
    BlockCursorInput, clip_visible, line_width, render_input_with_block_cursor,
    strip_terminal_controls,
};
use crate::theme::Theme;
use crate::todo_panel::{TodoPanelItem, TodoPanelRowsInput, render_todo_panel_rows};
use crate::tool_block_groups::{GroupToolBlocksOptions, group_tool_blocks_for_display};
use crate::traces::trace_viewer_session::TraceViewerRenderer;
use crate::turn_clock::TurnClock;
use crate::types::{TerminalPartDisplayMode, TuiDisplayOptions};
use crate::vercel_status::VercelStatusSnapshot;

mod live_input;

/// eve's `turnStatsMinDurationMs` / `turnStatsMinInputTokens` gate plus `#turnStatsBody`: the
/// settled coda's body (`Done in 1s ── ↑ 20.5K ↓ 43`), or `None` for a quick, cheap turn.
fn turn_stats_body(settled: &crate::turn_clock::SettledTurn, theme: &Theme) -> Option<String> {
    if settled.elapsed_ms <= TURN_STATS_MIN_DURATION_MS
        && settled.input_tokens <= TURN_STATS_MIN_INPUT_TOKENS
    {
        return None;
    }
    let mut body = format!(
        "Done in {}",
        crate::stream_format::format_turn_duration(settled.elapsed_ms)
    );
    if settled.input_tokens > 0 || settled.output_tokens > 0 {
        body.push_str(&format!(
            " {} {}",
            theme.glyph.dash.repeat(2),
            crate::stream_format::format_token_flow(
                crate::stream_format::TokenFlow {
                    input_tokens: settled.input_tokens,
                    output_tokens: settled.output_tokens,
                    context_size: None,
                },
                theme.glyph.arrow_up,
                theme.glyph.arrow_down,
            )
        ));
    }
    Some(body)
}

/// eve's `isActiveToolStatus`.
fn is_active_tool_status(status: Option<ToolStatus>) -> bool {
    matches!(status, Some(ToolStatus::Running | ToolStatus::Approval))
}

/// Reads `/info`'s `agent.model.endpoint` payload (eve's `ModelEndpointStatus`).
fn parse_model_endpoint(
    value: &serde_json::Value,
) -> Option<crate::status_line::ModelEndpointStatus> {
    use crate::setup_issues::GatewayCredential;
    use crate::status_line::{ChatGptEndpointState, ModelEndpointStatus};
    let text = |key: &str| value.get(key).and_then(serde_json::Value::as_str);
    match text("kind")? {
        "external" => Some(ModelEndpointStatus::External {
            provider: text("provider")?.to_string(),
        }),
        "chatgpt" => Some(ModelEndpointStatus::ChatGpt {
            state: match text("state")? {
                "checking" => ChatGptEndpointState::Checking,
                "ready" => ChatGptEndpointState::Ready,
                "signed-out" => ChatGptEndpointState::SignedOut,
                "reauth-required" => ChatGptEndpointState::ReauthRequired,
                _ => ChatGptEndpointState::Unavailable,
            },
        }),
        "gateway" => {
            if value.get("connected").and_then(serde_json::Value::as_bool) != Some(true) {
                return Some(ModelEndpointStatus::GatewayDisconnected);
            }
            let credential = match text("credential") {
                Some("oidc") => GatewayCredential::Oidc,
                Some("oauth") => GatewayCredential::OAuth,
                _ => GatewayCredential::ApiKey,
            };
            Some(ModelEndpointStatus::GatewayConnected {
                credential,
                team: text("team").map(str::to_string),
            })
        }
        _ => None,
    }
}

/// Reads whether a model's authored `providerOptions` selects the gateway's `priority` service
/// tier (`shared/gateway-service-tier.ts`'s `readGatewayServiceTier`). eve's helper returns a
/// three-way `{ kind: "priority" | "custom" | "standard" }`; the status line only needs the
/// boolean "fast mode" marker, so `custom` (any other authored tier) and `standard` (absent or
/// malformed provider options) both collapse to `false` here.
fn gateway_fast_mode(provider_options: Option<&serde_json::Value>) -> bool {
    provider_options
        .and_then(|options| options.pointer("/gateway/serviceTier"))
        .and_then(serde_json::Value::as_str)
        == Some("priority")
}

/// eve's `caretBlinkMs`: how long each half of the caret's blink lasts.
pub const CARET_BLINK_MS: i64 = 500;
/// eve's `tickMs`: the spinner's frame interval.
pub const TICK_MS: i64 = 90;
/// eve's `logLevelHintMs`: how long the transient Ctrl+L log-mode hint stays in the status line.
pub const LOG_LEVEL_HINT_MS: i64 = 5_000;
/// eve's `turnStatsMinDurationMs`: the end-of-turn coda renders only past this wall time…
pub const TURN_STATS_MIN_DURATION_MS: i64 = 10_000;
/// …or past this many input tokens summed across the turn's own steps. A quick cheap exchange
/// closes silently (eve's `turnStatsMinInputTokens`).
pub const TURN_STATS_MIN_INPUT_TOKENS: u64 = 20_000;
/// eve's `STATUS.processing`.
pub const STATUS_PROCESSING: &str = "Thinking";
/// eve's `STATUS.connectionAuth`.
pub const STATUS_CONNECTION_AUTH: &str = "Waiting for connection authorization…";
/// eve's `STATUS_LINE_LEFT_PADDING`.
pub const STATUS_LINE_LEFT_PADDING: &str = "  ";

/// eve's `completedTurnStatus`: what the coda calls a turn that has just finished.
#[must_use]
pub fn completed_turn_status(
    interrupted: bool,
    cancelled: bool,
    continue_session: bool,
) -> &'static str {
    if interrupted {
        "Interrupted"
    } else if cancelled {
        "Cancelled"
    } else if continue_session {
        "Ready"
    } else {
        "Done"
    }
}

/// eve's `previousBlockOf`: kind + title of the previously rendered block, for gap and run
/// decisions.
#[must_use]
pub fn previous_block_of(block: &DisplayBlock) -> OwnedPreviousBlock {
    OwnedPreviousBlock {
        kind: block.kind,
        title: block.title.clone(),
    }
}

/// An owned [`PreviousBlock`].
///
/// eve carries the previous block's kind and title as a plain object it keeps across paints;
/// `PreviousBlock` borrows its title, so the renderer stores this and borrows from it per paint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedPreviousBlock {
    /// The previous block's kind.
    pub kind: BlockKind,
    /// The previous block's title, when it had one.
    pub title: Option<String>,
}

impl OwnedPreviousBlock {
    /// Borrows this as the `PreviousBlock` the block renderer takes.
    #[must_use]
    pub fn as_ref(&self) -> PreviousBlock<'_> {
        PreviousBlock {
            kind: self.kind,
            title: self.title.as_deref(),
        }
    }
}

/// eve's `leadsWithGap`: whether a block gets a blank line above it.
///
/// Top-level "speakers" (user, assistant, reasoning, …) always breathe. The first tool block
/// after a user prompt breathes too; subsequent tool rows stay tight within the run. Log sections
/// breathe on both sides — every captured write renders as a closed `○ <source> … └` section, so
/// consecutive writes get air between their corners and headers.
#[must_use]
pub fn leads_with_gap(kind: BlockKind, previous_kind: Option<BlockKind>) -> bool {
    // A tool run breathes after whoever spoke last — the prompt, the agent's own prose, or an
    // answered question — and stays tight within the run.
    if kind == BlockKind::Tool
        && matches!(
            previous_kind,
            Some(BlockKind::User | BlockKind::Assistant | BlockKind::Question)
        )
    {
        return true;
    }
    if kind == BlockKind::Sandbox && previous_kind == Some(BlockKind::Sandbox) {
        return false;
    }
    if previous_kind == Some(BlockKind::Sandbox) && kind != BlockKind::Sandbox {
        return true;
    }
    if previous_kind == Some(BlockKind::Log) {
        return true;
    }
    matches!(
        kind,
        BlockKind::User
            | BlockKind::Assistant
            | BlockKind::Reasoning
            | BlockKind::Subagent
            | BlockKind::Error
            | BlockKind::Notice
            | BlockKind::Question
            | BlockKind::ConnectionAuth
            | BlockKind::Sandbox
            | BlockKind::Log
            // The echoed command is typed input — it gets the same air a user message does;
            // flow warnings, the boot attention line, and a refreshed agent header breathe too.
            | BlockKind::Command
            | BlockKind::Warning
            | BlockKind::Flow
            | BlockKind::TurnStats
            | BlockKind::SessionBoundary
            | BlockKind::TodoList
            | BlockKind::AgentHeader
    )
}

/// eve's `hiddenRowsMarker`.
#[must_use]
pub fn hidden_rows_marker(hidden: usize, theme: &Theme) -> Line<'static> {
    let noun = if hidden == 1 { "row" } else { "rows" };
    let count = crate::stream_format::format_thousands(hidden as i64);
    theme
        .dim(format!(
            "{} {} {count} earlier {noun} hidden while streaming",
            theme.glyph.dot, theme.glyph.ellipsis
        ))
        .into()
}

/// eve's `clipLiveRows`: caps the live region, replacing the overflow with one counted marker.
///
/// The marker replaces the *head*, not the tail: what the user needs to see while a turn streams
/// is the newest output, and the transcript above it is still in scrollback.
#[must_use]
pub fn clip_live_rows(
    rows: Vec<Line<'static>>,
    max_rows: usize,
    width: usize,
    theme: &Theme,
) -> Vec<Line<'static>> {
    if rows.len() <= max_rows {
        return rows;
    }
    if max_rows <= 1 {
        return vec![clip_visible(&hidden_rows_marker(rows.len(), theme), width)];
    }
    let visible_tail = max_rows - 1;
    let hidden = rows.len() - visible_tail;
    let mut out = vec![clip_visible(&hidden_rows_marker(hidden, theme), width)];
    out.extend(rows.into_iter().skip(rows_skip(hidden)));
    out
}

/// How many rows `clip_live_rows` drops from the head. Split out so the arithmetic is named.
fn rows_skip(hidden: usize) -> usize {
    hidden
}

/// Input to [`prompt_input_rows`] (eve's `PromptInputRowsInput`).
pub struct PromptInputRowsInput<'a> {
    /// The editor buffer.
    pub editor: &'a LineState,
    /// The terminal width.
    pub width: usize,
    /// Glyphs and colors.
    pub theme: &'a Theme,
    /// Whether the caret is drawn this frame.
    pub caret_visible: bool,
    /// The dim argument hint trailing a single-line command draft.
    pub ghost: Option<String>,
    /// How many rows the prompt may occupy.
    pub max_rows: usize,
    /// The dim invitation shown while the buffer is empty.
    pub placeholder: Option<String>,
    /// An inert prompt's mark stays dim: the state is legible without claiming readiness.
    pub inert: bool,
}

/// eve's `promptInputRows`: the prompt's rows, windowed so the caret stays visible.
#[must_use]
pub fn prompt_input_rows(input: &PromptInputRowsInput<'_>) -> Vec<Line<'static>> {
    let theme = input.theme;
    let budget = input.width.saturating_sub(3).max(1);

    if input.editor.is_empty()
        && let Some(placeholder) = &input.placeholder
    {
        // The caret rests on the placeholder's first character, like the setup panel's text
        // fields.
        let state = LineState::with_cursor(placeholder.clone(), 0);
        let visible = editor_visible_line(&state, budget, theme.glyph.ellipsis);
        let mut spans = vec![theme.cyan(format!("{} ", theme.glyph.prompt))];
        spans.extend(render_input_with_block_cursor(&BlockCursorInput {
            before: &visible.before,
            under: &visible.under,
            after: &visible.after,
            visible: input.caret_visible,
            text_style: theme.colors.dim,
            cursor_style: theme.colors.inverse,
        }));
        return vec![
            clip_visible(&Line::from(spans), input.width),
            Line::default(),
        ];
    }

    // eve no longer paints a fully typed known command blue in the composer line: it leaves the
    // draft as plain text while typing (the setup attention line's own command styling is
    // unaffected).
    let text_style = theme.colors.reset;
    let layout = layout_prompt_input(input.editor);
    let visible_count = input.max_rows.max(1).min(layout.rows.len());
    let top = layout
        .caret_row
        .saturating_sub(visible_count.saturating_sub(1))
        .min(layout.rows.len().saturating_sub(visible_count));

    // An inert draft always keeps the dim marker; otherwise a slash draft previews the gutter it
    // will echo under once submitted (eve's `text.startsWith("/") ? theme.glyph.user :
    // theme.glyph.prompt`) — a bare `/` included, so opening the command list already shows the
    // committed-echo marker rather than the live-input caret.
    let prompt_glyph = if input.inert {
        theme.dim(theme.glyph.prompt)
    } else if input.editor.text().starts_with('/') {
        theme.plain_span(theme.glyph.user)
    } else {
        theme.cyan(theme.glyph.prompt)
    };
    let mut out = Vec::with_capacity(visible_count + 1);
    for row_index in top..top + visible_count {
        let row = &layout.rows[row_index];
        // The gutter sits at column 0, sharing a column with the conversation marks (`│`, `▲`).
        // The ellipsis gutter marks a window that is clipped at either end.
        let clipped_head = row_index == top && top > 0;
        let clipped_tail =
            row_index + 1 == top + visible_count && top + visible_count < layout.rows.len();
        let gutter = if clipped_head || clipped_tail {
            theme.dim(theme.glyph.ellipsis)
        } else if row_index == 0 {
            prompt_glyph.clone()
        } else {
            theme.plain_span(" ")
        };

        let mut spans = vec![gutter, theme.plain_span(" ")];
        if row_index == layout.caret_row {
            // Window the active row so the caret remains visible on long lines.
            let state = LineState::with_cursor(row.text.clone(), layout.caret_offset);
            let visible = editor_visible_line(&state, budget, theme.glyph.ellipsis);
            spans.extend(render_input_with_block_cursor(&BlockCursorInput {
                before: &visible.before,
                under: &visible.under,
                after: &visible.after,
                visible: input.caret_visible,
                text_style,
                cursor_style: theme.colors.inverse,
            }));
            // The argument hint trails the caret only on a single-line command draft.
            if let Some(ghost) = &input.ghost
                && layout.rows.len() == 1
            {
                spans.push(theme.dim(format!(" {ghost}")));
            }
        } else {
            spans.push(ratatui::text::Span::styled(row.text.clone(), text_style));
        }
        out.push(clip_visible(&Line::from(spans), input.width));
    }
    out.push(Line::default());
    out
}

/// Options a [`TerminalRenderer`] is built with (eve's `TerminalRendererOptions`).
pub struct TerminalRendererOptions {
    /// The surface to paint on.
    pub screen: Box<dyn Screen + Send>,
    /// Glyphs and colors.
    pub theme: Theme,
    /// Display options (`--tools`, `--reasoning`, `--logs`, …).
    pub display: TuiDisplayOptions,
    /// Clock, sleeper and environment.
    pub ambient: Ambient,
    /// Whether prose responses are parsed and styled as Markdown.
    pub render_markdown: bool,
    /// Whether stdout/stderr writes from the host process are captured into the transcript.
    pub capture_foreign_output: bool,
    /// Slash commands available in this local or remote session.
    pub available_prompt_commands: Vec<&'static crate::prompt_commands::PromptCommandSpec>,
    /// Fetches a live argument catalog for a typeahead-capable command (`/model`, `/login`,
    /// `/add`, `/loglevel`); `None` leaves those commands' argument drawer closed (eve's
    /// `argumentSuggestions`). Fetched once per command name and cached for the renderer's
    /// lifetime.
    pub argument_suggestions: Option<ArgumentSuggestionsFn>,
}

/// eve's `TerminalRendererOptions["argumentSuggestions"]`.
pub type ArgumentSuggestionsFn = Arc<
    dyn Fn(
            &str,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Vec<crate::argument_typeahead::PromptArgumentSuggestion>,
                    > + Send,
            >,
        > + Send
        + Sync,
>;

impl std::fmt::Debug for TerminalRendererOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TerminalRendererOptions")
            .field("theme", &self.theme)
            .field("display", &self.display)
            .field("render_markdown", &self.render_markdown)
            .field("capture_foreign_output", &self.capture_foreign_output)
            .finish_non_exhaustive()
    }
}

impl TerminalRendererOptions {
    /// Options over `screen` with everything else defaulted.
    #[must_use]
    pub fn new(screen: Box<dyn Screen + Send>) -> Self {
        Self {
            screen,
            theme: Theme::new(),
            display: TuiDisplayOptions::default(),
            ambient: Ambient::system(),
            render_markdown: true,
            capture_foreign_output: false,
            available_prompt_commands: crate::prompt_commands::all_prompt_commands(),
            argument_suggestions: None,
        }
    }
}

/// One typeahead-capable command's fetched catalog (eve's `#argumentCatalogs` entry). Visibility
/// of the "Loading …" indicator is computed from elapsed time at paint time (the renderer has no
/// internal timer; see the module doc), rather than tracked as a separate flag flipped by a
/// callback.
#[derive(Clone, Debug)]
enum ArgumentCatalogState {
    /// The fetch is in flight; started at this wall-clock instant.
    Loading { started_at_ms: i64 },
    /// The fetch resolved.
    Ready(Vec<crate::argument_typeahead::PromptArgumentSuggestion>),
}

/// How long a command's argument catalog fetches before "Loading …" shows (eve's
/// `ARGUMENT_CATALOG_LOADING_DELAY_MS`).
const ARGUMENT_CATALOG_LOADING_DELAY_MS: i64 = 500;

/// An open transient drawer (eve's `#transientPanel` closure, captured here as data instead of a
/// render closure since adam's painter is a free function over explicit state).
#[derive(Clone, Debug)]
enum TransientPanel {
    /// `/help`'s command chooser (eve's `choosePromptCommand`).
    Choose(CommandTypeaheadState),
    /// `/info`'s scrollable panel (eve's `showInfoPanel`): the ANSI-stripped source text and the
    /// current scroll offset in wrapped rows.
    Info { text: String, scroll: usize },
}

/// Everything the renderer mutates. Held behind one mutex so the `&self` trait methods of
/// [`crate::runner::AgentTUIRenderer`] can all reach it.
struct RendererState {
    screen: Box<dyn Screen + Send>,
    theme: Theme,
    display: TuiDisplayOptions,
    ambient: Ambient,
    render_markdown: bool,
    logs: LogDisplayMode,

    /// Blocks not yet committed to scrollback, oldest first (eve's `#blocks`).
    blocks: Vec<Block>,
    /// Index of each keyed block within [`Self::blocks`] (eve's `#blockById`).
    block_index: HashMap<String, usize>,
    /// Ids already committed, so a late update cannot resurrect them (eve's `#committedIds`).
    committed_ids: BTreeSet<String>,
    /// Every block ever committed, for `/loglevel`'s retroactive replay (eve's
    /// `#transcriptBlocks`).
    transcript_blocks: Vec<Block>,
    /// The rows those blocks produced under the current filter (eve's
    /// `#committedTranscriptRows`).
    committed_transcript_rows: Vec<Line<'static>>,
    /// The last committed block's kind and title, for gap decisions (eve's `#lastCommitted`).
    last_committed: Option<OwnedPreviousBlock>,

    /// The prompt buffer (eve's `#inputText` / `#inputCursor`).
    editor: LineState,
    /// Killed text shared by every line editor the renderer drives (eve's `#killRing`).
    kill_ring: crate::line_editor::KillRing,
    /// Whether a live command echo ([`TerminalRenderer::begin_command_echo`]) is still pending
    /// its own outcome (eve's `#pendingCommandEcho`, tracked here by whether the fixed
    /// [`COMMAND_ECHO_BLOCK_ID`] names a still-live block instead of by object identity).
    pending_command_echo: bool,
    /// Whether the prompt is accepting keys (eve's `#inputActive`).
    input_active: bool,
    /// Whether the dim invitation shows (eve's `#promptPlaceholderActive`).
    prompt_placeholder_active: bool,
    /// Whether the user has ever sent a message this session (eve's `#hasUserMessage`).
    has_user_message: bool,
    /// Prompt history (eve's `#promptHistory`).
    history: PromptHistory,
    /// The open `/` popup (eve's `#typeahead`).
    typeahead: Option<CommandTypeaheadState>,
    /// The open live argument drawer for a typeahead-capable command (eve's
    /// `#argumentTypeahead`).
    argument_typeahead: Option<crate::argument_typeahead::ArgumentTypeaheadState>,
    /// Each typeahead-capable command's fetched catalog, cached for the renderer's lifetime once
    /// fetched (eve's `#argumentCatalogs`).
    argument_catalogs: HashMap<String, ArgumentCatalogState>,
    /// A command name [`Self::sync_argument_typeahead`] just started loading, still needing the
    /// outer [`TerminalRenderer`] to spawn its fetch (state has no runtime handle of its own).
    pending_argument_fetch: Option<String>,
    /// Fetches a command's live argument catalog (eve's `#argumentSuggestions`).
    argument_suggestions: Option<ArgumentSuggestionsFn>,
    /// An open transient drawer (`/help`'s command chooser, `/info`'s panel), owning the footer
    /// down to its own control hints while it is open (eve's `#transientPanel`).
    transient_panel: Option<TransientPanel>,
    /// Slash commands this session offers (eve's `#availablePromptCommands`).
    available_prompt_commands: Vec<&'static crate::prompt_commands::PromptCommandSpec>,
    /// Whether Ctrl+C is armed to exit on the next press (eve's `#exitArmed`).
    exit_armed: bool,
    /// Whether the caret is drawn this frame (eve's `#caretVisible`).
    caret_visible: bool,
    /// The spinner's frame counter (eve's `#spinnerIndex`).
    spinner_index: usize,
    /// When the shared activity pulse started (eve's `#activityPulseStartedAtMs`).
    activity_pulse_started_at_ms: i64,

    /// The pinned todo panel's items (eve's `#todoItems`).
    todo_items: Option<Vec<TodoPanelItem>>,
    /// Mid-turn input (eve's `#messageQueue`).
    message_queue: MessageQueue,
    /// The setup attention line (eve's `#setupAttention`).
    setup_attention: Option<String>,
    /// The open HITL question and its interaction state (eve's `#questionPanel` closure over
    /// `readInputQuestion`'s cursor/editor/mode); the overlay is painted from it on every frame.
    question: Option<live_input::OpenQuestion>,
    /// An open tool approval's drawer and cursor (eve's `readToolApproval`'s closure state,
    /// painted through `#hitlDrawer`).
    open_approval: Option<live_input::OpenApproval>,
    /// The draft typed while a turn streams (eve's `#streamDraft`); carried into the next prompt.
    stream_draft: LineState,
    /// Carries a pending-cancel interrupt into the next prompt as the first exit press (eve's
    /// `#armExitOnNextPrompt`).
    arm_exit_on_next_prompt: bool,
    /// Whether this stream's own keys requested cancellation (eve's `#cancelRequestedByUser`).
    cancel_requested_by_user: bool,
    /// The prompt submitted for the streaming turn, for external-cancel recovery (eve's
    /// `#currentSubmittedPrompt`).
    current_submitted_prompt: Option<String>,
    /// Provenance of the next runner-submitted prompt (eve's `#nextSubmittedPromptOrigin`).
    next_submitted_prompt_origin: Option<crate::blocks::PromptOrigin>,
    /// The active setup-flow question's rows (`self.prompter`'s pending
    /// select/text/acknowledge/picker/choice), painted by [`TerminalRenderer::pump_setup_input`].
    setup_panel: Option<Vec<Line<'static>>>,
    /// The embedded setup flow's surface (the same handle as [`TerminalRenderer::prompter`]),
    /// read on every paint for the flow panel's title, progress and status (eve's
    /// `#setupFlow`).
    flow: Option<Arc<crate::tui_prompter::TuiPrompter>>,
    /// When the flow's current `Working` status began, paired with its text so a changed message
    /// restarts the clock (eve's `SetupFlowStatusState.startedAtMs`).
    working_status_started: Option<(String, i64)>,
    /// The open question's title (eve's `flow.questionTitle`).
    setup_question_title: Option<String>,
    /// eve's `#startupEditor`: the prompt is editable (and queues on Enter) before the agent is
    /// ready. The draft itself lives in `editor`.
    startup_draft: bool,
    /// eve's `#startupHeader`: the card painted until the real agent header commits.
    startup_title: Option<String>,
    /// eve's `#diagnostics`: the per-process diagnostic recorder, when the host attached one.
    diagnostics: Option<Arc<dyn crate::diagnostics::DevDiagnostics>>,
    /// eve's `#stdoutLogBuffer` / `#stderrLogBuffer`: captured output awaiting its newline.
    stdout_log_buffer: String,
    stderr_log_buffer: String,
    /// How many connections are parked on an OAuth callback (eve's
    /// `#connectionAuthPendingCount`).
    connection_auth_pending: usize,
    /// The bottom status line's current headline (eve's `#status`).
    status: String,
    /// Whether a turn is streaming (eve's `#streamDraftActive`).
    streaming: bool,
    /// The session id echoed in the parting line (eve's `#sessionId`).
    session_id: Option<String>,
    /// Whether the user asked to exit (eve's `#exitRequested`).
    exit_requested: bool,
    /// Whether the renderer owns a live terminal (eve's `#isInteractive`).
    interactive: bool,
    /// Whether the renderer has shut down, so a late paint is inert.
    shut_down: bool,
    /// The agent's model from the last agent header's `/info`, for the status line (eve's
    /// `#agentHeader?.info?.agent.model`).
    agent_model: Option<adam_client::agent_info::AgentModel>,
    /// The model a dynamic resolver picked for the current step (eve's `#resolvedModelId`).
    resolved_model_id: Option<String>,
    /// The turn the resolved model belongs to (eve's `#modelTurnId`).
    model_turn_id: Option<String>,
    /// Calls whose section header exists (eve's `#subagentHeaders`).
    subagent_headers: BTreeSet<String>,
    /// Section call ids per subagent name, for ordinal subtitles (eve's `#subagentCallsByName`).
    subagent_calls_by_name: HashMap<String, Vec<String>>,
    /// Per-stream `tools`/`reasoning` overrides from the session options.
    stream_modes: (
        Option<TerminalPartDisplayMode>,
        Option<TerminalPartDisplayMode>,
    ),
    /// The last agent card committed (eve's `#agentHeaderBody`).
    agent_header_body: Option<String>,
    /// The last finished todo list committed, so a result event replaying the same list does
    /// not commit it twice (eve's `#todoCommittedSignature`).
    todo_committed_signature: Option<String>,
    /// Names and inputs of panel-routed (`todo`) calls, which own no transcript block.
    tool_names: HashMap<String, String>,
    /// See [`Self::tool_names`].
    tool_inputs: HashMap<String, adam_protocol::json::JsonValue>,
    /// When the submitted prompt started waiting on its stream (eve's `#turnIndicator` in its
    /// `waiting` state).
    turn_waiting_since: Option<i64>,
    /// Whether this renderer ever painted a live frame — the parting-line gate (eve's
    /// `#everInteractive`).
    ever_live: bool,
    /// Whether a full-screen view (the `/traces` viewer, an inherited subprocess) owns the
    /// alternate screen, so the transcript's live region must not paint over it.
    alt_screen: bool,
    /// Whether the open prompt was suspended so a server-initiated request can own input
    /// (eve's `suspendPromptForInput` rejecting the active reader).
    prompt_suspended: bool,
    /// Monotonically increasing, so an out-of-order update cannot overwrite a newer one (eve's
    /// `#updateSequence`).
    update_sequence: u64,
    /// The startup phase, which keeps preliminary connection diagnostics out of the startup
    /// presentation (eve's `#startupPhase`).
    startup_phase: Option<StartupPhase>,
    /// Call ids owned by a subagent section, whose parent-level row is suppressed (eve's
    /// `#childToolCallIds`).
    child_tool_call_ids: BTreeSet<String>,
    /// Subagent calls whose dispatch returned a background receipt: their sections stay live
    /// across parent turns (eve's `#backgroundSubagentCallIds`).
    background_subagent_call_ids: BTreeSet<String>,
    /// Typed native task owners persist across turn renderers, just like their tool blocks.
    task_calls: HashMap<String, adam_protocol::TaskCallLifecycle>,
    tool_turns: HashMap<String, String>,
    /// Subagent calls completed non-authoritatively (the child boundary arrived before
    /// `subagent.completed`): kept live until the authoritative completion (eve's
    /// `#provisionalSubagentCallIds`).
    provisional_subagent_call_ids: BTreeSet<String>,
    /// Base names of the agent's local subagents, from the last agent-header info, so a tool
    /// call that dispatches one presents as a delegation (eve's `#agentHeader?.info?.subagents.local`).
    local_subagent_names: BTreeSet<String>,
    /// Session-local knowledge of file contents, so a write tool's block can show a diff (eve's
    /// `#fileContents`).
    file_contents: crate::file_content_cache::FileContentCache,
    /// Which block id a tool call's row lives at, so it can be re-upserted on every lifecycle
    /// event (eve's `#parentToolBlockIds`).
    parent_tool_block_ids: HashMap<String, String>,
    /// A local dev build error held back until the next prompt dispatch (eve's
    /// `#delayedDevBuildError`).
    delayed_dev_build_error: Option<String>,
    /// The in-place dev rebuild status block still cycling, by id and summary (eve's
    /// `#devRebuild`).
    dev_rebuild: Option<(String, String)>,
    /// Numbers each rebuild cycle's block id (eve's `#devRebuildSequence`).
    dev_rebuild_sequence: u64,
    /// The status line's transient build segment (eve's `#devBuildStatus`), with the clock
    /// time it appears (a building status after a short delay) and the time it clears (a
    /// completed one after a few seconds) — eve's `#devBuildStatusVisible` + timer.
    dev_build_status: Option<DevBuildStatusState>,
    /// Until when the `logs: <mode>` hint shows on the status line (eve's `#logLevelHintActive`
    /// + `#logLevelHintTimer`).
    log_level_hint_until_ms: Option<i64>,
    /// Repaints owed after these delays (eve's `setTimeout(() => this.#paint(), ms)`), drained by
    /// the renderer handle, which owns the sleeper-driven wake-ups.
    pending_wakeups: Vec<i64>,
    /// The workspace-scoped project segment of the status line (eve's `#vercelStatus`).
    vercel_status: Option<VercelStatusSnapshot>,
    /// The remote deployment badge (eve's `#remoteConnection`).
    remote_connection: Option<RemoteConnectionSnapshot>,
    /// Whether the user interrupted the TUI (eve's `#interrupted`).
    interrupted: bool,
    /// The turn currently streaming (eve's `#activeTurnState`).
    turn: Option<RenderTurnState>,
    /// The turn's wall clock and summed token flow (eve's `#turnClock`).
    turn_clock: TurnClock,
    /// Keys pushed in by the key reader, drained by `read_prompt`.
    keys: std::collections::VecDeque<crate::stream_format::TerminalKey>,
    /// Whether a live key source is attached ([`TerminalRenderer::attach_input`]). With one, an
    /// empty queue means "wait for the next key"; without one (a scripted run that pushed its
    /// whole script up front) an empty queue means the source is exhausted.
    input_live: bool,
    /// Answers pushed in for an open question panel, drained by `ask`.
    answer: Option<Option<AgentTUIInputQuestionResponse>>,
    /// The waker for a task parked in `ask`, so `answer_question`/shutdown/interrupt can wake it
    /// the instant they have something for it to see, rather than polling on an interval (eve's
    /// `readInputQuestion` resolves a `Promise` the same way — only on a real event, never on a
    /// timeout).
    answer_waker: Option<std::task::Waker>,
}

/// What one streaming turn accumulates (eve's `RenderTurnState`).
#[derive(Debug, Default)]
struct RenderTurnState {
    /// Assistant text parts, keyed by part id.
    text: HashMap<String, String>,
    /// Reasoning parts, keyed by part id.
    reasoning: HashMap<String, String>,
    /// Whether the model is thinking or generating (eve's `modelActivity`).
    generating: bool,
    /// Tool calls still executing (eve's `runningTools`).
    running_tools: BTreeSet<String>,
    /// Calls announced by `tool-call-preparing` whose full call has not arrived yet.
    preparing: BTreeSet<String>,
    /// Every native tool call this turn announced, in arrival order (eve's `tools` keys).
    tool_ids: Vec<String>,
    /// Whether the turn was cancelled.
    cancelled: bool,
}

impl RenderTurnState {
    /// eve's `turnActivityLabel`.
    fn activity_label(&self) -> &'static str {
        if !self.running_tools.is_empty() {
            "Running"
        } else if self.generating {
            "Generating"
        } else {
            "Thinking"
        }
    }
}

/// Repaints the flow panel and commits flow lines on the renderer's behalf (the
/// [`crate::tui_prompter::FlowSink`] eve's renderer is to its own `setupFlow`).
struct RendererFlowSink {
    state: std::sync::Weak<Mutex<RendererState>>,
}

impl crate::tui_prompter::FlowSink for RendererFlowSink {
    fn changed(&self) {
        // A change reported while the renderer itself holds its lock is painted by that holder.
        if let Some(state) = self.state.upgrade()
            && let Some(mut state) = state.try_lock()
        {
            state.sync_working_status_clock();
            state.paint();
        }
    }

    fn commit(&self, tone: crate::setup_flow::LineTone, text: &str) {
        if let Some(state) = self.state.upgrade() {
            let mut state = state.lock();
            let title = match tone {
                crate::setup_flow::LineTone::Info => "info",
                crate::setup_flow::LineTone::Success => "success",
                crate::setup_flow::LineTone::Warning => "warning",
                crate::setup_flow::LineTone::Error => "error",
            };
            state.push_block(Block {
                kind: BlockKind::Flow,
                title: Some(title.to_string()),
                body: Some(text.to_string()),
                live: Some(false),
                ..Block::default()
            });
            state.paint();
        }
    }

    fn set_inherited(&self, inherited: bool) {
        let Some(state) = self.state.upgrade() else {
            return;
        };
        let mut state = state.lock();
        if inherited {
            if state.alt_screen {
                return;
            }
            state.alt_screen = true;
            let _ = state
                .screen
                .enter_alt_screen(crate::screen::AltScreenOptions::default());
        } else {
            if !state.alt_screen {
                return;
            }
            state.alt_screen = false;
            let _ = state.screen.leave_alt_screen();
            // The transcript comes back exactly as it was before the handoff, discarding
            // whatever the subprocess wrote (eve's `#live.reset(); #paint()`).
            state.paint();
        }
    }
}

/// Which captured stream a [`TerminalRenderer::capture_output`] chunk came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapturedOutputSource {
    /// The agent process's stdout.
    Stdout,
    /// The agent process's stderr.
    Stderr,
}

/// What [`TerminalRenderer::finish_startup_draft`] hands the runner (eve's
/// `finishStartupDraft()` result).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartupDraft {
    /// The unsent draft.
    pub draft: String,
    /// The messages queued while the agent started, joined as one prompt.
    pub queued_prompt: Option<String>,
}

/// The transcript renderer (eve's `TerminalRenderer`).
pub struct TerminalRenderer {
    state: Arc<Mutex<RendererState>>,
    /// The surface embedded setup flows ask their questions on (eve's `readonly setupFlow`).
    prompter: Arc<crate::tui_prompter::TuiPrompter>,
    /// The subagent section surface (eve's `readonly subagents`).
    subagents: Arc<RendererSubagents>,
    /// Signalled whenever the key queue or the input's liveness changes, waking a parked
    /// [`TerminalRenderer::next_key`].
    keys_ready: Arc<tokio::sync::Notify>,
}

impl std::fmt::Debug for TerminalRenderer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state.lock();
        f.debug_struct("TerminalRenderer")
            .field("blocks", &state.blocks.len())
            .field("committed", &state.transcript_blocks.len())
            .field("interactive", &state.interactive)
            .finish_non_exhaustive()
    }
}

impl TerminalRenderer {
    /// Builds a renderer over `options.screen`.
    #[must_use]
    pub fn new(options: TerminalRendererOptions) -> Self {
        let now = options.ambient.now_ms();
        let logs = options.display.logs;
        let clock = options.ambient.clock.clone();
        let subagent_mode = options.display.subagents;
        let state = Arc::new(Mutex::new(RendererState {
            screen: options.screen,
            theme: options.theme,
            display: options.display,
            ambient: options.ambient,
            render_markdown: options.render_markdown,
            logs,
            blocks: Vec::new(),
            block_index: HashMap::new(),
            committed_ids: BTreeSet::new(),
            transcript_blocks: Vec::new(),
            committed_transcript_rows: Vec::new(),
            last_committed: None,
            editor: LineState::default(),
            kill_ring: crate::line_editor::KillRing::new(),
            pending_command_echo: false,
            input_active: false,
            prompt_placeholder_active: true,
            has_user_message: false,
            history: PromptHistory::new(),
            typeahead: None,
            argument_typeahead: None,
            argument_catalogs: HashMap::new(),
            pending_argument_fetch: None,
            argument_suggestions: options.argument_suggestions,
            transient_panel: None,
            available_prompt_commands: options.available_prompt_commands,
            exit_armed: false,
            caret_visible: true,
            spinner_index: 0,
            activity_pulse_started_at_ms: now,
            todo_items: None,
            message_queue: MessageQueue::new(),
            setup_attention: None,
            question: None,
            open_approval: None,
            stream_draft: LineState::default(),
            arm_exit_on_next_prompt: false,
            cancel_requested_by_user: false,
            current_submitted_prompt: None,
            next_submitted_prompt_origin: None,
            setup_panel: None,
            flow: None,
            working_status_started: None,
            setup_question_title: None,
            startup_draft: false,
            startup_title: None,
            diagnostics: None,
            stdout_log_buffer: String::new(),
            stderr_log_buffer: String::new(),
            connection_auth_pending: 0,
            status: STATUS_PROCESSING.to_string(),
            streaming: false,
            session_id: None,
            exit_requested: false,
            interactive: true,
            shut_down: false,
            ever_live: false,
            turn_waiting_since: None,
            todo_committed_signature: None,
            agent_header_body: None,
            stream_modes: (None, None),
            tool_names: HashMap::new(),
            tool_inputs: HashMap::new(),
            subagent_headers: BTreeSet::new(),
            subagent_calls_by_name: HashMap::new(),
            agent_model: None,
            resolved_model_id: None,
            model_turn_id: None,
            alt_screen: false,
            prompt_suspended: false,
            update_sequence: 0,
            startup_phase: None,
            child_tool_call_ids: BTreeSet::new(),
            background_subagent_call_ids: BTreeSet::new(),
            task_calls: HashMap::new(),
            tool_turns: HashMap::new(),
            provisional_subagent_call_ids: BTreeSet::new(),
            local_subagent_names: BTreeSet::new(),
            file_contents: crate::file_content_cache::FileContentCache::new(),
            parent_tool_block_ids: HashMap::new(),
            delayed_dev_build_error: None,
            dev_rebuild: None,
            dev_rebuild_sequence: 0,
            dev_build_status: None,
            log_level_hint_until_ms: None,
            pending_wakeups: Vec::new(),
            vercel_status: None,
            remote_connection: None,
            interrupted: false,
            turn: None,
            turn_clock: TurnClock::new(clock),
            keys: std::collections::VecDeque::new(),
            input_live: false,
            answer: None,
            answer_waker: None,
        }));
        let prompter = Arc::new(crate::tui_prompter::TuiPrompter::default());
        state.lock().flow = Some(prompter.clone());
        prompter.set_sink(Arc::new(RendererFlowSink {
            state: Arc::downgrade(&state),
        }));
        Self {
            subagents: Arc::new(RendererSubagents {
                state: state.clone(),
                mode: subagent_mode,
            }),
            prompter,
            keys_ready: Arc::new(tokio::sync::Notify::new()),
            state,
        }
    }

    /// The active theme.
    #[must_use]
    pub fn theme(&self) -> Theme {
        self.state.lock().theme
    }

    /// The active display options.
    #[must_use]
    pub fn display(&self) -> TuiDisplayOptions {
        self.state.lock().display.clone()
    }

    /// Replaces the display options (`/loglevel`, `/model` context-size updates).
    pub fn set_display(&self, display: TuiDisplayOptions) {
        let mut state = self.state.lock();
        state.logs = display.logs;
        state.display = display;
        state.paint();
    }

    /// The terminal width in columns.
    #[must_use]
    pub fn width(&self) -> usize {
        self.state.lock().width()
    }

    /// The terminal height in rows.
    #[must_use]
    pub fn height(&self) -> usize {
        self.state.lock().height()
    }

    /// eve's `#pushBlock`: appends a block and repaints.
    pub fn push_block(&self, block: Block) {
        let mut state = self.state.lock();
        state.push_block(block);
        state.paint();
    }

    /// eve's `#upsertBlock`: replaces a keyed block in place, or appends it.
    pub fn upsert_block(&self, block: Block) {
        let mut state = self.state.lock();
        state.upsert_block(block);
        state.paint();
    }

    /// Advances the spinner one frame and returns it (eve's `#spinnerFrame` plus the ticker).
    pub fn tick_spinner(&self) -> &'static str {
        let mut state = self.state.lock();
        state.spinner_index = state.spinner_index.wrapping_add(1);
        state.theme.spinner_frame(state.spinner_index)
    }

    /// One firing of eve's `#tickTimer`: while a backgrounded or provisionally completed
    /// subagent still has a live row, advances the spinner and repaints; otherwise does nothing.
    ///
    /// adam has no internal `setInterval`; whoever drives the terminal calls this on eve's
    /// `tickMs` cadence for as long as it keeps returning `true` (eve's `#startTicker` /
    /// `#stopTicker` pair, which only clears the interval once
    /// `#hasLiveBackgroundActivity()` goes false). Returns whether it painted, so a caller
    /// driving its own loop knows when to stop calling it.
    pub fn tick_activity(&self) -> bool {
        let mut state = self.state.lock();
        if !state.has_live_background_activity() {
            return false;
        }
        state.spinner_index = state.spinner_index.wrapping_add(1);
        state.paint();
        true
    }

    /// Toggles the caret, as the blink timer does.
    pub fn toggle_caret(&self) {
        let mut state = self.state.lock();
        state.caret_visible = !state.caret_visible;
        state.paint();
    }

    /// Whether the prompt is currently accepting keys.
    #[must_use]
    pub fn input_active(&self) -> bool {
        self.state.lock().input_active
    }

    /// Opens the prompt with `draft` seeded, as `read_prompt` does before its first paint.
    ///
    /// Like eve's `readPrompt`, a draft typed during the turn carries into the prompt (an
    /// explicit `draft` wins over it), and queued messages the runner never drained — an
    /// interrupted or failed turn — fold back in ahead of it instead of vanishing. A pending-cancel
    /// interrupt arms the first Ctrl+C to exit.
    pub fn begin_prompt(&self, draft: Option<String>) {
        let mut state = self.state.lock();
        let undelivered = state.message_queue.restore_draft();
        let carried = draft.unwrap_or_else(|| state.stream_draft.text().to_string());
        let seeded = match undelivered {
            None => carried,
            Some(undelivered) if carried.is_empty() => undelivered,
            Some(undelivered) => format!("{undelivered}\n\n{carried}"),
        };
        state.prompt_suspended = false;
        state.commit_turn_stats();
        state.turn_waiting_since = None;
        state.stream_draft = LineState::default();
        state.editor = LineState::new(seeded);
        state.input_active = true;
        state.prompt_placeholder_active = true;
        state.exit_armed = state.arm_exit_on_next_prompt;
        state.arm_exit_on_next_prompt = false;
        state.refresh_typeahead();
        state.paint();
        drop(state);
        // A seeded initial draft (eve's `readPrompt({ initialDraft })`, e.g. right after `/help`
        // picks a typeahead-capable command) can itself need a catalog fetch that no key press
        // will trigger — `handle_key`'s wrapper only runs on the ones after this.
        self.spawn_argument_catalog_fetch();
    }

    /// eve's `beginStartupDraft`: an editable prompt before the agent is ready. Enter queues the
    /// draft (the queue panel shows it) instead of submitting; the startup card and the
    /// `Starting agent…` status paint until [`Self::finish_startup_draft`].
    pub fn begin_startup_draft(&self, initial_draft: Option<&str>, title: &str) {
        let mut state = self.state.lock();
        state.input_active = true;
        state.prompt_placeholder_active = true;
        state.startup_phase = Some(StartupPhase::Starting);
        state.startup_title = Some(title.to_string());
        state.editor = LineState::new(crate::stream_format::strip_prompt_control_characters(
            initial_draft.unwrap_or(""),
        ));
        state.startup_draft = true;
        state.paint();
    }

    /// eve's `finishStartupDraft`: hands the unsent draft and the queued prompt to the runner.
    pub fn finish_startup_draft(&self) -> StartupDraft {
        let mut state = self.state.lock();
        let draft = state.editor.text().to_string();
        let queued_prompt = state.message_queue.take_prompt();
        state.startup_draft = false;
        state.input_active = false;
        state.prompt_placeholder_active = false;
        state.editor = LineState::default();
        state.paint();
        StartupDraft {
            draft,
            queued_prompt,
        }
    }

    /// eve's `#startupConsumer`: one key while the startup draft owns input. Returns `false` when
    /// the key belongs to someone else (an open setup question).
    fn consume_startup_key(&self, key: &crate::stream_format::TerminalKey) -> bool {
        use crate::stream_format::TerminalKey;
        if !self.state.lock().startup_draft || self.prompter.has_open_question() {
            return false;
        }
        let trap = self.prompter.pending_interrupt();
        match key {
            TerminalKey::Escape if trap.is_some() => {
                self.prompter
                    .answer_interrupt(crate::setup_flow::SetupFlowInterrupt::Escape);
                return true;
            }
            TerminalKey::CtrlC if trap.is_some() => {
                self.state.lock().exit_requested = true;
                self.prompter
                    .answer_interrupt(crate::setup_flow::SetupFlowInterrupt::CtrlC);
                return true;
            }
            _ => {}
        }
        let mut state = self.state.lock();
        if let Some(edited) = crate::line_editor::apply_line_editor_key(
            &state.editor,
            key,
            crate::line_editor::LineEditorOptions { multiline: true },
        ) {
            state.editor = edited;
            state.caret_visible = true;
            state.paint();
            return true;
        }
        match key {
            TerminalKey::Enter if !state.editor.text().trim().is_empty() => {
                let text = state.editor.text().to_string();
                if state.message_queue.enqueue(text) {
                    state.editor = LineState::default();
                }
                state.paint();
            }
            TerminalKey::CtrlC => state.exit_requested = true,
            _ => {}
        }
        true
    }

    /// Attaches the per-process diagnostic recorder (eve's `diagnostics` option): captured
    /// output, sandbox lines and eve's own log records are appended to it, and its log records
    /// display through the stderr path until shutdown releases the subscription.
    pub fn set_diagnostics(&self, diagnostics: Arc<dyn crate::diagnostics::DevDiagnostics>) {
        let weak = Arc::downgrade(&self.state);
        diagnostics.subscribe_log_records(Arc::new(move |record| {
            let Some(state) = weak.upgrade() else {
                return;
            };
            let fields = record
                .fields
                .as_ref()
                .map(|fields| format!(" {fields}"))
                .unwrap_or_default();
            let mut state = state.lock();
            state.handle_captured_stderr(&format!(
                "[eve:{}] {}{fields}",
                record.namespace, record.message
            ));
            state.paint();
        }));
        self.state.lock().diagnostics = Some(diagnostics);
    }

    /// eve's `#handleForeignOutput`: one chunk of output captured from the agent process.
    /// Complete lines commit as log blocks (the display filter applies at render time, so
    /// `/loglevel` can reveal them later); a trailing partial line waits for its newline.
    pub fn capture_output(&self, source: CapturedOutputSource, text: &str) {
        let mut state = self.state.lock();
        let buffer = match source {
            CapturedOutputSource::Stdout => &mut state.stdout_log_buffer,
            CapturedOutputSource::Stderr => &mut state.stderr_log_buffer,
        };
        let combined = format!("{buffer}{text}");
        // A rebuild lifecycle line updates the in-place status before the watcher writes its
        // newline (eve's `parseDevRebuildLogLine(combined.trimEnd())` fast path).
        if source == CapturedOutputSource::Stdout
            && crate::dev_watcher_log::parse_dev_rebuild_log_line(combined.trim_end()).is_some()
        {
            buffer.clear();
            let content = combined.trim_end().to_string();
            if let Some(diagnostics) = &state.diagnostics {
                diagnostics.append(crate::diagnostics::DevDiagnosticEntry::new(
                    "stdout",
                    content.clone(),
                ));
            }
            state.handle_captured_stdout(&content);
            state.paint();
            drop(state);
            self.schedule_wakeups();
            return;
        }
        let Some(last_newline) = combined.rfind('\n') else {
            *buffer = combined;
            return;
        };
        *buffer = combined[last_newline + 1..].to_string();
        let content = crate::terminal_text::strip_ansi(&combined[..last_newline])
            .trim_end()
            .to_string();
        if content.trim().is_empty() {
            return;
        }
        let source_name = match source {
            CapturedOutputSource::Stdout => "stdout",
            CapturedOutputSource::Stderr => "stderr",
        };
        if let Some(diagnostics) = &state.diagnostics {
            diagnostics.append(crate::diagnostics::DevDiagnosticEntry::new(
                source_name,
                content.clone(),
            ));
        }
        match source {
            CapturedOutputSource::Stdout => state.handle_captured_stdout(&content),
            CapturedOutputSource::Stderr => state.handle_captured_stderr(&content),
        }
        state.paint();
        drop(state);
        self.schedule_wakeups();
    }

    /// Closes the prompt, as `read_prompt` does once a draft is submitted.
    pub fn end_prompt(&self) {
        let mut state = self.state.lock();
        state.input_active = false;
        state.prompt_suspended = false;
        state.typeahead = None;
        state.paint();
    }

    /// The prompt's current draft.
    #[must_use]
    pub fn draft(&self) -> String {
        self.state.lock().editor.text().to_string()
    }

    /// The whole visible transcript, for tests and for the scripted scenarios.
    #[must_use]
    pub fn committed_rows(&self) -> Vec<Line<'static>> {
        self.state.lock().committed_transcript_rows.clone()
    }

    /// Pushes one decoded key in from the key reader (or a scripted scenario).
    ///
    /// eve's renderer owns the stdin listener; adam's takes keys from whoever drives it, so the
    /// same renderer serves a real terminal and a scripted run without a second code path. The
    /// queue is eve's `#keyBuffer`: keys land here whether or not anything is reading yet, and the
    /// next reader — the prompt editor or the setup pump, whichever is active — drains them.
    pub fn push_key(&self, key: crate::stream_format::TerminalKey) {
        if self.consume_startup_key(&key) {
            return;
        }
        self.state.lock().keys.push_back(key);
        self.keys_ready.notify_waiters();
    }

    /// Marks a live key source as attached: from now on an empty queue makes readers wait for
    /// the next key instead of treating the source as exhausted. [`Self::attach_input`] calls
    /// this; a driver pushing keys from its own reader can call it directly.
    pub fn open_input(&self) {
        self.state.lock().input_live = true;
        self.keys_ready.notify_waiters();
    }

    /// Detaches the live key source (it hit end of input): readers drain what is queued and then
    /// see the source as exhausted.
    pub fn close_input(&self) {
        self.state.lock().input_live = false;
        self.keys_ready.notify_waiters();
    }

    /// Feeds a terminal event source into the renderer until it ends — eve's
    /// `#input.on("data", #feedRaw)`.
    ///
    /// Every decoded key and bracketed paste is queued with [`Self::push_key`], where whichever
    /// reader is active takes it: `read_prompt`'s editor while the prompt is open, or the setup
    /// pump while a dispatched `/login`, `/add`, `/deploy`, `/model` or the onboarding wizard has
    /// a question parked. Resizes repaint at the new width. Key releases (reported only by
    /// terminals with the kitty protocol enabled) are skipped so one press is one key. The
    /// source is marked live for as long as this future runs; when the stream ends, errors, or
    /// the renderer shuts down, input is closed so parked readers settle instead of hanging.
    pub async fn attach_input(&self, mut events: crate::terminal_input::TerminalEventStream) {
        use futures::StreamExt;
        self.open_input();
        loop {
            if self.state.lock().shut_down {
                break;
            }
            let Some(event) = events.next().await else {
                break;
            };
            match event {
                Ok(crossterm::event::Event::Key(key)) => {
                    if key.kind == crossterm::event::KeyEventKind::Release {
                        continue;
                    }
                    self.push_key(crate::stream_format::terminal_key_from_event(key));
                }
                Ok(crossterm::event::Event::Paste(text)) => {
                    self.push_key(crate::stream_format::terminal_key_from_paste(&text));
                }
                Ok(crossterm::event::Event::Resize(columns, rows)) => self.resize(columns, rows),
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%error, "terminal input failed; detaching the key reader");
                    break;
                }
            }
        }
        self.close_input();
    }

    /// Resizes the screen and reflows what is on it (eve's `#onResize`).
    ///
    /// A height-only change repaints the live region, exactly as eve's handler does. A width
    /// change also reflows the committed transcript: every committed block is re-rendered at the
    /// new width and the screen is cleared and reprinted, through eve's own
    /// `#rebuildCommittedTranscript` and `#replayTranscript` path (the one `/loglevel` takes).
    /// Repainting only the live region would leave scrollback wrapped for the old width, and the
    /// rows the terminal re-wrapped under the old live region would no longer match its tracked
    /// height, stranding ghost rows above the new frame.
    pub fn resize(&self, columns: u16, rows: u16) {
        let mut state = self.state.lock();
        let (previous_columns, _) = state.screen.size();
        state.screen.set_size((columns, rows));
        if previous_columns != columns && !state.shut_down {
            state.replay_transcript();
        } else {
            state.paint();
        }
    }

    /// Takes the next queued key, waiting for one while a live source is attached.
    ///
    /// eve's readers `await` the next decoded key with no idle timeout; this does the same. It
    /// returns `None` only once no key can come: the renderer shut down or an exit was requested,
    /// or no live source is attached and the queue is empty (a scripted run drained its script).
    async fn next_key(&self) -> Option<crate::stream_format::TerminalKey> {
        loop {
            // Register interest before checking the queue, so a key pushed between the check and
            // the await still wakes this reader.
            let notified = self.keys_ready.notified();
            futures::pin_mut!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock();
                // A suspended prompt gives up input: its reader stops here and the keys stay
                // queued for the request that suspended it.
                if state.prompt_suspended {
                    return None;
                }
                if let Some(key) = state.keys.pop_front() {
                    // eve's `#dispatchKey`: every key passes through here before whichever
                    // consumer is currently reading sees it, so a controller-owned key (a
                    // repaint, a menu move) ends an in-progress yank-pop cycle exactly as it
                    // would if the line editor itself had consumed it.
                    state.kill_ring.interrupt_yank(&key);
                    return Some(key);
                }
                if state.shut_down || state.exit_requested || !state.input_live {
                    return None;
                }
            }
            notified.await;
        }
    }

    /// Arms the turn clock and echoes the submitted prompt (eve's `#startWorking`).
    fn begin_turn(&self, submitted_prompt: Option<String>) {
        let mut state = self.state.lock();
        state.input_active = false;
        state.streaming = true;
        // Stream event ids are stable only within one streamed turn. A fresh pass — the next
        // prompt, or the next `render_stream` continuing the same one after a result the
        // previous pass didn't have yet — must not have its blocks suppressed by ids an earlier
        // pass already committed (eve's `renderStream` clearing `#committedIds`).
        state.committed_ids.clear();
        state.turn = Some(RenderTurnState::default());
        // eve arms the clock when a prompt is submitted; a continuation pass of the same turn
        // (a question answer, an authorization callback) keeps the running clock.
        if submitted_prompt.is_some() && !state.turn_clock.armed() {
            state.turn_clock.arm();
        }
        state.activity_pulse_started_at_ms = state.ambient.now_ms();
        state.status = STATUS_PROCESSING.to_string();
        // Per-stream key state (eve's `renderStream` preamble): a fresh stream has not been
        // interrupted or cancelled by its own keys yet, and remembers its prompt so a cancel it
        // did not ask for can hand the prompt back.
        state.interrupted = false;
        state.cancel_requested_by_user = false;
        state.current_submitted_prompt = submitted_prompt.clone();
        if submitted_prompt.is_some()
            && let Some(diagnostics) = &state.diagnostics
        {
            diagnostics.record_prompt();
        }
        state.message_queue.begin_turn();
        let origin = state.next_submitted_prompt_origin.take();
        if let Some(prompt) = submitted_prompt {
            state.has_user_message = true;
            state.push_block(Block {
                kind: BlockKind::User,
                body: Some(prompt),
                live: Some(false),
                prompt_origin: origin,
                ..Block::default()
            });
        }
        state.paint();
    }

    /// Folds one stream event into the transcript (eve's `#applyStreamEvent`).
    fn apply_stream_event(&self, event: &AgentTUIStreamEvent) {
        let mut state = self.state.lock();
        state.apply_stream_event(event);
        state.paint();
    }

    /// Settles the turn and renders the end-of-turn coda (eve's `#finishTurn`).
    fn settle_turn(&self, continue_session: bool) {
        let mut state = self.state.lock();
        let cancelled = state.turn.as_ref().is_some_and(|turn| turn.cancelled);
        let interrupted = state.interrupted;
        // eve's `#finalizeAllBlocks`: the blocks the turn left open settle with it (scrollback
        // cannot be corrected later) — except a call still awaiting its approval decision or
        // result, and a pending authorization, which stay live past this stream boundary so the
        // resumed stream's update replaces the same block. An interrupted or cancelled turn gets
        // no further updates for its in-flight calls, so those settle as interrupted instead
        // (eve's `#settleCurrentTurnToolBlocks`), rather than wedging the settled prefix.
        state.sweep_preparing_tool_blocks();
        state.finalize_blocks(interrupted || cancelled);
        if let Some(diagnostics) = &state.diagnostics {
            diagnostics.report_stats();
        }
        state.streaming = false;
        state.turn_waiting_since = None;
        state.turn = None;
        // eve's `#status = completedTurnStatus(...)`: the dot-led row names how the turn ended.
        state.status = completed_turn_status(interrupted, cancelled, continue_session).to_string();
        state.paint();
    }

    /// Feeds one decoded key to the prompt, returning a submitted draft when Enter settles one.
    ///
    /// This is eve's `#handleKey` for the idle prompt: the line editor owns what it owns, the
    /// typeahead intercepts its navigation keys, and everything else is a controller key.
    pub fn handle_key(&self, key: &crate::stream_format::TerminalKey) -> PromptKeyOutcome {
        let mut state = self.state.lock();
        let outcome = state.handle_key(key);
        state.paint();
        drop(state);
        self.schedule_wakeups();
        self.spawn_argument_catalog_fetch();
        outcome
    }

    /// Fetches the argument catalog [`RendererState::sync_argument_typeahead`] just discovered it
    /// needs, if any (eve's fetch-once-per-command-name half of `#syncTypeahead`). Spawning lives
    /// on the outer renderer because it needs a lockable handle to feed the result back and a
    /// runtime to spawn onto — neither of which `RendererState`'s own `&mut self` methods have.
    fn spawn_argument_catalog_fetch(&self) {
        let (command, fetch) = {
            let mut state = self.state.lock();
            let Some(command) = state.pending_argument_fetch.take() else {
                return;
            };
            let Some(fetch) = state.argument_suggestions.clone() else {
                return;
            };
            (command, fetch)
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let state = Arc::downgrade(&self.state);
        runtime.spawn(async move {
            let suggestions = fetch(&command).await;
            let Some(state) = state.upgrade() else {
                return;
            };
            let mut state = state.lock();
            state
                .argument_catalogs
                .insert(command, ArgumentCatalogState::Ready(suggestions));
            // The draft may have kept typing while the fetch was in flight; eve re-syncs against
            // the input text once it resolves so the now-ready catalog applies immediately.
            if state.input_active {
                state.refresh_typeahead();
            }
            state.paint();
        });
    }

    /// Repaints now, as eve's timers do when a transient status-line segment (the Ctrl+L hint,
    /// a dev build status) appears or expires.
    pub fn repaint(&self) {
        self.state.lock().paint();
    }

    /// Arms the repaints the state owes (eve's `setTimeout(() => this.#paint(), ms)`): each wakes
    /// on the injected sleeper and repaints, so a clock-deadline segment shows or clears on time.
    /// Outside a tokio runtime there is nothing to arm; the next paint catches up.
    fn schedule_wakeups(&self) {
        let (delays, sleeper) = {
            let mut state = self.state.lock();
            (
                std::mem::take(&mut state.pending_wakeups),
                state.ambient.sleeper.clone(),
            )
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        for delay in delays {
            let state = Arc::downgrade(&self.state);
            let sleeper = sleeper.clone();
            runtime.spawn(async move {
                let delay = std::time::Duration::from_millis(u64::try_from(delay).unwrap_or(0));
                sleeper.sleep(delay).await;
                if let Some(state) = state.upgrade() {
                    state.lock().paint();
                }
            });
        }
    }

    /// Paints (or clears) the active setup-flow question in the footer.
    fn set_setup_panel(&self, panel: Option<(String, Vec<Line<'static>>)>) {
        let mut state = self.state.lock();
        let (title, lines) = panel.unzip();
        state.setup_question_title = title;
        state.setup_panel = lines;
        state.paint();
    }

    /// Reads keys for as long as this future is polled, answering whichever setup-flow question
    /// `self.prompter` has parked — the paint/key-dispatch path `terminal_renderer.rs` was
    /// missing for `/login`, `/add`, `/deploy`, `/model` and the onboarding wizard.
    ///
    /// One [`crate::setup_flow_pump::PendingSetup`] is live at a time, matching
    /// `crate::tui_prompter::TuiPrompter`'s `Open` enum (only one question is ever parked at
    /// once): each iteration snapshots the pending question if none is tracked yet, paints it,
    /// waits for a key, and applies it — either updating the tracked state or resolving the
    /// question through the matching `answer_*` call. Between questions (`set_status`'s working
    /// gap) an armed [`crate::setup_flow::SetupFlowRenderer::wait_for_interrupt`] trap still
    /// takes Ctrl+C/Esc; any other key pressed while nothing is parked is held in
    /// `buffered_keys` for the next question that parks, rather than dropped — eve's readline
    /// stream buffers keystrokes at the OS/stream level for a listener that has not yet attached;
    /// this queue is this poll-based renderer's equivalent. The queue is only drained once a
    /// question is actually parked (never replayed into an empty gap), so a command that parks no
    /// question at all still just awaits fresh keys, with no busy-loop.
    ///
    /// Every wait here is a real await on the key source, never an idle timeout: with a live
    /// source attached ([`Self::attach_input`]) the pump keeps reading for as long as the
    /// dispatch it is raced against runs, exactly as eve's question consumer stays installed until
    /// its promise settles. While idle between questions it also wakes when one parks
    /// ([`crate::tui_prompter::TuiPrompter::question_opened`]), so the panel is painted before
    /// the user presses anything.
    ///
    /// A provider key check (eve's `validating` phase) runs concurrently with the key stream:
    /// while its future is in flight each iteration waits on whichever of the next key or the
    /// check finishes first, so the panel keeps repainting and Esc still reaches the picker. The
    /// future is dropped — eve's `AbortController.abort()` — as soon as the tracked question is
    /// no longer `validating`, so a cleared or torn-down field never sees a stale outcome.
    async fn run_setup_pump(&self) {
        let mut current: Option<crate::setup_flow_pump::PendingSetup> = None;
        let mut validation: Option<crate::provider_picker::ProviderKeyValidationFuture> = None;
        let mut search_load: Option<
            std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Vec<crate::setup_flow::SearchActionResult>>
                        + Send,
                >,
            >,
        > = None;
        let mut buffered_keys: std::collections::VecDeque<crate::stream_format::TerminalKey> =
            std::collections::VecDeque::new();
        loop {
            if current.is_none() {
                current = crate::setup_flow_pump::PendingSetup::from_prompter(&self.prompter);
            }
            if !current
                .as_ref()
                .is_some_and(crate::setup_flow_pump::PendingSetup::is_validating)
            {
                validation = None;
            }
            if !current
                .as_ref()
                .is_some_and(crate::setup_flow_pump::PendingSetup::is_search_loading)
            {
                search_load = None;
            }
            let theme = self.theme();
            let width = self.state.lock().width();
            let spinner_frame = theme.spinner_frame(self.state.lock().spinner_index);
            match &current {
                Some(pending) => self.set_setup_panel(Some((
                    pending.question_title(),
                    pending.render(&theme, width, spinner_frame),
                ))),
                None => self.set_setup_panel(None),
            }
            let key = if current.is_some()
                && let Some(key) = buffered_keys.pop_front()
            {
                key
            } else if let Some(check) = validation.as_mut() {
                let next_key = self.next_key();
                futures::pin_mut!(next_key);
                match futures::future::select(check, next_key).await {
                    futures::future::Either::Left((outcome, _)) => {
                        validation = None;
                        current = current.take().and_then(|pending| {
                            self.apply_setup_outcome(
                                pending.apply_validation(outcome),
                                &mut validation,
                                &mut search_load,
                            )
                        });
                        continue;
                    }
                    futures::future::Either::Right((Some(key), _)) => key,
                    futures::future::Either::Right((None, check)) => {
                        // The key source is exhausted but the check is still running: let it
                        // finish (it may settle the question) before parking below.
                        let outcome = check.await;
                        validation = None;
                        current = current.take().and_then(|pending| {
                            self.apply_setup_outcome(
                                pending.apply_validation(outcome),
                                &mut validation,
                                &mut search_load,
                            )
                        });
                        continue;
                    }
                }
            } else if let Some(load) = search_load.as_mut() {
                let next_key = self.next_key();
                futures::pin_mut!(next_key);
                match futures::future::select(load, next_key).await {
                    futures::future::Either::Left((results, _)) => {
                        search_load = None;
                        current = current.take().and_then(|pending| {
                            self.apply_setup_outcome(
                                pending.apply_search_load(results),
                                &mut validation,
                                &mut search_load,
                            )
                        });
                        continue;
                    }
                    futures::future::Either::Right((Some(key), _)) => key,
                    futures::future::Either::Right((None, load)) => {
                        // The key source is exhausted but the load is still running: let it
                        // finish (it may settle the question) before parking below.
                        let results = load.await;
                        search_load = None;
                        current = current.take().and_then(|pending| {
                            self.apply_setup_outcome(
                                pending.apply_search_load(results),
                                &mut validation,
                                &mut search_load,
                            )
                        });
                        continue;
                    }
                }
            } else {
                let next = if current.is_none() {
                    // Idle between questions: wait for whichever comes first, a key or a question
                    // parking. Without the second arm a question that parks while the user is
                    // not typing would stay unpainted until some unrelated key arrived. Dropping
                    // the key future on that arm loses nothing — it only dequeues when it
                    // resolves.
                    let next_key = self.next_key();
                    let opened = self.prompter.question_opened();
                    futures::pin_mut!(next_key);
                    futures::pin_mut!(opened);
                    match futures::future::select(next_key, opened).await {
                        futures::future::Either::Left((next, _)) => next,
                        futures::future::Either::Right(((), _)) => continue,
                    }
                } else {
                    self.next_key().await
                };
                let Some(key) = next else {
                    // The key source is exhausted (a scripted run drained its script, or the
                    // renderer shut down): nothing left will answer a parked question, but the
                    // racing bridge call may not touch the setup flow at all (most commands
                    // don't), so this must not look like a resolved question to the caller —
                    // the future stays pending until the dispatch it was raced against wins. A
                    // question that is still parked stays painted (it is still open, as a
                    // scripted scenario's final frame should show). With none parked the panel
                    // is cleared, and the pump waits for the next question to park so it is
                    // painted and handed any keys buffered for it.
                    if current.is_none() {
                        self.set_setup_panel(None);
                        self.prompter.question_opened().await;
                        continue;
                    }
                    std::future::pending::<()>().await;
                    unreachable!("pending future never resolves");
                };
                key
            };
            current = match current.take() {
                Some(pending) => self.apply_setup_outcome(
                    pending.apply_key(&key),
                    &mut validation,
                    &mut search_load,
                ),
                None => {
                    if let Some(interruptible) = self.prompter.pending_interrupt()
                        && matches!(
                            key,
                            crate::stream_format::TerminalKey::CtrlC
                                | crate::stream_format::TerminalKey::Escape
                        )
                    {
                        let interrupt = match key {
                            crate::stream_format::TerminalKey::CtrlC => {
                                crate::setup_flow::SetupFlowInterrupt::CtrlC
                            }
                            _ => crate::setup_flow::SetupFlowInterrupt::Escape,
                        };
                        if interruptible || matches!(key, crate::stream_format::TerminalKey::CtrlC)
                        {
                            self.prompter.answer_interrupt(interrupt);
                        }
                    } else {
                        buffered_keys.push_back(key);
                    }
                    None
                }
            };
        }
    }

    /// Acts on one transition of a live setup question — answering `self.prompter`, or arming
    /// `validation`/`search_load` with a freshly started check or load — and returns the next
    /// tracked state (`None` once the question resolved).
    fn apply_setup_outcome(
        &self,
        outcome: crate::setup_flow_pump::PumpKeyOutcome,
        validation: &mut Option<crate::provider_picker::ProviderKeyValidationFuture>,
        search_load: &mut Option<
            std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Vec<crate::setup_flow::SearchActionResult>>
                        + Send,
                >,
            >,
        >,
    ) -> Option<crate::setup_flow_pump::PendingSetup> {
        use crate::setup_flow_pump::PumpKeyOutcome;
        match outcome {
            PumpKeyOutcome::Update(pending) | PumpKeyOutcome::Ignored(pending) => Some(pending),
            PumpKeyOutcome::Validate {
                pending,
                validation: check,
            } => {
                *validation = Some(check);
                Some(pending)
            }
            PumpKeyOutcome::LoadSearch { pending, load } => {
                *search_load = Some(load);
                Some(pending)
            }
            PumpKeyOutcome::AnswerSelect(result) => {
                self.prompter.answer_select(result);
                None
            }
            PumpKeyOutcome::AnswerEditableSelect(result) => {
                self.prompter.answer_editable_select(result);
                None
            }
            PumpKeyOutcome::AnswerProviderPicker(result) => {
                self.prompter.answer_provider_picker(result);
                None
            }
            PumpKeyOutcome::AnswerModelPicker(result) => {
                self.prompter.answer_model_picker(result);
                None
            }
            PumpKeyOutcome::AnswerText(result) => {
                self.prompter.answer_text(result);
                None
            }
            PumpKeyOutcome::AnswerAcknowledge => {
                self.prompter.answer_acknowledge();
                None
            }
            PumpKeyOutcome::AnswerChoice(result) => {
                self.prompter.answer_choice(result);
                None
            }
        }
    }
}

/// What one key did to the prompt (eve's `#handleKey` return contract, made explicit).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PromptKeyOutcome {
    /// The key was consumed; the prompt stays open.
    Consumed,
    /// Enter settled this draft.
    Submitted(String),
    /// The user asked to exit (Ctrl+C twice, or Ctrl+D on an empty prompt).
    Exit,
    /// The key belongs to no one here.
    Ignored,
}

/// eve's `devBuildProgressDelayMs`: a rebuild shows on the status line only once it has run
/// this long.
const DEV_BUILD_PROGRESS_DELAY_MS: i64 = 250;
/// eve's `devBuildLoadedStatusMs`: how long a completed rebuild stays on the status line.
const DEV_BUILD_LOADED_STATUS_MS: i64 = 4_000;

/// A dev build status segment and its timing on the renderer's clock.
#[derive(Clone, Debug)]
struct DevBuildStatusState {
    status: crate::status_line::DevBuildStatus,
    /// When it starts showing.
    visible_from_ms: i64,
    /// When it clears, for a completed build.
    clears_at_ms: Option<i64>,
}

impl RendererState {
    fn width(&self) -> usize {
        usize::from(self.screen.size().0.max(1))
    }

    fn height(&self) -> usize {
        usize::from(self.screen.size().1.max(1))
    }

    /// eve's `#pushBlock`: any block other than the active dev rebuild status settles that
    /// status first — the in-place cycle only runs while rebuild updates are the newest content.
    fn push_block(&mut self, mut block: Block) {
        if let Some(id) = &block.id
            && self.committed_ids.contains(id)
        {
            return;
        }
        if block.id.as_deref() != self.dev_rebuild.as_ref().map(|(id, _)| id.as_str()) {
            self.settle_dev_rebuild_status();
        }
        self.update_sequence += 1;
        block.update_seq = Some(self.update_sequence);
        self.insert_new_block(block);
    }

    /// eve's `#applyTodoToolCall`: the whole list arrives with every call, so the panel is
    /// replaced wholesale; once every item settles the finished list commits (once per content)
    /// and the panel clears.
    fn apply_todo_items(&mut self, items: Vec<TodoPanelItem>) {
        if !items.is_empty() && crate::todo_panel::all_todo_items_settled(&items) {
            let signature = format!("{items:?}");
            if self.todo_committed_signature.as_deref() != Some(signature.as_str()) {
                self.todo_committed_signature = Some(signature);
                let width = self.width();
                let body = crate::todo_panel::render_finished_todo_rows(&items, width, &self.theme)
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("\n");
                self.push_block(Block {
                    kind: BlockKind::TodoList,
                    body: Some(body),
                    live: Some(false),
                    ..Block::default()
                });
            }
            self.todo_items = None;
        } else {
            self.todo_items = (!items.is_empty()).then_some(items);
            self.todo_committed_signature = None;
        }
    }

    /// The stream's `tools` display mode: the per-stream option, else the renderer's (eve's
    /// `displayModes.tools`).
    fn tools_mode(&self) -> TerminalPartDisplayMode {
        self.stream_modes.0.unwrap_or(self.display.tools)
    }

    /// The stream's `reasoning` display mode (eve's `displayModes.reasoning`).
    fn reasoning_mode(&self) -> TerminalPartDisplayMode {
        self.stream_modes.1.unwrap_or(self.display.reasoning)
    }

    /// eve's `#startWorking`: the turn indicator goes `waiting` and the pulse restarts.
    fn start_working(&mut self) {
        let now = self.ambient.now_ms();
        self.activity_pulse_started_at_ms = now;
        self.turn_waiting_since = Some(now);
    }

    /// eve's `#sweepPreparingToolBlocks`: a call still `preparing` at a step boundary (or at
    /// teardown) never parsed — the model retries under a fresh id — so its placeholder must
    /// not commit as a `Search …` ghost.
    fn sweep_preparing_tool_blocks(&mut self) {
        let Some(turn) = self.turn.as_mut() else {
            return;
        };
        let ghosts: Vec<String> = std::mem::take(&mut turn.preparing).into_iter().collect();
        if ghosts.is_empty() {
            return;
        }
        let ids: BTreeSet<String> = ghosts.iter().map(|id| format!("tool:{id}")).collect();
        self.blocks
            .retain(|block| block.id.as_ref().is_none_or(|id| !ids.contains(id)));
        self.reindex();
    }

    /// eve's `#clearConversationState`: what dies with a server-side conversation context.
    fn clear_conversation_state(&mut self) {
        self.resolved_model_id = None;
        self.model_turn_id = None;
        self.child_tool_call_ids.clear();
        self.parent_tool_block_ids.clear();
        self.subagent_headers.clear();
        self.background_subagent_call_ids.clear();
        self.task_calls.clear();
        self.tool_turns.clear();
        self.provisional_subagent_call_ids.clear();
        self.subagent_calls_by_name.clear();
        self.todo_items = None;
        self.todo_committed_signature = None;
        self.message_queue.reset();
        self.next_submitted_prompt_origin = None;
        self.file_contents.clear();
        self.turn_clock.reset();
    }

    /// eve's `#commitTurnStats`: settles the armed turn clock and commits the coda when control
    /// returns to the prompt (or a session boundary cuts the turn off). Consuming the armed
    /// timestamp here, not at stream end, spans multi-pass turns with one coda.
    fn commit_turn_stats(&mut self) {
        let Some(settled) = self.turn_clock.settle() else {
            return;
        };
        let Some(body) = turn_stats_body(&settled, &self.theme) else {
            return;
        };
        self.push_block(Block {
            kind: BlockKind::TurnStats,
            body: Some(body),
            live: Some(false),
            ..Block::default()
        });
    }

    /// eve's `#hasLiveBackgroundActivity`: whether a backgrounded or provisionally completed
    /// subagent still has a live row, so the activity ticker has something to animate.
    fn has_live_background_activity(&self) -> bool {
        self.blocks.iter().any(|block| {
            block.live == Some(true)
                && block.subagent_call_id.as_ref().is_some_and(|call_id| {
                    self.background_subagent_call_ids.contains(call_id)
                        || self.provisional_subagent_call_ids.contains(call_id)
                })
        })
    }

    /// eve's `#pushCommandEcho`: echoes a slash-command invocation live and pulsing until its own
    /// outcome settles it. Settles a still-pending echo first (with no summary) — eve's own
    /// model tolerates a second invocation starting before the first settled.
    fn push_command_echo(&mut self, body: String) {
        if self.pending_command_echo {
            self.settle_command_echo(None);
        }
        self.pending_command_echo = true;
        self.push_block(Block {
            kind: BlockKind::Command,
            id: Some(COMMAND_ECHO_BLOCK_ID.to_string()),
            body: Some(body),
            live: Some(true),
            ..Block::default()
        });
    }

    /// eve's `#settleCommandEcho`: marks the pending echo settled, painting `summary` as its
    /// `result` when given. Returns whether one was pending.
    fn settle_command_echo(&mut self, summary: Option<String>) -> bool {
        if !self.pending_command_echo {
            return false;
        }
        self.pending_command_echo = false;
        let Some(&index) = self.block_index.get(COMMAND_ECHO_BLOCK_ID) else {
            return false;
        };
        if let Some(block) = self.blocks.get_mut(index) {
            block.live = Some(false);
            block.status = Some(ToolStatus::Done);
            if let Some(summary) = summary {
                block.result = Some(strip_terminal_controls(&summary));
            }
        }
        true
    }

    /// eve's `#removePendingCommandEcho`: drops the pending echo entirely, as if it were never
    /// typed (a dismissed transient drawer's own invocation).
    fn remove_pending_command_echo(&mut self) -> bool {
        if !self.pending_command_echo {
            return false;
        }
        self.pending_command_echo = false;
        if let Some(index) = self.block_index.remove(COMMAND_ECHO_BLOCK_ID)
            && index < self.blocks.len()
        {
            self.blocks.remove(index);
            self.reindex();
        }
        true
    }

    /// eve's `#closeTransientPanel`: closes whichever drawer is open and dismisses the command
    /// echo that opened it (the command settles only through its own drawer, never through a
    /// later, unrelated `finish_command`).
    fn close_transient_panel(&mut self) {
        self.transient_panel = None;
        self.remove_pending_command_echo();
    }

    /// The open drawer's rows, framed by [`crate::flow_drawer::render_transient_drawer`], or
    /// `None` when none is open (eve's `#transientPanel(width)`).
    fn transient_panel_rows(&self, width: usize) -> Option<Vec<Line<'static>>> {
        let visible = self.height().saturating_sub(7).max(1);
        match self.transient_panel.as_ref()? {
            TransientPanel::Choose(state) => {
                let rows =
                    crate::command_typeahead::render_command_suggestions(state, &self.theme, width);
                let count = rows.len();
                let start = (state.selected_index as isize - visible as isize + 1)
                    .max(0)
                    .min((count as isize - visible as isize).max(0))
                    as usize;
                let end = (start + visible).min(count);
                Some(crate::flow_drawer::render_transient_drawer(
                    &rows[start..end],
                    &["↑/↓ move · Enter select · Esc close"],
                    &self.theme,
                    width,
                ))
            }
            TransientPanel::Info { text, scroll } => {
                let rows = info_panel_rows(text, width);
                let scroll = (*scroll).min(rows.len().saturating_sub(visible));
                let end = (scroll + visible).min(rows.len());
                let hint = if rows.len() > visible {
                    "↑/↓ scroll · Esc close"
                } else {
                    "Esc to close"
                };
                Some(crate::flow_drawer::render_transient_drawer(
                    &rows[scroll..end],
                    &[hint],
                    &self.theme,
                    width,
                ))
            }
        }
    }

    /// eve's `#pushBlock` placement: a new block lands ahead of any background subagent cohort,
    /// which stays at the live edge so it cannot hold settled turns in the commit queue.
    fn insert_new_block(&mut self, block: Block) {
        let is_background_child = block
            .subagent_call_id
            .as_ref()
            .is_some_and(|call_id| self.background_subagent_call_ids.contains(call_id));
        let background_index = if is_background_child {
            None
        } else {
            self.blocks.iter().position(|candidate| {
                candidate
                    .subagent_call_id
                    .as_ref()
                    .is_some_and(|call_id| self.background_subagent_call_ids.contains(call_id))
            })
        };
        match background_index {
            Some(index) => {
                self.blocks.insert(index, block);
                self.reindex();
            }
            None => {
                if let Some(id) = &block.id {
                    self.block_index.insert(id.clone(), self.blocks.len());
                }
                self.blocks.push(block);
            }
        }
    }

    /// eve's `#upsertSubagentBlock`: a new child is inserted beside the rest of its call's
    /// cohort instead of at the transcript's live edge, so background children emitting after
    /// later parent turns cannot split their section.
    fn upsert_subagent_block(&mut self, mut block: Block) {
        let Some(id) = block.id.clone() else {
            self.push_block(block);
            return;
        };
        if self.committed_ids.contains(&id) {
            return;
        }
        self.update_sequence += 1;
        block.update_seq = Some(self.update_sequence);
        if let Some(index) = self.block_index.get(&id).copied()
            && index < self.blocks.len()
        {
            self.blocks[index] = block;
            return;
        }
        let Some(call_id) = block.subagent_call_id.clone() else {
            self.insert_new_block(block);
            return;
        };
        let anchor = self
            .blocks
            .iter()
            .rposition(|candidate| candidate.subagent_call_id.as_deref() == Some(call_id.as_str()));
        let at = anchor.map_or(self.blocks.len(), |anchor| anchor + 1);
        self.blocks.insert(at, block);
        self.reindex();
    }

    /// eve's `#ensureSubagentHeader`: opens a call's section once. Parallel calls to the same
    /// subagent get ordinal subtitles (`#1`, `#2`); the first gains its `#1` retroactively.
    fn ensure_subagent_header(&mut self, call_id: &str, name: &str) {
        if !self.subagent_headers.insert(call_id.to_string()) {
            return;
        }
        let clean = strip_terminal_controls(name);
        let siblings = self
            .subagent_calls_by_name
            .entry(clean.clone())
            .or_default();
        siblings.push(call_id.to_string());
        let count = siblings.len();
        let first = siblings[0].clone();
        if count == 2
            && let Some(index) = self
                .block_index
                .get(&RendererSubagents::section_id(&first))
                .copied()
            && let Some(block) = self.blocks.get_mut(index)
        {
            block.subtitle = Some("#1".to_string());
        }
        self.push_block(Block {
            kind: BlockKind::Subagent,
            id: Some(RendererSubagents::section_id(call_id)),
            title: Some(clean),
            subtitle: (count > 1).then(|| format!("#{count}")),
            subagent_call_id: Some(call_id.to_string()),
            // Live until the turn finalizes: committing a section mid-turn would freeze its
            // child window in scrollback.
            live: Some(true),
            ..Block::default()
        });
    }

    /// eve's `applyCohortLiveness` over one section's child tools: while any child still runs,
    /// settled siblings stay live so an in-flight batch accumulates as one group.
    fn sync_subagent_child_liveness(&mut self, call_id: &str) {
        let is_member = |block: &Block| {
            block.kind == BlockKind::SubagentTool
                && block.subagent_call_id.as_deref() == Some(call_id)
        };
        let active = self
            .blocks
            .iter()
            .any(|block| is_member(block) && is_active_tool_status(block.status));
        for block in self.blocks.iter_mut().filter(|block| is_member(block)) {
            block.live = Some(active || is_active_tool_status(block.status));
        }
    }

    /// eve's `#syncNativeToolBlockLiveness`: the same cohort rule for the turn's own tools.
    fn sync_native_tool_block_liveness(&mut self) {
        let Some(turn) = self.turn.as_ref() else {
            return;
        };
        let ids: Vec<String> = turn
            .tool_ids
            .iter()
            .filter(|call_id| !self.child_tool_call_ids.contains(*call_id))
            .map(|call_id| {
                self.parent_tool_block_ids
                    .get(call_id)
                    .cloned()
                    .unwrap_or_else(|| format!("tool:{call_id}"))
            })
            .collect();
        let indices: Vec<usize> = ids
            .iter()
            .filter_map(|id| self.block_index.get(id).copied())
            .filter(|index| {
                self.blocks
                    .get(*index)
                    .is_some_and(|block| block.kind == BlockKind::Tool)
            })
            .collect();
        let active = indices
            .iter()
            .any(|index| is_active_tool_status(self.blocks[*index].status));
        for index in indices {
            let block = &mut self.blocks[index];
            block.live = Some(active || is_active_tool_status(block.status));
        }
    }

    /// eve's `#upsertBlock`.
    fn upsert_block(&mut self, mut block: Block) {
        self.update_sequence += 1;
        block.update_seq = Some(self.update_sequence);
        let Some(id) = block.id.clone() else {
            self.blocks.push(block);
            return;
        };
        if self.committed_ids.contains(&id) {
            return;
        }
        match self.block_index.get(&id).copied() {
            Some(index) if index < self.blocks.len() => self.blocks[index] = block,
            _ => self.insert_new_block(block),
        }
    }

    /// eve's `#handleCapturedStdout`: sandbox lifecycle lines become sandbox blocks, rebuild
    /// lifecycle lines update the in-place status block, and every other line lands as an
    /// ordinary log write. Contiguous ordinary lines within one write stay one block. Writes stay
    /// live so one source's stream coalesces into a single section (eve's window coalescing).
    fn handle_captured_stdout(&mut self, content: &str) {
        let mut pending: Vec<&str> = Vec::new();
        let flush = |state: &mut Self, pending: &mut Vec<&str>| {
            let body = pending.join("\n");
            pending.clear();
            if body.trim().is_empty() {
                return;
            }
            state.push_block(Block {
                kind: BlockKind::Log,
                title: Some("stdout".to_string()),
                body: Some(body),
                live: Some(true),
                ..Block::default()
            });
        };
        for line in content.split('\n') {
            if let Some(message) = crate::diagnostics::parse_sandbox_log_line(line.trim_end()) {
                flush(self, &mut pending);
                self.push_block(Block {
                    kind: BlockKind::Sandbox,
                    body: Some(message),
                    live: Some(false),
                    ..Block::default()
                });
                continue;
            }
            let Some(update) = crate::dev_watcher_log::parse_dev_rebuild_log_line(line.trim_end())
            else {
                pending.push(line);
                continue;
            };
            flush(self, &mut pending);
            self.apply_dev_rebuild_update(update, line.trim_end());
        }
        flush(self, &mut pending);
    }

    /// eve's `#handleCapturedStderr`: a rebuild-failure line (and everything after it) is held
    /// back as a delayed build error; with a recorder attached, long diagnostics show a concise
    /// stored copy under `stderr` and the full text under `all`.
    fn handle_captured_stderr(&mut self, content: &str) {
        let log = |body: String, visibility: Option<LogVisibility>| Block {
            kind: BlockKind::Log,
            title: Some("stderr".to_string()),
            body: Some(body),
            log_visibility: visibility,
            live: Some(true),
            ..Block::default()
        };
        let lines: Vec<&str> = content.split('\n').collect();
        let failed_index = lines.iter().position(|line| {
            matches!(
                crate::dev_watcher_log::parse_dev_rebuild_log_line(line.trim_end()),
                Some(crate::dev_watcher_log::DevRebuildLogUpdate::Failed { .. })
            )
        });
        if let Some(failed_index) = failed_index {
            let previous = lines[..failed_index].join("\n");
            if !previous.trim().is_empty() {
                self.push_block(log(previous, None));
            }
            let failed_body = lines[failed_index..].join("\n");
            self.handle_dev_rebuild_failure(failed_body);
            return;
        }
        let Some(diagnostics) = self.diagnostics.clone() else {
            self.push_block(log(content.to_string(), None));
            return;
        };
        match crate::diagnostic_presentation::present_diagnostic(
            content,
            &diagnostics.display_path(),
        ) {
            crate::diagnostic_presentation::DiagnosticPresentation::Inline { text } => {
                self.push_block(log(text, None));
            }
            crate::diagnostic_presentation::DiagnosticPresentation::Stored(stored) => {
                self.push_block(log(
                    crate::diagnostic_presentation::format_stored_diagnostic(&stored),
                    Some(LogVisibility::StderrOnly),
                ));
                self.push_block(log(content.to_string(), Some(LogVisibility::AllOnly)));
            }
        }
    }

    /// eve's `#handleDevRebuildFailure`: shown at once under `all`, otherwise held back until
    /// the next prompt dispatch flushes it.
    fn handle_dev_rebuild_failure(&mut self, body: String) {
        self.dev_build_status = None;
        if self.logs == LogDisplayMode::All {
            if body.trim().is_empty() {
                return;
            }
            self.push_block(Block {
                kind: BlockKind::Log,
                title: Some("stderr".to_string()),
                body: Some(body),
                live: Some(true),
                ..Block::default()
            });
            return;
        }
        self.delayed_dev_build_error = Some(body);
    }

    /// eve's `#applyDevRebuildUpdate`: a "change detected" line opens (or rewrites) the cycle
    /// as `<files> changed · rebuilding…`, and an outcome line flips the same block to
    /// `· rebuilt` / `· reloading server…`. When no cycle is live — interleaved output settled
    /// it — an outcome line falls back to an ordinary log block so it isn't lost.
    fn apply_dev_rebuild_update(
        &mut self,
        update: crate::dev_watcher_log::DevRebuildLogUpdate,
        line: &str,
    ) {
        use crate::dev_rebuild_status::{
            DevRebuildPhase, format_dev_rebuild_status, summarize_changed_files,
        };
        use crate::dev_watcher_log::DevRebuildLogUpdate;
        let cycle = self.active_dev_rebuild_cycle();
        match update {
            DevRebuildLogUpdate::Failed { .. } => {
                self.handle_dev_rebuild_failure(line.to_string());
            }
            DevRebuildLogUpdate::Rebuilding { events, more } => {
                let summary = summarize_changed_files(&events, more);
                self.set_dev_build_status(crate::status_line::DevBuildPhase::Building, &summary);
                let body = format_dev_rebuild_status(&summary, DevRebuildPhase::Rebuilding);
                if let Some((id, index)) = cycle {
                    self.dev_rebuild = Some((id, summary));
                    self.blocks[index].body = Some(body);
                    return;
                }
                let id = format!("dev-rebuild:{}", self.dev_rebuild_sequence);
                self.dev_rebuild_sequence += 1;
                self.dev_rebuild = Some((id.clone(), summary));
                self.push_block(Block {
                    kind: BlockKind::Log,
                    id: Some(id),
                    title: Some("stdout".to_string()),
                    body: Some(body),
                    live: Some(true),
                    ..Block::default()
                });
            }
            DevRebuildLogUpdate::Rebuilt | DevRebuildLogUpdate::Reloading => {
                let rebuilt = matches!(update, DevRebuildLogUpdate::Rebuilt);
                let summary = cycle
                    .as_ref()
                    .and_then(|_| {
                        self.dev_rebuild
                            .as_ref()
                            .map(|(_, summary)| summary.clone())
                    })
                    .or_else(|| {
                        self.dev_build_status
                            .as_ref()
                            .map(|state| state.status.summary.clone())
                    });
                if let Some(summary) = &summary {
                    self.set_dev_build_status(crate::status_line::DevBuildPhase::Complete, summary);
                }
                if rebuilt {
                    self.delayed_dev_build_error = None;
                }
                if let Some((_, index)) = cycle {
                    let summary = self
                        .dev_rebuild
                        .as_ref()
                        .map(|(_, summary)| summary.clone())
                        .unwrap_or_default();
                    let phase = if rebuilt {
                        DevRebuildPhase::Rebuilt
                    } else {
                        DevRebuildPhase::Reloading
                    };
                    self.blocks[index].body = Some(format_dev_rebuild_status(&summary, phase));
                    return;
                }
                self.push_block(Block {
                    kind: BlockKind::Log,
                    title: Some("stdout".to_string()),
                    body: Some(line.to_string()),
                    live: Some(true),
                    ..Block::default()
                });
            }
        }
    }

    /// eve's `#setDevBuildStatus`: a building status shows after a short delay, a completed
    /// one at once and only for a few seconds.
    fn set_dev_build_status(&mut self, phase: crate::status_line::DevBuildPhase, summary: &str) {
        let now = self.ambient.now_ms();
        let building = phase == crate::status_line::DevBuildPhase::Building;
        self.dev_build_status = Some(DevBuildStatusState {
            status: crate::status_line::DevBuildStatus {
                phase,
                summary: summary.to_string(),
            },
            visible_from_ms: if building {
                now + DEV_BUILD_PROGRESS_DELAY_MS
            } else {
                now
            },
            clears_at_ms: (!building).then_some(now + DEV_BUILD_LOADED_STATUS_MS),
        });
        self.pending_wakeups.push(if building {
            DEV_BUILD_PROGRESS_DELAY_MS
        } else {
            DEV_BUILD_LOADED_STATUS_MS
        });
    }

    /// The dev build segment the status line shows now, if any.
    fn visible_dev_build_status(&self) -> Option<&crate::status_line::DevBuildStatus> {
        let state = self.dev_build_status.as_ref()?;
        let now = self.ambient.now_ms();
        if now < state.visible_from_ms {
            return None;
        }
        if state.clears_at_ms.is_some_and(|clears_at| now >= clears_at) {
            return None;
        }
        Some(&state.status)
    }

    /// eve's `#activeDevRebuildCycle`: the rebuild status block still cycling in place, as its id
    /// and index.
    fn active_dev_rebuild_cycle(&self) -> Option<(String, usize)> {
        let (id, _) = self.dev_rebuild.as_ref()?;
        let index = self.block_index.get(id).copied()?;
        let block = self.blocks.get(index)?;
        (block.live == Some(true)).then(|| (id.clone(), index))
    }

    /// eve's `#settleDevRebuildStatus`: the live status block finalizes so it commits to
    /// scrollback, and the next rebuild line opens a fresh cycle.
    fn settle_dev_rebuild_status(&mut self) {
        let Some((id, _)) = self.dev_rebuild.take() else {
            return;
        };
        if let Some(index) = self.block_index.get(&id).copied()
            && let Some(block) = self.blocks.get_mut(index)
        {
            block.live = Some(false);
        }
    }

    /// eve's `setLogDisplayMode`: switching to `all` shows held-back build errors, and the
    /// committed transcript is replayed under the new filter.
    fn apply_log_display_mode(&mut self, mode: LogDisplayMode) {
        if mode == self.logs {
            return;
        }
        self.logs = mode;
        self.display.logs = mode;
        if mode == LogDisplayMode::All {
            self.flush_delayed_dev_build_error();
        }
        self.replay_transcript();
    }

    /// eve's `flushDelayedDevBuildErrors`.
    fn flush_delayed_dev_build_error(&mut self) {
        let Some(body) = self.delayed_dev_build_error.take() else {
            return;
        };
        self.push_block(Block {
            kind: BlockKind::Log,
            title: Some("stderr".to_string()),
            body: Some(body),
            live: Some(true),
            ..Block::default()
        });
    }

    /// eve's `#isHiddenLog`: whether the current `/loglevel` filters this block out.
    fn is_hidden_log(
        &self,
        kind: BlockKind,
        visibility: Option<LogVisibility>,
        title: Option<&str>,
    ) -> bool {
        if kind == BlockKind::Sandbox {
            return !self.should_render_log("sandbox");
        }
        if kind != BlockKind::Log {
            return false;
        }
        match visibility {
            Some(LogVisibility::StderrOnly) => self.logs != LogDisplayMode::Stderr,
            Some(LogVisibility::AllOnly) => self.logs != LogDisplayMode::All,
            None => !self.should_render_log(if title == Some("stderr") {
                "stderr"
            } else {
                "stdout"
            }),
        }
    }

    /// eve's `#shouldRenderLog`.
    fn should_render_log(&self, source: &str) -> bool {
        match self.logs {
            LogDisplayMode::None => false,
            LogDisplayMode::Stderr => source == "stderr",
            LogDisplayMode::Sandbox => source == "sandbox",
            LogDisplayMode::All => true,
        }
    }

    /// eve's `#progressPulseGlyph`.
    fn activity_pulse(&self) -> &'static str {
        // The pulse is on for the first half of each second-long cycle.
        let elapsed = self.ambient.now_ms() - self.activity_pulse_started_at_ms;
        if elapsed.rem_euclid(1_000) < 500 {
            if self.theme.unicode { "▪" } else { "*" }
        } else {
            " "
        }
    }

    /// eve's `#renderBlock`, including its leading-gap decision.
    fn render_block(
        &self,
        block: &DisplayBlock,
        width: usize,
        previous: Option<&OwnedPreviousBlock>,
    ) -> Vec<Line<'static>> {
        let pulse = self.activity_pulse();
        let context = RenderBlockContext {
            activity_pulse: pulse,
            render_markdown: Some(self.render_markdown),
            previous: previous.map(OwnedPreviousBlock::as_ref),
            setup_flow_open: self.flow.as_ref().is_some_and(|flow| flow.is_active()),
            transient_panel_open: self.transient_panel.is_some(),
        };
        let rows = render_block_lines(block, width, &self.theme, &context);
        if block.depth.unwrap_or(0) == 0 && leads_with_gap(block.kind, previous.map(|p| p.kind)) {
            let mut out = Vec::with_capacity(rows.len() + 1);
            out.push(Line::default());
            out.extend(rows);
            return out;
        }
        rows
    }

    /// eve's `#paint` / `#paintNow`, collapsed: eve's re-entrancy guard exists because its paint
    /// can be re-entered from a listener; adam holds the state lock for the whole paint, so a
    /// nested paint is impossible by construction.
    fn paint(&mut self) {
        if !self.interactive || self.shut_down || self.alt_screen {
            return;
        }
        self.ever_live = true;
        let width = self.width();
        let footer = self.footer_rows(width);
        let max_block_rows = self.height().saturating_sub(footer.len()).max(1);

        let groups = group_tool_blocks_for_display(&self.blocks, GroupToolBlocksOptions::default());

        // A group's display carries the liveness of its whole run (a counted subagent header
        // stays live while its children stream), so the settled prefix is judged on displays,
        // not on raw leading blocks.
        let settled = groups
            .iter()
            .take_while(|group| group.display.live == Some(false))
            .count();

        let mut committed: Vec<Line<'static>> = Vec::new();
        let mut previous = self.last_committed.clone();

        if settled > 0 {
            // Coalesced groups can skip interleaved members of another outcome or call, so
            // committed members are removed by identity — here, by their id or position.
            let committed_members: Vec<Block> = groups[..settled]
                .iter()
                .flat_map(|group| group.members.clone())
                .collect();
            for group in &groups[..settled] {
                for block in &group.members {
                    self.transcript_blocks.push(block.clone());
                    if let Some(id) = &block.id {
                        self.committed_ids.insert(id.clone());
                        self.block_index.remove(id);
                    }
                }
                if self.is_hidden_log(
                    group.display.kind,
                    group.display.log_visibility,
                    group.display.title.as_deref(),
                ) {
                    continue;
                }
                let rows = self.render_block(&group.display, width, previous.as_ref());
                previous = Some(previous_block_of(&group.display));
                self.last_committed = previous.clone();
                committed.extend(rows.iter().cloned());
                self.committed_transcript_rows.extend(rows);
            }
            self.blocks
                .retain(|block| !committed_members.contains(block));
            self.reindex();
        }

        // Flatten the remaining live blocks. These rows are never partially committed: a live
        // block may rewrap or receive new deltas on the next paint, and terminal scrollback
        // cannot be corrected once written.
        let mut flat: Vec<Line<'static>> = Vec::new();
        for group in &groups[settled..] {
            if self.is_hidden_log(
                group.display.kind,
                group.display.log_visibility,
                group.display.title.as_deref(),
            ) {
                continue;
            }
            let rows = self.render_block(&group.display, width, previous.as_ref());
            previous = Some(previous_block_of(&group.display));
            flat.extend(rows);
        }

        let mut live = clip_live_rows(flat, max_block_rows, width, &self.theme);
        live.extend(footer);

        if !committed.is_empty() {
            let _ = self.screen.append(&committed);
        }
        let _ = self.screen.set_live_region(&live);
        let _ = self.screen.flush();
    }

    /// Rebuilds [`Self::block_index`] after blocks were removed.
    fn reindex(&mut self) {
        self.block_index.clear();
        for (index, block) in self.blocks.iter().enumerate() {
            if let Some(id) = &block.id {
                self.block_index.insert(id.clone(), index);
            }
        }
    }

    /// eve's `#replayTranscript`: re-renders every committed block under the current log filter
    /// and repaints the whole screen, so `/loglevel` applies retroactively.
    fn replay_transcript(&mut self) {
        self.committed_transcript_rows.clear();
        self.last_committed = None;
        let width = self.width();
        let blocks = std::mem::take(&mut self.transcript_blocks);
        let mut previous: Option<OwnedPreviousBlock> = None;
        for block in &blocks {
            let display = DisplayBlock::from(block.clone());
            if self.is_hidden_log(
                display.kind,
                display.log_visibility,
                display.title.as_deref(),
            ) {
                continue;
            }
            let rows = self.render_block(&display, width, previous.as_ref());
            previous = Some(previous_block_of(&display));
            self.committed_transcript_rows.extend(rows);
        }
        self.transcript_blocks = blocks;
        self.last_committed = previous;
        // A real terminal cannot un-print scrollback it already showed the user, so the whole
        // screen is cleared and reprinted from the freshly filtered rows (eve's
        // `#live.clearAll()` before the replay's flush) rather than appended on top of the
        // stale, unfiltered ones.
        let _ = self.screen.clear_all();
        let _ = self.screen.append(&self.committed_transcript_rows.clone());
        self.paint();
    }

    /// eve's `#setupFlowIndicator`: the spinner frame, or the build-phase pulse.
    fn setup_flow_indicator(
        &self,
        indicator: crate::setup_flow::SetupFlowIndicator,
        status: Option<&crate::setup_flow::SetupFlowStatus>,
    ) -> crate::setup_panel::FlowPanelIndicator {
        use crate::setup_panel::{FlowPanelIndicator, IndicatorColor};
        match indicator {
            crate::setup_flow::SetupFlowIndicator::Spinner => FlowPanelIndicator {
                glyph: self.theme.spinner_frame(self.spinner_index).to_string(),
                color: IndicatorColor::Yellow,
            },
            crate::setup_flow::SetupFlowIndicator::Pulse => FlowPanelIndicator {
                glyph: self.theme.glyph.square.to_string(),
                color: if matches!(
                    status,
                    Some(crate::setup_flow::SetupFlowStatus::ExternalAction { .. })
                ) {
                    IndicatorColor::Yellow
                } else {
                    IndicatorColor::Green
                },
            },
        }
    }

    /// Restamps [`Self::working_status_started`] whenever the flow's `Working` status text
    /// changes, so the elapsed-time suffix (eve's `startedAtMs`) restarts with it. Cleared once
    /// the status is anything else.
    fn sync_working_status_clock(&mut self) {
        let text =
            self.flow
                .as_ref()
                .and_then(|flow| flow.status())
                .and_then(|status| match status {
                    crate::setup_flow::SetupFlowStatus::Working(text) => Some(text),
                    crate::setup_flow::SetupFlowStatus::ExternalAction { .. } => None,
                });
        match text {
            Some(text) if self.working_status_started.as_ref().map(|(t, _)| t) != Some(&text) => {
                self.working_status_started = Some((text, self.ambient.now_ms()));
            }
            Some(_) => {}
            None => self.working_status_started = None,
        }
    }

    /// Appends eve's ` Ns` suffix once a `Working` status has run at least 5 seconds.
    fn working_status_text_with_elapsed(&self, text: String) -> String {
        let Some((_, started_at)) = &self.working_status_started else {
            return text;
        };
        let elapsed_ms = self.ambient.now_ms() - started_at;
        if elapsed_ms < 5_000 {
            return text;
        }
        format!(
            "{text} {}",
            crate::stream_format::format_turn_duration(elapsed_ms)
        )
    }

    /// eve's `#footerRows` flow branch: the whole setup flow panel — title, recent progress, and
    /// the open question, live status, output preview or idle pulse — while a flow runs.
    fn setup_flow_rows(&self, width: usize) -> Option<Vec<Line<'static>>> {
        use crate::setup_panel::{FlowPanelContent, FlowPanelState, FlowPanelStatus};
        let flow = self.flow.as_ref();
        let active = flow.is_some_and(|flow| flow.is_active());
        if !active && self.setup_panel.is_none() {
            return None;
        }
        let title = flow.and_then(|flow| flow.title());
        let (title, indicator_kind) = title.unwrap_or_default();
        let status_source = flow.and_then(|flow| flow.status());
        let indicator = self.setup_flow_indicator(indicator_kind, status_source.as_ref());
        let status = status_source.map(|status| match status {
            crate::setup_flow::SetupFlowStatus::Working(text) => FlowPanelStatus::Progress {
                text: self.working_status_text_with_elapsed(text),
                indicator: indicator.clone(),
            },
            crate::setup_flow::SetupFlowStatus::ExternalAction { text, emphasis } => {
                FlowPanelStatus::ExternalAction {
                    text,
                    emphasis,
                    indicator: indicator.clone(),
                }
            }
        });
        let preview = flow.and_then(|flow| flow.preview());
        let content = match (&self.setup_panel, status, preview) {
            (Some(rows), status, _) => FlowPanelContent::Question {
                title: self.setup_question_title.clone(),
                rows: rows.clone(),
                status,
            },
            (None, Some(status), preview) => FlowPanelContent::Status { status, preview },
            (None, None, Some(text)) => FlowPanelContent::Preview { text, indicator },
            (None, None, None) => FlowPanelContent::Idle { indicator },
        };
        let lines = flow.map(|flow| flow.panel_lines()).unwrap_or_default();
        let state = FlowPanelState {
            title,
            navigation: flow.and_then(|flow| flow.navigation()),
            lines,
            content,
        };
        let mut rows = crate::setup_panel::render_flow_panel(&state, &self.theme, width);
        self.push_remote_status_line(&mut rows, width);
        Some(rows)
    }

    /// eve's `#pushRemoteStatusLine`: a remote target's own auth/connection status rides inset,
    /// one row below the flow panel, even though the ordinary status line is suppressed while the
    /// panel is open — the flow itself is usually what's driving that connection forward.
    fn push_remote_status_line(&self, rows: &mut Vec<Line<'static>>, width: usize) {
        let Some(remote) = self.remote_connection.as_ref() else {
            return;
        };
        let content_width = width.saturating_sub(STATUS_LINE_LEFT_PADDING.len()).max(1);
        let Some(line) =
            crate::status_line::build_status_line(&crate::status_line::StatusLineInput {
                dev_build: None,
                model: None,
                reasoning: None,
                fast_mode: false,
                log_level: None,
                endpoint: None,
                vercel: None,
                remote: Some(remote),
                theme: &self.theme,
                width: content_width,
            })
        else {
            return;
        };
        let mut spans = vec![self.theme.plain_span(STATUS_LINE_LEFT_PADDING)];
        spans.extend(line.spans);
        rows.push(Line::default());
        rows.push(clip_visible(&Line::from(spans), width));
    }

    /// eve's `#footerRows`: everything pinned below the transcript.
    fn footer_rows(&self, width: usize) -> Vec<Line<'static>> {
        let mut rows: Vec<Line<'static>> = vec![Line::default()];

        // An open transient drawer (`/help`, `/info`) owns the footer down to its own control
        // hints, ahead of every other footer state — eve checks `#transientPanel` first of all.
        if let Some(panel_rows) = self.transient_panel_rows(width) {
            rows.extend(panel_rows);
            return rows;
        }

        // A live setup flow (`/login`, `/add`, `/deploy`, `/model`, the onboarding wizard) owns
        // the footer exactly like the HITL question overlay below — both suspend the idle prompt,
        // and eve never shows them at once, so whichever is open takes the same slot.
        let startup_owns_footer = self.startup_draft && self.setup_panel.is_none();
        if let Some(startup) = &self.startup_title {
            rows.extend(crate::agent_header::build_agent_header(
                &crate::agent_header::AgentHeaderInput {
                    name: Some(startup.as_str()),
                    info: None,
                    theme: &self.theme,
                    width,
                },
            ));
            rows.push(Line::default());
        }
        if startup_owns_footer
            && let Some(flow) = self.flow.as_ref().filter(|flow| flow.is_active())
        {
            // The composer keeps its row; the flow's progress rides above it.
            rows.extend(
                crate::setup_panel::flow_message_rows(&flow.panel_lines(), &self.theme)
                    .into_iter()
                    .map(|row| {
                        if row.spans.iter().all(|span| span.content.is_empty()) {
                            row
                        } else {
                            let mut spans = vec![ratatui::text::Span::raw(" ")];
                            spans.extend(row.spans);
                            clip_visible(&Line::from(spans), width)
                        }
                    }),
            );
        } else if let Some(flow_rows) = self.setup_flow_rows(width) {
            // No status line under an open flow panel: the flow is mutating the very state the
            // line shows (link, pending deploy, model), so mid-flow values are guaranteed stale.
            rows.extend(flow_rows);
            return rows;
        }

        // The HITL question overlay owns the footer down to the status bar — no indicator or
        // hint row beneath it (the panel carries its own).
        if let Some(panel) = self.question_overlay_rows(width) {
            rows.extend(panel.iter().cloned());
            rows.push(Line::default());
            self.push_status_line(&mut rows, width);
            return rows;
        }

        // The setup attention line rides above the pinned panels as a live element, so resolving
        // its issue clears it instead of leaving it stale in scrollback.
        if self.startup_phase.is_none()
            && let Some(attention) = &self.setup_attention
        {
            rows.extend(render_attention_rows(attention, width, &self.theme));
            rows.push(Line::default());
        }

        // The pinned todo panel holds its place above the prompt, updated in place by each
        // `todo` tool call rather than scrolling with the stream.
        if let Some(items) = &self.todo_items {
            rows.extend(render_todo_panel_rows(&TodoPanelRowsInput {
                items,
                width,
                theme: &self.theme,
                working: self.streaming,
                pulse: self.activity_pulse(),
            }));
            rows.push(Line::default());
        }

        // The message-queue panel takes the slot directly above the input — ahead of the todo
        // panel — because it holds the user's own undelivered words and carries the
        // steering/cancel affordance.
        let queue_rows = render_message_queue_rows(&MessageQueuePanelRowsInput {
            view: self.message_queue.view(),
            width,
            theme: &self.theme,
            working: self.streaming,
        });
        if !queue_rows.is_empty() {
            rows.extend(queue_rows);
            rows.push(Line::default());
        }

        if self.input_active {
            // eve's `#typeaheadDrawerRows`: a typeahead-capable command's own live argument
            // catalog takes the drawer first — a delayed "Loading …" while its first fetch is
            // still in flight, then its filtered suggestions — ahead of the plain command-name
            // dropdown below.
            let commands: Vec<crate::prompt_commands::PromptCommandSpec> = self
                .available_prompt_commands
                .iter()
                .map(|spec| **spec)
                .collect();
            let argument_command = crate::argument_typeahead::argument_typeahead_command(
                &commands,
                self.editor.text(),
            );
            let loading_rows = argument_command.as_deref().and_then(|command| {
                let ArgumentCatalogState::Loading { started_at_ms } =
                    self.argument_catalogs.get(command)?
                else {
                    return None;
                };
                if self.ambient.now_ms() - started_at_ms < ARGUMENT_CATALOG_LOADING_DELAY_MS {
                    return None;
                }
                let label =
                    crate::argument_typeahead::argument_typeahead_loading_label(&commands, command);
                Some(vec![clip_visible(
                    &self.theme.dim(format!("Loading {label}…")).into(),
                    width,
                )])
            });
            // A complete command name with a single match collapses the dropdown into a dim
            // argument hint trailing the prompt; partial or ambiguous drafts still open the list
            // above the input.
            let inline_hint = self.typeahead.as_ref().and_then(inline_command_hint);
            if let Some(loading_rows) = loading_rows {
                rows.extend(loading_rows);
            } else if let Some(argument_typeahead) = self.open_argument_typeahead() {
                rows.extend(crate::argument_typeahead::render_argument_suggestions(
                    argument_typeahead,
                    &self.theme,
                    width,
                ));
            } else if inline_hint.is_none()
                && let Some(typeahead) = &self.typeahead
                && is_typeahead_open(typeahead)
            {
                rows.extend(render_command_suggestions(typeahead, &self.theme, width));
            }
            if self.exit_armed {
                rows.push(clip_visible(
                    &self.theme.dim("Press Ctrl+C again to exit").into(),
                    width,
                ));
                rows.push(Line::default());
            }
            let mut status_rows: Vec<Line<'static>> = Vec::new();
            self.push_status_line(&mut status_rows, width);
            // Keep one transcript row above the footer and one separator below the prompt.
            // Everything already in `rows` has higher-level footer ownership (attention or
            // typeahead), so the prompt receives only what remains.
            let max_prompt_rows = self
                .height()
                .saturating_sub(1 + rows.len() + 1 + status_rows.len())
                .max(1);
            let placeholder = if self.prompt_placeholder_active && self.editor.is_empty() {
                Some(if self.startup_draft {
                    "Message · Enter to queue".to_string()
                } else if self.has_user_message {
                    String::new()
                } else {
                    "Send a message…".to_string()
                })
            } else {
                None
            };
            rows.extend(prompt_input_rows(&PromptInputRowsInput {
                editor: &self.editor,
                width,
                theme: &self.theme,
                caret_visible: self.caret_visible,
                ghost: inline_hint,
                max_rows: max_prompt_rows,
                placeholder,
                inert: false,
            }));
            rows.extend(status_rows);
            return rows;
        }

        // An open tool approval is an interactive prompt: a drawer with selectable Yes/No rows
        // (eve's `readToolApproval`'s `#hitlDrawer`), with no ticking spinner and no status line
        // beneath it — the drawer owns the footer down to its own control hints.
        if let Some(approval) = &self.open_approval {
            let body = vec![
                Line::from(vec![
                    self.theme.plain_span("  "),
                    self.theme.bold(format!("Approve {}?", approval.title)),
                ]),
                Line::default(),
            ]
            .into_iter()
            .chain(crate::question_panel::render_question_choices(
                &["Yes", "No"],
                approval.cursor,
                &self.theme,
            ))
            .collect::<Vec<_>>();
            rows.extend(crate::flow_drawer::render_transient_drawer(
                &body,
                &["y yes · n no · Ctrl-C cancel"],
                &self.theme,
                width,
            ));
            return rows;
        }

        // Every waiting state — a streaming turn, a just-submitted prompt — shows the activity
        // line in the prompt's place; while a stream owns the turn the inert prompt holding the
        // mid-turn draft is anchored beneath it (eve's `#pushStreamingPrompt`).
        if !self.streaming && self.turn_waiting_since.is_some() {
            rows.push(self.streaming_turn_bar(width));
            let mut status_rows: Vec<Line<'static>> = Vec::new();
            self.push_status_line(&mut status_rows, width);
            if !status_rows.is_empty() {
                rows.push(Line::default());
            }
            rows.extend(status_rows);
            return rows;
        }
        if self.streaming {
            rows.push(self.streaming_turn_bar(width));
            rows.push(Line::default());
            rows.extend(prompt_input_rows(&PromptInputRowsInput {
                editor: &self.stream_draft,
                width,
                theme: &self.theme,
                caret_visible: true,
                ghost: None,
                max_rows: 4,
                placeholder: self.stream_draft.is_empty().then(String::new),
                inert: true,
            }));
            self.push_status_line(&mut rows, width);
            return rows;
        }
        // Interactive prompts and transitional states render as a quiet dot-led status row
        // (eve's `${icon} ${statusText}`).
        let status_text = if self.status.is_empty() {
            "Ready".to_string()
        } else {
            self.status.clone()
        };
        rows.push(clip_visible(
            &Line::from(vec![
                self.theme.dim(self.theme.glyph.dot),
                self.theme.plain_span(format!(" {status_text}")),
            ]),
            width,
        ));
        self.push_status_line(&mut rows, width);
        rows
    }

    /// eve's `#streamingTurnBar`: `• Thinking (12s) (↑ 1.2K ↓ 40)`, the marker blinking on
    /// the first half of each second of the turn.
    fn streaming_turn_bar(&self, width: usize) -> Line<'static> {
        let now = self.ambient.now_ms();
        let started_at = self
            .turn_clock
            .started_at_ms()
            .or(self.turn_waiting_since)
            .unwrap_or(self.activity_pulse_started_at_ms);
        let elapsed_ms = (now - started_at).max(0);
        let marker = if elapsed_ms % 1_000 < 500 {
            if self.theme.unicode { "•" } else { "*" }
        } else {
            " "
        };
        let elapsed = if elapsed_ms < 1_000 {
            "0s".to_string()
        } else {
            crate::stream_format::format_turn_duration((elapsed_ms / 1_000) * 1_000)
        };
        let label = self
            .turn
            .as_ref()
            .map_or("Thinking", RenderTurnState::activity_label);
        let mut spans = vec![
            self.theme
                .plain_span(format!("{marker} {label} ({elapsed})")),
        ];
        let usage = self.turn_clock.usage();
        if usage.input_tokens > 0 || usage.output_tokens > 0 {
            spans.push(self.theme.dim(format!(
                " ({})",
                crate::stream_format::format_token_flow(
                    crate::stream_format::TokenFlow {
                        input_tokens: usage.input_tokens,
                        output_tokens: usage.output_tokens,
                        context_size: None,
                    },
                    self.theme.glyph.arrow_up,
                    self.theme.glyph.arrow_down,
                )
            )));
        }
        clip_visible(&Line::from(spans), width)
    }

    /// eve's `#pushStatusLine`: the persistent bottom line, when there is one to show.
    fn push_status_line(&self, rows: &mut Vec<Line<'static>>, width: usize) {
        if let Some(phase) = self.startup_phase {
            let label = self
                .flow
                .as_ref()
                .and_then(|flow| flow.status())
                .map(|status| match status {
                    crate::setup_flow::SetupFlowStatus::Working(text)
                    | crate::setup_flow::SetupFlowStatus::ExternalAction { text, .. } => text,
                })
                .unwrap_or_else(|| {
                    match phase {
                        StartupPhase::Starting => "Starting agent…",
                        StartupPhase::Connecting => "Reading saved connection…",
                        StartupPhase::Updating => "Loading selected model…",
                    }
                    .to_string()
                });
            rows.push(clip_visible(
                &self
                    .theme
                    .dim(format!("{} {label}", self.activity_pulse()))
                    .into(),
                width,
            ));
            return;
        }
        if self.connection_auth_pending > 0 {
            rows.push(clip_visible(
                &Line::from(vec![
                    self.theme.plain_span(STATUS_LINE_LEFT_PADDING),
                    self.theme.yellow(STATUS_CONNECTION_AUTH),
                ]),
                width,
            ));
        }
        let padding = if self.remote_connection.is_some() {
            STATUS_LINE_LEFT_PADDING
        } else {
            ""
        };
        let model = self.agent_model.as_ref();
        let model_label = model.and_then(|model| match model.routing {
            adam_client::agent_info::ModelRouting::Dynamic { .. } => {
                Some(self.resolved_model_id.as_ref().map_or_else(
                    || "dynamic model".to_string(),
                    |id| format!("dynamic model · {id}"),
                ))
            }
            _ => model.id.clone(),
        });
        // "provider-default" is the absent-setting sentinel, not a level worth showing.
        let reasoning = model
            .and_then(|model| model.reasoning.as_deref())
            .filter(|level| *level != "provider-default");
        let fast_mode = gateway_fast_mode(model.and_then(|model| model.provider_options.as_ref()));
        let endpoint = model
            .and_then(|model| model.endpoint.as_ref())
            .and_then(parse_model_endpoint);
        let now = self.ambient.now_ms();
        let log_level = self
            .log_level_hint_until_ms
            .is_some_and(|until| now < until)
            .then_some(self.logs);
        let line = crate::status_line::build_status_line(&crate::status_line::StatusLineInput {
            dev_build: self.visible_dev_build_status(),
            model: model_label.as_deref(),
            reasoning,
            fast_mode,
            log_level,
            endpoint: endpoint.as_ref(),
            vercel: self.vercel_status.as_ref(),
            remote: self.remote_connection.as_ref(),
            theme: &self.theme,
            width: width.saturating_sub(padding.len()).max(1),
        });
        if let Some(line) = line {
            let mut spans = vec![self.theme.plain_span(padding)];
            spans.extend(line.spans);
            rows.push(clip_visible(&Line::from(spans), width));
        }
    }

    /// eve's `#handleKey` for the idle prompt.
    fn handle_key(&mut self, key: &crate::stream_format::TerminalKey) -> PromptKeyOutcome {
        use crate::stream_format::TerminalKey;

        if !self.input_active {
            return PromptKeyOutcome::Ignored;
        }

        // A typeahead-capable command's own live argument drawer intercepts navigation ahead of
        // the plain command-name typeahead below (eve's `argumentSuggestions()` checked first in
        // every case of the key switch).
        if let Some(argument_typeahead) = self.open_argument_typeahead().cloned() {
            match key {
                TerminalKey::Up | TerminalKey::CtrlP => {
                    self.argument_typeahead = Some(
                        crate::argument_typeahead::move_argument_typeahead_selection(
                            &argument_typeahead,
                            -1,
                        ),
                    );
                    return PromptKeyOutcome::Consumed;
                }
                TerminalKey::Down | TerminalKey::CtrlN => {
                    self.argument_typeahead = Some(
                        crate::argument_typeahead::move_argument_typeahead_selection(
                            &argument_typeahead,
                            1,
                        ),
                    );
                    return PromptKeyOutcome::Consumed;
                }
                TerminalKey::Tab => {
                    if let Some(suggestion) =
                        crate::argument_typeahead::selected_argument_suggestion(&argument_typeahead)
                    {
                        self.editor = LineState::new(
                            crate::argument_typeahead::argument_typeahead_completion(
                                &argument_typeahead,
                                suggestion,
                            ),
                        );
                        self.refresh_typeahead();
                    }
                    return PromptKeyOutcome::Consumed;
                }
                TerminalKey::Escape => {
                    self.argument_typeahead = None;
                    return PromptKeyOutcome::Consumed;
                }
                TerminalKey::Enter => {
                    if let Some(suggestion) =
                        crate::argument_typeahead::selected_argument_suggestion(&argument_typeahead)
                    {
                        let completion = crate::argument_typeahead::argument_typeahead_completion(
                            &argument_typeahead,
                            suggestion,
                        );
                        // A value with its own follow-up catalog (eve's model-then-reasoning
                        // cascade) completes with a trailing space and stays open instead of
                        // submitting — but only the first time: a later argument's own selection
                        // (`completed` non-empty) always submits, even if it too carries `next`.
                        if !suggestion.next.is_empty() && argument_typeahead.completed.is_empty() {
                            self.editor = LineState::new(format!("{completion} "));
                            self.refresh_typeahead();
                            return PromptKeyOutcome::Consumed;
                        }
                        if completion.trim().is_empty() {
                            return PromptKeyOutcome::Consumed;
                        }
                        if crate::prompt_commands::keeps_prompt_history(&completion) {
                            self.history.add(&completion);
                        }
                        self.editor = LineState::default();
                        self.typeahead = None;
                        self.argument_typeahead = None;
                        self.exit_armed = false;
                        if !is_prompt_control_command(&completion) {
                            self.has_user_message = true;
                        }
                        return PromptKeyOutcome::Submitted(completion);
                    }
                }
                _ => {}
            }
        }

        // The typeahead intercepts its own navigation before the editor sees it.
        if let Some(typeahead) = self.typeahead.clone()
            && is_typeahead_open(&typeahead)
        {
            match key {
                TerminalKey::Up | TerminalKey::CtrlP => {
                    self.typeahead = Some(crate::command_typeahead::move_typeahead_selection(
                        &typeahead, -1,
                    ));
                    return PromptKeyOutcome::Consumed;
                }
                TerminalKey::Down | TerminalKey::CtrlN => {
                    self.typeahead = Some(crate::command_typeahead::move_typeahead_selection(
                        &typeahead, 1,
                    ));
                    return PromptKeyOutcome::Consumed;
                }
                TerminalKey::Tab => {
                    if let Some(spec) =
                        crate::command_typeahead::selected_typeahead_command(&typeahead)
                    {
                        self.editor =
                            LineState::new(crate::command_typeahead::typeahead_completion(&spec));
                        self.refresh_typeahead();
                    }
                    return PromptKeyOutcome::Consumed;
                }
                TerminalKey::Escape => {
                    self.typeahead = Some(crate::command_typeahead::dismiss_typeahead(&typeahead));
                    return PromptKeyOutcome::Consumed;
                }
                _ => {}
            }
        }

        match key {
            TerminalKey::Enter => {
                // eve completes only genuine prefixes: a draft that already parses (exact name,
                // alias, or argument form) submits verbatim, so `/quit` echoes as typed; a prefix
                // submits the highlighted suggestion.
                let highlighted = self
                    .typeahead
                    .as_ref()
                    .filter(|typeahead| is_typeahead_open(typeahead))
                    .and_then(crate::command_typeahead::selected_typeahead_command);
                let draft = match highlighted {
                    Some(spec)
                        if crate::prompt_commands::parse_prompt_command(self.editor.text())
                            .is_none() =>
                    {
                        crate::command_typeahead::typeahead_completion(&spec)
                            .trim_end()
                            .to_string()
                    }
                    _ => self.editor.text().to_string(),
                };
                if draft.trim().is_empty() {
                    return PromptKeyOutcome::Consumed;
                }
                if crate::prompt_commands::keeps_prompt_history(&draft) {
                    self.history.add(&draft);
                }
                self.editor = LineState::default();
                self.typeahead = None;
                self.exit_armed = false;
                if !is_prompt_control_command(&draft) {
                    self.has_user_message = true;
                }
                PromptKeyOutcome::Submitted(draft)
            }
            TerminalKey::CtrlC => {
                if self.exit_armed {
                    self.exit_requested = true;
                    return PromptKeyOutcome::Exit;
                }
                // eve's idle Ctrl+C: the first press clears the draft (if any) and arms; only a
                // second press exits.
                self.editor = LineState::default();
                self.exit_armed = true;
                self.refresh_typeahead();
                PromptKeyOutcome::Consumed
            }
            TerminalKey::CtrlD if self.editor.is_empty() => {
                self.exit_requested = true;
                PromptKeyOutcome::Exit
            }
            // eve: ↑/↓ first move the caret between the draft's logical lines; only at the
            // first (last) line do they walk prompt history.
            TerminalKey::Up | TerminalKey::CtrlP
                if let Some(moved) = crate::line_editor::move_prompt_line(
                    &self.editor,
                    crate::line_editor::PromptLineDirection::Up,
                ) =>
            {
                self.editor = moved;
                PromptKeyOutcome::Consumed
            }
            TerminalKey::Down | TerminalKey::CtrlN
                if let Some(moved) = crate::line_editor::move_prompt_line(
                    &self.editor,
                    crate::line_editor::PromptLineDirection::Down,
                ) =>
            {
                self.editor = moved;
                PromptKeyOutcome::Consumed
            }
            TerminalKey::Up | TerminalKey::CtrlP => {
                let draft = self.editor.text().to_string();
                if let Some(entry) = self.history.previous(&draft) {
                    self.editor = LineState::new(entry);
                    self.refresh_typeahead();
                }
                PromptKeyOutcome::Consumed
            }
            TerminalKey::Down | TerminalKey::CtrlN => {
                if let Some(entry) = self.history.next() {
                    self.editor = LineState::new(entry);
                    self.refresh_typeahead();
                }
                PromptKeyOutcome::Consumed
            }
            TerminalKey::CtrlL => {
                // eve's `#cycleLogDisplayMode`: the new mode shows as a transient `logs: <mode>`
                // status-line hint that clears after a few seconds of no further cycling.
                self.log_level_hint_until_ms = Some(self.ambient.now_ms() + LOG_LEVEL_HINT_MS);
                self.pending_wakeups.push(LOG_LEVEL_HINT_MS);
                self.apply_log_display_mode(crate::log_display_mode::next_log_display_mode(
                    self.logs,
                ));
                self.paint();
                PromptKeyOutcome::Consumed
            }
            other => {
                let edited = self.kill_ring.apply(
                    &self.editor,
                    other,
                    crate::line_editor::LineEditorOptions { multiline: true },
                );
                match edited {
                    Some(editor) => {
                        self.editor = editor;
                        self.exit_armed = false;
                        self.refresh_typeahead();
                        PromptKeyOutcome::Consumed
                    }
                    None => PromptKeyOutcome::Ignored,
                }
            }
        }
    }

    /// eve's `#finalizeAllBlocks`: the blocks a stream left open settle with it (scrollback
    /// cannot be corrected later) — except a call still awaiting its approval decision or
    /// result, and a pending authorization, which stay live past this stream boundary so the
    /// resumed stream's update replaces the same block. An `abandoned` (interrupted or
    /// cancelled) turn gets no further updates for its in-flight calls, so those settle as
    /// interrupted instead (eve's `#settleCurrentTurnToolBlocks`), rather than wedging the
    /// settled prefix.
    fn finalize_blocks(&mut self, abandoned: bool) {
        for block in &mut self.blocks {
            let live_task = block
                .id
                .as_deref()
                .and_then(|id| id.strip_prefix("tool:"))
                .and_then(|call| self.task_calls.get(call))
                .is_some_and(|task| task.phase == adam_protocol::TaskCallPhase::Receipt);
            if abandoned
                && !live_task
                && block.kind == BlockKind::Tool
                && block.status == Some(ToolStatus::Running)
            {
                block.status = Some(ToolStatus::Error);
                block.result = Some("interrupted".to_string());
                block.live = Some(false);
                continue;
            }
            let awaiting = matches!(
                block.status,
                Some(ToolStatus::Approval) | Some(ToolStatus::Running)
            );
            let pending_auth = block.kind == BlockKind::ConnectionAuth && block.live == Some(true);
            // Background and provisionally completed subagent sections stay mutable across
            // parent turns; the pump settles them itself.
            let mutable_subagent = block.subagent_call_id.as_ref().is_some_and(|call_id| {
                self.background_subagent_call_ids.contains(call_id)
                    || self.provisional_subagent_call_ids.contains(call_id)
            });
            // A command's echo settles only with its own outcome.
            let pending_command_echo =
                self.pending_command_echo && block.id.as_deref() == Some(COMMAND_ECHO_BLOCK_ID);
            if awaiting || pending_auth || mutable_subagent || pending_command_echo {
                continue;
            }
            block.live = Some(false);
        }
    }

    /// The idle-stream end of eve's `renderIdleStream`: finalize what the wake turn opened,
    /// treating a cancelled wake turn as abandoned.
    fn finalize_idle_blocks(&mut self) {
        let cancelled = self.turn.as_ref().is_some_and(|turn| turn.cancelled);
        self.finalize_blocks(cancelled);
    }

    /// eve's `#applyStreamEvent`: folds one turn event into the block list.
    fn apply_stream_event(&mut self, event: &AgentTUIStreamEvent) {
        self.apply_stream_event_inner(event, false)
    }

    fn apply_stream_event_inner(&mut self, event: &AgentTUIStreamEvent, owned_task: bool) {
        use AgentTUIStreamEvent as Event;
        // eve's `updateTurnActivity` decides what the activity line says next.
        if let Some(turn) = self.turn.as_mut() {
            match event {
                Event::TurnStart { .. }
                | Event::StepStart { .. }
                | Event::ReasoningDelta { .. } => {
                    turn.generating = false;
                }
                Event::AssistantDelta { .. } => {
                    turn.generating = true;
                }
                Event::ToolCallPreparing { tool_call_id, .. } => {
                    turn.generating = true;
                    turn.preparing.insert(tool_call_id.clone());
                }
                Event::AssistantComplete { text, .. } => {
                    if text.as_deref().is_some_and(|text| !text.trim().is_empty()) {
                        turn.generating = true;
                    }
                }
                Event::ToolCall { tool_call_id, .. } => {
                    turn.preparing.remove(tool_call_id);
                    if !turn.tool_ids.contains(tool_call_id) {
                        turn.tool_ids.push(tool_call_id.clone());
                    }
                    turn.running_tools.insert(tool_call_id.clone());
                    turn.generating = false;
                }
                Event::ToolResult { tool_call_id, .. }
                | Event::ToolError { tool_call_id, .. }
                | Event::ToolRejected { tool_call_id, .. } => {
                    turn.running_tools.remove(tool_call_id);
                }
                _ => {}
            }
            self.status = turn.activity_label().to_string();
        }

        match event {
            // A new model turn forgets the previous turn's resolved dynamic model; a continuation
            // of the same turn keeps it (eve's `#modelTurnId`).
            Event::TurnStart { turn_id } => {
                if self.model_turn_id.as_deref() != Some(turn_id.as_str()) {
                    self.model_turn_id = Some(turn_id.clone());
                    self.resolved_model_id = None;
                }
            }
            Event::StepStart { model_id } => {
                self.resolved_model_id = model_id.as_ref().and_then(|id| {
                    let clipped: String = id.chars().take(256).collect();
                    let cleaned = strip_terminal_controls(&clipped)
                        .split_whitespace()
                        .collect::<Vec<_>>()
                        .join(" ");
                    (!cleaned.is_empty()).then_some(cleaned)
                });
            }
            Event::StepFinish { usage } => {
                // Step usage reports are per-step deltas, so summing them yields true session
                // totals; `finish` replays the last step's usage and is not summed.
                if let Some(diagnostics) = &self.diagnostics {
                    diagnostics.record_step_usage(
                        usage.and_then(|usage| usage.input_tokens),
                        usage.and_then(|usage| usage.output_tokens),
                    );
                }
                self.sweep_preparing_tool_blocks();
                if let Some(usage) = usage {
                    self.turn_clock
                        .add_usage(usage.input_tokens, usage.output_tokens);
                }
            }
            Event::AssistantDelta { id, delta } => {
                let text = {
                    let turn = self.turn.get_or_insert_with(RenderTurnState::default);
                    let text = turn.text.entry(id.clone()).or_default();
                    text.push_str(&strip_terminal_controls(delta));
                    text.clone()
                };
                self.upsert_block(Block {
                    kind: BlockKind::Assistant,
                    id: Some(format!("assistant:{id}")),
                    body: Some(text),
                    live: Some(true),
                    ..Block::default()
                });
            }
            Event::AssistantComplete { id, text } => {
                let body = text.as_deref().map(strip_terminal_controls).or_else(|| {
                    self.turn
                        .as_ref()
                        .and_then(|turn| turn.text.get(id).cloned())
                });
                self.upsert_block(Block {
                    kind: BlockKind::Assistant,
                    id: Some(format!("assistant:{id}")),
                    body,
                    live: Some(false),
                    ..Block::default()
                });
            }
            Event::ReasoningDelta { id, delta } => {
                if self.reasoning_mode().is_hidden() {
                    return;
                }
                // Collapsed modes: the trace never reaches the transcript — the live turn bar
                // and the end-of-turn coda carry the turn's progress.
                if self.reasoning_mode() != TerminalPartDisplayMode::Full {
                    let turn = self.turn.get_or_insert_with(RenderTurnState::default);
                    turn.reasoning
                        .entry(id.clone())
                        .or_default()
                        .push_str(&strip_terminal_controls(delta));
                    return;
                }
                let text = {
                    let turn = self.turn.get_or_insert_with(RenderTurnState::default);
                    let text = turn.reasoning.entry(id.clone()).or_default();
                    text.push_str(&strip_terminal_controls(delta));
                    text.clone()
                };
                self.upsert_block(Block {
                    kind: BlockKind::Reasoning,
                    id: Some(format!("reasoning:{id}")),
                    body: Some(text),
                    collapsed: Some(self.reasoning_mode() == TerminalPartDisplayMode::Collapsed),
                    live: Some(true),
                    ..Block::default()
                });
            }
            Event::ReasoningComplete { id } => {
                if self.reasoning_mode() != TerminalPartDisplayMode::Full {
                    return;
                }
                let body = self
                    .turn
                    .as_ref()
                    .and_then(|turn| turn.reasoning.get(id).cloned());
                self.upsert_block(Block {
                    kind: BlockKind::Reasoning,
                    id: Some(format!("reasoning:{id}")),
                    body,
                    // `auto-collapsed` folds a reasoning part away the moment it settles.
                    collapsed: Some(!self.reasoning_mode().shows_body(true)),
                    live: Some(false),
                    ..Block::default()
                });
            }
            Event::ToolCallPreparing {
                tool_call_id,
                tool_name,
            } => self.render_native_tool_block(
                tool_call_id,
                tool_name,
                None,
                None,
                ToolStatus::Running,
                None,
                true,
            ),
            Event::ToolCall {
                tool_call_id,
                tool_name,
                input,
            } => {
                if self
                    .task_calls
                    .get(tool_call_id)
                    .is_some_and(|task| self.model_turn_id.as_ref() == Some(&task.turn_id))
                {
                    return;
                }
                if let Some(turn) = &self.model_turn_id {
                    self.tool_turns.insert(tool_call_id.clone(), turn.clone());
                }
                if let Some(diagnostics) = &self.diagnostics {
                    diagnostics.record_tool_call(tool_name);
                }
                self.render_native_tool_block(
                    tool_call_id,
                    tool_name,
                    Some(input.clone()),
                    None,
                    ToolStatus::Running,
                    None,
                    false,
                );
            }
            Event::TaskResult { result } => self.apply_task_result(result),
            Event::ToolApprovalRequest { tool_call_id, .. } => {
                self.set_tool_status(tool_call_id, ToolStatus::Approval);
            }
            Event::ToolResult {
                tool_call_id,
                output,
            } => {
                if !owned_task && self.task_calls.contains_key(tool_call_id) {
                    return;
                }
                if let Some(tool_name) = self.tool_name_of(tool_call_id) {
                    self.render_native_tool_block(
                        tool_call_id,
                        &tool_name,
                        None,
                        Some(output.clone()),
                        ToolStatus::Done,
                        None,
                        false,
                    );
                }
            }
            Event::ToolError {
                tool_call_id,
                error_text,
            } => {
                if !owned_task && self.task_calls.contains_key(tool_call_id) {
                    return;
                }
                // Tool failures reach the diagnostic log even when tool display is hidden.
                if let Some(diagnostics) = &self.diagnostics {
                    let subject = self
                        .tool_name_of(tool_call_id)
                        .unwrap_or_else(|| tool_call_id.clone());
                    diagnostics.append(crate::diagnostics::DevDiagnosticEntry {
                        source: "tool".to_string(),
                        summary: Some(format!("{subject} failed")),
                        detail: error_text.clone(),
                        hint: None,
                    });
                }
                if let Some(tool_name) = self.tool_name_of(tool_call_id) {
                    self.render_native_tool_block(
                        tool_call_id,
                        &tool_name,
                        None,
                        None,
                        ToolStatus::Error,
                        Some(error_text.clone()),
                        false,
                    );
                }
            }
            Event::ToolRejected {
                tool_call_id,
                reason,
            } => {
                if let Some(tool_name) = self.tool_name_of(tool_call_id) {
                    self.render_native_tool_block(
                        tool_call_id,
                        &tool_name,
                        None,
                        None,
                        ToolStatus::Denied,
                        Some(reason.clone()),
                        false,
                    );
                }
            }
            Event::Error {
                error_text,
                hint,
                detail,
            } => {
                // eve's `#addErrorBlock`: every error block lands in the diagnostic log, detail
                // or not, with the hint as its own field; the transcript then points at the log
                // instead of dumping the detail.
                let body = strip_terminal_controls(error_text);
                let hint = hint.as_deref().map(strip_terminal_controls);
                let detail = detail.as_deref().map(strip_terminal_controls);
                let detail = match &self.diagnostics {
                    Some(diagnostics) => {
                        diagnostics.append(crate::diagnostics::DevDiagnosticEntry {
                            source: "workflow".to_string(),
                            summary: Some(format!("Error: {body}")),
                            detail: detail.clone().unwrap_or_else(|| body.clone()),
                            hint: hint.clone(),
                        });
                        detail.map(|_| format!("details: {}", diagnostics.display_path()))
                    }
                    None => detail,
                };
                self.push_block(Block {
                    kind: BlockKind::Error,
                    body: Some(body),
                    hint,
                    detail,
                    live: Some(false),
                    ..Block::default()
                });
            }
            Event::TurnCancelled => {
                let Some(turn) = self.turn.as_mut() else {
                    return;
                };
                turn.cancelled = true;
                // A cancellation nobody asked for through THIS prompt — a stale cancel from the
                // previous turn landing late, or `/cancel` from another client — must not eat
                // the submitted message: hand it back as the next draft.
                if !self.cancel_requested_by_user
                    && self.stream_draft.is_empty()
                    && let Some(prompt) = self.current_submitted_prompt.clone()
                {
                    self.stream_draft = LineState::new(prompt);
                    self.push_block(Block {
                        kind: BlockKind::Notice,
                        body: Some(live_input::CANCELLED_FROM_OUTSIDE.to_string()),
                        live: Some(false),
                        ..Block::default()
                    });
                }
            }
            // The finish event repeats the last step's usage; the turn total already has it.
            Event::Finish { .. } => {}
        }
        if matches!(
            event,
            Event::ToolCall { .. }
                | Event::ToolApprovalRequest { .. }
                | Event::ToolResult { .. }
                | Event::ToolError { .. }
                | Event::ToolRejected { .. }
        ) {
            self.sync_native_tool_block_liveness();
        }
    }

    fn apply_task_result(&mut self, result: &adam_protocol::ActionResultData) {
        let Some(task) = result.task.as_deref() else {
            return;
        };
        if !task.matches_result(result)
            || self
                .tool_turns
                .get(&task.call_id)
                .is_none_or(|turn| turn != &task.turn_id)
            || self.task_calls.get(&task.call_id).is_some_and(|previous| {
                !previous.same_owner(task)
                    || previous.phase == adam_protocol::TaskCallPhase::Outcome
                    || task.phase == adam_protocol::TaskCallPhase::Receipt
            })
        {
            return;
        }
        self.task_calls.insert(task.call_id.clone(), task.clone());
        if task.phase == adam_protocol::TaskCallPhase::Receipt {
            if let Some(name) = self.tool_name_of(&task.call_id) {
                self.render_native_tool_block(
                    &task.call_id,
                    &name,
                    None,
                    Some(serde_json::Value::Null),
                    ToolStatus::Running,
                    None,
                    false,
                );
                self.sync_native_tool_block_liveness();
            }
            return;
        }
        let event = if result.status == adam_protocol::ActionResultStatus::Completed {
            AgentTUIStreamEvent::ToolResult {
                tool_call_id: task.call_id.clone(),
                output: result.result.output().clone(),
            }
        } else {
            AgentTUIStreamEvent::ToolError {
                tool_call_id: task.call_id.clone(),
                error_text: crate::client_turns::format_action_result_error(result),
            }
        };
        self.apply_stream_event_inner(&event, true);
    }

    /// The tool name behind a call id, from the block that carries it.
    /// The tool block for `id`, live or already committed to scrollback (eve's
    /// `#resolveNativeToolState` falling back from `turnState.tools` to `#blockById`, which,
    /// unlike this renderer's own `blocks`, never prunes a settled entry). A later lifecycle
    /// event — a result arriving in the next `render_stream` pass after its call already
    /// committed — must still find the call it belongs to.
    fn find_block(&self, id: &str) -> Option<&Block> {
        if let Some(index) = self.block_index.get(id).copied()
            && let Some(block) = self.blocks.get(index)
        {
            return Some(block);
        }
        self.transcript_blocks
            .iter()
            .rev()
            .find(|block| block.id.as_deref() == Some(id))
    }

    fn tool_name_of(&self, tool_call_id: &str) -> Option<String> {
        let id = format!("tool:{tool_call_id}");
        self.find_block(&id)
            .and_then(|block| block.tool_name.clone())
            .or_else(|| self.tool_names.get(tool_call_id).cloned())
    }

    /// Feeds the file-content cache from the call and derives the presentation context a write
    /// needs for its diff (eve's `#toolPresentationContext`).
    fn tool_presentation_context(
        &mut self,
        tool_call_id: &str,
        tool_name: &str,
        input: Option<&adam_protocol::json::JsonValue>,
        output: Option<&adam_protocol::json::JsonValue>,
    ) -> Option<crate::tool_presentation::ToolPresentationContext> {
        if let Some(output) = output {
            self.file_contents.observe_read(output);
        }
        let mut context = crate::tool_presentation::ToolPresentationContext::default();
        if self
            .local_subagent_names
            .contains(crate::tool_presentation::tool_base_name(tool_name))
        {
            context.is_subagent = true;
        }
        let Some(write) = crate::tool_presentation::read_write_file_input(tool_name, input) else {
            return context.is_subagent.then_some(context);
        };
        let previous = self
            .file_contents
            .observe_write(&write.path, &write.content, tool_call_id);
        if previous.is_some() {
            context.previous_content = previous;
        }
        if let Some(existed) = output
            .and_then(|output| output.as_object())
            .and_then(|object| object.get("existed"))
            .and_then(|existed| existed.as_bool())
        {
            context.existed = Some(existed);
        }
        Some(context)
    }

    /// Upserts one tool call's row from its current lifecycle state — call, settlement, or
    /// approval — through the presentation layer, unless a subagent section already owns the
    /// call or the `/tools` display mode hides it (eve's `#upsertNativeTool` +
    /// `renderNativeToolBlock`).
    #[allow(clippy::too_many_arguments)]
    fn render_native_tool_block(
        &mut self,
        tool_call_id: &str,
        tool_name: &str,
        input: Option<adam_protocol::json::JsonValue>,
        output: Option<adam_protocol::json::JsonValue>,
        status: ToolStatus,
        error_text: Option<String>,
        preparing: bool,
    ) {
        if self.tools_mode().is_hidden() || self.child_tool_call_ids.contains(tool_call_id) {
            return;
        }
        // The question surface is the whole story of an `ask_question` call; a tool block
        // beside it would narrate the same thing twice.
        if crate::tool_presentation::tool_base_name(tool_name) == "ask_question" {
            return;
        }
        let id = format!("tool:{tool_call_id}");
        let existing = self.find_block(&id).cloned();
        let existing = existing.as_ref();
        let input = input
            .or_else(|| existing.and_then(|block| block.tool_input.clone()))
            .or_else(|| self.tool_inputs.get(tool_call_id).cloned());
        // A `todo` replacement write paints the pinned panel instead of a transcript row
        // (eve's `#applyTodoToolCall`, keyed off the call's input on every lifecycle event).
        if !preparing
            && let Some(items) = crate::todo_panel::read_todo_tool_items(tool_name, input.as_ref())
        {
            self.tool_names
                .insert(tool_call_id.to_string(), tool_name.to_string());
            self.tool_inputs
                .insert(tool_call_id.to_string(), input.clone().unwrap_or_default());
            self.apply_todo_items(items);
            return;
        }
        self.parent_tool_block_ids
            .insert(tool_call_id.to_string(), id.clone());
        let output = output.or_else(|| existing.and_then(|block| block.tool_output.clone()));

        let context = self.tool_presentation_context(
            tool_call_id,
            tool_name,
            input.as_ref(),
            output.as_ref(),
        );
        let presentation = if preparing {
            crate::tool_presentation::present_preparing_tool(tool_name, context.as_ref())
        } else {
            crate::tool_presentation::present_tool(tool_name, input.as_ref(), context.as_ref())
        };

        let mut block = Block {
            kind: BlockKind::Tool,
            id: Some(id),
            title: Some(strip_terminal_controls(&presentation.title)),
            subtitle: Some(strip_terminal_controls(&presentation.subtitle)),
            status: Some(status),
            live: Some(matches!(status, ToolStatus::Running | ToolStatus::Approval)),
            expanded: Some(self.tools_mode() == TerminalPartDisplayMode::Full),
            tool_input: input,
            tool_name: Some(tool_name.to_string()),
            tool_group: presentation.group,
            ..Block::default()
        };
        if let Some(done_title) = &presentation.done_title {
            block.done_title = Some(strip_terminal_controls(done_title));
        }
        if let Some(detail) = presentation.detail {
            block.detail_lines = Some(detail);
            block.keep_detail_when_done = Some(presentation.keep_detail_when_done);
        }
        if let Some(output) = output.clone() {
            block.result = presentation.summarize_result.summarize(Some(&output));
            block.tool_output = Some(output);
        } else if let Some(error_text) = &error_text {
            block.result = Some(strip_terminal_controls(error_text));
        }
        self.upsert_block(block);
    }

    /// Moves an existing tool row to `status` without touching its call payload.
    fn set_tool_status(&mut self, tool_call_id: &str, status: ToolStatus) {
        let id = format!("tool:{tool_call_id}");
        let Some(index) = self.block_index.get(&id).copied() else {
            return;
        };
        if let Some(block) = self.blocks.get_mut(index) {
            block.status = Some(status);
            block.live = Some(matches!(status, ToolStatus::Running | ToolStatus::Approval));
        }
    }

    /// Recomputes the `/` popup for the current draft.
    fn refresh_typeahead(&mut self) {
        let commands: Vec<crate::prompt_commands::PromptCommandSpec> = self
            .available_prompt_commands
            .iter()
            .map(|spec| **spec)
            .collect();
        self.typeahead = Some(typeahead_for(
            &commands,
            self.editor.text(),
            self.typeahead.as_ref(),
        ));
        self.sync_argument_typeahead(&commands);
    }

    /// eve's `#syncTypeahead`'s argument-catalog half: recomputes the live argument drawer for
    /// the current draft, starting a catalog fetch the first time a typeahead-capable command's
    /// argument is reached (eve fetches once per command name and caches it for the renderer's
    /// lifetime). [`TerminalRenderer::spawn_argument_catalog_fetch`] does the actual fetching —
    /// this only records that one is needed, since spawning needs the shared, lockable state
    /// handle and a runtime this `&mut self` method does not have.
    fn sync_argument_typeahead(&mut self, commands: &[crate::prompt_commands::PromptCommandSpec]) {
        let Some(command) =
            crate::argument_typeahead::argument_typeahead_command(commands, self.editor.text())
        else {
            self.argument_typeahead = None;
            return;
        };
        if self.argument_suggestions.is_none() {
            self.argument_typeahead = None;
            return;
        }
        match self.argument_catalogs.get(&command) {
            None => {
                self.argument_catalogs.insert(
                    command.clone(),
                    ArgumentCatalogState::Loading {
                        started_at_ms: self.ambient.now_ms(),
                    },
                );
                self.pending_argument_fetch = Some(command);
                self.argument_typeahead = None;
            }
            Some(ArgumentCatalogState::Loading { .. }) => {
                self.argument_typeahead = None;
            }
            Some(ArgumentCatalogState::Ready(suggestions)) => {
                self.argument_typeahead = crate::argument_typeahead::argument_typeahead_for(
                    commands,
                    self.editor.text(),
                    suggestions,
                    self.argument_typeahead.as_ref(),
                );
            }
        }
    }

    /// The open argument drawer, only once it has at least one row (eve's inline
    /// `() => this.#argumentTypeahead?.suggestions.length ? this.#argumentTypeahead : undefined`).
    fn open_argument_typeahead(
        &self,
    ) -> Option<&crate::argument_typeahead::ArgumentTypeaheadState> {
        self.argument_typeahead
            .as_ref()
            .filter(|state| !state.suggestions.is_empty())
    }
}

/// The two-cell lead every pinned panel shares with the transcript's tool column.
///
/// Re-exported here because eve's renderer reaches for it directly when it composes footer rows.
pub const FOOTER_COLUMN_LEAD: &str = TOOL_COLUMN_LEAD;

/// The width a rendered row occupies, for callers checking the renderer's own geometry.
#[must_use]
pub fn row_width(line: &Line<'_>) -> usize {
    line_width(line)
}

/// `/info`'s drawer rows: `text` with ANSI stripped, wrapped to the drawer's width and indented
/// two cells (eve's `infoRows`).
fn info_panel_rows(text: &str, width: usize) -> Vec<Line<'static>> {
    let plain = crate::terminal_text::strip_ansi(text);
    let wrap_width = width.saturating_sub(4).max(1);
    let mut rows = Vec::new();
    for logical in plain.split('\n') {
        let line = Line::from(logical.to_string());
        for wrapped in crate::terminal_text::wrap_visible_line(&line, wrap_width) {
            let mut spans = vec![Span::raw("  ")];
            spans.extend(wrapped.spans);
            rows.push(Line::from(spans));
        }
    }
    rows
}

/// Maps a child tool's lifecycle onto the transcript's [`crate::blocks::ToolStatus`].
fn subagent_tool_status(status: SubagentToolStatus) -> ToolStatus {
    match status {
        SubagentToolStatus::Preparing | SubagentToolStatus::Executing => ToolStatus::Running,
        SubagentToolStatus::ApprovalRequested => ToolStatus::Approval,
        SubagentToolStatus::Done => ToolStatus::Done,
        SubagentToolStatus::Failed => ToolStatus::Error,
        SubagentToolStatus::Rejected => ToolStatus::Denied,
    }
}

/// eve's `connectionAuthTerminalMessage`: the one-line outcome a settled authorization shows in
/// place of its challenge.
fn connection_auth_terminal_message(state: ConnectionAuthState) -> Option<&'static str> {
    use adam_protocol::message::AuthorizationOutcome;
    match state {
        ConnectionAuthState::Settled(AuthorizationOutcome::Authorized) => {
            Some("Authorization complete")
        }
        ConnectionAuthState::Settled(AuthorizationOutcome::Declined) => {
            Some("Authorization declined")
        }
        ConnectionAuthState::Settled(AuthorizationOutcome::Failed) => Some("Authorization failed"),
        ConnectionAuthState::Settled(AuthorizationOutcome::TimedOut) => {
            Some("Authorization timed out")
        }
        ConnectionAuthState::Required | ConnectionAuthState::Pending => None,
    }
}

/// eve's `formatConnectionAuthContent`: the sign-in panel's body — the description, then the
/// challenge's `URL:` / `Code:` / `Expires:` lines and instructions while the authorization is
/// open, or the terminal outcome once it settles; a `Reason:` line either way.
fn format_connection_auth_content(update: &ConnectionAuthUpdate) -> String {
    let strip = strip_terminal_controls;
    let mut lines: Vec<String> = Vec::new();
    match connection_auth_terminal_message(update.state) {
        Some(message) => lines.push(message.to_string()),
        None => {
            let description = strip(&update.description);
            if !description.is_empty() {
                lines.push(description);
            }
            if let Some(challenge) = &update.challenge {
                let present = |value: &Option<String>| {
                    value
                        .as_deref()
                        .filter(|value| !value.is_empty())
                        .map(strip)
                };
                if let Some(url) = present(&challenge.url) {
                    lines.push(format!("URL: {url}"));
                }
                if let Some(code) = present(&challenge.user_code) {
                    lines.push(format!("Code: {code}"));
                }
                if let Some(expires_at) = present(&challenge.expires_at) {
                    lines.push(format!("Expires: {expires_at}"));
                }
                if let Some(instructions) = present(&challenge.instructions) {
                    lines.push(instructions);
                }
            }
        }
    }
    if let Some(reason) = &update.reason {
        let reason = strip(reason);
        if !reason.is_empty() {
            lines.push(format!("Reason: {reason}"));
        }
    }
    lines.join("\n")
}

/// The renderer's own view onto a subagent section (eve's `TerminalRenderer#subagents`).
///
/// Each call becomes one `※`-headed section keyed by its call id; its child steps and tool rows
/// are keyed underneath it, so a late update lands in place instead of appending a duplicate.
struct RendererSubagents {
    state: Arc<Mutex<RendererState>>,
    mode: TerminalPartDisplayMode,
}

impl RendererSubagents {
    fn section_id(call_id: &str) -> String {
        format!("subagent:{call_id}")
    }
}

impl SubagentView for RendererSubagents {
    fn begin(&self, call_id: &str, name: &str) {
        if self.mode.is_hidden() {
            return;
        }
        let mut state = self.state.lock();
        state.ensure_subagent_header(call_id, name);
        // Re-opening a completed section (a HITL-parked child resuming) clears its Done mark.
        if let Some(index) = state.block_index.get(&Self::section_id(call_id)).copied()
            && let Some(header) = state.blocks.get_mut(index)
        {
            if header.status == Some(ToolStatus::Done) {
                header.status = None;
            }
            header.live = Some(true);
        }
        state.provisional_subagent_call_ids.remove(call_id);
        state.paint();
    }

    fn background(&self, call_id: &str) {
        // A background receipt closes the model tool call, not the child: mark the header
        // running so turn finalization cannot commit it before the child pump folds in its later
        // events, and move the cohort to the live edge (eve's `backgroundSubagent`).
        let mut state = self.state.lock();
        let id = Self::section_id(call_id);
        if state.committed_ids.contains(&id) {
            return;
        }
        let Some(index) = state.block_index.get(&id).copied() else {
            return;
        };
        state.update_sequence += 1;
        let sequence = state.update_sequence;
        if let Some(block) = state.blocks.get_mut(index) {
            block.live = Some(true);
            block.status = Some(ToolStatus::Running);
            block.subtitle = Some("background".to_string());
            block.update_seq = Some(sequence);
        }
        let newly_background = state
            .background_subagent_call_ids
            .insert(call_id.to_string());
        if newly_background {
            let (cohort, rest): (Vec<Block>, Vec<Block>) = std::mem::take(&mut state.blocks)
                .into_iter()
                .partition(|block| block.subagent_call_id.as_deref() == Some(call_id));
            state.blocks = rest;
            state.blocks.extend(cohort);
            state.reindex();
        }
        state.paint();
    }

    fn upsert_step(&self, update: SubagentStepUpdate) {
        if let Some(diagnostics) = self.state.lock().diagnostics.clone() {
            diagnostics.record_subagent_dispatch(&update.call_id);
        }
        if self.mode.is_hidden() {
            return;
        }
        let reasoning = strip_terminal_controls(&update.reasoning)
            .trim()
            .to_string();
        let message = strip_terminal_controls(&update.message).trim().to_string();
        if reasoning.is_empty() && message.is_empty() {
            return;
        }
        let mut state = self.state.lock();
        state.ensure_subagent_header(&update.call_id, &update.subagent_name);
        if self.mode == TerminalPartDisplayMode::Collapsed {
            state.paint();
            return;
        }
        state.upsert_subagent_block(Block {
            kind: BlockKind::SubagentStep,
            id: Some(format!(
                "subagent-step:{}:{}",
                update.call_id, update.section_key
            )),
            depth: Some(1),
            subagent_call_id: Some(update.call_id.clone()),
            reasoning: Some(reasoning),
            body: Some(message),
            // Child prose collapses to one activity row; `--subagents full` keeps the verbatim
            // text.
            collapsed: Some(self.mode != TerminalPartDisplayMode::Full),
            live: Some(!update.finalized),
            ..Block::default()
        });
        state.paint();
    }

    fn upsert_tool(&self, update: SubagentToolUpdate) {
        if let Some(diagnostics) = self.state.lock().diagnostics.clone() {
            diagnostics.record_subagent_dispatch(&update.call_id);
            // Captured before the display guards: hidden or collapsed subagent views must not
            // keep tool failures out of the diagnostic log.
            if matches!(update.status, SubagentToolStatus::Failed)
                && let Some(error_text) = &update.error_text
            {
                diagnostics.append(crate::diagnostics::DevDiagnosticEntry {
                    source: "tool".to_string(),
                    summary: Some(format!(
                        "{} failed (subagent {})",
                        update.tool_name, update.subagent_name
                    )),
                    detail: error_text.clone(),
                    hint: None,
                });
            }
        }
        if self.mode.is_hidden() {
            return;
        }
        let mut state = self.state.lock();
        state.ensure_subagent_header(&update.call_id, &update.subagent_name);
        if self.mode == TerminalPartDisplayMode::Collapsed {
            state.paint();
            return;
        }
        // Subagents share the session's sandbox, so their reads and writes feed the same
        // file-content cache and their write blocks diff the same way (eve's `upsertSubagentTool`
        // via the shared `#toolPresentationContext`).
        let input = Some(update.input.clone());
        let preparing = matches!(update.status, SubagentToolStatus::Preparing);
        let context = state.tool_presentation_context(
            &update.child_call_id,
            &update.tool_name,
            input.as_ref(),
            update.output.as_ref(),
        );
        let presentation = if preparing {
            crate::tool_presentation::present_preparing_tool(&update.tool_name, context.as_ref())
        } else {
            crate::tool_presentation::present_tool(
                &update.tool_name,
                input.as_ref(),
                context.as_ref(),
            )
        };
        let status = subagent_tool_status(update.status);
        let mut block = Block {
            kind: BlockKind::SubagentTool,
            id: Some(format!(
                "subagent-tool:{}:{}",
                update.call_id, update.child_call_id
            )),
            depth: Some(1),
            subagent_call_id: Some(update.call_id.clone()),
            title: Some(strip_terminal_controls(&presentation.title)),
            subtitle: Some(strip_terminal_controls(&presentation.subtitle)),
            status: Some(status),
            live: Some(matches!(status, ToolStatus::Running | ToolStatus::Approval)),
            expanded: Some(state.display.subagents == TerminalPartDisplayMode::Full),
            tool_input: Some(update.input.clone()),
            tool_name: Some(update.tool_name.clone()),
            tool_group: presentation.group,
            ..Block::default()
        };
        if let Some(done_title) = &presentation.done_title {
            block.done_title = Some(strip_terminal_controls(done_title));
        }
        if let Some(detail) = presentation.detail {
            block.detail_lines = Some(detail);
            block.keep_detail_when_done = Some(presentation.keep_detail_when_done);
        }
        if let Some(output) = update.output.clone() {
            block.result = presentation.summarize_result.summarize(Some(&output));
            block.tool_output = Some(output);
        } else if let Some(error_text) = &update.error_text {
            block.result = Some(strip_terminal_controls(error_text));
        }
        let call_id = update.call_id.clone();
        state.upsert_subagent_block(block);
        state.sync_subagent_child_liveness(&call_id);
        state.paint();
    }

    fn remove_tool(&self, call_id: &str, child_call_id: &str) {
        let mut state = self.state.lock();
        let id = format!("subagent-tool:{call_id}:{child_call_id}");
        if let Some(index) = state.block_index.remove(&id)
            && index < state.blocks.len()
        {
            state.blocks.remove(index);
            state.reindex();
        }
        state.paint();
    }

    fn complete(&self, call_id: &str, authoritative: bool) {
        let mut state = self.state.lock();
        // eve's `completeSubagent`: an authoritative completion settles every row of the run so
        // it commits as one unit; a provisional one (the child's own boundary, before the
        // parent's `subagent.completed`) keeps the section live until that arrives.
        if authoritative {
            state.background_subagent_call_ids.remove(call_id);
            state.provisional_subagent_call_ids.remove(call_id);
        } else {
            state
                .provisional_subagent_call_ids
                .insert(call_id.to_string());
        }
        let Some(index) = state.block_index.get(&Self::section_id(call_id)).copied() else {
            return;
        };
        if let Some(header) = state.blocks.get_mut(index) {
            header.status = Some(ToolStatus::Done);
        }
        for block in &mut state.blocks {
            if block.subagent_call_id.as_deref() == Some(call_id) {
                block.live = Some(!authoritative);
            }
        }
        state.paint();
    }

    fn mark_child_tool_call_id(&self, call_id: &str) {
        // The parent-level row for a child-owned call is suppressed: the section already shows
        // it, and painting both would duplicate the call.
        let mut state = self.state.lock();
        state.child_tool_call_ids.insert(call_id.to_string());
        state.blocks.retain(|block| {
            !(block.kind == BlockKind::Tool
                && block.id.as_deref() == Some(&format!("tool:{call_id}")))
        });
        state.reindex();
        state.paint();
    }
}

/// eve's `TerminalRenderer#openTraceViewer` / `#closeTraceViewer`: the `/traces` viewer on the
/// alternate screen, owning the keyboard until the user closes it. The transcript's live region
/// stays untouched underneath (the terminal restores it on exit), so closing just repaints.
impl TraceViewerRenderer for TerminalRenderer {
    fn open(
        &self,
        store: crate::trace_store::SharedTraceStore,
        options: crate::traces::trace_viewer_session::TraceViewerOpenOptions,
    ) -> crate::trace_store::TraceFuture<'_, ()> {
        Box::pin(async move {
            use crate::traces::trace_viewer_session::{
                TraceViewerSession, TraceViewerSessionOptions,
            };
            let (theme, ambient) = {
                let mut state = self.state.lock();
                if state.alt_screen || !state.interactive || state.shut_down {
                    return;
                }
                state.alt_screen = true;
                let _ = state
                    .screen
                    .enter_alt_screen(crate::screen::AltScreenOptions::default());
                (state.theme, state.ambient.clone())
            };
            let paint_state = self.state.clone();
            let size_state = self.state.clone();
            let env = ambient.env.clone();
            let session = TraceViewerSession::new(TraceViewerSessionOptions {
                session_id: options.session_id,
                reference: options.reference,
                theme,
                paint: Arc::new(move |rows| {
                    let mut state = paint_state.lock();
                    if !state.alt_screen {
                        return;
                    }
                    let _ = state.screen.paint_alt_screen(&rows);
                    let _ = state.screen.flush();
                }),
                dimensions: Arc::new(move || {
                    let (columns, rows) = size_state.lock().screen.size();
                    (usize::from(columns), usize::from(rows))
                }),
                tracing_disabled: env.var("EVE_TRACES").as_deref() == Some("off"),
                store,
                copy_text: Some(Arc::new(move |text: String| {
                    // Node's `process.platform` spelling, which the clipboard table keys on.
                    let platform = match std::env::consts::OS {
                        "macos" => "darwin",
                        "windows" => "win32",
                        other => other,
                    };
                    crate::clipboard::copy_text_to_clipboard(
                        &text,
                        platform,
                        env.as_ref(),
                        &mut |_| {},
                    );
                })),
                terminal_background: None,
                clock: ambient.clock.clone(),
                sleeper: ambient.sleeper.clone(),
            });
            session.start();
            loop {
                let Some(key) = self.next_key().await else {
                    break;
                };
                if session.handle_key(&key) {
                    break;
                }
            }
            session.dispose();
            let mut state = self.state.lock();
            state.alt_screen = false;
            let _ = state.screen.leave_alt_screen();
            // The main screen comes back exactly as it was, so a normal paint re-anchors.
            state.paint();
        })
    }
}

impl AgentTUIRenderer for TerminalRenderer {
    fn pump_setup_input<'a>(&'a self) -> RendererFuture<'a, ()> {
        Box::pin(self.run_setup_pump())
    }

    fn render_agent_header(&self, header: AgentTUIAgentHeader) {
        let mut state = self.state.lock();
        let is_dynamic = |model: Option<&adam_client::agent_info::AgentModel>| {
            model.is_some_and(|model| {
                matches!(
                    model.routing,
                    adam_client::agent_info::ModelRouting::Dynamic { .. }
                )
            })
        };
        let next_model = header.info.as_ref().map(|info| info.agent.model.clone());
        if !is_dynamic(state.agent_model.as_ref()) || !is_dynamic(next_model.as_ref()) {
            state.resolved_model_id = None;
        }
        state.agent_model = next_model;
        let width = state.width();
        state.local_subagent_names = header
            .info
            .as_ref()
            .map(|info| {
                info.subagents
                    .local
                    .iter()
                    .map(|subagent| subagent.entry.name.clone())
                    .collect()
            })
            .unwrap_or_default();
        let rows = crate::agent_header::build_agent_header(&AgentHeaderInput {
            name: Some(header.name.as_str()),
            info: header.info.as_ref(),
            theme: &state.theme,
            width,
        });
        let body = rows
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        // Every source reload re-sends the header; an identical card repeated per reload is noise,
        // so a fresh one commits beneath the transcript only when it actually changed.
        if state.agent_header_body.as_deref() == Some(body.as_str()) {
            state.paint();
            return;
        }
        state.agent_header_body = Some(body.clone());
        state.push_block(Block {
            kind: BlockKind::AgentHeader,
            body: Some(body),
            preformatted: Some(true),
            live: Some(false),
            ..Block::default()
        });
        state.paint();
    }

    fn set_startup_phase(&self, phase: Option<StartupPhase>) {
        let mut state = self.state.lock();
        state.startup_phase = phase;
        state.paint();
    }

    fn render_notice(&self, text: &str) {
        let mut state = self.state.lock();
        state.push_block(Block {
            kind: BlockKind::Notice,
            body: Some(text.to_string()),
            live: Some(false),
            ..Block::default()
        });
        state.paint();
    }

    fn render_session_boundary(&self) {
        let mut state = self.state.lock();
        // The dying turn's coda closes before the boundary; its plan dismisses with it.
        state.commit_turn_stats();
        state.clear_conversation_state();
        let body = format!(
            "{}{} Session restarted, clear context.",
            state.theme.glyph.corner_open,
            state.theme.glyph.dash.repeat(2)
        );
        state.push_block(Block {
            kind: BlockKind::SessionBoundary,
            body: Some(body),
            live: Some(false),
            ..Block::default()
        });
        state.paint();
    }

    fn render_sandbox_log(&self, text: &str) {
        let content = crate::terminal_text::strip_terminal_controls(text);
        let Some(message) = crate::diagnostics::parse_sandbox_log_line(&content) else {
            return;
        };
        let mut state = self.state.lock();
        if let Some(diagnostics) = &state.diagnostics {
            diagnostics.append(crate::diagnostics::DevDiagnosticEntry::new(
                "sandbox",
                message.clone(),
            ));
        }
        state.push_block(Block {
            kind: BlockKind::Sandbox,
            body: Some(message),
            preformatted: Some(true),
            live: Some(false),
            ..Block::default()
        });
        state.paint();
    }

    fn render_setup_warning(&self, text: &str) {
        let mut state = self.state.lock();
        state.setup_attention = Some(text.to_string());
        state.paint();
    }

    fn clear_setup_warning(&self) {
        let mut state = self.state.lock();
        state.setup_attention = None;
        state.paint();
    }

    fn render_command_invocation(&self, text: &str, failed: bool) {
        let content = strip_terminal_controls(text);
        if content.trim().is_empty() {
            return;
        }
        let mut state = self.state.lock();
        state.push_block(Block {
            kind: BlockKind::Command,
            body: Some(content),
            status: Some(if failed {
                ToolStatus::Error
            } else {
                ToolStatus::Done
            }),
            live: Some(false),
            ..Block::default()
        });
        state.paint();
    }

    fn render_command_result(&self, text: &str, tone: ResultTone) {
        // eve's `renderCommandResult`: one result block whatever the tone; only an explicit
        // success promotes it to the `✓` rail.
        let content = crate::terminal_text::strip_ansi(text);
        if content.trim().is_empty() {
            return;
        }
        let mut state = self.state.lock();
        state.push_block(Block {
            kind: BlockKind::Result,
            body: Some(content),
            status: (tone == ResultTone::Success).then_some(ToolStatus::Done),
            live: Some(false),
            ..Block::default()
        });
        state.paint();
    }

    fn begin_command_echo(&self, text: &str) {
        let content = strip_terminal_controls(text);
        if content.trim().is_empty() {
            return;
        }
        let mut state = self.state.lock();
        state.push_command_echo(content);
        state.paint();
    }

    fn finish_command(&self, outcome: CommandFinish) {
        let mut state = self.state.lock();
        match outcome {
            CommandFinish::Dismiss => {
                if state.remove_pending_command_echo() {
                    state.paint();
                }
            }
            CommandFinish::Result { message, summary } => {
                let settled = state.settle_command_echo(summary);
                let content = message
                    .map(|message| crate::terminal_text::strip_ansi(&message))
                    .unwrap_or_default();
                if content.trim().is_empty() {
                    if settled {
                        state.paint();
                    }
                    return;
                }
                state.push_block(Block {
                    kind: BlockKind::Result,
                    body: Some(content),
                    live: Some(false),
                    ..Block::default()
                });
                state.paint();
            }
        }
    }

    fn setup_flow(&self) -> Option<&dyn SetupFlowRenderer> {
        Some(self.prompter.as_ref())
    }

    fn setup_flow_handle(&self) -> Option<Arc<dyn SetupFlowRenderer>> {
        Some(self.prompter.clone())
    }

    fn renders_idle_streams(&self) -> bool {
        true
    }

    fn subagents(&self) -> Option<&dyn SubagentView> {
        Some(self.subagents.as_ref())
    }

    fn subagent_view(&self) -> Option<Arc<dyn SubagentView>> {
        Some(self.subagents.clone())
    }

    fn trace_viewer(&self) -> Option<&dyn TraceViewerRenderer> {
        Some(self)
    }

    fn read_prompt<'a>(
        &'a self,
        options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, Option<String>> {
        Box::pin(async move {
            self.begin_prompt(
                options
                    .initial_draft
                    .as_deref()
                    .map(crate::stream_format::strip_prompt_control_characters),
            );
            loop {
                if self.state.lock().exit_requested {
                    self.end_prompt();
                    return None;
                }
                let Some(key) = self.next_key().await else {
                    self.end_prompt();
                    return None;
                };
                match self.handle_key(&key) {
                    PromptKeyOutcome::Submitted(draft) => {
                        // eve's turn indicator goes `waiting` the moment a prompt is submitted,
                        // so the live turn bar shows before the stream's first event. A command
                        // echoes as its own invocation line (eve pushes the `command` block on
                        // Enter) so the elbow-connected outcome has an invocation to hang
                        // under, and starts no turn.
                        let command = is_prompt_control_command(&draft);
                        if !command {
                            let mut state = self.state.lock();
                            state.start_working();
                            state.turn_clock.arm();
                        }
                        self.end_prompt();
                        if command {
                            // `/help` and `/info` open a transient drawer that settles their own
                            // echo once it closes (eve's `choosePromptCommand`/`showInfoPanel`
                            // both dismiss it through `finishCommand`); every other command still
                            // commits its echo in the same step it is recognized.
                            if matches!(
                                crate::prompt_commands::parse_prompt_command(&draft),
                                Some(
                                    crate::prompt_commands::PromptCommand::Help
                                        | crate::prompt_commands::PromptCommand::Info
                                )
                            ) {
                                self.begin_command_echo(draft.trim());
                            } else {
                                self.render_command_invocation(draft.trim(), false);
                            }
                        }
                        return Some(draft);
                    }
                    PromptKeyOutcome::Exit => {
                        self.end_prompt();
                        return None;
                    }
                    PromptKeyOutcome::Consumed | PromptKeyOutcome::Ignored => {}
                }
            }
        })
    }

    fn take_queued_prompt(&self) -> Option<String> {
        let mut state = self.state.lock();
        let steering = state.message_queue.view().steering;
        let taken = state
            .message_queue
            .take_steering()
            .or_else(|| state.message_queue.take_prompt());
        if taken.is_some() {
            // The echoed user block wears the gutter of the queue it came through.
            state.next_submitted_prompt_origin = Some(if steering {
                crate::blocks::PromptOrigin::Steer
            } else {
                crate::blocks::PromptOrigin::Queue
            });
            state.paint();
        }
        taken
    }

    fn set_session_id(&self, session_id: &str) {
        // Deliberately sticky across `/reset` and interrupt recovery: the parting line echoes the
        // LAST session this TUI talked to, so an interrupted conversation can still be found.
        self.state.lock().session_id = Some(session_id.to_string());
    }

    fn read_tool_approval<'a>(
        &'a self,
        request: AgentTUIToolApprovalRequest,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, AgentTUIToolApprovalResponse> {
        Box::pin(async move {
            let response = self.read_approval_keys(request).await;
            // Answering resumes the turn: the live turn bar shows until the resumed stream
            // arrives (eve's `#startWorking` on either answer).
            let mut state = self.state.lock();
            if !state.exit_requested {
                state.start_working();
                state.paint();
            }
            response
        })
    }

    fn read_input_question<'a>(
        &'a self,
        question: AgentTUIInputQuestion,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, Option<AgentTUIInputQuestionResponse>> {
        Box::pin(async move {
            let answer = self.read_question_keys(question).await;
            // An answered question resumes the turn: the live turn bar shows until the resumed
            // stream arrives (eve's `#startWorking` on resolve).
            if answer.is_some() {
                let mut state = self.state.lock();
                state.start_working();
                state.paint();
            }
            answer
        })
    }

    fn choose_prompt_command<'a>(
        &'a self,
        commands: Vec<&'static crate::prompt_commands::PromptCommandSpec>,
    ) -> RendererFuture<'a, Option<String>> {
        let commands: Vec<crate::prompt_commands::PromptCommandSpec> =
            commands.into_iter().copied().collect();
        Box::pin(self.read_choose_prompt_command_keys(commands))
    }

    fn show_info_panel<'a>(&'a self, text: &str) -> RendererFuture<'a, ()> {
        Box::pin(self.read_info_panel_keys(text.to_string()))
    }

    fn supports_transient_panels(&self) -> bool {
        true
    }

    fn render_stream<'a>(
        &'a self,
        events: Vec<AgentTUIStreamEvent>,
        options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, ()> {
        Box::pin(async move {
            self.render_live_stream(AgentTUIStreamResult::from_events(events), options)
                .await;
        })
    }

    fn render_stream_result<'a>(
        &'a self,
        result: AgentTUIStreamResult,
        options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, AgentTUIStreamOutcome> {
        Box::pin(self.render_live_stream(result, options))
    }

    fn render_idle_stream<'a>(
        &'a self,
        result: AgentTUIStreamResult,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, ()> {
        // eve's `renderIdleStream`: a wake-initiated turn must not replace the active key
        // consumer or clear the draft, so it applies its events as they arrive — the prompt
        // redraws around them exactly as it does for subagent pumps — and then finalizes the
        // blocks it opened without opening or closing the prompt.
        Box::pin(async move {
            use futures::StreamExt;
            let mut events = result.events;
            // The wake turn's activity label is its own (eve keeps it on a local turn state);
            // the prompt's status line comes back untouched once it settles.
            let status = {
                let mut state = self.state.lock();
                state.committed_ids.clear();
                state.turn = Some(RenderTurnState::default());
                state.status.clone()
            };
            while let Some(event) = events.next().await {
                self.apply_stream_event(&event);
            }
            let mut state = self.state.lock();
            state.finalize_idle_blocks();
            state.turn = None;
            state.status = status;
            state.paint();
        })
    }

    fn upsert_connection_auth(&self, update: ConnectionAuthUpdate) {
        let mut state = self.state.lock();
        if state.display.connection_auth.is_hidden() {
            return;
        }
        let body = format_connection_auth_content(&update);
        let live = connection_auth_terminal_message(update.state).is_none();
        state.upsert_block(Block {
            kind: BlockKind::ConnectionAuth,
            id: Some(format!("connection-auth:{}", update.name)),
            title: Some(format!(
                "{} · authorization · {}",
                crate::terminal_text::strip_terminal_controls(&update.name),
                update.state
            )),
            body: (!body.is_empty()).then_some(body),
            preformatted: Some(true),
            live: Some(live),
            ..Block::default()
        });
        state.paint();
    }

    fn set_connection_auth_pending_count(&self, count: usize) {
        let mut state = self.state.lock();
        if count == state.connection_auth_pending {
            return;
        }
        let was_pending = state.connection_auth_pending > 0;
        state.connection_auth_pending = count;
        if count > 0 {
            state.status = STATUS_CONNECTION_AUTH.to_string();
            state.paint();
        } else if was_pending {
            state.status = STATUS_PROCESSING.to_string();
            state.paint();
        }
    }

    fn log_display_mode(&self) -> Option<LogDisplayMode> {
        Some(self.state.lock().logs)
    }

    fn set_log_display_mode(&self, mode: LogDisplayMode) {
        // Captured output is buffered in the block history regardless of mode, so the committed
        // transcript is re-rendered under the new filter and replayed: hiding removes past log
        // lines, showing restores them at their original positions.
        self.state.lock().apply_log_display_mode(mode);
    }

    fn flush_delayed_dev_build_errors(&self) {
        let mut state = self.state.lock();
        if state.delayed_dev_build_error.is_none() {
            return;
        }
        state.flush_delayed_dev_build_error();
        state.paint();
    }

    fn set_vercel_status(&self, status: VercelStatusSnapshot) {
        let mut state = self.state.lock();
        state.vercel_status = Some(status);
        // `paint` self-guards on interactivity, so a probe resolving after shutdown is inert.
        state.paint();
    }

    fn set_remote_connection_status(&self, status: RemoteConnectionSnapshot) {
        let mut state = self.state.lock();
        state.remote_connection = Some(status);
        state.paint();
    }

    fn reset(&self) {
        let mut state = self.state.lock();
        state.blocks.clear();
        state.block_index.clear();
        state.committed_ids.clear();
        state.transcript_blocks.clear();
        state.committed_transcript_rows.clear();
        state.last_committed = None;
        state.todo_items = None;
        state.question = None;
        state.open_approval = None;
        state.stream_draft = LineState::default();
        state.message_queue.reset();
        state.child_tool_call_ids.clear();
        state.background_subagent_call_ids.clear();
        state.provisional_subagent_call_ids.clear();
        state.parent_tool_block_ids.clear();
        state.file_contents.clear();
        state.turn_clock.reset();
        state.turn = None;
        state.streaming = false;
        state.has_user_message = false;
        // eve's `reset` wipes the committed transcript from the screen too: the cleared history
        // is replayed (empty) over a cleared terminal.
        state.replay_transcript();
        // `/reset` resets the conversation, not the workspace: the status line's project and
        // deployment segments outlive it, as does the sticky session id.
        state.paint();
    }

    fn shutdown(&self) {
        let mut state = self.state.lock();
        if state.shut_down {
            return;
        }
        // eve's `#stop`: the transient status-line hints clear, and the in-place rebuild status
        // and any open log run settle first so their last state lands in scrollback instead of
        // vanishing with the live region.
        state.log_level_hint_until_ms = None;
        state.dev_build_status = None;
        state.settle_dev_rebuild_status();
        for block in &mut state.blocks {
            if block.kind == BlockKind::Log && block.id.is_none() {
                block.live = Some(false);
            }
        }
        // This settling paint is teardown, not the session going live.
        let ever_live = state.ever_live;
        state.paint();
        state.ever_live = ever_live;
        state.shut_down = true;
        // eve's `#removeLogCapture`: release the record subscription and keep any partial line.
        if let Some(diagnostics) = state.diagnostics.clone() {
            diagnostics.unsubscribe_log_records();
            for (source, buffer) in [
                ("stdout", std::mem::take(&mut state.stdout_log_buffer)),
                ("stderr", std::mem::take(&mut state.stderr_log_buffer)),
            ] {
                if !buffer.is_empty() {
                    diagnostics.append(crate::diagnostics::DevDiagnosticEntry::new(source, buffer));
                }
            }
        }
        let _ = state.screen.set_live_region(&[]);
        // The parting line: the boot banner's dim counterpart, the session's last scrollback
        // row. Gated on the session having ever gone live and printed at most once (the
        // `shut_down` guard above); it names the session so the conversation can be found again.
        if state.ever_live {
            let wordmark = if state.theme.unicode { "☰eve" } else { "eve" };
            let session = state
                .session_id
                .as_ref()
                .map(|id| format!(" {} session {id}", state.theme.glyph.dot))
                .unwrap_or_default();
            let line = Line::from(state.theme.dim(format!(
                "{wordmark}  v{}{session}",
                env!("CARGO_PKG_VERSION")
            )));
            let _ = state.screen.append(&[line]);
        }
        let _ = state.screen.flush();
        if let Some(waker) = state.answer_waker.take() {
            waker.wake();
        }
        drop(state);
        self.keys_ready.notify_waiters();
    }

    fn suspend_prompt_for_input(&self) {
        let mut state = self.state.lock();
        if !state.input_active {
            return;
        }
        // The suspended draft carries into the prompt that reopens after the request is
        // answered (eve's `#streamDraft = { cursor, text }` of the input).
        state.stream_draft = state.editor.clone();
        state.input_active = false;
        state.prompt_suspended = true;
        state.typeahead = None;
        state.paint();
        drop(state);
        // Wake the prompt's parked key read so `read_prompt` returns.
        self.keys_ready.notify_waiters();
    }

    fn request_interrupt(&self) {
        let mut state = self.state.lock();
        state.interrupted = true;
        state.exit_requested = true;
        state.paint();
        if let Some(waker) = state.answer_waker.take() {
            waker.wake();
        }
        drop(state);
        self.keys_ready.notify_waiters();
    }

    fn exit_requested(&self) -> bool {
        self.state.lock().exit_requested
    }
}

/// A shared handle to the renderer, as the runner and the setup panel both hold one.
pub type SharedRenderer = Arc<TerminalRenderer>;

#[cfg(test)]
mod eve_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::MockScreen;
    use crate::stream_format::{TerminalKey, TextFraming};

    fn renderer(screen: MockScreen) -> TerminalRenderer {
        TerminalRenderer::new(TerminalRendererOptions {
            screen: Box::new(screen),
            theme: crate::theme::create_theme(crate::theme::CreateThemeOptions {
                color: false,
                unicode: true,
            }),
            display: TuiDisplayOptions::default(),
            ambient: Ambient::fake(0, Default::default()),
            render_markdown: false,
            capture_foreign_output: false,
            available_prompt_commands: crate::prompt_commands::all_prompt_commands(),
            argument_suggestions: None,
        })
    }

    fn user_block(text: &str) -> Block {
        Block {
            kind: BlockKind::User,
            body: Some(text.to_string()),
            live: Some(false),
            ..Block::default()
        }
    }

    fn typed(character: char) -> TerminalKey {
        TerminalKey::Text {
            value: character.to_string(),
            framing: TextFraming::Unframed,
        }
    }

    /// (`shared/gateway-service-tier.test.ts`) "reads the priority tier eve's Fast mode writes".
    #[test]
    fn reads_the_priority_tier_eves_fast_mode_writes() {
        let options = serde_json::json!({ "gateway": { "serviceTier": "priority" } });
        assert!(gateway_fast_mode(Some(&options)));
    }

    /// (`shared/gateway-service-tier.test.ts`) "surfaces any other authored tier as custom".
    #[test]
    fn surfaces_any_other_authored_tier_as_custom() {
        let options = serde_json::json!({ "gateway": { "serviceTier": "flex" } });
        assert!(!gateway_fast_mode(Some(&options)));
    }

    /// (`shared/gateway-service-tier.test.ts`) "treats absent or malformed provider options as
    /// standard".
    #[test]
    fn treats_absent_or_malformed_provider_options_as_standard() {
        assert!(!gateway_fast_mode(None));
        assert!(!gateway_fast_mode(Some(&serde_json::Value::Null)));
        assert!(!gateway_fast_mode(Some(&serde_json::json!("priority"))));
        assert!(!gateway_fast_mode(Some(&serde_json::json!([]))));
        assert!(!gateway_fast_mode(Some(&serde_json::json!({}))));
        assert!(!gateway_fast_mode(Some(
            &serde_json::json!({ "gateway": [] })
        )));
        assert!(!gateway_fast_mode(Some(
            &serde_json::json!({ "gateway": { "serviceTier": 3 } })
        )));
    }

    #[test]
    fn a_settled_block_is_appended_to_scrollback_and_leaves_the_live_region() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen.clone());
        renderer.push_block(user_block("hello"));
        assert!(screen.scrollback().to_text().contains("hello"));
        assert!(!screen.live_region().to_text().contains("hello"));
    }

    #[test]
    fn a_live_block_stays_in_the_repainted_region_until_it_settles() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen.clone());
        renderer.push_block(Block {
            kind: BlockKind::Assistant,
            id: Some("a1".into()),
            body: Some("part".into()),
            live: Some(true),
            ..Block::default()
        });
        assert!(screen.live_region().to_text().contains("part"));
        assert!(!screen.scrollback().to_text().contains("part"));

        renderer.upsert_block(Block {
            kind: BlockKind::Assistant,
            id: Some("a1".into()),
            body: Some("part two".into()),
            live: Some(false),
            ..Block::default()
        });
        assert!(screen.scrollback().to_text().contains("part two"));
        // The superseded text never reaches scrollback twice.
        assert_eq!(screen.scrollback().to_text().matches("part").count(), 1);
    }

    #[test]
    fn a_keyed_block_is_replaced_in_place_rather_than_duplicated() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen.clone());
        for body in ["one", "two", "three"] {
            renderer.upsert_block(Block {
                kind: BlockKind::Assistant,
                id: Some("a1".into()),
                body: Some(body.into()),
                live: Some(true),
                ..Block::default()
            });
        }
        let text = screen.text();
        assert!(text.contains("three"));
        assert!(!text.contains("one"));
        assert!(!text.contains("two"));
    }

    #[test]
    fn a_committed_id_cannot_be_resurrected_by_a_late_update() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen.clone());
        renderer.upsert_block(Block {
            kind: BlockKind::Assistant,
            id: Some("a1".into()),
            body: Some("settled".into()),
            live: Some(false),
            ..Block::default()
        });
        renderer.upsert_block(Block {
            kind: BlockKind::Assistant,
            id: Some("a1".into()),
            body: Some("too late".into()),
            live: Some(true),
            ..Block::default()
        });
        assert!(!screen.text().contains("too late"));
    }

    #[test]
    fn the_prompt_shows_its_invitation_until_the_first_message() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen.clone());
        renderer.begin_prompt(None);
        assert!(screen.live_region().to_text().contains("Send a message…"));

        for character in "hi".chars() {
            renderer.handle_key(&typed(character));
        }
        let text = screen.live_region().to_text();
        assert!(!text.contains("Send a message…"));
        assert!(text.contains("hi"));
    }

    #[test]
    fn enter_submits_a_draft_and_clears_the_prompt() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen.clone());
        renderer.begin_prompt(None);
        for character in "hello".chars() {
            renderer.handle_key(&typed(character));
        }
        assert_eq!(
            renderer.handle_key(&TerminalKey::Enter),
            PromptKeyOutcome::Submitted("hello".into())
        );
        assert_eq!(renderer.draft(), "");
    }

    #[test]
    fn a_blank_draft_is_not_submitted() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen);
        renderer.begin_prompt(None);
        renderer.handle_key(&typed(' '));
        assert_eq!(
            renderer.handle_key(&TerminalKey::Enter),
            PromptKeyOutcome::Consumed
        );
    }

    #[test]
    fn ctrl_c_clears_a_draft_first_and_exits_on_the_second_press() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen.clone());
        renderer.begin_prompt(Some("draft".into()));
        assert_eq!(
            renderer.handle_key(&TerminalKey::CtrlC),
            PromptKeyOutcome::Consumed
        );
        assert_eq!(renderer.draft(), "");
        assert!(
            screen
                .live_region()
                .to_text()
                .contains("Press Ctrl+C again to exit")
        );
        assert_eq!(
            renderer.handle_key(&TerminalKey::CtrlC),
            PromptKeyOutcome::Exit
        );
    }

    #[test]
    fn ctrl_d_exits_only_on_an_empty_prompt() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen);
        renderer.begin_prompt(Some("draft".into()));
        assert_eq!(
            renderer.handle_key(&TerminalKey::CtrlD),
            PromptKeyOutcome::Ignored
        );
        renderer.begin_prompt(None);
        assert_eq!(
            renderer.handle_key(&TerminalKey::CtrlD),
            PromptKeyOutcome::Exit
        );
    }

    #[test]
    fn history_walks_back_and_forward_through_submitted_prompts() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen);
        renderer.begin_prompt(None);
        for character in "first".chars() {
            renderer.handle_key(&typed(character));
        }
        renderer.handle_key(&TerminalKey::Enter);
        for character in "second".chars() {
            renderer.handle_key(&typed(character));
        }
        renderer.handle_key(&TerminalKey::Enter);

        renderer.handle_key(&TerminalKey::Up);
        assert_eq!(renderer.draft(), "second");
        renderer.handle_key(&TerminalKey::Up);
        assert_eq!(renderer.draft(), "first");
        renderer.handle_key(&TerminalKey::Down);
        assert_eq!(renderer.draft(), "second");
    }

    #[test]
    fn a_slash_draft_opens_the_typeahead_and_tab_completes_it() {
        let screen = MockScreen::new(80, 24);
        let renderer = renderer(screen.clone());
        renderer.begin_prompt(None);
        renderer.handle_key(&typed('/'));
        renderer.handle_key(&typed('c'));
        let text = screen.live_region().to_text();
        assert!(
            text.contains("/clear") || text.contains("/compact") || text.contains("/cancel"),
            "typeahead should list the /c commands:\n{text}"
        );
        renderer.handle_key(&TerminalKey::Tab);
        assert!(renderer.draft().starts_with('/'));
        assert!(renderer.draft().len() > 2);
    }

    #[test]
    fn ctrl_l_cycles_the_log_display_mode() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen);
        renderer.begin_prompt(None);
        assert_eq!(renderer.display().logs, LogDisplayMode::None);
        renderer.handle_key(&TerminalKey::CtrlL);
        assert_eq!(renderer.display().logs, LogDisplayMode::All);
        renderer.handle_key(&TerminalKey::CtrlL);
        assert_eq!(renderer.display().logs, LogDisplayMode::Stderr);
    }

    #[test]
    fn live_rows_are_capped_with_a_counted_marker() {
        let theme = Theme::new();
        let rows: Vec<Line<'static>> = (0..10)
            .map(|index| Line::from(format!("row {index}")))
            .collect();
        let clipped = clip_live_rows(rows.clone(), 4, 40, &theme);
        assert_eq!(clipped.len(), 4);
        assert!(clipped[0].to_string().contains("7 earlier rows hidden"));
        assert!(clipped[3].to_string().contains("row 9"));

        // Under the cap, nothing is touched.
        assert_eq!(clip_live_rows(rows.clone(), 40, 40, &theme).len(), 10);
        // With no room for a tail, only the marker survives.
        let single = clip_live_rows(rows, 1, 40, &theme);
        assert_eq!(single.len(), 1);
        assert!(single[0].to_string().contains("10 earlier rows hidden"));
    }

    #[test]
    fn the_hidden_rows_marker_agrees_with_english() {
        let theme = Theme::new();
        assert!(
            hidden_rows_marker(1, &theme)
                .to_string()
                .contains("1 earlier row hidden")
        );
        assert!(
            hidden_rows_marker(4_200, &theme)
                .to_string()
                .contains("4,200 earlier rows hidden")
        );
    }

    #[test]
    fn gaps_follow_eves_speaker_rules() {
        use BlockKind::{Assistant, Result, Sandbox, Tool, User};
        // A tool run breathes after the prompt but stays tight within the run.
        assert!(leads_with_gap(Tool, Some(User)));
        assert!(!leads_with_gap(Tool, Some(Tool)));
        // Consecutive sandbox writes hang together; leaving the run breathes.
        assert!(!leads_with_gap(Sandbox, Some(Sandbox)));
        assert!(leads_with_gap(Assistant, Some(Sandbox)));
        // The elbow result hangs tight under its invocation — never a gap.
        assert!(!leads_with_gap(Result, Some(Tool)));
        // Speakers always breathe.
        assert!(leads_with_gap(User, None));
        assert!(leads_with_gap(Assistant, Some(Tool)));
    }

    #[test]
    fn completed_turn_status_names_the_outcome() {
        assert_eq!(completed_turn_status(true, true, true), "Interrupted");
        assert_eq!(completed_turn_status(false, true, true), "Cancelled");
        assert_eq!(completed_turn_status(false, false, true), "Ready");
        assert_eq!(completed_turn_status(false, false, false), "Done");
    }

    #[test]
    fn the_prompt_windows_a_long_draft_around_the_caret() {
        let theme = Theme::new();
        let editor = LineState::new("x".repeat(200));
        let rows = prompt_input_rows(&PromptInputRowsInput {
            editor: &editor,
            width: 40,
            theme: &theme,
            caret_visible: true,
            ghost: None,
            max_rows: 4,
            placeholder: None,
            inert: false,
        });
        // One prompt row plus the trailing separator; every row fits the width.
        assert_eq!(rows.len(), 2);
        for row in &rows {
            assert!(line_width(row) <= 40);
        }
        assert!(rows[0].to_string().starts_with(theme.glyph.prompt));
        assert!(rows[0].to_string().contains(theme.glyph.ellipsis));
    }

    #[test]
    fn a_multiline_draft_paginates_to_its_row_budget() {
        let theme = Theme::new();
        let editor = LineState::new("a\nb\nc\nd\ne");
        let rows = prompt_input_rows(&PromptInputRowsInput {
            editor: &editor,
            width: 40,
            theme: &theme,
            caret_visible: false,
            ghost: None,
            max_rows: 3,
            placeholder: None,
            inert: false,
        });
        // Three windowed rows plus the separator, ending on the caret's row.
        assert_eq!(rows.len(), 4);
        assert!(rows[2].to_string().contains('e'));
        // The clipped head is marked with the ellipsis gutter.
        assert!(rows[0].to_string().starts_with(theme.glyph.ellipsis));
    }

    #[test]
    fn an_inert_prompt_keeps_its_mark_dim() {
        let theme = Theme::new();
        let editor = LineState::new("draft");
        let inert = prompt_input_rows(&PromptInputRowsInput {
            editor: &editor,
            width: 40,
            theme: &theme,
            caret_visible: false,
            ghost: None,
            max_rows: 2,
            placeholder: None,
            inert: true,
        });
        let live = prompt_input_rows(&PromptInputRowsInput {
            editor: &editor,
            width: 40,
            theme: &theme,
            caret_visible: false,
            ghost: None,
            max_rows: 2,
            placeholder: None,
            inert: false,
        });
        assert_eq!(inert[0].spans[0].style, theme.colors.dim);
        assert_eq!(live[0].spans[0].style, theme.colors.cyan);
    }

    #[test]
    fn a_pending_connection_authorization_takes_over_the_status_line() {
        let screen = MockScreen::new(80, 20);
        let renderer = renderer(screen.clone());
        renderer.begin_prompt(None);
        assert!(!screen.live_region().to_text().contains("authorization"));
        {
            let mut state = renderer.state.lock();
            state.connection_auth_pending = 1;
            state.paint();
        }
        assert!(
            screen
                .live_region()
                .to_text()
                .contains(STATUS_CONNECTION_AUTH)
        );
    }

    #[test]
    fn the_todo_panel_is_pinned_above_the_prompt() {
        use crate::todo_panel::TodoPanelStatus;
        let screen = MockScreen::new(80, 24);
        let renderer = renderer(screen.clone());
        {
            let mut state = renderer.state.lock();
            state.todo_items = Some(vec![TodoPanelItem {
                content: "write the port".into(),
                status: TodoPanelStatus::InProgress,
            }]);
        }
        renderer.begin_prompt(None);
        let text = screen.live_region().to_text();
        let todo_row = text
            .lines()
            .position(|line| line.contains("write the port"))
            .expect("todo row");
        let prompt_row = text
            .lines()
            .position(|line| line.starts_with(renderer.theme().glyph.prompt))
            .expect("prompt row");
        assert!(
            todo_row < prompt_row,
            "todo panel sits above the prompt:\n{text}"
        );
    }

    #[test]
    fn the_spinner_advances_through_its_frames() {
        let renderer = renderer(MockScreen::new(40, 10));
        let first = renderer.tick_spinner();
        let second = renderer.tick_spinner();
        assert_ne!(first, second);
    }

    #[test]
    fn the_caret_toggles_without_changing_the_row_count() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen.clone());
        renderer.begin_prompt(Some("abc".into()));
        let before = screen.live_region().height();
        renderer.toggle_caret();
        assert_eq!(screen.live_region().height(), before);
        assert!(screen.live_region().to_text().contains("abc"));
    }

    #[tokio::test]
    async fn a_live_prompt_read_waits_for_keys_instead_of_giving_up() {
        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen.clone());
        renderer.open_input();
        let read = renderer.read_prompt(AgentTUISessionOptions::default());
        futures::pin_mut!(read);
        // An empty queue on a live source is "no key yet", not "no more keys".
        assert!(futures::poll!(read.as_mut()).is_pending());
        renderer.push_key(typed('h'));
        renderer.push_key(typed('i'));
        assert!(futures::poll!(read.as_mut()).is_pending());
        renderer.push_key(TerminalKey::Enter);
        assert_eq!(read.await.as_deref(), Some("hi"));

        // Closing the source settles a parked reader once the queue is drained.
        let read = renderer.read_prompt(AgentTUISessionOptions::default());
        futures::pin_mut!(read);
        assert!(futures::poll!(read.as_mut()).is_pending());
        renderer.close_input();
        assert_eq!(read.await, None);
    }

    #[tokio::test]
    async fn a_question_parked_while_the_pump_idles_is_painted_before_any_key() {
        use crate::setup_flow::{SetupSelectRequest, SetupSelectRequestBase, SingleSelectLayout};

        let screen = MockScreen::new(60, 20);
        let renderer = renderer(screen.clone());
        renderer.open_input();
        let pump = renderer.pump_setup_input();
        futures::pin_mut!(pump);
        assert!(futures::poll!(pump.as_mut()).is_pending());

        let flow = renderer.setup_flow().expect("setup flow");
        let question = flow.read_select(SetupSelectRequest::Single {
            base: SetupSelectRequestBase {
                message: "Pick a channel".to_string(),
                options: vec![crate::setup_panel::SetupPanelOption::new("web", "Web Chat")],
                ..Default::default()
            },
            layout: SingleSelectLayout::Single,
            initial_value: None,
        });
        futures::pin_mut!(question);
        assert!(futures::poll!(question.as_mut()).is_pending());
        // No key has arrived, yet the idle pump wakes for the park and paints the panel.
        assert!(futures::poll!(pump.as_mut()).is_pending());
        assert!(
            screen.live_region().to_text().contains("Pick a channel"),
            "{}",
            screen.snapshot()
        );

        renderer.push_key(TerminalKey::Enter);
        assert!(futures::poll!(pump.as_mut()).is_pending());
        assert_eq!(
            question.await,
            crate::setup_flow::SetupSelectResult::Chosen(vec!["web".to_string()])
        );
    }
}

#[cfg(test)]
mod task_lifecycle_tests {
    use super::*;
    use serde_json::json;
    fn result(phase: &str, failed: bool) -> AgentTUIStreamEvent {
        AgentTUIStreamEvent::TaskResult { result:serde_json::from_value(json!({
            "task":{"kind":"tool","sessionId":"session","turnId":"turn","callId":"call","taskId":"task","ownerTurnId":"turn","ownerCallId":"call","phase":phase},
            "result":{"kind":"tool-result","callId":"call","toolName":"research","output":{"answer":42}},
            "error":if failed {json!({"code":"ACTION_RESULT_FAILED","message":"Public failure."})} else {serde_json::Value::Null},
            "sequence":9,"stepIndex":0,"turnId":"turn","status":if failed {"failed"} else {"completed"}
        })).unwrap() }
    }
    #[test]
    fn task_block_survives_parent_cancel_and_first_outcome_survives_late_or_foreign_receipts() {
        for failed in [false, true] {
            for terminal_first in [false, true] {
                let harness = super::eve_tests::make_renderer(80, 30);
                let renderer = &harness.renderer;
                renderer.apply_stream_event(&AgentTUIStreamEvent::TurnStart {
                    turn_id: "turn".into(),
                });
                renderer.apply_stream_event(&super::eve_tests::tool_call(
                    "call",
                    "research",
                    json!({"topic":"notes"}),
                ));
                if !terminal_first {
                    renderer.apply_stream_event(&result("receipt", false));
                    let mut state = renderer.state.lock();
                    state.finalize_blocks(true);
                    assert_eq!(
                        state.find_block("tool:call").unwrap().status,
                        Some(ToolStatus::Running)
                    );
                }
                renderer.apply_stream_event(&result("outcome", failed));
                let terminal = renderer
                    .state
                    .lock()
                    .find_block("tool:call")
                    .unwrap()
                    .clone();
                assert_eq!(
                    terminal.status,
                    Some(if failed {
                        ToolStatus::Error
                    } else {
                        ToolStatus::Done
                    })
                );
                renderer.apply_stream_event(&result("receipt", false));
                renderer.apply_stream_event(&result("outcome", !failed));
                let mut foreign = result("outcome", false);
                if let AgentTUIStreamEvent::TaskResult { result } = &mut foreign {
                    result.task.as_mut().unwrap().task_id = "foreign".into();
                }
                renderer.apply_stream_event(&foreign);
                renderer.apply_stream_event(&super::eve_tests::tool_result(
                    "call",
                    json!("untyped late receipt"),
                ));
                assert_eq!(
                    renderer
                        .state
                        .lock()
                        .find_block("tool:call")
                        .unwrap()
                        .status,
                    terminal.status
                );
                assert_eq!(
                    renderer
                        .state
                        .lock()
                        .find_block("tool:call")
                        .unwrap()
                        .result,
                    terminal.result
                );
                renderer.shutdown();
            }
        }
    }
}
