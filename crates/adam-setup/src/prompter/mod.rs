//! The terminal-facing prompter capability (eve `setup/prompter.ts`).
//!
//! `Prompter` is the *rendering* seam: the plain-terminal implementation lives
//! in [`plain`], the refusing one in [`headless`], and `adam-tui` supplies the
//! repainting implementation behind its `SetupBridge` seam. Boxes never see a
//! prompter — they see an [`crate::ask::Asker`], which is built on one.
//!
//! eve's `select` is an overload over single/multi; Rust splits it into
//! [`Prompter::select`] and [`Prompter::select_many`] so the trait stays
//! object-safe. eve constrains option values to readonly primitives and always
//! passes the option *id*, so adam types them as `String` throughout.

pub mod headless;
pub mod plain;
pub mod quit_guard;
pub mod spinner;

use async_trait::async_trait;

use crate::SetupResult;

pub use headless::{HeadlessEvent, HeadlessNextStep, HeadlessPrompter, format_headless_event};
pub use plain::PlainPrompter;
pub use quit_guard::{
    QuitGuardAction, QuitGuardEvent, QuitGuardState, initial_quit_guard_state, quit_hint_note,
    reduce_quit_guard,
};
pub use spinner::{RailSpinner, SetupSpinnerIntent, with_spinner};

/// One choice rendered by a prompter.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PromptOption {
    pub value: String,
    pub label: String,
    /// Additional searchable text that is never rendered in the menu.
    pub keywords: Vec<String>,
    /// Completion action kept after searchable results instead of being filtered.
    pub trailing_action: bool,
    pub hint: Option<String>,
    /// Short inline annotation shown dimmed only while the cursor is on this row.
    pub focus_hint: Option<String>,
    /// Longer, display-only explanation shown while the row is highlighted.
    pub description: Option<String>,
    /// Cursor-pointer/active-label accent.
    pub accent: Option<OptionAccent>,
    pub disabled: bool,
    /// Parenthetical shown after a disabled option's label explaining why.
    pub disabled_reason: Option<String>,
    /// `Warning` renders the disabled reason in yellow with a dimmed label.
    pub disabled_reason_tone: Option<OptionAccent>,
    /// Completed work: renders with a check, cursor-addressable but not selectable.
    pub completed: bool,
    /// Always selected and cannot be toggled off; the cursor skips it.
    pub locked: bool,
    pub locked_reason: Option<String>,
    /// A leading run of featured options forms a searchable picker's default viewport.
    pub featured: bool,
    /// Marks the currently-active value: renders a green check beside the row.
    pub checked: bool,
}

impl PromptOption {
    pub fn new(value: impl Into<String>, label: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            label: label.into(),
            ..Self::default()
        }
    }

    #[must_use]
    pub fn hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionAccent {
    Warning,
}

/// An outcome line from an earlier lap of a looping menu.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectNotice {
    pub tone: NoticeTone,
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeTone {
    Success,
    Info,
    Warning,
    Error,
}

/// One labeled fact rendered between a select question's description and options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectMetadata {
    pub label: String,
    pub value: String,
}

/// How option hints are laid out in a repainting panel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HintLayout {
    Stacked,
    Inline,
}

/// One step of a batch planner's progress rail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannerStep {
    pub label: String,
    pub count: Option<usize>,
    pub complete: bool,
}

/// Progress rail and directional controls for a multi-step picker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannerNavigation {
    pub active_step: usize,
    /// Earliest step reachable with Left Arrow; defaults to the first step.
    pub first_navigable_step: Option<usize>,
    pub steps: Vec<PlannerStep>,
}

/// Directional transition requested from a batch-planner step
/// (eve `PlannerNavigationError`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannerNavigationRequest {
    pub direction: PlannerDirection,
    pub values: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlannerDirection {
    Back,
    Forward,
}

/// Options common to every picker call.
#[derive(Debug, Clone, Default)]
pub struct SelectCommon {
    pub message: String,
    /// Inert context rendered beneath the question heading and above its options.
    pub description: Option<String>,
    /// Labeled facts rendered beneath the description and above the options.
    pub metadata: Vec<SelectMetadata>,
    pub options: Vec<PromptOption>,
    /// Add a case-insensitive type-ahead filter line.
    pub search: bool,
    /// Placeholder shown in the filter line while it is empty.
    pub placeholder: Option<String>,
    /// Require a selection before enter can confirm.
    pub required: bool,
    pub hint_layout: Option<HintLayout>,
    /// Outcome lines from earlier laps of a looping menu.
    pub notices: Vec<SelectNotice>,
    pub navigation: Option<PlannerNavigation>,
}

/// Single-select form: navigate, then enter picks the highlighted option.
#[derive(Debug, Clone, Default)]
pub struct SingleSelectOptions {
    pub common: SelectCommon,
    /// Pre-position the cursor on the option whose value matches.
    pub initial_value: Option<String>,
    /// A selectable action appended after local matches for a non-empty query.
    pub search_action: Option<SearchAction>,
}

/// A selectable action appended after local matches for a non-empty query.
#[derive(Clone)]
pub struct SearchAction {
    pub label: std::sync::Arc<dyn Fn(&str) -> String + Send + Sync>,
    pub value: std::sync::Arc<dyn Fn(&str) -> String + Send + Sync>,
}

impl std::fmt::Debug for SearchAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SearchAction")
    }
}

/// Multi-select form: space or enter toggles rows; enter on the trailing Submit
/// row confirms the marked set.
#[derive(Debug, Clone, Default)]
pub struct MultiSelectOptions {
    pub common: SelectCommon,
    /// Pre-mark these values as selected.
    pub initial_values: Vec<String>,
}

/// A free-text answer's validator: `Some(message)` refuses it, `None` accepts it.
pub type ValidateFn = std::sync::Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// Inline-edit behavior for one row in an otherwise ordinary single-select.
#[derive(Clone)]
pub struct EditableSelectOptions {
    pub single: SingleSelectOptions,
    pub editable_value: String,
    pub editable_default: String,
    pub format_hint: std::sync::Arc<dyn Fn(&str) -> String + Send + Sync>,
    pub validate: Option<ValidateFn>,
}

impl std::fmt::Debug for EditableSelectOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EditableSelectOptions")
            .field("single", &self.single)
            .field("editable_value", &self.editable_value)
            .field("editable_default", &self.editable_default)
            .finish()
    }
}

/// Result of a single-select whose one row can be edited inline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EditableSelectResult {
    Selected { value: String },
    Edited { value: String, text: String },
}

/// Text prompt input.
#[derive(Clone, Default)]
pub struct TextOptions {
    pub message: String,
    pub placeholder: Option<String>,
    pub default_value: Option<String>,
    pub validate: Option<ValidateFn>,
    /// Context lines shown with the question (e.g. why it is being re-asked).
    pub notices: Vec<SelectNotice>,
}

impl std::fmt::Debug for TextOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TextOptions")
            .field("message", &self.message)
            .field("placeholder", &self.placeholder)
            .field("default_value", &self.default_value)
            .field("notices", &self.notices)
            .finish()
    }
}

impl std::fmt::Debug for PasswordOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PasswordOptions")
            .field("message", &self.message)
            .finish()
    }
}

impl TextOptions {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            ..Self::default()
        }
    }
}

/// Password prompt input.
#[derive(Clone, Default)]
pub struct PasswordOptions {
    pub message: String,
    pub validate: Option<ValidateFn>,
}

/// Static instructions the user dismisses before the flow moves on.
#[derive(Debug, Clone, Default)]
pub struct AcknowledgeOptions {
    pub message: String,
    pub lines: Vec<String>,
}

/// Color intent for [`Prompter::note`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum NoteTone {
    #[default]
    Warning,
    Success,
}

/// Compact current-item summary rendered in place of transient setup output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplaceContent {
    pub headline: String,
    pub facts: Vec<SelectMetadata>,
}

/// The logging face of a prompter (eve's `Prompter["log"]`).
pub trait PrompterLog: Send + Sync {
    fn message(&self, text: &str);
    fn info(&self, text: &str);
    fn success(&self, text: &str);
    fn warning(&self, text: &str);
    fn error(&self, text: &str);
    fn command_output(&self, text: &str);
    fn section(&self, title: &str, lines: &[String]) {
        self.message(title);
        for line in lines {
            self.message(line);
        }
    }
    /// Starts a section-like spinner for a network or other async wait.
    fn spinner(&self, message: &str, intent: SetupSpinnerIntent) -> Box<dyn RailSpinner> {
        let _ = intent;
        self.message(message);
        Box::new(spinner::NoopSpinner)
    }
    /// Flushes any in-flight transient line. eve calls this `settle()`.
    fn settle(&self) {}
}

/// The terminal capability every prompt implementation provides.
#[async_trait]
pub trait Prompter: Send + Sync {
    async fn text(&self, opts: TextOptions) -> SetupResult<String>;

    async fn password(&self, opts: PasswordOptions) -> SetupResult<String>;

    async fn select(&self, opts: SingleSelectOptions) -> SetupResult<String>;

    async fn select_many(&self, opts: MultiSelectOptions) -> SetupResult<Vec<String>>;

    /// Repainting enhancement for a row whose secondary value becomes an inline
    /// editor while focused. `None` means the implementation does not support
    /// it, so callers fall back to the select-then-text rendering.
    async fn select_editable(
        &self,
        opts: EditableSelectOptions,
    ) -> SetupResult<Option<EditableSelectResult>> {
        let _ = opts;
        Ok(None)
    }

    /// Static instructions the user dismisses before the flow moves on.
    async fn acknowledge(&self, opts: AcknowledgeOptions) -> SetupResult<()> {
        self.note(&opts.message, None, NoteTone::Success);
        for line in &opts.lines {
            self.log().message(line);
        }
        Ok(())
    }

    /// Rail-attached notice, no bullet — reads as a follow-up to the previous step.
    fn note(&self, message: &str, title: Option<&str>, tone: NoteTone);

    /// Prints the banner: logo + title + subtitle.
    fn intro(&self, title: &str, subtitle: Option<&str>);

    /// Prints a final end-cap with the message.
    fn outro(&self, message: &str);

    /// Replaces transient setup output with one compact current-item summary.
    fn replace_content(&self, content: Option<ReplaceContent>) {
        let _ = content;
    }

    /// Whether [`Prompter::replace_content`] does anything — eve's `prompter.replaceContent !==
    /// undefined`. A prompter that replaces transient content (the TUI) keeps routine success
    /// output transient; only warnings, errors and command output persist.
    fn replaces_content(&self) -> bool {
        false
    }

    fn log(&self) -> &dyn PrompterLog;
}

/// The default banner subtitle (eve `DEFAULT_INTRO_SUBTITLE`).
pub const DEFAULT_INTRO_SUBTITLE: &str = "Production-grade agent framework.";
