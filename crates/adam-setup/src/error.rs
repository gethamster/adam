//! Channel-level outcomes for the setup tier.
//!
//! eve models each of these as its own `Error` subclass thrown across box
//! boundaries (`step.ts` `WizardCancelledError`, `runner.ts`
//! `RetryableSetupError`, `ask-signals.ts` `SkippedSignal` /
//! `InteractionRequired` / `InvalidAnswerError`, `headless.ts`
//! `HeadlessPromptError`, `human-action.ts` `HumanActionRequiredError`,
//! `integrations/shared/prerequisite.ts` `SetupPrerequisiteRequired`). Rust has
//! one error type per fallible call, so they become variants of `SetupError`:
//! the signals still cross every box unchanged so the driver can react with
//! full context.

use crate::ask::AnyQuestion;
use crate::human_action::HumanAction;

/// A setup blocker whose prerequisite must be satisfied by the caller
/// (`integrations/shared/prerequisite.ts`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum SetupPrerequisite {
    Command {
        code: String,
        message: String,
        command: String,
    },
    Environment {
        code: String,
        message: String,
        variable: String,
        /// Always true; kept so the wire shape matches eve.
        sensitive: bool,
    },
}

impl SetupPrerequisite {
    pub fn message(&self) -> &str {
        match self {
            Self::Command { message, .. } | Self::Environment { message, .. } => message,
        }
    }

    pub fn code(&self) -> &str {
        match self {
            Self::Command { code, .. } | Self::Environment { code, .. } => code,
        }
    }
}

/// Every channel-level outcome the setup tier can produce.
#[derive(Debug, thiserror::Error)]
pub enum SetupError {
    /// `WizardCancelledError`: the user cancelled (Ctrl-C, or the two-stage
    /// Escape quit). The runner folds it into a cancelled run.
    #[error("Wizard cancelled.")]
    Cancelled,

    /// `RetryableSetupError`: recoverable by re-gathering and retrying the box.
    #[error("{0}")]
    Retryable(String),

    /// `PlannerNavigationError`: a batch-planner step asked to move back or forward instead of
    /// answering, carrying the values selected at the time.
    #[error("Planner requested {} navigation.", match .0.direction {
        crate::prompter::PlannerDirection::Back => "back",
        crate::prompter::PlannerDirection::Forward => "forward",
    })]
    PlannerNavigation(crate::prompter::PlannerNavigationRequest),

    /// `SkippedSignal`: a skippable question was skipped.
    #[error("Skipped: {0}")]
    Skipped(String),

    /// `InteractionRequired`: a headless run hit a required question.
    #[error("Interaction required for \"{}\": {}", .0.key(), .0.message())]
    InteractionRequired(Box<AnyQuestion>),

    /// `InvalidAnswerError`: a pre-supplied answer failed the question's validation.
    #[error("{message}")]
    InvalidAnswer {
        question: Box<AnyQuestion>,
        message: String,
    },

    /// `HeadlessPromptError`: the headless prompter was asked to prompt.
    #[error(
        "Headless run needs every decision up front, but the flow tried to ask: \"{0}\". \
         Provide the matching flag (--model, --channels, --skip-deploy, --project, --target, \
         --api-key, --chat) and re-run."
    )]
    HeadlessPrompt(String),

    /// `HumanActionRequiredError`: the next step needs the user's browser or login.
    #[error("Human action required: `{}` — {}", .0.command, .0.reason)]
    HumanActionRequired(Box<HumanAction>),

    /// `SetupPrerequisiteRequired`.
    #[error("{}", .0.message())]
    PrerequisiteRequired(Box<SetupPrerequisite>),

    #[error("{context}: {source}")]
    Io {
        context: String,
        #[source]
        source: std::io::Error,
    },

    #[error("{0}")]
    Message(String),
}

impl SetupError {
    /// The question a signal quotes, when it quotes one.
    pub fn question(&self) -> Option<&AnyQuestion> {
        match self {
            Self::InteractionRequired(question) => Some(question),
            Self::InvalidAnswer { question, .. } => Some(question),
            _ => None,
        }
    }

    pub fn is_cancellation(&self) -> bool {
        matches!(self, Self::Cancelled)
    }

    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Retryable(_))
    }

    pub fn invalid_answer(question: &AnyQuestion, message: impl Into<String>) -> Self {
        Self::InvalidAnswer {
            question: Box::new(question.clone()),
            message: message.into(),
        }
    }

    pub fn io(context: impl Into<String>, source: std::io::Error) -> Self {
        Self::Io {
            context: context.into(),
            source,
        }
    }

    pub fn message(text: impl Into<String>) -> Self {
        Self::Message(text.into())
    }
}

/// The crate-wide result alias.
pub type SetupResult<T> = Result<T, SetupError>;
