//! Errors the generated-program runtime raises.

/// What a program run can fail with.
///
/// eve throws plain `Error`/`TypeError`s out of `runJsProgram` and lets the abort signal's reason
/// escape unchanged when the owner cancels; [`ProgramError::Cancelled`] is that second case, kept
/// separate so the caller can map it onto its own cancellation type.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum ProgramError {
    /// The owner cancelled while the program was waiting on a child.
    #[error("{0}")]
    Cancelled(String),
    /// Anything else: bad input, a sandbox failure, a policy violation.
    #[error("{0}")]
    Message(String),
}

impl ProgramError {
    pub fn message(message: impl Into<String>) -> Self {
        ProgramError::Message(message.into())
    }
    pub fn cancelled(message: impl Into<String>) -> Self {
        ProgramError::Cancelled(message.into())
    }
    /// True when this error came from owner cancellation rather than the program itself.
    pub fn is_cancelled(&self) -> bool {
        matches!(self, ProgramError::Cancelled(_))
    }
}
