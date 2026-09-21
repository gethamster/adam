//! Steps an automated run cannot perform itself (eve `setup/human-action.ts`).

use serde::{Deserialize, Serialize};

/// A step that a headless run cannot perform because it requires the user's
/// browser or login — for example `adam login` or an SSH host-key trust
/// prompt. The caller surfaces `command` for the human to run and then resumes
/// the flow when that action is complete.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HumanAction {
    /// Stable identifier for the kind of action, e.g. `"deploy-login"`.
    pub kind: String,
    /// The exact command the user should run.
    pub command: String,
    /// Why the flow needs it, in one human-readable sentence.
    pub reason: String,
}

impl HumanAction {
    pub fn new(
        kind: impl Into<String>,
        command: impl Into<String>,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            kind: kind.into(),
            command: command.into(),
            reason: reason.into(),
        }
    }
}
