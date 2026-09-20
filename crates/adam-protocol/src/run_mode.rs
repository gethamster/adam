//! Execution mode for one runtime-owned run (`shared/run-mode.ts`).

use serde::{Deserialize, Serialize};

/// Conversation runs may park and resume on follow-up input. Task runs must finish within the
/// current invocation and cannot wait for another message.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunMode {
    Conversation,
    Task,
}

impl RunMode {
    pub fn as_str(self) -> &'static str {
        match self {
            RunMode::Conversation => "conversation",
            RunMode::Task => "task",
        }
    }
}
