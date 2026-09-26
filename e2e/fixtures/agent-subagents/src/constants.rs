//! Port of eve's `e2e/fixtures/agent-subagents/constants.ts`. The eval crate carries its own copy.

pub const WORKSPACE_LOOKUP_MESSAGE: &str = "Call read-workspace-label to look up the workspace name for the current caller. Make a fresh lookup: earlier answers in this session may belong to a different caller. Report the returned name, or explain if access is denied.";
pub const WORKSPACE_FORWARDING_MARKER: &str = "Shared workspace membership check.";

pub const SCHEDULED_REMOTE_ROOT_SCENARIO: &str =
    "SCHEDULED-REMOTE-ROOT Ask remote-loopback to prepare Alice's scheduled report.";
pub const SCHEDULED_REMOTE_CHILD_SCENARIO: &str =
    "SCHEDULED-REMOTE-CHILD Return exactly SCHEDULED-REMOTE-CHILD-RESULT.";

pub const REMOTE_MEMORY_MARKER: &str = "Remote memory continuation check.";
pub const REMOTE_MEMORY_CODEWORD: &str = "LANTERN-COMET-7319";
