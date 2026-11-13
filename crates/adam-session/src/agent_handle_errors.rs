//! Error codes carried by delegated agent (`subagent-result`) failures
//! (`subagents/agent-handle-errors.ts`).
//!
//! Every producer that mints a code imports from this module, so the set stays closed. Codes are
//! diagnostic only: child lifecycle is owned by the agent handle store and is never inferred from
//! an error code.

/// Error code for an agent id invoked through the wrong subagent tool.
pub const AGENT_MISMATCH: &str = "AGENT_MISMATCH";

/// Error code for a registered agent that cannot be reached.
pub const AGENT_UNREACHABLE: &str = "AGENT_UNREACHABLE";

/// Error code for an agent that is starting or already running a turn.
pub const AGENT_BUSY: &str = "AGENT_BUSY";

/// Error code for a local subagent that failed to start.
pub const SUBAGENT_START_FAILED: &str = "SUBAGENT_START_FAILED";

/// Error code for a delegated subagent whose execution threw.
pub const SUBAGENT_EXECUTION_FAILED: &str = "SUBAGENT_EXECUTION_FAILED";

/// Error code for a remote agent session that failed to start.
pub const REMOTE_AGENT_START_FAILED: &str = "REMOTE_AGENT_START_FAILED";

/// Fallback error code for a remote `session.failed` callback without error detail.
pub const REMOTE_AGENT_FAILED: &str = "REMOTE_AGENT_FAILED";

/// Error code a child session reports back when the whole session failed.
pub const SESSION_FAILED: &str = "SESSION_FAILED";

/// Error code for an `agent-invoke` request from a workflow tool run that no longer owns the
/// invocation it addresses (the recorded blocking run moved on before the request landed).
pub const AGENT_INVOCATION_NOT_ADMITTED: &str = "AGENT_INVOCATION_NOT_ADMITTED";

/// Error code for a local `agent()` invocation the owner could not fund: no unreserved share of
/// its parent's token limits remains.
pub const LOCAL_ALLOWANCE_UNAVAILABLE: &str = "LOCAL_ALLOWANCE_UNAVAILABLE";

/// Describes the owner blocking a continuation without exposing workflow run ids.
pub fn format_agent_busy_message(
    agent_id: &str,
    agent_name: &str,
    owner_id: Option<&str>,
) -> String {
    let agent = format!("Agent \"{agent_name}\" with id \"{agent_id}\" is still working on");
    if let Some(owner_id) = owner_id
        && owner_id.starts_with("task_")
    {
        return format!("{agent} task \"{owner_id}\".");
    }
    match owner_id {
        None => format!("{agent} another task."),
        Some(_) => format!("{agent} another invocation."),
    }
}

#[cfg(test)]
mod tests {
    //! Port of `subagents/agent-handle-errors.test.ts`.

    use super::*;

    #[test]
    fn describes_the_blocking_owner() {
        assert_eq!(
            format_agent_busy_message("ag_1", "writer", Some("task_42")),
            "Agent \"writer\" with id \"ag_1\" is still working on task \"task_42\"."
        );
        assert_eq!(
            format_agent_busy_message("ag_1", "writer", Some("call_42")),
            "Agent \"writer\" with id \"ag_1\" is still working on another invocation."
        );
        assert_eq!(
            format_agent_busy_message("ag_1", "writer", None),
            "Agent \"writer\" with id \"ag_1\" is still working on another task."
        );
    }
}
