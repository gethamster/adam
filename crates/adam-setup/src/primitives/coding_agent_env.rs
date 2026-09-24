//! Coding-agent launch markers (eve
//! `setup/primitives/coding-agent-env.ts`).
//!
//! Every child process the setup tier spawns strips these, so a CLI the wizard
//! drives explicitly never reacts to an inherited agent marker (in eve, an
//! inherited marker turned a read-only `vercel whoami` into a login attempt).
//! Tests that assert a human path delete them from the child environment too,
//! because the test runner itself is often launched by a coding agent.

use std::collections::BTreeMap;

/// Environment variables that mark a coding-agent launch.
pub const CODING_AGENT_ENV_MARKERS: &[&str] = &[
    "AI_AGENT",
    "ANTIGRAVITY_AGENT",
    "AUGMENT_AGENT",
    "CLAUDECODE",
    "CLAUDE_CODE",
    "CLAUDE_CODE_IS_COWORK",
    "CODEX_CI",
    "CODEX_SANDBOX",
    "CODEX_THREAD_ID",
    "COPILOT_ALLOW_ALL",
    "COPILOT_GITHUB_TOKEN",
    "COPILOT_MODEL",
    "CURSOR_AGENT",
    "CURSOR_EXTENSION_HOST_ROLE",
    "CURSOR_TRACE_ID",
    "GEMINI_CLI",
    "OPENCODE_CLIENT",
    "REPL_ID",
];

/// A copy of `env` with the coding-agent launch markers removed.
pub fn without_coding_agent_markers(env: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    env.iter()
        .filter(|(key, _)| !CODING_AGENT_ENV_MARKERS.contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// Whether any coding-agent marker is present, read through the injected
/// environment. A browser hand-off is suppressed when it is.
pub fn in_coding_agent(env: &dyn crate::env::Env) -> bool {
    CODING_AGENT_ENV_MARKERS
        .iter()
        .any(|marker| env.var(marker).is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    #[test]
    fn removes_every_marker_and_keeps_everything_else() {
        let env: BTreeMap<String, String> = [
            ("CLAUDECODE".to_string(), "1".to_string()),
            ("CURSOR_AGENT".to_string(), "1".to_string()),
            ("PATH".to_string(), "/usr/bin".to_string()),
        ]
        .into_iter()
        .collect();
        let cleaned = without_coding_agent_markers(&env);
        assert_eq!(cleaned.len(), 1);
        assert_eq!(cleaned.get("PATH").map(String::as_str), Some("/usr/bin"));
    }

    /// Ports eve `cli/agent-detection.test.ts`'s
    /// "reads a scrubbed environment as a human launch and a marker as a
    /// coding agent" (`isCodingAgentLaunch`): a scrubbed environment (no
    /// markers set) reads as human, and adding one marker flips it. adam's
    /// `in_coding_agent` implements this contract directly rather than
    /// wrapping `@vercel/detect-agent`, so the vendor package's own detection
    /// (the full marker sweep, the `/opt/.devin` probe) is out of scope.
    #[test]
    fn detects_a_coding_agent_launch() {
        assert!(!in_coding_agent(&MapEnv::new().with("PATH", "/usr/bin")));
        assert!(in_coding_agent(&MapEnv::new().with("AI_AGENT", "claude")));
    }

    /// eve: "does not mutate the input"
    #[test]
    fn does_not_mutate_the_input() {
        let env: BTreeMap<String, String> = [
            ("NODE_ENV".to_string(), "test".to_string()),
            ("CLAUDECODE".to_string(), "1".to_string()),
        ]
        .into_iter()
        .collect();
        without_coding_agent_markers(&env);
        assert_eq!(env.get("CLAUDECODE").map(String::as_str), Some("1"));
    }
}
