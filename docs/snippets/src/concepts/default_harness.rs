//! Snippets for `docs/concepts/default-harness.md`.
//!
//! Wrapped in its own `mod` for the same reason as the other `concepts/*` snippet files (see
//! `built_in_tools.rs`): only one `adam::agent!` can own `__adam_default` per module. The `.md`
//! page copies only the macro invocation.

/// `agent/agent.rs`: compact sooner than the `0.9` default by lowering `threshold_percent`.
pub mod compaction_threshold {
    adam::agent! {
        model: "anthropic/claude-opus-4.8",
        compaction: {
            threshold_percent: 0.75,
        },
    }
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn builds_an_agent_export() {
        assert!(matches!(
            super::compaction_threshold::__adam_default(),
            Export::Agent(_)
        ));
    }
}
