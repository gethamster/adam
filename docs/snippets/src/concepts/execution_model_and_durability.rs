//! Snippets for `docs/concepts/execution-model-and-durability.md`.
//!
//! Wrapped in its own `mod` for the same reason as the other `concepts/*` snippet files (see
//! `built_in_tools.rs`). The `.md` page copies only the macro invocation.

/// `agent/agent.rs`: select the durable workflow backend for an advanced self-hosted
/// deployment. `"sqlite"` is the durable single-binary default; `"postgres"` is for a
/// multi-worker deployment sharing one durable store.
pub mod select_postgres_world {
    adam::agent! {
        model: "anthropic/claude-opus-4.8",
        experimental: {
            workflow: {
                world: "postgres",
            },
        },
    }
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn builds_an_agent_export() {
        assert!(matches!(
            super::select_postgres_world::__adam_default(),
            Export::Agent(_)
        ));
    }
}
