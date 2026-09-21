//! Snippets for `docs/guides/session-context.md`.

use adam::prelude::*;

/// `agent/tools/who_called_me.rs`: reads `ctx.session()` (`SessionContext`, a supertrait of
/// `ToolContext` — every tool's `ctx` implements it directly, no separate accessor call needed).
pub mod who_called_me {
    use super::*;

    #[derive(Debug, Deserialize, JsonSchema)]
    pub struct Input {}

    #[derive(Debug, Serialize, JsonSchema)]
    pub struct Output {
        pub session_id: String,
        pub turn_id: String,
        pub turn_sequence: u64,
        pub current_caller: Option<String>,
        pub initiator: Option<String>,
        pub parent_session_id: Option<String>,
        pub parent_call_id: Option<String>,
    }

    /// Return the active session metadata.
    #[adam::tool]
    pub async fn who_called_me(
        _input: Input,
        ctx: &dyn ToolContext,
    ) -> Result<Output, anyhow::Error> {
        let session = ctx.session();
        Ok(Output {
            session_id: session.id.clone(),
            turn_id: session.turn.id.clone(),
            turn_sequence: session.turn.sequence,
            current_caller: session
                .auth
                .current
                .as_ref()
                .map(|auth| auth.principal_id.clone()),
            initiator: session
                .auth
                .initiator
                .as_ref()
                .map(|auth| auth.principal_id.clone()),
            parent_session_id: session
                .parent
                .as_ref()
                .map(|parent| parent.session_id.clone()),
            parent_call_id: session.parent.as_ref().map(|parent| parent.call_id.clone()),
        })
    }
}

/// `ctx.get_sandbox()` for filesystem/process access in the current agent's sandbox. Asynchronous
/// because adam may need to bind or restore it; a subagent sees its own sandbox, never its
/// parent's.
pub async fn run_in_sandbox(ctx: &dyn ToolContext) -> Result<String, anyhow::Error> {
    let sandbox = ctx
        .get_sandbox()
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    let result = sandbox
        .run(adam::SandboxRunOptions::shell("cargo test"))
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    Ok(result.stdout)
}

/// `ctx.get_skill(identifier)` for reading a packaged skill's supporting files. Synchronous — file
/// content is read lazily from the active sandbox when `.text()`/`.bytes()` is awaited.
pub async fn read_skill_checklist(ctx: &dyn ToolContext) -> Result<String, anyhow::Error> {
    let skill = ctx
        .get_skill("research")
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    let text = skill
        .file("references/checklist.md")
        .text()
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    Ok(text)
}

// Durable per-session state shared by tools, hooks, and channel handlers (eve's
// `defineState(name, initial)`). adam has no dedicated sugar yet: declare a
// `adam_context::ContextKey` at module scope with `adam_context::context_key!`, then read and
// write it through the ambient context from inside eve-managed execution
// (`adam_context::load_context()`).
//
// This is a plain `//` comment, not `///`: rustdoc does not attach doc comments to a macro
// invocation itself (only to whatever item the macro's expansion documents), so a `///` comment
// here would be a silently-dropped, warned-on "unused doc comment" rather than real
// documentation on `CALL_COUNT_KEY`.
adam_context::context_key!(pub static CALL_COUNT_KEY: u64 = "guides.session-context.call-count");

/// Increments and returns the durable call count for the active session. Call only from inside a
/// tool, hook, or channel handler — `load_context()` errors outside eve-managed execution.
pub fn count_calls() -> Result<u64, adam_context::ContextError> {
    let shared = adam_context::load_context()?;
    let mut container = shared.lock();
    let count = *container.update(&CALL_COUNT_KEY, |current| current.copied().unwrap_or(0) + 1);
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam::Export;

    #[test]
    fn who_called_me_builds_a_tool_export() {
        assert!(matches!(
            super::who_called_me::__adam_default(),
            Export::Tool(_)
        ));
    }

    #[tokio::test]
    async fn call_count_is_durable_within_a_scope_and_resets_across_scopes() {
        let shared = adam_context::share(adam_context::ContextContainer::default());
        let first = adam_context::scoped(shared.clone(), async { count_calls() }).await;
        let second = adam_context::scoped(shared, async { count_calls() }).await;
        assert_eq!(first.unwrap(), 1);
        assert_eq!(second.unwrap(), 2);

        // A fresh scope (a new session/turn) starts the durable value over.
        let fresh = adam_context::share(adam_context::ContextContainer::default());
        let restarted = adam_context::scoped(fresh, async { count_calls() }).await;
        assert_eq!(restarted.unwrap(), 1);
    }

    #[test]
    fn count_calls_errors_outside_a_managed_scope() {
        assert!(count_calls().is_err());
    }
}
