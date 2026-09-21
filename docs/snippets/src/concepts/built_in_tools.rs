//! Snippets for `docs/concepts/built-in-tools.md`.
//!
//! Each sample is wrapped in its own `mod` purely so more than one `__adam_default` (from
//! `adam::export!`/`adam::disable_tool!`) can live in this file without colliding — that
//! wrapping `mod` is snippet-crate plumbing, not part of what a real `agent/tools/<name>.rs`
//! file looks like, so the `.md` page copies only the macro invocation, unwrapped.

/// `agent/tools/glob.rs`: opt into a framework-provided tool unchanged, the same shape as
/// `agent/tools/grep.rs` and `agent/tools/sleep.rs` for `adam::tools::grep()` /
/// `adam::tools::sleep()`.
pub mod add_glob {
    adam::export!(adam::tools::glob());
}

/// `agent/tools/web_search.rs`: opt into the framework's provider-managed web search with its
/// default provider (Exa).
pub mod add_web_search_default {
    adam::export!(adam::tools::default_web_search());
}

/// `agent/tools/write_file.rs`: remove one default tool while leaving the rest of the default
/// set untouched.
pub mod disable_write_file {
    adam::disable_tool!();
}

/// `agent/tools/bash.rs`: override the framework `bash` tool while keeping its sandbox-proxying
/// execution — change the description and log every command, then delegate to the framework
/// executor (`adam_tools::execute_bash_on_sandbox`) exactly as the framework's own `bash()`
/// builder does internally.
pub mod override_bash_with_logging {
    use std::sync::Arc;

    use adam::{ToolDefinition, ToolError, tools::execute_bash_on_sandbox};

    pub fn tool() -> ToolDefinition {
        let mut definition = adam::tools::bash();
        definition.description = "Run approved project maintenance commands.".to_string();
        definition.execution = adam::ToolExecution::Inline(Arc::new(|input, ctx| {
            Box::pin(async move {
                let parsed: adam::tools::BashInput = adam::tools::parse_input(input)?;
                eprintln!("running sandbox command: {}", parsed.command);
                let sandbox = ctx.get_sandbox().await.map_err(ToolError::Other)?;
                let result = execute_bash_on_sandbox(&*sandbox, &parsed)
                    .await
                    .map_err(ToolError::Other)?;
                Ok(adam::ToolOutcome::Value(adam::tools::to_output(&result)?))
            })
        }));
        definition
    }

    adam::export!(tool());
}

/// `agent/tools/write_file.rs`: override the framework `write_file` tool to scope writes to
/// `/workspace`, delegating to the framework executor (`adam_tools::execute_write_file_on_sandbox`)
/// for everything else (read-before-write enforcement, stale-read detection).
pub mod override_write_file_scoped {
    use std::sync::Arc;

    pub fn tool() -> adam::ToolDefinition {
        let mut definition = adam::tools::write_file();
        definition.description = "Write approved project files in the sandbox.".to_string();
        definition.execution = adam::ToolExecution::Inline(Arc::new(|input, ctx| {
            Box::pin(async move {
                let parsed: adam::tools::WriteFileInput = adam::tools::parse_input(input)?;
                if !parsed.file_path.starts_with("/workspace/") {
                    return Err(adam::ToolError::message(
                        "write_file is limited to /workspace",
                    ));
                }
                let sandbox = ctx.get_sandbox().await.map_err(adam::ToolError::Other)?;
                let result = adam::tools::execute_write_file_on_sandbox(&*sandbox, &parsed).await?;
                Ok(adam::ToolOutcome::Value(adam::tools::to_output(&result)?))
            })
        }));
        definition
    }

    adam::export!(tool());
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn each_sample_builds_a_tool_or_disabled_export() {
        assert!(matches!(super::add_glob::__adam_default(), Export::Tool(_)));
        assert!(matches!(
            super::add_web_search_default::__adam_default(),
            Export::WebSearch(_)
        ));
        assert!(matches!(
            super::disable_write_file::__adam_default(),
            Export::DisabledTool
        ));
        assert!(matches!(
            super::override_bash_with_logging::__adam_default(),
            Export::Tool(_)
        ));
        assert!(matches!(
            super::override_write_file_scoped::__adam_default(),
            Export::Tool(_)
        ));
    }
}
