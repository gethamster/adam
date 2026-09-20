//! Shared preamble for sandbox-backed tool executors (`execution/sandbox/require-sandbox.ts`).

use std::sync::Arc;

use adam_context::{SANDBOX_KEY, get_context};
use adam_definitions::BoxError;
use adam_definitions::context::CancelToken;
use adam_definitions::sandbox::{RuntimeSandboxSession, SandboxSession};
use adam_definitions::tool::ToolError;

use crate::skill_paths::resolve_sandbox_model_path;

/// Resolves the active sandbox session from the runtime context, bound to `abort` when given.
pub async fn require_sandbox_session(
    abort: Option<CancelToken>,
) -> Result<Arc<dyn SandboxSession>, ToolError> {
    let access = get_context(&SANDBOX_KEY)
        .map_err(|error| ToolError::message(error.to_string()))?
        .ok_or_else(|| {
            ToolError::message(
                "This tool requires sandbox access on the runtime context. Ensure the step is running inside a managed runtime context with sandbox support.",
            )
        })?;
    let sandbox = access
        .get()
        .await
        .map_err(ToolError::Other)?
        .ok_or_else(|| {
            ToolError::message("The sandbox is not available in the current runtime context.")
        })?;
    Ok(match abort {
        Some(abort) => {
            let lifecycle: Arc<dyn RuntimeSandboxSession> =
                Arc::new(adam_context::RuntimeSandboxLifecycle::new(sandbox, access));
            adam_context::bind_sandbox_abort_signal(lifecycle, abort)
        }
        None => sandbox,
    })
}

/// Resolves a model-supplied `$HOME` prefix and validates that the resulting sandbox file path
/// is absolute.
pub async fn resolve_absolute_file_path(
    sandbox: &dyn SandboxSession,
    file_path: &str,
) -> Result<String, ToolError> {
    let resolved = resolve_sandbox_model_path(sandbox, file_path).await;
    if !resolved.starts_with('/') {
        return Err(ToolError::message(format!(
            "filePath must be an absolute path. Received: \"{file_path}\". Use an absolute path such as /workspace/foo.ts or a path beginning with $HOME/."
        )));
    }
    Ok(resolved)
}

/// Projects a boxed error into a tool error.
pub fn tool_error(error: BoxError) -> ToolError {
    ToolError::Other(error)
}
