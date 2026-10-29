//! Search commands and the logical `/workspace` root. Some backends (the process jail)
//! map `/workspace` for file APIs but run commands at the workspace root, where no
//! literal `/workspace` exists. Commands then use a relative path, and results are
//! mapped back to logical paths. Backends with a real `/workspace` are unchanged.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use adam_definitions::sandbox::{SandboxRunOptions, SandboxSession};
use parking_lot::Mutex;
use tokio::sync::OnceCell;

type Probes = Mutex<HashMap<String, Arc<OnceCell<bool>>>>;
static PROBES: LazyLock<Probes> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// Whether commands see a literal `/workspace` directory. Cached per session.
async fn literal_workspace(session: &dyn SandboxSession) -> bool {
    let cell = PROBES
        .lock()
        .entry(session.id().to_string())
        .or_insert_with(|| Arc::new(OnceCell::new()))
        .clone();
    match cell
        .get_or_try_init(|| async {
            // Only an explicit report of a missing directory changes behavior.
            let result = session
                .run(SandboxRunOptions::shell(
                    "test -d /workspace || echo __adam_workspace_is_relative__",
                ))
                .await?;
            Ok::<bool, adam_definitions::BoxError>(
                !(result.exit_code == 0
                    && result.stdout.contains("__adam_workspace_is_relative__")),
            )
        })
        .await
    {
        Ok(literal) => *literal,
        Err(_) => {
            PROBES.lock().remove(session.id());
            true
        }
    }
}

/// The path to hand to a search command for a normalized logical path.
pub async fn command_path(session: &dyn SandboxSession, logical: &str) -> String {
    if literal_workspace(session).await {
        return logical.to_owned();
    }
    to_relative(logical)
}

pub(crate) fn to_relative(logical: &str) -> String {
    match logical.strip_prefix("/workspace") {
        Some("") | Some("/") => ".".into(),
        Some(rest) if rest.starts_with('/') => format!(".{rest}"),
        _ => logical.to_owned(),
    }
}

/// Map command output lines that start with a relative path back to `/workspace`.
pub fn to_logical(output: &str, command_path: &str, logical: &str) -> String {
    if command_path == logical {
        return output.to_owned();
    }
    output
        .split('\n')
        .map(|line| match line.strip_prefix("./") {
            Some(rest) => format!("/workspace/{rest}"),
            None => line.to_owned(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_paths_become_relative_and_back() {
        assert_eq!(to_relative("/workspace"), ".");
        assert_eq!(
            to_relative("/workspace/knowledge/drafts"),
            "./knowledge/drafts"
        );
        assert_eq!(to_relative("/tmp/x"), "/tmp/x");
        assert_eq!(
            to_logical(
                "./knowledge/a.md\n./knowledge/b.md:3:text",
                "./knowledge",
                "/workspace/knowledge"
            ),
            "/workspace/knowledge/a.md\n/workspace/knowledge/b.md:3:text"
        );
        assert_eq!(
            to_logical("/workspace/a.md", "/workspace", "/workspace"),
            "/workspace/a.md"
        );
        // Only `./`-relative paths are mapped; dotfiles and other text stay as emitted.
        assert_eq!(
            to_logical(".github/x\nplain", ".", "/workspace"),
            ".github/x\nplain"
        );
    }
}
