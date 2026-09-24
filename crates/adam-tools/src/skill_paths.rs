//! Where skills live in the sandbox and `$HOME` resolution (`shared/skill-paths.ts`).

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use adam_definitions::sandbox::{SandboxRunOptions, SandboxSession};
use parking_lot::Mutex;
use tokio::sync::OnceCell;

const MODEL_HOME_ROOT: &str = "$HOME";
/// Skill root as the model sees it.
pub const MODEL_SKILL_ROOT: &str = "$HOME/.agents/skills";
/// Documented fallback when the sandbox has no usable home directory.
pub const FALLBACK_SKILL_ROOT: &str = "/workspace/skills";
const HOME_PROBE_COMMAND: &str = "printf '%s\\n' \"$HOME\"";

type HomeCache = Mutex<HashMap<String, Arc<OnceCell<Option<String>>>>>;
static SANDBOX_HOME_CACHE: LazyLock<HomeCache> = LazyLock::new(|| Mutex::new(HashMap::new()));

pub fn format_skill_model_path(name: &str, relative_path: &str) -> String {
    format_skill_path(name, relative_path, MODEL_SKILL_ROOT)
}

pub fn format_fallback_skill_path(name: &str, relative_path: &str) -> String {
    format_skill_path(name, relative_path, FALLBACK_SKILL_ROOT)
}

fn format_skill_path(name: &str, relative_path: &str, root: &str) -> String {
    format!("{root}/{name}/{relative_path}")
}

/// Resolves where skills live in the sandbox.
pub async fn resolve_sandbox_skill_root(sandbox: &dyn SandboxSession) -> String {
    resolve_sandbox_model_path(sandbox, MODEL_SKILL_ROOT).await
}

/// Resolves a leading `$HOME` in a model-supplied sandbox path without evaluating any other
/// shell syntax. Skill paths keep their `/workspace/skills` fallback when the sandbox has no
/// usable home directory.
pub async fn resolve_sandbox_model_path(sandbox: &dyn SandboxSession, path: &str) -> String {
    if !is_model_home_path(path) {
        return path.to_string();
    }
    if let Some(home) = resolve_sandbox_home(sandbox).await {
        let suffix = &path[MODEL_HOME_ROOT.len()..];
        return if suffix.is_empty() {
            home
        } else if home == "/" {
            suffix.to_string()
        } else {
            format!("{home}{suffix}")
        };
    }
    if is_model_skill_path(path) {
        return format!("{FALLBACK_SKILL_ROOT}{}", &path[MODEL_SKILL_ROOT.len()..]);
    }
    path.to_string()
}

pub async fn resolve_sandbox_skill_read_paths(
    sandbox: &dyn SandboxSession,
    name: &str,
    relative_path: &str,
) -> Vec<String> {
    vec![format_skill_path(
        name,
        relative_path,
        &resolve_sandbox_skill_root(sandbox).await,
    )]
}

pub async fn resolve_sandbox_skill_write_path(
    sandbox: &dyn SandboxSession,
    name: &str,
    relative_path: &str,
) -> String {
    format_skill_path(
        name,
        relative_path,
        &resolve_sandbox_skill_root(sandbox).await,
    )
}

async fn resolve_sandbox_home(sandbox: &dyn SandboxSession) -> Option<String> {
    let cell = SANDBOX_HOME_CACHE
        .lock()
        .entry(sandbox.id().to_string())
        .or_insert_with(|| Arc::new(OnceCell::new()))
        .clone();
    cell.get_or_init(|| probe_sandbox_home(sandbox))
        .await
        .clone()
}

async fn probe_sandbox_home(sandbox: &dyn SandboxSession) -> Option<String> {
    let result = sandbox
        .run(SandboxRunOptions::shell(HOME_PROBE_COMMAND))
        .await
        .ok()?;
    if result.exit_code != 0 {
        return None;
    }
    let home = result.stdout.trim();
    if !is_usable_sandbox_home(home) {
        return None;
    }
    Some(normalize_sandbox_home(home))
}

/// Forgets the cached home for a session.
pub fn forget_sandbox_home(session_id: &str) {
    SANDBOX_HOME_CACHE.lock().remove(session_id);
}

fn is_model_home_path(path: &str) -> bool {
    path == MODEL_HOME_ROOT || path.starts_with("$HOME/")
}

fn is_model_skill_path(path: &str) -> bool {
    path == MODEL_SKILL_ROOT || path.starts_with(&format!("{MODEL_SKILL_ROOT}/"))
}

fn is_usable_sandbox_home(path: &str) -> bool {
    !path.is_empty()
        && path.starts_with('/')
        && !path.contains('\0')
        && !path.contains('\n')
        && !path.contains('\r')
}

fn normalize_sandbox_home(home: &str) -> String {
    if home == "/" {
        home.to_string()
    } else {
        home.trim_end_matches('/').to_string()
    }
}

/// eve `shared/skill-paths.test.ts`.
#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use adam_definitions::sandbox::{
        SandboxCommandResult, SandboxNetworkPolicy, SandboxProcess, SandboxReadTextFileOptions,
        SandboxRemovePathOptions, SandboxRunOptions, SandboxSpawnOptions,
    };
    use adam_definitions::{BoxError, BoxFuture, BoxStream};
    use bytes::Bytes;
    use parking_lot::Mutex;

    use super::*;

    static NEXT_SANDBOX_ID: AtomicUsize = AtomicUsize::new(0);

    /// A fake sandbox that only answers the `$HOME` probe command and records every command it
    /// runs (`internal/testing/mocks/mock-sandbox.ts`'s `commandLog`).
    ///
    /// Each instance gets a process-unique [`id`](SandboxSession::id): [`resolve_sandbox_home`]
    /// caches its probed result in the process-wide [`SANDBOX_HOME_CACHE`], keyed by that id, so
    /// two fakes sharing an id would leak one test's cached `$HOME` into another.
    struct FakeSandbox {
        id: String,
        home_stdout: String,
        commands: Mutex<Vec<String>>,
    }

    impl FakeSandbox {
        fn new(home_stdout: impl Into<String>) -> Self {
            let id = NEXT_SANDBOX_ID.fetch_add(1, Ordering::SeqCst);
            Self {
                id: format!("fake-sandbox-{id}"),
                home_stdout: home_stdout.into(),
                commands: Mutex::new(Vec::new()),
            }
        }

        fn commands(&self) -> Vec<String> {
            self.commands.lock().clone()
        }
    }

    impl SandboxSession for FakeSandbox {
        fn id(&self) -> &str {
            &self.id
        }
        fn resolve_path(&self, path: &str) -> String {
            path.to_string()
        }
        fn run(
            &self,
            options: SandboxRunOptions,
        ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
            let command = options.shell_command().unwrap_or_default().to_string();
            Box::pin(async move {
                self.commands.lock().push(command.clone());
                if command == HOME_PROBE_COMMAND {
                    return Ok(SandboxCommandResult {
                        exit_code: 0,
                        stdout: self.home_stdout.clone(),
                        stderr: String::new(),
                    });
                }
                Ok(SandboxCommandResult {
                    exit_code: 127,
                    stdout: String::new(),
                    stderr: format!("fake sandbox: unknown command {command}"),
                })
            })
        }
        fn spawn(
            &self,
            _options: SandboxSpawnOptions,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
            Box::pin(async { Err("spawn unsupported".into()) })
        }
        fn read_file(
            &self,
            _path: &str,
        ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>>
        {
            Box::pin(async { Ok(None) })
        }
        fn read_binary_file(&self, _path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
            Box::pin(async { Ok(None) })
        }
        fn read_text_file(
            &self,
            _options: SandboxReadTextFileOptions,
        ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
            Box::pin(async { Ok(None) })
        }
        fn write_file(
            &self,
            _path: &str,
            _data: BoxStream<'static, Result<Bytes, BoxError>>,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Err("write_file unsupported".into()) })
        }
        fn write_binary_file(
            &self,
            _path: &str,
            _data: Bytes,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Err("write_binary_file unsupported".into()) })
        }
        fn write_text_file(
            &self,
            _path: &str,
            _text: String,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Err("write_text_file unsupported".into()) })
        }
        fn remove_path(
            &self,
            _options: SandboxRemovePathOptions,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn set_network_policy(
            &self,
            _policy: SandboxNetworkPolicy,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[test]
    fn formats_model_facing_and_fallback_skill_paths() {
        assert_eq!(
            format_skill_model_path("research", "SKILL.md"),
            format!("{MODEL_SKILL_ROOT}/research/SKILL.md")
        );
        assert_eq!(
            format_fallback_skill_path("research", "SKILL.md"),
            format!("{FALLBACK_SKILL_ROOT}/research/SKILL.md")
        );
    }

    #[tokio::test]
    async fn resolves_the_sandbox_skill_root_from_home() {
        let sandbox = FakeSandbox::new("/home/agent\n");

        assert_eq!(
            resolve_sandbox_skill_root(&sandbox).await,
            "/home/agent/.agents/skills"
        );
        assert_eq!(
            resolve_sandbox_skill_root(&sandbox).await,
            "/home/agent/.agents/skills"
        );
        assert_eq!(sandbox.commands(), vec![HOME_PROBE_COMMAND.to_string()]);
    }

    #[tokio::test]
    async fn expands_a_leading_home_in_model_supplied_paths() {
        let sandbox = FakeSandbox::new("/home/agent/\n");

        assert_eq!(
            resolve_sandbox_model_path(&sandbox, "$HOME/notes/todo.md").await,
            "/home/agent/notes/todo.md"
        );
        assert_eq!(
            resolve_sandbox_model_path(&sandbox, "$HOME").await,
            "/home/agent"
        );
        assert_eq!(sandbox.commands(), vec![HOME_PROBE_COMMAND.to_string()]);
    }

    #[tokio::test]
    async fn does_not_treat_lookalike_variables_or_embedded_home_as_home_paths() {
        let sandbox = FakeSandbox::new("/home/agent\n");

        assert_eq!(
            resolve_sandbox_model_path(&sandbox, "$HOME_DIR/notes.md").await,
            "$HOME_DIR/notes.md"
        );
        assert_eq!(
            resolve_sandbox_model_path(&sandbox, "/workspace/$HOME/notes.md").await,
            "/workspace/$HOME/notes.md"
        );
        assert!(sandbox.commands().is_empty());
    }

    #[tokio::test]
    async fn falls_back_to_workspace_skills_when_home_is_unusable() {
        let sandbox = FakeSandbox::new("\n");

        assert_eq!(
            resolve_sandbox_skill_root(&sandbox).await,
            FALLBACK_SKILL_ROOT
        );
        assert_eq!(
            resolve_sandbox_model_path(
                &sandbox,
                &format!("{MODEL_SKILL_ROOT}/research/references/catalog.md")
            )
            .await,
            "/workspace/skills/research/references/catalog.md"
        );
    }

    #[tokio::test]
    async fn reads_only_from_the_resolved_home_skill_root_when_home_is_usable() {
        let sandbox = FakeSandbox::new("/home/agent\n");

        assert_eq!(
            resolve_sandbox_skill_read_paths(&sandbox, "research", "SKILL.md").await,
            vec!["/home/agent/.agents/skills/research/SKILL.md".to_string()]
        );
    }

    #[tokio::test]
    async fn reads_from_workspace_skills_only_when_that_root_is_selected() {
        let sandbox = FakeSandbox::new("\n");

        assert_eq!(
            resolve_sandbox_skill_read_paths(&sandbox, "research", "SKILL.md").await,
            vec!["/workspace/skills/research/SKILL.md".to_string()]
        );
    }

    #[tokio::test]
    async fn resolves_model_facing_seed_paths_before_writing_to_the_sandbox() {
        let sandbox = FakeSandbox::new("/home/agent\n");

        assert_eq!(
            resolve_sandbox_model_path(
                &sandbox,
                &format!("{MODEL_SKILL_ROOT}/research/references/catalog.md")
            )
            .await,
            "/home/agent/.agents/skills/research/references/catalog.md"
        );
    }
}
