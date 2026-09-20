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
