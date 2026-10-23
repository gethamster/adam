//! Native Pi operation consumer over an already-authorized sandbox capability.

pub(crate) mod logging;

use std::sync::Arc;

use adam_definitions::BoxError;
use adam_definitions::sandbox::SandboxSession;
use adam_definitions::sandbox_filesystem::{SandboxFileOps, SandboxPathPolicy};
use bytes::Bytes;

pub use adam_definitions::sandbox_filesystem::SandboxGrepOptions as PiGrepOptions;

pub type PiFileChangeListener =
    Arc<dyn Fn(&adam_definitions::sandbox_filesystem::SandboxFileChange) + Send + Sync>;

#[derive(Default)]
pub struct PiExecOptions {
    pub timeout_seconds: Option<f64>,
    pub abort: Option<adam_definitions::context::CancelToken>,
    pub on_data: Option<Arc<dyn Fn(Bytes) + Send + Sync>>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct PiExecResult {
    pub exit_code: i32,
}

pub struct PiRemoteOps {
    listener: Option<PiFileChangeListener>,
    paths: Option<Arc<crate::pi_paths::PiPathMapper>>,
    session: Arc<dyn SandboxSession>,
    files: Arc<dyn SandboxFileOps>,
    workspace: String,
    env: std::collections::BTreeMap<String, String>,
}

impl PiRemoteOps {
    pub async fn new(
        session: Arc<dyn SandboxSession>,
        policy: SandboxPathPolicy,
    ) -> Result<Self, BoxError> {
        let policy_workspace = policy.workspace.clone();
        let factory = session
            .filesystem()
            .ok_or("typed sandbox filesystem is unsupported by this provider")?;
        let files = factory.restrict(policy, Vec::new()).await?;
        Ok(Self {
            session,
            workspace: policy_workspace,
            env: Default::default(),
            listener: None,
            paths: None,
            files,
        })
    }

    pub async fn new_with_paths(
        session: Arc<dyn SandboxSession>,
        paths: Arc<crate::pi_paths::PiPathMapper>,
    ) -> Result<Self, BoxError> {
        let ops = Self::new(session, paths.policy().clone()).await?;
        Ok(Self {
            paths: Some(paths),
            ..ops
        })
    }
    pub fn paths(&self) -> Option<&crate::pi_paths::PiPathMapper> {
        self.paths.as_deref()
    }
    pub fn with_env(self, env: std::collections::BTreeMap<String, String>) -> Self {
        Self { env, ..self }
    }

    pub fn with_file_change_listener(self, listener: PiFileChangeListener) -> Self {
        Self {
            listener: Some(listener),
            ..self
        }
    }

    /// Execution retains the caller's authorized sandbox boundary; Pi read roots do not
    /// confine arbitrary shell commands. Output callback is buffered stdout followed by stderr.
    pub async fn exec(
        &self,
        command: &str,
        cwd: &str,
        options: PiExecOptions,
    ) -> Result<PiExecResult, BoxError> {
        if options
            .abort
            .as_ref()
            .is_some_and(adam_definitions::context::CancelToken::is_cancelled)
        {
            return Err("Pi execution was cancelled before admission".into());
        }
        let mut input = adam_definitions::sandbox::SandboxRunOptions::shell(command);
        let cwd = self.map_path(cwd, true)?;
        input.cwd = Some(execution_cwd(&self.workspace, &cwd)?);
        input.abort = options.abort;
        input.env = self.env.clone();
        if let Some(seconds) = options.timeout_seconds.filter(|seconds| *seconds > 0.0) {
            if !seconds.is_finite() || seconds * 1000.0 > u64::MAX as f64 {
                return Err("Pi execution timeout is out of range".into());
            }
            input.timeout_ms = Some((seconds * 1000.0).ceil() as u64);
        }
        let result = self.session.run(input).await?;
        if let Some(on_data) = options.on_data {
            let bytes = Bytes::from(format!("{}{}", result.stdout, result.stderr));
            if !bytes.is_empty() {
                on_data(bytes);
            }
        }
        Ok(PiExecResult {
            exit_code: result.exit_code,
        })
    }

    pub async fn read_buffer(&self, path: &str) -> Result<Bytes, BoxError> {
        self.files.read_buffer(self.map_path(path, false)?).await
    }
    pub async fn write_file(&self, path: &str, content: &str) -> Result<(), BoxError> {
        let change = self
            .files
            .write_file(self.map_path(path, true)?, content.into())
            .await?;
        if let Some(listener) = &self.listener {
            listener(&change);
        }
        Ok(())
    }
    pub async fn edit_file(&self, path: &str, old: &str, new: &str) -> Result<String, BoxError> {
        let result = self
            .files
            .edit_file(self.map_path(path, true)?, old.into(), new.into())
            .await?;
        if let Some(listener) = &self.listener {
            listener(&result.change);
        }
        Ok(result.content)
    }
    pub async fn list_directory(&self, path: &str, limit: usize) -> Result<Vec<String>, BoxError> {
        self.files
            .list_directory(self.map_path(path, false)?, limit)
            .await
    }
    pub async fn find_files(
        &self,
        pattern: &str,
        path: &str,
        limit: usize,
    ) -> Result<Vec<String>, BoxError> {
        self.files
            .find_files(pattern.into(), self.map_path(path, false)?, limit)
            .await
    }
    pub async fn grep_files(
        &self,
        pattern: &str,
        options: PiGrepOptions,
    ) -> Result<String, BoxError> {
        let path = self.map_path(&options.path, false)?;
        self.files
            .grep_files(pattern.into(), PiGrepOptions { path, ..options })
            .await
    }
    fn map_path(&self, path: &str, write: bool) -> Result<String, BoxError> {
        match &self.paths {
            Some(paths) if write => paths.to_sandbox_path(path),
            Some(paths) => paths.to_readable_sandbox_path(path),
            None => Ok(path.into()),
        }
    }
    pub async fn access(&self, path: &str) -> Result<(), BoxError> {
        self.read_buffer(path).await.map(|_| ())
    }
}

fn execution_cwd(workspace: &str, path: &str) -> Result<String, BoxError> {
    use std::path::{Component, Path, PathBuf};
    let candidate = if path.starts_with('/') {
        PathBuf::from(path)
    } else {
        Path::new(workspace).join(path)
    };
    let mut normalized = PathBuf::new();
    for component in candidate.components() {
        match component {
            Component::ParentDir => {
                if !normalized.pop() {
                    return Err("Pi execution cwd escapes the workspace".into());
                }
            }
            Component::CurDir => {}
            other => normalized.push(other.as_os_str()),
        }
    }
    if !normalized.starts_with(workspace) {
        return Err("Pi execution cwd escapes the workspace".into());
    }
    Ok(normalized.to_str().ok_or("invalid UTF-8 cwd")?.into())
}
