//! Explicit Unix-process Pi consumer over the caller's existing authorized sandbox.
//! Native retained-root capabilities are never replaced implicitly by this route.

mod paths;
mod process;
mod search;

use adam_definitions::sandbox_filesystem::{SandboxFileChange, SandboxFileChangeKind};
use paths::quote;
use process::Capture;
use std::{collections::BTreeMap, sync::Arc};

use adam_definitions::{
    context::CancelToken, sandbox::SandboxSession, sandbox_filesystem::SandboxPathPolicy,
};
use bytes::Bytes;

use crate::pi_remote_ops::{PiExecOptions, PiExecResult, PiFileChangeListener, PiGrepOptions};

/// Output admission, not authority to open a process, file, or repository.
#[derive(Clone, Debug)]
pub struct RemoteUnixLimits {
    pub file_bytes: usize,
    pub listing_bytes: usize,
    pub exec_bytes: usize,
}
impl Default for RemoteUnixLimits {
    fn default() -> Self {
        Self {
            file_bytes: 64 * 1024 * 1024,
            listing_bytes: 8 * 1024 * 1024,
            exec_bytes: 1024 * 1024,
        }
    }
}

/// A successful wait verifies the tracked leader only; descendants need adapter-specific proof.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RemoteTermination {
    NotStarted,
    LeaderExited(i32),
    Unverified(String),
}

#[derive(Debug, thiserror::Error)]
pub enum RemoteUnixError {
    #[error("remote Unix admission rejected: {0}")]
    Admission(String),
    #[error("remote Unix capability unsupported: {0}")]
    Unsupported(String),
    #[error(
        "remote operation cancelled; effects may be partial: {may_be_partial}; termination: {termination:?}"
    )]
    Cancelled {
        may_be_partial: bool,
        termination: RemoteTermination,
    },
    #[error(
        "remote transport failed: {message}; effects may be partial: {may_be_partial}; termination: {termination:?}"
    )]
    Transport {
        message: String,
        may_be_partial: bool,
        termination: RemoteTermination,
    },
    #[error(
        "remote command exited {status}: {diagnostic}; effects may be partial: {may_be_partial}; termination: {termination:?}"
    )]
    Command {
        status: i32,
        diagnostic: String,
        may_be_partial: bool,
        termination: RemoteTermination,
    },
}

pub struct RemoteUnixPiOps {
    session: Arc<dyn SandboxSession>,
    policy: SandboxPathPolicy,
    abort: CancelToken,
    limits: RemoteUnixLimits,
    env: BTreeMap<String, String>,
    listener: Option<PiFileChangeListener>,
    deadline: Option<tokio::time::Instant>,
    paths: Option<Arc<crate::pi_paths::PiPathMapper>>,
}

impl RemoteUnixPiOps {
    /// `abort` must include the owning turn/caller token. The consumer borrows session lifecycle.
    pub async fn new(
        session: Arc<dyn SandboxSession>,
        policy: SandboxPathPolicy,
        abort: CancelToken,
        limits: RemoteUnixLimits,
    ) -> Result<Self, RemoteUnixError> {
        if abort.is_cancelled() {
            return Err(RemoteUnixError::Cancelled {
                may_be_partial: false,
                termination: RemoteTermination::NotStarted,
            });
        }
        paths::validate_root(&policy.workspace)?;
        let policy = SandboxPathPolicy {
            workspace: paths::normalize(&policy.workspace)?,
            readable_roots: policy
                .readable_roots
                .iter()
                .map(|root| paths::validate_root(root).and_then(|()| paths::normalize(root)))
                .collect::<Result<_, _>>()?,
        };
        for root in &policy.readable_roots {
            paths::validate_root(root)?;
        }
        if limits.file_bytes == 0 || limits.listing_bytes == 0 || limits.exec_bytes == 0 {
            return Err(RemoteUnixError::Admission(
                "output limits must be positive".into(),
            ));
        }
        Ok(Self {
            session,
            policy,
            abort,
            limits,
            env: Default::default(),
            listener: None,
            deadline: None,
            paths: None,
        })
    }
    pub async fn new_with_paths(
        session: Arc<dyn SandboxSession>,
        paths: Arc<crate::pi_paths::PiPathMapper>,
        abort: CancelToken,
        limits: RemoteUnixLimits,
    ) -> Result<Self, RemoteUnixError> {
        let ops = Self::new(session, paths.policy().clone(), abort, limits).await?;
        Ok(Self {
            paths: Some(paths),
            ..ops
        })
    }
    pub fn paths(&self) -> Option<&crate::pi_paths::PiPathMapper> {
        self.paths.as_deref()
    }
    pub fn with_env(self, env: BTreeMap<String, String>) -> Self {
        Self { env, ..self }
    }
    pub fn with_file_change_listener(self, listener: PiFileChangeListener) -> Self {
        Self {
            listener: Some(listener),
            ..self
        }
    }
    pub async fn read_buffer(&self, path: &str) -> Result<Bytes, RemoteUnixError> {
        let resolved = self.resolve(path, false).await?;
        let result = self
            .command(
                format!("exec cat -- {}", quote(&resolved)),
                None,
                Capture::strict(self.limits.file_bytes),
                false,
            )
            .await?;
        result.success()?;
        Ok(Bytes::from(result.stdout))
    }
    pub async fn write_file(&self, path: &str, content: &str) -> Result<(), RemoteUnixError> {
        if content.len() > self.limits.file_bytes {
            return Err(RemoteUnixError::Admission(
                "file content exceeds admission limit".into(),
            ));
        }
        let resolved = self.resolve(path, true).await?;
        let previous = self
            .command(
                format!(
                    "if [ -e {} ]; then exit 0; else exit 1; fi",
                    quote(&resolved)
                ),
                None,
                Capture::strict(128),
                false,
            )
            .await?;
        if !matches!(previous.status, 0 | 1) {
            previous.success()?;
        }
        let parent = std::path::Path::new(&resolved)
            .parent()
            .and_then(std::path::Path::to_str)
            .ok_or_else(|| RemoteUnixError::Admission("missing writable parent".into()))?;
        let result = self
            .command(
                format!(
                    "mkdir -p -- {} && exec cat > {}",
                    quote(parent),
                    quote(&resolved)
                ),
                Some(Bytes::copy_from_slice(content.as_bytes())),
                Capture::strict(self.limits.file_bytes),
                true,
            )
            .await?;
        result.success()?;
        if let Some(listener) = &self.listener {
            listener(&SandboxFileChange {
                kind: if previous.status == 0 {
                    SandboxFileChangeKind::Modify
                } else {
                    SandboxFileChangeKind::Create
                },
                relative_path: self.relative(&resolved),
                content: Bytes::copy_from_slice(content.as_bytes()),
            });
        }
        Ok(())
    }
    pub async fn edit_file(
        &self,
        path: &str,
        old: &str,
        new: &str,
    ) -> Result<String, RemoteUnixError> {
        let current = String::from_utf8_lossy(&self.read_buffer(path).await?).into_owned();
        let index = current
            .find(old)
            .ok_or_else(|| RemoteUnixError::Admission("text to replace was not found".into()))?;
        let size = current
            .len()
            .checked_sub(old.len())
            .and_then(|size| size.checked_add(new.len()))
            .ok_or_else(|| RemoteUnixError::Admission("edited content size overflow".into()))?;
        if size > self.limits.file_bytes {
            return Err(RemoteUnixError::Admission(
                "edited content exceeds admission limit".into(),
            ));
        }
        let updated = format!(
            "{}{}{}",
            &current[..index],
            new,
            &current[index + old.len()..]
        );
        self.write_file(path, &updated).await?;
        Ok(updated)
    }
    pub async fn access(&self, path: &str) -> Result<(), RemoteUnixError> {
        self.read_buffer(path).await.map(|_| ())
    }
    /// Execution retains sandbox authorization; readable roots do not constrain arbitrary commands.
    pub async fn exec(
        &self,
        command: &str,
        cwd: &str,
        options: PiExecOptions,
    ) -> Result<PiExecResult, RemoteUnixError> {
        let abort =
            CancelToken::any(std::iter::once(self.abort.clone()).chain(options.abort.clone()));
        if abort.is_cancelled() {
            return Err(RemoteUnixError::Cancelled {
                may_be_partial: false,
                termination: RemoteTermination::NotStarted,
            });
        }
        let timeout_ms = match options.timeout_seconds.filter(|value| *value > 0.0) {
            Some(seconds) if seconds.is_finite() && seconds * 1000.0 <= u64::MAX as f64 => {
                Some((seconds * 1000.0).ceil() as u64)
            }
            Some(_) => {
                return Err(RemoteUnixError::Admission(
                    "execution timeout is out of range".into(),
                ));
            }
            None => None,
        };
        let scoped = Self {
            session: self.session.clone(),
            policy: self.policy.clone(),
            abort,
            limits: self.limits.clone(),
            env: self.env.clone(),
            listener: self.listener.clone(),
            paths: self.paths.clone(),
            deadline: timeout_ms
                .map(|ms| {
                    tokio::time::Instant::now()
                        .checked_add(std::time::Duration::from_millis(ms))
                        .ok_or_else(|| {
                            RemoteUnixError::Admission("process deadline is out of range".into())
                        })
                })
                .transpose()?,
        };
        let resolved = scoped.resolve(cwd, false).await?;
        self.assert_allowed(&resolved, true)?;
        let result = scoped
            .command(
                format!(
                    "cd -- {} || exit; exec bash -c {}",
                    quote(&resolved),
                    quote(command)
                ),
                None,
                Capture::execution(self.limits.exec_bytes),
                true,
            )
            .await?;
        if let Some(on_data) = options.on_data {
            let mut output = result.stdout;
            output.extend_from_slice(&result.stderr);
            if !output.is_empty() {
                on_data(Bytes::from(output));
            }
        }
        Ok(PiExecResult {
            exit_code: result.status,
        })
    }
}
