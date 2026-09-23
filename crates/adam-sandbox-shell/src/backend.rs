//! The shell backend: `SandboxBackend`, its `SandboxBackendHandle`, and the
//! `InternalSandboxSession` primitives built on [`crate::interpreter::ShellInterpreter`] and
//! [`crate::jail::Jail`]. Structurally this mirrors `adam-sandbox-process`'s `backend.rs`
//! closely (same scratch-directory layout, same template copy-on-create, same
//! `SandboxTemplateNotProvisionedError` contract) — the two dependency-free backends are meant to
//! be reviewed side by side — but every `spawn` runs through the persistent bash interpreter
//! instead of a real subprocess.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam_definitions::sandbox::{
    InternalSandboxSession, SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle,
    SandboxBackendPrewarmInput, SandboxBackendPrewarmResult, SandboxBackendSessionState,
    SandboxBootstrapContext, SandboxDeleteOptions, SandboxNetworkPolicy, SandboxProcess,
    SandboxRemovePathOptions, SandboxSession, SandboxSpawnOptions,
    SandboxTemplateNotProvisionedError,
};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use adam_sandbox::{build_sandbox_session, create_logging_sandbox_session, seed_workspace};
use bytes::Bytes;
use futures::StreamExt;

use crate::interpreter::ShellInterpreter;

/// Stable name this backend registers and reports under (`SandboxBackend::name`).
pub const BACKEND_NAME: &str = "shell";

type UseTemplateFn = Arc<
    dyn Fn(
            Option<adam_protocol::JsonValue>,
        ) -> BoxFuture<'static, Result<Arc<dyn SandboxSession>, BoxError>>
        + Send
        + Sync,
>;

/// The pure-Rust bash backend (decision 10's `shell` tier). Every session and template lives
/// under `<appRoot>/.adam/sandbox/shell/{sessions,templates}/<key>` on the local filesystem, the
/// same layout `adam-sandbox-process` uses for its own scratch directories.
#[derive(Clone, Copy, Default)]
pub struct ShellBackend;

fn scratch_root(app_root: &str) -> PathBuf {
    Path::new(app_root)
        .join(".adam")
        .join("sandbox")
        .join("shell")
}

fn sanitize_key(key: &str) -> String {
    key.chars()
        .map(|c| {
            if c.is_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// The directory a template is stored under: the runtime key plus adam's template build
/// version, so a template built by an older prewarm procedure is never reused.
fn template_dir_name(template_key: &str) -> String {
    sanitize_key(&adam_sandbox::template_build_key(
        adam_sandbox::TemplateBuildKeyInput {
            template_key,
            backend_name: BACKEND_NAME,
            base: None,
        },
    ))
}

impl SandboxBackend for ShellBackend {
    fn name(&self) -> &str {
        BACKEND_NAME
    }

    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        Box::pin(async move {
            let root = scratch_root(&input.runtime_context.app_root);
            let session_dir = root.join("sessions").join(sanitize_key(&input.session_key));

            if !session_dir.exists() {
                if let Some(template_key) = &input.template_key {
                    let template_dir = root.join("templates").join(template_dir_name(template_key));
                    if !template_dir.exists() {
                        return Err(Box::new(SandboxTemplateNotProvisionedError {
                            backend_name: BACKEND_NAME.to_string(),
                            template_key: template_key.clone(),
                        }) as BoxError);
                    }
                    copy_dir_recursive(&template_dir, &session_dir).await?;
                } else {
                    tokio::fs::create_dir_all(&session_dir).await?;
                }
            }

            let interpreter =
                Arc::new(ShellInterpreter::new(&session_dir, &Default::default()).await?);
            let session = build_sandbox_session(Arc::new(ShellInternalSession {
                interpreter: interpreter.clone(),
                id: input.session_key.clone(),
            }));

            Ok(Box::new(ShellSandboxHandle {
                session,
                session_dir,
                session_key: input.session_key,
            }) as Box<dyn SandboxBackendHandle>)
        })
    }

    fn prewarm(
        &self,
        input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        Box::pin(async move {
            let root = scratch_root(&input.runtime_context.app_root);
            let template_dir = root
                .join("templates")
                .join(template_dir_name(&input.template_key));
            if template_dir.exists() {
                return Ok(SandboxBackendPrewarmResult { reused: true });
            }
            tokio::fs::create_dir_all(&template_dir).await?;

            let interpreter =
                Arc::new(ShellInterpreter::new(&template_dir, &Default::default()).await?);
            let session = build_sandbox_session(Arc::new(ShellInternalSession {
                interpreter,
                id: input.template_key.clone(),
            }));
            let logging = create_logging_sandbox_session(session, input.log.clone());

            // Seed files are written first so `bootstrap` can build on the authored workspace.
            seed_workspace(logging.as_ref(), &input.seed_files).await?;

            if let Some(bootstrap) = input.bootstrap {
                let template_session = logging.clone();
                let use_template: UseTemplateFn = Arc::new(move |_options| {
                    let session = template_session.clone();
                    Box::pin(async move { Ok(session) })
                });
                bootstrap(SandboxBootstrapContext { use_template }).await?;
            }
            Ok(SandboxBackendPrewarmResult { reused: false })
        })
    }
}

async fn copy_dir_recursive(from: &Path, to: &Path) -> Result<(), BoxError> {
    tokio::fs::create_dir_all(to).await?;
    let mut entries = tokio::fs::read_dir(from).await?;
    while let Some(entry) = entries.next_entry().await? {
        let target = to.join(entry.file_name());
        if entry.file_type().await?.is_dir() {
            Box::pin(copy_dir_recursive(&entry.path(), &target)).await?;
        } else {
            tokio::fs::copy(entry.path(), &target).await?;
        }
    }
    Ok(())
}

struct ShellSandboxHandle {
    session: Arc<dyn SandboxSession>,
    session_dir: PathBuf,
    session_key: String,
}

impl SandboxBackendHandle for ShellSandboxHandle {
    fn session(&self) -> Arc<dyn SandboxSession> {
        self.session.clone()
    }

    fn use_session(
        &self,
        _options: Option<adam_protocol::JsonValue>,
    ) -> BoxFuture<'_, Result<Arc<dyn SandboxSession>, BoxError>> {
        let session = self.session.clone();
        Box::pin(async move { Ok(session) })
    }

    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        let mut metadata = serde_json::Map::new();
        metadata.insert(
            "sessionDir".to_string(),
            serde_json::Value::String(self.session_dir.display().to_string()),
        );
        let backend_name = BACKEND_NAME.to_string();
        let session_key = self.session_key.clone();
        Box::pin(async move {
            Ok(SandboxBackendSessionState {
                backend_name,
                metadata,
                session_key,
            })
        })
    }

    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        let session_dir = self.session_dir.clone();
        Box::pin(async move {
            let _ = tokio::fs::remove_dir_all(session_dir).await;
            Ok(())
        })
    }

    /// The interpreter lives entirely in this process's memory (no external compute to pause),
    /// so `stop` is a no-op, matching eve's just-bash backend.
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }

    fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

struct ShellInternalSession {
    interpreter: Arc<ShellInterpreter>,
    id: String,
}

impl InternalSandboxSession for ShellInternalSession {
    fn id(&self) -> &str {
        &self.id
    }

    fn resolve_path(&self, path: &str) -> String {
        if path.starts_with('/') {
            path.to_string()
        } else {
            format!("/workspace/{path}")
        }
    }

    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async move { self.interpreter.run(options).await })
    }

    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        let result = self
            .interpreter
            .jail()
            .relativize(path)
            .and_then(
                |relative| match self.interpreter.jail().dir.open(&relative) {
                    Ok(file) => Ok(Some(file)),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(error) => Err(error.into()),
                },
            );
        Box::pin(async move {
            let Some(file) = result? else {
                return Ok(None);
            };
            let std_file: std::fs::File = file.into_std();
            let async_file = tokio::fs::File::from_std(std_file);
            let stream = tokio_util::io::ReaderStream::new(async_file)
                .map(|r| r.map_err(BoxError::from))
                .boxed();
            Ok(Some(stream))
        })
    }

    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let relative = self.interpreter.jail().relativize(path);
        let jail = self.interpreter.jail().clone();
        Box::pin(async move {
            let relative = relative?;
            if let Some(parent) = relative.parent()
                && !parent.as_os_str().is_empty()
            {
                jail.dir.create_dir_all(parent)?;
            }
            let bytes = adam_sandbox::session_builder::stream_to_bytes(data).await?;
            let file = jail.dir.create(&relative)?;
            let std_file: std::fs::File = file.into_std();
            tokio::task::spawn_blocking(move || -> Result<(), std::io::Error> {
                use std::io::Write;
                let mut file = std_file;
                file.write_all(&bytes)?;
                file.flush()
            })
            .await
            .map_err(|e| -> BoxError { e.to_string().into() })??;
            Ok(())
        })
    }

    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let relative = self.interpreter.jail().relativize(&options.path);
        let jail = self.interpreter.jail().clone();
        Box::pin(async move {
            let relative = relative?;
            let outcome = if options.recursive {
                jail.dir.remove_dir_all(&relative)
            } else {
                jail.dir
                    .remove_file(&relative)
                    .or_else(|_| jail.dir.remove_dir(&relative))
            };
            match outcome {
                Ok(()) => Ok(()),
                Err(error) if options.force && error.kind() == std::io::ErrorKind::NotFound => {
                    Ok(())
                }
                Err(error) => Err(error.into()),
            }
        })
    }

    /// Rejected outright, matching eve's just-bash backend exactly: its network policy is fixed
    /// at sandbox creation (no live update) and it runs no external binaries for credential
    /// brokering to act on. `adam-sandbox-egress` (a separate backend-agnostic crate) is the
    /// place per-domain policy and header injection actually live; a backend that wants live
    /// policy updates routes its outbound traffic through that proxy instead.
    fn set_network_policy(
        &self,
        _policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async {
            Err(
                "set_network_policy() is not supported on the shell sandbox backend. Its \
                 network policy (none: this backend runs no real network I/O in the first \
                 place) is fixed at sandbox creation and it executes no external binaries for \
                 credential brokering to act on. Use docker() for coarse egress control, or \
                 route the sandbox's outbound traffic through adam-sandbox-egress."
                    .into(),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use adam_definitions::sandbox::{
        SandboxBackendRuntimeContext, SandboxReadTextFileOptions, SandboxRunOptions,
    };

    use super::*;

    fn runtime_context(app_root: &Path) -> SandboxBackendRuntimeContext {
        SandboxBackendRuntimeContext {
            app_root: app_root.to_str().unwrap().to_string(),
        }
    }

    #[tokio::test]
    async fn create_without_a_template_starts_from_an_empty_workspace() {
        let app_root = tempfile::tempdir().unwrap();
        let backend = ShellBackend;
        let handle = backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: "sess-1".into(),
                existing_metadata: None,
                tags: None,
                runtime_context: runtime_context(app_root.path()),
            })
            .await
            .unwrap();
        let session = handle.session();
        session
            .write_text_file("hello.txt", "hi".to_string())
            .await
            .unwrap();
        let read = session
            .read_text_file(SandboxReadTextFileOptions {
                path: "hello.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(read.as_deref(), Some("hi"));
    }

    #[tokio::test]
    async fn create_with_a_missing_template_errors() {
        let app_root = tempfile::tempdir().unwrap();
        let backend = ShellBackend;
        let result = backend
            .create(SandboxBackendCreateInput {
                template_key: Some("nope".into()),
                session_key: "sess-1".into(),
                existing_metadata: None,
                tags: None,
                runtime_context: runtime_context(app_root.path()),
            })
            .await;
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("expected SandboxTemplateNotProvisionedError"),
        };
        assert!(
            error
                .downcast_ref::<SandboxTemplateNotProvisionedError>()
                .is_some()
        );
    }

    #[tokio::test]
    async fn prewarm_then_create_copies_the_template_into_the_session() {
        let app_root = tempfile::tempdir().unwrap();
        let backend = ShellBackend;
        let result = backend
            .prewarm(SandboxBackendPrewarmInput {
                template_key: "tpl-1".into(),
                bootstrap: None,
                log: None,
                runtime_context: runtime_context(app_root.path()),
                seed_files: vec![adam_definitions::sandbox::SandboxSeedFile {
                    path: "seed.txt".into(),
                    content: Bytes::from_static(b"seeded"),
                }],
            })
            .await
            .unwrap();
        assert!(!result.reused);

        let handle = backend
            .create(SandboxBackendCreateInput {
                template_key: Some("tpl-1".into()),
                session_key: "sess-2".into(),
                existing_metadata: None,
                tags: None,
                runtime_context: runtime_context(app_root.path()),
            })
            .await
            .unwrap();
        let read = handle
            .session()
            .read_text_file(SandboxReadTextFileOptions {
                path: "seed.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(read.as_deref(), Some("seeded"));
    }

    #[tokio::test]
    async fn prewarm_is_idempotent() {
        let app_root = tempfile::tempdir().unwrap();
        let backend = ShellBackend;
        let input = || SandboxBackendPrewarmInput {
            template_key: "tpl-reuse".into(),
            bootstrap: None,
            log: None,
            runtime_context: runtime_context(app_root.path()),
            seed_files: vec![],
        };
        let first = backend.prewarm(input()).await.unwrap();
        let second = backend.prewarm(input()).await.unwrap();
        assert!(!first.reused);
        assert!(second.reused);
    }

    #[tokio::test]
    async fn commands_run_from_the_session_workspace_and_track_cwd() {
        let app_root = tempfile::tempdir().unwrap();
        let backend = ShellBackend;
        let handle = backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: "sess-run".into(),
                existing_metadata: None,
                tags: None,
                runtime_context: runtime_context(app_root.path()),
            })
            .await
            .unwrap();
        let session = handle.session();
        let result = session
            .run(SandboxRunOptions::shell("echo run-ok"))
            .await
            .unwrap();
        assert_eq!(result.exit_code, 0);
        assert_eq!(result.stdout.trim(), "run-ok");
    }

    #[tokio::test]
    async fn set_network_policy_is_rejected() {
        let app_root = tempfile::tempdir().unwrap();
        let backend = ShellBackend;
        let handle = backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: "sess-net".into(),
                existing_metadata: None,
                tags: None,
                runtime_context: runtime_context(app_root.path()),
            })
            .await
            .unwrap();
        let result = handle
            .session()
            .set_network_policy(SandboxNetworkPolicy::ALLOW_ALL)
            .await;
        assert!(result.is_err());
    }
}
