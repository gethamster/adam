//! The process backend: `SandboxBackend`, its `SandboxBackendHandle`, and the
//! `InternalSandboxSession` primitives built on [`crate::jail::Jail`] and [`crate::exec`].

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
use adam_sandbox::local_template_prune::{
    PruneTemplateDirectoriesInput, prune_template_directories, publish_template_directory,
    temporary_template_directory, touch_template_directory,
};
use adam_sandbox::{build_sandbox_session, create_logging_sandbox_session, seed_workspace};
use bytes::Bytes;
use futures::StreamExt;

use crate::exec::spawn_in_jail_with;
use crate::jail::Jail;
use crate::network::{HostTools, Platform};
use crate::session_network::SessionNetwork;

/// Stable name this backend registers and reports under (`SandboxBackend::name`).
pub const BACKEND_NAME: &str = "process";

/// The `use(options?)` closure `SandboxBootstrapContext` hands a `bootstrap` hook, matching its
/// `use_template` field type.
type UseTemplateFn = Arc<
    dyn Fn(
            Option<adam_protocol::JsonValue>,
        ) -> BoxFuture<'static, Result<Arc<dyn SandboxSession>, BoxError>>
        + Send
        + Sync,
>;

/// Host-subprocess dev backend. Every session and template lives under
/// `<appRoot>/.adam/sandbox/{sessions,templates}/<key>` on the local filesystem.
///
/// Network policies are enforced per command (see [`crate::network`]). A policy the host
/// cannot enforce makes the session refuse to run commands, unless the backend opts into
/// best-effort networking.
#[derive(Clone, Copy, Default)]
pub struct ProcessBackend {
    /// `None` reads [`crate::network::BEST_EFFORT_NETWORK_ENV`] when a session opens.
    best_effort_network: Option<bool>,
}

/// Session metadata key holding a non-default network policy, restored on reopen.
const NETWORK_POLICY_METADATA_KEY: &str = "networkPolicy";

impl ProcessBackend {
    /// A backend whose best-effort networking follows
    /// [`crate::network::BEST_EFFORT_NETWORK_ENV`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets best-effort networking explicitly: `true` runs a policy this host cannot enforce
    /// through the egress proxy by `HTTP(S)_PROXY` only, instead of refusing it.
    pub fn with_best_effort_network(mut self, best_effort: bool) -> Self {
        self.best_effort_network = Some(best_effort);
        self
    }

    fn session_network(&self, root: &Path, session_key: &str) -> SessionNetwork {
        SessionNetwork::new(
            Platform::current(),
            HostTools::detect(),
            self.best_effort_network
                .unwrap_or_else(crate::network::best_effort_from_env),
            root.join("egress")
                .join(format!("{}-ca.pem", sanitize_key(session_key))),
        )
    }
}

fn scratch_root(app_root: &str) -> PathBuf {
    Path::new(app_root).join(".adam").join("sandbox")
}

/// Sanitizes a key for use as a single path segment (defense in depth alongside
/// [`Jail::relativize`]; keys come from the runtime, not directly from a model, but a session or
/// template key must never itself smuggle a path separator).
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

impl SandboxBackend for ProcessBackend {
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

            let jail = Arc::new(Jail::open(&session_dir)?);
            let network = Arc::new(self.session_network(&root, &input.session_key));
            let restored: Option<SandboxNetworkPolicy> = input
                .existing_metadata
                .as_ref()
                .and_then(|metadata| metadata.get(NETWORK_POLICY_METADATA_KEY))
                .and_then(|value| serde_json::from_value(value.clone()).ok());
            if let Some(policy) = restored {
                // An unenforceable policy stays recorded and fails every command closed; the
                // reopen itself still succeeds so the session's files remain reachable.
                if let Err(error) = network.apply(policy).await {
                    tracing::warn!(%error, "restored sandbox network policy cannot be enforced");
                }
            }
            let session = build_sandbox_session(Arc::new(ProcessInternalSession {
                jail: jail.clone(),
                id: input.session_key.clone(),
                network: network.clone(),
            }));

            Ok(Box::new(ProcessSandboxHandle {
                session,
                session_dir,
                session_key: input.session_key,
                network,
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
                touch_template_directory(&template_dir)?;
                return Ok(SandboxBackendPrewarmResult { reused: true });
            }
            // Build in a temporary sibling and rename it into place, so a crashed or failed
            // build never leaves a half-built template that a later session would copy
            // (eve's just-bash `prepare`).
            let temporary = temporary_template_directory(&template_dir);
            let network = Arc::new(self.session_network(&root, &input.template_key));
            let built = build_template(&temporary, network, &input).await;
            if let Err(error) = built {
                let _ = tokio::fs::remove_dir_all(&temporary).await;
                return Err(error);
            }
            let published = publish_template_directory(&temporary, &template_dir).await?;
            Ok(SandboxBackendPrewarmResult { reused: !published })
        })
    }
}

/// Removes stale process-backend template directories for one application (eve
/// `pruneJustBashSandboxTemplates`, the same rules over this backend's
/// `<appRoot>/.adam/sandbox/templates`).
pub async fn prune_process_sandbox_templates(
    app_root: &str,
    input: PruneTemplateDirectoriesInput,
) -> Result<Vec<PathBuf>, BoxError> {
    prune_template_directories(
        &adam_sandbox::local_template_prune::process_templates_directory(app_root),
        input,
    )
    .await
}

/// Seeds `directory` and runs the template's bootstrap in it.
async fn build_template(
    directory: &Path,
    network: Arc<SessionNetwork>,
    input: &SandboxBackendPrewarmInput,
) -> Result<(), BoxError> {
    tokio::fs::create_dir_all(directory).await?;
    let jail = Arc::new(Jail::open(directory)?);
    let session = build_sandbox_session(Arc::new(ProcessInternalSession {
        jail,
        id: input.template_key.clone(),
        network,
    }));
    let logging = create_logging_sandbox_session(session, input.log.clone());

    // Seed files are written first so `bootstrap` can build on the authored workspace.
    seed_workspace(logging.as_ref(), &input.seed_files).await?;

    if let Some(bootstrap) = &input.bootstrap {
        let template_session = logging.clone();
        let use_template: UseTemplateFn = Arc::new(move |_options| {
            let session = template_session.clone();
            Box::pin(async move { Ok(session) })
        });
        bootstrap(SandboxBootstrapContext { use_template }).await?;
    }
    Ok(())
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

struct ProcessSandboxHandle {
    session: Arc<dyn SandboxSession>,
    session_dir: PathBuf,
    session_key: String,
    network: Arc<SessionNetwork>,
}

impl SandboxBackendHandle for ProcessSandboxHandle {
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
        let policy = self.network.policy();
        if policy != SandboxNetworkPolicy::ALLOW_ALL
            && let Ok(value) = serde_json::to_value(policy)
        {
            metadata.insert(NETWORK_POLICY_METADATA_KEY.to_string(), value);
        }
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

    /// Permanently removes the session's scratch directory.
    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        let session_dir = self.session_dir.clone();
        Box::pin(async move {
            self.network.shutdown().await;
            let _ = tokio::fs::remove_dir_all(session_dir).await;
            Ok(())
        })
    }

    /// The process backend has no persistent compute to pause: the scratch directory already
    /// survives a process restart on its own. `stop` only stops the session's egress proxy; the
    /// policy stays recorded, so the next command restarts it.
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.network.shutdown().await;
            Ok(())
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.stop()
    }
}

struct ProcessInternalSession {
    jail: Arc<Jail>,
    id: String,
    network: Arc<SessionNetwork>,
}

impl InternalSandboxSession for ProcessInternalSession {
    fn command_uid(&self) -> BoxFuture<'_, Result<Option<u32>, BoxError>> {
        Box::pin(async {
            #[cfg(unix)]
            {
                // This executes the OS-owned host utility, never a sandbox-provided program.
                let output = tokio::process::Command::new("/usr/bin/id")
                    .arg("-u")
                    .output()
                    .await?;
                if !output.status.success() {
                    return Err("The host command identity could not be verified.".into());
                }
                Ok(std::str::from_utf8(&output.stdout)
                    .ok()
                    .and_then(|value| value.trim().parse().ok()))
            }
            #[cfg(not(unix))]
            Ok(None)
        })
    }

    fn supports_ephemeral_credential_overlays(&self) -> bool {
        self.network.supports_conditional_header_transforms()
    }
    fn install_credential_overlay(
        &self,
        overlay: adam_definitions::sandbox::SandboxCredentialOverlay,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move { self.network.install_credential_overlay(overlay).await })
    }
    fn remove_credential_overlay(
        &self,
        owner: String,
        lease_id: String,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.network
                .remove_credential_overlay(&owner, &lease_id)
                .await
        })
    }

    fn supports_conditional_header_transforms(&self) -> bool {
        self.network.supports_conditional_header_transforms()
    }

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
        let root_path = self.jail.root_path.clone();
        Box::pin(async move {
            let launch = self.network.launch(&options.cmd, &options.args).await?;
            spawn_in_jail_with(&root_path, options, Some(launch)).await
        })
    }

    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        let result =
            self.jail
                .relativize(path)
                .and_then(|relative| match self.jail.dir.open(&relative) {
                    Ok(file) => Ok(Some(file)),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(error) => Err(error.into()),
                });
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
        let relative = self.jail.relativize(path);
        let jail = self.jail.clone();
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
        let relative = self.jail.relativize(&options.path);
        let jail = self.jail.clone();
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

    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move { self.network.apply(policy).await })
    }
}

#[cfg(test)]
mod tests {
    use adam_definitions::sandbox::{
        SandboxBackendRuntimeContext, SandboxReadTextFileOptions, SandboxRunOptions,
    };

    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn command_uid_is_host_attested_even_when_sandbox_command_output_is_forged() {
        let directory = tempfile::tempdir().unwrap();
        let session = build_sandbox_session(Arc::new(ProcessInternalSession {
            jail: Arc::new(Jail::open(directory.path()).unwrap()),
            id: "uid-attestation".into(),
            network: Arc::new(SessionNetwork::new(
                Platform::current(),
                HostTools::detect(),
                false,
                directory.path().join("ca.pem"),
            )),
        }));
        let forged = session
            .run(SandboxRunOptions::shell("printf 'forged-uid\\n'"))
            .await
            .unwrap();
        assert_eq!(forged.stdout.trim(), "forged-uid");
        let expected = std::process::Command::new("/usr/bin/id")
            .arg("-u")
            .output()
            .unwrap();
        let expected: u32 = std::str::from_utf8(&expected.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(session.command_uid().await.unwrap(), Some(expected));
    }

    fn runtime_context(app_root: &Path) -> SandboxBackendRuntimeContext {
        SandboxBackendRuntimeContext {
            app_root: app_root.to_str().unwrap().to_string(),
        }
    }

    fn prewarm_input(app_root: &Path, template_key: &str) -> SandboxBackendPrewarmInput {
        SandboxBackendPrewarmInput {
            template_key: template_key.into(),
            bootstrap: None,
            log: None,
            runtime_context: runtime_context(app_root),
            seed_files: vec![adam_definitions::sandbox::SandboxSeedFile {
                path: "seed.txt".into(),
                content: Bytes::from_static(b"seeded"),
            }],
        }
    }

    fn template_entries(app_root: &Path) -> Vec<String> {
        let mut names: Vec<String> =
            std::fs::read_dir(scratch_root(app_root.to_str().unwrap()).join("templates"))
                .map(|entries| {
                    entries
                        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                        .collect()
                })
                .unwrap_or_default();
        names.sort();
        names
    }

    /// eve just-bash `prepare`: the template is built in a temporary sibling, so a failed
    /// bootstrap leaves neither a template a session would copy nor a temporary behind.
    #[tokio::test]
    async fn a_failed_prewarm_leaves_no_template_behind() {
        let app_root = tempfile::tempdir().unwrap();
        let backend = ProcessBackend::default();
        let mut input = prewarm_input(app_root.path(), "tpl-fail");
        input.bootstrap = Some(Arc::new(|_context| {
            Box::pin(async { Err::<(), BoxError>("bootstrap exploded".into()) })
        }));
        let Err(error) = backend.prewarm(input).await else {
            panic!("bootstrap fails")
        };
        assert!(error.to_string().contains("bootstrap exploded"));
        assert_eq!(template_entries(app_root.path()), Vec::<String>::new());

        let result = backend
            .prewarm(prewarm_input(app_root.path(), "tpl-fail"))
            .await
            .unwrap();
        assert!(!result.reused);
        let entries = template_entries(app_root.path());
        assert_eq!(entries.len(), 1);
        assert!(!entries[0].ends_with(".tmp"));
    }

    /// eve `pruneJustBashSandboxTemplates` over this backend's template directory: a reused
    /// template is touched, so pruning keeps it and removes the stale one.
    #[tokio::test]
    async fn reusing_a_template_touches_it_and_pruning_removes_stale_ones() {
        let app_root = tempfile::tempdir().unwrap();
        let backend = ProcessBackend::default();
        for key in ["tpl-old", "tpl-kept"] {
            backend
                .prewarm(prewarm_input(app_root.path(), key))
                .await
                .unwrap();
        }
        let templates = scratch_root(app_root.path().to_str().unwrap()).join("templates");
        for name in template_entries(app_root.path()) {
            filetime::set_file_mtime(
                templates.join(name),
                filetime::FileTime::from_unix_time(1, 0),
            )
            .unwrap();
        }
        let reused = backend
            .prewarm(prewarm_input(app_root.path(), "tpl-kept"))
            .await
            .unwrap();
        assert!(reused.reused);
        std::fs::create_dir_all(templates.join("tpl-crashed.1.tmp")).unwrap();
        filetime::set_file_mtime(
            templates.join("tpl-crashed.1.tmp"),
            filetime::FileTime::from_unix_time(1, 0),
        )
        .unwrap();

        let removed = prune_process_sandbox_templates(
            app_root.path().to_str().unwrap(),
            PruneTemplateDirectoriesInput {
                retain_count: Some(0),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(removed.len(), 2);
        let remaining = template_entries(app_root.path());
        assert_eq!(remaining.len(), 1);
        assert!(remaining[0].contains("tpl-kept"));

        let handle = backend
            .create(SandboxBackendCreateInput {
                template_key: Some("tpl-old".into()),
                session_key: "sess-pruned".into(),
                existing_metadata: None,
                tags: None,
                runtime_context: runtime_context(app_root.path()),
            })
            .await;
        assert!(handle.is_err(), "a pruned template must be re-provisioned");
    }

    #[tokio::test]
    async fn create_without_a_template_starts_from_an_empty_workspace() {
        let app_root = tempfile::tempdir().unwrap();
        let backend = ProcessBackend::new();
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
        let backend = ProcessBackend::new();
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
        let backend = ProcessBackend::new();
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
        let backend = ProcessBackend::new();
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
    async fn delete_removes_the_session_directory() {
        let app_root = tempfile::tempdir().unwrap();
        let backend = ProcessBackend::new();
        let handle = backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: "sess-del".into(),
                existing_metadata: None,
                tags: None,
                runtime_context: runtime_context(app_root.path()),
            })
            .await
            .unwrap();
        let state = handle.capture_state().await.unwrap();
        let session_dir = state.metadata.get("sessionDir").unwrap().as_str().unwrap();
        assert!(Path::new(session_dir).exists());
        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
        assert!(!Path::new(session_dir).exists());
    }

    #[tokio::test]
    async fn commands_run_from_the_session_workspace() {
        let app_root = tempfile::tempdir().unwrap();
        let backend = ProcessBackend::new();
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
        let result = handle
            .session()
            .run(SandboxRunOptions::shell("echo run-ok"))
            .await
            .unwrap();
        assert_eq!(result.exit_code, 0);
        assert_eq!(result.stdout.trim(), "run-ok");
    }
}
