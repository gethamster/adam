//! The Docker backend: `SandboxBackend`, its `SandboxBackendHandle`, and the
//! `InternalSandboxSession` primitives built on `docker exec` (see [`crate::exec`]).

use std::collections::HashMap;
use std::sync::Arc;

use adam_definitions::sandbox::{
    InternalSandboxSession, SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle,
    SandboxBackendPrewarmInput, SandboxBackendPrewarmResult, SandboxBackendSessionState,
    SandboxBootstrapContext, SandboxDeleteOptions, SandboxNetworkPolicy, SandboxProcess,
    SandboxRemovePathOptions, SandboxSession, SandboxSpawnOptions,
    SandboxTemplateNotProvisionedError,
};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use adam_sandbox::{
    TemplateBuildKeyInput, build_sandbox_session, create_logging_sandbox_session,
    seed_files_fingerprint, seed_workspace, template_build_key,
};
use bollard::Docker;
use bollard::models::ContainerCreateBody;
use bollard::query_parameters::{
    CommitContainerOptions, CreateContainerOptions, RemoveContainerOptions, StopContainerOptions,
};
use bytes::Bytes;
use futures::StreamExt;

use crate::exec::{exec_collect, spawn_exec};
use crate::network::{apply_network_policy, ensure_policy_networks, initial_network_for};

/// Stable name this backend registers and reports under (`SandboxBackend::name`).
pub const BACKEND_NAME: &str = "docker";
/// The base image `sandbox/Dockerfile` (repo root) builds; `adam build`/`docker build` produce
/// it before this backend is used. Prewarmed templates are committed as
/// `adam-sandbox-template:<templateKey>-b<build hash>`, where the build hash covers the base
/// image id and adam's template build procedure (see [`adam_sandbox::template_build`]).
pub const BASE_IMAGE: &str = "adam-sandbox-base:latest";
const TEMPLATE_IMAGE_PREFIX: &str = "adam-sandbox-template";
const WORKSPACE_DIR: &str = "/workspace";
/// Image label recording the exact seed files a template was built from.
const SEED_HASH_LABEL: &str = "adam.sandbox.seed-hash";
/// Image label recording the runtime template key a template was built for.
const TEMPLATE_KEY_LABEL: &str = "adam.sandbox.template-key";

/// The `use(options?)` closure `SandboxBootstrapContext` hands a `bootstrap` hook.
type UseTemplateFn = Arc<
    dyn Fn(
            Option<adam_protocol::JsonValue>,
        ) -> BoxFuture<'static, Result<Arc<dyn SandboxSession>, BoxError>>
        + Send
        + Sync,
>;

/// Docker sandbox backend. Connects lazily on first `create`/`prewarm` call.
#[derive(Clone)]
pub struct DockerBackend {
    docker: Arc<Docker>,
    /// Set once the daemon has been confirmed to run Linux containers.
    linux_daemon: Arc<tokio::sync::OnceCell<()>>,
}

impl DockerBackend {
    pub fn new() -> Result<Self, BoxError> {
        Ok(Self {
            docker: Arc::new(crate::daemon::connect()?),
            linux_daemon: Arc::default(),
        })
    }

    /// Confirms (once per backend) that the daemon runs Linux containers.
    async fn ensure_linux_daemon(&self) -> Result<(), BoxError> {
        self.linux_daemon
            .get_or_try_init(|| crate::daemon::ensure_linux_daemon(&self.docker))
            .await
            .map(|_| ())
    }

    /// The committed template image for `template_key` built from the base image `base_id`.
    fn template_image(template_key: &str, base_id: &str) -> String {
        format!(
            "{TEMPLATE_IMAGE_PREFIX}:{}",
            Self::template_tag(template_key, base_id)
        )
    }

    fn template_tag(template_key: &str, base_id: &str) -> String {
        sanitize_tag(&template_build_key(TemplateBuildKeyInput {
            template_key,
            backend_name: BACKEND_NAME,
            base: Some(base_id),
        }))
    }

    /// The base image's content id, which every template built from it is keyed by: rebuilding
    /// `adam-sandbox-base:latest` in place must not reuse templates built from the old base.
    async fn base_image_id(&self) -> Result<String, BoxError> {
        match self.docker.inspect_image(BASE_IMAGE).await {
            Ok(image) => Ok(image.id.unwrap_or_else(|| BASE_IMAGE.to_string())),
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) => Err(base_image_missing()),
            Err(error) => Err(error.into()),
        }
    }

    /// The seed fingerprint label of an existing image (empty when unlabelled), `None` when the
    /// image does not exist.
    async fn image_seed_hash(&self, image: &str) -> Result<Option<String>, BoxError> {
        match self.docker.inspect_image(image).await {
            Ok(inspect) => Ok(Some(
                inspect
                    .config
                    .and_then(|config| config.labels)
                    .and_then(|labels| labels.get(SEED_HASH_LABEL).cloned())
                    .unwrap_or_default(),
            )),
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn container_name(session_key: &str) -> String {
        format!("adam-sbx-{}", sanitize_tag(session_key))
    }

    async fn image_exists(&self, image: &str) -> Result<bool, BoxError> {
        match self.docker.inspect_image(image).await {
            Ok(_) => Ok(true),
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    /// `None` when no container has this name, else whether it is running.
    async fn container_running(&self, name: &str) -> Result<Option<bool>, BoxError> {
        match self.docker.inspect_container(name, None).await {
            Ok(container) => Ok(Some(
                container
                    .state
                    .and_then(|state| state.running)
                    .unwrap_or(false),
            )),
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
}

/// A tag/name segment safe for Docker's `[a-zA-Z0-9][a-zA-Z0-9_.-]*` image/container naming
/// rules.
fn sanitize_tag(value: &str) -> String {
    let sanitized: String = value
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.starts_with(|c: char| c.is_ascii_alphanumeric()) {
        sanitized
    } else {
        format!("k{sanitized}")
    }
}

impl SandboxBackend for DockerBackend {
    fn name(&self) -> &str {
        BACKEND_NAME
    }

    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        Box::pin(async move {
            self.ensure_linux_daemon().await?;
            let docker = self.docker.clone();
            let container_name = Self::container_name(&input.session_key);

            let running = self.container_running(&container_name).await?;
            if running == Some(false) {
                // A stopped session (`sandbox.stop()`, or a shutdown pause) reopens the same
                // durable container: its workspace survives, only compute resumes.
                docker.start_container(&container_name, None).await?;
            }
            if running.is_none() {
                let image = match &input.template_key {
                    Some(template_key) => {
                        let image =
                            Self::template_image(template_key, &self.base_image_id().await?);
                        if !self.image_exists(&image).await? {
                            return Err(Box::new(SandboxTemplateNotProvisionedError {
                                backend_name: BACKEND_NAME.to_string(),
                                template_key: template_key.clone(),
                            }) as BoxError);
                        }
                        image
                    }
                    None => {
                        ensure_base_image(&docker).await?;
                        BASE_IMAGE.to_string()
                    }
                };

                ensure_policy_networks(&docker).await?;
                let policy = SandboxNetworkPolicy::ALLOW_ALL;
                let labels: HashMap<String, String> = input
                    .tags
                    .clone()
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(k, v)| (format!("adam.sandbox.tag.{k}"), v))
                    .collect();

                docker
                    .create_container(
                        Some(CreateContainerOptions {
                            name: Some(container_name.clone()),
                            platform: String::new(),
                        }),
                        ContainerCreateBody {
                            image: Some(image),
                            working_dir: Some(WORKSPACE_DIR.to_string()),
                            tty: Some(false),
                            labels: Some(labels),
                            host_config: Some(bollard::models::HostConfig {
                                network_mode: Some(initial_network_for(&policy).to_string()),
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                    )
                    .await?;
                docker.start_container(&container_name, None).await?;
            }

            // Bind the handle to the container's immutable id, not its session-derived name: a
            // handle kept past `delete()` must never reach a later container that reuses the name.
            let container_id = docker
                .inspect_container(&container_name, None)
                .await?
                .id
                .unwrap_or(container_name);
            let session = build_sandbox_session(Arc::new(DockerInternalSession {
                docker: docker.clone(),
                container_id: container_id.clone(),
                id: input.session_key.clone(),
            }));

            Ok(Box::new(DockerSandboxHandle {
                docker,
                session,
                container_id,
                session_key: input.session_key,
            }) as Box<dyn SandboxBackendHandle>)
        })
    }

    fn prewarm(
        &self,
        input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        Box::pin(async move {
            self.ensure_linux_daemon().await?;
            let docker = self.docker.clone();
            let base_id = self.base_image_id().await?;
            let tag = Self::template_tag(&input.template_key, &base_id);
            let image = format!("{TEMPLATE_IMAGE_PREFIX}:{tag}");
            let seed_hash = seed_files_fingerprint(&input.seed_files);
            // The runtime key already covers the compiled seed tree; the label check also catches
            // a template built from different seeds under the same key (e.g. one committed while
            // prewarm dropped its seed files) and rebuilds it rather than reusing it.
            if self.image_seed_hash(&image).await?.as_deref() == Some(seed_hash.as_str()) {
                return Ok(SandboxBackendPrewarmResult { reused: true });
            }

            let container_name = format!("adam-sbx-prewarm-{tag}");
            if self.container_running(&container_name).await?.is_some() {
                docker
                    .remove_container(
                        &container_name,
                        Some(RemoveContainerOptions {
                            force: true,
                            ..Default::default()
                        }),
                    )
                    .await
                    .ok();
            }
            docker
                .create_container(
                    Some(CreateContainerOptions {
                        name: Some(container_name.clone()),
                        platform: String::new(),
                    }),
                    ContainerCreateBody {
                        image: Some(BASE_IMAGE.to_string()),
                        working_dir: Some(WORKSPACE_DIR.to_string()),
                        tty: Some(false),
                        ..Default::default()
                    },
                )
                .await?;
            docker.start_container(&container_name, None).await?;

            let session = build_sandbox_session(Arc::new(DockerInternalSession {
                docker: docker.clone(),
                container_id: container_name.clone(),
                id: input.template_key.clone(),
            }));
            let logging = create_logging_sandbox_session(session, input.log.clone());

            let bootstrap_result: Result<(), BoxError> = async {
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
                Ok(())
            }
            .await;

            if let Err(error) = bootstrap_result {
                docker
                    .remove_container(
                        &container_name,
                        Some(RemoveContainerOptions {
                            force: true,
                            ..Default::default()
                        }),
                    )
                    .await
                    .ok();
                return Err(error);
            }

            docker
                .stop_container(
                    &container_name,
                    Some(StopContainerOptions {
                        t: Some(5),
                        ..Default::default()
                    }),
                )
                .await
                .ok();
            docker
                .commit_container(
                    CommitContainerOptions {
                        container: Some(container_name.clone()),
                        repo: Some(TEMPLATE_IMAGE_PREFIX.to_string()),
                        tag: Some(tag.clone()),
                        ..Default::default()
                    },
                    bollard::models::ContainerConfig {
                        labels: Some(HashMap::from([
                            (SEED_HASH_LABEL.to_string(), seed_hash),
                            (TEMPLATE_KEY_LABEL.to_string(), input.template_key.clone()),
                        ])),
                        ..Default::default()
                    },
                )
                .await?;
            docker
                .remove_container(
                    &container_name,
                    Some(RemoveContainerOptions {
                        force: true,
                        ..Default::default()
                    }),
                )
                .await
                .ok();

            Ok(SandboxBackendPrewarmResult { reused: false })
        })
    }
}

async fn ensure_base_image(docker: &Docker) -> Result<(), BoxError> {
    if docker.inspect_image(BASE_IMAGE).await.is_ok() {
        return Ok(());
    }
    Err(base_image_missing())
}

fn base_image_missing() -> BoxError {
    format!(
        "the \"{BASE_IMAGE}\" image is not built. Run `docker build -t {BASE_IMAGE} sandbox/` \
         (from the repo root, see sandbox/Dockerfile) before serving traffic."
    )
    .into()
}

struct DockerSandboxHandle {
    docker: Arc<Docker>,
    session: Arc<dyn SandboxSession>,
    container_id: String,
    session_key: String,
}

impl SandboxBackendHandle for DockerSandboxHandle {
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
            "containerId".to_string(),
            serde_json::Value::String(self.container_id.clone()),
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
        let docker = self.docker.clone();
        let container_id = self.container_id.clone();
        Box::pin(async move {
            docker
                .remove_container(
                    &container_id,
                    Some(RemoveContainerOptions {
                        force: true,
                        ..Default::default()
                    }),
                )
                .await?;
            Ok(())
        })
    }

    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        let docker = self.docker.clone();
        let container_id = self.container_id.clone();
        Box::pin(async move {
            docker
                .stop_container(
                    &container_id,
                    Some(StopContainerOptions {
                        t: Some(10),
                        ..Default::default()
                    }),
                )
                .await?;
            Ok(())
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        // Preserve the container (a durable session must remain reattachable), just pause it.
        self.stop()
    }
}

struct DockerInternalSession {
    docker: Arc<Docker>,
    container_id: String,
    id: String,
}

impl InternalSandboxSession for DockerInternalSession {
    fn id(&self) -> &str {
        &self.id
    }

    fn resolve_path(&self, path: &str) -> String {
        if path.starts_with('/') {
            path.to_string()
        } else {
            format!("{WORKSPACE_DIR}/{path}")
        }
    }

    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        let docker = self.docker.clone();
        let container_id = self.container_id.clone();
        Box::pin(async move { spawn_exec(docker, container_id, options).await })
    }

    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        let docker = self.docker.clone();
        let container_id = self.container_id.clone();
        let path = path.to_string();
        Box::pin(async move {
            let (exit_code, stdout, _stderr) =
                exec_collect(&docker, &container_id, vec!["cat".into(), path], None).await?;
            if exit_code != 0 {
                return Ok(None);
            }
            Ok(Some(
                futures::stream::once(async move { Ok(stdout) }).boxed(),
            ))
        })
    }

    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let docker = self.docker.clone();
        let container_id = self.container_id.clone();
        let path = path.to_string();
        Box::pin(async move {
            let bytes = adam_sandbox::session_builder::stream_to_bytes(data).await?;
            let dir_argv = vec!["mkdir".to_string(), "-p".to_string(), parent_dir(&path)];
            let (mkdir_exit, _out, mkdir_err) =
                exec_collect(&docker, &container_id, dir_argv, None).await?;
            if mkdir_exit != 0 {
                return Err(format!(
                    "mkdir -p failed for \"{path}\": {}",
                    String::from_utf8_lossy(&mkdir_err)
                )
                .into());
            }

            let write_argv = vec![
                "sh".to_string(),
                "-c".to_string(),
                format!("cat > {}", shell_quote(&path)),
            ];
            let (exit_code, _out, stderr) =
                exec_collect(&docker, &container_id, write_argv, Some(bytes)).await?;
            if exit_code != 0 {
                return Err(format!(
                    "writing \"{path}\" failed: {}",
                    String::from_utf8_lossy(&stderr)
                )
                .into());
            }
            Ok(())
        })
    }

    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let docker = self.docker.clone();
        let container_id = self.container_id.clone();
        Box::pin(async move {
            let mut argv = vec!["rm".to_string()];
            if options.recursive {
                argv.push("-r".to_string());
            }
            if options.force {
                argv.push("-f".to_string());
            }
            argv.push(options.path.clone());
            let (exit_code, _out, stderr) =
                exec_collect(&docker, &container_id, argv, None).await?;
            if exit_code != 0 && !options.force {
                return Err(format!(
                    "removing \"{}\" failed: {}",
                    options.path,
                    String::from_utf8_lossy(&stderr)
                )
                .into());
            }
            Ok(())
        })
    }

    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let docker = self.docker.clone();
        let container_id = self.container_id.clone();
        Box::pin(async move { apply_network_policy(&docker, &container_id, &policy).await })
    }
}

fn parent_dir(path: &str) -> String {
    match path.rfind('/') {
        Some(0) => "/".to_string(),
        Some(index) => path[..index].to_string(),
        None => ".".to_string(),
    }
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(test)]
mod tests {
    use adam_definitions::sandbox::{
        SandboxBackendRuntimeContext, SandboxReadTextFileOptions, SandboxRunOptions,
    };

    use super::*;

    fn runtime_context() -> SandboxBackendRuntimeContext {
        SandboxBackendRuntimeContext {
            app_root: "/app".into(),
        }
    }

    /// Every test in this module needs a real, reachable Docker daemon with the
    /// `adam-sandbox-base` image already built; returns `None` (the test should skip cleanly,
    /// not fail) when either is missing, per the plan's requirement for Docker-dependent tests.
    async fn require_docker() -> Option<DockerBackend> {
        if !crate::daemon::is_docker_daemon_available() {
            eprintln!("skipping: no Docker daemon reachable");
            return None;
        }
        let backend = DockerBackend::new().ok()?;
        if backend.docker.ping().await.is_err() {
            eprintln!("skipping: Docker daemon did not respond to ping");
            return None;
        }
        if !backend.image_exists(BASE_IMAGE).await.unwrap_or(false) {
            eprintln!(
                "skipping: {BASE_IMAGE} is not built (docker build -t {BASE_IMAGE} sandbox/)"
            );
            return None;
        }
        Some(backend)
    }

    #[test]
    fn sanitizes_names_for_docker() {
        assert_eq!(sanitize_tag("sess/../key"), "sess_.._key");
        assert!(sanitize_tag("_leading").starts_with('k'));
    }

    #[tokio::test]
    async fn create_run_and_delete_round_trip() {
        let Some(backend) = require_docker().await else {
            return;
        };

        let handle = backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: format!("test-{}", uuid_like()),
                existing_metadata: None,
                tags: None,
                runtime_context: runtime_context(),
            })
            .await
            .unwrap();

        let session = handle.session();
        session
            .write_text_file("hello.txt", "docker-hi".to_string())
            .await
            .unwrap();
        let read = session
            .read_text_file(SandboxReadTextFileOptions {
                path: "hello.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(read.as_deref(), Some("docker-hi"));

        let result = session
            .run(SandboxRunOptions::shell("echo run-ok"))
            .await
            .unwrap();
        assert_eq!(result.exit_code, 0);
        assert_eq!(result.stdout.trim(), "run-ok");

        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn create_reopens_a_stopped_session_container() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let session_key = format!("test-{}", uuid_like());
        let input = || SandboxBackendCreateInput {
            template_key: None,
            session_key: session_key.clone(),
            existing_metadata: None,
            tags: None,
            runtime_context: runtime_context(),
        };
        let handle = backend.create(input()).await.unwrap();
        handle
            .session()
            .write_text_file("kept.txt", "kept".to_string())
            .await
            .unwrap();
        handle.stop().await.unwrap();

        let reopened = backend.create(input()).await.unwrap();
        let read = reopened
            .session()
            .read_text_file(SandboxReadTextFileOptions {
                path: "kept.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(read.as_deref(), Some("kept"));
        reopened
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    #[test]
    fn template_tags_rotate_with_the_base_image_and_keep_the_runtime_key() {
        let tag = DockerBackend::template_tag("eve-sbx-tpl-docker-s-h", "sha256:aaa");
        assert!(tag.starts_with("eve-sbx-tpl-docker-s-h-b"), "{tag}");
        assert_eq!(
            tag,
            DockerBackend::template_tag("eve-sbx-tpl-docker-s-h", "sha256:aaa")
        );
        assert_ne!(
            tag,
            DockerBackend::template_tag("eve-sbx-tpl-docker-s-h", "sha256:bbb"),
            "rebuilding the base image in place must not reuse old templates"
        );
        assert!(tag.len() <= 128, "docker tags are at most 128 characters");
    }

    fn seed_input(template_key: &str, content: &'static [u8]) -> SandboxBackendPrewarmInput {
        SandboxBackendPrewarmInput {
            template_key: template_key.to_string(),
            bootstrap: None,
            log: None,
            runtime_context: runtime_context(),
            seed_files: vec![adam_definitions::sandbox::SandboxSeedFile {
                path: "seed.txt".into(),
                content: Bytes::from_static(content),
            }],
        }
    }

    async fn read_seed(backend: &DockerBackend, template_key: &str) -> Option<String> {
        let handle = backend
            .create(SandboxBackendCreateInput {
                template_key: Some(template_key.to_string()),
                session_key: format!("test-{}", uuid_like()),
                existing_metadata: None,
                tags: None,
                runtime_context: runtime_context(),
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
        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
        read
    }

    #[tokio::test]
    async fn prewarm_then_create_reuses_the_committed_template() {
        let Some(backend) = require_docker().await else {
            return;
        };

        let template_key = format!("test-tpl-{}", uuid_like());
        let image =
            DockerBackend::template_image(&template_key, &backend.base_image_id().await.unwrap());
        let first = backend
            .prewarm(seed_input(&template_key, b"seeded-in-docker"))
            .await
            .unwrap();
        assert!(!first.reused);
        let first_id = backend.docker.inspect_image(&image).await.unwrap().id;

        // Same key, same seeds: the committed template is reused.
        let second = backend
            .prewarm(seed_input(&template_key, b"seeded-in-docker"))
            .await
            .unwrap();
        assert!(second.reused);
        assert_eq!(
            read_seed(&backend, &template_key).await.as_deref(),
            Some("seeded-in-docker")
        );

        // Same key, different seeds (a template built from stale seeds): rebuilt, not reused.
        let third = backend
            .prewarm(seed_input(&template_key, b"reseeded"))
            .await
            .unwrap();
        assert!(!third.reused);
        assert_eq!(
            read_seed(&backend, &template_key).await.as_deref(),
            Some("reseeded")
        );

        let remove = || {
            Some(bollard::query_parameters::RemoveImageOptions {
                force: true,
                ..Default::default()
            })
        };
        backend
            .docker
            .remove_image(&image, remove(), None)
            .await
            .ok();
        if let Some(first_id) = first_id {
            // The rebuild re-tagged the image; the first build is left dangling.
            backend
                .docker
                .remove_image(&first_id, remove(), None)
                .await
                .ok();
        }
    }

    #[tokio::test]
    async fn set_network_policy_switches_the_attached_network() {
        let Some(backend) = require_docker().await else {
            return;
        };

        let handle = backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: format!("test-{}", uuid_like()),
                existing_metadata: None,
                tags: None,
                runtime_context: runtime_context(),
            })
            .await
            .unwrap();
        let session = handle.session();

        session
            .set_network_policy(SandboxNetworkPolicy::DENY_ALL)
            .await
            .unwrap();
        let inspect = backend
            .docker
            .inspect_container(&format!("adam-sbx-{}", sanitize_tag(session.id())), None)
            .await
            .unwrap();
        let networks = inspect
            .network_settings
            .and_then(|settings| settings.networks)
            .unwrap_or_default();
        assert!(networks.contains_key(crate::network::DENY_NETWORK));
        assert!(!networks.contains_key(crate::network::ALLOW_NETWORK));

        session
            .set_network_policy(SandboxNetworkPolicy::ALLOW_ALL)
            .await
            .unwrap();

        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    // --- `execution/sandbox/bindings/docker.test.ts` and `docker.integration.test.ts` ---
    //
    // eve drives a fake `docker` CLI and asserts on argv; adam talks to the daemon through
    // bollard, so these run against the real daemon (skipping cleanly without one) and assert on
    // the resulting container state instead.

    fn create_input(session_key: &str, template_key: Option<&str>) -> SandboxBackendCreateInput {
        SandboxBackendCreateInput {
            template_key: template_key.map(str::to_string),
            session_key: session_key.to_string(),
            existing_metadata: None,
            tags: None,
            runtime_context: runtime_context(),
        }
    }

    /// "stops and removes the session container"
    #[tokio::test]
    async fn stops_and_removes_the_session_container() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let session_key = format!("test-{}", uuid_like());
        let handle = backend
            .create(create_input(&session_key, None))
            .await
            .unwrap();
        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
        assert_eq!(
            backend
                .container_running(&DockerBackend::container_name(&session_key))
                .await
                .unwrap(),
            None
        );
    }

    /// "keeps an old handle bound to the deleted container identity"
    #[tokio::test]
    async fn keeps_an_old_handle_bound_to_the_deleted_container_identity() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let session_key = format!("test-{}", uuid_like());
        let old_handle = backend
            .create(create_input(&session_key, None))
            .await
            .unwrap();
        old_handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
        let new_handle = backend
            .create(create_input(&session_key, None))
            .await
            .unwrap();

        // The stale handle still targets the deleted container, so the write fails rather than
        // landing in the session's new container.
        let stale = old_handle
            .session()
            .write_text_file("stale.txt", "stale".to_string())
            .await;
        assert!(
            stale.is_err(),
            "a deleted container's handle must not write"
        );
        let read = new_handle
            .session()
            .read_text_file(SandboxReadTextFileOptions {
                path: "stale.txt".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(read, None);
        new_handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    /// "throws SandboxTemplateNotProvisionedError when the template image is missing"
    #[tokio::test]
    async fn throws_sandbox_template_not_provisioned_error_when_the_template_image_is_missing() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let session_key = format!("test-{}", uuid_like());
        let template_key = format!("test-missing-tpl-{}", uuid_like());
        let Err(error) = backend
            .create(create_input(&session_key, Some(&template_key)))
            .await
        else {
            panic!("a missing template must not create a session");
        };
        let error = error
            .downcast_ref::<SandboxTemplateNotProvisionedError>()
            .expect("SandboxTemplateNotProvisionedError");
        assert_eq!(error.template_key, template_key);
        assert_eq!(error.backend_name, BACKEND_NAME);
    }

    /// "creates a session container from the template image with labels and tags"
    #[tokio::test]
    async fn creates_a_session_container_with_labels_and_tags() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let session_key = format!("test-{}", uuid_like());
        let mut input = create_input(&session_key, None);
        input.tags = Some([("agent".to_string(), "weather".to_string())].into());
        let handle = backend.create(input).await.unwrap();
        let inspect = backend
            .docker
            .inspect_container(&DockerBackend::container_name(&session_key), None)
            .await
            .unwrap();
        let labels = inspect
            .config
            .and_then(|config| config.labels)
            .unwrap_or_default();
        assert_eq!(
            labels.get("adam.sandbox.tag.agent").map(String::as_str),
            Some("weather")
        );
        let state = handle.capture_state().await.unwrap();
        assert_eq!(state.backend_name, BACKEND_NAME);
        assert_eq!(state.session_key, session_key);
        assert_eq!(
            state.metadata.get("containerId").and_then(|id| id.as_str()),
            inspect.id.as_deref()
        );
        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    /// "reattaches to a running container without docker run or start"
    #[tokio::test]
    async fn reattaches_to_a_running_container_without_docker_run_or_start() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let session_key = format!("test-{}", uuid_like());
        let name = DockerBackend::container_name(&session_key);
        let first = backend
            .create(create_input(&session_key, None))
            .await
            .unwrap();
        let before = backend.docker.inspect_container(&name, None).await.unwrap();
        let second = backend
            .create(create_input(&session_key, None))
            .await
            .unwrap();
        let after = backend.docker.inspect_container(&name, None).await.unwrap();
        assert_eq!(before.id, after.id, "the same container is reused");
        assert_eq!(
            before.state.and_then(|state| state.started_at),
            after.state.and_then(|state| state.started_at),
            "a running container is not restarted"
        );
        drop(first);
        second
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    /// "creates from the base image and applies base setup when no template exists"
    #[tokio::test]
    async fn creates_from_the_base_image_when_no_template_exists() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let session_key = format!("test-{}", uuid_like());
        let handle = backend
            .create(create_input(&session_key, None))
            .await
            .unwrap();
        let inspect = backend
            .docker
            .inspect_container(&DockerBackend::container_name(&session_key), None)
            .await
            .unwrap();
        assert_eq!(
            inspect.config.and_then(|config| config.image).as_deref(),
            Some(BASE_IMAGE)
        );
        let pwd = handle
            .session()
            .run(SandboxRunOptions::shell("pwd"))
            .await
            .unwrap();
        assert_eq!(pwd.stdout.trim(), WORKSPACE_DIR);
        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    /// "returns null from readFile for a missing path via the sentinel exit code", "round-trips
    /// binary bytes through writeFile and readFile", "maps removePath options onto rm flags"
    #[tokio::test]
    async fn session_file_primitives_round_trip_against_the_daemon() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let handle = backend
            .create(create_input(&format!("test-{}", uuid_like()), None))
            .await
            .unwrap();
        let session = handle.session();

        // readFile on a missing path is `None`, not an error.
        assert_eq!(
            session
                .read_text_file(SandboxReadTextFileOptions {
                    path: "missing.txt".into(),
                    ..Default::default()
                })
                .await
                .unwrap(),
            None
        );

        // Binary bytes (including NUL and non-UTF-8) survive a write/read round trip, and the
        // parent directory is created.
        let bytes =
            Bytes::from_static(&[0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0xff, 0x00]);
        session
            .write_binary_file("assets/fixture.bin", bytes.clone())
            .await
            .unwrap();
        assert_eq!(
            session
                .read_binary_file("assets/fixture.bin")
                .await
                .unwrap(),
            Some(bytes)
        );

        // A recursive, forced removal deletes a populated directory (`rm -rf`).
        session
            .write_text_file("skills/tenant/SKILL.md", "x".to_string())
            .await
            .unwrap();
        session
            .remove_path(adam_definitions::sandbox::SandboxRemovePathOptions {
                path: "skills/tenant".into(),
                force: true,
                recursive: true,
                abort: None,
            })
            .await
            .unwrap();
        let exists = session
            .run(SandboxRunOptions::shell(
                "test -e /workspace/skills/tenant && echo yes || echo no",
            ))
            .await
            .unwrap();
        assert_eq!(exists.stdout.trim(), "no");

        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    /// "builds, seeds, commits, and cleans up when the template image is missing" and "writes seed
    /// files before bootstrap and commits bootstrap outputs"
    #[tokio::test]
    async fn prewarm_writes_seed_files_before_bootstrap_and_commits_bootstrap_outputs() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let template_key = format!("test-tpl-{}", uuid_like());
        let seen_seed = Arc::new(parking_lot::Mutex::new(None::<Option<String>>));
        let observed = Arc::clone(&seen_seed);
        let mut input = seed_input(&template_key, b"authored seed");
        input.bootstrap = Some(Arc::new(move |context: SandboxBootstrapContext| {
            let observed = Arc::clone(&observed);
            Box::pin(async move {
                let sandbox = (context.use_template)(None).await?;
                let seed = sandbox
                    .read_text_file(SandboxReadTextFileOptions {
                        path: "seed.txt".into(),
                        ..Default::default()
                    })
                    .await?;
                *observed.lock() = Some(seed);
                sandbox
                    .write_text_file("bootstrap.txt", "bootstrap output".to_string())
                    .await?;
                Ok(())
            })
        }));
        let result = backend.prewarm(input).await.unwrap();
        assert!(!result.reused);
        assert_eq!(
            seen_seed.lock().clone(),
            Some(Some("authored seed".to_string())),
            "bootstrap sees the seed files"
        );

        // The prewarm container is cleaned up and the committed template carries both.
        let base_id = backend.base_image_id().await.unwrap();
        let tag = DockerBackend::template_tag(&template_key, &base_id);
        assert_eq!(
            backend
                .container_running(&format!("adam-sbx-prewarm-{tag}"))
                .await
                .unwrap(),
            None
        );
        let handle = backend
            .create(create_input(
                &format!("test-{}", uuid_like()),
                Some(&template_key),
            ))
            .await
            .unwrap();
        let read = |path: &'static str| {
            let session = handle.session();
            async move {
                session
                    .read_text_file(SandboxReadTextFileOptions {
                        path: path.into(),
                        ..Default::default()
                    })
                    .await
                    .unwrap()
            }
        };
        assert_eq!(read("seed.txt").await.as_deref(), Some("authored seed"));
        assert_eq!(
            read("bootstrap.txt").await.as_deref(),
            Some("bootstrap output")
        );
        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
        backend
            .docker
            .remove_image(
                &DockerBackend::template_image(&template_key, &base_id),
                Some(bollard::query_parameters::RemoveImageOptions {
                    force: true,
                    ..Default::default()
                }),
                None,
            )
            .await
            .ok();
    }

    fn uuid_like() -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        format!(
            "{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )
    }
}
