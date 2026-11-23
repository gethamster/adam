//! The Docker backend (`execution/sandbox/bindings/docker.ts`, `docker-container.ts`,
//! `docker-session.ts`): `SandboxBackend`, its `SandboxBackendHandle`, and the
//! `InternalSandboxSession` primitives built on `docker exec` (see [`crate::exec`]).
//!
//! Two-phase lifecycle mapped onto Docker primitives:
//!
//! - `prewarm` runs the base image, applies base setup, writes seed files, runs the authored
//!   `bootstrap`, then commits the container into a reusable template image.
//! - `create` starts (or restarts) one long-lived container per session key from the template
//!   image. The container's filesystem carries session state across reconnects, so `shutdown`
//!   only stops the container and the next `create` restarts it with state intact.

use std::collections::HashMap;
use std::sync::Arc;

use adam_definitions::sandbox::{
    InternalSandboxSession, SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle,
    SandboxBackendPrewarmInput, SandboxBackendPrewarmResult, SandboxBackendSessionState,
    SandboxBackendTags, SandboxBootstrapContext, SandboxCredentialRestoreRequirement,
    SandboxDeleteOptions, SandboxNetworkPolicy, SandboxProcess, SandboxRemovePathOptions,
    SandboxSession, SandboxSpawnOptions, SandboxTemplateNotProvisionedError,
};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use adam_sandbox::development::with_development_sandbox_tags;
use adam_sandbox::env::{ProcessSandboxEnv, SandboxEnv};
use adam_sandbox::{
    TemplateBuildKeyInput, build_sandbox_session, create_logging_sandbox_session,
    seed_files_fingerprint, seed_workspace, template_build_key,
};
use bollard::Docker;
use bollard::models::ContainerCreateBody;
use bollard::query_parameters::{
    CommitContainerOptions, CreateContainerOptions, CreateImageOptions, RemoveContainerOptions,
    StopContainerOptions,
};
use bytes::Bytes;
use futures::StreamExt;

use crate::egress::{CredentialRestoreGuard, DockerEgress, egress_exec_env, is_domain_policy};
use crate::exec::{
    ExecutionProfile, exec_collect, exec_collect_as, shell_quote, spawn_exec_profile,
};
use crate::network::{ensure_policy_networks, initial_network_for};
use crate::options::{
    DockerSandboxCreateOptions, DockerSandboxPullPolicy, ResolvedDockerSandboxOptions,
    create_docker_sandbox_options_hash, resolve_docker_sandbox_options,
};
use crate::templates::{
    DOCKER_TEMPLATE_IMAGE_REPOSITORY, PruneDockerSandboxTemplatesInput,
    docker_template_image_reference_from_tag, prune_docker_sandbox_templates,
    resolve_docker_template_marker_path, touch_docker_template_marker,
};

/// Stable name this backend registers and reports under (`SandboxBackend::name`).
pub const BACKEND_NAME: &str = "docker";
/// The base image `sandbox/Dockerfile` (repo root) builds; `adam build`/`docker build` produce
/// it before this backend is used. It is local-only, so it is never pulled. Prewarmed templates
/// are committed as `adam-sandbox-template:<templateKey>-b<build hash>`, where the build hash
/// covers the base image id, the backend options hash and adam's template build procedure (see
/// [`adam_sandbox::template_build`]).
pub const BASE_IMAGE: &str = "adam-sandbox-base:latest";
const WORKSPACE_DIR: &str = "/workspace";
/// Label every container and image this backend creates carries (`DOCKER_SANDBOX_LABEL`).
pub const DOCKER_SANDBOX_LABEL: &str = "adam.sandbox";
/// Image label recording the exact seed files a template was built from.
const SEED_HASH_LABEL: &str = "adam.sandbox.seed-hash";
/// Image label recording the runtime template key a template was built for.
const TEMPLATE_KEY_LABEL: &str = "adam.sandbox.template-key";
/// `capture_state` metadata key carrying an active domain allow-list, so a reopened session
/// re-establishes its egress proxy.
const NETWORK_POLICY_METADATA_KEY: &str = "networkPolicy";

/// PID 1 must outlive every exec'd command; the largest portable sleep argument keeps the
/// container alive without depending on GNU `sleep infinity` being present in the image.
pub(crate) const DOCKER_KEEPALIVE_ARGS: [&str; 2] = ["-c", "sleep 2147483647"];

/// Base setup applied to containers created from the raw base image
/// (`buildDockerBaseSetupScript`). Deliberately tiny: create `/workspace`, verify Bash, and
/// provide the standard file-descriptor path that Bash process substitution requires.
pub const DOCKER_BASE_SETUP_SCRIPT: &str = r#"set -e
mkdir -p /workspace
command -v bash >/dev/null 2>&1 || { echo "the sandbox image must provide bash" >&2; exit 70; }
if [ ! /dev/fd -ef /proc/self/fd ]; then
  [ ! -e /dev/fd ] || { echo "the sandbox runtime must expose open descriptors through /dev/fd" >&2; exit 70; }
  [ -d /proc/self/fd ] || { echo "the sandbox runtime must provide /proc/self/fd" >&2; exit 70; }
  ln -s /proc/self/fd /dev/fd 2>/dev/null || [ /dev/fd -ef /proc/self/fd ]
fi
test /dev/fd -ef /proc/self/fd || { echo "the sandbox runtime must expose open descriptors through /dev/fd" >&2; exit 70; }"#;

/// Exit code the read primitive uses to tell "missing" apart from real read failures.
const READ_MISSING_EXIT_CODE: i32 = 43;

/// The `use(options?)` closure `SandboxBootstrapContext` hands a `bootstrap` hook.
type UseTemplateFn = Arc<
    dyn Fn(
            Option<adam_protocol::JsonValue>,
        ) -> BoxFuture<'static, Result<Arc<dyn SandboxSession>, BoxError>>
        + Send
        + Sync,
>;

/// The role label of a container this backend starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ContainerRole {
    Session,
    TemplateBuild,
}

impl ContainerRole {
    fn label(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::TemplateBuild => "template-build",
        }
    }
}

/// Docker sandbox backend. Connects lazily on first `create`/`prewarm` call.
#[derive(Clone)]
pub struct DockerBackend {
    docker: Arc<Docker>,
    /// Set once the daemon has been confirmed reachable and running Linux containers.
    linux_daemon: Arc<tokio::sync::OnceCell<()>>,
    options: Arc<ResolvedDockerSandboxOptions>,
    options_hash: String,
    egress: Arc<DockerEgress>,
    env: Arc<dyn SandboxEnv>,
}

impl DockerBackend {
    /// The backend with default options (`docker()`).
    pub fn new() -> Result<Self, BoxError> {
        Self::with_options(DockerSandboxCreateOptions::default())
    }

    /// The backend with `docker(opts)` options.
    pub fn with_options(options: DockerSandboxCreateOptions) -> Result<Self, BoxError> {
        Ok(Self::from_client(crate::daemon::connect()?, options))
    }

    /// The backend over an already-configured client (a non-default `DOCKER_HOST`, or a test's
    /// unreachable endpoint).
    pub fn from_client(docker: Docker, options: DockerSandboxCreateOptions) -> Self {
        let docker = Arc::new(docker);
        let options = resolve_docker_sandbox_options(options);
        let options_hash = create_docker_sandbox_options_hash(&options);
        Self {
            egress: Arc::new(
                DockerEgress::new(docker.clone(), BASE_IMAGE)
                    .with_shared_state_directory(options.shared_state_directory.clone()),
            ),
            docker,
            linux_daemon: Arc::default(),
            options: Arc::new(options),
            options_hash,
            env: Arc::new(ProcessSandboxEnv),
        }
    }

    /// Replaces the environment the backend reads the dev run id from (tests).
    pub fn with_env(mut self, env: Arc<dyn SandboxEnv>) -> Self {
        self.env = env;
        self
    }

    /// The resolved `docker(opts)` options.
    pub fn options(&self) -> &ResolvedDockerSandboxOptions {
        &self.options
    }

    /// The underlying daemon client.
    pub fn client(&self) -> &Docker {
        &self.docker
    }

    /// Removes this application's stale template images
    /// ([`crate::templates::prune_docker_sandbox_templates`]).
    pub async fn prune_templates(
        &self,
        input: PruneDockerSandboxTemplatesInput,
    ) -> Result<Vec<String>, BoxError> {
        prune_docker_sandbox_templates(&self.docker, input).await
    }

    /// Confirms (once per backend, retrying after a failure) that the daemon is reachable and
    /// runs Linux containers.
    async fn ensure_linux_daemon(&self) -> Result<(), BoxError> {
        self.linux_daemon
            .get_or_try_init(|| crate::daemon::ensure_linux_daemon(&self.docker))
            .await
            .map(|_| ())
    }

    /// The template tag for `template_key` built from the base image `base_id` under this
    /// backend's options.
    fn template_tag(&self, template_key: &str, base_id: &str) -> String {
        template_tag_for(template_key, base_id, &self.options_hash)
    }

    fn template_image(&self, template_key: &str, base_id: &str) -> String {
        docker_template_image_reference_from_tag(&self.template_tag(template_key, base_id))
    }

    /// The template image `prewarm` commits (and `create` starts from) for `template_key` under
    /// the current base image and options; `None` when the base image is absent.
    pub async fn template_image_reference(
        &self,
        template_key: &str,
    ) -> Result<Option<String>, BoxError> {
        Ok(self
            .image_id(&self.options.image)
            .await?
            .map(|base_id| self.template_image(template_key, &base_id)))
    }

    /// An image's content id, `None` when it does not exist.
    async fn image_id(&self, image: &str) -> Result<Option<String>, BoxError> {
        match self.docker.inspect_image(image).await {
            Ok(inspect) => Ok(Some(inspect.id.unwrap_or_else(|| image.to_string()))),
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Makes the configured base image available per the pull policy
    /// (`ensureDockerBaseImage`) and returns its content id, which every template built from it
    /// is keyed by: rebuilding or re-pulling the base under the same tag must not reuse
    /// templates built from the old one. The default `adam-sandbox-base` image is built locally
    /// and never pulled.
    async fn ensure_base_image(&self) -> Result<String, BoxError> {
        let image = self.options.image.as_str();
        let local_only = image == BASE_IMAGE;
        let pull = match self.options.pull_policy {
            DockerSandboxPullPolicy::Always => !local_only,
            DockerSandboxPullPolicy::IfNotPresent | DockerSandboxPullPolicy::Never => {
                self.image_id(image).await?.is_none()
            }
        };
        if pull {
            if local_only {
                return Err(base_image_missing());
            }
            if self.options.pull_policy == DockerSandboxPullPolicy::Never {
                return Err(format!(
                    "The local sandbox base image \"{image}\" is not present locally and \
                     pullPolicy is \"never\". Pull the image manually or relax the pull policy."
                )
                .into());
            }
            self.pull_image(image).await?;
        }
        match self.image_id(image).await? {
            Some(id) => Ok(id),
            None if local_only => Err(base_image_missing()),
            None => Err(format!("the sandbox base image \"{image}\" is not present").into()),
        }
    }

    async fn pull_image(&self, image: &str) -> Result<(), BoxError> {
        let mut progress = self.docker.create_image(
            Some(CreateImageOptions {
                from_image: Some(image.to_string()),
                ..Default::default()
            }),
            None,
            None,
        );
        while let Some(event) = progress.next().await {
            let event = event.map_err(|error| -> BoxError {
                format!("pull base image \"{image}\": {error}").into()
            })?;
            if let Some(error) = event.error_detail.and_then(|detail| detail.message) {
                return Err(format!("pull base image \"{image}\": {error}").into());
            }
        }
        Ok(())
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

    pub(crate) fn container_name(session_key: &str) -> String {
        format!("adam-sbx-{}", sanitize_tag(session_key))
    }

    async fn image_exists(&self, image: &str) -> Result<bool, BoxError> {
        Ok(self.image_id(image).await?.is_some())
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

    /// Creates and starts one container (`startDockerContainer`): labelled with its role and
    /// tags, carrying the configured env, with a keepalive PID 1 that works on any image, on the
    /// coarse network matching `initial_policy`. A container that fails to start is removed.
    fn start_container<'a>(
        &'a self,
        name: &'a str,
        image: &'a str,
        initial_policy: &'a SandboxNetworkPolicy,
        role: ContainerRole,
        tags: Option<SandboxBackendTags>,
        credential_guarded: bool,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            ensure_policy_networks(&self.docker).await?;
            let mut labels = HashMap::from([
                (DOCKER_SANDBOX_LABEL.to_string(), "1".to_string()),
                (
                    format!("{DOCKER_SANDBOX_LABEL}.role"),
                    role.label().to_string(),
                ),
            ]);
            for (key, value) in
                with_development_sandbox_tags(tags, self.env.as_ref()).unwrap_or_default()
            {
                labels.insert(format!("{DOCKER_SANDBOX_LABEL}.tag.{key}"), value);
            }
            let shared_epoch = if matches!(role, ContainerRole::Session) {
                self.egress.shared_epoch()?
            } else {
                None
            };
            if let Some(epoch) = &shared_epoch {
                labels.insert(crate::shared_authority::EPOCH_LABEL.into(), epoch.clone());
            }
            let workspace_volume =
                if self.options.workspace_volume && matches!(role, ContainerRole::Session) {
                    Some(
                        crate::credential_command::create_workspace_volume(
                            &self.docker,
                            self.egress.credential_owner().await?,
                        )
                        .await?,
                    )
                } else {
                    None
                };
            if let Some(volume) = &workspace_volume {
                labels.insert(
                    crate::credential_command::WORKSPACE_VOLUME_LABEL.to_string(),
                    volume.clone(),
                );
                labels.insert(
                    crate::credential_command::CREDENTIAL_OWNER_LABEL.to_string(),
                    self.egress.credential_owner().await?.to_string(),
                );
            }
            if credential_guarded {
                labels.insert(
                    crate::credential_command::CREDENTIAL_OWNER_LABEL.to_string(),
                    self.egress.credential_owner().await?.to_string(),
                );
            }
            let env: Vec<String> = self
                .options
                .env
                .iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect();

            let created = self
                .docker
                .create_container(
                    Some(CreateContainerOptions {
                        name: Some(name.to_string()),
                        platform: String::new(),
                    }),
                    ContainerCreateBody {
                        image: Some(image.to_string()),
                        working_dir: Some(WORKSPACE_DIR.to_string()),
                        entrypoint: Some(vec!["/bin/sh".to_string()]),
                        cmd: Some(DOCKER_KEEPALIVE_ARGS.map(str::to_string).to_vec()),
                        env: Some(env),
                        tty: Some(false),
                        labels: Some(labels),
                        host_config: Some(bollard::models::HostConfig {
                            network_mode: Some(initial_network_for(initial_policy).to_string()),
                            mounts: workspace_volume.as_ref().map(|volume| {
                                vec![crate::credential_command::volume_mount(
                                    volume,
                                    WORKSPACE_DIR,
                                )]
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .await;
            let created = match created {
                Ok(created) => created,
                Err(error) => {
                    if let Some(volume) = &workspace_volume {
                        crate::credential_command::remove_workspace_volume(&self.docker, volume)
                            .await?;
                    }
                    return Err(error.into());
                }
            };
            if let Some(epoch) = shared_epoch {
                self.egress
                    .create_shared_record(
                        &created.id,
                        workspace_volume
                            .as_deref()
                            .ok_or("Shared Docker sources require a named workspace volume.")?,
                        None,
                        &epoch,
                        initial_policy.clone(),
                    )
                    .await?;
            }
            if let Err(error) = self.docker.start_container(&created.id, None).await {
                remove_container_quietly(&self.docker, &created.id).await;
                if let Some(volume) = &workspace_volume {
                    crate::credential_command::remove_workspace_volume(&self.docker, volume)
                        .await?;
                }
                return Err(error.into());
            }
            Ok(())
        })
    }

    /// Applies the framework base setup as root (`runDockerBaseSetup`).
    async fn run_base_setup(&self, container: &str) -> Result<(), BoxError> {
        let (exit_code, stdout, stderr) = exec_collect_as(
            &self.docker,
            container,
            vec![
                "/bin/sh".to_string(),
                "-c".to_string(),
                DOCKER_BASE_SETUP_SCRIPT.to_string(),
            ],
            None,
            Some("root"),
        )
        .await?;
        if exit_code != 0 {
            let detail = if stderr.is_empty() { stdout } else { stderr };
            return Err(format!(
                "prepare base runtime in sandbox container \"{container}\" failed (exit \
                 {exit_code}): {}",
                String::from_utf8_lossy(&detail).trim()
            )
            .into());
        }
        Ok(())
    }

    fn internal_session(&self, container_id: String, id: String) -> Arc<dyn SandboxSession> {
        build_sandbox_session(Arc::new(DockerInternalSession {
            docker: self.docker.clone(),
            egress: self.egress.clone(),
            container_id,
            id,
            execution_profile: ExecutionProfile::Ordinary,
            credential_image: self
                .options
                .workspace_volume
                .then(|| self.options.image.clone()),
        }))
    }

    async fn container_id(&self, name: &str) -> Result<String, BoxError> {
        let id = self.docker.inspect_container(name, None).await?.id;
        match id {
            Some(id) if !id.is_empty() => Ok(id),
            _ => Err(format!(
                "Docker returned an empty identity for sandbox container \"{name}\"."
            )
            .into()),
        }
    }
}

/// `<templateKey>-b<hash>` where the hash covers adam's build procedure, the base image id and
/// the backend options hash; sanitized for Docker's tag rules.
fn template_tag_for(template_key: &str, base_id: &str, options_hash: &str) -> String {
    let base = format!("{base_id}+{options_hash}");
    sanitize_tag(&template_build_key(TemplateBuildKeyInput {
        template_key: &template_key.to_lowercase(),
        backend_name: BACKEND_NAME,
        base: Some(&base),
    }))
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

async fn remove_container_quietly(docker: &Docker, container: &str) {
    docker
        .remove_container(
            container,
            Some(RemoveContainerOptions {
                force: true,
                ..Default::default()
            }),
        )
        .await
        .ok();
}

/// `docker stop -t 0`: PID 1 is a keepalive shell that ignores SIGTERM, so any grace period is
/// pure waiting.
pub(crate) async fn stop_container_now(docker: &Docker, container: &str) -> Result<(), BoxError> {
    match docker
        .stop_container(
            container,
            Some(StopContainerOptions {
                t: Some(0),
                ..Default::default()
            }),
        )
        .await
    {
        Ok(()) => Ok(()),
        // Already stopped.
        Err(bollard::errors::Error::DockerResponseServerError {
            status_code: 304, ..
        }) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn policy_from_metadata(
    metadata: Option<&serde_json::Map<String, adam_protocol::JsonValue>>,
) -> Option<SandboxNetworkPolicy> {
    metadata
        .and_then(|metadata| metadata.get(NETWORK_POLICY_METADATA_KEY))
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

impl DockerBackend {
    async fn create_inner(
        &self,
        input: SandboxBackendCreateInput,
        requested_requirement: Option<SandboxCredentialRestoreRequirement>,
    ) -> Result<Box<dyn SandboxBackendHandle>, BoxError> {
        // Validate before probing Docker or acquiring any host resources.
        let requested_requirement = if self.options.shared_state_directory.is_some() {
            if !self.options.workspace_volume {
                return Err("Shared Docker credential authority requires workspace_volume.".into());
            }
            SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms
                .ensure_policy(&self.options.network_policy)?;
            Some(SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms)
        } else {
            requested_requirement
        };
        if let Some(requirement) = requested_requirement {
            self.validate_restore_candidates(&input, requirement)?;
        }
        self.ensure_linux_daemon().await?;
        let _creation =
            crate::session_create_lock::acquire(&self.docker, &input.session_key).await?;
        self.egress.with_authority(async {
            let docker = self.docker.clone();
            let container_name = Self::container_name(&input.session_key);
            let _workspace_admission = self.egress.workspace_mutations.admission.lock().await;
            let admission = self.egress.lock_credential_restore().await;
            let running = Box::pin(self.container_running(&container_name)).await?;
            let existing_id = if running.is_some() {
                let id = Box::pin(self.container_id(&container_name)).await?;
                Box::pin(self.egress.bind_shared(&id)).await?;
                Box::pin(self.egress.shared_source_idle(&id)).await?;
                Box::pin(self.egress.ensure_credential_source_owner(&id)).await?;
                self.egress
                    .workspace_mutations
                    .ensure_source_unfenced(&id)?;
                Some(id)
            } else {
                None
            };
            let requirement = requested_requirement.or_else(|| {
                existing_id
                    .as_deref()
                    .and_then(|id| admission.remembered_requirement(id))
            });
            let restore_guard = if let Some(requirement) = requirement {
                self.validate_restore_candidates(&input, requirement)?;
                if let Some(id) = &existing_id {
                    Box::pin(self.validate_restore_identity(&input, id)).await?;
                    Box::pin(admission.verify_existing(id, requirement)).await?;
                    admission.retain_requirement(id, requirement);
                }
                Some(admission)
            } else {
                drop(admission);
                None
            };
            let mut fresh_policy = None;
            match running {
                // A stopped session (`sandbox.stop()`, or a shutdown pause) reopens the same
                // durable container: its workspace survives, only compute resumes.
                Some(false) => {
                    docker
                        .start_container(
                            existing_id
                                .as_deref()
                                .ok_or("Stopped sandbox identity is missing.")?,
                            None,
                        )
                        .await?
                }
                Some(true) => {}
                None => match &input.template_key {
                    Some(template_key) => {
                        let not_provisioned = || {
                            Box::new(SandboxTemplateNotProvisionedError {
                                backend_name: BACKEND_NAME.to_string(),
                                template_key: template_key.clone(),
                            }) as BoxError
                        };
                        let Some(base_id) = Box::pin(self.image_id(&self.options.image)).await? else {
                            return Err(not_provisioned());
                        };
                        let tag = self.template_tag(template_key, &base_id);
                        let image = docker_template_image_reference_from_tag(&tag);
                        if !Box::pin(self.image_exists(&image)).await? {
                            return Err(not_provisioned());
                        }
                        touch_docker_template_marker(
                            &resolve_docker_template_marker_path(&input.runtime_context.app_root, &tag),
                            &image,
                        )?;
                        // A template-backed container that fails to start means the template
                        // is unusable: report it as not provisioned so the caller rebuilds it.
                        if let Err(error) = self
                            .start_container(
                                &container_name,
                                &image,
                                &self.options.network_policy,
                                ContainerRole::Session,
                                input.tags.clone(),
                                requirement.is_some(),
                            )
                            .await
                        {
                            tracing::warn!(%error, "template-backed sandbox container failed to start");
                            return Err(not_provisioned());
                        }
                        fresh_policy = Some(self.options.network_policy.clone());
                    }
                    None => {
                        let _ = Box::pin(self.ensure_base_image()).await?;
                        self.start_container(
                            &container_name,
                            &self.options.image,
                            if requirement.is_some() {
                                &self.options.network_policy
                            } else {
                                &SandboxNetworkPolicy::ALLOW_ALL
                            },
                            ContainerRole::Session,
                            input.tags.clone(),
                            requirement.is_some(),
                        )
                        .await?;
                        Box::pin(self.run_base_setup(&container_name)).await?;
                        fresh_policy = Some(self.options.network_policy.clone());
                    }
                },
            }

            // Bind the handle to the container's immutable id, not its session-derived name: a
            // handle kept past `delete()` must never reach a later container that reuses the name.
            let container_id = match existing_id {
                Some(id) => id,
                None => Box::pin(self.container_id(&container_name)).await?,
            };
            Box::pin(self.egress.ensure_credential_source_owner(&container_id))
                .await?;
            if let (Some(guard), Some(requirement)) = (&restore_guard, requirement) {
                guard.retain_requirement(&container_id, requirement);
            }

            if let Some(expected) = input
                .existing_metadata
                .as_ref()
                .and_then(|metadata| metadata.get("workspaceVolume"))
                .and_then(|value| value.as_str())
            {
                let actual =
                    Box::pin(crate::credential_command::workspace_volume(&docker, &container_id)).await?;
                if actual.as_deref() != Some(expected) {
                    return Err("Captured sandbox workspace volume identity has changed.".into());
                }
            }

            match fresh_policy {
                // Template-less containers start on allow-all for base setup; the configured
                // policy applies after it.
                Some(policy) => {
                    // Even permissive fresh state is explicitly initialized and verified by this owner.
                    Box::pin(self.apply_restore_policy(&container_id, &policy, restore_guard.as_ref()))
                        .await?;
                }
                None => {
                    // Reopen: restore an allow-listed session's egress; otherwise leave the
                    // container's coarse network as it was.
                    let shared_policy = Box::pin(self.egress.shared_resume_policy(&container_id)).await?;
                    let policy = if self.options.shared_state_directory.is_some() { shared_policy.clone() } else { policy_from_metadata(input.existing_metadata.as_ref()).or_else(|| self.egress.remembered_policy(&container_id)) };
                    match policy {
                        Some(policy)
                            if shared_policy.is_some() || (is_domain_policy(&policy) && !self.egress.is_active(&container_id)) =>
                        {
                            Box::pin(self.apply_restore_policy(&container_id, &policy, restore_guard.as_ref()))
                                .await?;
                        }
                        Some(_) => {}
                        None if restore_guard.is_some() => {
                            // Preflight proved the current base; a headerless no-op must not disturb
                            // separately scoped gh overlays or child command routes.
                        }
                        None => Box::pin(self.suspend_restore_source(&container_id, None)).await?,
                    }
                }
            }

            let session = self.internal_session(container_id.clone(), input.session_key.clone());
            Ok(Box::new(DockerSandboxHandle {
                docker,
                egress: self.egress.clone(),
                session,
                container_id,
                session_key: input.session_key,
                workspace_volume: self.options.workspace_volume,
            }) as Box<dyn SandboxBackendHandle>)
        }).await
    }

    fn validate_restore_candidates(
        &self,
        input: &SandboxBackendCreateInput,
        requirement: SandboxCredentialRestoreRequirement,
    ) -> Result<(), BoxError> {
        requirement.ensure_policy(&self.options.network_policy)?;
        if let Some(value) = input
            .existing_metadata
            .as_ref()
            .and_then(|metadata| metadata.get(NETWORK_POLICY_METADATA_KEY))
        {
            let policy: SandboxNetworkPolicy =
                serde_json::from_value(value.clone()).map_err(|_| -> BoxError {
                    "Captured network policy cannot be verified for credential-safe restoration."
                        .into()
                })?;
            requirement.ensure_policy(&policy)?;
        }
        Ok(())
    }

    async fn validate_restore_identity(
        &self,
        input: &SandboxBackendCreateInput,
        container: &str,
    ) -> Result<(), BoxError> {
        if let Some(value) = input
            .existing_metadata
            .as_ref()
            .and_then(|metadata| metadata.get("containerId"))
            && value.as_str() != Some(container)
        {
            return Err(
                "Captured sandbox identity does not match the owned restore source.".into(),
            );
        }
        if let Some(value) = input
            .existing_metadata
            .as_ref()
            .and_then(|metadata| metadata.get("workspaceVolume"))
        {
            let actual =
                crate::credential_command::workspace_volume(&self.docker, container).await?;
            if value.as_str().is_none() || actual.as_deref() != value.as_str() {
                return Err(
                    "Captured workspace identity cannot be verified before restoration.".into(),
                );
            }
        }
        Ok(())
    }

    async fn apply_restore_policy(
        &self,
        container: &str,
        policy: &SandboxNetworkPolicy,
        guard: Option<&CredentialRestoreGuard<'_>>,
    ) -> Result<(), BoxError> {
        match guard {
            Some(guard) => guard.apply(container, policy).await,
            None => self.egress.apply(container, policy).await,
        }
    }

    async fn suspend_restore_source(
        &self,
        container: &str,
        guard: Option<&CredentialRestoreGuard<'_>>,
    ) -> Result<(), BoxError> {
        match guard {
            Some(guard) => guard.suspend(container).await,
            None => self.egress.suspend(container).await,
        }
    }
}

impl SandboxBackend for DockerBackend {
    fn name(&self) -> &str {
        BACKEND_NAME
    }
    fn supports_terminal_lookup(&self) -> bool {
        self.options.shared_state_directory.is_some()
    }
    fn lookup_terminal_state<'a>(
        &'a self,
        session_id: &'a str,
        session_key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SandboxBackendSessionState>, BoxError>> {
        Box::pin(self.egress.lookup_terminal_state(session_id, session_key))
    }
    fn cleanup_terminal(
        &self,
        input: adam_definitions::sandbox::SandboxTerminalCleanupInput,
    ) -> BoxFuture<'_, Result<serde_json::Value, BoxError>> {
        Box::pin(self.egress.cleanup_terminal(input))
    }
    fn acknowledge_terminal_cleanup(
        &self,
        input: adam_definitions::sandbox::SandboxTerminalCleanupInput,
        receipt: serde_json::Value,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(self.egress.acknowledge_terminal(input, receipt))
    }

    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        Box::pin(self.create_inner(input, None))
    }

    fn create_with_credential_restore_requirement(
        &self,
        input: SandboxBackendCreateInput,
        requirement: SandboxCredentialRestoreRequirement,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        Box::pin(self.create_inner(input, Some(requirement)))
    }

    fn prewarm(
        &self,
        input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        Box::pin(async move {
            let log = |message: &str| {
                if let Some(log) = &input.log {
                    log(message);
                }
            };
            log("checking Docker daemon");
            self.ensure_linux_daemon().await?;
            let docker = self.docker.clone();
            log(&format!("checking base image \"{}\"", self.options.image));
            let base_id = self.ensure_base_image().await?;
            let tag = self.template_tag(&input.template_key, &base_id);
            let image = docker_template_image_reference_from_tag(&tag);
            let marker_path =
                resolve_docker_template_marker_path(&input.runtime_context.app_root, &tag);
            let seed_hash = seed_files_fingerprint(&input.seed_files);
            // The runtime key already covers the compiled seed tree; the label check also catches
            // a template built from different seeds under the same key (e.g. one committed while
            // prewarm dropped its seed files) and rebuilds it rather than reusing it.
            log(&format!("checking cached template image \"{image}\""));
            if self.image_seed_hash(&image).await?.as_deref() == Some(seed_hash.as_str()) {
                log("reusing cached template image");
                touch_docker_template_marker(&marker_path, &image)?;
                return Ok(SandboxBackendPrewarmResult { reused: true });
            }

            let container_name = format!("adam-sbx-prewarm-{tag}");
            if self.container_running(&container_name).await?.is_some() {
                remove_container_quietly(&docker, &container_name).await;
            }
            log("starting template build container");
            self.start_container(
                &container_name,
                &self.options.image,
                &SandboxNetworkPolicy::ALLOW_ALL,
                ContainerRole::TemplateBuild,
                None,
                false,
            )
            .await?;
            let build_id = self.container_id(&container_name).await?;

            let built: Result<(), BoxError> = async {
                log("preparing base runtime inside container");
                self.run_base_setup(&build_id).await?;
                if self.options.network_policy != SandboxNetworkPolicy::ALLOW_ALL {
                    log("applying network policy");
                }
                self.egress
                    .apply(&build_id, &self.options.network_policy)
                    .await?;
                let session = self.internal_session(build_id.clone(), input.template_key.clone());
                let logging = create_logging_sandbox_session(session, input.log.clone());

                // Seed files are written first so `bootstrap` can build on the authored workspace.
                if !input.seed_files.is_empty() {
                    log(&format!("writing {} seed file(s)", input.seed_files.len()));
                }
                seed_workspace(logging.as_ref(), &input.seed_files).await?;
                if let Some(bootstrap) = input.bootstrap.clone() {
                    log("running sandbox bootstrap");
                    let template_session = logging.clone();
                    let use_template: UseTemplateFn = Arc::new(move |_options| {
                        let session = template_session.clone();
                        Box::pin(async move { Ok(session) })
                    });
                    bootstrap(SandboxBootstrapContext { use_template }).await?;
                }
                self.egress.forget(&build_id).await?;

                // Quiesce before commit so the captured filesystem is stable.
                log("stopping template build container");
                stop_container_now(&docker, &build_id).await?;
                log(&format!("committing template image \"{image}\""));
                docker
                    .commit_container(
                        CommitContainerOptions {
                            container: Some(build_id.clone()),
                            repo: Some(DOCKER_TEMPLATE_IMAGE_REPOSITORY.to_string()),
                            tag: Some(tag.clone()),
                            ..Default::default()
                        },
                        bollard::models::ContainerConfig {
                            labels: Some(HashMap::from([
                                (DOCKER_SANDBOX_LABEL.to_string(), "1".to_string()),
                                (
                                    format!("{DOCKER_SANDBOX_LABEL}.role"),
                                    "template".to_string(),
                                ),
                                (SEED_HASH_LABEL.to_string(), seed_hash.clone()),
                                (TEMPLATE_KEY_LABEL.to_string(), input.template_key.clone()),
                            ])),
                            ..Default::default()
                        },
                    )
                    .await?;
                touch_docker_template_marker(&marker_path, &image)?;
                Ok(())
            }
            .await;

            self.egress.forget(&build_id).await?;
            remove_container_quietly(&docker, &build_id).await;
            built?;
            Ok(SandboxBackendPrewarmResult { reused: false })
        })
    }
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
    egress: Arc<DockerEgress>,
    session: Arc<dyn SandboxSession>,
    container_id: String,
    session_key: String,
    workspace_volume: bool,
}

impl SandboxBackendHandle for DockerSandboxHandle {
    fn matches_terminal_state(&self, state: &SandboxBackendSessionState) -> bool {
        state.backend_name == BACKEND_NAME
            && state.session_key == self.session_key
            && state
                .metadata
                .get("containerId")
                .and_then(serde_json::Value::as_str)
                == Some(self.container_id.as_str())
    }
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
        if let Some(policy) = self.egress.remembered_policy(&self.container_id)
            && let Ok(value) = serde_json::to_value(policy)
        {
            metadata.insert(NETWORK_POLICY_METADATA_KEY.to_string(), value);
        }
        let backend_name = BACKEND_NAME.to_string();
        let session_key = self.session_key.clone();
        Box::pin(async move {
            self.egress
                .with_authority(async {
                    if let Some(record) = self.egress.shared_record(&self.container_id).await? {
                        metadata.remove(NETWORK_POLICY_METADATA_KEY);
                        let policy = record.resume_base.as_ref().unwrap_or(&record.base);
                        if is_domain_policy(policy) {
                            metadata.insert(
                                NETWORK_POLICY_METADATA_KEY.into(),
                                serde_json::to_value(policy)?,
                            );
                        }
                    }

                    if self.workspace_volume
                        && let Some(volume) = crate::credential_command::workspace_volume(
                            &self.docker,
                            &self.container_id,
                        )
                        .await?
                    {
                        metadata.insert(
                            "workspaceVolume".to_string(),
                            serde_json::Value::String(volume),
                        );
                    }
                    Ok(SandboxBackendSessionState {
                        backend_name,
                        metadata,
                        session_key,
                    })
                })
                .await
        })
    }

    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.egress
                .with_authority(async {
                    self.egress
                        .shared_lifecycle_allowed(&self.container_id)
                        .await?;
                    let _admission = self.egress.workspace_mutations.admission.lock().await;
                    self.egress
                        .workspace_mutations
                        .ensure_source_unfenced(&self.container_id)?;
                    self.egress
                        .ensure_credential_source_owner(&self.container_id)
                        .await?;
                    let volume = if self.workspace_volume {
                        crate::credential_command::workspace_volume(
                            &self.docker,
                            &self.container_id,
                        )
                        .await?
                    } else {
                        None
                    };
                    self.egress.forget(&self.container_id).await?;
                    stop_container_now(&self.docker, &self.container_id)
                        .await
                        .ok();
                    self.docker
                        .remove_container(
                            &self.container_id,
                            Some(RemoveContainerOptions {
                                force: true,
                                ..Default::default()
                            }),
                        )
                        .await?;
                    self.egress
                        .forget_deleted_restore_requirement(&self.container_id)
                        .await;
                    if let Some(volume) = volume {
                        crate::credential_command::remove_workspace_volume(&self.docker, &volume)
                            .await?;
                        crate::credential_command::remove_control_volume(
                            &self.docker,
                            &self.container_id,
                        )
                        .await?;
                    }
                    self.egress.finish_shared_delete(&self.container_id).await?;
                    Ok(())
                })
                .await
        })
    }

    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.egress
                .with_authority(async {
                    self.egress
                        .shared_lifecycle_allowed(&self.container_id)
                        .await?;
                    let _admission = self.egress.workspace_mutations.admission.lock().await;
                    self.egress
                        .workspace_mutations
                        .ensure_source_unfenced(&self.container_id)?;
                    // The proxy lives in this process; park the container on the deny network until a
                    // reopen restores the allow-list.
                    self.egress.suspend(&self.container_id).await?;
                    stop_container_now(&self.docker, &self.container_id).await?;
                    self.egress
                        .ensure_credential_source_owner(&self.container_id)
                        .await
                })
                .await
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        // Preserve the container (a durable session must remain reattachable), just pause it.
        self.stop()
    }
}

pub(crate) struct DockerInternalSession {
    pub(crate) docker: Arc<Docker>,
    pub(crate) egress: Arc<DockerEgress>,
    pub(crate) container_id: String,
    pub(crate) id: String,
    pub(crate) credential_image: Option<String>,
    pub(crate) execution_profile: ExecutionProfile,
}

impl InternalSandboxSession for DockerInternalSession {
    fn run_credential_control(
        &self,
        command: adam_definitions::sandbox::SandboxCredentialControlCommand,
        abort: Option<adam_definitions::context::CancelToken>,
    ) -> BoxFuture<'_, Result<adam_definitions::sandbox::SandboxCommandResult, BoxError>> {
        Box::pin(async move {
            self.egress.with_authority(async {
                let parent=crate::credential_command::verify_control(self).await?;
                let _control=self.egress.control_op_lock.lock().await;
                let command=self.egress.prepare_native_control(&self.container_id,&parent,command)?;
                if matches!(&command, adam_definitions::sandbox::SandboxCredentialControlCommand::Probe | adam_definitions::sandbox::SandboxCredentialControlCommand::Acquire {..}) {
                    self.egress.shared_control_acquire_allowed(&self.container_id).await?;
                }
                let Some(options)=adam_sandbox::credential_control::credential_control_options(command.clone(),crate::credential_command::CONTROL_PATH,abort.as_ref())? else {
                    return Ok(adam_definitions::sandbox::SandboxCommandResult {exit_code:0,stdout:crate::credential_command::CONTROL_PATH.into(),stderr:String::new()});
                };
                let process=spawn_exec_profile(self.docker.clone(),self.container_id.clone(),options,"/tmp",ExecutionProfile::Credential).await?;
                let result=adam_sandbox::session_builder::capture_process(process.as_ref(),16*1024).await?;
                self.egress.finish_native_control(&self.container_id,&parent,&command,&result)?;
                Ok(result)
            }).await
        })
    }

    fn current_base_network_policy(
        &self,
    ) -> BoxFuture<'_, Result<Option<SandboxNetworkPolicy>, BoxError>> {
        Box::pin(async move {
            self.egress
                .current_base_network_policy(&self.container_id)
                .await
        })
    }

    fn open_credential_command_session(
        &self,
    ) -> BoxFuture<
        '_,
        Result<
            Option<Box<dyn adam_definitions::sandbox::SandboxCredentialCommandSession>>,
            BoxError,
        >,
    > {
        Box::pin(async move { crate::credential_command::open(self).await })
    }

    fn command_uid(&self) -> BoxFuture<'_, Result<Option<u32>, BoxError>> {
        Box::pin(async move {
            self.egress
                .with_authority(async {
                    self.egress.shared_io_allowed(&self.container_id).await?;
                    let user = self
                        .docker
                        .inspect_container(&self.container_id, None)
                        .await?
                        .config
                        .and_then(|config| config.user)
                        .unwrap_or_default();
                    Ok(numeric_command_uid(&user))
                })
                .await
        })
    }

    fn supports_ephemeral_credential_overlays(&self) -> bool {
        true
    }
    fn install_credential_overlay(
        &self,
        overlay: adam_definitions::sandbox::SandboxCredentialOverlay,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.egress
                .install_credential_overlay(&self.container_id, overlay)
                .await
        })
    }
    fn remove_credential_overlay(
        &self,
        owner: String,
        lease_id: String,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.egress
                .remove_credential_overlay(&self.container_id, &owner, &lease_id)
                .await
        })
    }

    fn supports_conditional_header_transforms(&self) -> bool {
        true
    }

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
        mut options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async move {
            self.egress
                .with_authority(async {
                    self.egress.shared_io_allowed(&self.container_id).await?;
                    let shared_proxy = self
                        .egress
                        .shared_record(&self.container_id)
                        .await?
                        .is_some_and(|record| record.relay.is_some());
                    if self.egress.is_active(&self.container_id) || shared_proxy {
                        let mut env = egress_exec_env();
                        env.extend(std::mem::take(&mut options.env));
                        options.env = env;
                    }
                    if let Some(cwd) = options.cwd.take() {
                        options.cwd = Some(self.resolve_path(&cwd));
                    }
                    spawn_exec_profile(
                        self.docker.clone(),
                        self.container_id.clone(),
                        options,
                        WORKSPACE_DIR,
                        self.execution_profile,
                    )
                    .await
                })
                .await
        })
    }

    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        let path = path.to_string();
        Box::pin(async move {
            self.egress.with_authority(async {
                self.egress.shared_io_allowed(&self.container_id).await?;
            let quoted = shell_quote(&path);
            // A sentinel exit code distinguishes "missing" from real read failures
            // (permissions, directories), which must surface.
            let (exit_code, stdout, stderr) = exec_collect(
                &self.docker,
                &self.container_id,
                vec![
                    "bash".to_string(),
                    "-c".to_string(),
                    format!(
                        "if [ -e {quoted} ]; then exec cat {quoted}; else exit {READ_MISSING_EXIT_CODE}; fi"
                    ),
                ],
                None,
            )
            .await?;
            if exit_code == READ_MISSING_EXIT_CODE {
                return Ok(None);
            }
            if exit_code != 0 {
                return Err(format!(
                    "read \"{path}\" from sandbox container failed: {}",
                    String::from_utf8_lossy(&stderr).trim()
                )
                .into());
            }
            Ok(Some(
                futures::stream::once(async move { Ok(stdout) }).boxed(),
            ))
            }).await
        })
    }

    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let path = path.to_string();
        Box::pin(async move {
            self.egress
                .with_authority(async {
                    self.egress.shared_io_allowed(&self.container_id).await?;
                    let bytes = adam_sandbox::session_builder::stream_to_bytes(data).await?;
                    let script = format!(
                        "mkdir -p {} && cat > {}",
                        shell_quote(&parent_dir(&path)),
                        shell_quote(&path)
                    );
                    let (exit_code, _out, stderr) = exec_collect(
                        &self.docker,
                        &self.container_id,
                        vec!["bash".to_string(), "-c".to_string(), script],
                        Some(bytes),
                    )
                    .await?;
                    if exit_code != 0 {
                        return Err(format!(
                            "write \"{path}\" into sandbox container failed: {}",
                            String::from_utf8_lossy(&stderr).trim()
                        )
                        .into());
                    }
                    Ok(())
                })
                .await
        })
    }

    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.egress
                .with_authority(async {
                    self.egress.shared_io_allowed(&self.container_id).await?;
                    let (exit_code, _out, stderr) = exec_collect(
                        &self.docker,
                        &self.container_id,
                        remove_path_argv(&options),
                        None,
                    )
                    .await?;
                    if exit_code != 0 {
                        return Err(format!(
                            "remove \"{}\" from sandbox container failed: {}",
                            options.path,
                            String::from_utf8_lossy(&stderr).trim()
                        )
                        .into());
                    }
                    Ok(())
                })
                .await
        })
    }

    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move { self.egress.apply(&self.container_id, &policy).await })
    }
}

pub(crate) fn numeric_command_uid(user: &str) -> Option<u32> {
    if user.is_empty() {
        return Some(0);
    }
    let uid = user.split(':').next()?;
    if uid.bytes().all(|byte| byte.is_ascii_digit()) && !uid.is_empty() {
        uid.parse().ok()
    } else {
        None
    }
}

/// `rm [-rf] -- <path>`: the flags map one-to-one onto `removePath`'s options.
fn remove_path_argv(options: &SandboxRemovePathOptions) -> Vec<String> {
    let flags = format!(
        "{}{}",
        if options.recursive { "r" } else { "" },
        if options.force { "f" } else { "" }
    );
    let mut argv = vec!["rm".to_string()];
    if !flags.is_empty() {
        argv.push(format!("-{flags}"));
    }
    argv.push("--".to_string());
    argv.push(options.path.clone());
    argv
}

fn parent_dir(path: &str) -> String {
    match path.rfind('/') {
        Some(0) => "/".to_string(),
        Some(index) => path[..index].to_string(),
        None => ".".to_string(),
    }
}

#[cfg(test)]
#[path = "workspace_mutation_tests.rs"]
mod workspace_mutation_tests;

#[cfg(all(test, unix))]
#[path = "session_upsert_tests.rs"]
mod session_upsert_tests;

#[cfg(test)]
mod tests {
    use adam_definitions::sandbox::{
        SandboxBackendRuntimeContext, SandboxReadTextFileOptions, SandboxRunOptions,
    };

    use super::*;

    #[test]
    fn command_identity_uses_numeric_host_docker_user_only() {
        for (user, expected) in [
            ("", Some(0)),
            ("0", Some(0)),
            ("0:1000", Some(0)),
            ("1000", Some(1000)),
            ("1000:1001", Some(1000)),
            ("sandbox", None),
            ("root", None),
            (" 1000", None),
            ("4294967296", None),
        ] {
            assert_eq!(numeric_command_uid(user), expected, "{user:?}");
        }
    }

    /// A scratch app root shared by tests that do not inspect template markers.
    fn runtime_context() -> SandboxBackendRuntimeContext {
        SandboxBackendRuntimeContext {
            app_root: std::env::temp_dir()
                .join("adam-sandbox-docker-tests")
                .display()
                .to_string(),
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
        let tag = template_tag_for("eve-sbx-tpl-docker-s-h", "sha256:aaa", "opts");
        assert!(tag.starts_with("eve-sbx-tpl-docker-s-h-b"), "{tag}");
        assert_eq!(
            tag,
            template_tag_for("eve-sbx-tpl-docker-s-h", "sha256:aaa", "opts")
        );
        assert_ne!(
            tag,
            template_tag_for("eve-sbx-tpl-docker-s-h", "sha256:bbb", "opts"),
            "rebuilding the base image in place must not reuse old templates"
        );
        assert_ne!(
            tag,
            template_tag_for("eve-sbx-tpl-docker-s-h", "sha256:aaa", "other-opts"),
            "different docker(opts) must not share templates"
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
            backend.template_image(&template_key, &backend.ensure_base_image().await.unwrap());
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
        let base_id = backend.ensure_base_image().await.unwrap();
        let tag = backend.template_tag(&template_key, &base_id);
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
                &backend.template_image(&template_key, &base_id),
                Some(bollard::query_parameters::RemoveImageOptions {
                    force: true,
                    ..Default::default()
                }),
                None,
            )
            .await
            .ok();
    }

    // --- the remaining `docker.integration.test.ts` cases, `docker-options`, egress ------------

    struct TestEnv(HashMap<String, String>);

    impl SandboxEnv for TestEnv {
        fn var(&self, key: &str) -> Option<String> {
            self.0.get(key).cloned()
        }
    }

    /// Runs `script` in `handle`'s session and returns trimmed stdout, asserting success.
    async fn sh(handle: &dyn SandboxBackendHandle, script: &str) -> String {
        let result = handle
            .session()
            .run(SandboxRunOptions::shell(script))
            .await
            .unwrap();
        assert_eq!(result.exit_code, 0, "{script}: {result:?}");
        result.stdout.trim().to_string()
    }

    async fn networks_of(backend: &DockerBackend, container: &str) -> Vec<String> {
        let mut networks = crate::network::container_networks(&backend.docker, container)
            .await
            .unwrap();
        networks.sort();
        networks
    }

    fn remove_image_options() -> Option<bollard::query_parameters::RemoveImageOptions> {
        Some(bollard::query_parameters::RemoveImageOptions {
            force: true,
            ..Default::default()
        })
    }

    /// "reuses an existing template image without building": the reuse also touches the per-app
    /// marker so pruning sees the template as active.
    #[tokio::test]
    async fn reuses_an_existing_template_image_and_touches_its_marker() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let app_root = tempfile::tempdir().unwrap();
        let template_key = format!("test-tpl-{}", uuid_like());
        let mut input = seed_input(&template_key, b"marker");
        input.runtime_context.app_root = app_root.path().display().to_string();
        assert!(!backend.prewarm(input).await.unwrap().reused);

        let base_id = backend.ensure_base_image().await.unwrap();
        let tag = backend.template_tag(&template_key, &base_id);
        let marker = crate::templates::resolve_docker_template_marker_path(
            &app_root.path().display().to_string(),
            &tag,
        );
        std::fs::remove_file(&marker).unwrap();

        let mut again = seed_input(&template_key, b"marker");
        again.runtime_context.app_root = app_root.path().display().to_string();
        assert!(backend.prewarm(again).await.unwrap().reused);
        assert!(
            std::fs::read_to_string(&marker)
                .unwrap()
                .contains(&backend.template_image(&template_key, &base_id)),
            "reuse re-creates the marker with the image reference"
        );
        backend
            .docker
            .remove_image(
                &backend.template_image(&template_key, &base_id),
                remove_image_options(),
                None,
            )
            .await
            .ok();
    }

    /// "fails with an actionable error when the daemon is unreachable"
    #[tokio::test]
    async fn fails_with_an_actionable_error_when_the_daemon_is_unreachable() {
        // Nothing listens on port 1: every request is refused.
        let unreachable =
            Docker::connect_with_http("http://127.0.0.1:1", 2, bollard::API_DEFAULT_VERSION)
                .unwrap();
        let backend = DockerBackend::from_client(unreachable, Default::default());
        let Err(error) = backend.prewarm(seed_input("tpl", b"x")).await else {
            panic!("an unreachable daemon must fail prewarm");
        };
        let error = error
            .downcast_ref::<crate::daemon::DockerDaemonUnavailableError>()
            .expect("DockerDaemonUnavailableError");
        assert!(
            error
                .to_string()
                .contains("Cannot connect to the Docker daemon")
        );
    }

    /// "throws SandboxTemplateNotProvisionedError when a template-backed container fails to
    /// start": the template image here is an empty filesystem, so its `/bin/sh` keepalive
    /// cannot start.
    #[tokio::test]
    async fn throws_not_provisioned_when_a_template_backed_container_fails_to_start() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let template_key = format!("test-broken-tpl-{}", uuid_like());
        let base_id = backend.ensure_base_image().await.unwrap();
        let tag = backend.template_tag(&template_key, &base_id);
        // An empty tar is a valid, empty root filesystem.
        let mut import = backend.docker.create_image(
            Some(CreateImageOptions {
                from_src: Some("-".to_string()),
                repo: Some(DOCKER_TEMPLATE_IMAGE_REPOSITORY.to_string()),
                tag: Some(tag.clone()),
                ..Default::default()
            }),
            Some(bollard::body_full(Bytes::from(vec![0u8; 1024]))),
            None,
        );
        while let Some(event) = import.next().await {
            event.unwrap();
        }

        let session_key = format!("test-{}", uuid_like());
        let Err(error) = backend
            .create(create_input(&session_key, Some(&template_key)))
            .await
        else {
            panic!("an unstartable template must not create a session");
        };
        assert!(
            error
                .downcast_ref::<SandboxTemplateNotProvisionedError>()
                .is_some(),
            "{error}"
        );
        assert_eq!(
            backend
                .container_running(&DockerBackend::container_name(&session_key))
                .await
                .unwrap(),
            None,
            "the failed container is removed"
        );
        backend
            .docker
            .remove_image(
                &docker_template_image_reference_from_tag(&tag),
                remove_image_options(),
                None,
            )
            .await
            .ok();
    }

    /// "spawns commands through a pid-recording bash -lc wrapper with cwd and env"
    #[tokio::test]
    async fn spawns_commands_through_a_pid_recording_wrapper_with_cwd_and_env() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let handle = backend
            .create(create_input(&format!("test-{}", uuid_like()), None))
            .await
            .unwrap();
        let session = handle.session();

        let mut options = SandboxRunOptions::shell(r#"echo "$DEPLOY_ENV"; pwd"#);
        options.env.insert("DEPLOY_ENV".into(), "staging".into());
        options.cwd = Some("sub".into());
        sh(handle.as_ref(), "mkdir -p /workspace/sub").await;
        let result = session.run(options).await.unwrap();
        assert_eq!(result.exit_code, 0, "{result:?}");
        assert_eq!(result.stdout, "staging\n/workspace/sub\n");

        // The wrapper preserves the inner exit code and removes its pid file on exit.
        let failed = session
            .run(SandboxRunOptions::shell("exit 7"))
            .await
            .unwrap();
        assert_eq!(failed.exit_code, 7);
        let running = session
            .spawn(SandboxRunOptions::shell("sleep 30"))
            .await
            .unwrap();
        // Counted with a raw exec: a `run` would itself go through the wrapper.
        let container = DockerBackend::container_name(handle.session().id());
        let count_pid_files = || async {
            let (_, stdout, _) = exec_collect(
                &backend.docker,
                &container,
                vec![
                    "sh".into(),
                    "-c".into(),
                    "ls /tmp/.eve-sbx-spawn-*.pid 2>/dev/null | wc -l".into(),
                ],
                None,
            )
            .await
            .unwrap();
            String::from_utf8_lossy(&stdout).trim().to_string()
        };
        // The wrapper writes its pid file right after the exec starts; poll briefly for it.
        let mut recorded = String::new();
        for _ in 0..100 {
            recorded = count_pid_files().await;
            if recorded == "1" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(recorded, "1", "the running spawn records its pid");
        running.kill().await.unwrap();
        assert_eq!(count_pid_files().await, "0");

        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    /// Counts live processes whose command line matches `sleep 30[0-9]`.
    const COUNT_SLEEPERS: &str = r#"n=0; for d in /proc/[0-9]*; do c=$(tr '\0' ' ' < "$d/cmdline" 2>/dev/null); case "$c" in "sleep 30"[0-9]*) n=$((n+1));; esac; done; echo $n"#;

    /// "kill() tree-kills inside the container before killing the docker exec client"
    #[tokio::test]
    async fn kill_tree_kills_inside_the_container() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let handle = backend
            .create(create_input(&format!("test-{}", uuid_like()), None))
            .await
            .unwrap();
        let spawned = handle
            .session()
            .spawn(SandboxRunOptions::shell("sleep 301 & sleep 302; wait"))
            .await
            .unwrap();
        for _ in 0..100 {
            if sh(handle.as_ref(), COUNT_SLEEPERS).await == "2" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(sh(handle.as_ref(), COUNT_SLEEPERS).await, "2");

        spawned.kill().await.unwrap();
        assert_eq!(
            sh(handle.as_ref(), COUNT_SLEEPERS).await,
            "0",
            "the whole spawn tree, background children included, is gone"
        );
        let exit = tokio::time::timeout(std::time::Duration::from_secs(10), spawned.wait())
            .await
            .expect("wait resolves after kill")
            .unwrap();
        assert_ne!(exit, 0);
        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    /// "abort tree-kills the spawned process inside the container"
    #[tokio::test]
    async fn abort_tree_kills_the_spawned_process_inside_the_container() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let handle = backend
            .create(create_input(&format!("test-{}", uuid_like()), None))
            .await
            .unwrap();
        let abort = adam_definitions::context::CancelToken::new();
        let mut options = SandboxRunOptions::shell("sleep 303");
        options.abort = Some(abort.clone());
        let _spawned = handle.session().spawn(options).await.unwrap();
        for _ in 0..100 {
            if sh(handle.as_ref(), COUNT_SLEEPERS).await == "1" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(sh(handle.as_ref(), COUNT_SLEEPERS).await, "1");

        abort.cancel();
        let mut remaining = String::new();
        for _ in 0..100 {
            remaining = sh(handle.as_ref(), COUNT_SLEEPERS).await;
            if remaining == "0" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(remaining, "0");
        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    /// "maps removePath options onto rm flags": a non-forced removal of a missing path fails.
    #[test]
    fn maps_remove_path_options_onto_rm_flags() {
        let argv = |force, recursive| {
            remove_path_argv(&SandboxRemovePathOptions {
                path: "/workspace/skills/tenant".into(),
                force,
                recursive,
                abort: None,
            })
        };
        assert_eq!(
            argv(true, true),
            ["rm", "-rf", "--", "/workspace/skills/tenant"]
        );
        assert_eq!(argv(false, false), ["rm", "--", "/workspace/skills/tenant"]);
        assert_eq!(argv(true, false)[1], "-f");
    }

    fn guarded_requirement() -> SandboxCredentialRestoreRequirement {
        SandboxCredentialRestoreRequirement::NoBaseHeaderTransforms
    }

    fn base_header_fixture() -> SandboxNetworkPolicy {
        serde_json::from_value(serde_json::json!({"allow":{"github.com":[{
            "transform":[{"headers":{"Authorization":"synthetic-stopped-legacy"}}]
        }],"example.com":[{"transform":[{"headers":{"x-application":"preserve-authored-bytes"}}]}]}})).unwrap()
    }

    #[test]
    fn credential_restore_value_validation_never_guesses_header_ownership() {
        for value in [
            serde_json::json!("allow-all"),
            serde_json::json!("deny-all"),
            serde_json::json!({"allow":{"example.com":[{}]}}),
            serde_json::json!({"allow":{"example.com":[{"transform":[]}]}}),
        ] {
            let policy: SandboxNetworkPolicy = serde_json::from_value(value).unwrap();
            assert!(guarded_requirement().ensure_policy(&policy).is_ok());
        }
        for value in [
            serde_json::json!({"allow":{"example.com":[{"transform":[{"headers":{}}]}]}}),
            serde_json::json!({"allow":{"unrelated.example":[{"transform":[{"headers":{"x-app":"author-value"}}]}]}}),
        ] {
            let policy: SandboxNetworkPolicy = serde_json::from_value(value).unwrap();
            let before = serde_json::to_value(&policy).unwrap();
            assert!(guarded_requirement().ensure_policy(&policy).is_err());
            assert_eq!(serde_json::to_value(&policy).unwrap(), before);
        }
    }

    #[tokio::test]
    async fn guarded_fresh_configuration_and_capture_refuse_before_daemon_probe() {
        let docker =
            Docker::connect_with_http("http://127.0.0.1:1", 1, bollard::API_DEFAULT_VERSION)
                .unwrap();
        let header = base_header_fixture();
        let configured = DockerBackend::from_client(
            docker.clone(),
            DockerSandboxCreateOptions {
                network_policy: Some(header.clone()),
                ..Default::default()
            },
        );
        let Err(error) = configured
            .create_with_credential_restore_requirement(
                create_input("no-config-effects", None),
                guarded_requirement(),
            )
            .await
        else {
            panic!("header configuration must be refused")
        };
        assert!(error.to_string().contains("without header transforms"));
        let clean = DockerBackend::from_client(docker, Default::default());
        let mut input = create_input("no-capture-effects", None);
        input.existing_metadata = Some(
            [(
                NETWORK_POLICY_METADATA_KEY.to_string(),
                serde_json::to_value(header).unwrap(),
            )]
            .into_iter()
            .collect(),
        );
        let Err(error) = clean
            .create_with_credential_restore_requirement(input, guarded_requirement())
            .await
        else {
            panic!("header capture must be refused")
        };
        assert!(error.to_string().contains("without header transforms"));
        let mut invalid = create_input("no-invalid-effects", None);
        invalid.existing_metadata = Some(
            [(
                NETWORK_POLICY_METADATA_KEY.to_string(),
                serde_json::json!({"allow":{"github.com":[{"unknown":"synthetic-value"}]}}),
            )]
            .into_iter()
            .collect(),
        );
        let Err(error) = clean
            .create_with_credential_restore_requirement(invalid, guarded_requirement())
            .await
        else {
            panic!("unknown capture must be refused")
        };
        assert_eq!(
            error.to_string(),
            "Captured network policy cannot be verified for credential-safe restoration."
        );
    }

    #[tokio::test]
    #[ignore = "requires ADAM_ISOLATION_TEST_IMAGE and task-owned Docker"]
    async fn guarded_restore_keeps_legacy_stopped_and_preserves_every_policy_byte() {
        let image = std::env::var("ADAM_ISOLATION_TEST_IMAGE").unwrap();
        let backend = DockerBackend::with_options(DockerSandboxCreateOptions {
            image: Some(image),
            workspace_volume: true,
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        })
        .unwrap();
        let key = format!("test-restore-legacy-{}", uuid_like());
        let handle = backend.create(create_input(&key, None)).await.unwrap();
        let header = base_header_fixture();
        handle
            .session()
            .set_network_policy(header.clone())
            .await
            .unwrap();
        let capture = handle.capture_state().await.unwrap();
        let id = capture.metadata["containerId"].as_str().unwrap();
        handle.stop().await.unwrap();
        let before = backend
            .docker
            .inspect_container(id, None)
            .await
            .unwrap()
            .state
            .unwrap();
        for captured in [Some(capture.metadata.clone()), None] {
            let mut input = create_input(&key, None);
            input.existing_metadata = captured;
            assert!(
                backend
                    .create_with_credential_restore_requirement(input, guarded_requirement())
                    .await
                    .is_err()
            );
            let after = backend
                .docker
                .inspect_container(id, None)
                .await
                .unwrap()
                .state
                .unwrap();
            assert_eq!(after.running, Some(false));
            assert_eq!(after.started_at, before.started_at);
            assert_eq!(backend.egress.remembered_policy(id), Some(header.clone()));
        }
        // Ordinary callers retain their previous authored behavior on sources never guarded.
        let mut input = create_input(&key, None);
        input.existing_metadata = Some(capture.metadata.clone());
        let ordinary = backend.create(input).await.unwrap();
        assert_eq!(
            ordinary
                .session()
                .current_base_network_policy()
                .await
                .unwrap(),
            Some(header)
        );
        ordinary
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires ADAM_ISOLATION_TEST_IMAGE and task-owned Docker"]
    async fn guarded_source_stays_sticky_across_ordinary_reattach_without_touching_gh() {
        use adam_definitions::sandbox::SandboxCredentialOverlay;
        let image = std::env::var("ADAM_ISOLATION_TEST_IMAGE").unwrap();
        let backend = DockerBackend::with_options(DockerSandboxCreateOptions {
            image: Some(image),
            workspace_volume: true,
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        })
        .unwrap();
        let key = format!("test-restore-sticky-{}", uuid_like());
        let handle = backend
            .create_with_credential_restore_requirement(
                create_input(&key, None),
                guarded_requirement(),
            )
            .await
            .unwrap();
        let capture = handle.capture_state().await.unwrap();
        let id = capture.metadata["containerId"].as_str().unwrap();
        let worker = handle
            .session()
            .open_credential_command_session()
            .await
            .unwrap()
            .unwrap();
        let child = worker.session();
        let SandboxNetworkPolicy::Allow {allow}=serde_json::from_value(serde_json::json!({"allow":{"api.github.com":[{
            "match":{"headers":[{"key":{"exact":"authorization"},"value":{"exact":"synthetic-guard-gh"}}]},"transform":[{"headers":{"authorization":"synthetic-guard-gh-secret"}}]
        }]}})).unwrap() else {unreachable!()};
        child
            .install_credential_overlay(SandboxCredentialOverlay {
                owner: "adam.github.gh".into(),
                lease_id: "separate-lease".into(),
                rules: allow,
            })
            .await
            .unwrap();
        assert!(backend.egress.locally_has_credential_overlays(child.id()));
        let relay = crate::egress::resource_names(child.id()).1;
        let relay_id = backend
            .docker
            .inspect_container(&relay, None)
            .await
            .unwrap()
            .id;
        // No explicit requirement and no capture: an inherited/subagent caller cannot downgrade.
        let ordinary = backend.create(create_input(&key, None)).await.unwrap();
        assert_eq!(
            ordinary.capture_state().await.unwrap().metadata["containerId"],
            capture.metadata["containerId"]
        );
        assert!(backend.egress.locally_has_credential_overlays(child.id()));
        assert_eq!(
            child.current_base_network_policy().await.unwrap(),
            Some(SandboxNetworkPolicy::ALLOW_ALL)
        );
        assert_eq!(
            backend
                .docker
                .inspect_container(&relay, None)
                .await
                .unwrap()
                .id,
            relay_id
        );
        assert!(
            ordinary
                .session()
                .set_network_policy(base_header_fixture())
                .await
                .is_err()
        );
        assert_eq!(
            ordinary
                .session()
                .current_base_network_policy()
                .await
                .unwrap(),
            Some(SandboxNetworkPolicy::ALLOW_ALL)
        );
        worker.close().await.unwrap();
        ordinary.stop().await.unwrap();
        let before = backend
            .docker
            .inspect_container(id, None)
            .await
            .unwrap()
            .state
            .unwrap();
        let mut forged = create_input(&key, None);
        forged.existing_metadata = Some(
            [(
                NETWORK_POLICY_METADATA_KEY.to_string(),
                serde_json::to_value(base_header_fixture()).unwrap(),
            )]
            .into_iter()
            .collect(),
        );
        assert!(backend.create(forged).await.is_err());
        let after = backend
            .docker
            .inspect_container(id, None)
            .await
            .unwrap()
            .state
            .unwrap();
        assert_eq!(after.running, Some(false));
        assert_eq!(after.started_at, before.started_at);
        let restored = backend.create(create_input(&key, None)).await.unwrap();
        assert_eq!(
            restored
                .session()
                .current_base_network_policy()
                .await
                .unwrap(),
            Some(SandboxNetworkPolicy::ALLOW_ALL)
        );
        restored
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
        // Exact source deletion clears the sticky requirement; a fresh ordinary CID stays ordinary.
        let fresh = backend.create(create_input(&key, None)).await.unwrap();
        assert_ne!(
            fresh.capture_state().await.unwrap().metadata["containerId"],
            capture.metadata["containerId"]
        );
        fresh
            .session()
            .set_network_policy(base_header_fixture())
            .await
            .unwrap();
        fresh.delete(SandboxDeleteOptions::default()).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires ADAM_ISOLATION_TEST_IMAGE and task-owned Docker"]
    async fn guarded_restore_rejects_unknown_foreign_and_route_mismatch_before_start() {
        let image = std::env::var("ADAM_ISOLATION_TEST_IMAGE").unwrap();
        let options = DockerSandboxCreateOptions {
            image: Some(image),
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        };
        let backend = DockerBackend::with_options(options.clone()).unwrap();
        let unknown_key = format!("test-restore-unowned-{}", uuid_like());
        let unknown = backend
            .create(create_input(&unknown_key, None))
            .await
            .unwrap();
        let unknown_id = unknown.capture_state().await.unwrap().metadata["containerId"]
            .as_str()
            .unwrap()
            .to_string();
        unknown.stop().await.unwrap();
        assert!(
            backend
                .create_with_credential_restore_requirement(
                    create_input(&unknown_key, None),
                    guarded_requirement()
                )
                .await
                .is_err()
        );
        assert_eq!(
            backend.container_running(&unknown_id).await.unwrap(),
            Some(false)
        );
        unknown
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
        // Fresh non-volume sources get the same provider-owned generation fence.
        let key = format!("test-restore-owned-{}", uuid_like());
        let owned = backend
            .create_with_credential_restore_requirement(
                create_input(&key, None),
                guarded_requirement(),
            )
            .await
            .unwrap();
        let id = owned.capture_state().await.unwrap().metadata["containerId"]
            .as_str()
            .unwrap()
            .to_string();
        owned.stop().await.unwrap();
        let foreign = DockerBackend::with_options(options).unwrap();
        assert!(
            foreign
                .create_with_credential_restore_requirement(
                    create_input(&key, None),
                    guarded_requirement()
                )
                .await
                .is_err()
        );
        assert!(foreign.create(create_input(&key, None)).await.is_err());
        assert_eq!(backend.container_running(&id).await.unwrap(), Some(false));
        crate::network::apply_network_policy(&backend.docker, &id, &SandboxNetworkPolicy::DENY_ALL)
            .await
            .unwrap();
        assert!(
            backend.create(create_input(&key, None)).await.is_err(),
            "sticky guard must refuse an unproven stopped route"
        );
        assert_eq!(backend.container_running(&id).await.unwrap(), Some(false));
        crate::network::apply_network_policy(
            &backend.docker,
            &id,
            &SandboxNetworkPolicy::ALLOW_ALL,
        )
        .await
        .unwrap();
        let restored = backend.create(create_input(&key, None)).await.unwrap();
        assert_eq!(
            restored
                .session()
                .current_base_network_policy()
                .await
                .unwrap(),
            Some(SandboxNetworkPolicy::ALLOW_ALL)
        );
        restored
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires ADAM_ISOLATION_TEST_IMAGE and a task-owned Docker daemon"]
    async fn current_base_snapshot_proves_clean_legacy_and_overlay_boundaries() {
        use adam_definitions::sandbox::SandboxCredentialOverlay;
        let image = std::env::var("ADAM_ISOLATION_TEST_IMAGE").expect("trusted native image");
        let backend = DockerBackend::with_options(DockerSandboxCreateOptions {
            image: Some(image.clone()),
            workspace_volume: true,
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        })
        .unwrap();
        let session_key = format!("test-base-snapshot-{}", uuid_like());
        let source = backend
            .create(create_input(&session_key, None))
            .await
            .unwrap();
        let session = source.session();
        let capture = source.capture_state().await.unwrap();
        assert!(!capture.metadata.contains_key(NETWORK_POLICY_METADATA_KEY));
        assert_eq!(
            session.current_base_network_policy().await.unwrap(),
            Some(SandboxNetworkPolicy::ALLOW_ALL)
        );
        let legacy: SandboxNetworkPolicy = serde_json::from_value(serde_json::json!({"allow":{
            "github.com":[{"transform":[{"headers":{"Authorization":"synthetic-legacy-checkout"}}]}],
            "api.github.com":[], "example.com":[{"transform":[{"headers":{"x-application":"retained"}}]}]
        }})).unwrap();
        session.set_network_policy(legacy.clone()).await.unwrap();
        assert_eq!(
            session.current_base_network_policy().await.unwrap(),
            Some(legacy.clone())
        );
        let SandboxNetworkPolicy::Allow { allow } = serde_json::from_value(serde_json::json!({"allow":{"api.github.com":[{
            "match":{"headers":[{"key":{"exact":"authorization"},"value":{"exact":"synthetic-gh-placeholder"}}]},
            "transform":[{"headers":{"Authorization":"synthetic-gh-lease-secret"}}]
        }]}})).unwrap() else { unreachable!() };
        session
            .install_credential_overlay(SandboxCredentialOverlay {
                owner: "adam.github.gh".into(),
                lease_id: "parent-lease".into(),
                rules: allow.clone(),
            })
            .await
            .unwrap();
        assert_eq!(
            session.current_base_network_policy().await.unwrap(),
            Some(legacy.clone())
        );
        let isolated = session
            .open_credential_command_session()
            .await
            .unwrap()
            .expect("known owned base");
        let child = isolated.session();
        child
            .install_credential_overlay(SandboxCredentialOverlay {
                owner: "adam.github.gh".into(),
                lease_id: "child-lease".into(),
                rules: allow,
            })
            .await
            .unwrap();
        assert_eq!(
            child.current_base_network_policy().await.unwrap(),
            Some(legacy.clone())
        );
        let SandboxNetworkPolicy::Allow { mut allow } = legacy else {
            unreachable!()
        };
        allow.insert("github.com".into(), Vec::new());
        let clean = SandboxNetworkPolicy::Allow { allow };
        session.set_network_policy(clean.clone()).await.unwrap();
        assert_eq!(
            session.current_base_network_policy().await.unwrap(),
            Some(clean.clone())
        );
        assert_eq!(
            child.current_base_network_policy().await.unwrap(),
            Some(clean.clone())
        );
        let late_capture = serde_json::to_string(&source.capture_state().await.unwrap()).unwrap();
        assert!(
            !late_capture.contains("synthetic-gh") && !late_capture.contains("synthetic-legacy")
        );
        assert!(late_capture.contains("x-application") && late_capture.contains("retained"));
        let foreign_backend = DockerBackend::with_options(DockerSandboxCreateOptions {
            image: Some(image),
            workspace_volume: true,
            ..Default::default()
        })
        .unwrap();
        let parent_id = capture.metadata["containerId"].as_str().unwrap();
        let foreign = foreign_backend.internal_session(parent_id.to_string(), session_key);
        assert_eq!(foreign.current_base_network_policy().await.unwrap(), None);
        // Host-route mismatch cannot produce a clean attestation from remembered state.
        crate::network::apply_network_policy(
            &backend.docker,
            parent_id,
            &SandboxNetworkPolicy::ALLOW_ALL,
        )
        .await
        .unwrap();
        assert_eq!(session.current_base_network_policy().await.unwrap(), None);
        crate::network::attach_exclusively(
            &backend.docker,
            parent_id,
            &crate::egress::resource_names(parent_id).0,
        )
        .await
        .unwrap();
        assert_eq!(
            session.current_base_network_policy().await.unwrap(),
            Some(clean)
        );
        session
            .remove_credential_overlay("adam.github.gh".into(), "parent-lease".into())
            .await
            .unwrap();
        session
            .set_network_policy(SandboxNetworkPolicy::ALLOW_ALL)
            .await
            .unwrap();
        assert_eq!(
            session.current_base_network_policy().await.unwrap(),
            Some(SandboxNetworkPolicy::ALLOW_ALL)
        );
        isolated.close().await.unwrap();
        source
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires ADAM_ISOLATION_TEST_IMAGE and a task-owned Docker daemon"]
    async fn missing_capture_and_coarse_routes_never_promote_unknown_base() {
        use adam_definitions::sandbox::SandboxCredentialOverlay;
        let image = std::env::var("ADAM_ISOLATION_TEST_IMAGE").expect("trusted native image");
        let options = DockerSandboxCreateOptions {
            image: Some(image),
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        };
        let creator = DockerBackend::with_options(options.clone()).unwrap();
        let session_key = format!("test-unproven-snapshot-{}", uuid_like());
        let source = creator
            .create(create_input(&session_key, None))
            .await
            .unwrap();
        let capture = source.capture_state().await.unwrap();
        assert!(!capture.metadata.contains_key(NETWORK_POLICY_METADATA_KEY));
        assert_eq!(
            source
                .session()
                .current_base_network_policy()
                .await
                .unwrap(),
            Some(SandboxNetworkPolicy::ALLOW_ALL)
        );
        let reopened_backend = DockerBackend::with_options(options).unwrap();
        let reopened = reopened_backend
            .create(create_input(&session_key, None))
            .await
            .unwrap();
        assert_eq!(
            reopened
                .session()
                .current_base_network_policy()
                .await
                .unwrap(),
            None,
            "missing capture and AllowAll must not attest clean"
        );
        let SandboxNetworkPolicy::Allow { allow } = serde_json::from_value(serde_json::json!({"allow":{"api.github.com":[{
            "match":{"headers":[{"key":{"exact":"authorization"},"value":{"exact":"synthetic-unknown-placeholder"}}]},
            "transform":[{"headers":{"authorization":"synthetic-unknown-lease"}}]
        }]}})).unwrap() else { unreachable!() };
        reopened
            .session()
            .install_credential_overlay(SandboxCredentialOverlay {
                owner: "adam.github.gh".into(),
                lease_id: "unknown-lease".into(),
                rules: allow,
            })
            .await
            .unwrap();
        assert_eq!(
            reopened
                .session()
                .current_base_network_policy()
                .await
                .unwrap(),
            None,
            "an overlay cannot initialize base authority"
        );
        assert!(
            !matches!(
                source.session().current_base_network_policy().await,
                Ok(Some(_))
            ),
            "a foreign retained proxy cannot appear clean from coarse state"
        );
        reopened
            .session()
            .remove_credential_overlay("adam.github.gh".into(), "unknown-lease".into())
            .await
            .unwrap();
        reopened
            .session()
            .set_network_policy(SandboxNetworkPolicy::ALLOW_ALL)
            .await
            .unwrap();
        assert_eq!(
            reopened
                .session()
                .current_base_network_policy()
                .await
                .unwrap(),
            Some(SandboxNetworkPolicy::ALLOW_ALL)
        );
        reopened
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires ADAM_BOOTSTRAP_TEST_IMAGE with native malicious startup/preload fixtures"]
    async fn credential_bootstrap_rejects_workspace_shell_startup_and_native_preload() {
        use std::collections::BTreeMap;
        let image =
            std::env::var("ADAM_BOOTSTRAP_TEST_IMAGE").expect("native hostile bootstrap image");
        let backend = DockerBackend::with_options(DockerSandboxCreateOptions {
            image: Some(image),
            workspace_volume: true,
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        })
        .unwrap();
        let source = backend
            .create(create_input(
                &format!("test-bootstrap-{}", uuid_like()),
                None,
            ))
            .await
            .unwrap();
        let ordinary = source
            .session()
            .run(SandboxRunOptions {
                cmd: "/usr/bin/printf".into(),
                args: vec!["ordinary-ok".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(ordinary.exit_code, 0, "{ordinary:?}");
        assert_eq!(ordinary.stdout, "ordinary-ok");
        let parent = source.capture_state().await.unwrap().metadata["containerId"]
            .as_str()
            .unwrap()
            .to_string();
        let (status, _, _) = exec_collect_as(&backend.docker, &parent,
            vec!["/bin/sh".into(), "-c".into(), "test -s /workspace/loader-marker && test -s /workspace/startup-marker && test -s /workspace/wrapper-marker".into()], None, None).await.unwrap();
        assert_eq!(
            status, 0,
            "ordinary source must execute the hostile wrapper/startup/native loader controls"
        );
        // The direct rm may load the image constructor first, then removes every marker last.
        let (status, _, _) = exec_collect_as(
            &backend.docker,
            &parent,
            vec![
                "/bin/rm".into(),
                "-f".into(),
                "/workspace/loader-marker".into(),
                "/workspace/startup-marker".into(),
                "/workspace/wrapper-marker".into(),
            ],
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(status, 0);
        let isolated = source
            .session()
            .open_credential_command_session()
            .await
            .unwrap()
            .expect("isolated profile");
        let session = isolated.session();
        let config = backend
            .docker
            .inspect_container(session.id(), None)
            .await
            .unwrap()
            .config
            .unwrap();
        let image_env = config.env.unwrap();
        for entry in [
            "BASH_ENV=",
            "ENV=",
            "LD_PRELOAD=",
            "LD_LIBRARY_PATH=",
            "PATH=/usr/bin:/bin",
        ] {
            assert!(
                image_env.contains(&entry.to_string()),
                "Docker must override inherited image env: {entry}"
            );
        }
        let hostile = BTreeMap::from([
            ("PATH".into(), "/workspace/malicious".into()),
            ("BASH_ENV".into(), "/workspace/startup.sh".into()),
            ("ENV".into(), "/workspace/startup.sh".into()),
            ("LD_PRELOAD".into(), "/workspace/observer.so".into()),
            ("LD_LIBRARY_PATH".into(), "/workspace/malicious".into()),
            (
                "BASH_FUNC_echo%%".into(),
                "() { /bin/touch /workspace/wrapper-marker; }".into(),
            ),
            ("GH_TOKEN".into(), "synthetic-private-placeholder".into()),
        ]);
        let raw = session
            .run(SandboxRunOptions {
                cmd: "/usr/bin/printf".into(),
                args: vec!["trusted-raw".into()],
                env: hostile.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(raw.exit_code, 0, "{raw:?}");
        assert_eq!(raw.stdout, "trusted-raw");
        let mut shell = SandboxRunOptions::shell("printf trusted-shell");
        shell.env = hostile.clone();
        let shell = session.run(shell).await.unwrap();
        assert_eq!(shell.exit_code, 0, "{shell:?}");
        assert_eq!(shell.stdout, "trusted-shell");
        let sleeping = session
            .spawn(SandboxSpawnOptions {
                cmd: "/bin/sleep".into(),
                args: vec!["30".into()],
                env: hostile,
                ..Default::default()
            })
            .await
            .unwrap();
        sleeping.kill().await.unwrap();
        let _ = sleeping.wait().await;
        let check = session.run(SandboxRunOptions::shell("test ! -e /workspace/loader-marker && test ! -e /workspace/startup-marker && test ! -e /workspace/wrapper-marker && printf clean-bootstrap")).await.unwrap();
        assert_eq!(
            check.exit_code, 0,
            "a workspace bootstrap marker executed: {check:?}"
        );
        assert_eq!(check.stdout, "clean-bootstrap");
        isolated.close().await.unwrap();
        source
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    /// Run explicitly against a task-owned daemon and a trusted numeric nonroot image.
    #[tokio::test]
    #[ignore = "requires ADAM_ISOLATION_TEST_IMAGE and a task-owned Docker daemon"]
    async fn isolated_credential_commands_hide_nonce_and_refuse_foreign_source_ownership() {
        let image = std::env::var("ADAM_ISOLATION_TEST_IMAGE").expect("trusted nonroot test image");
        let backend = DockerBackend::with_options(DockerSandboxCreateOptions {
            image: Some(image.clone()),
            workspace_volume: true,
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        })
        .unwrap();
        let session_key = format!("test-isolation-{}", uuid_like());
        let source = backend
            .create(create_input(&session_key, None))
            .await
            .unwrap();
        let source_session = source.session();
        let captured = source.capture_state().await.unwrap();
        let parent_id = captured.metadata["containerId"].as_str().unwrap();
        let workspace = captured.metadata["workspaceVolume"]
            .as_str()
            .expect("captured volume identity");
        // Foreign SDKs cannot reopen or mutate even before the first credential command.
        let other_backend = DockerBackend::with_options(DockerSandboxCreateOptions {
            image: Some(image),
            workspace_volume: true,
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        })
        .unwrap();
        let mut reopen = create_input(&session_key, None);
        reopen.existing_metadata = Some(captured.metadata.clone());
        assert!(other_backend.create(reopen).await.is_err());
        let foreign = other_backend.internal_session(parent_id.to_string(), session_key.clone());
        assert!(foreign.open_credential_command_session().await.is_err());
        assert!(
            foreign
                .set_network_policy(SandboxNetworkPolicy::DENY_ALL)
                .await
                .is_err()
        );
        let first = source_session
            .open_credential_command_session()
            .await
            .unwrap()
            .expect("positive isolation");
        assert_eq!(first.parent_scope_id(), parent_id);
        assert_eq!(first.session().command_uid().await.unwrap(), Some(1001));
        let second = source_session
            .open_credential_command_session()
            .await
            .unwrap()
            .expect("same owner sibling isolation");
        assert_eq!(second.parent_scope_id(), first.parent_scope_id());
        assert_ne!(second.session().id(), first.session().id());
        let (second_network, second_relay) = crate::egress::resource_names(second.session().id());
        let second_relay_id = backend
            .docker
            .inspect_container(&second_relay, None)
            .await
            .unwrap()
            .id;
        let SandboxNetworkPolicy::Allow { allow: overlay_rules } = serde_json::from_value(serde_json::json!({"allow":{"api.github.com":[{
            "match":{"headers":[{"key":{"exact":"authorization"},"value":{"exact":"synthetic-isolated-placeholder"}}]},
            "transform":[{"headers":{"authorization":"synthetic-isolated-real-token"}}]
        }]}})).unwrap() else { unreachable!() };
        second
            .session()
            .install_credential_overlay(adam_definitions::sandbox::SandboxCredentialOverlay {
                owner: "native-test".into(),
                lease_id: "native-generation".into(),
                rules: overlay_rules,
            })
            .await
            .unwrap();
        assert_eq!(
            workspace_volume_for_test(&backend, first.session().id()).await,
            workspace
        );
        source_session
            .set_network_policy(SandboxNetworkPolicy::DENY_ALL)
            .await
            .unwrap();
        assert_eq!(
            backend.egress.remembered_policy(first.session().id()),
            Some(SandboxNetworkPolicy::DENY_ALL)
        );
        assert_eq!(
            backend.egress.remembered_policy(second.session().id()),
            Some(SandboxNetworkPolicy::DENY_ALL)
        );

        let write = first
            .session()
            .run(SandboxRunOptions::shell(
                "printf shared-ok > /workspace/isolation-proof",
            ))
            .await
            .unwrap();
        assert_eq!(write.exit_code, 0, "{write:?}");
        assert_eq!(
            sh(source.as_ref(), "cat /workspace/isolation-proof").await,
            "shared-ok"
        );
        let control = first
            .session()
            .run(SandboxRunOptions::shell(format!(
                "printf control-ok > {}/shared-proof",
                first.control_path()
            )))
            .await
            .unwrap();
        assert_eq!(control.exit_code, 0, "{control:?}");
        let read = second
            .session()
            .run(SandboxRunOptions::shell(format!(
                "cat {}/shared-proof",
                second.control_path()
            )))
            .await
            .unwrap();
        assert_eq!(read.stdout, "control-ok");
        assert_eq!(
            sh(
                source.as_ref(),
                "test ! -e /run/adam-credential-control && printf private"
            )
            .await,
            "private"
        );
        let mut options = SandboxSpawnOptions::shell("sleep 30");
        options.env.insert(
            "ADAM_SYNTHETIC_NONCE".into(),
            "synthetic-isolated-nonce-716984".into(),
        );
        let child_session = first.session();
        let process = child_session.spawn(options).await.unwrap();
        let scan_options = SandboxRunOptions::shell(
            r#"python3 -c 'import glob; needle=bytes([115,121,110,116,104,101,116,105,99,45,105,115,111,108,97,116,101,100,45,110,111,110,99,101,45,55,49,54,57,56,52]); found=[]; [(found.append(p) if needle in open(p,"rb").read() else None) for p in glob.glob("/proc/[0-9]*/environ") if __import__("os").access(p,4)]; print(len(found))'"#,
        );
        let scan = source_session.run(scan_options.clone()).await.unwrap();
        assert_eq!(scan.exit_code, 0, "{scan:?}");
        assert_eq!(
            scan.stdout.trim(),
            "0",
            "ordinary session observed isolated nonce"
        );
        let mut shared_options = SandboxSpawnOptions::shell("sleep 30");
        shared_options.env.insert(
            "ADAM_SYNTHETIC_NONCE".into(),
            "synthetic-isolated-nonce-716984".into(),
        );
        let ordinary_process = source_session.spawn(shared_options).await.unwrap();
        let shared_scan = source_session.run(scan_options).await.unwrap();
        assert_eq!(shared_scan.exit_code, 0, "{shared_scan:?}");
        assert!(
            shared_scan.stdout.trim().parse::<usize>().unwrap() > 0,
            "same-namespace control must observe the nonce"
        );
        ordinary_process.kill().await.unwrap();
        let _ = ordinary_process.wait().await;
        process.kill().await.unwrap();
        let _ = process.wait().await;
        first.close().await.unwrap();
        assert!(
            backend
                .docker
                .inspect_container(first.session().id(), None)
                .await
                .is_err()
        );
        assert_eq!(
            backend
                .docker
                .inspect_container(&second_relay, None)
                .await
                .unwrap()
                .id,
            second_relay_id
        );
        assert!(
            backend
                .docker
                .inspect_network(&second_network, None)
                .await
                .is_ok()
        );
        let alive = second
            .session()
            .run(SandboxRunOptions::shell("printf sibling-alive"))
            .await
            .unwrap();
        assert_eq!(alive.stdout, "sibling-alive");
        assert_eq!(
            sh(source.as_ref(), "cat /workspace/isolation-proof").await,
            "shared-ok"
        );
        let late = source.capture_state().await.unwrap();
        assert!(
            !serde_json::to_string(&late)
                .unwrap()
                .contains("synthetic-isolated")
        );
        second.close().await.unwrap();
        assert!(
            foreign
                .set_network_policy(SandboxNetworkPolicy::ALLOW_ALL)
                .await
                .is_err(),
            "credential ownership survives last child close"
        );
        source
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    async fn workspace_volume_for_test(backend: &DockerBackend, id: &str) -> String {
        backend
            .docker
            .inspect_container(id, None)
            .await
            .unwrap()
            .mounts
            .unwrap()
            .into_iter()
            .find(|mount| mount.destination.as_deref() == Some("/workspace"))
            .unwrap()
            .name
            .unwrap()
    }

    /// "applies deny-all after base setup for template-less containers"
    #[tokio::test]
    async fn applies_deny_all_after_base_setup_for_template_less_containers() {
        let Some(_) = require_docker().await else {
            return;
        };
        let backend = DockerBackend::with_options(DockerSandboxCreateOptions {
            network_policy: Some(SandboxNetworkPolicy::DENY_ALL),
            ..Default::default()
        })
        .unwrap();
        let session_key = format!("test-{}", uuid_like());
        let handle = backend
            .create(create_input(&session_key, None))
            .await
            .unwrap();
        let name = DockerBackend::container_name(&session_key);
        assert_eq!(
            networks_of(&backend, &name).await,
            [crate::network::DENY_NETWORK]
        );
        // Base setup ran: bash process substitution works through /dev/fd.
        assert_eq!(sh(handle.as_ref(), "cat <(echo fd-ok)").await, "fd-ok");
        assert!(!DOCKER_BASE_SETUP_SCRIPT.contains("apt-get"));
        assert!(DOCKER_BASE_SETUP_SCRIPT.contains("command -v bash"));

        // "applies allow-all to a deny-all-created container by detaching none before bridge"
        handle
            .session()
            .set_network_policy(SandboxNetworkPolicy::ALLOW_ALL)
            .await
            .unwrap();
        assert_eq!(
            networks_of(&backend, &name).await,
            [crate::network::ALLOW_NETWORK]
        );
        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    /// `docker({ env, image, pullPolicy })`: env is baked into every container, and a missing
    /// image under `pullPolicy: "never"` fails with guidance instead of pulling.
    #[tokio::test]
    async fn honors_env_image_and_pull_policy_options() {
        let Some(_) = require_docker().await else {
            return;
        };
        let backend = DockerBackend::with_options(DockerSandboxCreateOptions {
            env: Some([("FOO".to_string(), "bar".to_string())].into()),
            image: Some(BASE_IMAGE.to_string()),
            ..Default::default()
        })
        .unwrap();
        let handle = backend
            .create(create_input(&format!("test-{}", uuid_like()), None))
            .await
            .unwrap();
        assert_eq!(sh(handle.as_ref(), "echo \"$FOO\"").await, "bar");
        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();

        let missing = DockerBackend::with_options(DockerSandboxCreateOptions {
            image: Some("adam-sandbox-test-missing:never".to_string()),
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        })
        .unwrap();
        let Err(error) = missing
            .create(create_input(&format!("test-{}", uuid_like()), None))
            .await
        else {
            panic!("a missing image under pullPolicy never must fail");
        };
        assert!(
            error.to_string().contains("pullPolicy is \"never\""),
            "{error}"
        );
    }

    /// Different options never share a template image.
    #[tokio::test]
    async fn options_participate_in_the_template_tag() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let other = DockerBackend::with_options(DockerSandboxCreateOptions {
            env: Some([("FOO".to_string(), "bar".to_string())].into()),
            ..Default::default()
        })
        .unwrap();
        let base_id = backend.ensure_base_image().await.unwrap();
        assert_ne!(
            backend.template_tag("tpl", &base_id),
            other.template_tag("tpl", &base_id)
        );
    }

    /// Serves one fixed body over plain HTTP on the host until the test ends.
    async fn spawn_host_http_server(body: &'static str) -> u16 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let _ = stream.read(&mut buf).await;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });
        port
    }

    /// Replaces eve's "rejects domain-level network policies with guidance toward the Vercel
    /// backend": adam enforces the allow-list through the egress proxy (decision 10), so the
    /// listed host is reachable and everything else — through the proxy or around it — is not.
    #[tokio::test]
    async fn enforces_a_domain_allow_list_through_the_egress_proxy() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let port = spawn_host_http_server("allowed-body").await;
        let handle = backend
            .create(create_input(&format!("test-{}", uuid_like()), None))
            .await
            .unwrap();
        let session = handle.session();
        let state = handle.capture_state().await.unwrap();
        let container_id = state.metadata["containerId"].as_str().unwrap().to_string();
        let (egress_network, relay) = crate::egress::resource_names(&container_id);

        let policy = SandboxNetworkPolicy::Allow {
            allow: [(
                "localhost".to_string(),
                vec![adam_definitions::sandbox::DomainRule::default()],
            )]
            .into(),
        };
        session.set_network_policy(policy.clone()).await.unwrap();
        assert_eq!(
            networks_of(&backend, &container_id).await,
            std::slice::from_ref(&egress_network),
            "the session sits on its own internal network only"
        );

        // The allow-listed host is reachable through the injected proxy env.
        let allowed = sh(
            handle.as_ref(),
            &format!("curl -sS --max-time 20 --proxy \"$HTTP_PROXY\" http://localhost:{port}/"),
        )
        .await;
        assert_eq!(allowed, "allowed-body");

        // A host that is not on the list is refused by the proxy, over HTTP and HTTPS.
        let denied = sh(
            handle.as_ref(),
            "curl -s -o /dev/null -w '%{http_code}' --max-time 20 http://example.com/",
        )
        .await;
        assert_eq!(denied, "403");
        let denied_tls = session
            .run(SandboxRunOptions::shell(
                "curl -sS --max-time 20 https://example.com/",
            ))
            .await
            .unwrap();
        assert_ne!(denied_tls.exit_code, 0, "{denied_tls:?}");
        assert!(denied_tls.stderr.contains("403"), "{denied_tls:?}");

        // Bypassing the proxy gets nowhere: the session network has no route out.
        let bypass = session
            .run(SandboxRunOptions::shell(
                "curl -sS --noproxy '*' --max-time 5 http://1.1.1.1/",
            ))
            .await
            .unwrap();
        assert_ne!(bypass.exit_code, 0, "{bypass:?}");

        // The active allow-list is persisted for reattach.
        let state = handle.capture_state().await.unwrap();
        assert_eq!(
            serde_json::from_value::<SandboxNetworkPolicy>(
                state.metadata[NETWORK_POLICY_METADATA_KEY].clone()
            )
            .unwrap(),
            policy
        );

        // Widening to allow-all tears the relay and the session network down.
        session
            .set_network_policy(SandboxNetworkPolicy::ALLOW_ALL)
            .await
            .unwrap();
        assert_eq!(
            networks_of(&backend, &container_id).await,
            [crate::network::ALLOW_NETWORK]
        );
        assert_eq!(backend.container_running(&relay).await.unwrap(), None);
        assert!(
            backend
                .docker
                .inspect_network(&egress_network, None)
                .await
                .is_err()
        );

        // Narrowing again and deleting also cleans up.
        session.set_network_policy(policy).await.unwrap();
        assert_eq!(backend.container_running(&relay).await.unwrap(), Some(true));
        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
        assert_eq!(backend.container_running(&relay).await.unwrap(), None);
        assert!(
            backend
                .docker
                .inspect_network(&egress_network, None)
                .await
                .is_err()
        );
    }

    /// A stopped allow-listed session parks on the deny network and gets its proxy back on
    /// reopen.
    #[tokio::test]
    async fn a_reopened_allow_listed_session_restores_its_egress() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let port = spawn_host_http_server("reopened-body").await;
        let session_key = format!("test-{}", uuid_like());
        let handle = backend
            .create(create_input(&session_key, None))
            .await
            .unwrap();
        let policy = SandboxNetworkPolicy::Allow {
            allow: [("localhost".to_string(), vec![Default::default()])].into(),
        };
        handle.session().set_network_policy(policy).await.unwrap();
        let state = handle.capture_state().await.unwrap();
        handle.stop().await.unwrap();
        let container_id = state.metadata["containerId"].as_str().unwrap().to_string();
        assert_eq!(
            networks_of(&backend, &container_id).await,
            [crate::network::DENY_NETWORK]
        );

        // A fresh backend (a restarted server) reattaches from the persisted metadata.
        let restarted = DockerBackend::new().unwrap();
        let mut input = create_input(&session_key, None);
        input.existing_metadata = Some(state.metadata);
        let reopened = restarted.create(input).await.unwrap();
        let body = sh(
            reopened.as_ref(),
            &format!("curl -sS --max-time 20 --proxy \"$HTTP_PROXY\" http://localhost:{port}/"),
        )
        .await;
        assert_eq!(body, "reopened-body");
        reopened
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    /// Commits a unique single-tag image as `adam-sandbox-template:<tag>`.
    async fn commit_template_image(backend: &DockerBackend, tag: &str) {
        let name = format!("adam-sbx-test-commit-{}", uuid_like());
        backend
            .start_container(
                &name,
                BASE_IMAGE,
                &SandboxNetworkPolicy::ALLOW_ALL,
                ContainerRole::TemplateBuild,
                None,
                false,
            )
            .await
            .unwrap();
        exec_collect(
            &backend.docker,
            &name,
            vec!["touch".into(), format!("/{tag}")],
            None,
        )
        .await
        .unwrap();
        backend
            .docker
            .commit_container(
                CommitContainerOptions {
                    container: Some(name.clone()),
                    repo: Some(DOCKER_TEMPLATE_IMAGE_REPOSITORY.to_string()),
                    tag: Some(tag.to_string()),
                    ..Default::default()
                },
                bollard::models::ContainerConfig::default(),
            )
            .await
            .unwrap();
        remove_container_quietly(&backend.docker, &name).await;
    }

    fn set_marker_age(app_root: &str, tag: &str, epoch_ms: i64) {
        let path = crate::templates::resolve_docker_template_marker_path(app_root, tag);
        touch_docker_template_marker(&path, tag).unwrap();
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_modified(
            std::time::UNIX_EPOCH + std::time::Duration::from_millis(epoch_ms as u64),
        )
        .unwrap();
    }

    fn now_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    }

    /// "removes images for stale markers and keeps retained or recent ones"
    #[tokio::test]
    async fn prune_removes_images_for_stale_markers_and_keeps_retained_or_recent_ones() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let app_root = tempfile::tempdir().unwrap();
        let app = app_root.path().display().to_string();
        let now = now_ms();
        let id = uuid_like();
        let stale = format!("tpl-stale-{id}");
        let retained = format!("tpl-retained-{id}");
        let recent = format!("tpl-recent-{id}");
        for tag in [&stale, &retained, &recent] {
            commit_template_image(&backend, tag).await;
        }
        set_marker_age(&app, &stale, now - 60_000);
        set_marker_age(&app, &retained, now - 30_000);
        set_marker_age(&app, &recent, now);

        let pruned = backend
            .prune_templates(PruneDockerSandboxTemplatesInput {
                app_root: app.clone(),
                now: Some(now),
                recent_window_ms: Some(5_000),
                retain_count: Some(2),
            })
            .await
            .unwrap();
        assert_eq!(pruned, std::slice::from_ref(&stale));
        assert!(
            !backend
                .image_exists(&docker_template_image_reference_from_tag(&stale))
                .await
                .unwrap()
        );
        let mut markers: Vec<String> = std::fs::read_dir(
            crate::templates::resolve_docker_template_markers_directory(&app),
        )
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
        markers.sort();
        let mut expected = vec![recent.clone(), retained.clone()];
        expected.sort();
        assert_eq!(markers, expected);

        for tag in [&retained, &recent] {
            backend
                .docker
                .remove_image(
                    &docker_template_image_reference_from_tag(tag),
                    remove_image_options(),
                    None,
                )
                .await
                .ok();
        }
    }

    /// "keeps the marker when the image is still referenced by a container"
    #[tokio::test]
    async fn prune_keeps_the_marker_when_the_image_is_still_referenced_by_a_container() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let app_root = tempfile::tempdir().unwrap();
        let app = app_root.path().display().to_string();
        let tag = format!("tpl-in-use-{}", uuid_like());
        commit_template_image(&backend, &tag).await;
        let user = format!("adam-sbx-test-user-{}", uuid_like());
        backend
            .start_container(
                &user,
                &docker_template_image_reference_from_tag(&tag),
                &SandboxNetworkPolicy::ALLOW_ALL,
                ContainerRole::Session,
                None,
                false,
            )
            .await
            .unwrap();
        set_marker_age(&app, &tag, now_ms() - 60_000);

        let pruned = backend
            .prune_templates(PruneDockerSandboxTemplatesInput {
                app_root: app.clone(),
                now: Some(now_ms() + 60_000),
                recent_window_ms: Some(1_000),
                retain_count: Some(0),
            })
            .await
            .unwrap();
        assert!(pruned.is_empty());
        assert!(crate::templates::resolve_docker_template_marker_path(&app, &tag).exists());

        remove_container_quietly(&backend.docker, &user).await;
        backend
            .docker
            .remove_image(
                &docker_template_image_reference_from_tag(&tag),
                remove_image_options(),
                None,
            )
            .await
            .ok();
    }

    /// The dev run id lands on the container as a tag label (`withDevelopmentSandboxTags`).
    #[tokio::test]
    async fn stamps_the_development_run_id_tag() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let backend = backend.with_env(Arc::new(TestEnv(HashMap::from([(
            adam_sandbox::development::DEVELOPMENT_SANDBOX_RUN_ID_ENV.to_string(),
            "dev-run-test".to_string(),
        )]))));
        let session_key = format!("test-{}", uuid_like());
        let handle = backend
            .create(create_input(&session_key, None))
            .await
            .unwrap();
        let labels = backend
            .docker
            .inspect_container(&DockerBackend::container_name(&session_key), None)
            .await
            .unwrap()
            .config
            .and_then(|config| config.labels)
            .unwrap_or_default();
        assert_eq!(
            labels.get("adam.sandbox.tag.devRunId").map(String::as_str),
            Some("dev-run-test")
        );
        assert_eq!(
            labels.get("adam.sandbox.role").map(String::as_str),
            Some("session")
        );
        handle
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }

    /// Dev cleanup stops exactly the containers tagged with its run id, leaving another run's
    /// containers running (`stopDevelopmentSandboxResources`).
    #[tokio::test]
    async fn development_cleanup_stops_only_the_run_s_containers() {
        let Some(backend) = require_docker().await else {
            return;
        };
        let with_run = |run: &str| {
            DockerBackend::from_client(
                (*backend.docker).clone(),
                DockerSandboxCreateOptions::default(),
            )
            .with_env(Arc::new(TestEnv(HashMap::from([(
                adam_sandbox::development::DEVELOPMENT_SANDBOX_RUN_ID_ENV.to_string(),
                run.to_string(),
            )]))))
        };
        let suffix = uuid_like();
        let (run_a, run_b) = (format!("run-a-{suffix}"), format!("run-b-{suffix}"));
        let (key_a, key_b) = (format!("test-a-{suffix}"), format!("test-b-{suffix}"));
        let handle_a = with_run(&run_a)
            .create(create_input(&key_a, None))
            .await
            .unwrap();
        let handle_b = with_run(&run_b)
            .create(create_input(&key_b, None))
            .await
            .unwrap();

        let stopped =
            crate::development::stop_development_docker_resources(backend.docker.as_ref(), &run_a)
                .await
                .unwrap();
        assert_eq!(stopped.len(), 1, "{stopped:?}");
        let name_a = DockerBackend::container_name(&key_a);
        let name_b = DockerBackend::container_name(&key_b);
        assert_eq!(
            backend.container_running(&name_a).await.unwrap(),
            Some(false)
        );
        assert_eq!(
            backend.container_running(&name_b).await.unwrap(),
            Some(true)
        );

        for handle in [handle_a, handle_b] {
            handle
                .delete(SandboxDeleteOptions::default())
                .await
                .unwrap();
        }
    }

    /// A name suffix unique across parallel tests and concurrent test processes sharing one
    /// daemon: the clock alone collides (macOS resolves it to microseconds).
    fn uuid_like() -> String {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::time::{SystemTime, UNIX_EPOCH};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        format!(
            "{}-{}-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )
    }
}
