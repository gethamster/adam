//! Sandboxes (`shared/sandbox-{definition,backend,session,network-policy}.ts`, `public/definitions/sandbox.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_protocol::JsonValue;
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::context::{CancelToken, SessionInfo};
use crate::{BoxError, BoxFuture, BoxStream};

/// Serializable per-sandbox reconnect record stored on the harness session.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxBackendSessionState {
    pub backend_name: String,
    pub metadata: serde_json::Map<String, JsonValue>,
    pub session_key: String,
}

/// One file written into a sandbox template before template state capture.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxSeedFile {
    pub path: String,
    pub content: Bytes,
}

pub type SandboxBackendTags = BTreeMap<String, String>;

/// Framework-owned runtime context handed to a backend on every `create` call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxBackendRuntimeContext {
    pub app_root: String,
}

#[derive(Clone, Debug)]
pub struct SandboxBackendCreateInput {
    /// `None` means prewarm was intentionally skipped (no bootstrap and no seed files).
    pub template_key: Option<String>,
    pub session_key: String,
    pub existing_metadata: Option<serde_json::Map<String, JsonValue>>,
    pub tags: Option<SandboxBackendTags>,
    pub runtime_context: SandboxBackendRuntimeContext,
}

pub type SandboxLogFn = Arc<dyn Fn(&str) + Send + Sync>;

/// Opens the template session inside a `bootstrap` hook.
pub struct SandboxBootstrapContext {
    pub use_template: Arc<
        dyn Fn(Option<JsonValue>) -> BoxFuture<'static, Result<Arc<dyn SandboxSession>, BoxError>>
            + Send
            + Sync,
    >,
}

pub type SandboxBootstrapFn =
    Arc<dyn Fn(SandboxBootstrapContext) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

pub struct SandboxBackendPrewarmInput {
    pub template_key: String,
    pub bootstrap: Option<SandboxBootstrapFn>,
    pub log: Option<SandboxLogFn>,
    pub runtime_context: SandboxBackendRuntimeContext,
    pub seed_files: Vec<SandboxSeedFile>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SandboxBackendPrewarmResult {
    /// `true` when existing template state was reused without rebuilding it.
    pub reused: bool,
}

#[derive(Clone, Debug, Default)]
pub struct SandboxDeleteOptions {
    pub abort: Option<CancelToken>,
}

/// Thrown by a backend's `create` when the requested template was never provisioned.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error(
    "Sandbox template \"{template_key}\" is not provisioned for backend \"{backend_name}\". Run `adam build` or invoke `prewarm_app_sandboxes()` before serving traffic."
)]
pub struct SandboxTemplateNotProvisionedError {
    pub backend_name: String,
    pub template_key: String,
}

/// Thrown by a backend's `create` when a resumed session's captured state does not match what a
/// fresh `create` would produce today (a template key change, or an app re-prepared with
/// different seed files or bootstrap between sessions). eve's per-backend `docker.ts`/
/// `microsandbox.ts` throw the identical check with their own wording.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error("{backend_name} session state is incompatible with this environment.")]
pub struct SandboxSessionStateIncompatibleError {
    pub backend_name: String,
}

/// Firewall network policy applied to a live sandbox session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SandboxNetworkPolicy {
    Preset(NetworkPolicyPreset),
    Allow {
        allow: BTreeMap<String, Vec<DomainRule>>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum NetworkPolicyPreset {
    AllowAll,
    DenyAll,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DomainRule {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transform: Option<Vec<HeaderTransform>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeaderTransform {
    pub headers: BTreeMap<String, String>,
}

impl SandboxNetworkPolicy {
    pub const ALLOW_ALL: SandboxNetworkPolicy =
        SandboxNetworkPolicy::Preset(NetworkPolicyPreset::AllowAll);
    pub const DENY_ALL: SandboxNetworkPolicy =
        SandboxNetworkPolicy::Preset(NetworkPolicyPreset::DenyAll);
}

/// Options for running one command in a sandbox.
#[derive(Clone, Debug, Default)]
pub struct SandboxRunOptions {
    pub cmd: String,
    pub args: Vec<String>,
    pub cwd: Option<String>,
    pub env: BTreeMap<String, String>,
    pub stdin: Option<Bytes>,
    pub timeout_ms: Option<u64>,
    pub abort: Option<CancelToken>,
}

/// Serializable result returned after running one sandbox command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxCommandResult {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
}

impl SandboxRunOptions {
    /// Runs one shell command string the way eve's `sandbox.run({ command })` does. Backends
    /// recognize the canonical `bash -c <command>` form and may route it to their own interpreter.
    pub fn shell(command: impl Into<String>) -> Self {
        Self {
            cmd: "bash".to_string(),
            args: vec!["-c".to_string(), command.into()],
            ..Default::default()
        }
    }

    /// The shell command string when this is a [`SandboxRunOptions::shell`] invocation.
    pub fn shell_command(&self) -> Option<&str> {
        match (self.cmd.as_str(), self.args.as_slice()) {
            ("bash", [flag, command]) | ("sh", [flag, command]) if flag == "-c" => {
                Some(command.as_str())
            }
            _ => None,
        }
    }
}

pub type SandboxSpawnOptions = SandboxRunOptions;

/// Handle to a long-running process spawned in a sandbox.
pub trait SandboxProcess: Send + Sync {
    fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>>;
    fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>>;
    fn write_stdin(&self, bytes: Bytes) -> BoxFuture<'_, Result<(), BoxError>>;
    fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>>;
    /// Waits for exit and returns the exit code.
    fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>>;
    fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>>;
}

#[derive(Clone, Debug, Default)]
pub struct SandboxReadTextFileOptions {
    pub path: String,
    pub encoding: Option<String>,
    /// 1-based, inclusive.
    pub start_line: Option<u64>,
    pub end_line: Option<u64>,
    pub abort: Option<CancelToken>,
}

#[derive(Clone, Debug, Default)]
pub struct SandboxRemovePathOptions {
    pub path: String,
    pub force: bool,
    pub recursive: bool,
    pub abort: Option<CancelToken>,
}

/// A provider-owned lease held across an operation that may include external publication.
/// Dropping it releases the operation boundary; providers must reject stale generations.
pub trait SandboxOperationLease: Send + Sync {
    fn generation(&self) -> u64;
}

/// Public sandbox session exposed to authored lifecycle hooks and tools. Relative paths resolve
/// from `/workspace`; absolute paths pass through.
pub trait SandboxSession: Send + Sync {
    /// Hold provider ownership across files and external effects. `None` means unsupported.
    fn acquire_operation_lease(
        &self,
    ) -> BoxFuture<'_, Result<Option<Box<dyn SandboxOperationLease>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }

    /// Optional typed filesystem capability; existing providers remain compatible.
    fn filesystem(&self) -> Option<Arc<dyn crate::sandbox_filesystem::SandboxFileSystem>> {
        None
    }

    /// Stable identifier for the backend session this handle wraps.
    fn id(&self) -> &str;
    /// Anchors a sandbox-relative path to `/workspace`.
    fn resolve_path(&self, path: &str) -> String;
    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>>;
    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>>;
    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>>;
    fn read_binary_file(&self, path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>>;
    fn read_text_file(
        &self,
        options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>>;
    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>>;
    fn write_binary_file(&self, path: &str, data: Bytes) -> BoxFuture<'_, Result<(), BoxError>>;
    fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>>;
    fn remove_path(&self, options: SandboxRemovePathOptions)
    -> BoxFuture<'_, Result<(), BoxError>>;
    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>>;
}

/// Sandbox session exposed through `ctx.get_sandbox()`, with provider-backed lifecycle operations.
pub trait RuntimeSandboxSession: SandboxSession {
    /// Capture the owning provider's reconnect identity without changing the workspace.
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        Box::pin(async { Err("Provider state capture is unavailable".into()) })
    }
    fn delete(&self, options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>>;
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>>;
}

/// What a backend implements; the public surface is built on top of these primitives.
pub trait InternalSandboxSession: Send + Sync {
    /// Hold provider ownership across files and external effects. `None` means unsupported.
    fn acquire_operation_lease(
        &self,
    ) -> BoxFuture<'_, Result<Option<Box<dyn SandboxOperationLease>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }

    /// Optional provider-owned typed filesystem capability.
    fn filesystem(&self) -> Option<Arc<dyn crate::sandbox_filesystem::SandboxFileSystem>> {
        None
    }

    fn id(&self) -> &str;
    fn resolve_path(&self, path: &str) -> String;
    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>>;
    /// `path` is already resolved.
    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>>;
    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>>;
    fn remove_path(&self, options: SandboxRemovePathOptions)
    -> BoxFuture<'_, Result<(), BoxError>>;
    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>>;
}

/// Live sandbox handle returned by a backend.
pub trait SandboxBackendHandle: Send + Sync {
    fn session(&self) -> Arc<dyn SandboxSession>;
    /// Opens the live session and applies per-session backend options.
    fn use_session(
        &self,
        options: Option<JsonValue>,
    ) -> BoxFuture<'_, Result<Arc<dyn SandboxSession>, BoxError>>;
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>>;
    /// Permanently deletes this sandbox and its disposable backend state.
    fn delete(&self, options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>>;
    /// Stops the underlying compute while preserving reopen state.
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>>;
    /// Stops because the server is shutting down; the session must remain reattachable.
    fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>>;
}

/// Pluggable sandbox backend with the two-phase prewarm/create lifecycle.
pub trait SandboxBackend: Send + Sync {
    /// Stable identifier; participates in cache keys and persisted reconnect state.
    fn name(&self) -> &str;
    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>>;
    fn prewarm(
        &self,
        input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>>;
}

/// Argument passed to a sandbox `on_session` hook.
pub struct SandboxSessionContext {
    pub session: SessionInfo,
    pub use_session: Arc<
        dyn Fn(Option<JsonValue>) -> BoxFuture<'static, Result<Arc<dyn SandboxSession>, BoxError>>
            + Send
            + Sync,
    >,
}

pub type SandboxOnSessionFn =
    Arc<dyn Fn(SandboxSessionContext) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;
/// Build-time revalidation key for a bootstrap snapshot. Runs synchronously at compile time.
pub type SandboxRevalidationKeyFn = Arc<dyn Fn() -> Result<String, BoxError> + Send + Sync>;

/// The backend value or a memoized zero-arg factory.
#[derive(Clone)]
pub enum SandboxBackendSource {
    Value(Arc<dyn SandboxBackend>),
    Factory(Arc<dyn Fn() -> Arc<dyn SandboxBackend> + Send + Sync>),
}

/// An independent sandbox definition.
#[derive(Clone)]
pub struct OwnSandboxDefinition {
    /// `None` means the framework substitutes the default backend at runtime.
    pub backend: Option<SandboxBackendSource>,
    pub description: Option<String>,
    pub on_session: Option<SandboxOnSessionFn>,
    pub bootstrap: Option<SandboxBootstrapFn>,
    /// Build-time revalidation key for the bootstrap snapshot; only valid with `bootstrap`.
    pub revalidation_key: Option<SandboxRevalidationKeyFn>,
}

/// Opaque value selecting an ancestor's durable sandbox.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxParentValue {
    pub(crate) _private: (),
}

pub struct SandboxAncestorReference {
    pub sandbox: SandboxParentValue,
}

pub struct SandboxParentDefinitionContext {
    pub parent: Option<SandboxAncestorReference>,
}

pub type SandboxParentFn = Arc<
    dyn Fn(
            SandboxParentDefinitionContext,
        ) -> BoxFuture<'static, Result<SandboxParentValue, BoxError>>
        + Send
        + Sync,
>;

/// A `define_sandbox` export: an independent sandbox or a parent selector.
#[derive(Clone)]
pub enum SandboxDefinition {
    Own(OwnSandboxDefinition),
    Parent(SandboxParentFn),
}

impl SandboxDefinition {
    /// Validates the bootstrap/revalidation-key coupling.
    pub fn validate(&self) -> Result<(), String> {
        if let SandboxDefinition::Own(own) = self
            && own.revalidation_key.is_some()
            && own.bootstrap.is_none()
        {
            return Err(
                "The \"revalidationKey\" field can only be set when \"bootstrap\" is set.".into(),
            );
        }
        Ok(())
    }
}

impl std::fmt::Debug for SandboxDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SandboxDefinition::Own(own) => f
                .debug_struct("Own")
                .field("description", &own.description)
                .field("has_bootstrap", &own.bootstrap.is_some())
                .finish(),
            SandboxDefinition::Parent(_) => f.write_str("Parent(<fn>)"),
        }
    }
}
