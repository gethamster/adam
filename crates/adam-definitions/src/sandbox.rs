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

/// Why the owning session permanently releases its persisted sandbox.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SandboxTerminalReason {
    Completed,
    Expired,
    Failed,
}

/// State-only terminal cleanup; this never authorizes opening or creating compute.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxTerminalCleanupInput {
    pub state: SandboxBackendSessionState,
    pub session_id: String,
    pub reason: SandboxTerminalReason,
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
#[serde(deny_unknown_fields)]
pub struct DomainRule {
    /// Conditions evaluated against the original request, before any header transforms.
    #[serde(default, rename = "match", skip_serializing_if = "Option::is_none")]
    pub match_: Option<SandboxNetworkMatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transform: Option<Vec<HeaderTransform>>,
}

/// Request-header conditions for one network rule. All listed conditions must match.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SandboxNetworkMatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<Vec<SandboxNetworkHeaderMatch>>,
}

/// A condition satisfied by one original request header; absent key or value is unconstrained.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SandboxNetworkHeaderMatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<SandboxNetworkMatcher>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<SandboxNetworkMatcher>,
}

/// Matches one header key or value. Header key comparisons are case-insensitive.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SandboxNetworkMatcher {
    Exact(String),
    StartsWith(String),
    Regex(String),
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeaderTransform {
    pub headers: BTreeMap<String, String>,
}

impl SandboxNetworkPolicy {
    pub const ALLOW_ALL: SandboxNetworkPolicy =
        SandboxNetworkPolicy::Preset(NetworkPolicyPreset::AllowAll);
    pub const DENY_ALL: SandboxNetworkPolicy =
        SandboxNetworkPolicy::Preset(NetworkPolicyPreset::DenyAll);

    /// Conditional policies must never be sent to a provider that might ignore their conditions.
    pub fn requires_conditional_header_transforms(&self) -> bool {
        matches!(self, Self::Allow { allow } if allow.values().flatten().any(|rule| rule.match_.is_some()))
    }

    /// Rejects unsupported conditional policies before any policy is forwarded or widened.
    pub fn ensure_conditional_header_support(
        &self,
        supported: bool,
    ) -> Result<(), crate::BoxError> {
        if self.requires_conditional_header_transforms() && !supported {
            return Err("This sandbox does not support conditional header transforms.".into());
        }
        Ok(())
    }
}

/// Runtime-only credential rules, excluded from the persistent base policy and captured state.
/// `owner` selects one broker's slot; `lease_id` fences cleanup by an older invocation.
#[derive(Clone, PartialEq, Eq)]
pub struct SandboxCredentialOverlay {
    pub owner: String,
    pub lease_id: String,
    pub rules: BTreeMap<String, Vec<DomainRule>>,
}

impl std::fmt::Debug for SandboxCredentialOverlay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SandboxCredentialOverlay")
            .field("owner", &self.owner)
            .field("domains", &self.rules.len())
            .finish_non_exhaustive()
    }
}

impl SandboxCredentialOverlay {
    /// Every overlay rule must carry an explicit header key/value condition and a transform.
    pub fn validate(&self) -> Result<(), crate::BoxError> {
        let valid = !self.owner.is_empty()
            && self.owner.len() <= 256
            && !self.lease_id.is_empty()
            && self.lease_id.len() <= 256
            && !self.rules.is_empty()
            && self.rules.values().all(|rules| {
                !rules.is_empty()
                    && rules.iter().all(|rule| {
                        rule.match_
                            .as_ref()
                            .and_then(|matching| matching.headers.as_ref())
                            .is_some_and(|headers| {
                                !headers.is_empty()
                                    && headers.iter().all(|header| {
                                        header.key.is_some() && header.value.is_some()
                                    })
                            })
                            && rule
                                .transform
                                .as_ref()
                                .is_some_and(|transforms| !transforms.is_empty())
                    })
            });
        if !valid {
            return Err("Credential overlays require an owner, fresh lease identity and conditional header rules.".into());
        }
        Ok(())
    }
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

/// Native quiescence of one exact workspace source while its isolated command applies changes.
/// This authority is never serialized. Explicit close must positively restore the owned source;
/// an error retains the lease for retry and must prevent a caller from acknowledging cleanup.
pub trait SandboxWorkspaceMutationLease: Send + Sync {
    fn id(&self) -> &str;
    fn close(&self) -> BoxFuture<'_, Result<(), BoxError>>;
}

/// Provider-owned isolated command environment sharing only the parent workspace and control volume.
/// Credentials are runtime-only; this handle is never captured as persistent sandbox state.
pub trait SandboxCredentialCommandSession: Send + Sync {
    /// Immutable source sandbox identity used to coordinate credential leases across handles.
    fn parent_scope_id(&self) -> &str;
    /// Provider-attested directory shared by isolated command sessions, inaccessible to ordinary commands.
    fn control_path(&self) -> &str;
    /// Normal sandbox commands executed in the isolated process and network namespaces.
    fn session(&self) -> Arc<dyn SandboxSession>;
    /// Quiesces the positively owned workspace source after every credential overlay is revoked.
    /// Providers refuse competing writers and retain cleanup through cancellation. `None` means
    /// unsupported; callers must never substitute an ordinary operation lease or sandbox command.
    fn acquire_workspace_mutation_lease(
        &self,
    ) -> BoxFuture<'_, Result<Option<Box<dyn SandboxWorkspaceMutationLease>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    /// Stops only this isolated environment and its credential proxy, using immutable ownership.
    /// Callers must await cleanup; provider drop cleanup is a cancellation backstop.
    fn close(&self) -> BoxFuture<'_, Result<(), BoxError>>;
}

/// Basename of the provider-attested shared Git credential lock directory.
pub const CREDENTIAL_LEASE_LOCK_FILE: &str = "github-lease.lock";

/// Closed native credential-control operations. These values are not reconnect or wire
/// authority. The provider chooses its attested private directory; no script/path is accepted.
#[derive(Clone)]
pub enum SandboxCredentialControlCommand {
    Probe,
    Acquire {
        lease_id: String,
    },
    BeginRelease {
        lease_id: String,
    },
    FinishRelease {
        lease_id: String,
        guarded: bool,
        cleanup_confirmed: bool,
    },
}

/// Public sandbox session exposed to authored lifecycle hooks and tools. Relative paths resolve
/// from `/workspace`; absolute paths pass through.
pub trait SandboxSession: Send + Sync {
    /// Reads the provider-verified current base policy, excluding ephemeral credential overlays.
    /// `None` means unknown, never clean. The result may contain legacy secrets: do not log it
    /// or use it as a serializable credential lease or reconnect record.
    fn current_base_network_policy(
        &self,
    ) -> BoxFuture<'_, Result<Option<SandboxNetworkPolicy>, BoxError>> {
        Box::pin(async { Ok(None) })
    }

    /// Opens provider-verified command isolation before any credential is resolved or leased.
    /// `None` means unsupported; ordinary commands must never substitute for this boundary.
    fn open_credential_command_session(
        &self,
    ) -> BoxFuture<'_, Result<Option<Box<dyn SandboxCredentialCommandSession>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }

    /// Runs only the provider's fixed credential-control operation against its private storage.
    /// Unsupported providers refuse before effects. Ordinary run/spawn is never a fallback.
    fn run_credential_control(
        &self,
        _command: SandboxCredentialControlCommand,
        _abort: Option<CancelToken>,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(async { Err("This sandbox does not support native credential controls.".into()) })
    }

    /// Host-attested Unix identity used for ordinary sandbox commands; unknown is conservative.
    fn command_uid(&self) -> BoxFuture<'_, Result<Option<u32>, crate::BoxError>> {
        Box::pin(async { Ok(None) })
    }

    /// Whether runtime-only, generation-fenced credential overlays are supported.
    fn supports_ephemeral_credential_overlays(&self) -> bool {
        false
    }
    /// Installs a broker's live overlay without changing persistent or captured base policy.
    fn install_credential_overlay(
        &self,
        _overlay: SandboxCredentialOverlay,
    ) -> BoxFuture<'_, Result<(), crate::BoxError>> {
        Box::pin(async {
            Err("This sandbox does not support ephemeral credential overlays.".into())
        })
    }
    /// Removes only the named owner's exact lease; stale cleanup must not remove a successor.
    fn remove_credential_overlay(
        &self,
        _owner: String,
        _lease_id: String,
    ) -> BoxFuture<'_, Result<(), crate::BoxError>> {
        Box::pin(async {
            Err("This sandbox does not support ephemeral credential overlays.".into())
        })
    }

    /// Whether the provider verifies header conditions before injecting credentials.
    /// Remote and older providers remain unsupported until they explicitly acknowledge support.
    fn supports_conditional_header_transforms(&self) -> bool {
        false
    }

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
    /// Reads the provider-verified current base policy, excluding ephemeral credential overlays.
    /// `None` means unknown, never clean. The result may contain legacy secrets: do not log it
    /// or use it as a serializable credential lease or reconnect record.
    fn current_base_network_policy(
        &self,
    ) -> BoxFuture<'_, Result<Option<SandboxNetworkPolicy>, BoxError>> {
        Box::pin(async { Ok(None) })
    }

    /// Opens provider-verified command isolation before any credential is resolved or leased.
    /// `None` means unsupported; ordinary commands must never substitute for this boundary.
    fn open_credential_command_session(
        &self,
    ) -> BoxFuture<'_, Result<Option<Box<dyn SandboxCredentialCommandSession>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }

    /// Runs only the provider's fixed credential-control operation against its private storage.
    /// Unsupported providers refuse before effects. Ordinary run/spawn is never a fallback.
    fn run_credential_control(
        &self,
        _command: SandboxCredentialControlCommand,
        _abort: Option<CancelToken>,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(async { Err("This sandbox does not support native credential controls.".into()) })
    }

    /// Host-attested Unix identity used for ordinary sandbox commands; unknown is conservative.
    fn command_uid(&self) -> BoxFuture<'_, Result<Option<u32>, crate::BoxError>> {
        Box::pin(async { Ok(None) })
    }

    /// Whether runtime-only, generation-fenced credential overlays are supported.
    fn supports_ephemeral_credential_overlays(&self) -> bool {
        false
    }
    /// Installs a broker's live overlay without changing persistent or captured base policy.
    fn install_credential_overlay(
        &self,
        _overlay: SandboxCredentialOverlay,
    ) -> BoxFuture<'_, Result<(), crate::BoxError>> {
        Box::pin(async {
            Err("This sandbox does not support ephemeral credential overlays.".into())
        })
    }
    /// Removes only the named owner's exact lease; stale cleanup must not remove a successor.
    fn remove_credential_overlay(
        &self,
        _owner: String,
        _lease_id: String,
    ) -> BoxFuture<'_, Result<(), crate::BoxError>> {
        Box::pin(async {
            Err("This sandbox does not support ephemeral credential overlays.".into())
        })
    }

    /// Whether the provider verifies header conditions before injecting credentials.
    /// Remote and older providers remain unsupported until they explicitly acknowledge support.
    fn supports_conditional_header_transforms(&self) -> bool {
        false
    }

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
    /// Pure identity comparison for forgetting an already-proven terminal target after partial
    /// deletion. This never authorizes deletion or starts/restores a resource.
    fn matches_terminal_state(&self, _state: &SandboxBackendSessionState) -> bool {
        false
    }
    /// Permanently deletes this sandbox and its disposable backend state.
    fn delete(&self, options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>>;
    /// Stops the underlying compute while preserving reopen state.
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>>;
    /// Stops because the server is shutting down; the session must remain reattachable.
    fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>>;
}

/// Safety required before a credential-sensitive caller may start or restore sandbox compute.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SandboxCredentialRestoreRequirement {
    /// Configured, captured, remembered and actual base policy contain no header transforms.
    /// Ephemeral credential overlays are separate and never establish restore authority.
    NoBaseHeaderTransforms,
}

impl SandboxCredentialRestoreRequirement {
    /// Validates policy values only; this never proves current state, ownership or restore safety.
    /// A header transform item is refused even when its header map is empty.
    pub fn ensure_policy(self, policy: &SandboxNetworkPolicy) -> Result<(), BoxError> {
        match self {
            Self::NoBaseHeaderTransforms => {
                let headers = matches!(policy, SandboxNetworkPolicy::Allow { allow } if allow.values().flatten().any(|rule| rule.transform.as_ref().is_some_and(|items| !items.is_empty())));
                if headers {
                    return Err("Credential-safe restoration requires a base policy without header transforms.".into());
                }
                Ok(())
            }
        }
    }
}

/// Pluggable sandbox backend with the two-phase prewarm/create lifecycle.
pub trait SandboxBackend: Send + Sync {
    /// Stable identifier; participates in cache keys and persisted reconnect state.
    fn name(&self) -> &str;
    /// Whether the provider can resolve an initialized resource without a session checkpoint.
    /// Lookup must not create, start, or claim sandbox resources from public IDs alone.
    fn supports_terminal_lookup(&self) -> bool {
        false
    }
    fn lookup_terminal_state<'a>(
        &'a self,
        _session_id: &'a str,
        _session_key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SandboxBackendSessionState>, BoxError>> {
        Box::pin(async { Err("This sandbox backend does not support terminal lookup.".into()) })
    }
    /// Deletes only privately verified resources named by persisted state, without create/start.
    /// The opaque completion receipt is not authority; providers retain their own proof until ACK.
    fn cleanup_terminal(
        &self,
        _input: SandboxTerminalCleanupInput,
    ) -> BoxFuture<'_, Result<JsonValue, BoxError>> {
        Box::pin(async {
            Err("This sandbox backend does not support state-only terminal cleanup.".into())
        })
    }
    /// Retires only the provider's completed cleanup proof after the cleanup step was acknowledged.
    /// This operation must never mutate compute or treat missing cleanup authority as success.
    fn acknowledge_terminal_cleanup(
        &self,
        _input: SandboxTerminalCleanupInput,
        _receipt: JsonValue,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("This sandbox backend cannot retire terminal cleanup proof.".into()) })
    }
    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>>;
    /// Creates only when the provider proves the requirement before start or policy restore.
    /// Unsupported providers fail before performing ordinary create or other lifecycle effects.
    /// A successful requirement remains bound to that exact source through later ordinary
    /// reattach; stopping, tags and captured input cannot weaken it before source deletion.
    fn create_with_credential_restore_requirement(
        &self,
        _input: SandboxBackendCreateInput,
        _requirement: SandboxCredentialRestoreRequirement,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        Box::pin(async {
            Err("This sandbox backend cannot verify credential-safe restoration.".into())
        })
    }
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
