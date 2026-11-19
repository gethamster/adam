//! `adam-sandbox`: sandbox lifecycle orchestration.
//!
//! `adam-definitions` already carries the shared contract layer eve splits across
//! `shared/sandbox-{definition,backend,session,network-policy}.ts` — the `SandboxBackend`,
//! `SandboxBackendHandle`, `SandboxSession`, `RuntimeSandboxSession`, `InternalSandboxSession`
//! traits and `SandboxDefinition`/`SandboxNetworkPolicy` data — and `adam-context` already
//! carries the `SandboxAccess` trait and `RuntimeSandboxLifecycle` (`sandbox/state.ts`'s
//! `SandboxAccess` interface and `context/build-callback-context.ts`'s runtime wrapper). This
//! crate is the layer above those contracts that eve spreads across `sandbox/*`,
//! `execution/sandbox/*` and `public/sandbox/index.ts` (minus the concrete vercel/just-bash/
//! microsandbox backends, out of scope per decision 10): the `define_sandbox` builder, the
//! availability-aware backend registry and selection chain, workspace and skill seeding, the
//! cross-process template prewarm lock, and — the centerpiece — [`ensure::ensure_sandbox_access`],
//! the per-process live-handle cache that rehydrates a session's sandbox from persisted state on
//! every step.
//!
//! Module names mirror eve's files one-to-one so the two trees stay reviewable side by side; see
//! each module's doc comment for its eve source and any deliberate scoping decision (this crate
//! must not depend on `adam-compiler`/`adam-runtime`, so the pieces of eve's prewarm/ensure
//! orchestration that walk the compiled agent graph are left to the runtime layer to compose on
//! top of the primitives here).

pub mod active_handles;
pub mod backend_registry;
pub mod credential_control;
pub mod definition;
pub mod development;
pub mod ensure;
pub mod env;
pub mod lazy_backend;
pub mod local_template_prune;
pub mod logging_session;
pub mod network_policy;
pub mod pi_remote_ops;
pub mod prewarm;
pub mod recovery_lease;
pub mod session_builder;
pub mod skills;
pub mod state;
pub mod template_build;
pub mod template_prewarm_lock;
pub mod worker;
pub mod workspace;

pub use active_handles::{
    clear_active_sandbox_handles_for_test, count_active_sandbox_handles,
    shutdown_active_sandbox_handles, track_active_sandbox_handle,
};
pub use backend_registry::{
    PROCESS_BACKEND_NAME, SandboxBackendProvider, SandboxSelectionError, default_backend,
    find_backend, registered_backends,
};
pub use definition::{DefineSandboxInput, define_inherited_sandbox, define_sandbox};
pub use ensure::{EnsureSandboxAccessInput, InstalledSandboxAccess, ensure_sandbox_access};
pub use env::{ProcessSandboxEnv, SandboxEnv, is_dev_environment};
pub use lazy_backend::lazy_backend;
pub use logging_session::create_logging_sandbox_session;
pub use network_policy::CoarseNetworkPolicy;
pub use prewarm::{PrewarmSummary, PrewarmTarget, prewarm_sandboxes};
pub use session_builder::build_sandbox_session;
pub use state::{SandboxSessionState, SandboxState};
pub use template_build::{
    SANDBOX_TEMPLATE_BUILD_VERSION, TemplateBuildKeyInput, seed_files_fingerprint,
    template_build_key,
};
pub use template_prewarm_lock::{
    PrewarmLockClock, SandboxTemplatePrewarmLockInput, TokioPrewarmLockClock,
    wait_for_sandbox_template_prewarm_lock, with_sandbox_template_prewarm_lock,
};
pub use worker::{SandboxWorkerProvider, reexec_enabled, try_run_worker};
pub use workspace::seed_workspace;

/// Explicit Unix-process Pi consumer; never a fallback from the native capability route.
pub mod pi_remote_unix_ops;

#[doc(hidden)]
pub mod pi_search_glob;

pub mod pi_paths;
