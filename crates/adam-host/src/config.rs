//! Host configuration (`internal/nitro/host/types.ts` `PreparedApplicationHost`, narrowed to what
//! a running server needs — the bundler-time fields have no adam counterpart).

use std::net::SocketAddr;
use std::sync::Arc;

use adam_channel::registry::RuntimeAdapterRegistry;
use adam_channel::runtime::SharedRuntime;
use adam_runtime::RuntimeCompiledArtifactsSource;
use adam_workflow::Engine;
use adam_workflow::SharedClock;

/// Whether the host runs with development-only surfaces (dev routes, permissive defaults) or as
/// a production deployment (`NitroArtifactsConfig.kind`, `AgentInfoResponse.mode`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostMode {
    Development,
    Production,
}

impl HostMode {
    /// The `AgentInfoResponse.mode` / `NitroArtifactsConfig.kind` wire string.
    pub fn as_wire_str(self) -> &'static str {
        match self {
            HostMode::Development => "development",
            HostMode::Production => "production",
        }
    }
    pub fn is_development(self) -> bool {
        matches!(self, HostMode::Development)
    }
}

/// Everything [`crate::build_router`] / [`crate::serve`] need to stand up one deployment.
///
/// Carries the *resolved* runtime (compiled manifest + linked constructors, reached through
/// `adam-runtime`'s [`RuntimeCompiledArtifactsSource`] so dev-mode disk reloads and bundled
/// production artifacts share one code path), the ingress [`adam_channel::Runtime`] trait object
/// (never a concrete `adam-session` type — see the crate-level note on why), the runtime-owned
/// adapter registry (mirrors `CompiledRuntimeAgentBundle.adapterRegistry`; used by the dev
/// runtime-artifacts inspection route), the durable engine handle for worker/sweeper startup, and
/// an injected clock so cron scheduling and drain timeouts are deterministic under test.
#[derive(Clone)]
pub struct HostConfig {
    /// Compiled artifacts to serve: `Bundled` (linked in the binary) or `Disk` (dev host reload).
    pub artifacts_source: RuntimeCompiledArtifactsSource,
    /// The ingress every route ultimately dispatches through.
    pub runtime: SharedRuntime,
    /// Runtime-owned adapter registry for the active bundle, when the caller already resolved
    /// one (for example a dev supervisor pinning a generation). `None` lets the host resolve and
    /// cache its own from [`Self::artifacts_source`] on first use, the eve-equivalent default.
    pub adapter_registry: Option<Arc<RuntimeAdapterRegistry>>,
    /// The durable workflow engine. `None` runs the host without a worker — useful for tests
    /// that drive the fake [`adam_channel::Runtime`] directly.
    pub engine: Option<Arc<Engine>>,
    pub bind_addr: SocketAddr,
    /// Public origin used to build absolute URLs (session callback links, the home page's
    /// terminal hint). Falls back to reading the request's own host/forwarded headers per
    /// request when unset, matching `resolveDeploymentUrl`.
    pub public_url: Option<String>,
    pub clock: SharedClock,
    pub mode: HostMode,
    /// Maximum request body size in bytes (`RequestBodyLimitLayer`). eve's Nitro default is 2MiB
    /// for JSON bodies; upload-heavy routes (`upload_policy`) enforce their own ceiling on top.
    pub max_body_bytes: usize,
}

/// eve's Nitro default JSON body cap.
pub const DEFAULT_MAX_BODY_BYTES: usize = 2 * 1024 * 1024;

impl HostConfig {
    pub fn new(
        artifacts_source: RuntimeCompiledArtifactsSource,
        runtime: SharedRuntime,
        bind_addr: SocketAddr,
        clock: SharedClock,
    ) -> Self {
        Self {
            artifacts_source,
            runtime,
            adapter_registry: None,
            engine: None,
            bind_addr,
            public_url: None,
            clock,
            mode: HostMode::Production,
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
        }
    }

    pub fn with_engine(mut self, engine: Arc<Engine>) -> Self {
        self.engine = Some(engine);
        self
    }

    pub fn with_public_url(mut self, url: impl Into<String>) -> Self {
        self.public_url = Some(url.into());
        self
    }

    pub fn with_mode(mut self, mode: HostMode) -> Self {
        self.mode = mode;
        self
    }

    pub fn development(mut self) -> Self {
        self.mode = HostMode::Development;
        self
    }
}
