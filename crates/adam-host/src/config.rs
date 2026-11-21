//! Host configuration (`internal/nitro/host/types.ts` `PreparedApplicationHost`, narrowed to what
//! a running server needs — the bundler-time fields have no adam counterpart).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use adam_channel::registry::RuntimeAdapterRegistry;
use adam_channel::route_context::RemoteAgentStreamHeadersResolver;
use adam_channel::runtime::SharedRuntime;
use adam_channel_eve::framework_routes::FrameworkRouteHandlers;
use adam_runtime::RuntimeCompiledArtifactsSource;
use adam_workflow::Engine;
use adam_workflow::SharedClock;

/// Default retention-sweep interval, started alongside the worker whenever an engine is present
/// (`ADAM_SWEEP_INTERVAL_MS` overrides it — see `adam`'s facade).
pub const DEFAULT_SWEEP_INTERVAL: Duration = Duration::from_secs(5 * 60);
/// Default number of expired runs one sweep tick purges at most.
pub const DEFAULT_SWEEP_BATCH_LIMIT: usize = 200;
pub use adam_definitions::schedule::{SCHEDULES_DISABLED_ENV, schedules_disabled_value};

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

/// Everything [`crate::build_router`] / [`crate::serve()`] need to stand up one deployment.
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
    /// Authored schedule dispatch and ticking. Development dispatch stays enabled.
    pub schedules_enabled: bool,
    /// Explicit outbound Queue consumer; None leaves dynamic occurrence intake disabled.
    pub schedule_pull: Option<crate::schedule_collections::SchedulePullConfig>,
    /// Maximum request body size in bytes (`RequestBodyLimitLayer`). eve's Nitro default is 2MiB
    /// for JSON bodies; upload-heavy routes (`upload_policy`) enforce their own ceiling on top.
    pub max_body_bytes: usize,
    /// Live handlers for the framework routes the eve channel dispatches to on the host's behalf
    /// (session callback, task input, connection callback, activity, workflow webhook). Empty by
    /// default: a route with no handler installed answers 500, matching the eve channel's own
    /// "requires internal channel dispatch context" message.
    pub framework_route_handlers: FrameworkRouteHandlers,
    /// Resolves outbound credentials for a remote subagent's proxied stream
    /// (`/eve/v1/session/:parentSessionId/subagents/:callId/:childSessionId/stream`). `None`
    /// leaves that route answering its own "internal dispatch context" error.
    pub remote_agent_stream_headers_resolver: Option<RemoteAgentStreamHeadersResolver>,
    /// How often the retention sweep runs; `None` disables it (useful for a fake-runtime test
    /// that never spawns a worker either). Only takes effect when [`Self::engine`] is set.
    pub sweeper_interval: Option<Duration>,
    pub sweeper_batch_limit: usize,
    /// The dev transport secret the `adam dev` host signs forwarded client addresses with
    /// (`EVE_DEV_WORKFLOW_TRANSPORT_SECRET`). A development host verifies it on every channel
    /// request to seed the local-dev request scope
    /// ([`adam_runtime::with_local_dev_request_scope`]); `None` means no address can verify.
    pub local_dev_transport_secret: Option<String>,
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
            schedules_enabled: !schedules_disabled_value(
                std::env::var(SCHEDULES_DISABLED_ENV).ok().as_deref(),
            ),
            schedule_pull: None,
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            framework_route_handlers: FrameworkRouteHandlers::default(),
            remote_agent_stream_headers_resolver: None,
            sweeper_interval: Some(DEFAULT_SWEEP_INTERVAL),
            sweeper_batch_limit: DEFAULT_SWEEP_BATCH_LIMIT,
            local_dev_transport_secret: None,
        }
    }

    pub fn with_engine(mut self, engine: Arc<Engine>) -> Self {
        self.engine = Some(engine);
        self
    }

    /// Enables authenticated polling against the exact configured collection provider.
    pub fn with_schedule_pull(
        mut self,
        config: crate::schedule_collections::SchedulePullConfig,
    ) -> Self {
        self.schedule_pull = Some(config);
        self
    }

    pub fn with_framework_route_handlers(mut self, handlers: FrameworkRouteHandlers) -> Self {
        self.framework_route_handlers = handlers;
        self
    }

    pub fn with_remote_agent_stream_headers_resolver(
        mut self,
        resolver: RemoteAgentStreamHeadersResolver,
    ) -> Self {
        self.remote_agent_stream_headers_resolver = Some(resolver);
        self
    }

    /// Overrides the retention-sweep cadence; `None` disables the sweeper entirely.
    pub fn with_sweeper_interval(mut self, interval: Option<Duration>) -> Self {
        self.sweeper_interval = interval;
        self
    }

    pub fn with_public_url(mut self, url: impl Into<String>) -> Self {
        self.public_url = Some(url.into());
        self
    }

    /// Suppresses authored schedules for a production replica, including manual cron requests.
    pub fn with_schedules_enabled(self, enabled: bool) -> Self {
        Self {
            schedules_enabled: enabled,
            ..self
        }
    }

    /// Development schedule dispatch intentionally ignores the production suppression switch.
    pub fn schedules_enabled(&self) -> bool {
        self.mode.is_development() || self.schedules_enabled
    }

    pub fn with_mode(mut self, mode: HostMode) -> Self {
        self.mode = mode;
        self
    }

    /// Sets [`Self::local_dev_transport_secret`].
    pub fn with_local_dev_transport_secret(mut self, secret: Option<String>) -> Self {
        self.local_dev_transport_secret = secret.filter(|secret| !secret.is_empty());
        self
    }

    pub fn development(mut self) -> Self {
        self.mode = HostMode::Development;
        self
    }
}
