//! Shared per-boot state every route handler reads from (`PreparedApplicationHost`, narrowed).

use std::sync::Arc;

use adam_channel::cross_channel_receive::{
    CrossChannelToFn, create_cross_channel_to_fn, to_cross_channel_targets,
};
use adam_channel::resolved::ResolvedChannelDefinition;
use adam_channel::session::{AttachSessionFn, SessionHandleMetadata, create_attach_session_fn};
use adam_compiler::manifest::{CompiledAgentManifest, CompiledChannelPreflightDefinition};
use adam_compiler::module_map::CompiledModuleMap;
use tokio_util::task::TaskTracker;

use crate::BoxError;
use crate::config::HostConfig;

/// Everything derived once from a resolved bundle and shared by every request.
pub struct AppState {
    pub config: HostConfig,
    pub manifest: Arc<CompiledAgentManifest>,
    /// The linked module map, needed only to load a `run`-handler schedule's function
    /// (`cron::load_dispatch_input`) — everything else the host serves comes straight off the
    /// already-resolved [`Self::all_channels`].
    pub module_map: Arc<CompiledModuleMap>,
    /// Every resolved channel route across the graph (root + workspace-mounted subagents),
    /// deduplicated by `sourceId:name` (`CompiledRuntimeAgentBundle::all_channels`).
    pub all_channels: Arc<Vec<ResolvedChannelDefinition>>,
    /// CORS preflight entries from the root manifest plus every statically compiled subagent
    /// node (`compiler/channel-route-plan.rs`'s `derive_preflights`, merged across nodes).
    pub preflight: Vec<CompiledChannelPreflightDefinition>,
    pub cross_channel_to: CrossChannelToFn,
    pub attach_session: AttachSessionFn,
    /// `waitUntil` background work, tracked so [`crate::drain`] can wait for it to finish.
    pub wait_until_tracker: TaskTracker,
    /// The unguessable `/eve/v1/cron/:token` path segment minted at boot
    /// (`createEveCronHandlerRoute`).
    pub cron_token: String,
    pub agent_name: String,
}

impl AppState {
    pub async fn build(config: HostConfig) -> Result<Arc<Self>, BoxError> {
        let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
            &config.artifacts_source,
            None,
        )
        .await?;
        let session = adam_runtime::runtime_session::get_active_runtime_session();
        let manifest =
            adam_runtime::loaders::load_compiled_manifest(&session, &config.artifacts_source)?;
        let all_channels = Arc::new(bundle.all_channels());
        let preflight = collect_preflight(&manifest);
        let cross_channel_to = create_cross_channel_to_fn(
            config.runtime.clone(),
            to_cross_channel_targets(&all_channels),
        );
        let attach_session =
            create_attach_session_fn(config.runtime.clone(), SessionHandleMetadata::default());
        let agent_name = manifest.config.name.clone();
        Ok(Arc::new(Self {
            config,
            manifest,
            module_map: bundle.module_map.clone(),
            all_channels,
            preflight,
            cross_channel_to,
            attach_session,
            wait_until_tracker: TaskTracker::new(),
            cron_token: adam_protocol::ulid::create_ulid(),
            agent_name,
        }))
    }
}

fn collect_preflight(manifest: &CompiledAgentManifest) -> Vec<CompiledChannelPreflightDefinition> {
    let mut preflight = manifest.channel_routes.preflight.clone();
    for subagent in &manifest.subagents {
        preflight.extend(
            subagent
                .resources()
                .channel_routes
                .preflight
                .iter()
                .cloned(),
        );
    }
    preflight
}
