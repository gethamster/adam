//! The resolver-driven lifecycle set installed for one session
//! (`execution/session/event-sink.ts`'s dispatch half plus `execution/node-step.ts`'s harness
//! hook wiring).
//!
//! [`SessionLifecycles`] owns everything the runtime knows about one resolved agent node's
//! dynamic resolvers and memories. It exposes two surfaces:
//!
//! - [`SessionLifecycles::observe`], the per-event dispatcher `adam-session`'s
//!   `SessionEventSinkExtensions` calls after an event is durably written;
//! - [`SessionLifecycles::install`], which fills in the four resolver-driven hooks on
//!   [`ToolLoopHarnessConfig`] (`resolve_step_dynamic_tools`, `dispatch_dynamic_model_event`,
//!   `dynamic_subagent_tools`, `on_compaction`).

use std::sync::Arc;

use adam_context::SharedContext;
use adam_definitions::context::CancelToken;
use adam_harness::error::{HarnessError, HarnessResult};
use adam_harness::types::{ResolveStepDynamicToolsInput, ToolLoopHarnessConfig};
use adam_memory::{MemoryInstrumentation, ResolvedMemoryDefinition as MemoryResolvedDefinition};
use adam_model::catalog::RuntimeModelCatalog;
use adam_model::resolve::EnvCredentials;
use adam_protocol::{ModelMessage, SessionStartedData, StreamEventBody};

use crate::BoxError;
use crate::bootstrap::{RuntimeTurnAgent, RuntimeTurnAgentModel};
use crate::compiled_agent_cache::CompiledRuntimeAgentBundle;
use crate::graph::ROOT_RUNTIME_AGENT_NODE_ID;
use crate::lifecycles::compaction::create_on_compaction_fn;
use crate::lifecycles::dynamic_connection_lifecycle::{
    BoundDynamicConnections, DynamicConnectionRegistry, bind_dynamic_connections,
};
use crate::lifecycles::dynamic_instruction_lifecycle::{
    EvaluateDynamicInstructionsInput, evaluate_dynamic_instructions,
};
use crate::lifecycles::dynamic_model_lifecycle::{
    EvaluateDynamicModelInput, evaluate_dynamic_model,
};
use crate::lifecycles::dynamic_skill_lifecycle::{
    EvaluateDynamicSkillsInput, evaluate_dynamic_skills,
};
use crate::lifecycles::dynamic_subagent_lifecycle::{
    EvaluateDynamicSubagentsInput, PreparedToolLoweringFn, create_dynamic_subagent_tools_fn,
    evaluate_dynamic_subagents,
};
use crate::lifecycles::dynamic_tool_lifecycle::{
    EvaluateDynamicToolsInput, RestoreDynamicToolsInput, evaluate_dynamic_tools,
    restore_dynamic_tools,
};
use crate::lifecycles::memory_event_lifecycle::{
    DispatchMemoryLifecycleEventInput, dispatch_memory_lifecycle_stream_event,
    to_memory_definitions, with_owned_context,
};
use crate::lifecycles::memory_tool_lifecycle::create_memory_tool_dynamic_resolver;
use crate::lifecycles::resolve_context::active_channel_kind;
use crate::model::RuntimeModelResolutionScope;
use crate::types::ResolvedDynamicToolResolver;

/// Inputs to [`SessionLifecycles::new`].
pub struct SessionLifecyclesInput {
    pub bundle: Arc<CompiledRuntimeAgentBundle>,
    /// The effective turn agent for this session (the bundle's node agent, or the one an
    /// effective-agent-config pass produced).
    pub turn_agent: RuntimeTurnAgent,
    pub catalog: Arc<dyn RuntimeModelCatalog>,
    /// Stable identity of the deployed code revision; drives the session-scoped refresh paths.
    pub runtime_revision: String,
    pub abort: Option<CancelToken>,
    /// The connection tier's registry; dynamic connection resolvers fail closed without it.
    pub connection_registry: Option<Arc<dyn DynamicConnectionRegistry>>,
    /// Lowers a prepared delegation tool onto a live harness tool.
    pub prepared_tool_lowering: Option<PreparedToolLoweringFn>,
    pub memory_instrumentation: Option<Arc<dyn MemoryInstrumentation>>,
}

/// Everything the runtime dispatches for one session's resolvers and memories.
pub struct SessionLifecycles {
    bundle: Arc<CompiledRuntimeAgentBundle>,
    turn_agent: RuntimeTurnAgent,
    catalog: Arc<dyn RuntimeModelCatalog>,
    runtime_revision: String,
    abort: Option<CancelToken>,
    connections: BoundDynamicConnections,
    prepared_tool_lowering: Option<PreparedToolLoweringFn>,
    memories: Vec<MemoryResolvedDefinition>,
    memory_instrumentation: Option<Arc<dyn MemoryInstrumentation>>,
    /// The agent's authored dynamic tool resolvers, plus one synthetic `turn.started` resolver
    /// per memory slot that advertises its provider's `tools()` (`createMemoryToolDynamicDefinition`
    /// in `context/memory-tools.ts`, compiled in eve as a `tools/<slot>.ts` module per memory
    /// definition — see `memory_tool_lifecycle`).
    dynamic_tool_resolvers: Vec<ResolvedDynamicToolResolver>,
}

impl std::fmt::Debug for SessionLifecycles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionLifecycles")
            .field("node_id", &self.node_id())
            .field("runtime_revision", &self.runtime_revision)
            .field("memories", &self.memories.len())
            .finish()
    }
}

impl SessionLifecycles {
    pub fn new(input: SessionLifecyclesInput) -> Self {
        let agent = input.bundle.resolved_agent();
        let connections = bind_dynamic_connections(
            agent.dynamic_connection_resolvers.clone(),
            input.connection_registry,
        )
        .with_connection_announcements(
            !super::connection_announcement::uses_legacy_connection_tools(
                &agent.dynamic_tool_resolvers,
            ),
        );
        let memories = to_memory_definitions(&agent.memories);
        let mut dynamic_tool_resolvers = agent.dynamic_tool_resolvers.clone();
        dynamic_tool_resolvers.extend(
            agent
                .memories
                .iter()
                .map(create_memory_tool_dynamic_resolver),
        );
        // Framework connection tools arrive as manifest dynamic resolvers. New artifacts use
        // the fixed pair in `tools/connection_tools`; legacy search callbacks remain replayable.
        SessionLifecycles {
            turn_agent: input.turn_agent,
            catalog: input.catalog,
            runtime_revision: input.runtime_revision,
            abort: input.abort,
            connections,
            prepared_tool_lowering: input.prepared_tool_lowering,
            memories,
            memory_instrumentation: input.memory_instrumentation,
            dynamic_tool_resolvers,
            bundle: input.bundle,
        }
    }

    pub fn node_id(&self) -> &str {
        self.bundle
            .node_id
            .as_deref()
            .unwrap_or(ROOT_RUNTIME_AGENT_NODE_ID)
    }

    fn app_root(&self) -> &str {
        &self.bundle.resolved_agent().metadata.app_root
    }

    fn model_scope(&self) -> RuntimeModelResolutionScope {
        RuntimeModelResolutionScope {
            module_map: self.bundle.module_map.clone(),
            node_id: self.bundle.node_id.clone(),
        }
    }

    fn dynamic_model(&self) -> Option<&crate::types::RuntimeDynamicModelReference> {
        match &self.turn_agent.model {
            RuntimeTurnAgentModel::Dynamic(reference) => Some(reference),
            _ => None,
        }
    }

    /// Dispatches the stream boundaries observed by authored memory providers. Ordinary dynamic
    /// definitions are evaluated separately by the harness's model-preparation callback.
    ///
    /// Returns the message history the memory lifecycle produced, which the caller hands to the
    /// harness in place of the messages it passed in.
    pub async fn observe(
        &self,
        ctx: &SharedContext,
        event: &StreamEventBody,
        messages: Option<&[ModelMessage]>,
    ) -> Result<Vec<ModelMessage>, BoxError> {
        let channel_kind = active_channel_kind(ctx);
        let abort = self.abort.clone().unwrap_or_default();
        // `with_owned_context` moves the shared container out for the dispatch, so any task on
        // another worker thread that reads the context in that window (a background tool call
        // resolving its executor while `action.*` events stream) sees an empty container. Only
        // take it when a memory dispatcher can actually run: eve's dispatcher returns the
        // messages untouched for every other event or when no memory is authored.
        let memory_event = matches!(
            event,
            StreamEventBody::TurnStarted(_)
                | StreamEventBody::CompactionRequested(_)
                | StreamEventBody::CompactionCompleted(_)
                | StreamEventBody::TurnCompleted(_)
        );
        let lifecycle_messages = if self.memories.is_empty() || !memory_event {
            messages.map(<[ModelMessage]>::to_vec).unwrap_or_default()
        } else {
            with_owned_context(ctx, |mut container| async {
                let outcome =
                    dispatch_memory_lifecycle_stream_event(DispatchMemoryLifecycleEventInput {
                        abort,
                        app_root: self.app_root(),
                        ctx: &mut container,
                        event,
                        memories: &self.memories,
                        messages,
                        node_id: self.node_id(),
                        channel_kind: channel_kind.clone(),
                        instrumentation: self.memory_instrumentation.as_deref(),
                    })
                    .await;
                (container, outcome)
            })
            .await?
        };

        Ok(lifecycle_messages)
    }

    /// Seeds the runtime-revision markers for a session that has not started yet, so the first
    /// resolution counts as up to date (`execution/session/turn-step.ts`, `!sessionStarted`).
    pub fn seed_runtime_revision(&self, ctx: &SharedContext) {
        crate::lifecycles::resolve_context::prepare_dynamic_revision(
            ctx,
            &self.runtime_revision,
            self.abort.clone(),
        );
    }

    /// Re-registers turn-scoped dynamic tool callbacks that a fresh process lost
    /// (`rebindMissingCompiledDynamicToolCallbacks`).
    pub async fn rebind_turn_dynamic_tool_callbacks(
        &self,
        ctx: &SharedContext,
        event: &StreamEventBody,
        messages: &[ModelMessage],
    ) -> Result<(), BoxError> {
        let _ = (event, messages);
        restore_dynamic_tools(RestoreDynamicToolsInput {
            ctx,
            resolvers: &self.dynamic_tool_resolvers,
        })
        .await
    }

    /// Refreshes session-scoped dynamic tools and subagents for the deployed code revision.
    /// Runs once per session resumption, before the first `session.started` fan-out.
    pub async fn refresh_for_runtime_revision(
        &self,
        ctx: &SharedContext,
        event: &SessionStartedData,
        messages: &[ModelMessage],
    ) -> Result<(), BoxError> {
        let _ = (event, messages);
        self.seed_runtime_revision(ctx);
        restore_dynamic_tools(RestoreDynamicToolsInput {
            ctx,
            resolvers: &self.dynamic_tool_resolvers,
        })
        .await
    }

    /// Replays the session/turn boundary so the connection registry holds the same dynamic
    /// connections it did before the last durable park.
    pub fn connections(&self) -> &BoundDynamicConnections {
        &self.connections
    }

    /// Fills in the resolver-driven hooks on a harness config.
    pub fn install(&self, config: &mut ToolLoopHarnessConfig) {
        config.agent_approval = self.bundle.node.approval.clone();
        config.session_usage_limit = self.bundle.node.session_usage_limit.clone();
        config.on_compaction = Some(create_on_compaction_fn());
        let connections = self.connections.clone();
        let dynamic_tool_resolvers = self.dynamic_tool_resolvers.clone();
        config.prepare_approval_turn = Some(Arc::new(move |ctx, _event| {
            let connections = connections.clone();
            let resolvers = dynamic_tool_resolvers.clone();
            Box::pin(async move {
                connections
                    .rehydrate(&ctx)
                    .await
                    .map_err(HarnessError::from_box)?;
                restore_dynamic_tools(RestoreDynamicToolsInput {
                    ctx: &ctx,
                    resolvers: &resolvers,
                })
                .await
                .map_err(HarnessError::from_box)
            })
        }));
        config.resolve_step_dynamic_tools = Some(self.resolve_step_dynamic_tools_fn());
        config.dispatch_dynamic_model_event = self.dispatch_dynamic_model_event_fn();
        config.prepare_dynamic_definitions = Some(self.prepare_dynamic_definitions_fn());
        config.dynamic_subagent_tools = self
            .prepared_tool_lowering
            .clone()
            .map(create_dynamic_subagent_tools_fn);
    }

    /// `resolveStepDynamicTools`: converts persisted step metadata before an approval policy
    /// reads it, resolving the step's dynamic tools once per step coordinate.
    pub fn resolve_step_dynamic_tools_fn(&self) -> adam_harness::types::ResolveStepDynamicToolsFn {
        let resolvers = self.dynamic_tool_resolvers.clone();
        Arc::new(move |input: ResolveStepDynamicToolsInput| {
            let resolvers = resolvers.clone();
            Box::pin(async move {
                restore_dynamic_tools(RestoreDynamicToolsInput {
                    ctx: &input.ctx,
                    resolvers: &resolvers,
                })
                .await
                .map_err(HarnessError::from_box)
            })
        })
    }

    pub fn dispatch_dynamic_model_event_fn(
        &self,
    ) -> Option<adam_harness::types::DispatchDynamicModelEventFn> {
        let dynamic_model = self.dynamic_model()?.clone();
        let scope = self.model_scope();
        let catalog = self.catalog.clone();
        let abort = self.abort.clone();
        let revision = self.runtime_revision.clone();
        Some(Arc::new(move |input| {
            let dynamic_model = dynamic_model.clone();
            let scope = scope.clone();
            let catalog = catalog.clone();
            let abort = abort.clone();
            let revision = revision.clone();
            Box::pin(async move {
                crate::lifecycles::resolve_context::prepare_dynamic_revision(
                    &input.ctx,
                    &revision,
                    abort.clone(),
                );
                evaluate_dynamic_model(EvaluateDynamicModelInput {
                    abort: abort.as_ref(),
                    ctx: &input.ctx,
                    dynamic_model: Some(&dynamic_model),
                    messages: &input.messages,
                    scope: &scope,
                    catalog: &*catalog,
                    channel_kind: active_channel_kind(&input.ctx),
                    mock_authored_models: EnvCredentials::from_env().mock_authored_models,
                })
                .await
            })
        }))
    }

    fn prepare_dynamic_definitions_fn(&self) -> adam_harness::types::PrepareDynamicDefinitionsFn {
        let connections = self.connections.clone();
        let subagents = self.bundle.subagent_registry().dynamic_resolvers.clone();
        let tools = self.dynamic_tool_resolvers.clone();
        let skills = self.bundle.resolved_agent().dynamic_skill_resolvers.clone();
        let instructions = self
            .bundle
            .resolved_agent()
            .dynamic_instructions_resolvers
            .clone();
        let catalog = self.catalog.clone();
        let revision = self.runtime_revision.clone();
        let abort = self.abort.clone();
        Arc::new(move |input| {
            let connections = connections.clone();
            let subagents = subagents.clone();
            let tools = tools.clone();
            let skills = skills.clone();
            let instructions = instructions.clone();
            let catalog = catalog.clone();
            let revision = revision.clone();
            let abort = abort.clone();
            Box::pin(async move {
                crate::lifecycles::resolve_context::prepare_dynamic_revision(
                    &input.ctx, &revision, abort,
                );
                let kind = active_channel_kind(&input.ctx);
                connections
                    .evaluate(&input.ctx, &input.messages, kind.clone())
                    .await
                    .map_err(HarnessError::from_box)?;
                evaluate_dynamic_subagents(EvaluateDynamicSubagentsInput {
                    ctx: &input.ctx,
                    catalog: &*catalog,
                    messages: &input.messages,
                    resolvers: &subagents,
                    channel_kind: kind.clone(),
                })
                .await
                .map_err(HarnessError::from_box)?;
                evaluate_dynamic_tools(EvaluateDynamicToolsInput {
                    ctx: &input.ctx,
                    resolvers: &tools,
                    step: &input.step,
                    messages: &input.messages,
                    channel_kind: kind.clone(),
                })
                .await
                .map_err(HarnessError::from_box)?;
                evaluate_dynamic_skills(EvaluateDynamicSkillsInput {
                    ctx: &input.ctx,
                    resolvers: &skills,
                    messages: &input.messages,
                    channel_kind: kind.clone(),
                })
                .await
                .map_err(HarnessError::from_box)?;
                evaluate_dynamic_instructions(EvaluateDynamicInstructionsInput {
                    ctx: &input.ctx,
                    resolvers: &instructions,
                    messages: &input.messages,
                    channel_kind: kind,
                })
                .await
                .map_err(HarnessError::from_box)?;
                Ok(())
            })
        })
    }

    /// The tool-loop hook set as a fresh config, for callers that build one from scratch.
    pub fn apply(&self, mut config: ToolLoopHarnessConfig) -> ToolLoopHarnessConfig {
        self.install(&mut config);
        config
    }
}

/// Result of [`SessionLifecycles::observe`] surfaced through a harness result type.
pub type ObserveResult = HarnessResult<Vec<ModelMessage>>;

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_send<T: Send>(_value: T) {}

    /// `adam-session`'s `SessionEventSinkExtensions::observe` boxes the dispatcher into a
    /// `BoxFuture`, which is `Send`; a lock held across an await here would fail that at the
    /// call site instead of in this crate, so it is pinned down as a compile-time check.
    #[test]
    fn the_per_event_dispatcher_is_send() {
        fn check(lifecycles: &SessionLifecycles, ctx: &SharedContext, event: &StreamEventBody) {
            assert_send(lifecycles.observe(ctx, event, None));
            assert_send(lifecycles.refresh_for_runtime_revision(
                ctx,
                &SessionStartedData {
                    invocation: None,
                    runtime: None,
                    trace: None,
                },
                &[],
            ));
            assert_send(lifecycles.rebind_turn_dynamic_tool_callbacks(ctx, event, &[]));
        }
        let _ = check;
    }
}
