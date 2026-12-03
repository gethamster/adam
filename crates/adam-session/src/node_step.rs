//! Building one harness step for a resolved runtime node (`execution/node-step.ts`).
//!
//! This is where the runtime's prepared tools become the harness's own tool map: authored inline
//! tools get an executor bound to the active context, workflow and background tools become
//! model-visible definitions whose execution the harness defers to a coordination batch, and
//! framework-native tools (`ask_question`, `task_cancel`) carry their handling only.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::BoxError;
use adam_definitions::context::CancelToken;
use adam_definitions::tool::{ToolDefinition, ToolExecution};
use adam_harness::execute_tool::{
    FrameworkAction, HarnessRuntimeActionDefinition, HarnessToolDefinition, PreparedDispatchTarget,
    ToolExecutionMode,
};
use adam_harness::types::{
    ApprovalWaitMessagePolicy, HarnessToolMap, InputTextPolicy, ResolveModelFn,
    ToolLoopHarnessConfig,
};
use adam_harness::{HarnessError, ToolLoopHarness};
use adam_model::resolve::{MODEL_RESOLVER_KEY, ModelResolver};
use adam_protocol::{RunMode, RuntimeIdentity, SessionCapabilities};
use adam_runtime::graph::ResolvedRuntimeAgentNode;
use adam_runtime::model::{RuntimeModelResolutionScope, resolve_runtime_model_reference};
use adam_runtime::skills::LOAD_SKILL_TOOL_NAME;
use adam_runtime::tool_registry::find_registered_runtime_tool;
use adam_runtime::turn::{PreparedRuntimeTool, PreparedRuntimeToolKind};
use adam_tools::tools::task_cancel::{
    TASK_CANCEL_DESCRIPTION, task_cancel_input_schema, task_views_output_schema,
};

use crate::compaction::preserve_framework_state_on_compaction;
use crate::error::SessionResult;

/// The framework tool whose call is answered by the human, never executed.
pub const ASK_QUESTION_TOOL_NAME: &str = "ask_question";

/// adam's own version, reported as `eveVersion` for wire compatibility.
pub const ADAM_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Inputs for building the harness step of one node.
pub struct CreateExecutionNodeStepInput {
    /// Effective source-bound policy; dynamic selections use the root policy.
    pub session_usage_limit: Option<adam_definitions::agent::SessionUsageLimit>,
    /// Runtime-owned distinction between a human message and delegated task text.
    pub input_text_policy: InputTextPolicy,
    /// Runtime-owned choice between steering and joining an existing approval wait.
    pub approval_wait_message_policy: ApprovalWaitMessagePolicy,
    pub steering: Option<CancelToken>,
    pub abort: Option<CancelToken>,
    pub capabilities: Option<SessionCapabilities>,
    /// Runs only a context clear and returns to the parked session.
    pub clear_only: bool,
    /// Runs only a forced context compaction and returns to the parked session.
    pub compact_only: bool,
    pub handle_event: Option<adam_harness::types::HandleEventFn>,
    pub history_projector: Option<adam_harness::history_view::HistoryViewProjector>,
    pub history_view: Option<adam_harness::history_view::PreparedHistoryView>,
    pub instrumentation: Option<Arc<dyn adam_harness::types::HarnessInstrumentation>>,
    pub mode: RunMode,
    pub model_resolver: Arc<dyn ModelResolver>,
    pub model_resolution_scope: RuntimeModelResolutionScope,
    pub node: Arc<ResolvedRuntimeAgentNode>,
    pub turn_agent: adam_runtime::bootstrap::RuntimeTurnAgent,
    pub tasks_enabled: Option<bool>,
    /// The runtime's resolver-driven lifecycles for this session. Installing them fills in the
    /// four resolver hooks on the harness config (`resolve_step_dynamic_tools`,
    /// `dispatch_dynamic_model_event`, `dynamic_subagent_tools`, `on_compaction`); a node with
    /// no dynamic resolvers behaves identically without them.
    pub lifecycles: Option<Arc<adam_runtime::lifecycles::SessionLifecycles>>,
}

/// Delegated sessions receive task text; only structured responses may answer their human prompts.
pub(crate) fn input_text_policy_from_context(
    ctx: &(impl adam_context::ContextReader + ?Sized),
) -> InputTextPolicy {
    use adam_context::ContextReaderExt;
    use adam_context::keys::{PARENT_SESSION_KEY, SESSION_CALLBACK_KEY};
    use adam_runtime::runtime_context_keys::CHANNEL_KEY;

    if ctx.has(&PARENT_SESSION_KEY)
        || ctx.has(&SESSION_CALLBACK_KEY)
        || ctx
            .get(&CHANNEL_KEY)
            .is_some_and(|channel| channel.kind == "subagent")
    {
        InputTextPolicy::DelegatedMessages
    } else {
        InputTextPolicy::HumanResponses
    }
}

/// Builds the tool-loop harness for one resolved runtime node.
pub fn create_execution_node_step(input: CreateExecutionNodeStepInput) -> ToolLoopHarness {
    let tools = create_node_harness_tools_unapproved(&input.node, &input.turn_agent);
    let mut config = ToolLoopHarnessConfig::new(
        input.mode,
        tools,
        create_runtime_model_resolver(input.model_resolver, input.model_resolution_scope),
    );
    if let Some(clock) = default_harness_clock() {
        config.clock = clock;
    }
    config.agent_approval = input.node.approval.clone();
    config.input_text_policy = input.input_text_policy;
    config.approval_wait_message_policy = input.approval_wait_message_policy;
    config.steering = input.steering;
    config.abort = input.abort;
    config.capabilities = input.capabilities;
    config.clear_only = input.clear_only;
    config.compact_only = input.compact_only;
    config.handle_event = input.handle_event;
    config.history_projector = input.history_projector;
    config.history_view = input.history_view;
    config.instrumentation = input.instrumentation;
    config.tasks_enabled = input.tasks_enabled;
    config.on_compaction = Some(Arc::new(|| Ok(preserve_framework_state_on_compaction())));
    config.runtime_identity = Some(build_runtime_identity(&input.node, &input.turn_agent));
    if let Some(lifecycles) = &input.lifecycles {
        lifecycles.install(&mut config);
    }
    config.session_usage_limit = input.session_usage_limit;
    ToolLoopHarness::new(config)
}

/// Builds the runtime identity stamped on `session.started`.
pub fn build_runtime_identity(
    node: &ResolvedRuntimeAgentNode,
    turn_agent: &adam_runtime::bootstrap::RuntimeTurnAgent,
) -> RuntimeIdentity {
    RuntimeIdentity {
        agent_id: turn_agent.id.clone(),
        agent_name: node.agent.config.as_ref().map(|config| config.name.clone()),
        eve_version: ADAM_VERSION.to_string(),
        build: None,
    }
}

/// Resolves the harness-visible tool map from the node's registries.
pub fn create_node_harness_tools(
    node: &ResolvedRuntimeAgentNode,
    turn_agent: &adam_runtime::bootstrap::RuntimeTurnAgent,
) -> HarnessToolMap {
    adam_harness::agent_approval::with_agent_approval_on_tools(
        create_node_harness_tools_unapproved(node, turn_agent),
        node.approval.as_ref(),
    )
}

fn create_node_harness_tools_unapproved(
    node: &ResolvedRuntimeAgentNode,
    turn_agent: &adam_runtime::bootstrap::RuntimeTurnAgent,
) -> HarnessToolMap {
    let mut tools: HarnessToolMap = BTreeMap::new();
    for prepared in &turn_agent.tools {
        if let Some(definition) = resolve_harness_tool_definition(node, prepared) {
            tools.insert(prepared.name.clone(), definition);
        }
    }
    tools
}

fn resolve_harness_tool_definition(
    node: &ResolvedRuntimeAgentNode,
    prepared: &PreparedRuntimeTool,
) -> Option<HarnessToolDefinition> {
    let mut definition = resolve_harness_tool_definition_body(node, prepared)?;
    // `createWorkflowToolHarnessDefinition`: a background workflow-backed tool (a subagent or
    // remote delegation, an authored background tool) carries the placeholder executor the
    // harness requires to admit its call to the coordination batch.
    adam_harness::background_tools::ensure_workflow_tool_background_execute(&mut definition);
    Some(definition)
}

fn resolve_harness_tool_definition_body(
    node: &ResolvedRuntimeAgentNode,
    prepared: &PreparedRuntimeTool,
) -> Option<HarnessToolDefinition> {
    let registered = find_registered_runtime_tool(&node.tool_registry, &prepared.name);
    let mut definition = HarnessToolDefinition::new(
        prepared.name.clone(),
        prepared.description.clone(),
        prepared.input_schema.clone().unwrap_or_default(),
    );
    definition.output_schema = prepared.output_schema.clone();
    definition.available_in_subagents = prepared.available_in_subagents;
    definition.behavior = prepared.behavior.clone();
    definition.node_id = prepared.node_id.clone();
    definition.root_only = prepared.root_only;
    if apply_task_control_definition(&mut definition, prepared) {
        return Some(definition);
    }
    if let Some(task) = &prepared.task {
        definition.workflow_id = Some(task.workflow_id.clone());
        definition.node_id = task.node_id.clone().or(definition.node_id);
    }
    if prepared.execution.is_some() {
        definition.execution = Some(ToolExecutionMode::Background);
    }

    // A delegation entry (subagent/remote) is model-visible but never executed inline: the
    // harness turns it into a dispatch request the session's coordination step performs.
    if matches!(
        prepared.kind,
        PreparedRuntimeToolKind::Subagent | PreparedRuntimeToolKind::Remote
    ) {
        return Some(definition);
    }

    let Some(registered) = registered else {
        if prepared.task.is_some() {
            // Declared as a workflow task but absent from the registry: the durable run still
            // resolves its body by workflow id, so the entry stays model-visible.
            return Some(definition);
        }
        tracing::warn!(
            tool_name = %prepared.name,
            node_id = %node.node_id,
            "declared tool is not registered — omitting from toolset"
        );
        return None;
    };

    let Some(authored) = registered.definition.definition.as_ref() else {
        return Some(definition);
    };
    definition.description = authored.description.clone();
    definition.input_schema = authored.input_schema.clone();
    definition.output_schema = authored.output_schema.clone().or(definition.output_schema);
    definition.approval = authored.approval.clone();
    definition.approval_target = authored.approval_target;
    definition.label = authored
        .label
        .clone()
        .or_else(|| default_tool_label(prepared));
    definition.available_in_subagents = authored
        .available_in_subagents
        .or(definition.available_in_subagents);
    if let Some(approval_key) = authored.approval_key.clone() {
        definition.approval_key = Some(Arc::new(move |input| {
            Ok(approval_key(&adam_protocol::JsonValue::Object(
                input.clone(),
            )))
        }));
    }
    if let Some(to_model_output) = authored.to_model_output.clone() {
        definition.to_model_output = Some(Arc::new(move |value| {
            let to_model_output = to_model_output.clone();
            Box::pin(async move {
                let output = to_model_output(value).await.map_err(BoxError::from)?;
                serde_json::to_value(output).map_err(BoxError::from)
            })
        }));
    }
    if registered.definition.name == LOAD_SKILL_TOOL_NAME {
        definition.framework_action = Some(FrameworkAction::LoadSkill);
    }
    if authored.execution.is_background() {
        definition.execution = Some(ToolExecutionMode::Background);
    }
    if let Some(workflow_id) = authored.execution.workflow_id() {
        definition.workflow_id = Some(workflow_id.to_string());
    }
    // `createWorkflowProgramExecuteInput` (`runtime/resolve-tool.ts`): the generated-program
    // tool's durable body input is the definition's own `{ js, maxSubagents }`, so the authored
    // per-agent budget — not the registered body's default — bounds the run.
    if let Some(workflow_program) = authored.workflow_program {
        definition.execute_input = Some(Arc::new(move |input| {
            serde_json::json!({
                "js": input.get("js").cloned().unwrap_or(adam_protocol::JsonValue::Null),
                "maxSubagents": workflow_program.max_subagents,
            })
        }));
    }
    definition.execute = resolve_authored_execute(authored, &registered.definition.name);
    Some(definition)
}

/// `createRegisteredHarnessToolDefinition`: a framework-owned `web_search` tool with no authored
/// label defaults to the provider-managed activity label, the same one `emission.rs` renders for
/// a provider-executed call. An authored override (an `application`-owned tool, or a `label` the
/// authored definition set explicitly) always wins.
fn default_tool_label(prepared: &PreparedRuntimeTool) -> Option<adam_definitions::tool::ToolLabel> {
    if prepared.name != adam_model::web_search::WEB_SEARCH_TOOL_NAME {
        return None;
    }
    if !matches!(
        prepared.owner,
        Some(adam_compiler::source_graph::AgentSourceOwner::Framework { .. })
    ) {
        return None;
    }
    Some(adam_definitions::tool::ToolLabel {
        start: Some(Arc::new(
            adam_model::web_search::resolve_web_search_activity_label,
        )),
        delta: None,
        complete: None,
    })
}

/// `createRegisteredHarnessToolDefinition` swaps a framework task control for
/// `createTaskToolHarnessDefinitions()`'s entry (`execution/tools/tasks.ts`), keeping only the
/// compiled behavior: no executor, and `runtimeAction: { kind: "task-control" }`, which is what
/// makes the harness defer the call to the owning session's coordination batch instead of
/// leaving it unanswered. Returns whether `prepared` was a task control.
fn apply_task_control_definition(
    definition: &mut HarnessToolDefinition,
    prepared: &PreparedRuntimeTool,
) -> bool {
    if !matches!(
        prepared.dispatch_target(),
        Some(PreparedDispatchTarget::TaskCancel | PreparedDispatchTarget::TaskWait)
    ) {
        return false;
    }
    if matches!(
        prepared.dispatch_target(),
        Some(PreparedDispatchTarget::TaskWait)
    ) {
        definition.description = adam_tools::tools::task_wait::TASK_WAIT_DESCRIPTION.to_string();
        definition.input_schema = adam_tools::tools::task_wait::task_wait_input_schema();
        definition.output_schema = Some(
            serde_json::json!({"type":"string"})
                .as_object()
                .unwrap()
                .clone(),
        );
    } else {
        definition.description = TASK_CANCEL_DESCRIPTION.to_string();
        definition.input_schema = task_cancel_input_schema();
        definition.output_schema = Some(task_views_output_schema());
    }
    definition.runtime_action = Some(HarnessRuntimeActionDefinition::TaskControl);
    definition.execute = None;
    true
}

/// Selects the harness-facing `execute` for one authored tool.
///
/// Inline tools run in the step with a context bound to the active scope. Durable tools
/// (workflow/background) and framework-native tools have no inline executor: the harness routes
/// them through a coordination batch or answers them from the session itself.
fn resolve_authored_execute(
    authored: &Arc<ToolDefinition>,
    name: &str,
) -> Option<adam_harness::execute_tool::HarnessExecuteFn> {
    if name == ASK_QUESTION_TOOL_NAME {
        return None;
    }
    let execute = match &authored.execution {
        ToolExecution::Inline(execute) | ToolExecution::BackgroundInline(execute) => {
            execute.clone()
        }
        ToolExecution::Workflow { .. }
        | ToolExecution::Background { .. }
        | ToolExecution::Native => return None,
    };
    // Source-backed tools get a token-aware context whose providers use tool-qualified auth
    // scopes (`createToolExecuteWithAuth({ execute, scope: def.name })`).
    Some(adam_harness::tool_auth::create_tool_execute_with_auth(
        name, execute,
    ))
}

fn create_runtime_model_resolver(
    resolver: Arc<dyn ModelResolver>,
    scope: RuntimeModelResolutionScope,
) -> ResolveModelFn {
    Arc::new(move |reference, instance| {
        let resolver = resolver.clone();
        let scope = scope.clone();
        Box::pin(async move {
            match instance {
                Some(instance) => resolver
                    .resolve(&reference, Some(&instance))
                    .await
                    .map_err(|error| HarnessError::message(error.to_string())),
                None => resolve_runtime_model_reference(&*resolver, &reference, Some(&scope))
                    .await
                    .map_err(HarnessError::from_box),
            }
        })
    })
}

static DEFAULT_MODEL_CATALOG: std::sync::RwLock<
    Option<Arc<dyn adam_model::catalog::RuntimeModelCatalog>>,
> = std::sync::RwLock::new(None);

/// Installs the process-wide model catalog the dynamic-model lifecycle consults for
/// context-window metadata. Like the resolver, it cannot cross a durable boundary, so the host
/// installs one at boot.
pub fn install_default_model_catalog(catalog: Arc<dyn adam_model::catalog::RuntimeModelCatalog>) {
    *DEFAULT_MODEL_CATALOG
        .write()
        .unwrap_or_else(|error| error.into_inner()) = Some(catalog);
}

/// The installed process-wide model catalog, if any.
pub fn default_model_catalog() -> Option<Arc<dyn adam_model::catalog::RuntimeModelCatalog>> {
    DEFAULT_MODEL_CATALOG
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

static DEFAULT_HARNESS_CLOCK: std::sync::RwLock<Option<Arc<dyn adam_harness::HarnessClock>>> =
    std::sync::RwLock::new(None);

/// Installs the process-wide clock every session step's harness waits on (its pauses between
/// reissues of a failed model call, approval deadlines). Without one, steps use the system clock.
pub fn install_default_harness_clock(clock: Arc<dyn adam_harness::HarnessClock>) {
    *DEFAULT_HARNESS_CLOCK
        .write()
        .unwrap_or_else(|error| error.into_inner()) = Some(clock);
}

fn default_harness_clock() -> Option<Arc<dyn adam_harness::HarnessClock>> {
    DEFAULT_HARNESS_CLOCK
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

static DEFAULT_MODEL_RESOLVER: std::sync::RwLock<Option<Arc<dyn ModelResolver>>> =
    std::sync::RwLock::new(None);

/// Installs the process-wide model resolver.
///
/// The context key is transient (a resolver cannot cross a durable boundary), so a step that
/// rehydrates a session finds no resolver on its context. The host installs one here at boot and
/// every step resolves through it.
pub fn install_default_model_resolver(resolver: Arc<dyn ModelResolver>) {
    *DEFAULT_MODEL_RESOLVER
        .write()
        .unwrap_or_else(|error| error.into_inner()) = Some(resolver);
}

/// The installed process-wide model resolver, if any.
pub fn default_model_resolver() -> Option<Arc<dyn ModelResolver>> {
    DEFAULT_MODEL_RESOLVER
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

/// Reads the model resolver for one step: the one bound on the context, else the process-wide
/// default.
pub fn model_resolver_from_context(
    ctx: &(impl adam_context::ContextReader + ?Sized),
) -> SessionResult<Arc<dyn ModelResolver>> {
    use adam_context::ContextReaderExt;
    ctx.get(&MODEL_RESOLVER_KEY)
        .cloned()
        .or_else(default_model_resolver)
        .ok_or_else(|| {
            crate::error::SessionError::message(
                "No model resolver is installed on this runtime; call install_default_model_resolver() before a session runs.",
            )
        })
}

static DEFAULT_PREPARED_TOOL_LOWERING: std::sync::RwLock<
    Option<adam_runtime::lifecycles::dynamic_subagent_lifecycle::PreparedToolLoweringFn>,
> = std::sync::RwLock::new(None);

/// Installs the process-wide lowering from a prepared delegation tool onto a live harness tool
/// definition (the subagent tier's seam — see
/// [`SessionLifecyclesInput::prepared_tool_lowering`](adam_runtime::lifecycles::session_lifecycles::SessionLifecyclesInput::prepared_tool_lowering)).
/// Like the model
/// resolver, this cannot cross a durable boundary, so the host installs it once at boot and
/// every turn step reads the process-wide default.
pub fn install_default_prepared_tool_lowering(
    lowering: adam_runtime::lifecycles::dynamic_subagent_lifecycle::PreparedToolLoweringFn,
) {
    *DEFAULT_PREPARED_TOOL_LOWERING
        .write()
        .unwrap_or_else(|error| error.into_inner()) = Some(lowering);
}

/// The installed process-wide prepared-tool lowering, if any (a deployment with no subagent tier
/// installed has none, and a delegation tool then behaves as if it were never resolved).
pub fn default_prepared_tool_lowering()
-> Option<adam_runtime::lifecycles::dynamic_subagent_lifecycle::PreparedToolLoweringFn> {
    DEFAULT_PREPARED_TOOL_LOWERING
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

/// The deployment environment label stamped on instrumentation spans (`eve.environment`).
///
/// Mirrors `internal/application/dev-environment.ts`: an `adam dev` worker is `development`, a
/// deployment reports whatever `ADAM_ENV`/`VERCEL_ENV` says, and anything else is `production`.
pub fn instrumentation_environment() -> &'static str {
    fn flag_set(name: &str) -> bool {
        std::env::var(name).is_ok_and(|value| value == "1")
    }
    if flag_set("EVE_DEV") || flag_set("ADAM_DEV") {
        return "development";
    }
    match std::env::var("ADAM_ENV")
        .ok()
        .or_else(|| std::env::var("VERCEL_ENV").ok())
        .as_deref()
    {
        Some("development") => "development",
        Some("preview") => "preview",
        _ => "production",
    }
}

#[cfg(test)]
mod tests {
    //! Ports `execution/node-step.test.ts`. Every case has a direct adam equivalent; none are
    //! JS/npm/Vercel-only, so none are marked "adapted".
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use adam_compiler::manifest::{
        BackgroundExecution, CompiledAgentCompactionDefinition, CompiledAgentDefinition,
        CompiledSandboxDefinition, CompiledToolDefinition, CreateCompiledAgentResourcesInput,
        create_compiled_agent_manifest,
    };
    use adam_compiler::source_graph::{
        AgentSourceBacking, AgentSourceOwner, CompiledModuleBinding, CompiledModuleUsage,
    };
    use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, STATIC_MODEL_REFERENCE_KEY};
    use adam_context::{ContextContainer, scoped, share};
    use adam_definitions::BoxFuture;
    use adam_definitions::approval::{Approval, ApprovalContext, ApprovalStatus};
    use adam_definitions::durable_callbacks::{
        LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
    };
    use adam_definitions::dynamic::DynamicDefinition;
    use adam_definitions::source_ref::ModuleSourceRef;
    use adam_definitions::tool::{DynamicToolResult, ToolDefinition, ToolOutcome};
    use adam_harness::types::{
        CompactionConfig, HarnessSession, SessionAgent, StepInput, StepNext,
    };
    use adam_model::mock::MockModel;
    use adam_model::resolve::ModelResolver;
    use adam_model::web_search::WEB_SEARCH_TOOL_NAME;
    use adam_model::{ModelResult, SharedModel};
    use adam_protocol::{
        AttributedInputResponse, InputResponse, JsonObject, JsonValue, RunMode, SessionAuthContext,
        UserContent,
    };
    use adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID;
    use adam_runtime::runtime_context_keys::CompiledBundle;
    use adam_runtime::tool_registry::create_runtime_tool_registry;
    use adam_runtime::types::{ResolvedDynamicToolResolver, ResolvedToolDefinition};
    use adam_runtime::workflow_reference::subagent_tool_execute_workflow_id;
    use adam_tools::AGENT_TOOL_NAME;
    use adam_tools::tools::task_cancel::TASK_CANCEL_TOOL_NAME;
    use parking_lot::Mutex;
    use serde_json::json;

    fn prepared(handling: serde_json::Value) -> PreparedRuntimeTool {
        serde_json::from_value(json!({
            "kind": "authored-tool",
            "name": TASK_CANCEL_TOOL_NAME,
            "description": "",
            "inputSchema": null,
            "behavior": { "availability": ["root-session"], "handling": handling },
            "logicalPath": "tools/task_cancel",
            "sourceId": "framework:tools/task_cancel",
        }))
        .unwrap()
    }

    #[test]
    fn a_framework_task_control_becomes_a_task_control_runtime_action() {
        let prepared = prepared(json!({ "kind": "dispatch", "target": { "kind": "task-cancel" } }));
        let mut definition =
            HarnessToolDefinition::new(TASK_CANCEL_TOOL_NAME, "", Default::default());
        assert!(apply_task_control_definition(&mut definition, &prepared));
        assert_eq!(
            definition.runtime_action,
            Some(HarnessRuntimeActionDefinition::TaskControl)
        );
        assert_eq!(definition.description, TASK_CANCEL_DESCRIPTION);
        assert_eq!(definition.input_schema, task_cancel_input_schema());
        assert!(definition.execute.is_none());
    }

    #[test]
    fn other_dispatch_targets_are_left_alone() {
        let prepared = prepared(json!({
            "kind": "dispatch",
            "target": { "kind": "workflow-tool-call", "workflowId": "wf" },
        }));
        let mut definition = HarnessToolDefinition::new("other", "", Default::default());
        assert!(!apply_task_control_definition(&mut definition, &prepared));
        assert_eq!(definition.runtime_action, None);
    }

    // -------------------------------------------------------------------------------------------
    // `describe("createNodeHarnessTools")` / `describe("createExecutionNodeStep")` fixtures
    // (eve's `createNodeWithSourceOwnedTools`, `createTestNode`, `createNoopRuntime`).
    // -------------------------------------------------------------------------------------------

    /// A minimal compiled bundle for one node with no declared tools, built through the real
    /// compiler like `adam-session/tests/session_turn_step.rs`'s `test_agent_bundle`, so the node
    /// carries a real sandbox registry, hook registry and agent shape. Each test swaps in its own
    /// tools/resolvers on top of this base.
    async fn base_bundle() -> CompiledBundle {
        static BUNDLE: tokio::sync::OnceCell<CompiledBundle> = tokio::sync::OnceCell::const_new();
        BUNDLE.get_or_init(build_base_bundle).await.clone()
    }

    async fn build_base_bundle() -> CompiledBundle {
        let config = CompiledAgentDefinition {
            has_approval: false,
            build: None,
            compaction: CompiledAgentCompactionDefinition::default(),
            default_tools: Some(false),
            description: None,
            experimental: None,
            name: "test-agent".into(),
            output_schema: None,
            reasoning: None,
            limits: None,
            source: adam_definitions::source_ref::ModuleSourceRef::new("agent", "agent.rs"),
            tool: None,
            model: Some(adam_compiler::manifest::CompiledRuntimeModelReference {
                id: "test-model".into(),
                routing: adam_definitions::agent::ModelRouting::Gateway {
                    target: "test".into(),
                    byok: None,
                },
                context_window_tokens: None,
                max_output_tokens: None,
                provider_options: None,
                prompt_cache_ttl: None,
                source: None,
            }),
            dynamic_model: None,
        };
        let binding = |logical_path: &str, runtime_entry: bool| CompiledModuleBinding {
            backing: AgentSourceBacking::Programmatic {
                dependencies: None,
                module_id: logical_path.into(),
                parameters: None,
                registry_id: "tests".into(),
                revision: "1".into(),
                semantic_revision: None,
            },
            logical_path: logical_path.into(),
            owner: AgentSourceOwner::Application,
            usage: CompiledModuleUsage {
                compile: true,
                runtime_entry,
            },
        };
        let mut bindings = indexmap::IndexMap::new();
        bindings.insert("agent".to_string(), binding("agent.rs", false));
        bindings.insert("sandbox".to_string(), binding("sandbox.rs", true));
        let manifest = create_compiled_agent_manifest(
            CreateCompiledAgentResourcesInput {
                agent_root: "/app/agent".into(),
                app_root: "/app".into(),
                bindings,
                sandbox: Some(CompiledSandboxDefinition {
                    backend_name: None,
                    description: None,
                    inherits_parent: None,
                    export_name: None,
                    logical_path: "sandbox.rs".into(),
                    revalidation_key: None,
                    source_hash: "test".into(),
                    source_id: "sandbox".into(),
                    source_kind: Default::default(),
                }),
                ..Default::default()
            },
            config,
            Vec::new(),
        )
        .expect("manifest");
        let mut modules = indexmap::IndexMap::new();
        modules.insert(
            "sandbox".to_string(),
            adam_compiler::namespace::ModuleNamespace::default_export(
                adam_definitions::Export::Sandbox(Arc::new(
                    adam_definitions::sandbox::SandboxDefinition::Own(
                        adam_definitions::sandbox::OwnSandboxDefinition {
                            backend: None,
                            description: None,
                            on_session: None,
                            bootstrap: None,
                            revalidation_key: None,
                        },
                    ),
                )),
            ),
        );
        let mut nodes = indexmap::IndexMap::new();
        nodes.insert(
            adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
            adam_compiler::module_map::CompiledModuleNodeScope { modules },
        );
        adam_runtime::runtime_session::install_bundled_compiled_artifacts(
            adam_runtime::runtime_session::BundledCompiledArtifacts {
                manifest: Arc::new(manifest),
                metadata: None,
                module_map: Arc::new(adam_compiler::module_map::CompiledModuleMap { nodes }),
            },
        );
        adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
            &adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource::Bundled,
            None,
        )
        .await
        .expect("the bundled agent resolves")
    }

    /// `base`'s node with its tool registry, turn-agent tools and dynamic tool resolvers
    /// replaced (eve's `createNodeWithSourceOwnedTools`).
    fn node_with_tools(
        base: &ResolvedRuntimeAgentNode,
        tools: Vec<ResolvedToolDefinition>,
        extra_turn_tools: Vec<PreparedRuntimeTool>,
        dynamic_tool_resolvers: Vec<ResolvedDynamicToolResolver>,
    ) -> Arc<ResolvedRuntimeAgentNode> {
        let tool_registry =
            create_runtime_tool_registry(&tools, Some(ROOT_RUNTIME_AGENT_NODE_ID), &[])
                .expect("tool registry builds");
        let mut prepared_tools = tool_registry.prepared_tools.clone();
        prepared_tools.extend(extra_turn_tools);
        let mut turn_agent = base.turn_agent.read().clone();
        turn_agent.tools = prepared_tools;
        let mut agent = base.agent.clone();
        agent.dynamic_tool_resolvers = dynamic_tool_resolvers;
        Arc::new(ResolvedRuntimeAgentNode {
            session_usage_limit: base.session_usage_limit.clone(),
            approval: None,
            agent,
            channels: base.channels.clone(),
            hook_registry: base.hook_registry.clone(),
            node_id: base.node_id.clone(),
            sandbox_registry: parking_lot::RwLock::new(base.sandbox_registry.read().clone()),
            source_id: base.source_id.clone(),
            subagent_registry: base.subagent_registry.clone(),
            tool_registry,
            turn_agent: parking_lot::RwLock::new(turn_agent),
        })
    }

    /// A bundle with `node` substituted as both the active node and the graph root (eve's
    /// `bundle: { nodeId, resolvedAgent, subagentRegistry } as never`).
    fn bundle_with_node(
        base: &CompiledBundle,
        node: Arc<ResolvedRuntimeAgentNode>,
    ) -> CompiledBundle {
        let mut graph = base.graph.clone();
        if graph.root.node_id == node.node_id {
            graph.root = Arc::clone(&node);
        }
        if let Some(entry) = graph.nodes_by_node_id.get_mut(&node.node_id) {
            *entry = Arc::clone(&node);
        }
        Arc::new(
            adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle {
                adapter_registry: base.adapter_registry.clone(),
                compiled_artifacts_source: base.compiled_artifacts_source.clone(),
                graph,
                module_map: base.module_map.clone(),
                node_id: base.node_id.clone(),
                node,
            },
        )
    }

    /// A synthetic authored tool: `application`-owned unless `owner` overrides it, with an
    /// `execute` that returns `"<name>-sentinel"`. Mirrors eve's generic per-name tool spec in
    /// `createNodeWithSourceOwnedTools` (used for every name but the framework `agent`/task-tool
    /// cases, which reuse adam's real framework tool definitions below).
    fn owned_tool_definition(
        name: &str,
        owner: Option<AgentSourceOwner>,
    ) -> ResolvedToolDefinition {
        let owner = owner.unwrap_or(AgentSourceOwner::Application);
        let logical_path = format!("tools/{name}.rs");
        let source_id = format!("test:tools/{name}");
        let description = format!("{name} programmatic tool.");
        let sentinel = format!("{name}-sentinel");
        let definition = Arc::new(ToolDefinition::new(
            description.clone(),
            JsonObject::new(),
            Arc::new(move |_input, _ctx| {
                let sentinel = sentinel.clone();
                Box::pin(async move { Ok(ToolOutcome::Value(json!(sentinel))) })
            }),
        ));
        let compiled = CompiledToolDefinition {
            available_in_subagents: None,
            behavior: None,
            description: description.clone(),
            execution: None,
            export_name: None,
            has_execute: true,
            has_model_output_projection: false,
            input_schema: None,
            logical_path: logical_path.clone(),
            name: name.to_string(),
            output_schema: None,
            requires_approval: false,
            source_id: source_id.clone(),
            workflow_program: None,
            web_search_layout: false,
        };
        ResolvedToolDefinition {
            name: name.to_string(),
            description,
            definition: Some(definition),
            compiled: Arc::new(compiled),
            owner,
            source: ModuleSourceRef::new(source_id, logical_path),
        }
    }

    /// Wraps one of adam's real framework `ToolDefinition` builders (`task_cancel()`, `agent()`)
    /// as a registered tool, the way the compiler would.
    fn framework_tool_definition(name: &str, definition: ToolDefinition) -> ResolvedToolDefinition {
        let logical_path = format!("tools/{name}.rs");
        let source_id = format!("framework:tools/{name}");
        let execution = definition
            .execution
            .is_background()
            .then_some(BackgroundExecution);
        let compiled = CompiledToolDefinition {
            available_in_subagents: definition.available_in_subagents,
            behavior: definition.behavior.clone(),
            description: definition.description.clone(),
            execution,
            export_name: None,
            has_execute: definition.execution.has_execute(),
            has_model_output_projection: definition.to_model_output.is_some(),
            input_schema: Some(definition.input_schema.clone()),
            logical_path: logical_path.clone(),
            name: name.to_string(),
            output_schema: definition.output_schema.clone(),
            requires_approval: definition.approval.is_some(),
            source_id: source_id.clone(),
            workflow_program: definition.workflow_program,
            web_search_layout: false,
        };
        ResolvedToolDefinition {
            name: name.to_string(),
            description: definition.description.clone(),
            definition: Some(Arc::new(definition)),
            compiled: Arc::new(compiled),
            owner: AgentSourceOwner::framework("test"),
            source: ModuleSourceRef::new(source_id, logical_path),
        }
    }

    /// A model-visible delegation tool (subagent/remote), matching eve's
    /// `createPreparedRuntimeSubagentTool` fixtures directly as JSON, the way this file's
    /// existing `prepared()` helper already builds `PreparedRuntimeTool` values.
    fn delegation_tool(kind: &str, name: &str, node_id: &str) -> PreparedRuntimeTool {
        serde_json::from_value(json!({
            "kind": kind,
            "name": name,
            "description": format!("Delegate to {name}."),
            "inputSchema": null,
            "execution": "background",
            "logicalPath": format!("subagents/{name}"),
            "sourceId": format!("subagents/{name}"),
            "nodeId": node_id,
            "task": { "workflowId": subagent_tool_execute_workflow_id() },
        }))
        .unwrap()
    }

    // --- describe("createNodeHarnessTools") -----------------------------------------------------

    #[tokio::test]
    async fn adds_the_framework_label_start_callback_to_provider_managed_web_search() {
        let base = base_bundle().await;
        let node = node_with_tools(
            &base.node,
            vec![owned_tool_definition(
                WEB_SEARCH_TOOL_NAME,
                Some(AgentSourceOwner::framework("test")),
            )],
            vec![],
            vec![],
        );
        let tools = create_node_harness_tools(&node, &node.turn_agent());
        let label = tools
            .get(WEB_SEARCH_TOOL_NAME)
            .and_then(|definition| definition.label.as_ref())
            .and_then(|label| label.start.clone())
            .expect("web_search gets a default start label");
        assert_eq!(
            label(&json!({ "query": "Slack plan blocks" })),
            "Search Slack plan blocks"
        );
    }

    #[tokio::test]
    async fn does_not_add_the_framework_label_to_an_authored_web_search_override() {
        let base = base_bundle().await;
        let node = node_with_tools(
            &base.node,
            vec![owned_tool_definition(
                WEB_SEARCH_TOOL_NAME,
                Some(AgentSourceOwner::Application),
            )],
            vec![],
            vec![],
        );
        let tools = create_node_harness_tools(&node, &node.turn_agent());
        assert!(
            tools
                .get(WEB_SEARCH_TOOL_NAME)
                .and_then(|definition| definition.label.as_ref())
                .and_then(|label| label.start.as_ref())
                .is_none()
        );
    }

    #[tokio::test]
    async fn lowers_the_compiled_framework_agent_tool_as_a_background_tool() {
        let base = base_bundle().await;
        let node = node_with_tools(
            &base.node,
            vec![framework_tool_definition(
                AGENT_TOOL_NAME,
                adam_tools::tools::agent::agent(),
            )],
            vec![],
            vec![],
        );
        let tools = create_node_harness_tools(&node, &node.turn_agent());
        let agent_tool = tools.get(AGENT_TOOL_NAME).expect("agent tool present");
        for substring in [
            "split a large task into independent pieces",
            "multiple `agent` calls in one response",
            "run a small fixed set in parallel",
            "include essential context",
            "non-overlapping scopes",
        ] {
            assert!(
                agent_tool.description.contains(substring),
                "missing {substring:?} in {:?}",
                agent_tool.description
            );
        }
        assert!(!agent_tool.description.contains("eve"));
        assert_eq!(agent_tool.execution, Some(ToolExecutionMode::Background));
        assert!(agent_tool.runtime_action.is_none());
        assert!(agent_tool.execute.is_some());
    }

    #[tokio::test]
    async fn keeps_an_authored_agent_tool_separate_from_self_delegation() {
        let base = base_bundle().await;
        let node = node_with_tools(
            &base.node,
            vec![owned_tool_definition(
                AGENT_TOOL_NAME,
                Some(AgentSourceOwner::Application),
            )],
            vec![],
            vec![],
        );
        let tools = create_node_harness_tools(&node, &node.turn_agent());
        let agent_tool = tools.get(AGENT_TOOL_NAME).expect("agent tool present");
        assert!(agent_tool.available_in_subagents.is_none());
        assert!(agent_tool.execution.is_none());
        assert!(agent_tool.root_only.is_none());
        assert!(agent_tool.workflow_id.is_none());
    }

    #[tokio::test]
    async fn lowers_task_cancel_from_its_framework_definition_through_create_node_harness_tools() {
        let base = base_bundle().await;
        let node = node_with_tools(
            &base.node,
            vec![framework_tool_definition(
                TASK_CANCEL_TOOL_NAME,
                adam_tools::tools::task_cancel::task_cancel(),
            )],
            vec![],
            vec![],
        );
        let tools = create_node_harness_tools(&node, &node.turn_agent());
        assert_eq!(
            tools
                .get(TASK_CANCEL_TOOL_NAME)
                .and_then(|d| d.runtime_action),
            Some(HarnessRuntimeActionDefinition::TaskControl)
        );
        assert!(tools.get(TASK_CANCEL_TOOL_NAME).unwrap().execute.is_none());
        assert!(!tools.contains_key("task_sleep"));
    }

    #[tokio::test]
    async fn executes_compiled_local_and_remote_delegation_tools_as_background_tasks() {
        let base = base_bundle().await;
        let node = node_with_tools(
            &base.node,
            vec![framework_tool_definition(
                AGENT_TOOL_NAME,
                adam_tools::tools::agent::agent(),
            )],
            vec![
                delegation_tool("subagent", "research", "subagents/research"),
                delegation_tool("remote", "reviewer", "remote-agents/reviewer"),
            ],
            vec![],
        );
        let tools = create_node_harness_tools(&node, &node.turn_agent());
        for name in ["research", "reviewer"] {
            let definition = tools
                .get(name)
                .unwrap_or_else(|| panic!("{name} tool present"));
            assert_eq!(definition.execution, Some(ToolExecutionMode::Background));
            assert!(definition.execute.is_some());
            assert!(definition.runtime_action.is_none());
            assert!(definition.node_id.is_some());
            assert_eq!(
                definition.workflow_id.as_deref(),
                Some(subagent_tool_execute_workflow_id().as_str())
            );
        }
    }

    #[tokio::test]
    async fn does_not_recreate_task_tools_absent_from_the_compiled_graph() {
        let base = base_bundle().await;
        let node = node_with_tools(&base.node, vec![], vec![], vec![]);
        let tools = create_node_harness_tools(&node, &node.turn_agent());
        assert!(!tools.contains_key("task_update"));
        assert!(!tools.contains_key("task_cancel"));
    }

    // --- describe("createExecutionNodeStep") ----------------------------------------------------

    /// A [`ModelResolver`] that always resolves to the same fixed model, mirroring eve's mocked
    /// `resolveRuntimeModelReference`.
    struct FixedModelResolver(SharedModel);

    impl ModelResolver for FixedModelResolver {
        fn resolve(
            &self,
            _reference: &adam_context::keys::RuntimeModelReference,
            _instance: Option<&adam_definitions::agent::ModelInstance>,
        ) -> BoxFuture<'_, ModelResult<SharedModel>> {
            let model = self.0.clone();
            Box::pin(async move { Ok(model) })
        }
        fn resolve_id(&self, _id: &str) -> BoxFuture<'_, ModelResult<SharedModel>> {
            let model = self.0.clone();
            Box::pin(async move { Ok(model) })
        }
    }

    /// A fixed static model reference, standing in for the model selection production wires up
    /// through `SESSION_DYNAMIC_MODEL_REFERENCE_KEY`/`STATIC_MODEL_REFERENCE_KEY` before a turn
    /// step's harness runs.
    fn test_model_reference() -> adam_context::keys::RuntimeModelReference {
        adam_context::keys::RuntimeModelReference {
            model: adam_compiler::manifest::CompiledRuntimeModelReference {
                id: "test-model".into(),
                routing: adam_definitions::agent::ModelRouting::Gateway {
                    target: "test".into(),
                    byok: None,
                },
                context_window_tokens: None,
                max_output_tokens: None,
                provider_options: None,
                prompt_cache_ttl: None,
                source: None,
            },
            reasoning: None,
        }
    }

    fn test_session(session_id: &str) -> HarnessSession {
        HarnessSession {
            agent: SessionAgent {
                system: "You are a test agent.".into(),
                model_reference: Some(test_model_reference()),
                ..SessionAgent::default()
            },
            compaction: CompactionConfig {
                recent_window_size: 10,
                threshold: 100_000,
                ..CompactionConfig::default()
            },
            continuation_token: format!("test-{session_id}"),
            session_id: session_id.into(),
            ..HarnessSession::default()
        }
    }

    #[tokio::test]
    async fn direct_node_entries_keep_the_agent_policy_and_framework_exemptions() {
        let base = base_bundle().await;
        let mut node = node_with_tools(
            &base.node,
            vec![
                owned_tool_definition("regular-tool", Some(AgentSourceOwner::Application)),
                framework_tool_definition(
                    TASK_CANCEL_TOOL_NAME,
                    adam_tools::tools::task_cancel::task_cancel(),
                ),
            ],
            vec![],
            vec![],
        );
        Arc::get_mut(&mut node)
            .expect("unique fixture node")
            .approval = Some(Approval::always().request_policy().clone());
        let tools = create_node_harness_tools(&node, &node.turn_agent());
        assert!(
            tools["regular-tool"].approval.is_some(),
            "direct entry consumers must receive the root policy"
        );
        assert!(
            tools[TASK_CANCEL_TOOL_NAME].approval.is_none(),
            "explicit framework control stays usable"
        );
    }

    #[tokio::test]
    async fn builds_a_usable_harness_step_for_the_root_node() {
        let base = base_bundle().await;
        let node = node_with_tools(
            &base.node,
            vec![owned_tool_definition(
                "regular-tool",
                Some(AgentSourceOwner::Application),
            )],
            vec![],
            vec![],
        );
        let model = MockModel::respond(|request| {
            if request.tool_results.is_empty() {
                adam_model::mock::MockModelResponse {
                    text: None,
                    tool_calls: vec![adam_model::mock::MockModelToolCall::new(
                        "regular-tool",
                        json!({}),
                    )],
                    usage: None,
                }
            } else {
                adam_model::mock::MockModelResponse::from("tool-output")
            }
        });
        let step = create_execution_node_step(CreateExecutionNodeStepInput {
            session_usage_limit: None,
            approval_wait_message_policy: ApprovalWaitMessagePolicy::Withdraw,
            input_text_policy: InputTextPolicy::HumanResponses,
            steering: None,
            abort: None,
            capabilities: None,
            clear_only: false,
            compact_only: false,
            handle_event: None,
            history_projector: None,
            history_view: None,
            instrumentation: None,
            mode: RunMode::Task,
            model_resolver: Arc::new(FixedModelResolver(Arc::new(model))),
            model_resolution_scope: RuntimeModelResolutionScope {
                module_map: base.module_map.clone(),
                node_id: None,
            },
            node: node.clone(),
            turn_agent: node.turn_agent(),
            tasks_enabled: None,
            lifecycles: None,
        });

        let first = step
            .run_step(
                test_session("sess-root"),
                Some(StepInput {
                    message: Some(UserContent::Text("Run the tool.".into())),
                    ..StepInput::default()
                }),
            )
            .await
            .expect("the harness step runs");
        assert!(matches!(first.next, StepNext::Continue), "{:?}", first.next);

        let second = step
            .run_step(first.session, None)
            .await
            .expect("the harness step continues");

        match second.next {
            StepNext::Done(done) => assert_eq!(done.output, json!("tool-output")),
            other => panic!("expected a done step, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn node_step_keeps_local_remote_and_queued_delegated_text_out_of_human_approvals() {
        use adam_context::keys::{PARENT_SESSION_KEY, SESSION_CALLBACK_KEY};
        use adam_harness::pending_input_batches::{
            get_pending_input_request_ids, has_deferred_step_input,
        };
        use adam_runtime::runtime_context_keys::CHANNEL_KEY;

        assert_eq!(
            input_text_policy_from_context(&ContextContainer::new()),
            InputTextPolicy::HumanResponses
        );
        let base = base_bundle().await;
        for kind in ["local-parent", "local-channel", "remote-callback"] {
            let mut ctx = ContextContainer::new();
            match kind {
                "local-parent" => {
                    ctx.set(
                        &PARENT_SESSION_KEY,
                        adam_protocol::SessionParent {
                            call_id: "call-child".into(),
                            root_session_id: "root".into(),
                            session_id: "parent".into(),
                            turn: adam_protocol::SessionTurn {
                                id: "turn-parent".into(),
                                sequence: 1,
                            },
                        },
                    );
                }
                "local-channel" => {
                    ctx.set(
                        &CHANNEL_KEY,
                        adam_channel::adapter::ChannelAdapter {
                            kind: "subagent".into(),
                            state: None,
                            behavior: Arc::new(adam_channel::adapter::NoBehavior),
                            upload_policy: None,
                            activity_presentation: None,
                        },
                    );
                }
                _ => {
                    ctx.set(
                        &SESSION_CALLBACK_KEY,
                        adam_protocol::SessionCallback {
                            call_id: "call-child".into(),
                            subagent_name: "child".into(),
                            task_id: None,
                            token: "callback-token".into(),
                            url: "https://parent.test/callback".into(),
                        },
                    );
                }
            }
            let policy = input_text_policy_from_context(&ctx);
            assert_eq!(policy, InputTextPolicy::DelegatedMessages, "{kind}");
            let step = create_execution_node_step(CreateExecutionNodeStepInput {
                session_usage_limit: None,
                approval_wait_message_policy: ApprovalWaitMessagePolicy::Withdraw,
                input_text_policy: policy,
                steering: None,
                abort: None,
                capabilities: None,
                clear_only: false,
                compact_only: false,
                handle_event: None,
                history_projector: None,
                history_view: None,
                instrumentation: None,
                mode: RunMode::Conversation,
                model_resolver: Arc::new(FixedModelResolver(Arc::new(MockModel::respond(
                    |_| -> adam_model::mock::MockModelResponse {
                        panic!("delegated approval text must park before any model call")
                    },
                )))),
                model_resolution_scope: RuntimeModelResolutionScope {
                    module_map: base.module_map.clone(),
                    node_id: None,
                },
                node: base.node.clone(),
                turn_agent: base.node.turn_agent(),
                tasks_enabled: None,
                lifecycles: None,
            });
            let first = step
                .run_step(
                    pending_wired_approval_session(kind),
                    Some(StepInput {
                        message: Some(UserContent::text("approve")),
                        ..Default::default()
                    }),
                )
                .await
                .expect("delegated text parks");
            assert!(first.next.is_park(), "{kind}: {:?}", first.next);
            assert!(has_deferred_step_input(&first.session));
            let restored =
                serde_json::from_value(serde_json::to_value(&first.session).unwrap()).unwrap();
            let replayed = step
                .run_step(restored, None)
                .await
                .expect("queued delegated text stays parked");
            assert!(replayed.next.is_park(), "{kind}: {:?}", replayed.next);
            assert_eq!(
                get_pending_input_request_ids(replayed.session.state.as_ref()),
                std::collections::HashSet::from(["approval-wired".to_string()])
            );
            assert!(
                adam_harness::input_requests::get_approved_tools(&replayed.session, None)
                    .is_empty()
            );
        }
    }

    type ApprovalRequestCallback = Arc<
        dyn Fn(
                JsonObject,
                ApprovalContext,
            )
                -> BoxFuture<'static, Result<ApprovalStatus, adam_definitions::BoxError>>
            + Send
            + Sync,
    >;
    type WiredExecuteCallback = Arc<
        dyn Fn(
                JsonObject,
                JsonValue,
                Arc<dyn adam_definitions::tool::ToolContext>,
            )
                -> BoxFuture<'static, Result<ToolOutcome, adam_definitions::tool::ToolError>>
            + Send
            + Sync,
    >;

    /// A dynamic `wired_dynamic_tool` whose durable `execute` callback records which closure
    /// (persisted vs. freshly resolved) it was invoked with, mirroring eve's inline `defineTool`
    /// in the node-step test's dynamic tool resolver.
    fn wired_dynamic_tool(calls: &Arc<Mutex<Vec<(String, JsonValue)>>>) -> ToolDefinition {
        fn closure(value: &str) -> JsonObject {
            let mut map = JsonObject::new();
            map.insert("version".into(), json!(value));
            map
        }
        let request: ApprovalRequestCallback =
            Arc::new(|_closure, _ctx| Box::pin(async { Ok(ApprovalStatus::UserApproval) }));
        let execute_calls = Arc::clone(calls);
        let execute: WiredExecuteCallback = Arc::new(move |closure, input, _ctx| {
            execute_calls.lock().push((
                closure
                    .get("version")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string(),
                input.clone(),
            ));
            Box::pin(async { Ok(ToolOutcome::Value(json!("current-execute"))) })
        });
        let mut definition = ToolDefinition::new(
            "A dynamic tool.",
            json!({ "type": "object" }).as_object().unwrap().clone(),
            Arc::new(|_input, _ctx| {
                Box::pin(async { Ok(ToolOutcome::Value(json!("current-execute"))) })
            }),
        );
        definition.approval = Some(Approval::Configured {
            request: Arc::new(|_ctx| Box::pin(async { Ok(ApprovalStatus::UserApproval) })),
            response: None,
        });
        definition.durable_callbacks = Some(LiveDurableDynamicToolCallbacks {
            approval_request: Some(StampedDurableDynamicCallback::new(
                request,
                closure("current-request"),
            )),
            execute: Some(StampedDurableDynamicCallback::new(
                execute,
                closure("current-execute"),
            )),
            ..Default::default()
        });
        definition
    }

    fn responder() -> SessionAuthContext {
        serde_json::from_value(json!({
            "attributes": {},
            "authenticator": "test",
            "issuer": "test",
            "principalId": "user-1",
            "principalType": "user",
        }))
        .unwrap()
    }

    /// A pending `wired_dynamic_tool` approval, matching eve's `appendPendingInputBatch` fixture.
    fn pending_wired_approval_session(session_id: &str) -> HarnessSession {
        let base = test_session(session_id);
        let request = serde_json::from_value(json!({
            "action": {
                "callId": "call-wired",
                "input": {},
                "kind": "tool-call",
                "toolName": "wired_dynamic_tool",
            },
            "allowFreeform": false,
            "display": "confirmation",
            "kind": "tool-approval",
            "options": [{ "id": "approve", "label": "Approve" }, { "id": "cancel", "label": "Cancel" }],
            "prompt": "Approve dynamic tool",
            "requestId": "approval-wired",
        }))
        .unwrap();
        adam_harness::pending_input_batches::append_pending_input_batch(
            &base,
            None,
            None,
            vec![request],
            None,
            serde_json::from_value(json!([{
                "role": "assistant",
                "content": [
                    {
                        "type": "tool-call",
                        "toolCallId": "call-wired",
                        "toolName": "wired_dynamic_tool",
                        "input": {},
                    },
                    {
                        "type": "tool-approval-request",
                        "approvalId": "approval-wired",
                        "toolCallId": "call-wired",
                    },
                ],
            }]))
            .unwrap(),
        )
    }

    /// eve's `OldSourceOffsetDynamicToolMetadata`: the persisted step callback bindings the
    /// resolver's fresh resolution must preserve.
    #[tokio::test]
    async fn restores_captured_step_tools_with_the_nodes_dynamic_resolvers() {
        let base = base_bundle().await;
        let session_id = "sess-dynamic-node-step";
        let handler_calls = Arc::new(AtomicUsize::new(0));
        let execute_calls: Arc<Mutex<Vec<(String, JsonValue)>>> = Arc::new(Mutex::new(Vec::new()));
        let resolved = Arc::clone(&handler_calls);
        let resolver_execute_calls = Arc::clone(&execute_calls);
        let handler: adam_definitions::dynamic::DynamicResolver<DynamicToolResult> =
            Arc::new(move |_ctx| {
                resolved.fetch_add(1, Ordering::SeqCst);
                let tools = BTreeMap::from([(
                    "wired_dynamic_tool".to_string(),
                    Arc::new(wired_dynamic_tool(&resolver_execute_calls)),
                )]);
                Box::pin(async move { Ok(DynamicToolResult::Map(tools)) })
            });
        let resolver = ResolvedDynamicToolResolver {
            slug: "wired".into(),
            definition: Arc::new(DynamicDefinition::new(handler)),
            rebind_missing_callbacks: false,
            extension_namespace: None,
            source: ModuleSourceRef::new("test:wired-dynamic-tool", "agent/tools/wired.rs"),
        };
        let node = node_with_tools(&base.node, vec![], vec![], vec![resolver]);
        let bundle = bundle_with_node(&base, node.clone());

        let lifecycles = Arc::new(adam_runtime::lifecycles::SessionLifecycles::new(
            adam_runtime::lifecycles::SessionLifecyclesInput {
                bundle: bundle.clone(),
                turn_agent: node.turn_agent(),
                catalog: Arc::new(adam_model::catalog::GatewayModelCatalog::new(None)),
                runtime_revision: "test".into(),
                abort: None,
                connection_registry: None,
                prepared_tool_lowering: None,
                memory_instrumentation: None,
            },
        ));
        let step = create_execution_node_step(CreateExecutionNodeStepInput {
            session_usage_limit: None,
            approval_wait_message_policy: ApprovalWaitMessagePolicy::Withdraw,
            input_text_policy: InputTextPolicy::DelegatedMessages,
            steering: None,
            abort: None,
            capabilities: None,
            clear_only: false,
            compact_only: false,
            handle_event: None,
            history_projector: None,
            history_view: None,
            instrumentation: None,
            mode: RunMode::Conversation,
            model_resolver: Arc::new(FixedModelResolver(Arc::new(MockModel::text(
                "The command completed.",
            )))),
            model_resolution_scope: RuntimeModelResolutionScope {
                module_map: base.module_map.clone(),
                node_id: None,
            },
            node: node.clone(),
            turn_agent: node.turn_agent(),
            tasks_enabled: None,
            lifecycles: Some(lifecycles.clone()),
        });

        let mut ctx = ContextContainer::default();
        ctx.set(&AUTH_KEY, Some(responder()));
        ctx.set(&SESSION_ID_KEY, session_id.to_string());
        ctx.set(
            &SESSION_KEY,
            adam_context::keys::Session {
                auth: serde_json::from_value(json!({ "current": responder(), "initiator": null }))
                    .unwrap(),
                parent: None,
                session_id: session_id.into(),
                turn: adam_protocol::SessionTurn {
                    id: "turn-1".into(),
                    sequence: 1,
                },
            },
        );
        ctx.set(
            &adam_runtime::runtime_context_keys::BUNDLE_KEY,
            bundle.clone(),
        );
        ctx.set(&STATIC_MODEL_REFERENCE_KEY, Some(test_model_reference()));
        let ctx = share(ctx);
        lifecycles.seed_runtime_revision(&ctx);
        adam_context::record_dynamic_commit(
            &mut ctx.lock(),
            &adam_protocol::StreamEventBody::TurnStarted(adam_protocol::TurnStartedData {
                sequence: 1,
                turn_id: "turn-1".into(),
                trace: None,
            })
            .stamp(None),
            0,
        );
        adam_context::record_dynamic_commit(
            &mut ctx.lock(),
            &adam_protocol::StreamEventBody::StepStarted(adam_protocol::StepStartedData {
                model_id: "test/model".into(),
                sequence: 1,
                step_index: 0,
                turn_id: "turn-1".into(),
            })
            .stamp(None),
            1,
        );
        adam_runtime::lifecycles::evaluate_dynamic_tools(
            adam_runtime::lifecycles::EvaluateDynamicToolsInput {
                ctx: &ctx,
                resolvers: &node.agent.dynamic_tool_resolvers,
                step: &adam_protocol::StepStartedData {
                    model_id: "test/model".into(),
                    sequence: 1,
                    step_index: 0,
                    turn_id: "turn-1".into(),
                },
                messages: &[],
                channel_kind: None,
            },
        )
        .await
        .unwrap();
        adam_context::durable_callbacks::clear_durable_dynamic_callbacks(session_id, None);

        let pending = scoped(ctx.clone(), async {
            pending_wired_approval_session(session_id)
        })
        .await;
        let session = adam_harness::emission_state::set_harness_emission_state(
            &pending,
            &adam_harness::emission_state::HarnessEmissionState {
                assistant_output_started: None,
                session_started: true,
                sequence: 1,
                step_index: 1,
                turn_id: "turn-1".into(),
            },
        );
        let input = StepInput {
            attributed_input_responses: Some(vec![AttributedInputResponse {
                source_delivery_id: None,
                auth: Some(responder()),
                response: InputResponse {
                    option_id: Some("approve".into()),
                    request_id: "approval-wired".into(),
                    text: None,
                },
            }]),
            ..StepInput::default()
        };

        scoped(ctx, step.run_step(session, Some(input)))
            .await
            .expect("the harness step runs");

        assert!(handler_calls.load(Ordering::SeqCst) >= 2);
        let calls = execute_calls.lock();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "current-execute");
        assert_eq!(calls[0].1, json!({}));
    }
}
