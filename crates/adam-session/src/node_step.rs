//! Building one harness step for a resolved runtime node (`execution/node-step.ts`).
//!
//! This is where the runtime's prepared tools become the harness's own tool map: authored inline
//! tools get an executor bound to the active context, workflow and background tools become
//! model-visible definitions whose execution the harness defers to a coordination batch, and
//! framework-native tools (`ask_question`, `task_cancel`) carry their handling only.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::BoxError;
use adam_context::tool_context::{BuildBaseToolContextInput, build_base_tool_context};
use adam_definitions::context::CancelToken;
use adam_definitions::tool::{ToolDefinition, ToolError, ToolExecution};
use adam_harness::execute_tool::{
    FrameworkAction, HarnessRuntimeActionDefinition, HarnessToolDefinition, PreparedDispatchTarget,
    ToolExecuteOptions, ToolExecutionMode,
};
use adam_harness::types::{HarnessToolMap, ResolveModelFn, ToolLoopHarnessConfig};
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

/// Builds the tool-loop harness for one resolved runtime node.
pub fn create_execution_node_step(input: CreateExecutionNodeStepInput) -> ToolLoopHarness {
    let tools = create_node_harness_tools(&input.node, &input.turn_agent);
    let mut config = ToolLoopHarnessConfig::new(
        input.mode,
        tools,
        create_runtime_model_resolver(input.model_resolver, input.model_resolution_scope),
    );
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
    config.on_compaction = Some(Arc::new(preserve_framework_state_on_compaction));
    config.runtime_identity = Some(build_runtime_identity(&input.node, &input.turn_agent));
    if let Some(lifecycles) = &input.lifecycles {
        lifecycles.install(&mut config);
    }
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
    definition.label = authored.label.clone();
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
        Some(PreparedDispatchTarget::TaskCancel)
    ) {
        return false;
    }
    definition.description = TASK_CANCEL_DESCRIPTION.to_string();
    definition.input_schema = task_cancel_input_schema();
    definition.output_schema = Some(task_views_output_schema());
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
    let tool_name = name.to_string();
    Some(Arc::new(move |input, options: ToolExecuteOptions| {
        let execute = execute.clone();
        let tool_name = tool_name.clone();
        Box::pin(async move {
            let ctx = build_base_tool_context(BuildBaseToolContextInput {
                abort: Some(options.abort.clone()),
                tool_call_id: options.tool_call_id.clone(),
                tool_name: tool_name.clone(),
            })
            .map_err(|error| ToolError::message(error.to_string()))?;
            execute(input, Arc::new(ctx)).await
        })
    }))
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
    use super::*;
    use adam_tools::tools::task_cancel::TASK_CANCEL_TOOL_NAME;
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
}
