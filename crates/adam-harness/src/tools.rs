//! Assembles the model-facing tool set from harness definitions (`harness/tools.ts`).

use std::collections::HashSet;
use std::sync::Arc;

use adam_context::keys::RuntimeModelReference;
use adam_context::{build_callback_context, current_context};
use adam_definitions::approval::{ApprovalContext, ApprovalStatus};
use adam_definitions::context::{CancelToken, SessionContext};
use adam_definitions::tool::{ToolError, ToolOutcome};
use adam_definitions::{BoxFuture, BoxStream};
use adam_model::ToolSpec;
use adam_protocol::{JsonValue, SessionCapabilities, ToolResultOutput};
use futures::StreamExt;

use crate::authorization::{
    authorization_pending_model_text, is_authorization_pending_model_output,
    model_facing_authorization_output, read_pending_connections,
};
use crate::background_tools::{
    BackgroundExecutableTool, BackgroundToolCallBatch, execute_background_tool_call,
};
use crate::error::{HarnessError, HarnessResult};
use crate::execute_tool::{HarnessToolDefinition, PreparedToolHandling, ToolExecuteOptions};
use crate::model_call::{
    ModelTool, ModelToolSet, NormalizedToolOutcome, ToolApprovalFn, WrappedExecuteFn,
};
use crate::provider_tools::{resolve_web_search_backend, resolve_web_search_provider_tool};
use crate::tool_interrupts::stash_tool_interrupt;
use crate::tool_model_output::normalize_tool_model_output;
use crate::tool_output_serialization::ToolOutputSerializationBoundary;
use crate::types::HarnessToolMap;

pub struct BuildToolSetInput<'a> {
    pub approved_tools: &'a HashSet<String>,
    pub background_batch: &'a BackgroundToolCallBatch,
    pub capabilities: Option<&'a SessionCapabilities>,
    pub disabled_provider_tools: Option<&'a HashSet<String>>,
    pub tools: &'a HarnessToolMap,
}

/// Builds the model tool set from harness definitions. Tools without `execute` are surfaced as
/// client-side tools. `ask_question` is only exposed when the session may request input.
pub fn build_tool_set(input: BuildToolSetInput<'_>) -> HarnessResult<ModelToolSet> {
    let mut tools = ModelToolSet::new();
    let can_request_input = input
        .capabilities
        .is_some_and(|c| c.request_input == Some(true));
    for definition in input.tools.values() {
        if definition
            .availability()
            .contains(&adam_definitions::tool::ToolAvailabilityCondition::RequiresRequestInput)
            && !can_request_input
        {
            continue;
        }
        if input
            .disabled_provider_tools
            .is_some_and(|d| d.contains(&definition.name))
        {
            continue;
        }
        input.background_batch.set_tool(
            &definition.name,
            if definition.is_background() && definition.execute.is_some() {
                Some(BackgroundExecutableTool {
                    label: definition.label.clone(),
                    execute_input: definition.execute_input.clone(),
                    name: definition.name.clone(),
                    node_id: definition.node_id.clone(),
                    workflow_id: require_background_workflow_id(definition)?,
                })
            } else {
                None
            },
        );
        let approval = definition
            .approval
            .as_ref()
            .map(|_| build_approval_fn(definition, input.approved_tools.clone()));
        let mut tool = ModelTool::client_side(
            definition.name.clone(),
            Some(definition.description.clone()),
            definition.input_schema.clone(),
        )
        .with_output_schema(definition.output_schema.clone());
        tool.execute = wrap_tool_execute(definition, input.background_batch);
        if definition.is_background() {
            let batch = input.background_batch.clone();
            let name = definition.name.clone();
            let has_execute = definition.execute.is_some();
            tool.on_input_available =
                Some(Arc::new(move |call_id: &str, tool_input: &JsonValue| {
                    if !has_execute {
                        return Err(HarnessError::message(format!(
                            "Background tool \"{name}\" has no execute function."
                        )));
                    }
                    batch.register(call_id, tool_input, &name)
                }));
        }
        let author_to_model_output = definition.to_model_output.clone();
        let tool_name = definition.name.clone();
        if definition.execute.is_some() {
            tool.to_model_output = Some(Arc::new(
                move |output: JsonValue, tool_call_id: Option<String>| {
                    let author = author_to_model_output.clone();
                    let tool_name = tool_name.clone();
                    Box::pin(async move {
                        if is_authorization_pending_model_output(&output) {
                            return Ok(ToolResultOutput::Text {
                                value: authorization_pending_model_text(&read_pending_connections(
                                    &output,
                                )),
                            });
                        }
                        if let Some(author) = author {
                            let projected = author(output).await.map_err(HarnessError::from_box)?;
                            return Ok(normalize_tool_model_output(
                                &projected,
                                tool_call_id.as_deref(),
                                &tool_name,
                            )?);
                        }
                        if let JsonValue::String(text) = output {
                            return Ok(ToolResultOutput::Text { value: text });
                        }
                        Ok(ToolResultOutput::Json { value: output })
                    })
                },
            ));
        } else if let Some(author) = author_to_model_output {
            tool.to_model_output = Some(Arc::new(
                move |output: JsonValue, tool_call_id: Option<String>| {
                    let author = author.clone();
                    let tool_name = tool_name.clone();
                    Box::pin(async move {
                        let projected = author(output).await.map_err(HarnessError::from_box)?;
                        Ok(normalize_tool_model_output(
                            &projected,
                            tool_call_id.as_deref(),
                            &tool_name,
                        )?)
                    })
                },
            ));
        }
        tool.approval = approval;
        tools.insert(definition.name.clone(), tool);
    }
    Ok(tools)
}

fn require_background_workflow_id(definition: &HarnessToolDefinition) -> HarnessResult<String> {
    definition.workflow_id.clone().ok_or_else(|| {
        HarnessError::message(format!(
            "Background tool \"{}\" must be defined with defineWorkflowTool().",
            definition.name
        ))
    })
}

/// Builds a tool set from an ordered list of definitions; the first definition for a name wins.
pub fn build_tool_set_from_definitions(
    approved_tools: &HashSet<String>,
    background_batch: &BackgroundToolCallBatch,
    capabilities: Option<&SessionCapabilities>,
    disabled_provider_tools: Option<&HashSet<String>>,
    tools: &[HarnessToolDefinition],
) -> HarnessResult<ModelToolSet> {
    let mut map = HarnessToolMap::new();
    for definition in tools {
        map.entry(definition.name.clone())
            .or_insert_with(|| definition.clone());
    }
    build_tool_set(BuildToolSetInput {
        approved_tools,
        background_batch,
        capabilities,
        disabled_provider_tools,
        tools: &map,
    })
}

/// Wraps a tool's `execute` so a returned authorization signal is stashed out-of-band while the
/// model records an opaque pending output. `None` for client-side tools.
pub fn wrap_tool_execute(
    definition: &HarnessToolDefinition,
    background_batch: &BackgroundToolCallBatch,
) -> Option<WrappedExecuteFn> {
    let execute = definition.execute.clone()?;
    let name = definition.name.clone();
    let is_background = definition.is_background();
    let background_batch = background_batch.clone();
    let background_definition = if is_background {
        Some(BackgroundExecutableTool {
            label: definition.label.clone(),
            execute_input: definition.execute_input.clone(),
            name: definition.name.clone(),
            node_id: definition.node_id.clone(),
            workflow_id: definition.workflow_id.clone().unwrap_or_default(),
        })
    } else {
        None
    };
    Some(Arc::new(
        move |input: JsonValue, options: ToolExecuteOptions| {
            let execute = execute.clone();
            let name = name.clone();
            let background_batch = background_batch.clone();
            let background_definition = background_definition.clone();
            Box::pin(async move {
                let outcome = match background_definition {
                    Some(definition) => {
                        background_batch
                            .register(&options.tool_call_id, &input, &name)
                            .map_err(|error| ToolError::message(error.to_string()))?;
                        let value = execute_background_tool_call(
                            background_batch,
                            definition,
                            options.clone(),
                            input,
                        )
                        .await?;
                        ToolOutcome::Value(value)
                    }
                    None => execute(input, options.clone()).await?,
                };
                Ok(match outcome {
                    ToolOutcome::Value(value) => NormalizedToolOutcome::Value(
                        normalize_tool_execute_output(value, &name, &options.tool_call_id),
                    ),
                    ToolOutcome::Authorization(signal) => {
                        stash_signal(&options.tool_call_id, &signal);
                        NormalizedToolOutcome::Value(model_facing_authorization_output(&signal))
                    }
                    ToolOutcome::Stream(stream) => {
                        let name = name.clone();
                        let call_id = options.tool_call_id.clone();
                        let normalized: BoxStream<'static, Result<JsonValue, ToolError>> = stream
                            .map(move |item| {
                                item.map(|value| {
                                    normalize_tool_execute_output(value, &name, &call_id)
                                })
                            })
                            .boxed();
                        NormalizedToolOutcome::Stream(normalized)
                    }
                })
            })
        },
    ))
}

fn stash_signal(tool_call_id: &str, signal: &crate::authorization::AuthorizationSignal) {
    if let Some(ctx) = current_context() {
        stash_tool_interrupt(&mut ctx.lock(), tool_call_id, signal.clone());
    }
}

fn normalize_tool_execute_output(
    output: JsonValue,
    tool_name: &str,
    tool_call_id: &str,
) -> JsonValue {
    if let Some(signal) = crate::authorization::parse_authorization_signal(&output) {
        stash_signal(tool_call_id, &signal);
        return model_facing_authorization_output(&signal);
    }
    crate::tool_model_output::normalize_tool_json_output(
        ToolOutputSerializationBoundary::Execute,
        Some(output),
        Some(tool_call_id),
        tool_name,
    )
}

/// Builds the model tool set for one step, injecting provider-managed tools for framework
/// sentinels without a local executor and dropping ones the model cannot serve.
pub fn build_tool_set_with_provider_tools(
    input: BuildToolSetInput<'_>,
    model_reference: &RuntimeModelReference,
) -> HarnessResult<ModelToolSet> {
    let disabled = input.disabled_provider_tools;
    let definitions = input.tools;
    let mut tools = build_tool_set(input)?;
    for definition in definitions.values() {
        let Some(PreparedToolHandling::ProviderTool { provider }) = definition.handling() else {
            continue;
        };
        if definition.execute.is_some() || disabled.is_some_and(|d| d.contains(&definition.name)) {
            continue;
        }
        match resolve_web_search_backend(model_reference, *provider) {
            None => {
                tools.shift_remove(&definition.name);
            }
            Some(backend) => {
                let spec = resolve_web_search_provider_tool(backend);
                let mut tool = ModelTool::provider(spec);
                tool.output_schema = Some(crate::provider_tools::resolve_web_search_output_schema(
                    backend,
                ));
                tools.insert(definition.name.clone(), tool);
            }
        }
    }
    Ok(tools)
}

fn build_approval_fn(
    definition: &HarnessToolDefinition,
    approved_tools: HashSet<String>,
) -> ToolApprovalFn {
    let approval = definition.approval.clone();
    let tool_name = definition.name.clone();
    Arc::new(
        move |tool_input: JsonValue, call_id: String, abort: Option<CancelToken>| {
            let approval = approval.clone();
            let tool_name = tool_name.clone();
            let approved_tools = approved_tools.clone();
            Box::pin(async move {
                let Some(approval) = approval else {
                    return Ok(None);
                };
                let callback = build_callback_context()?;
                let session: Arc<dyn SessionContext> = Arc::new(callback);
                let status = approval.request_policy()(ApprovalContext {
                    session,
                    abort: abort.unwrap_or_default(),
                    approved_tools,
                    call_id,
                    tool_input: tool_input.as_object().map(|_| tool_input.clone()),
                    tool_name,
                })
                .await
                .map_err(HarnessError::from_box)?;
                Ok(Some(status))
            })
        },
    )
}

/// Resolves the approval status for one call against the assembled tool set (`buildToolApproval`).
pub fn resolve_tool_approval(
    tools: &ModelToolSet,
    tool_name: &str,
    tool_call_id: &str,
    tool_input: &JsonValue,
    abort: Option<CancelToken>,
) -> BoxFuture<'static, HarnessResult<Option<ApprovalStatus>>> {
    let Some(approval) = tools.get(tool_name).and_then(|tool| tool.approval.clone()) else {
        return Box::pin(async { Ok(None) });
    };
    approval(tool_input.clone(), tool_call_id.to_string(), abort)
}

/// The tool specs the model receives, in tool-set order.
pub fn tool_specs(tools: &ModelToolSet) -> Vec<ToolSpec> {
    tools.values().map(|tool| tool.spec.clone()).collect()
}
