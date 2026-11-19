//! Live dynamic tool definitions rebuilt from durable descriptors (`context/build-dynamic-tools.ts`).

use std::sync::Arc;

use adam_context::durable_callbacks::{
    DynamicToolCallbackOwner, DynamicToolCallbackScope, downcast_durable_dynamic_callback,
    lookup_durable_dynamic_callback,
};
use adam_context::dynamic_tool_metadata::{
    CurrentDynamicToolMetadata, DynamicToolExecution, PersistedDynamicToolMetadata,
};
use adam_context::keys::{
    SESSION_DYNAMIC_TOOL_METADATA_KEY, SESSION_ID_KEY, STEP_DYNAMIC_TOOL_METADATA_KEY,
    TURN_DYNAMIC_TOOL_METADATA_KEY,
};
use adam_context::{ContextReader, ContextReaderExt};
use adam_definitions::approval::{
    Approval, ApprovalContext, ApprovalResponseContext, ApprovalResponseDecision, ApprovalStatus,
};
use adam_definitions::durable_callbacks::{DurableDynamicCallbackFn, DurableDynamicCallbackPhase};
use adam_definitions::tool::{ToolContext, ToolError, ToolLabel, ToolModelOutput, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{JsonObject, JsonValue};

use crate::error::{HarnessError, HarnessResult};
use crate::execute_tool::{HarnessToolDefinition, PreparedToolBehavior, PreparedToolHandling};
use crate::tool_auth::create_tool_execute_with_auth;
use crate::types::HarnessToolMap;

/// The live signature of a durable `execute` callback: `(closure, input, ctx) -> outcome`.
pub type DurableExecuteCallback = Arc<
    dyn Fn(
            JsonObject,
            JsonValue,
            Arc<dyn ToolContext>,
        ) -> BoxFuture<'static, Result<ToolOutcome, ToolError>>
        + Send
        + Sync,
>;
/// `(closure, context) -> status`.
pub type DurableApprovalRequestCallback = Arc<
    dyn Fn(JsonObject, ApprovalContext) -> BoxFuture<'static, Result<ApprovalStatus, BoxError>>
        + Send
        + Sync,
>;
/// `(closure, context) -> decision`.
pub type DurableApprovalResponseCallback = Arc<
    dyn Fn(
            JsonObject,
            ApprovalResponseContext,
        ) -> BoxFuture<'static, Result<ApprovalResponseDecision, BoxError>>
        + Send
        + Sync,
>;
/// `(closure, input) -> key`.
pub type DurableApprovalKeyCallback =
    Arc<dyn Fn(JsonObject, &JsonValue) -> Result<String, BoxError> + Send + Sync>;
/// `(closure, input) -> label` / `(closure, input, value) -> label`.
pub type DurableLabelStartCallback = Arc<dyn Fn(JsonObject, &JsonValue) -> String + Send + Sync>;
pub type DurableLabelProgressCallback =
    Arc<dyn Fn(JsonObject, &JsonValue, &JsonValue) -> String + Send + Sync>;
/// `(closure, output) -> model output`.
pub type DurableToModelOutputCallback = Arc<
    dyn Fn(JsonObject, JsonValue) -> BoxFuture<'static, Result<ToolModelOutput, BoxError>>
        + Send
        + Sync,
>;

fn missing_callback_error(
    metadata: &CurrentDynamicToolMetadata,
    phase: DurableDynamicCallbackPhase,
) -> HarnessError {
    HarnessError::message(format!(
        "Dynamic tool \"{}\" cannot replay its {} callback because it is not registered in this process. The tool was removed or renamed since this call was parked, or its resolver did not run. Restore the tool definition or start a new session.",
        metadata.base.name,
        phase.as_str()
    ))
}

fn lookup<F: ?Sized + Send + Sync + 'static>(
    owner: &DynamicToolCallbackOwner,
    phase: DurableDynamicCallbackPhase,
) -> Option<Arc<F>> {
    let callback: DurableDynamicCallbackFn = lookup_durable_dynamic_callback(owner, phase)?;
    downcast_durable_dynamic_callback::<Arc<F>>(&callback).cloned()
}

fn build_replayed_approval(
    metadata: &CurrentDynamicToolMetadata,
    owner: &DynamicToolCallbackOwner,
) -> Option<Approval> {
    let request_reference = metadata.callbacks.approval_request.as_ref()?;
    let request_closure = request_reference.closure.clone();
    let request_callback = lookup::<
        dyn Fn(JsonObject, ApprovalContext) -> BoxFuture<'static, Result<ApprovalStatus, BoxError>>
            + Send
            + Sync,
    >(owner, DurableDynamicCallbackPhase::ApprovalRequest);
    let missing_message =
        missing_callback_error(metadata, DurableDynamicCallbackPhase::ApprovalRequest)
            .error_message();
    let request_policy: adam_definitions::approval::ApprovalPolicy =
        Arc::new(move |context: ApprovalContext| {
            let closure = request_closure.clone();
            match &request_callback {
                None => {
                    tracing::error!("{missing_message}");
                    Box::pin(async { Ok(ApprovalStatus::UserApproval) })
                }
                Some(callback) => callback(closure, context),
            }
        });
    let Some(response_reference) = metadata.callbacks.approval_response.as_ref() else {
        return Some(Approval::Policy(request_policy));
    };
    let response_closure = response_reference.closure.clone();
    let response_callback = lookup::<
        dyn Fn(
                JsonObject,
                ApprovalResponseContext,
            ) -> BoxFuture<'static, Result<ApprovalResponseDecision, BoxError>>
            + Send
            + Sync,
    >(owner, DurableDynamicCallbackPhase::ApprovalResponse);
    let missing_response =
        missing_callback_error(metadata, DurableDynamicCallbackPhase::ApprovalResponse)
            .error_message();
    let response_policy: adam_definitions::approval::ApprovalResponsePolicy =
        Arc::new(move |context: ApprovalResponseContext| {
            let closure = response_closure.clone();
            match &response_callback {
                None => {
                    tracing::error!("{missing_response}");
                    let reason = missing_response.clone();
                    Box::pin(async move { Ok(ApprovalResponseDecision::Rejected { reason }) })
                }
                Some(callback) => callback(closure, context),
            }
        });
    Some(Approval::Configured {
        request: request_policy,
        response: Some(response_policy),
    })
}

/// Reconstructs every callback exclusively from its durable descriptor.
pub fn replay_dynamic_tools(
    metadata: &[CurrentDynamicToolMetadata],
    session_id: &str,
    scope: DynamicToolCallbackScope,
) -> HarnessResult<Vec<HarnessToolDefinition>> {
    if !metadata.is_empty() && session_id.is_empty() {
        return Err(HarnessError::message(
            "Dynamic tool replay requires a session id.",
        ));
    }
    if let Some(background) = metadata
        .iter()
        .find(|entry| entry.base.execution == Some(DynamicToolExecution::Background))
    {
        return Err(HarnessError::message(format!(
            "Dynamic tool \"{}\" used removed background execution. Move durable background work to a static defineWorkflowTool().",
            background.base.name
        )));
    }
    metadata
        .iter()
        .map(|entry| {
            let inline_behavior = match (entry.base.execution, entry.base.behavior.as_ref()) {
                (None, None) => None,
                (Some(DynamicToolExecution::Inline), Some(behavior)) => {
                    let Some(adam_definitions::tool::CompiledToolHandling::Inline {
                        completion_on_abort_ms,
                    }) = behavior.handling.as_ref()
                    else {
                        return Err(HarnessError::type_error(
                            "Dynamic inline execution requires its paired completion policy.",
                        ));
                    };
                    if !(1..=adam_definitions::tool::MAX_TOOL_COMPLETION_ON_ABORT_MS)
                        .contains(completion_on_abort_ms)

                    {
                        return Err(HarnessError::type_error(
                            "Inline completionOnAbortMs must be 1..=60000.",
                        ));
                    }
                    if behavior.shape.as_ref().is_some_and(|shape| {
                        shape.lifetime != adam_definitions::tool::ToolLifetime::Step
                            || shape.suspend != adam_definitions::tool::ToolSuspend::None
                    }) {
                        return Err(HarnessError::type_error(
                            "Dynamic inline completion requires step lifetime without workflow suspension.",
                        ));
                    }
                    Some(PreparedToolBehavior {
                        availability: behavior.availability.clone(),
                        handling: Some(PreparedToolHandling::Inline {
                            completion_on_abort_ms: *completion_on_abort_ms,
                        }),
                        presentation: behavior.presentation,
                    })
                }
                _ => {
                    return Err(HarnessError::type_error(
                        "Dynamic inline execution requires its paired completion policy.",
                    ));
                }
            };
            let owner = DynamicToolCallbackOwner {
                evaluation_id: entry.evaluation.as_ref().map(|capture| capture.id()),
                session_id: session_id.to_string(),
                scope: entry.callback_scope.unwrap_or(scope),
                resolver_slug: entry.base.resolver_slug.clone(),
                entry_key: entry.base.entry_key.clone(),
                name: entry.base.name.clone(),
            };
            let execute_closure = entry.callbacks.execute.closure.clone();
            let execute_callback = lookup::<
                dyn Fn(
                        JsonObject,
                        JsonValue,
                        Arc<dyn ToolContext>,
                    ) -> BoxFuture<'static, Result<ToolOutcome, ToolError>>
                    + Send
                    + Sync,
            >(&owner, DurableDynamicCallbackPhase::Execute);
            if inline_behavior.is_some() && execute_callback.is_none() {
                return Err(HarnessError::boundary_hook(HarnessError::message(
                    "Credential-sensitive tool bindings could not be restored.",
                )));
            }
            let missing_execute =
                missing_callback_error(entry, DurableDynamicCallbackPhase::Execute).error_message();
            let execute: adam_definitions::tool::ToolExecuteFn =
                Arc::new(move |input: JsonValue, ctx: Arc<dyn ToolContext>| {
                    let closure = execute_closure.clone();
                    match &execute_callback {
                        None => {
                            let message = missing_execute.clone();
                            Box::pin(async move { Err(ToolError::message(message)) })
                        }
                        Some(callback) => callback(closure, input, ctx),
                    }
                });
            let mut definition = HarnessToolDefinition::new(
                entry.base.name.clone(),
                entry.base.description.clone(),
                entry.base.input_schema.clone(),
            );
            definition.output_schema = entry.base.output_schema.clone();
            definition.available_in_subagents = entry.base.available_in_subagents;
            definition.execute = Some(create_tool_execute_with_auth(&entry.base.name, execute));
            definition.behavior = inline_behavior;
            definition.approval = build_replayed_approval(entry, &owner);
            definition.approval_target = entry.base.approval_target;
            if let Some(reference) = &entry.callbacks.approval_key {
                let closure = reference.closure.clone();
                let callback = lookup::<
                    dyn Fn(JsonObject, &JsonValue) -> Result<String, BoxError> + Send + Sync,
                >(&owner, DurableDynamicCallbackPhase::ApprovalKey);
                let missing =
                    missing_callback_error(entry, DurableDynamicCallbackPhase::ApprovalKey)
                        .error_message();
                definition.approval_key =
                    Some(Arc::new(move |input: &JsonObject| match &callback {
                        None => Err(missing.clone().into()),
                        Some(callback) => {
                            callback(closure.clone(), &JsonValue::Object(input.clone()))
                        }
                    }));
            }
            let label_start = entry
                .callbacks
                .label
                .as_ref()
                .and_then(|l| l.start.as_ref())
                .map(|reference| {
                    let closure = reference.closure.clone();
                    let callback = lookup::<dyn Fn(JsonObject, &JsonValue) -> String + Send + Sync>(
                        &owner,
                        DurableDynamicCallbackPhase::LabelStart,
                    );
                    Arc::new(move |input: &JsonValue| match &callback {
                        None => String::new(),
                        Some(callback) => callback(closure.clone(), input),
                    }) as adam_definitions::tool::LabelStartFn
                });
            let label_delta = entry
                .callbacks
                .label
                .as_ref()
                .and_then(|l| l.delta.as_ref())
                .map(|reference| {
                    let closure = reference.closure.clone();
                    let callback = lookup::<
                        dyn Fn(JsonObject, &JsonValue, &JsonValue) -> String + Send + Sync,
                    >(
                        &owner, DurableDynamicCallbackPhase::LabelDelta
                    );
                    Arc::new(
                        move |input: &JsonValue, value: &JsonValue| match &callback {
                            None => String::new(),
                            Some(callback) => callback(closure.clone(), input, value),
                        },
                    ) as adam_definitions::tool::LabelProgressFn
                });
            let label_complete = entry
                .callbacks
                .label
                .as_ref()
                .and_then(|l| l.complete.as_ref())
                .map(|reference| {
                    let closure = reference.closure.clone();
                    let callback = lookup::<
                        dyn Fn(JsonObject, &JsonValue, &JsonValue) -> String + Send + Sync,
                    >(
                        &owner, DurableDynamicCallbackPhase::LabelComplete
                    );
                    Arc::new(
                        move |input: &JsonValue, value: &JsonValue| match &callback {
                            None => String::new(),
                            Some(callback) => callback(closure.clone(), input, value),
                        },
                    ) as adam_definitions::tool::LabelProgressFn
                });
            if label_start.is_some() || label_delta.is_some() || label_complete.is_some() {
                definition.label = Some(ToolLabel {
                    start: label_start,
                    delta: label_delta,
                    complete: label_complete,
                });
            }
            if let Some(reference) = &entry.callbacks.to_model_output {
                let closure = reference.closure.clone();
                let callback = lookup::<
                    dyn Fn(
                            JsonObject,
                            JsonValue,
                        )
                            -> BoxFuture<'static, Result<ToolModelOutput, BoxError>>
                        + Send
                        + Sync,
                >(&owner, DurableDynamicCallbackPhase::ToModelOutput);
                let missing =
                    missing_callback_error(entry, DurableDynamicCallbackPhase::ToModelOutput)
                        .error_message();
                definition.to_model_output = Some(Arc::new(move |output: JsonValue| {
                    let closure = closure.clone();
                    match &callback {
                        None => {
                            let message = missing.clone();
                            Box::pin(async move { Err::<JsonValue, BoxError>(message.into()) })
                        }
                        Some(callback) => {
                            let fut = callback(closure, output);
                            Box::pin(async move {
                                fut.await
                                    .map(|output| serde_json::to_value(output).expect("serializes"))
                            })
                        }
                    }
                }));
            }
            Ok(definition)
        })
        .collect()
}

fn require_current_dynamic_tool_metadata(
    metadata: &[PersistedDynamicToolMetadata],
) -> HarnessResult<Vec<CurrentDynamicToolMetadata>> {
    metadata
        .iter()
        .map(|entry| match entry {
            PersistedDynamicToolMetadata::Current(current) => Ok(current.clone()),
            old => Err(HarnessError::message(format!(
                "Dynamic tool \"{}\" reached replay before its persisted metadata was converted to the current schema.",
                old.name()
            ))),
        })
        .collect()
}

/// Builds live dynamic tool definitions; narrower scopes appear first so they win on collision.
pub fn build_dynamic_tools(ctx: &dyn ContextReader) -> HarnessResult<Vec<HarnessToolDefinition>> {
    build_dynamic_tools_after(ctx, &HarnessToolMap::new())
}

fn build_dynamic_tools_after(
    ctx: &dyn ContextReader,
    first: &HarnessToolMap,
) -> HarnessResult<Vec<HarnessToolDefinition>> {
    let mut claimed = std::collections::HashSet::new();
    let session_id = ctx.get(&SESSION_ID_KEY).cloned().unwrap_or_default();
    let mut tools = Vec::new();
    for (key, scope) in [
        (
            &STEP_DYNAMIC_TOOL_METADATA_KEY,
            DynamicToolCallbackScope::Step,
        ),
        (
            &TURN_DYNAMIC_TOOL_METADATA_KEY,
            DynamicToolCallbackScope::Turn,
        ),
        (
            &SESSION_DYNAMIC_TOOL_METADATA_KEY,
            DynamicToolCallbackScope::Session,
        ),
    ] {
        let mut metadata = Vec::new();
        for entry in ctx.get(key).into_iter().flatten() {
            if let Some(tool) = first.get(entry.name()) {
                if tool.runtime_action.is_some() || tool.workflow_id.is_some() {
                    return Err(HarnessError::message(format!(
                        "Dynamic tool \"{}\" collides with a coordination-visible deferred tool.",
                        entry.name()
                    )));
                }
                continue;
            }
            if claimed.insert(entry.name().to_owned()) {
                metadata.push(entry.clone());
            }
        }
        tools.extend(replay_dynamic_tools(
            &require_current_dynamic_tool_metadata(&metadata)?,
            &session_id,
            scope,
        )?);
    }
    Ok(tools)
}

/// Authored tools first, followed by dynamic tools in their existing narrowest-scope order.
pub fn build_response_authorization_tools(
    authored_tools: &HarnessToolMap,
    context: Option<&dyn ContextReader>,
) -> HarnessResult<HarnessToolMap> {
    build_response_authorization_tools_with_agent(authored_tools, context, None)
}

pub(crate) fn build_response_authorization_tools_with_agent(
    authored_tools: &HarnessToolMap,
    context: Option<&dyn ContextReader>,
    agent: Option<&adam_definitions::approval::ApprovalPolicy>,
) -> HarnessResult<HarnessToolMap> {
    let mut tools = authored_tools.clone();
    if let Some(ctx) = context {
        for tool in build_dynamic_tools_after(ctx, authored_tools)? {
            let tool = crate::agent_approval::with_agent_approval_on_tool(tool, agent);
            tools.entry(tool.name.clone()).or_insert(tool);
        }
    }
    Ok(tools)
}
