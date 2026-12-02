//! Dynamic tool resolution and durable-callback registration (`context/dynamic-tool-lifecycle.ts`).
//!
//! Each ordinary evaluation replaces the model-visible set. Accepted callbacks remain registered
//! under their immutable evaluation identity, and cold restoration uses the exact private capture.

use std::sync::Arc;

use adam_context::durable_callbacks::{
    DynamicToolCallbackOwner, DynamicToolCallbackScope, has_unregistered_durable_dynamic_callbacks,
    register_durable_dynamic_callback,
};
use adam_context::dynamic_tool_metadata::{
    CurrentDynamicToolMetadata, DynamicToolMetadataBase, PersistedDynamicToolMetadata,
};
use adam_context::keys::{
    SESSION_DYNAMIC_TOOL_METADATA_KEY, SESSION_ID_KEY, STEP_DYNAMIC_TOOL_METADATA_KEY,
    TURN_DYNAMIC_TOOL_METADATA_KEY,
};
use adam_context::{ContextReaderExt, SharedContext, context_key};
use adam_definitions::durable_callbacks::{
    DurableDynamicCallbackPhase, DurableDynamicCallbackReference, DurableDynamicLabelCallbacks,
    DurableDynamicToolCallbacks, LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
};
use adam_definitions::tool::{DynamicToolResult, ToolDefinition, ToolExecution};
use adam_harness::dynamic_tools::{
    DurableApprovalKeyCallback, DurableApprovalRequestCallback, DurableApprovalResponseCallback,
    DurableExecuteCallback, DurableToModelOutputCallback, replay_dynamic_tools,
};
use adam_harness::error::HarnessResult;
use adam_harness::execute_tool::HarnessToolDefinition;
use adam_protocol::{ModelMessage, StepStartedData};
use futures::future::join_all;

use crate::BoxError;
use crate::lifecycles::resolve_context::{
    DynamicEvaluationCapture, check_dynamic_evaluation_abort, evaluate_dynamic, restore_dynamic,
    validate_dynamic_restoration,
};
use crate::types::ResolvedDynamicToolResolver;

/// Prepared tools for the current runtime coordinate. This is not an evaluation skip cache.
///
/// The transient projection is per-container and never serialized.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedStepDynamicTools {
    pub coordinate: String,
    pub metadata: Vec<CurrentDynamicToolMetadata>,
}

context_key!(
    transient
    /// In-process projection of the tools prepared for the current model call.
    pub static RESOLVED_STEP_DYNAMIC_TOOLS_KEY: Option<ResolvedStepDynamicTools> =
        "eve.internal.resolvedStepDynamicTools"
);

/// eve's single-entry map key for a resolver that returned one `define_tool()` value.
pub const SINGLE_ENTRY_KEY: &str = "_single";

fn qualify_dynamic_tool_names(
    resolver: &ResolvedDynamicToolResolver,
    result: &DynamicToolResult,
) -> Vec<(String, String, Arc<ToolDefinition>)> {
    match result {
        DynamicToolResult::None => Vec::new(),
        DynamicToolResult::Single(entry) => vec![(
            resolver.slug.clone(),
            SINGLE_ENTRY_KEY.to_string(),
            entry.clone(),
        )],
        DynamicToolResult::Map(entries) => {
            let prefix = match resolver.extension_namespace.as_deref() {
                None => String::new(),
                Some(namespace) => format!("{namespace}__"),
            };
            entries
                .iter()
                .map(|(entry_key, entry)| {
                    (
                        format!("{prefix}{entry_key}"),
                        entry_key.clone(),
                        entry.clone(),
                    )
                })
                .collect()
        }
    }
}

/// Replays the prepared current-call metadata with its registered callback owners.
pub fn replay_prepared_dynamic_tools(
    metadata: &[CurrentDynamicToolMetadata],
    _resolvers: &[ResolvedDynamicToolResolver],
    session_id: &str,
) -> HarnessResult<Vec<HarnessToolDefinition>> {
    replay_dynamic_tools(metadata, session_id, DynamicToolCallbackScope::Step)
}

/// Rejects a resolver result that carries durable workflow execution.
fn assert_ordinary_tool(
    resolver: &ResolvedDynamicToolResolver,
    entry: &ToolDefinition,
) -> Result<(), BoxError> {
    if matches!(
        entry.execution,
        ToolExecution::Workflow { .. } | ToolExecution::Background { .. }
    ) {
        return Err(format!(
            "Dynamic tool resolver \"{}\" cannot return define_workflow_tool(). Workflow tools must be static tools; use define_tool() for dynamic entries.",
            resolver.source.logical_path
        )
        .into());
    }
    Ok(())
}

struct ValidateReferenceInput<'a> {
    name: &'a str,
    owner: &'a DynamicToolCallbackOwner,
    phase: DurableDynamicCallbackPhase,
    stamped: Option<&'a StampedDurableDynamicCallback>,
    required: bool,
    register: bool,
}

/// Registers one live callback and returns the reference that persists in its place.
///
/// eve additionally rejects unknown descriptor keys, a pre-release `stepId` descriptor, a
/// non-function `callback`, and a non-serializable closure. In adam a
/// [`StampedDurableDynamicCallback`] is a struct with a typed callback and an already-JSON
/// closure, so only the "missing but required" case can occur.
fn validate_reference(
    input: ValidateReferenceInput<'_>,
) -> Result<Option<DurableDynamicCallbackReference>, BoxError> {
    let schema_phase = matches!(
        input.phase,
        DurableDynamicCallbackPhase::InputSchema | DurableDynamicCallbackPhase::OutputSchema
    );
    let authoring_hint = if schema_phase {
        "Write the schema expression inline in define_tool() or use define_durable_schema() for a provider package."
    } else {
        "Author the callback inline in the resolver or use an adam durable callback helper."
    };
    let Some(stamped) = input.stamped else {
        if input.required {
            return Err(format!(
                "Dynamic tool \"{}\" callback \"{}\" does not have a durable descriptor. {authoring_hint}",
                input.name,
                input.phase.as_str()
            )
            .into());
        }
        return Ok(None);
    };
    if input.register {
        register_durable_dynamic_callback(stamped.callback.clone(), input.phase, input.owner);
    }
    Ok(Some(stamped.reference()))
}

/// Fills in a default durable stamp — an empty closure wrapping the entry's own live
/// implementation, ignoring the closure argument — for every behavioral callback the entry
/// carries but that was not already explicitly stamped (e.g. via `ToolDefinition::new_durable`,
/// for state that must survive replay).
///
/// eve's `dynamic-tool-transform.ts` stamps every zero-free-variable `defineTool()` callback —
/// `execute`, `toModelOutput`, `approvalKey`, the approval request/response policies, … — with
/// no authoring effort at all; adam has no build-time AST pass to hoist and stamp callback
/// bodies, so the same default is derived here instead, at validation time, from whatever the
/// entry already carries as a live `Arc<dyn Fn>`. This runs for every dynamic tool regardless of
/// which constructor built it, so an author who sets `to_model_output`/`approval_key`/`approval`
/// directly on the struct after `ToolDefinition::new(..)` (rather than through a durable-aware
/// builder) still gets a working, durable dynamic tool — see `agent/tools/dynamic-model-output.rs`
/// in the `agent-tools` fixture.
fn default_stamp_missing_callbacks(entry: &ToolDefinition) -> LiveDurableDynamicToolCallbacks {
    let mut live = entry.durable_callbacks.clone().unwrap_or_default();
    if live.execute.is_none() {
        let execute = match &entry.execution {
            ToolExecution::Inline(execute) | ToolExecution::BackgroundInline(execute) => {
                Some(execute.clone())
            }
            _ => None,
        };
        if let Some(execute) = execute {
            let stamped: DurableExecuteCallback =
                Arc::new(move |_closure, input, ctx| execute(input, ctx));
            live.execute = Some(StampedDurableDynamicCallback::new(
                stamped,
                adam_protocol::JsonObject::new(),
            ));
        }
    }
    if live.to_model_output.is_none()
        && let Some(to_model_output) = entry.to_model_output.clone()
    {
        let stamped: DurableToModelOutputCallback = Arc::new(move |_closure, output| {
            let future = to_model_output(output);
            Box::pin(async move { future.await.map_err(Into::into) })
        });
        live.to_model_output = Some(StampedDurableDynamicCallback::new(
            stamped,
            adam_protocol::JsonObject::new(),
        ));
    }
    if live.approval_key.is_none()
        && let Some(approval_key) = entry.approval_key.clone()
    {
        let stamped: DurableApprovalKeyCallback =
            Arc::new(move |_closure, input| Ok(approval_key(input)));
        live.approval_key = Some(StampedDurableDynamicCallback::new(
            stamped,
            adam_protocol::JsonObject::new(),
        ));
    }
    if live.approval_request.is_none()
        && let Some(approval) = entry.approval.as_ref()
    {
        let request_policy = approval.request_policy().clone();
        let stamped: DurableApprovalRequestCallback =
            Arc::new(move |_closure, context| request_policy(context));
        live.approval_request = Some(StampedDurableDynamicCallback::new(
            stamped,
            adam_protocol::JsonObject::new(),
        ));
    }
    if live.approval_response.is_none()
        && let Some(response_policy) = entry
            .approval
            .as_ref()
            .and_then(|approval| approval.response_policy().cloned())
    {
        let stamped: DurableApprovalResponseCallback =
            Arc::new(move |_closure, context| response_policy(context));
        live.approval_response = Some(StampedDurableDynamicCallback::new(
            stamped,
            adam_protocol::JsonObject::new(),
        ));
    }
    live
}

/// `validateDurableDynamicToolCallbacks`: validates and registers every stamped phase of one
/// dynamic tool, returning the persisted descriptor set.
pub fn validate_durable_dynamic_tool_callbacks(
    name: &str,
    entry: &ToolDefinition,
    owner: &DynamicToolCallbackOwner,
) -> Result<DurableDynamicToolCallbacks, BoxError> {
    validate_callbacks(name, entry, owner, true)
}

fn validate_callbacks(
    name: &str,
    entry: &ToolDefinition,
    owner: &DynamicToolCallbackOwner,
    register: bool,
) -> Result<DurableDynamicToolCallbacks, BoxError> {
    let live = default_stamp_missing_callbacks(entry);
    let has_approval = entry.approval.is_some();
    let has_approval_response = matches!(
        &entry.approval,
        Some(adam_definitions::approval::Approval::Configured {
            response: Some(_),
            ..
        })
    );
    let label = live.label.clone().unwrap_or_default();

    let reference = |phase, stamped: Option<&StampedDurableDynamicCallback>, required| {
        validate_reference(ValidateReferenceInput {
            register,
            name,
            owner,
            phase,
            stamped,
            required,
        })
    };

    let execute = reference(
        DurableDynamicCallbackPhase::Execute,
        live.execute.as_ref(),
        true,
    )?
    .expect("required references are present");
    let label_complete = reference(
        DurableDynamicCallbackPhase::LabelComplete,
        label.complete.as_ref(),
        false,
    )?;
    let label_delta = reference(
        DurableDynamicCallbackPhase::LabelDelta,
        label.delta.as_ref(),
        false,
    )?;
    let label_start = reference(
        DurableDynamicCallbackPhase::LabelStart,
        label.start.as_ref(),
        false,
    )?;
    let approval_key = reference(
        DurableDynamicCallbackPhase::ApprovalKey,
        live.approval_key.as_ref(),
        entry.approval_key.is_some(),
    )?;
    let approval_request = reference(
        DurableDynamicCallbackPhase::ApprovalRequest,
        live.approval_request.as_ref(),
        has_approval,
    )?;
    let approval_response = reference(
        DurableDynamicCallbackPhase::ApprovalResponse,
        live.approval_response.as_ref(),
        has_approval_response,
    )?;
    let to_model_output = reference(
        DurableDynamicCallbackPhase::ToModelOutput,
        live.to_model_output.as_ref(),
        entry.to_model_output.is_some(),
    )?;
    // adam schemas are plain JSON objects; a durable schema callback is only required when the
    // resolver stamped one (eve keys this off `hasSchemaValidator`).
    let input_schema = reference(
        DurableDynamicCallbackPhase::InputSchema,
        live.input_schema.as_ref(),
        false,
    )?;
    let output_schema = reference(
        DurableDynamicCallbackPhase::OutputSchema,
        live.output_schema.as_ref(),
        false,
    )?;

    let label = if label_complete.is_some() || label_delta.is_some() || label_start.is_some() {
        Some(DurableDynamicLabelCallbacks {
            complete: label_complete,
            delta: label_delta,
            start: label_start,
        })
    } else {
        None
    };
    Ok(DurableDynamicToolCallbacks {
        execute,
        input_schema,
        output_schema,
        label,
        approval_key,
        approval_request,
        approval_response,
        to_model_output,
    })
}

struct CreateMetadataInput<'a> {
    session_id: &'a str,
    capture: &'a DynamicEvaluationCapture,
    register: bool,
    scope: DynamicToolCallbackScope,
    entry: &'a ToolDefinition,
    entry_key: &'a str,
    name: &'a str,
    resolver: &'a ResolvedDynamicToolResolver,
}

fn create_metadata(input: CreateMetadataInput<'_>) -> Result<CurrentDynamicToolMetadata, BoxError> {
    let owner = DynamicToolCallbackOwner {
        session_id: input.session_id.to_string(),
        evaluation_id: Some(input.capture.id()),
        scope: input.scope,
        resolver_slug: input.resolver.slug.clone(),
        entry_key: input.entry_key.to_string(),
        name: input.name.to_string(),
    };
    let inline_behavior = input
        .entry
        .behavior
        .as_ref()
        .filter(|behavior| {
            matches!(
                behavior.handling,
                Some(adam_definitions::tool::CompiledToolHandling::Inline { .. })
            )
        })
        .cloned();
    if let Some(adam_definitions::tool::CompiledToolHandling::Inline {
        completion_on_abort_ms,
    }) = inline_behavior
        .as_ref()
        .and_then(|behavior| behavior.handling.as_ref())
        && (!(1..=adam_definitions::tool::MAX_TOOL_COMPLETION_ON_ABORT_MS)
            .contains(completion_on_abort_ms)
            || !matches!(input.entry.execution, ToolExecution::Inline(_)))
    {
        return Err(
            "Inline completionOnAbortMs must be 1..=60000 and requires an inline executor.".into(),
        );
    }
    Ok(CurrentDynamicToolMetadata {
        evaluation: Some(input.capture.clone()),
        callback_scope: Some(input.scope),
        requires_callback_restore: input.resolver.rebind_missing_callbacks,
        base: DynamicToolMetadataBase {
            approval_target: input.entry.approval_target,
            available_in_subagents: input.entry.available_in_subagents,
            name: input.name.to_string(),
            description: input.entry.description.clone(),
            execution: inline_behavior
                .as_ref()
                .map(|_| adam_context::dynamic_tool_metadata::DynamicToolExecution::Inline),
            behavior: inline_behavior,
            input_schema: input.entry.input_schema.clone(),
            output_schema: input.entry.output_schema.clone(),
            resolver_slug: input.resolver.slug.clone(),
            entry_key: input.entry_key.to_string(),
        },
        callbacks: validate_callbacks(input.name, input.entry, &owner, input.register)?,
    })
}

/// Inputs to ordinary tool evaluation. The coordinate identifies runtime work, not authored events.
pub struct EvaluateDynamicToolsInput<'a> {
    pub ctx: &'a SharedContext,
    pub resolvers: &'a [ResolvedDynamicToolResolver],
    pub step: &'a StepStartedData,
    pub messages: &'a [ModelMessage],
    pub channel_kind: Option<String>,
}

/// The framework's `tools/connection_search` slot, kept by older compiled artifacts. The
/// compiler reserves the slot, so no authored resolver can take this slug.
fn is_legacy_connection_search(resolver: &ResolvedDynamicToolResolver) -> bool {
    resolver.slug == "connection_search" && resolver.extension_namespace.is_none()
}

fn assert_not_connection_owned(name: &str, connections: &[String]) -> Result<(), BoxError> {
    for connection in connections {
        if name == connection || name.starts_with(&format!("{connection}__")) {
            return Err(format!(
                "Tool \"{name}\" belongs to connection \"{connection}\". Rename the tool or connection."
            ).into());
        }
    }
    Ok(())
}

/// Rebuilds tools for every model call while preserving earlier accepted callback owners.
pub async fn evaluate_dynamic_tools(input: EvaluateDynamicToolsInput<'_>) -> Result<(), BoxError> {
    let (registry, bundle) = {
        let context = input.ctx.lock();
        (
            context
                .get(&adam_tools::connections::CONNECTION_REGISTRY_KEY)
                .cloned(),
            context
                .get(&crate::runtime_context_keys::BUNDLE_KEY)
                .cloned(),
        )
    };
    if let (Some(registry), Some(bundle)) = (registry, bundle) {
        let connections = registry.connection_names();
        for name in bundle
            .tool_registry()
            .tools_by_name
            .keys()
            .map(String::as_str)
            .chain(
                bundle
                    .subagent_registry()
                    .prepared_tools
                    .iter()
                    .map(|tool| tool.name.as_str()),
            )
            .chain(
                bundle
                    .subagent_registry()
                    .dynamic_resolvers
                    .iter()
                    .map(|resolver| resolver.name.as_str()),
            )
        {
            assert_not_connection_owned(name, &connections)?;
        }
    }
    let session_id = input
        .ctx
        .lock()
        .get(&SESSION_ID_KEY)
        .cloned()
        .ok_or("Expected session identity while evaluating dynamic tools.")?;
    let outcomes = join_all(input.resolvers.iter().map(|resolver| {
        let session_id = &session_id;
        let input = &input;
        async move {
            let scope = format!("tools:{}", resolver.slug);
            let evaluation = evaluate_dynamic(
                input.ctx,
                &resolver.source,
                &scope,
                &resolver.definition,
                input.messages.to_vec(),
                input.channel_kind.clone(),
            )
            .await?;
            let (result, commit) = evaluation.into_parts();
            let named = qualify_dynamic_tool_names(resolver, &result);
            // Connections have already been replaced for this model call. Consult that live
            // registry here, never the dynamic tool/connection captures from the preceding call.
            let registry = input
                .ctx
                .lock()
                .get(&adam_tools::connections::CONNECTION_REGISTRY_KEY)
                .cloned();
            // The legacy framework discovery resolver returns connection-owned tools by design
            // (`<connection>__<tool>`); only authored resolvers may not claim those names.
            if let Some(registry) = registry.filter(|_| !is_legacy_connection_search(resolver)) {
                let connections = registry.connection_names();
                for (name, _, _) in &named {
                    assert_not_connection_owned(name, &connections)?;
                }
            }
            let mut metadata = Vec::with_capacity(named.len());
            for (name, entry_key, entry) in &named {
                assert_ordinary_tool(resolver, entry)?;
                metadata.push(create_metadata(CreateMetadataInput {
                    session_id,
                    capture: commit.capture(),
                    register: false,
                    scope: DynamicToolCallbackScope::Step,
                    entry,
                    entry_key,
                    name,
                    resolver,
                })?);
            }
            Ok::<_, BoxError>((resolver, named, metadata, commit))
        }
    }))
    .await;
    check_dynamic_evaluation_abort(input.ctx)?;
    let mut owners = std::collections::HashSet::new();
    let mut accepted = Vec::new();
    for outcome in outcomes {
        let (resolver, named, metadata, commit) = match outcome {
            Ok(value) => value,
            Err(error) => {
                tracing::error!(%error, "Dynamic tool evaluation failed; omitting its result.");
                continue;
            }
        };
        let (named, metadata): (Vec<_>, Vec<_>) = named
            .into_iter()
            .zip(metadata)
            .filter(|(_, entry)| owners.insert(entry.base.name.clone()))
            .unzip();
        accepted.push((resolver, named, metadata, commit));
    }
    let mut current = Vec::new();
    for (resolver, named, metadata, commit) in accepted {
        check_dynamic_evaluation_abort(input.ctx)?;
        for (name, entry_key, entry) in &named {
            create_metadata(CreateMetadataInput {
                session_id: &session_id,
                capture: commit.capture(),
                register: true,
                scope: DynamicToolCallbackScope::Step,
                entry,
                entry_key,
                name,
                resolver,
            })?;
        }
        commit.commit()?;
        current.extend(metadata);
    }
    check_dynamic_evaluation_abort(input.ctx)?;
    let mut guard = input.ctx.lock();
    guard.set(&SESSION_DYNAMIC_TOOL_METADATA_KEY, Vec::new());
    guard.set(&TURN_DYNAMIC_TOOL_METADATA_KEY, Vec::new());
    guard.set(
        &STEP_DYNAMIC_TOOL_METADATA_KEY,
        current
            .iter()
            .cloned()
            .map(PersistedDynamicToolMetadata::Current)
            .collect(),
    );
    guard.set_virtual_context(
        &RESOLVED_STEP_DYNAMIC_TOOLS_KEY,
        Some(ResolvedStepDynamicTools {
            coordinate: format!("{}:{}", input.step.turn_id, input.step.step_index),
            metadata: current,
        }),
    );
    Ok(())
}

/// Inputs for binding accepted metadata after a process/step boundary.
pub struct RestoreDynamicToolsInput<'a> {
    pub ctx: &'a SharedContext,
    pub resolvers: &'a [ResolvedDynamicToolResolver],
}

/// Reconstructs only missing accepted callbacks from their own saved frame and memo values.
/// No current contribution is evaluated, replaced, or pruned here.
pub async fn restore_dynamic_tools(input: RestoreDynamicToolsInput<'_>) -> Result<(), BoxError> {
    let (session_id, metadata) = {
        let guard = input.ctx.lock();
        let session_id = guard
            .get(&SESSION_ID_KEY)
            .cloned()
            .ok_or("Expected session identity while restoring dynamic tools.")?;
        let metadata = [
            &SESSION_DYNAMIC_TOOL_METADATA_KEY,
            &TURN_DYNAMIC_TOOL_METADATA_KEY,
            &STEP_DYNAMIC_TOOL_METADATA_KEY,
        ]
        .into_iter()
        .zip([
            DynamicToolCallbackScope::Session,
            DynamicToolCallbackScope::Turn,
            DynamicToolCallbackScope::Step,
        ])
        .flat_map(|(key, scope)| {
            guard
                .get(key)
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .map(move |entry| (scope, entry))
        })
        .collect::<Vec<_>>();
        (session_id, metadata)
    };
    for (slot_scope, persisted) in metadata {
        let PersistedDynamicToolMetadata::Current(metadata) = persisted else {
            tracing::warn!(
                "Skipping unavailable dynamic tool metadata without current descriptors."
            );
            continue;
        };
        let scope = metadata.callback_scope.unwrap_or(slot_scope);
        if !has_unregistered_durable_dynamic_callbacks(
            &[metadata.callbacks_ref()],
            &session_id,
            scope,
        ) {
            continue;
        }
        let resolver = input
            .resolvers
            .iter()
            .find(|resolver| resolver.slug == metadata.base.resolver_slug);
        let strict = metadata.requires_callback_restore
            || resolver.is_some_and(|resolver| resolver.rebind_missing_callbacks);
        if let Err(error) =
            restore_tool_metadata(input.ctx, &session_id, scope, &metadata, resolver).await
        {
            if strict {
                return Err(error);
            }
            // Keep this accepted descriptor unavailable; independently restorable tools still run.
            tracing::warn!(tool = %metadata.base.name, %error, "Dynamic tool callback restoration failed.");
        }
    }
    Ok(())
}

async fn restore_tool_metadata(
    ctx: &SharedContext,
    session_id: &str,
    scope: DynamicToolCallbackScope,
    metadata: &CurrentDynamicToolMetadata,
    resolver: Option<&ResolvedDynamicToolResolver>,
) -> Result<(), BoxError> {
    let capture = metadata
        .evaluation
        .as_ref()
        .ok_or("Accepted dynamic tool has no private evaluation capture.")?;
    let resolver =
        resolver.ok_or("Accepted dynamic tool's resolver is unavailable during restoration.")?;
    let memo_scope = format!("tools:{}", resolver.slug);
    validate_dynamic_restoration(
        ctx,
        &resolver.source,
        &memo_scope,
        &resolver.definition,
        capture,
    )?;
    let native = adam_tools::tools::connection_tools::restore_connection_tools_definition(
        &resolver.definition,
        &ctx.lock(),
        metadata.callbacks.approval_response.is_some(),
    )?;
    let result = match native {
        Some(result) => result,
        None => {
            restore_dynamic(
                ctx,
                &resolver.source,
                &memo_scope,
                &resolver.definition,
                capture,
            )
            .await?
        }
    };
    let named = qualify_dynamic_tool_names(resolver, &result);
    let (_, entry_key, entry) = named
        .iter()
        .find(|(name, key, _)| name == &metadata.base.name && key == &metadata.base.entry_key)
        .ok_or("Accepted dynamic tool is unavailable in its captured evaluation.")?;
    assert_ordinary_tool(resolver, entry)?;
    let restored = create_metadata(CreateMetadataInput {
        session_id,
        capture,
        register: false,
        scope,
        entry,
        entry_key,
        name: &metadata.base.name,
        resolver,
    })?;
    if restored.callbacks != metadata.callbacks {
        return Err(
            "Accepted dynamic tool's callback descriptors changed during restoration.".into(),
        );
    }
    create_metadata(CreateMetadataInput {
        session_id,
        capture,
        register: true,
        scope,
        entry,
        entry_key,
        name: &metadata.base.name,
        resolver,
    })?;
    Ok(())
}

#[cfg(test)]
fn current_metadata(persisted: &[PersistedDynamicToolMetadata]) -> Vec<CurrentDynamicToolMetadata> {
    persisted
        .iter()
        .filter_map(|entry| match entry {
            PersistedDynamicToolMetadata::Current(current) => Some(current.clone()),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
fn has_unregistered(
    metadata: &[CurrentDynamicToolMetadata],
    session_id: &str,
    scope: DynamicToolCallbackScope,
) -> bool {
    let refs: Vec<_> = metadata
        .iter()
        .map(CurrentDynamicToolMetadata::callbacks_ref)
        .collect();
    has_unregistered_durable_dynamic_callbacks(&refs, session_id, scope)
}

#[cfg(test)]
#[path = "dynamic_tool_approval_resume_tests.rs"]
mod approval_resume_tests;

#[cfg(test)]
#[path = "dynamic_tool_cold_replay_tests.rs"]
mod cold_replay_tests;

#[cfg(test)]
#[path = "dynamic_tool_lifecycle_parity_tests.rs"]
mod parity_tests;

#[cfg(test)]
#[path = "dynamic_tool_precedence_tests.rs"]
mod precedence_tests;

#[cfg(test)]
#[path = "dynamic_tool_transform_parity_tests.rs"]
mod transform_parity_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycles::test_support::*;
    use adam_context::ContextKey;
    use adam_definitions::tool::ToolOutcome;
    use adam_protocol::JsonValue;

    fn single(description: &str, closure: serde_json::Map<String, JsonValue>) -> DynamicToolResult {
        DynamicToolResult::Single(dynamic_tool(description, closure))
    }

    fn map(entries: &[(&str, &str)]) -> DynamicToolResult {
        DynamicToolResult::Map(
            entries
                .iter()
                .map(|(key, description)| {
                    (
                        (*key).to_string(),
                        dynamic_tool(description, serde_json::Map::new()),
                    )
                })
                .collect(),
        )
    }

    fn names(
        ctx: &SharedContext,
        key: &ContextKey<Vec<PersistedDynamicToolMetadata>>,
    ) -> Vec<String> {
        ctx.lock()
            .get(key)
            .cloned()
            .unwrap_or_default()
            .iter()
            .map(|entry| entry.name().to_string())
            .collect()
    }

    // -------------------------------------------------------------------------------------
    // dynamic tool naming
    // -------------------------------------------------------------------------------------

    #[tokio::test]
    async fn uses_file_slug_for_a_single_entry() {
        let ctx = test_context();
        let resolver = tool_resolver("weather", |_| Ok(single("Weather", serde_json::Map::new())));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY), ["weather"]);
    }

    #[tokio::test]
    async fn uses_the_bare_key_for_a_map_entry() {
        let ctx = test_context();
        let resolver = tool_resolver("pack", |_| Ok(map(&[("lookup", "Lookup")])));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY), ["lookup"]);
    }

    #[tokio::test]
    async fn uses_bare_keys_for_multiple_map_entries() {
        let ctx = test_context();
        let resolver = tool_resolver("pack", |_| Ok(map(&[("alpha", "A"), ("beta", "B")])));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(
            names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY),
            ["alpha", "beta"]
        );
    }

    #[tokio::test]
    async fn handles_empty_entries_no_tools_produced() {
        let ctx = test_context();
        let resolver = tool_resolver("pack", |_| Ok(DynamicToolResult::Map(Default::default())));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY).is_empty());
    }

    #[tokio::test]
    async fn prefixes_map_entries_with_the_mount_namespace_for_an_extension_resolver() {
        let ctx = test_context();
        let mut resolver = tool_resolver("pack", |_| Ok(map(&[("lookup", "Lookup")])));
        resolver.extension_namespace = Some("ext".into());
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(
            names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY),
            ["ext__lookup"]
        );
    }

    // -------------------------------------------------------------------------------------
    // durable callback capture validation
    // -------------------------------------------------------------------------------------

    #[tokio::test]
    async fn preserves_json_values_in_the_persisted_closure() {
        let ctx = test_context();
        let mut closure = serde_json::Map::new();
        closure.insert("city".into(), JsonValue::String("Paris".into()));
        closure.insert("n".into(), JsonValue::from(3));
        let captured = closure.clone();
        let resolver = tool_resolver("weather", move |_| Ok(single("Weather", captured.clone())));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let metadata = ctx
            .lock()
            .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
            .cloned()
            .unwrap();
        let PersistedDynamicToolMetadata::Current(current) = &metadata[0] else {
            panic!("expected current metadata");
        };
        assert_eq!(current.callbacks.execute.closure, closure);
    }

    /// `ToolDefinition::new` now stamps `durable_callbacks.execute` with an empty closure by
    /// default (eve's zero-free-variable fast path — `dynamic-tool-transform.ts` hoists and
    /// stamps a callback that references nothing captured with no authoring effort), so a
    /// resolver that returns a plain `ToolDefinition::new(..)` tool — like
    /// `agent/tools/call_child.rs` used to before it adopted `new_durable` — is a valid dynamic
    /// tool, not rejected.
    #[tokio::test]
    async fn accepts_a_plain_new_tool_with_its_default_empty_closure() {
        let owner = DynamicToolCallbackOwner {
            evaluation_id: None,
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Step,
            resolver_slug: "weather".into(),
            entry_key: SINGLE_ENTRY_KEY.into(),
            name: "weather".into(),
        };
        let definition = adam_definitions::tool::ToolDefinition::new(
            "Weather",
            adam_protocol::JsonObject::new(),
            std::sync::Arc::new(|_input, _ctx| {
                Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })
            }),
        );
        let callbacks = validate_durable_dynamic_tool_callbacks("weather", &definition, &owner)
            .expect("new's default-stamped execute callback is accepted");
        assert_eq!(callbacks.execute.closure, adam_protocol::JsonObject::new());
    }

    /// `default_stamp_missing_callbacks` (used by `validate_durable_dynamic_tool_callbacks`)
    /// derives `execute` from the entry's own live closure even when `durable_callbacks` was
    /// left unset entirely — a `ToolDefinition` built by direct struct construction rather than
    /// through `new`/`new_durable` — matching eve's zero-free-variable fast path, which stamps
    /// every authored `defineTool()` callback regardless of how it was written.
    #[tokio::test]
    async fn defaults_the_execute_descriptor_even_without_using_new_or_new_durable() {
        let owner = DynamicToolCallbackOwner {
            evaluation_id: None,
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Step,
            resolver_slug: "weather".into(),
            entry_key: SINGLE_ENTRY_KEY.into(),
            name: "weather".into(),
        };
        let mut definition = adam_definitions::tool::ToolDefinition::new(
            "Weather",
            adam_protocol::JsonObject::new(),
            std::sync::Arc::new(|_input, _ctx| {
                Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })
            }),
        );
        definition.durable_callbacks = None;
        let callbacks = validate_durable_dynamic_tool_callbacks("weather", &definition, &owner)
            .expect("execute is derived from the entry's own live closure");
        assert_eq!(callbacks.execute.closure, adam_protocol::JsonObject::new());
    }

    /// Validation still enforces the descriptor's presence (defense in depth): a dynamic tool
    /// whose `execution` carries no live closure to derive a default from (a framework-native
    /// tool, which authored dynamic resolvers never construct) is still rejected.
    #[tokio::test]
    async fn still_rejects_a_tool_with_no_derivable_execute() {
        let owner = DynamicToolCallbackOwner {
            evaluation_id: None,
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Step,
            resolver_slug: "weather".into(),
            entry_key: SINGLE_ENTRY_KEY.into(),
            name: "weather".into(),
        };
        let mut definition = adam_definitions::tool::ToolDefinition::new(
            "Weather",
            adam_protocol::JsonObject::new(),
            std::sync::Arc::new(|_input, _ctx| {
                Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })
            }),
        );
        definition.execution = adam_definitions::tool::ToolExecution::Native;
        definition.durable_callbacks = None;
        let error = validate_durable_dynamic_tool_callbacks("weather", &definition, &owner)
            .expect_err("an execution with no live closure to derive from is rejected");
        assert!(
            error
                .to_string()
                .contains("does not have a durable descriptor")
        );
    }

    /// `to_model_output` set directly on the struct after `ToolDefinition::new` (rather than via
    /// a durable-aware builder) still gets a default durable stamp — the exact shape
    /// `agent/tools/dynamic-model-output.rs` in the `agent-tools` fixture uses, which previously
    /// made the resolver's whole result rejected with "does not have a durable descriptor" for
    /// `toModelOutput` even though `execute` was fine.
    #[tokio::test]
    async fn defaults_the_to_model_output_descriptor_when_set_after_construction() {
        let owner = DynamicToolCallbackOwner {
            evaluation_id: None,
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Step,
            resolver_slug: "weather".into(),
            entry_key: SINGLE_ENTRY_KEY.into(),
            name: "weather".into(),
        };
        let mut definition = adam_definitions::tool::ToolDefinition::new(
            "Weather",
            adam_protocol::JsonObject::new(),
            std::sync::Arc::new(|_input, _ctx| {
                Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })
            }),
        );
        definition.to_model_output = Some(std::sync::Arc::new(|output: JsonValue| {
            Box::pin(async move {
                Ok::<_, adam_definitions::tool::ToolError>(
                    adam_definitions::tool::ToolModelOutput::json(output),
                )
            })
        }));
        let callbacks = validate_durable_dynamic_tool_callbacks("weather", &definition, &owner)
            .expect("to_model_output is derived from the entry's own live closure");
        assert!(callbacks.to_model_output.is_some());
    }

    /// Same as above, for `approval_key` set directly on the struct.
    #[tokio::test]
    async fn defaults_the_approval_key_descriptor_when_set_after_construction() {
        let owner = DynamicToolCallbackOwner {
            evaluation_id: None,
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Step,
            resolver_slug: "weather".into(),
            entry_key: SINGLE_ENTRY_KEY.into(),
            name: "weather".into(),
        };
        let mut definition = adam_definitions::tool::ToolDefinition::new(
            "Weather",
            adam_protocol::JsonObject::new(),
            std::sync::Arc::new(|_input, _ctx| {
                Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })
            }),
        );
        definition.approval_key = Some(std::sync::Arc::new(|_input: &JsonValue| "key".to_string()));
        let callbacks = validate_durable_dynamic_tool_callbacks("weather", &definition, &owner)
            .expect("approval_key is derived from the entry's own live closure");
        assert!(callbacks.approval_key.is_some());
    }

    /// Same as above, for `approval` (a `Policy`, exercising the request-only shape) set
    /// directly on the struct.
    #[tokio::test]
    async fn defaults_the_approval_request_descriptor_when_set_after_construction() {
        let owner = DynamicToolCallbackOwner {
            evaluation_id: None,
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Step,
            resolver_slug: "weather".into(),
            entry_key: SINGLE_ENTRY_KEY.into(),
            name: "weather".into(),
        };
        let mut definition = adam_definitions::tool::ToolDefinition::new(
            "Weather",
            adam_protocol::JsonObject::new(),
            std::sync::Arc::new(|_input, _ctx| {
                Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })
            }),
        );
        definition.approval = Some(adam_definitions::approval::Approval::Policy(
            std::sync::Arc::new(|_ctx| {
                Box::pin(async { Ok(adam_definitions::approval::ApprovalStatus::UserApproval) })
            }),
        ));
        let callbacks = validate_durable_dynamic_tool_callbacks("weather", &definition, &owner)
            .expect("the approval request policy is derived from the entry's own live closure");
        assert!(callbacks.approval_request.is_some());
        assert!(callbacks.approval_response.is_none());
    }

    /// `ToolDefinition::new_durable` is the authoring surface for a dynamic tool whose
    /// `execute` needs to carry state across replay: it stamps a durable descriptor with the
    /// caller-supplied closure snapshot instead of `new`'s empty one.
    #[tokio::test]
    async fn accepts_a_tool_built_with_new_durable() {
        let owner = DynamicToolCallbackOwner {
            evaluation_id: None,
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Step,
            resolver_slug: "weather".into(),
            entry_key: SINGLE_ENTRY_KEY.into(),
            name: "weather".into(),
        };
        let mut closure = adam_protocol::JsonObject::new();
        closure.insert("city".into(), JsonValue::String("Paris".into()));
        let definition = adam_definitions::tool::ToolDefinition::new_durable(
            "Weather",
            adam_protocol::JsonObject::new(),
            closure.clone(),
            std::sync::Arc::new(|closure, _input, _ctx| {
                Box::pin(async move { Ok(ToolOutcome::Value(JsonValue::Object(closure))) })
            }),
        );
        let callbacks = validate_durable_dynamic_tool_callbacks("weather", &definition, &owner)
            .expect("a stamped execute callback is accepted");
        assert_eq!(callbacks.execute.closure, closure);
    }

    // -------------------------------------------------------------------------------------
    // dispatchDynamicToolEvent
    // -------------------------------------------------------------------------------------

    #[tokio::test]
    async fn stores_the_current_model_calls_tools() {
        let ctx = test_context();
        let resolver = tool_resolver("weather", |_| Ok(single("Weather", serde_json::Map::new())));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY), ["weather"]);
        assert!(names(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY).is_empty());
        assert!(names(&ctx, &TURN_DYNAMIC_TOOL_METADATA_KEY).is_empty());
    }

    #[tokio::test]
    async fn replaces_tools_from_the_same_resolver_slug_last_write_wins() {
        let ctx = test_context();
        let first = tool_resolver("weather", |_| Ok(map(&[("alpha", "A")])));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: std::slice::from_ref(&first),
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let second = tool_resolver("weather", |_| Ok(map(&[("beta", "B")])));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[second],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY), ["beta"]);
    }

    #[tokio::test]
    async fn keeps_the_first_resolver_when_two_resolvers_emit_the_same_name() {
        let ctx = test_context();
        let first = tool_resolver("a", |_| Ok(map(&[("shared", "A")])));
        let second = tool_resolver("b", |_| Ok(map(&[("shared", "B")])));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[first, second],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let metadata = ctx
            .lock()
            .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
            .cloned()
            .unwrap();
        let metadata = current_metadata(&metadata);
        assert_eq!(metadata.len(), 1);
        assert_eq!(metadata[0].base.description, "A");
        assert_eq!(metadata[0].base.resolver_slug, "a");
    }

    #[tokio::test]
    async fn resolver_returning_null_produces_no_tools() {
        let ctx = test_context();
        let resolver = tool_resolver("weather", |_| Ok(DynamicToolResult::None));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY).is_empty());
    }

    #[tokio::test]
    async fn resolver_throwing_is_logged_and_skipped_other_resolvers_still_work() {
        let ctx = test_context();
        let failing = tool_resolver("bad", |_| Err("boom".into()));
        let working = tool_resolver("good", |_| Ok(map(&[("ok", "Ok")])));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[failing, working],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY), ["ok"]);
    }

    #[tokio::test]
    async fn rejects_a_workflow_tool_returned_by_a_resolver() {
        let ctx = test_context();
        let resolver = tool_resolver("workflowy", |_| {
            let mut definition = adam_definitions::tool::ToolDefinition::new(
                "Workflow",
                adam_protocol::JsonObject::new(),
                std::sync::Arc::new(|_input, _ctx| {
                    Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })
                }),
            );
            definition.execution = adam_definitions::tool::ToolExecution::Workflow {
                workflow_id: "workflow//x//execute".into(),
                execute: std::sync::Arc::new(|_input, _ctx| {
                    Box::pin(async { Ok(ToolOutcome::Value(JsonValue::Null)) })
                }),
            };
            Ok(DynamicToolResult::Single(std::sync::Arc::new(definition)))
        });
        // A failing resolver is skipped whole, so the durable slot stays empty.
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY).is_empty());
    }

    #[tokio::test]
    async fn reevaluates_for_every_model_call_even_at_the_same_runtime_coordinate() {
        let ctx = test_context();
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let resolver = tool_resolver("weather", move |_| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(single("Weather", serde_json::Map::new()))
        });
        let event = step_started_data("turn_1", 0);
        for _ in 0..2 {
            evaluate_dynamic_tools(EvaluateDynamicToolsInput {
                ctx: &ctx,
                resolvers: std::slice::from_ref(&resolver),
                step: &event,
                messages: &[],
                channel_kind: None,
            })
            .await
            .unwrap();
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY), ["weather"]);
    }

    #[tokio::test]
    async fn restores_cached_step_tools_after_virtual_context_is_cleared() {
        let ctx = test_context();
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let resolver = tool_resolver("weather", move |_| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(single("Weather", serde_json::Map::new()))
        });
        let event = step_started_data("turn_1", 0);
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: std::slice::from_ref(&resolver),
            step: &event,
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        ctx.lock().clear_virtual_context();
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: std::slice::from_ref(&resolver),
            step: &event,
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        // The memo is virtual, so the resolver re-runs after a step boundary.
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY), ["weather"]);
    }

    #[tokio::test]
    async fn resolves_a_new_step_coordinate_again() {
        let ctx = test_context();
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let resolver = tool_resolver("weather", move |_| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(single("Weather", serde_json::Map::new()))
        });
        for index in 0..2 {
            evaluate_dynamic_tools(EvaluateDynamicToolsInput {
                ctx: &ctx,
                resolvers: std::slice::from_ref(&resolver),
                step: &step_started_data("turn_1", index),
                messages: &[],
                channel_kind: None,
            })
            .await
            .unwrap();
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    // -------------------------------------------------------------------------------------
    // replayDynamicSessionTools
    // -------------------------------------------------------------------------------------

    #[tokio::test]
    async fn reconstructs_tool_with_registered_callback_and_closure_vars() {
        let ctx = test_context();
        let mut closure = serde_json::Map::new();
        closure.insert("city".into(), JsonValue::String("Paris".into()));
        let captured = closure.clone();
        let resolver = tool_resolver("weather", move |_| Ok(single("Weather", captured.clone())));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let metadata = current_metadata(
            &ctx.lock()
                .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
                .cloned()
                .unwrap(),
        );
        let tools = replay_prepared_dynamic_tools(&metadata, &[], &session_id_of(&ctx)).unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].name, "weather");
        assert_eq!(tools[0].description, "Weather");
    }

    #[tokio::test]
    async fn fails_execution_closed_when_the_registered_callback_is_unavailable() {
        let ctx = test_context();
        let resolver = tool_resolver("weather", |_| Ok(single("Weather", serde_json::Map::new())));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            step: &step_started_data("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let metadata = current_metadata(
            &ctx.lock()
                .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
                .cloned()
                .unwrap(),
        );
        // A different session has no bindings for this owner.
        let tools = replay_prepared_dynamic_tools(&metadata, &[], "other-session").unwrap();
        assert!(tools[0].execute.is_some());
        assert!(has_unregistered(
            &metadata,
            "other-session",
            DynamicToolCallbackScope::Step
        ));
    }
    #[tokio::test]
    async fn a_missing_authored_resolver_does_not_block_an_independent_captured_tool() {
        let ctx = test_context();
        let unavailable = tool_resolver("unavailable", |_| {
            Ok(single("Unavailable", Default::default()))
        });
        let safe = tool_resolver("safe", |_| Ok(single("Safe", Default::default())));
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[unavailable, safe.clone()],
            step: &step_started_data("turn", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let saved = ctx
            .lock()
            .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
            .cloned()
            .unwrap();
        let metadata = current_metadata(&saved);
        let session_id = session_id_of(&ctx);
        adam_context::durable_callbacks::clear_durable_dynamic_callbacks(&session_id, None);
        restore_dynamic_tools(RestoreDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[safe],
        })
        .await
        .unwrap();
        assert!(has_unregistered(
            &metadata[..1],
            &session_id,
            DynamicToolCallbackScope::Step
        ));
        assert!(!has_unregistered(
            &metadata[1..],
            &session_id,
            DynamicToolCallbackScope::Step
        ));
        assert_eq!(
            ctx.lock().get(&STEP_DYNAMIC_TOOL_METADATA_KEY).unwrap(),
            &saved
        );
    }

    #[tokio::test]
    async fn a_missing_framework_resolver_remains_strict_from_its_saved_metadata() {
        let ctx = test_context();
        let mut resolver =
            tool_resolver("framework", |_| Ok(single("Framework", Default::default())));
        resolver.rebind_missing_callbacks = true;
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            step: &step_started_data("turn", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let saved = ctx
            .lock()
            .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
            .cloned()
            .unwrap();
        assert!(current_metadata(&saved)[0].requires_callback_restore);
        adam_context::durable_callbacks::clear_durable_dynamic_callbacks(
            &session_id_of(&ctx),
            None,
        );
        assert!(
            restore_dynamic_tools(RestoreDynamicToolsInput {
                ctx: &ctx,
                resolvers: &[]
            })
            .await
            .is_err()
        );
        assert_eq!(
            ctx.lock().get(&STEP_DYNAMIC_TOOL_METADATA_KEY).unwrap(),
            &saved
        );
    }
    #[tokio::test]
    async fn cancellation_after_a_resolver_returns_preserves_the_accepted_tool_set() {
        let ctx = test_context();
        let old = tool_resolver("old", |_| Ok(single("Old", Default::default())));
        let step = step_started_data("turn", 0);
        evaluate_dynamic_tools(EvaluateDynamicToolsInput {
            ctx: &ctx,
            resolvers: &[old],
            step: &step,
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let saved = ctx
            .lock()
            .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
            .cloned()
            .unwrap();
        let abort = adam_definitions::CancelToken::new();
        crate::lifecycles::resolve_context::prepare_dynamic_revision(
            &ctx,
            "revision",
            Some(abort.clone()),
        );
        let cancelled = tool_resolver("new", move |_| {
            abort.cancel();
            Ok(DynamicToolResult::None)
        });
        assert!(
            evaluate_dynamic_tools(EvaluateDynamicToolsInput {
                ctx: &ctx,
                resolvers: &[cancelled],
                step: &step,
                messages: &[],
                channel_kind: None
            })
            .await
            .is_err()
        );
        assert_eq!(
            ctx.lock().get(&STEP_DYNAMIC_TOOL_METADATA_KEY).unwrap(),
            &saved
        );
    }
}
