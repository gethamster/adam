//! Dynamic tool resolution and durable-callback registration (`context/dynamic-tool-lifecycle.ts`).
//!
//! Rust's typed [`DynamicToolResult`] removes eve's `isBrandedToolEntry` runtime branding checks
//! and the "unbranded value" / "non-object return" errors that went with them: a resolver that
//! does not return `define_tool()` values cannot compile. Everything else — name qualification,
//! callback validation and registration, per-scope durable keys, the step-resolution cache, and
//! the revision/rebind refresh paths — is ported verbatim.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_context::durable_callbacks::{
    DynamicToolCallbackOwner, DynamicToolCallbackResolver, DynamicToolCallbackScope,
    clear_durable_dynamic_callbacks, has_unregistered_durable_dynamic_callbacks,
    register_durable_dynamic_callback,
};
use adam_context::dynamic_tool_metadata::{
    CurrentDynamicToolMetadata, DynamicToolMetadataBase, PersistedDynamicToolMetadata,
    is_current_dynamic_tool_metadata, to_current_dynamic_tool_metadata_list,
};
use adam_context::keys::{
    SESSION_DYNAMIC_TOOL_METADATA_KEY, SESSION_DYNAMIC_TOOL_RUNTIME_REVISION_KEY, SESSION_ID_KEY,
    STEP_DYNAMIC_TOOL_METADATA_KEY, TURN_DYNAMIC_TOOL_METADATA_KEY,
};
use adam_context::{ContextKey, ContextReaderExt, SharedContext, context_key};
use adam_definitions::durable_callbacks::{
    DurableDynamicCallbackPhase, DurableDynamicCallbackReference, DurableDynamicLabelCallbacks,
    DurableDynamicToolCallbacks, LiveDurableDynamicToolCallbacks, StampedDurableDynamicCallback,
};
use adam_definitions::dynamic::{ALLOWED_DYNAMIC_TOOL_EVENTS, DynamicEvent};
use adam_definitions::tool::{DynamicToolResult, ToolDefinition, ToolExecution};
use adam_harness::dynamic_tools::{
    DurableApprovalKeyCallback, DurableApprovalRequestCallback, DurableApprovalResponseCallback,
    DurableExecuteCallback, DurableToModelOutputCallback, replay_dynamic_tools,
};
use adam_harness::error::HarnessResult;
use adam_harness::execute_tool::HarnessToolDefinition;
use adam_protocol::{ModelMessage, StepStartedData, StreamEventBody};
use futures::future::join_all;

use crate::BoxError;
use crate::lifecycles::resolve_context::build_lifecycle_resolve_context;
use crate::types::ResolvedDynamicToolResolver;

/// Step-scoped resolution memo, keyed by `turnId:stepIndex`.
///
/// eve keys a module-level `WeakMap` on the ALS context object; the equivalent here is a
/// transient context slot, which is per-container and never serialized.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedStepDynamicTools {
    pub coordinate: String,
    pub metadata: Vec<CurrentDynamicToolMetadata>,
}

context_key!(
    transient
    /// In-process memo of the step-scoped dynamic tools already resolved for one step
    /// coordinate (eve's `resolvedStepTools` WeakMap).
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

/// Kept as the session-specific entry point for existing runtime consumers.
pub fn replay_dynamic_session_tools(
    metadata: &[CurrentDynamicToolMetadata],
    _resolvers: &[ResolvedDynamicToolResolver],
    session_id: &str,
) -> HarnessResult<Vec<HarnessToolDefinition>> {
    replay_dynamic_tools(metadata, session_id, DynamicToolCallbackScope::Session)
}

fn durable_key_for_event(
    event: DynamicEvent,
) -> &'static ContextKey<Vec<PersistedDynamicToolMetadata>> {
    match event {
        DynamicEvent::SessionStarted => &SESSION_DYNAMIC_TOOL_METADATA_KEY,
        DynamicEvent::TurnStarted => &TURN_DYNAMIC_TOOL_METADATA_KEY,
        DynamicEvent::StepStarted => &STEP_DYNAMIC_TOOL_METADATA_KEY,
    }
}

fn scope_for_event(event: DynamicEvent) -> DynamicToolCallbackScope {
    match event {
        DynamicEvent::SessionStarted => DynamicToolCallbackScope::Session,
        DynamicEvent::TurnStarted => DynamicToolCallbackScope::Turn,
        DynamicEvent::StepStarted => DynamicToolCallbackScope::Step,
    }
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
    register_durable_dynamic_callback(stamped.callback.clone(), input.phase, input.owner);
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
    scope: DynamicToolCallbackScope,
    entry: &'a ToolDefinition,
    entry_key: &'a str,
    name: &'a str,
    resolver: &'a ResolvedDynamicToolResolver,
}

fn create_metadata(input: CreateMetadataInput<'_>) -> Result<CurrentDynamicToolMetadata, BoxError> {
    let owner = DynamicToolCallbackOwner {
        session_id: input.session_id.to_string(),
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
        callbacks: validate_durable_dynamic_tool_callbacks(input.name, input.entry, &owner)?,
    })
}

/// Runs every matching resolver concurrently and collects their metadata.
///
/// A resolver that fails is skipped whole (its partial result never lands); a name collision
/// between two resolvers is fatal, exactly as in eve.
async fn resolve_tools_from_event(
    ctx: &SharedContext,
    resolvers: &[ResolvedDynamicToolResolver],
    event: &StreamEventBody,
    event_name: DynamicEvent,
    messages: &[ModelMessage],
    channel_kind: Option<String>,
) -> Result<Vec<CurrentDynamicToolMetadata>, BoxError> {
    let session_id = ctx
        .lock()
        .get(&SESSION_ID_KEY)
        .cloned()
        .ok_or("Expected \"eve.sessionId\" in context while resolving dynamic tools.")?;
    let scope = scope_for_event(event_name);
    let resolve_ctx =
        build_lifecycle_resolve_context(ctx, messages.to_vec(), channel_kind.clone())?;
    let event_value = serde_json::to_value(event)?;

    let outcomes = join_all(resolvers.iter().map(|resolver| {
        let resolve_ctx = resolve_ctx.clone();
        let event_value = event_value.clone();
        let session_id = session_id.clone();
        async move {
            let Some(handler) = resolver.definition.handler(event_name) else {
                return Ok(None);
            };
            clear_durable_dynamic_callbacks(
                &session_id,
                Some(&DynamicToolCallbackResolver {
                    scope,
                    resolver_slug: resolver.slug.clone(),
                }),
            );
            let outcome = async {
                let raw_result = handler(event_value, resolve_ctx).await?;
                let named = qualify_dynamic_tool_names(resolver, &raw_result);
                for (_, _, entry) in &named {
                    assert_ordinary_tool(resolver, entry)?;
                }
                if named.is_empty() {
                    return Ok::<_, BoxError>(None);
                }
                let mut metadata = Vec::with_capacity(named.len());
                for (name, entry_key, entry) in &named {
                    metadata.push(create_metadata(CreateMetadataInput {
                        session_id: &session_id,
                        scope,
                        entry,
                        entry_key,
                        name,
                        resolver,
                    })?);
                }
                Ok(Some((resolver, metadata)))
            }
            .await;
            if outcome.is_err() {
                clear_durable_dynamic_callbacks(
                    &session_id,
                    Some(&DynamicToolCallbackResolver {
                        scope,
                        resolver_slug: resolver.slug.clone(),
                    }),
                );
            }
            outcome
        }
    }))
    .await;

    let mut metadata = Vec::new();
    let mut dynamic_tool_owners: BTreeMap<String, String> = BTreeMap::new();
    for outcome in outcomes {
        let resolved = match outcome {
            Err(error) => {
                tracing::error!(
                    event = event.event_type(),
                    %error,
                    "Dynamic tool resolver failed — skipping its complete result."
                );
                continue;
            }
            Ok(None) => continue,
            Ok(Some(resolved)) => resolved,
        };
        let (resolver, entries) = resolved;
        for entry in &entries {
            if let Some(previous_owner) = dynamic_tool_owners.get(&entry.base.name)
                && previous_owner != &resolver.slug
            {
                return Err(format!(
                    "Dynamic tool \"{}\" from resolver \"{}\" collides with dynamic resolver \"{previous_owner}\". Namespace the map key manually.",
                    entry.base.name, resolver.slug
                )
                .into());
            }
            dynamic_tool_owners.insert(entry.base.name.clone(), resolver.slug.clone());
        }
        metadata.extend(entries);
    }
    Ok(metadata)
}

fn step_coordinate(event: &StepStartedData) -> String {
    format!("{}:{}", event.turn_id, event.step_index)
}

fn store_resolved_step_tools(
    ctx: &SharedContext,
    event: &StepStartedData,
    metadata: Vec<CurrentDynamicToolMetadata>,
) {
    let mut guard = ctx.lock();
    guard.set(
        &STEP_DYNAMIC_TOOL_METADATA_KEY,
        metadata
            .iter()
            .cloned()
            .map(PersistedDynamicToolMetadata::Current)
            .collect(),
    );
    guard.set_virtual_context(
        &RESOLVED_STEP_DYNAMIC_TOOLS_KEY,
        Some(ResolvedStepDynamicTools {
            coordinate: step_coordinate(event),
            metadata,
        }),
    );
}

/// Inputs shared by the step-scoped entry points.
pub struct StepDynamicToolsInput<'a> {
    pub ctx: &'a SharedContext,
    pub resolvers: &'a [ResolvedDynamicToolResolver],
    pub event: &'a StepStartedData,
    pub messages: &'a [ModelMessage],
    pub channel_kind: Option<String>,
}

/// Resolves step-scoped tools once for one internal policy/model pass.
pub async fn resolve_step_dynamic_tools(input: StepDynamicToolsInput<'_>) -> Result<(), BoxError> {
    let coordinate = step_coordinate(input.event);
    let cached = input
        .ctx
        .lock()
        .get(&RESOLVED_STEP_DYNAMIC_TOOLS_KEY)
        .cloned()
        .flatten();
    if let Some(cached) = cached
        && cached.coordinate == coordinate
    {
        input.ctx.lock().set(
            &STEP_DYNAMIC_TOOL_METADATA_KEY,
            cached
                .metadata
                .into_iter()
                .map(PersistedDynamicToolMetadata::Current)
                .collect(),
        );
        return Ok(());
    }

    let matching = matching_resolvers(input.resolvers, DynamicEvent::StepStarted);
    let metadata = if matching.is_empty() {
        Vec::new()
    } else {
        resolve_tools_from_event(
            input.ctx,
            &matching,
            &StreamEventBody::StepStarted(input.event.clone()),
            DynamicEvent::StepStarted,
            input.messages,
            input.channel_kind.clone(),
        )
        .await?
    };
    store_resolved_step_tools(input.ctx, input.event, metadata);
    Ok(())
}

/// Converts persisted step metadata before any approval replay can read it.
pub async fn prepare_persisted_step_dynamic_tool_metadata(
    input: StepDynamicToolsInput<'_>,
) -> Result<(), BoxError> {
    let persisted = {
        let guard = input.ctx.lock();
        guard
            .get(&SESSION_ID_KEY)
            .ok_or("Expected \"eve.sessionId\" in context while preparing dynamic tools.")?;
        guard
            .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
            .cloned()
            .unwrap_or_default()
    };
    let event = input.event.clone();
    let ctx = input.ctx;
    resolve_step_dynamic_tools(input).await?;
    let resolved = ctx
        .lock()
        .get(&STEP_DYNAMIC_TOOL_METADATA_KEY)
        .cloned()
        .unwrap_or_default();
    // Keep the ORIGINAL descriptor set and closure/instance data. In particular, do
    // not add an older tool absent from the latest persisted metadata.
    let converted = to_current_dynamic_tool_metadata_list(&persisted, &current_metadata(&resolved))
        .map_err(|error| Box::new(error) as BoxError)?;
    store_resolved_step_tools(ctx, &event, converted);
    Ok(())
}

fn current_metadata(persisted: &[PersistedDynamicToolMetadata]) -> Vec<CurrentDynamicToolMetadata> {
    persisted
        .iter()
        .filter(|entry| is_current_dynamic_tool_metadata(entry))
        .map(|entry| match entry {
            PersistedDynamicToolMetadata::Current(current) => current.clone(),
            _ => unreachable!("filtered to current metadata"),
        })
        .collect()
}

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

fn matching_resolvers(
    resolvers: &[ResolvedDynamicToolResolver],
    event: DynamicEvent,
) -> Vec<ResolvedDynamicToolResolver> {
    resolvers
        .iter()
        .filter(|resolver| {
            resolver
                .event_names
                .iter()
                .any(|name| name == event.as_str())
        })
        .cloned()
        .collect()
}

/// Inputs to [`dispatch_dynamic_tool_event`].
pub struct DispatchDynamicToolEventInput<'a> {
    pub ctx: &'a SharedContext,
    pub resolvers: &'a [ResolvedDynamicToolResolver],
    pub event: &'a StreamEventBody,
    pub messages: &'a [ModelMessage],
    pub channel_kind: Option<String>,
}

/// `dispatchDynamicToolEvent`.
pub async fn dispatch_dynamic_tool_event(
    input: DispatchDynamicToolEventInput<'_>,
) -> Result<(), BoxError> {
    if matches!(input.event, StreamEventBody::SessionCompleted) {
        let session_id = input.ctx.lock().get(&SESSION_ID_KEY).cloned();
        if let Some(session_id) = session_id {
            clear_durable_dynamic_callbacks(&session_id, None);
        }
        return Ok(());
    }
    let Some(event_name) = DynamicEvent::parse(input.event.event_type())
        .filter(|event| ALLOWED_DYNAMIC_TOOL_EVENTS.contains(event))
    else {
        return Ok(());
    };
    if let StreamEventBody::StepStarted(data) = input.event {
        return resolve_step_dynamic_tools(StepDynamicToolsInput {
            ctx: input.ctx,
            resolvers: input.resolvers,
            event: data,
            messages: input.messages,
            channel_kind: input.channel_kind,
        })
        .await;
    }

    if event_name == DynamicEvent::TurnStarted {
        input
            .ctx
            .lock()
            .set(&STEP_DYNAMIC_TOOL_METADATA_KEY, Vec::new());
    }
    let matching = matching_resolvers(input.resolvers, event_name);
    let metadata = if matching.is_empty() {
        Vec::new()
    } else {
        resolve_tools_from_event(
            input.ctx,
            &matching,
            input.event,
            event_name,
            input.messages,
            input.channel_kind.clone(),
        )
        .await?
    };
    let durable_key = durable_key_for_event(event_name);

    if event_name == DynamicEvent::SessionStarted {
        input.ctx.lock().set(
            &SESSION_DYNAMIC_TOOL_METADATA_KEY,
            metadata
                .into_iter()
                .map(PersistedDynamicToolMetadata::Current)
                .collect(),
        );
        return Ok(());
    }
    let slugs: Vec<&str> = matching.iter().map(|r| r.slug.as_str()).collect();
    let mut guard = input.ctx.lock();
    let mut kept: Vec<PersistedDynamicToolMetadata> = guard
        .get(durable_key)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|entry| !slugs.contains(&entry.resolver_slug()))
        .collect();
    kept.extend(
        metadata
            .into_iter()
            .map(PersistedDynamicToolMetadata::Current),
    );
    guard.set(durable_key, kept);
    Ok(())
}

/// Inputs to [`refresh_dynamic_session_tools_for_runtime_revision`].
pub struct RefreshDynamicSessionToolsInput<'a> {
    pub ctx: &'a SharedContext,
    pub resolvers: &'a [ResolvedDynamicToolResolver],
    pub event: &'a StreamEventBody,
    pub messages: &'a [ModelMessage],
    pub runtime_revision: &'a str,
    pub channel_kind: Option<String>,
}

/// Refreshes session-scoped definitions when the deployed code revision changes or when
/// persisted callbacks have no registered binding (fresh process after a crash, or a redeploy),
/// so replay always resolves against current code.
pub async fn refresh_dynamic_session_tools_for_runtime_revision(
    input: RefreshDynamicSessionToolsInput<'_>,
) -> Result<(), BoxError> {
    let (persisted, revision_changed, session_id) = {
        let guard = input.ctx.lock();
        (
            guard
                .get(&SESSION_DYNAMIC_TOOL_METADATA_KEY)
                .cloned()
                .unwrap_or_default(),
            guard
                .get(&SESSION_DYNAMIC_TOOL_RUNTIME_REVISION_KEY)
                .map(String::as_str)
                != Some(input.runtime_revision),
            guard
                .get(&SESSION_ID_KEY)
                .cloned()
                .ok_or("Expected \"eve.sessionId\" in context while refreshing dynamic tools.")?,
        )
    };
    let current = current_metadata(&persisted);
    let has_old_metadata = current.len() != persisted.len();
    if !revision_changed
        && !has_old_metadata
        && !has_unregistered(&current, &session_id, DynamicToolCallbackScope::Session)
    {
        return Ok(());
    }
    let matching = matching_resolvers(input.resolvers, DynamicEvent::SessionStarted);
    let metadata = if matching.is_empty() {
        Vec::new()
    } else {
        resolve_tools_from_event(
            input.ctx,
            &matching,
            input.event,
            DynamicEvent::SessionStarted,
            input.messages,
            input.channel_kind.clone(),
        )
        .await?
    };
    let next = if revision_changed {
        metadata
    } else {
        to_current_dynamic_tool_metadata_list(&persisted, &metadata)
            .map_err(|error| Box::new(error) as BoxError)?
    };
    let mut guard = input.ctx.lock();
    guard.set(
        &SESSION_DYNAMIC_TOOL_METADATA_KEY,
        next.into_iter()
            .map(PersistedDynamicToolMetadata::Current)
            .collect(),
    );
    guard.set(
        &SESSION_DYNAMIC_TOOL_RUNTIME_REVISION_KEY,
        input.runtime_revision.to_string(),
    );
    Ok(())
}

/// Restores authored callbacks best-effort and requires opted-in framework bindings.
pub async fn rebind_missing_compiled_dynamic_tool_callbacks(
    input: DispatchDynamicToolEventInput<'_>,
) -> Result<(), BoxError> {
    let (persisted, session_id) = {
        let guard = input.ctx.lock();
        (
            guard
                .get(&TURN_DYNAMIC_TOOL_METADATA_KEY)
                .cloned()
                .unwrap_or_default(),
            guard
                .get(&SESSION_ID_KEY)
                .cloned()
                .ok_or("Expected \"eve.sessionId\" in context while rebinding dynamic tools.")?,
        )
    };
    let needs_resolution: Vec<&PersistedDynamicToolMetadata> = persisted
        .iter()
        .filter(|entry| match entry {
            PersistedDynamicToolMetadata::Current(current) => has_unregistered(
                std::slice::from_ref(current),
                &session_id,
                DynamicToolCallbackScope::Turn,
            ),
            _ => true,
        })
        .collect();
    if needs_resolution.is_empty() {
        return Ok(());
    }
    let resolver_slugs: Vec<&str> = needs_resolution
        .iter()
        .map(|entry| entry.resolver_slug())
        .collect();
    let matching: Vec<ResolvedDynamicToolResolver> = input
        .resolvers
        .iter()
        .filter(|resolver| resolver_slugs.contains(&resolver.slug.as_str()))
        .cloned()
        .collect();
    let strict_resolver_slugs: Vec<&str> = matching
        .iter()
        .filter(|resolver| resolver.rebind_missing_callbacks)
        .map(|resolver| resolver.slug.as_str())
        .collect();
    let unresolved_names: Vec<(String, String)> = needs_resolution
        .iter()
        .map(|entry| (entry.resolver_slug().to_string(), entry.name().to_string()))
        .collect();

    if matching.is_empty() {
        let converted = to_current_dynamic_tool_metadata_list(&persisted, &[])
            .map_err(|error| Box::new(error) as BoxError)?;
        input.ctx.lock().set(
            &TURN_DYNAMIC_TOOL_METADATA_KEY,
            converted
                .into_iter()
                .map(PersistedDynamicToolMetadata::Current)
                .collect(),
        );
        return Ok(());
    }

    let event_name =
        DynamicEvent::parse(input.event.event_type()).unwrap_or(DynamicEvent::TurnStarted);
    // eve wraps this one call in `contextStorage.run`: the rebind path runs from the turn step,
    // outside the event sink's ambient scope, and authored resolvers may read context.
    let resolved = adam_context::scoped(
        input.ctx.clone(),
        async {
            // Rebinding restores exact owners, not a new model-visible tool set. A changed
            // authored resolver must not invalidate another owner's persisted calls.
            let outcomes = join_all(matching.iter().map(|resolver| {
                resolve_tools_from_event(
                    input.ctx,
                    std::slice::from_ref(resolver),
                    input.event,
                    event_name,
                    input.messages,
                    input.channel_kind.clone(),
                )
            }))
            .await;
            let mut resolved = Vec::new();
            for (resolver, outcome) in matching.iter().zip(outcomes) {
                match outcome {
                    Ok(metadata) => resolved.extend(metadata),
                    Err(error) if resolver.rebind_missing_callbacks => return Err(error),
                    Err(_) => tracing::warn!(
                        resolver = %resolver.slug,
                        "Authored dynamic callbacks could not be restored; keeping persisted tool metadata."
                    ),
                }
            }
            Ok(resolved)
        },
    )
    .await?;
    let updated = to_current_dynamic_tool_metadata_list(&persisted, &resolved)
        .map_err(|error| Box::new(error) as BoxError)?;
    input.ctx.lock().set(
        &TURN_DYNAMIC_TOOL_METADATA_KEY,
        updated
            .iter()
            .cloned()
            .map(PersistedDynamicToolMetadata::Current)
            .collect(),
    );

    let unresolved: Vec<&CurrentDynamicToolMetadata> = updated
        .iter()
        .filter(|entry| {
            strict_resolver_slugs.contains(&entry.base.resolver_slug.as_str())
                && unresolved_names.iter().any(|(slug, name)| {
                    slug == &entry.base.resolver_slug && name == &entry.base.name
                })
                && has_unregistered(
                    std::slice::from_ref(*entry),
                    &session_id,
                    DynamicToolCallbackScope::Turn,
                )
        })
        .collect();
    if !unresolved.is_empty() {
        if unresolved.iter().any(|entry| {
            entry.base.execution
                == Some(adam_context::dynamic_tool_metadata::DynamicToolExecution::Inline)
        }) {
            return Err(Box::new(adam_harness::HarnessError::boundary_hook(
                adam_harness::HarnessError::message(
                    "Credential-sensitive tool bindings could not be restored.",
                ),
            )));
        }
        return Err(format!(
            "Dynamic tool callback rebind did not restore: {}. The tool may have been renamed or removed.",
            unresolved
                .iter()
                .map(|entry| entry.base.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )
        .into());
    }
    Ok(())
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
#[path = "dynamic_tool_transform_parity_tests.rs"]
mod transform_parity_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycles::test_support::*;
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
        let resolver = tool_resolver("weather", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(single("Weather", serde_json::Map::new()))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(names(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY), ["weather"]);
    }

    #[tokio::test]
    async fn uses_the_bare_key_for_a_map_entry() {
        let ctx = test_context();
        let resolver = tool_resolver("pack", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(map(&[("lookup", "Lookup")]))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(names(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY), ["lookup"]);
    }

    #[tokio::test]
    async fn uses_bare_keys_for_multiple_map_entries() {
        let ctx = test_context();
        let resolver = tool_resolver("pack", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(map(&[("alpha", "A"), ("beta", "B")]))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(
            names(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY),
            ["alpha", "beta"]
        );
    }

    #[tokio::test]
    async fn handles_empty_entries_no_tools_produced() {
        let ctx = test_context();
        let resolver = tool_resolver("pack", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(DynamicToolResult::Map(Default::default()))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert!(names(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY).is_empty());
    }

    #[tokio::test]
    async fn prefixes_map_entries_with_the_mount_namespace_for_an_extension_resolver() {
        let ctx = test_context();
        let mut resolver = tool_resolver("pack", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(map(&[("lookup", "Lookup")]))
        });
        resolver.extension_namespace = Some("ext".into());
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(
            names(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY),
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
        let resolver = tool_resolver("weather", &[DynamicEvent::SessionStarted], move |_, _| {
            Ok(single("Weather", captured.clone()))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let metadata = ctx
            .lock()
            .get(&SESSION_DYNAMIC_TOOL_METADATA_KEY)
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
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Session,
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
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Session,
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
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Session,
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
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Session,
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
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Session,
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
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Session,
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
            session_id: next_session_id(),
            scope: DynamicToolCallbackScope::Session,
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
    async fn resolves_tools_for_matching_event_and_stores_on_scoped_durable_key() {
        let ctx = test_context();
        let resolver = tool_resolver("weather", &[DynamicEvent::TurnStarted], |_, _| {
            Ok(single("Weather", serde_json::Map::new()))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &turn_started(1),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(names(&ctx, &TURN_DYNAMIC_TOOL_METADATA_KEY), ["weather"]);
        assert!(names(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY).is_empty());
    }

    #[tokio::test]
    async fn skips_resolvers_that_do_not_match_the_event_type() {
        let ctx = test_context();
        let resolver = tool_resolver("weather", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(single("Weather", serde_json::Map::new()))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &turn_started(1),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert!(names(&ctx, &TURN_DYNAMIC_TOOL_METADATA_KEY).is_empty());
    }

    #[tokio::test]
    async fn replaces_tools_from_the_same_resolver_slug_last_write_wins() {
        let ctx = test_context();
        let first = tool_resolver("weather", &[DynamicEvent::TurnStarted], |_, _| {
            Ok(map(&[("alpha", "A")]))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: std::slice::from_ref(&first),
            event: &turn_started(1),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let second = tool_resolver("weather", &[DynamicEvent::TurnStarted], |_, _| {
            Ok(map(&[("beta", "B")]))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[second],
            event: &turn_started(2),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(names(&ctx, &TURN_DYNAMIC_TOOL_METADATA_KEY), ["beta"]);
    }

    #[tokio::test]
    async fn preserves_tools_from_different_resolvers_when_one_updates() {
        let ctx = test_context();
        let keep = tool_resolver("keep", &[DynamicEvent::TurnStarted], |_, _| {
            Ok(map(&[("kept", "Kept")]))
        });
        let update = tool_resolver("update", &[DynamicEvent::TurnStarted], |_, _| {
            Ok(map(&[("first", "First")]))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[keep, update],
            event: &turn_started(1),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let update_again = tool_resolver("update", &[DynamicEvent::TurnStarted], |_, _| {
            Ok(map(&[("second", "Second")]))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[update_again],
            event: &turn_started(2),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(
            names(&ctx, &TURN_DYNAMIC_TOOL_METADATA_KEY),
            ["kept", "second"]
        );
    }

    #[tokio::test]
    async fn throws_and_recommends_manual_namespacing_when_two_resolvers_emit_the_same_name() {
        let ctx = test_context();
        let first = tool_resolver("a", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(map(&[("shared", "A")]))
        });
        let second = tool_resolver("b", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(map(&[("shared", "B")]))
        });
        let error = dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[first, second],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .expect_err("colliding dynamic tool names are fatal");
        assert!(error.to_string().contains("Namespace the map key manually"));
    }

    #[tokio::test]
    async fn resolver_returning_null_produces_no_tools() {
        let ctx = test_context();
        let resolver = tool_resolver("weather", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(DynamicToolResult::None)
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert!(names(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY).is_empty());
    }

    #[tokio::test]
    async fn resolver_throwing_is_logged_and_skipped_other_resolvers_still_work() {
        let ctx = test_context();
        let failing = tool_resolver("bad", &[DynamicEvent::SessionStarted], |_, _| {
            Err("boom".into())
        });
        let working = tool_resolver("good", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(map(&[("ok", "Ok")]))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[failing, working],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(names(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY), ["ok"]);
    }

    #[tokio::test]
    async fn rejects_a_workflow_tool_returned_by_a_resolver() {
        let ctx = test_context();
        let resolver = tool_resolver("workflowy", &[DynamicEvent::SessionStarted], |_, _| {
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
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert!(names(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY).is_empty());
    }

    #[tokio::test]
    async fn turn_started_clears_step_scoped_metadata() {
        let ctx = test_context();
        let resolver = tool_resolver("weather", &[DynamicEvent::StepStarted], |_, _| {
            Ok(single("Weather", serde_json::Map::new()))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: std::slice::from_ref(&resolver),
            event: &step_started("turn_1", 0),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY), ["weather"]);
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[],
            event: &turn_started(2),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY).is_empty());
    }

    // -------------------------------------------------------------------------------------
    // step resolution cache
    // -------------------------------------------------------------------------------------

    #[tokio::test]
    async fn does_not_rerun_step_resolvers_within_the_same_step_coordinate() {
        let ctx = test_context();
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let resolver = tool_resolver("weather", &[DynamicEvent::StepStarted], move |_, _| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(single("Weather", serde_json::Map::new()))
        });
        let event = step_started_data("turn_1", 0);
        for _ in 0..2 {
            resolve_step_dynamic_tools(StepDynamicToolsInput {
                ctx: &ctx,
                resolvers: std::slice::from_ref(&resolver),
                event: &event,
                messages: &[],
                channel_kind: None,
            })
            .await
            .unwrap();
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(names(&ctx, &STEP_DYNAMIC_TOOL_METADATA_KEY), ["weather"]);
    }

    #[tokio::test]
    async fn restores_cached_step_tools_after_virtual_context_is_cleared() {
        let ctx = test_context();
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let resolver = tool_resolver("weather", &[DynamicEvent::StepStarted], move |_, _| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(single("Weather", serde_json::Map::new()))
        });
        let event = step_started_data("turn_1", 0);
        resolve_step_dynamic_tools(StepDynamicToolsInput {
            ctx: &ctx,
            resolvers: std::slice::from_ref(&resolver),
            event: &event,
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        ctx.lock().clear_virtual_context();
        resolve_step_dynamic_tools(StepDynamicToolsInput {
            ctx: &ctx,
            resolvers: std::slice::from_ref(&resolver),
            event: &event,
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
        let resolver = tool_resolver("weather", &[DynamicEvent::StepStarted], move |_, _| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(single("Weather", serde_json::Map::new()))
        });
        for index in 0..2 {
            resolve_step_dynamic_tools(StepDynamicToolsInput {
                ctx: &ctx,
                resolvers: std::slice::from_ref(&resolver),
                event: &step_started_data("turn_1", index),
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
        let resolver = tool_resolver("weather", &[DynamicEvent::SessionStarted], move |_, _| {
            Ok(single("Weather", captured.clone()))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let metadata = current_metadata(
            &ctx.lock()
                .get(&SESSION_DYNAMIC_TOOL_METADATA_KEY)
                .cloned()
                .unwrap(),
        );
        let tools = replay_dynamic_session_tools(&metadata, &[], &session_id_of(&ctx)).unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].name, "weather");
        assert_eq!(tools[0].description, "Weather");
    }

    #[tokio::test]
    async fn fails_execution_closed_when_the_registered_callback_is_unavailable() {
        let ctx = test_context();
        let resolver = tool_resolver("weather", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(single("Weather", serde_json::Map::new()))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let metadata = current_metadata(
            &ctx.lock()
                .get(&SESSION_DYNAMIC_TOOL_METADATA_KEY)
                .cloned()
                .unwrap(),
        );
        // A different session has no bindings for this owner.
        let tools = replay_dynamic_session_tools(&metadata, &[], "other-session").unwrap();
        assert!(tools[0].execute.is_some());
        assert!(has_unregistered(
            &metadata,
            "other-session",
            DynamicToolCallbackScope::Session
        ));
    }

    #[tokio::test]
    async fn session_completed_clears_every_binding_for_the_session() {
        let ctx = test_context();
        let resolver = tool_resolver("weather", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(single("Weather", serde_json::Map::new()))
        });
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &session_started(),
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        let metadata = current_metadata(
            &ctx.lock()
                .get(&SESSION_DYNAMIC_TOOL_METADATA_KEY)
                .cloned()
                .unwrap(),
        );
        assert!(!has_unregistered(
            &metadata,
            &session_id_of(&ctx),
            DynamicToolCallbackScope::Session
        ));
        dispatch_dynamic_tool_event(DispatchDynamicToolEventInput {
            ctx: &ctx,
            resolvers: &[],
            event: &StreamEventBody::SessionCompleted,
            messages: &[],
            channel_kind: None,
        })
        .await
        .unwrap();
        assert!(has_unregistered(
            &metadata,
            &session_id_of(&ctx),
            DynamicToolCallbackScope::Session
        ));
    }

    // -------------------------------------------------------------------------------------
    // refreshDynamicSessionToolsForRuntimeRevision
    // -------------------------------------------------------------------------------------

    #[tokio::test]
    async fn does_not_re_run_session_resolvers_within_the_same_deployment() {
        let ctx = test_context();
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let resolver = tool_resolver("weather", &[DynamicEvent::SessionStarted], move |_, _| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(single("Weather", serde_json::Map::new()))
        });
        for _ in 0..2 {
            refresh_dynamic_session_tools_for_runtime_revision(RefreshDynamicSessionToolsInput {
                ctx: &ctx,
                resolvers: std::slice::from_ref(&resolver),
                event: &session_started(),
                messages: &[],
                runtime_revision: "rev-1",
                channel_kind: None,
            })
            .await
            .unwrap();
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn clears_removed_session_resolvers_on_a_new_runtime_revision() {
        let ctx = test_context();
        let resolver = tool_resolver("weather", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(single("Weather", serde_json::Map::new()))
        });
        refresh_dynamic_session_tools_for_runtime_revision(RefreshDynamicSessionToolsInput {
            ctx: &ctx,
            resolvers: std::slice::from_ref(&resolver),
            event: &session_started(),
            messages: &[],
            runtime_revision: "rev-1",
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(names(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY), ["weather"]);
        refresh_dynamic_session_tools_for_runtime_revision(RefreshDynamicSessionToolsInput {
            ctx: &ctx,
            resolvers: &[],
            event: &session_started(),
            messages: &[],
            runtime_revision: "rev-2",
            channel_kind: None,
        })
        .await
        .unwrap();
        assert!(names(&ctx, &SESSION_DYNAMIC_TOOL_METADATA_KEY).is_empty());
    }

    #[tokio::test]
    async fn rebinds_missing_session_callbacks_even_when_the_runtime_revision_is_unchanged() {
        let ctx = test_context();
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let resolver = tool_resolver("weather", &[DynamicEvent::SessionStarted], move |_, _| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(single("Weather", serde_json::Map::new()))
        });
        refresh_dynamic_session_tools_for_runtime_revision(RefreshDynamicSessionToolsInput {
            ctx: &ctx,
            resolvers: std::slice::from_ref(&resolver),
            event: &session_started(),
            messages: &[],
            runtime_revision: "rev-1",
            channel_kind: None,
        })
        .await
        .unwrap();
        // Simulate a fresh process: the bindings are gone but the durable metadata survives.
        clear_durable_dynamic_callbacks(&session_id_of(&ctx), None);
        refresh_dynamic_session_tools_for_runtime_revision(RefreshDynamicSessionToolsInput {
            ctx: &ctx,
            resolvers: std::slice::from_ref(&resolver),
            event: &session_started(),
            messages: &[],
            runtime_revision: "rev-1",
            channel_kind: None,
        })
        .await
        .unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }
}
