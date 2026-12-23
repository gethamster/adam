//! The tool-loop harness step (`harness/tool-loop.ts`): one model call with inline tools per
//! step, plus every park, recovery and settlement path around it.

use crate::session_history::SessionHistory;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use adam_context::keys::{
    AUTH_KEY, HISTORY_STATE_KEY, MemoryCompactionIdentity, MemoryCompactionMode,
    MemoryCompactionOpeningInput, PARENT_SESSION_KEY, RuntimeModelReference, SCHEDULE_ID_KEY,
    SESSION_CALLBACK_KEY, STATIC_MODEL_REFERENCE_KEY, TASK_DELIVERY_POLICY_KEY,
    TURN_TASK_DELIVERY_KEY,
};
use adam_context::{
    ContextReaderExt, PENDING_SKILL_ANNOUNCEMENT_KEY, SharedContext,
    build_dynamic_instruction_messages, current_context, drain_dynamic_instruction_user_messages,
    drain_memory_commit, get_effective_model_selection, prepare_dynamic_instruction_preamble,
    prepare_memory_compaction_with_opening, prepare_memory_preamble,
};
use adam_definitions::context::CancelToken;
use adam_model::{
    PromptCachePath, SharedModel, SystemMessage, anthropic_cache_marker_with_ttl,
    apply_conversation_cache_control, apply_last_tool_cache_breakpoint, detect_prompt_cache_path,
    is_gateway_provider, merge_gateway_auto_caching, read_gateway_generation_id,
};
use adam_protocol::{
    ActionResultData, ActionResultStatus, ApprovalCandidateData, ApprovalCandidateOutcome,
    ApprovalSettledData, ApprovalSettledOutcome, AuthorizationCompletedData, AuthorizationOutcome,
    AuthorizationRequiredData, CompactionCompletedData, CompactionRequestedData,
    ContextClearedData, FailureCode, FailureEffect, FailureEnvelope, InputRequestedData,
    InputResolution, InputResolutionOutcome, InputResolvedData, JsonObject, JsonValue,
    ModelMessage, ResultCompletedData, RunMode, StepCompletedData, StepStartedData, StepUsage,
    StreamEventBody, ToolContentPart, UserContent, UserMessageKind, create_message_completed_event,
};
use adam_tasks::{
    ResolveDeliveryPolicyInput, TaskDeliveryPhase, resolve_delivery_policy,
    resolve_initiating_task_context,
};

use crate::active_turn_id::active_turn_id;
use crate::advertised_tools::get_advertised_tools;
use crate::approval_candidates::{
    ApprovalCandidateStatus, get_approval_audit_state,
    mark_approval_candidate_history_event_emitted, mark_approval_candidate_pending_event_emitted,
    mark_approval_settlement_event_emitted,
};
use crate::approval_delivery_coordinator::{
    ApprovalDeliveryKind, ApprovalPolicyPreparation, coordinate_approval_delivery_with_preparation,
    expired_approval_authorizations, should_prepare_approval_replay_tools,
};
use crate::attachment_staging::{
    hydrate_sandbox_attachments, stage_attachments_to_sandbox, stage_tool_result_media,
};
use crate::authorization::{
    AuthorizationChallenge, get_pending_authorization, get_superseded_authorization_challenges,
    set_pending_authorization,
};
use crate::background_tools::{
    BackgroundToolCallBatch, create_background_tool_call_batch, current_background_tool_executor,
};
use crate::compaction::{
    compact_messages_with_start, get_input_token_count, resolve_compaction_model, should_compact,
};
use crate::coordination::{
    CoordinationOutcome, CoordinationRequest, PendingCoordinationEventMetadata,
    create_coordination_request_from_tool_call, get_pending_coordination_batch,
    resolve_pending_coordination, set_pending_coordination_batch,
};
use crate::current_messages::{CurrentMessages, has_tail_approval_response};
use crate::dynamic_tools::build_response_authorization_tools_with_agent;
use crate::emission::{
    StreamActionEmissionOptions, advance_step, emit_failed_step, emit_recoverable_failed_turn,
    emit_step_started, emit_stream_content, emit_turn_epilogue_with_history, emit_turn_preamble,
    session_waiting_event,
};
use crate::emission_state::{
    HarnessEmissionState, get_harness_emission_state, is_harness_between_turns,
    set_harness_emission_state,
};
use crate::error::{HarnessError, HarnessResult, create_error_id};
use crate::execute_tool::HarnessToolDefinition;
use crate::final_output::{FINAL_OUTPUT_TOOL_NAME, build_final_output_tool};
use crate::generation_steering::GenerationSteering;
use crate::handles::prompt::{
    AgentAvailability, AgentView, project_parked_agent_handles, resolve_agents_announcement,
};
use crate::handles::store::{AgentHandle, get_agent_handle_store};
use crate::history_view::HistoryViewPreparer;
use crate::hitl::approval_prompt::{
    render_pending_approvals_instruction, render_pending_approvals_snippet,
};
use crate::hitl::pending_input_resolution::ResolutionOutcome;
use crate::inline_tool_authorization::resolve_inline_authorization_interrupt;
use crate::input_extraction::{
    extract_question_input_requests, extract_tool_approval_input_requests,
};
use crate::input_request_resolution::ResolvedInputBatch;
use crate::input_requests::{
    consume_deferred_step_input, get_approved_tools, get_pending_input_request_ids,
    has_pending_approval_batch, has_runnable_deferred_step_input, has_step_input,
    resolve_pending_input_with_policies,
};
use crate::memory_state::{
    canonicalize_memory_records, clear_memory_session_state, should_canonicalize_memory,
};
use crate::messages::{
    TOOL_RESULT_BOUNDARY, create_framework_user_message, create_turn_input_messages,
    create_user_message, follows_tool_results, framework_message_kind_for_step_input,
    normalize_model_messages, normalize_user_content, resolve_assistant_step_text,
    validate_harness_model_messages,
};
use crate::model_call::{
    ModelCallSettings, ModelToolSet, find_approval_resumes, layout_system_instructions,
    merge_system_instructions,
};
use crate::model_call_error::{
    ModelCallErrorClass, ModelCallFailure, ModelCallRecovery, UpstreamRejectionSummary,
    classify_model_call_error, describe_model_call_failure, extract_model_call_error_details,
    extract_unsupported_provider_tool_types, extract_upstream_rejection_message,
    is_no_output_generated_error, model_admission_refusal,
};
use crate::model_call_recovery::ModelCallRecoveryState;
use crate::pending_input_batches::{
    PendingInputBatchEvent, append_pending_input_batch_for_tools, get_pending_input_batches,
    queue_deferred_step_input,
};
use crate::provider_safety::{merge_provider_safety_identifier, reference_provider_options};
use crate::provider_tool_history::{awaits_provider_tool_result, normalize_provider_tool_history};
use crate::provider_tools::resolve_framework_tool_from_upstream_type;
use crate::request_envelope::{
    estimate_request_envelope, get_request_envelope_tokens, set_request_envelope_tokens,
};
use crate::request_input_tool::ASK_QUESTION_TOOL_NAME;
use crate::semantic_errors::{SemanticErrorSummary, SemanticErrorTag, summarize_known_error};
use crate::session_limit_enforcement::{
    apply_session_limit_continuation, enforce_session_usage_limit,
};
use crate::session_stream_write_error::throw_if_session_stream_dead;
use crate::stale_input_responses::{
    StaleResponseConversion, convert_stale_responses_to_user_message,
    drop_retired_request_responses,
};
use crate::step_hooks::{HarnessStepResult, StepContentPart, StepToolCall, emit_step_actions};
use crate::token_estimate::estimate_tokens;
use crate::tool_call_input_errors::{get_invalid_tool_call_input_error, is_invalid_tool_call};
use crate::tool_history_repair::repair_tool_history;
use crate::tools::{BuildToolSetInput, build_tool_set_with_provider_tools, tool_specs};
use crate::turn_cancellation::{is_turn_cancellation, throw_if_turn_aborted};
use crate::turn_client_context::{
    TurnClientContextState, clear_turn_client_context_state, get_turn_client_context_state,
    set_turn_client_context_state,
};
use crate::turn_tag_state::{accumulate_turn_usage, get_turn_usage_state, set_turn_usage_state};
use crate::types::{
    CompactionConfig, HarnessEmitFn, HarnessSession, HarnessToolMap, PreparePreambleInput,
    SettledTurn, StepDone, StepInput, StepNext, StepResult, ToolLoopHarnessConfig,
    require_session_model_reference,
};
use crate::workflow_stream_error::extract_workflow_stream_write_error_details;

/// Max attempts (1 original + N retries) for transient model-call failures.
const MODEL_CALL_MAX_ATTEMPTS: u32 = 3;
/// Base delay (ms) between model-call retries; doubled each attempt plus jitter.
const MODEL_CALL_RETRY_BASE_DELAY_MS: u64 = 500;

const OUTPUT_SCHEMA_NOT_FULFILLED_CODE: &str = "OUTPUT_SCHEMA_NOT_FULFILLED";
const OUTPUT_SCHEMA_NOT_FULFILLED_MESSAGE: &str =
    "The agent could not produce a result matching the requested schema.";

/// The tool-loop harness: one instance per session step invocation site.
pub struct ToolLoopHarness {
    config: ToolLoopHarnessConfig,
    provider_call_ids: Option<crate::provider_call_ids::ProviderCallIds>,
}

impl ToolLoopHarness {
    pub fn new(mut config: ToolLoopHarnessConfig) -> Self {
        config.tools = crate::agent_approval::with_agent_approval_on_tools(
            config.tools,
            config.agent_approval.as_ref(),
        );
        Self {
            config,
            provider_call_ids: None,
        }
    }

    /// Installs allocation data already seeded by the owning native Session invocation.
    #[doc(hidden)]
    pub fn with_provider_call_ids(self, ids: crate::provider_call_ids::ProviderCallIds) -> Self {
        Self {
            provider_call_ids: Some(ids),
            ..self
        }
    }

    pub fn config(&self) -> &ToolLoopHarnessConfig {
        &self.config
    }

    /// Runs one harness step.
    pub async fn run_step(
        &self,
        session: HarnessSession,
        input: Option<StepInput>,
    ) -> HarnessResult<StepResult> {
        let (session, input) = crate::messages::take_pending_imported_history(session, input)?;
        for message in input
            .as_ref()
            .and_then(|i| i.history.as_deref())
            .unwrap_or_default()
        {
            adam_protocol::validate_session_history(std::slice::from_ref(message))
                .map_err(|error| HarnessError::type_error(error.to_string()))?;
        }
        crate::turn_tag_state::try_get_turn_usage_state(session.state.as_ref())?;
        crate::session_limit_enforcement::reject_legacy_usage_authority(&session)?;
        if let Some(ctx) = current_context() {
            let turn_id = active_turn_id(&get_harness_emission_state(session.state.as_ref()));
            crate::terminal_sign_in::prepare_terminal_sign_in_turn(&mut ctx.lock(), &turn_id);
        }
        // Capture every raw owner before pruning or model prompt projection. This set allocates
        // fresh provider IDs only; it cannot authorize an old approval or inline operation.
        let provider_call_ids = if let Some(ids) = &self.provider_call_ids {
            ids.include_session(&session)?;
            ids.clone()
        } else {
            match crate::provider_call_ids::ProviderCallIds::current(&session.session_id)? {
                Some(ids) => {
                    ids.include_session(&session)?;
                    ids
                }
                None => crate::provider_call_ids::ProviderCallIds::for_session(&session)?,
            }
        };
        let completion_report_at_entry = crate::authorization::current_completion_report();
        if let Some(refused) =
            crate::signin_resume::refuse_missing_calls(&session, input.as_ref(), &self.config)
                .await?
        {
            return Ok(refused);
        }
        crate::signin_resume::check_admission(&session)?;
        let session = crate::approval_tool_bindings::prune(&session)?;
        let session = crate::signin_resume::prune(&session)?;
        let session = crate::prompt_selection::prune(&session)?;
        let session = crate::task_prompt_publication::prune(&session, self.config.clock.now_ms())?;
        crate::prompt_selection::publish_prompt_view(&session)?;
        let generation = GenerationSteering::new(
            self.config.abort.clone(),
            self.config.steering.clone(),
            get_harness_emission_state(session.state.as_ref()).assistant_output_started
                == Some(true),
        );
        let mut step = StepExecution {
            provider_call_ids,
            inline_completion_journal: crate::inline_completion::current_journal(),
            config: &self.config,
            generation,
            attempt_index: 0,
        };
        // Keep the executor's large future off the caller's stack as prompt state grows.
        let mut result = Box::pin(step.execute(session, input)).await?;
        if step.attempt_index == 0 {
            result = result.without_model_call();
        }
        if let Some(report) = completion_report_at_entry {
            result.session =
                result
                    .session
                    .with_state(crate::authorization::fold_completion_reports(
                        &result.session.session_id,
                        result.session.state.as_ref(),
                        &[report],
                    )?);
        }
        result.session = crate::approval_tool_bindings::prune(&result.session)?;
        result.session = crate::signin_resume::prune(&result.session)?;
        result.session = crate::prompt_selection::prune(&result.session)?;
        result.session =
            crate::task_prompt_publication::prune(&result.session, self.config.clock.now_ms())?;
        result.session = crate::held_turn::prune(
            &result.session,
            result.settled_turn.is_some() || matches!(result.next, StepNext::Done(_)),
        );
        crate::prompt_selection::publish_prompt_view(&result.session)?;
        Ok(result)
    }
}

/// Builds the gateway attribution headers when the model is gateway-routed.
fn build_gateway_attribution_headers(
    model: &SharedModel,
    config: &ToolLoopHarnessConfig,
) -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    if !is_gateway_provider(model.provider()) {
        return headers;
    }
    headers.insert(
        "user-agent".into(),
        adam_model::http::USER_AGENT.to_string(),
    );
    if let Some(identity) = &config.runtime_identity {
        let title = identity
            .agent_name
            .clone()
            .unwrap_or_else(|| identity.agent_id.clone());
        if !title.is_empty() {
            headers.insert("x-title".into(), title);
        }
    }
    if let Some(host) = config
        .deployment_host
        .as_deref()
        .filter(|host| !host.is_empty())
    {
        headers.insert("http-referer".into(), format!("https://{host}"));
    }
    headers
}

/// The share of a model's context window a conversation may fill before it is shortened.
const DEFAULT_THRESHOLD_PERCENT: f64 = 0.9;

fn update_compaction_threshold_for_model_reference(
    compaction: &CompactionConfig,
    reference: &RuntimeModelReference,
) -> CompactionConfig {
    let Some(context_window_tokens) = reference.model.context_window_tokens else {
        return compaction.clone();
    };
    let percent = compaction
        .threshold_percent
        .unwrap_or(DEFAULT_THRESHOLD_PERCENT);
    CompactionConfig {
        threshold: ((context_window_tokens as f64 * percent).floor() as u64).max(1),
        ..compaction.clone()
    }
}

/// A threshold provides headroom; only the live model's known window is a hard limit.
fn compaction_threshold(
    configured: u64,
    window: Option<u64>,
    fixed_tokens: f64,
) -> HarnessResult<Option<u64>> {
    if let Some(window) = window
        && fixed_tokens >= window as f64
    {
        return Err(HarnessError::CompactionOverLimit {
            message: format!(
                "The agent's instructions, tools, memory and context leave no room for the conversation in this model's ~{window}-token context window. Shorten the instructions, remove tools or trim memory."
            ),
        });
    }
    if fixed_tokens < configured as f64 {
        return Ok(Some(configured));
    }
    match window {
        Some(window) => {
            tracing::warn!(
                configured,
                window,
                "fixed request exceeds compaction threshold; compacting against model window"
            );
            Ok(Some(window))
        }
        None => {
            tracing::warn!(
                configured,
                "fixed request exceeds compaction threshold and model window is unknown; sending unchanged request"
            );
            Ok(None)
        }
    }
}

fn assert_compacted_history_fits_window(
    messages: &[ModelMessage],
    window: Option<u64>,
    fixed_tokens: f64,
) -> HarnessResult<()> {
    if let Some(window) = window
        && estimate_tokens(messages) + fixed_tokens > window as f64
    {
        return Err(HarnessError::CompactionOverLimit {
            message: format!(
                "The preserved current message and compacted history do not fit this model's ~{window}-token context window. Send a shorter message or shorten the instructions, tools or memory."
            ),
        });
    }
    Ok(())
}

fn update_session_model_reference(
    session: &HarnessSession,
    reference: &RuntimeModelReference,
) -> HarnessSession {
    if session.agent.model_reference.as_ref() == Some(reference) {
        return session.clone();
    }
    let mut next = session.clone();
    next.agent.model_reference = Some(reference.clone());
    next.compaction =
        update_compaction_threshold_for_model_reference(&session.compaction, reference);
    next
}

struct ResolvedRuntimeModel {
    model: SharedModel,
    session: HarnessSession,
}

async fn resolve_effective_runtime_model(
    config: &ToolLoopHarnessConfig,
    ctx: Option<&SharedContext>,
    session: &HarnessSession,
) -> HarnessResult<ResolvedRuntimeModel> {
    let Some(ctx) = ctx else {
        let reference = session.agent.model_reference.clone().ok_or_else(|| {
            HarnessError::message(
                "Dynamic model selection is unavailable outside an eve runtime context.",
            )
        })?;
        return Ok(ResolvedRuntimeModel {
            model: (config.resolve_model)(reference, None).await?,
            session: session.clone(),
        });
    };
    let selected = get_effective_model_selection(&*ctx.lock())?;
    let Some(selected) = selected else {
        return Err(HarnessError::message(
            "Dynamic model selection is required before model-dependent work begins. Add a matching resolver handler that returns a concrete model.",
        ));
    };
    let model = (config.resolve_model)(selected.reference.clone(), selected.model.clone()).await?;
    Ok(ResolvedRuntimeModel {
        model,
        session: update_session_model_reference(session, &selected.reference),
    })
}

fn build_harness_tools_with_dynamic_subagents(
    config: &ToolLoopHarnessConfig,
    tools: &HarnessToolMap,
    ctx: Option<&SharedContext>,
) -> HarnessResult<HarnessToolMap> {
    let mut effective = tools.clone();
    let (Some(ctx), Some(builder)) = (ctx, &config.dynamic_subagent_tools) else {
        return Ok(effective);
    };
    let dynamic = builder(&ctx.lock())?;
    for subagent in dynamic {
        if effective.contains_key(&subagent.name) {
            return Err(HarnessError::message(format!(
                "Dynamic subagent \"{}\" collides with another runtime-visible tool name.",
                subagent.name
            )));
        }
        let subagent = crate::agent_approval::with_agent_approval_on_tool(
            subagent,
            config.agent_approval.as_ref(),
        );
        effective.insert(subagent.name.clone(), subagent);
    }
    Ok(effective)
}

fn resolve_approval_key_from_tools(
    tools: &HarnessToolMap,
) -> impl Fn(&adam_protocol::InputRequest) -> Option<String> + '_ {
    move |request| {
        let key = tools
            .get(&request.action.tool_name)?
            .approval_key
            .as_ref()?;
        key(&request.action.input).ok()
    }
}

/// Every park route retains the approvals whose current tool has a response authorizer.
fn response_policy_request_ids(
    config: &ToolLoopHarnessConfig,
    requests: &[adam_protocol::InputRequest],
) -> HarnessResult<Vec<String>> {
    let tools = match current_context() {
        Some(ctx) => build_response_authorization_tools_with_agent(
            &config.tools,
            Some(&*ctx.lock()),
            config.agent_approval.as_ref(),
        )?,
        None => build_response_authorization_tools_with_agent(
            &config.tools,
            None,
            config.agent_approval.as_ref(),
        )?,
    };
    Ok(requests
        .iter()
        .filter(|request| {
            tools
                .get(&request.action.tool_name)
                .and_then(|tool| tool.approval.as_ref())
                .is_some_and(|approval| approval.response_policy().is_some())
        })
        .map(|request| request.request_id.clone())
        .collect())
}

fn has_unanswered_tool_call(messages: &[ModelMessage]) -> bool {
    let mut call_ids = HashSet::new();
    let mut result_ids = HashSet::new();
    for message in messages {
        match message {
            ModelMessage::Assistant {
                content: adam_protocol::AssistantMessageContent::Parts(parts),
                ..
            } => {
                for part in parts {
                    match part {
                        adam_protocol::AssistantContentPart::ToolCall { tool_call_id, .. } => {
                            call_ids.insert(tool_call_id.clone());
                        }
                        adam_protocol::AssistantContentPart::ToolResult {
                            tool_call_id, ..
                        } => {
                            result_ids.insert(tool_call_id.clone());
                        }
                        _ => {}
                    }
                }
            }
            ModelMessage::Tool { content, .. } => {
                for part in content {
                    if let ToolContentPart::ToolResult { tool_call_id, .. } = part {
                        result_ids.insert(tool_call_id.clone());
                    }
                }
            }
            _ => {}
        }
    }
    call_ids.iter().any(|id| !result_ids.contains(id))
}

pub(crate) fn extract_tool_result_call_ids(messages: &[ModelMessage]) -> HashSet<String> {
    let mut ids = HashSet::new();
    for message in messages {
        match message {
            ModelMessage::Assistant {
                content: adam_protocol::AssistantMessageContent::Parts(parts),
                ..
            } => {
                for part in parts {
                    if let adam_protocol::AssistantContentPart::ToolResult {
                        tool_call_id, ..
                    } = part
                    {
                        ids.insert(tool_call_id.clone());
                    }
                }
            }
            ModelMessage::Tool { content, .. } => {
                for part in content {
                    if let ToolContentPart::ToolResult { tool_call_id, .. } = part {
                        ids.insert(tool_call_id.clone());
                    }
                }
            }
            _ => {}
        }
    }
    ids
}

/// Appends synthesized tool results for calls that have no result anywhere in the step's
/// response messages, never answering a call twice.
pub fn append_missing_tool_result_messages(
    append: &[ToolContentPart],
    response_messages: &[ModelMessage],
) -> Vec<ModelMessage> {
    let existing = extract_tool_result_call_ids(response_messages);
    let missing: Vec<ToolContentPart> = append
        .iter()
        .filter(|part| match part {
            ToolContentPart::ToolResult { tool_call_id, .. } => !existing.contains(tool_call_id),
            _ => true,
        })
        .cloned()
        .collect();
    let mut messages = response_messages.to_vec();
    if !missing.is_empty() {
        messages.push(ModelMessage::Tool {
            content: missing,
            provider_options: None,
        });
    }
    messages
}

fn is_empty_model_response(step: &HarnessStepResult) -> bool {
    step.tool_calls.is_empty()
        && step.tool_results.is_empty()
        && resolve_assistant_step_text(&step.response_messages, Some(&step.text)).is_none()
}

fn rethrow_no_output_as_empty_response(error: HarnessError) -> HarnessError {
    if is_no_output_generated_error(&error) {
        return HarnessError::EmptyModelResponse {
            cause: Some(Box::new(error)),
            finish_reason: None,
        };
    }
    error
}

/// Parks only the workflow calls this invocation authoritatively resolved as approved.
/// Their approval tail stays with the batch so completed results can resume local siblings.
struct ApprovedWorkflowDispatch {
    session: HarnessSession,
    pending: bool,
}

struct ApprovedWorkflowDispatchInput<'a> {
    messages: &'a [ModelMessage],
    resolved_inputs: &'a [ResolvedInputBatch],
    session: &'a HarnessSession,
    tools: &'a HarnessToolMap,
    retained_tools: &'a HarnessToolMap,
    contexts: &'a std::collections::HashMap<String, SharedContext>,
    config: &'a ToolLoopHarnessConfig,
    emit: Option<&'a HarnessEmitFn>,
    abort: &'a CancelToken,
}

async fn dispatch_approved_workflow_calls(
    input: ApprovedWorkflowDispatchInput<'_>,
) -> HarnessResult<Option<ApprovedWorkflowDispatch>> {
    let ApprovedWorkflowDispatchInput {
        messages,
        resolved_inputs,
        session,
        tools,
        retained_tools,
        contexts,
        config,
        emit,
        abort,
    } = input;
    let answered = extract_tool_result_call_ids(messages);
    for batch in resolved_inputs {
        let mut tasks = Vec::new();
        let mut terminal_parts = Vec::new();
        for resolved in &batch.inputs {
            if resolved.outcome != InputResolutionOutcome::Approved {
                continue;
            }
            let action = &resolved.request.action;
            if answered.contains(action.call_id.as_str()) {
                continue;
            }
            let Some(definition) = retained_tools
                .get(&action.call_id)
                .or_else(|| tools.get(&action.tool_name))
            else {
                continue;
            };
            // Native background tools retain their existing inline admission executor.
            if definition.workflow_id.is_none() || definition.is_background() {
                continue;
            }
            let input = JsonValue::Object(action.input.clone());
            let call = StepToolCall {
                tool_call_id: action.call_id.clone(),
                tool_name: action.tool_name.clone(),
                input: input.clone(),
                raw_input: None,
                provider_executed: false,
                invalid: None,
                dynamic: false,
                provider_metadata: None,
            };
            let original_draft = batch.workflow_calls.get(&action.call_id);
            let invalid = crate::execute_tool::validate_tool_input_schema(
                &action.tool_name,
                &definition.input_schema,
                &input,
            )
            .is_some();
            let call_context = contexts.get(&action.call_id).cloned();
            let selected = [(definition.name.clone(), definition.clone())]
                .into_iter()
                .collect();
            let selected = crate::tools::build_tool_set(crate::tools::BuildToolSetInput {
                approval_memory: Some(&crate::approval_memory::approval_memory(session)),
                approved_tools: &HashSet::new(),
                background_batch: &create_background_tool_call_batch(),
                capabilities: config.capabilities.as_ref(),
                disabled_provider_tools: None,
                tools: &selected,
            })?;
            let prepare_draft = || {
                selected
                    .get(&action.tool_name)
                    .and_then(|tool| tool.prepare_workflow_call.as_ref())
                    .map(|prepare| prepare(&call))
                    .transpose()
            };
            let same_descriptor = original_draft.is_some_and(|original| {
                Some(&original.task.workflow_id) == definition.workflow_id.as_ref()
                    && original.task.node_id == definition.node_id
                    && original.task.tool_name == action.tool_name
                    && original.task.input == action.input
                    && original.input_schema == definition.input_schema
            });
            let current_draft = if invalid || !same_descriptor {
                None
            } else {
                match call_context.as_ref() {
                    Some(context) => adam_context::with_context(context, prepare_draft)?,
                    None => prepare_draft()?,
                }
            };
            let unchanged = original_draft
                .zip(current_draft.as_ref())
                .is_some_and(|(original, current)| original.matches(current));
            let status = if invalid || !unchanged {
                None
            } else {
                let recheck = adam_context::approval_recheck::with_approval_recheck(
                    crate::tools::resolve_tool_approval(
                        &selected,
                        &action.tool_name,
                        &action.call_id,
                        &input,
                        Some(abort.clone()),
                    ),
                );
                match call_context {
                    Some(context) => adam_context::scoped(context, recheck).await?,
                    None => recheck.await?,
                }
            };
            let failure = if !unchanged {
                Some((true, "The approved workflow target, schema or input is missing or changed. The call was not run; request it again.".into()))
            } else if invalid {
                Some((
                    false,
                    format!(
                        "The approved input is no longer valid for tool \"{}\". Request a new tool call and approval.",
                        action.tool_name
                    ),
                ))
            } else if let Some(adam_definitions::approval::ApprovalStatus::Denied { reason }) =
                status
            {
                Some((
                    true,
                    reason.unwrap_or_else(|| "Tool execution was denied.".into()),
                ))
            } else {
                None
            };
            if let Some((denied, reason)) = failure {
                terminal_parts.push(ToolContentPart::ToolResult {
                    tool_call_id: action.call_id.clone(),
                    tool_name: action.tool_name.clone(),
                    output: if denied {
                        adam_protocol::ToolResultOutput::ExecutionDenied {
                            reason: Some(reason.clone()),
                        }
                    } else {
                        adam_protocol::ToolResultOutput::ErrorText {
                            value: reason.clone(),
                        }
                    },
                    provider_options: None,
                });
                if let Some(emit) = emit {
                    let result = adam_protocol::ToolResultActionResult {
                        parent_call_id: None,
                        call_id: action.call_id.clone(),
                        is_error: Some(true),
                        kind: Default::default(),
                        output: serde_json::json!({"code": if denied { "TOOL_EXECUTION_DENIED" } else { "INVALID_TOOL_INPUT" }, "message": reason, "tool":{"result":"not_run"}}),
                        tool_name: action.tool_name.clone(),
                    };
                    emit(
                        adam_protocol::create_action_result_event(
                            None,
                            true,
                            adam_protocol::RuntimeActionResult::ToolResult(result),
                            batch.event.sequence,
                            batch.event.step_index,
                            batch.event.turn_id.clone(),
                        ),
                        None,
                    )
                    .await?;
                }
                continue;
            }
            if abort.is_cancelled() {
                return Err(HarnessError::turn_cancelled());
            }
            let task = original_draft
                .ok_or_else(|| HarnessError::message("Workflow approval provenance is missing."))?
                .task
                .clone();
            let sink = crate::usage_handoff::current_session_delivery_sink();
            crate::native_call_publication::clear_workflow(
                sink.as_ref(),
                &task,
                crate::native_call_publication::NativeCallClearance::AcceptedResponse,
            )
            .await?;
            tasks.push(task.admitted());
        }
        if tasks.is_empty() && terminal_parts.is_empty() {
            continue;
        }
        if !has_tail_approval_response(messages) {
            return Err(HarnessError::message(
                "Approved workflow calls must follow their approval tool message.",
            ));
        }
        let (tail, history) = messages.split_last().expect("approval tail is present");
        let mut tail = tail.clone();
        if let ModelMessage::Tool { content, .. } = &mut tail {
            content.extend(terminal_parts);
        }
        if tasks.is_empty() {
            let mut history = history.to_vec();
            history.push(tail);
            return Ok(Some(ApprovedWorkflowDispatch {
                session: session.with_history(validate_harness_model_messages(history)?),
                pending: false,
            }));
        }
        let parked = set_pending_coordination_batch(
            Vec::new(),
            tasks,
            PendingCoordinationEventMetadata {
                sequence: batch.event.sequence,
                step_index: batch.event.step_index,
                turn_id: batch.event.turn_id.clone(),
            },
            None,
            vec![tail],
            &session.with_history(validate_harness_model_messages(history.to_vec())?),
        )?;
        return Ok(Some(ApprovedWorkflowDispatch {
            session: parked,
            pending: true,
        }));
    }
    Ok(None)
}

/// A held native question receives actual human text before resolution can unblock its call.
/// Session admission has already checked the current owner/cut; this never creates text for a
/// structured-only response, and the normal sink stamps the joined accepted delivery IDs.
async fn publish_held_question_message(
    config: &ToolLoopHarnessConfig,
    emit: Option<&HarnessEmitFn>,
    session: &HarnessSession,
    input: &StepInput,
    captured: &crate::prompt_selection::QuestionHold,
    store: Option<&SharedContext>,
) -> HarnessResult<Option<adam_protocol::UserContent>> {
    let Some(emit) = emit else {
        return Ok(None);
    };
    let Some(message) = input.message.as_ref() else {
        return Ok(None);
    };
    if !config.input_text_policy.allows_responses(Some(input))
        || input
            .answer_text()
            .is_none_or(|text| text.trim().is_empty())
    {
        return Ok(None);
    }
    let Some(hold) = crate::prompt_selection::question_scope_for_turn(session, &captured.turn_id)?
    else {
        return Ok(None);
    };
    if hold != *captured {
        return Ok(None);
    }
    throw_if_turn_aborted(config.abort.as_ref())?;
    let incoming_auth = input.message_auth.clone().unwrap_or_else(|| {
        store.and_then(|ctx| {
            ctx.lock()
                .get(&adam_context::keys::AUTH_KEY)
                .cloned()
                .flatten()
        })
    });
    let current = get_harness_emission_state(session.state.as_ref());
    let mut event =
        adam_protocol::create_message_received_event(None, message, current.sequence, hold.turn_id);
    if let StreamEventBody::MessageReceived(data) = &mut event {
        data.author_id = incoming_auth
            .as_ref()
            .and_then(crate::emission::service_message_author);
    }
    crate::applied_session::record(session.clone(), Some(input.clone()));
    emit(event, None).await?;
    // Publication consumed this delivery even if its hook rejects the answer. Preserve paid
    // state, but do not replay the text into the cancelled call or a later turn.
    crate::applied_session::record(session.clone(), None);
    throw_if_turn_aborted(config.abort.as_ref())?;
    Ok(Some(message.clone()))
}

async fn emit_resolved_inputs(
    config: &ToolLoopHarnessConfig,
    emit: Option<&HarnessEmitFn>,
    session_id: &str,
    pending: &crate::hitl::pending_input_resolution::ResolvePendingInputResult,
) -> HarnessResult<()> {
    for batch in &pending.resolved_inputs {
        if let Some(instrumentation) = &config.instrumentation {
            instrumentation
                .publish_input_resolutions(batch, session_id)
                .await?;
        }
        if let Some(emit) = emit {
            emit(
                StreamEventBody::InputResolved(InputResolvedData {
                    resolutions: batch
                        .inputs
                        .iter()
                        .map(|resolved| InputResolution {
                            kind: resolved.request.kind,
                            outcome: resolved.outcome,
                            request_id: resolved.request.request_id.clone(),
                            response: resolved.response.clone(),
                        })
                        .collect(),
                    sequence: batch.event.sequence,
                    step_index: batch.event.step_index,
                    turn_id: batch.event.turn_id.clone(),
                }),
                None,
            )
            .await?;
        }
    }
    // Surface terminal not-run tool calls as failed `action.result` events.
    if let Some(emit) = emit {
        for rejected in &pending.rejected_actions {
            for result in &rejected.results {
                emit(
                    adam_protocol::create_action_result_event(
                        None,
                        true,
                        adam_protocol::RuntimeActionResult::ToolResult(result.clone()),
                        rejected.event.sequence,
                        rejected.event.step_index,
                        rejected.event.turn_id.clone(),
                    ),
                    None,
                )
                .await?;
            }
        }
    }
    Ok(())
}

fn is_deferred_harness_tool(tool: Option<&HarnessToolDefinition>) -> bool {
    tool.is_some_and(|tool| {
        tool.runtime_action.is_some() || (tool.workflow_id.is_some() && !tool.is_background())
    })
}

fn extract_final_output(result: &HarnessStepResult) -> Option<JsonValue> {
    result
        .tool_calls
        .iter()
        .find(|call| call.tool_name == FINAL_OUTPUT_TOOL_NAME && !is_invalid_tool_call(call))
        .map(|call| call.input.clone())
}

fn persist_structured_assistant_turn(
    session: &HarnessSession,
    history: &[ModelMessage],
    structured: &JsonValue,
) -> HarnessSession {
    let mut next = session.with_history(history.to_vec());
    next.history.push(ModelMessage::assistant_text(
        serde_json::to_string(structured).unwrap_or_default(),
    ));
    next.output_schema = None;
    next
}

fn replace_session_history(
    session: &HarnessSession,
    history: impl Into<SessionHistory>,
) -> HarnessSession {
    if let Some(ctx) = current_context() {
        ctx.lock().delete(&HISTORY_STATE_KEY);
    }
    HarnessSession {
        history: history.into(),
        compaction: session.compaction.without_measurements(),
        ..session.clone()
    }
}

fn create_next_compaction_config(
    current: &CompactionConfig,
    durable_prompt_message_count: Option<usize>,
    result: &HarnessStepResult,
) -> CompactionConfig {
    let mut next = current.without_measurements();
    if let (Some(usage), Some(count)) = (result.usage.as_ref(), durable_prompt_message_count) {
        next.last_known_input_tokens = Some(usage.total_input_tokens());
        next.last_known_prompt_message_count = Some(count);
    }
    next
}

#[derive(Clone, Default)]
struct ModelCallOptions {
    accepted_work_only: bool,
    disabled_provider_tools: Option<HashSet<String>>,
    extra_system_note: Option<String>,
    reasoning_override: Option<adam_definitions::agent::Reasoning>,
    retry_reason: Option<&'static str>,
    suppress_step_started_emission: bool,
    trailing_user_note: Option<String>,
}

struct PreparedModelTools {
    effective_tools: ModelToolSet,
    approval_resume_tools: ModelToolSet,
    background_batch: BackgroundToolCallBatch,
    advertised_harness_tools: HarnessToolMap,
}

/// Only the identity of a step boundary is retained across the sink await.
enum StepPublicationBoundaryKind {
    Started,
    Terminal,
}

struct StepPublicationBoundary {
    sequence: u64,
    step_index: u64,
    turn_id: String,
    kind: StepPublicationBoundaryKind,
}

impl StepPublicationBoundary {
    fn from_event(event: &StreamEventBody) -> Option<Self> {
        let (sequence, step_index, turn_id, kind) = match event {
            StreamEventBody::StepStarted(data) => (
                data.sequence,
                data.step_index,
                &data.turn_id,
                StepPublicationBoundaryKind::Started,
            ),
            StreamEventBody::StepCompleted(data) => (
                data.sequence,
                data.step_index,
                &data.turn_id,
                StepPublicationBoundaryKind::Terminal,
            ),
            StreamEventBody::StepFailed(data) => (
                data.sequence,
                data.step_index,
                &data.turn_id,
                StepPublicationBoundaryKind::Terminal,
            ),
            _ => return None,
        };
        Some(Self {
            sequence,
            step_index,
            turn_id: turn_id.clone(),
            kind,
        })
    }
}

/// Successful publications for this native step invocation, never restored authority.
struct StepPublication {
    sequence: u64,
    step_index: u64,
    turn_id: String,
    announced: bool,
    closed: bool,
    terminal_rejected: bool,
}

impl StepPublication {
    fn new(state: &HarnessEmissionState) -> Self {
        Self {
            sequence: state.sequence,
            step_index: state.step_index,
            turn_id: active_turn_id(state),
            announced: false,
            closed: false,
            terminal_rejected: false,
        }
    }

    fn matches(&self, sequence: u64, step_index: u64, turn_id: &str) -> bool {
        self.sequence == sequence && self.step_index == step_index && self.turn_id == turn_id
    }

    fn observe_boundary(&mut self, boundary: &StepPublicationBoundary) {
        if !self.matches(boundary.sequence, boundary.step_index, &boundary.turn_id) {
            return;
        }
        match boundary.kind {
            StepPublicationBoundaryKind::Started => self.announced = true,
            StepPublicationBoundaryKind::Terminal if self.announced => self.closed = true,
            _ => {}
        }
    }

    fn reject_boundary(&mut self, boundary: &StepPublicationBoundary) {
        if self.announced
            && self.matches(boundary.sequence, boundary.step_index, &boundary.turn_id)
            && matches!(boundary.kind, StepPublicationBoundaryKind::Terminal)
        {
            // A rejected sink response is not an acknowledgement, but cannot be retried as
            // a fresh terminal or a corrected provider continuation.
            self.terminal_rejected = true;
        }
    }

    #[cfg(test)]
    fn observe(&mut self, event: &StreamEventBody) {
        if let Some(boundary) = StepPublicationBoundary::from_event(event) {
            self.observe_boundary(&boundary);
        }
    }

    fn open_for(&self, state: &HarnessEmissionState) -> bool {
        self.announced
            && !self.closed
            && !self.terminal_rejected
            && self.matches(state.sequence, state.step_index, &state.turn_id)
    }
}

struct StepExecution<'a> {
    provider_call_ids: crate::provider_call_ids::ProviderCallIds,
    inline_completion_journal: Option<Arc<dyn crate::inline_completion::InlineCompletionJournal>>,
    config: &'a ToolLoopHarnessConfig,
    generation: GenerationSteering,
    attempt_index: u32,
}

/// Compaction inputs bundled for `maybe_compact`.
struct MaybeCompactInput<'a> {
    emit: Option<&'a HarnessEmitFn>,
    emission_state: &'a HarnessEmissionState,
    force: bool,
    messages: SessionHistory,
    model: &'a SharedModel,
    prompt_messages: Option<Vec<ModelMessage>>,
    request_envelope_tokens: Option<f64>,
    session: &'a HarnessSession,
    summary_usage: Option<&'a crate::attempt_usage::SummaryUsage>,
}

struct CompactionOutcome {
    compacted: bool,
    messages: SessionHistory,
    session: HarnessSession,
}

impl<'a> StepExecution<'a> {
    fn instrumented_emit_fn(&self, emission_state: &HarnessEmissionState) -> Option<HarnessEmitFn> {
        let base = self.config.handle_event.clone()?;
        Some(match &self.config.instrumentation {
            Some(instrumentation) => {
                instrumentation.wrap_handle_event(base, &active_turn_id(emission_state))
            }
            None => base,
        })
    }

    fn emit_fn(
        &self,
        instrumented: Option<HarnessEmitFn>,
        publication: Arc<parking_lot::Mutex<StepPublication>>,
    ) -> Option<HarnessEmitFn> {
        let instrumented = instrumented?;
        let generation = self.generation.clone();
        Some(Arc::new(move |event, messages| {
            let (instrumented, publication) = (instrumented.clone(), publication.clone());
            let generation = generation.clone();
            Box::pin(async move {
                generation.before_event(&event)?;
                let boundary = StepPublicationBoundary::from_event(&event);
                if let Err(error) = instrumented(event, messages).await {
                    if let Some(boundary) = &boundary {
                        publication.lock().reject_boundary(boundary);
                    }
                    return Err(error);
                }
                if let Some(boundary) = boundary {
                    publication.lock().observe_boundary(&boundary);
                }
                Ok(())
            })
        }))
    }

    async fn execute(
        &mut self,
        initial_session: HarnessSession,
        input: Option<StepInput>,
    ) -> HarnessResult<StepResult> {
        let config = self.config;
        crate::applied_session::enter();
        let mut session = crate::signin_resume::rebind_ready(&initial_session)?;
        let mut prepare_history = HistoryViewPreparer::new(
            config.history_view.clone(),
            config.history_projector.clone(),
        );
        prepare_history.prepare(&session.history, session.state.as_ref());
        let mut emission_state = get_harness_emission_state(session.state.as_ref());
        let store = current_context();
        let completion_report = crate::authorization::current_completion_report();
        let authorization_scope = crate::authorization::current_native_authorization_scope();
        if let Some(store) = &store {
            let mut guard = store.lock();
            if !guard.has(&STATIC_MODEL_REFERENCE_KEY) {
                let value = if session.agent.dynamic_model == Some(true) {
                    None
                } else {
                    session.agent.model_reference.clone()
                };
                guard.set_virtual_context(&STATIC_MODEL_REFERENCE_KEY, value);
            }
        }
        let has_delegated_caller = store.as_ref().is_some_and(|store| {
            let guard = store.lock();
            guard.has(&PARENT_SESSION_KEY) || guard.has(&SESSION_CALLBACK_KEY)
        });
        let step_publication = Arc::new(parking_lot::Mutex::new(StepPublication::new(
            &emission_state,
        )));
        let terminal_emit = self.instrumented_emit_fn(&emission_state);
        let emit = self.emit_fn(terminal_emit.clone(), step_publication.clone());

        // --- clear / compact only --------------------------------------------------------
        if config.clear_only {
            let mut cleared = crate::clear_context::withdraw_interactions(
                &session,
                emit.as_ref(),
                config.clock.now_ms(),
            )
            .await?;
            cleared = crate::clear_context::retire_execution(&cleared)?;
            cleared.state = Some(clear_memory_session_state(cleared.state.as_ref()));
            cleared = replace_session_history(&cleared, Vec::new());
            if let Some(emit) = &emit {
                emit(
                    StreamEventBody::ContextCleared(ContextClearedData {
                        sequence: emission_state.sequence,
                        session_id: cleared.session_id.clone(),
                        turn_id: active_turn_id(&emission_state),
                    }),
                    None,
                )
                .await?;
                emit(session_waiting_event(&cleared.continuation_token), None).await?;
            }
            crate::usage_handoff::record_maintenance_decision(
                crate::usage_handoff::SessionMaintenanceDecision {
                    kind: crate::usage_handoff::SessionMaintenanceKind::Clear,
                    outcome: crate::usage_handoff::SessionMaintenanceOutcome::Applied,
                },
            )?;
            return Ok(StepResult::park(cleared));
        }
        if config.compact_only {
            let mut maintenance_outcome = crate::usage_handoff::SessionMaintenanceOutcome::Applied;
            if !session.history.is_empty() {
                let summary_usage = crate::attempt_usage::SummaryUsage::manual(&session.session_id);
                // Maintenance has no new turn. Preserve its exact baseline before a paid generate
                // so a later hook/stream failure can retain observed session-only spend.
                crate::applied_session::record(session.clone(), None);
                let outcome: HarnessResult<HarnessSession> = async {
                    let resolved =
                        resolve_effective_runtime_model(config, store.as_ref(), &session).await?;
                    let resolved_session = resolved.session;
                    let compacted = self
                        .maybe_compact(MaybeCompactInput {
                            summary_usage: Some(&summary_usage),
                            emit: emit.as_ref(),
                            emission_state: &HarnessEmissionState {
                                turn_id: active_turn_id(&emission_state),
                                ..emission_state.clone()
                            },
                            force: true,
                            messages: resolved_session.history.clone(),
                            model: &resolved.model,
                            prompt_messages: None,
                            request_envelope_tokens: get_request_envelope_tokens(&resolved_session),
                            session: &resolved_session,
                        })
                        .await?;
                    Ok(compacted.session)
                }
                .await;
                match outcome {
                    Ok(next) => session = summary_usage.apply(&next),
                    Err(error) => {
                        session = summary_usage.apply(&session);
                        throw_if_session_stream_dead(&error)?;
                        crate::usage_handoff::throw_if_compaction_opening_refused(&error)?;
                        maintenance_outcome =
                            crate::usage_handoff::SessionMaintenanceOutcome::Failed {
                                code: "COMPACTION_FAILED".into(),
                                message: "Session compaction failed.".into(),
                            };
                        tracing::error!(error = %error, session_id = %session.session_id, "manual session compaction failed");
                    }
                }
            }
            if let Some(emit) = &emit {
                emit(session_waiting_event(&session.continuation_token), None).await?;
            }
            crate::usage_handoff::record_maintenance_decision(
                crate::usage_handoff::SessionMaintenanceDecision {
                    kind: crate::usage_handoff::SessionMaintenanceKind::Compact,
                    outcome: maintenance_outcome,
                },
            )?;
            return Ok(StepResult::park(session));
        }

        // --- Resolve deferred input, coordination, then HITL input ------------------------
        // Keep the actual incoming frame before typed promotion strips its presentation.
        // State preparation below must still retain accepted coordination/paid outcomes first.
        let incoming_question = if input.as_ref().is_some_and(|input| {
            input.message.is_some()
                && input
                    .answer_text()
                    .is_some_and(|text| !text.trim().is_empty())
                && config.input_text_policy.allows_responses(Some(input))
        }) {
            crate::prompt_selection::current_question_hold(&session)?.zip(input.clone())
        } else {
            None
        };
        let prefer_current = config.mode != RunMode::Conversation
            && input.is_some()
            && has_pending_approval_batch(&session);
        let pending_coordination = get_pending_coordination_batch(session.state.as_ref());
        // A pending workflow owns the current result payload. Coalescing queued turn input
        // would discard runtime_action_results and replay follow-up text before it finishes.
        let (mut step_input, next_session) = if pending_coordination.is_some()
            || (!is_harness_between_turns(&session)
                && awaits_provider_tool_result(&session.history))
        {
            // Do not coalesce a workflow/provider result, but still classify this fresh human
            // answer before its typed carrier is consumed by approval coordination.
            let (prepared_session, prepared_input) =
                crate::prompt_selection::prepare_fresh_typed_input(
                    config.input_text_policy,
                    &session,
                    input.as_ref(),
                )?;
            (prepared_input, prepared_session)
        } else {
            let answered = crate::input_requests::answer_session_limit_before_deferred_input(
                config.input_text_policy,
                &session,
                input.as_ref(),
            )?;
            let (prepared_session, answered) = crate::prompt_selection::prepare_fresh_typed_input(
                config.input_text_policy,
                &session,
                answered.as_ref(),
            )?;
            consume_deferred_step_input(&prepared_session, answered, prefer_current)
        };
        session = next_session;
        let resolved_coordination = resolve_pending_coordination(
            emit.as_ref(),
            &session,
            step_input.as_ref(),
            Some(&config.tools),
        )
        .await?;
        if resolved_coordination.outcome == CoordinationOutcome::Unresolved {
            let held = match pending_coordination.as_ref() {
                Some(batch) => crate::task_prompt_publication::retain_answers(
                    config.clock.now_ms(),
                    &resolved_coordination.session,
                    batch,
                    step_input.as_ref(),
                )?,
                None => resolved_coordination.session,
            };
            return Ok(StepResult::park(held));
        }
        session = resolved_coordination.session.clone();
        if resolved_coordination.outcome == CoordinationOutcome::Resolved {
            (session, step_input) = crate::task_prompt_publication::take_answers(
                config.clock.now_ms(),
                &session,
                step_input.as_ref(),
            )?;
        }
        let coordination_messages = resolved_coordination.messages.clone();

        let typed_step_input = crate::input_requests::promote_authenticated_typed_answers(
            config.input_text_policy,
            &session,
            step_input.as_ref(),
        )?;
        let pending_request_ids = get_pending_input_request_ids(session.state.as_ref());
        let retired_request_ids: HashSet<String> =
            crate::prompt_origins::retired_local_request_ids(&session)?
                .into_iter()
                .collect();
        let current_step_input = drop_retired_request_responses(
            &pending_request_ids,
            &retired_request_ids,
            typed_step_input.as_ref(),
        );
        if let Some(input) = &typed_step_input {
            let stale = |response: &adam_protocol::InputResponse| {
                !pending_request_ids.contains(&response.request_id)
                    && (retired_request_ids.contains(&response.request_id)
                        || crate::session_limit_continuation::is_session_limit_continuation_request_id(
                            &response.request_id,
                        ))
            };
            for (index, response) in input.input_responses.iter().flatten().enumerate() {
                if stale(response) {
                    crate::usage_handoff::record_delivery_decision(
                        input,
                        crate::usage_handoff::SessionDeliveryCarrierSelection::PlainResponse {
                            index,
                        },
                        &response.request_id,
                        Some(response),
                        None,
                        crate::usage_handoff::SessionDeliveryDecisionOutcome::Ignored {
                            reason: "The input request is no longer pending.".into(),
                        },
                    )?;
                }
            }
            for (index, entry) in input
                .attributed_input_responses
                .iter()
                .flatten()
                .enumerate()
            {
                if stale(&entry.response) {
                    crate::usage_handoff::record_delivery_decision(
                        input,
                        crate::usage_handoff::SessionDeliveryCarrierSelection::AttributedResponse {
                            index,
                        },
                        &entry.response.request_id,
                        Some(&entry.response),
                        None,
                        crate::usage_handoff::SessionDeliveryDecisionOutcome::Ignored {
                            reason: "The input request is no longer pending.".into(),
                        },
                    )?;
                }
            }
        }
        let stale_conversion = convert_stale_responses_to_user_message(
            &coordination_messages,
            &pending_request_ids,
            current_step_input.as_ref(),
            &config.tools,
        )?;
        let (mut effective_step_input, mut preamble_step_input): (
            Option<StepInput>,
            Option<StepInput>,
        ) = match &stale_conversion {
            StaleResponseConversion::Converted {
                display_message,
                step_input,
            } => (
                Some(step_input.clone()),
                Some(StepInput {
                    message: Some(display_message.clone()),
                    ..step_input.clone()
                }),
            ),
            StaleResponseConversion::Unchanged { step_input } => {
                (step_input.clone(), step_input.clone())
            }
        };

        if is_harness_between_turns(&session)
            && pending_coordination.is_none()
            && !crate::pending_input_batches::has_deferred_step_input(&session)
            && typed_step_input.as_ref().is_some_and(|input| {
                input
                    .input_responses
                    .as_ref()
                    .is_some_and(|r| !r.is_empty())
                    || input
                        .attributed_input_responses
                        .as_ref()
                        .is_some_and(|r| !r.is_empty())
            })
            && effective_step_input.as_ref().is_none_or(|input| {
                input.message.is_none()
                    && input.message_auth.is_none()
                    && input.input_text.is_none()
                    && input.message_source_delivery_id.is_none()
                    && input.input_responses.is_none()
                    && input.attributed_input_responses.is_none()
                    && input.context.is_none()
                    && input.history.is_none()
                    && input.client_context.is_none()
                    && input.output_schema.is_none()
                    && input.runtime_action_results.is_none()
                    && input.framework_message_kind.is_none()
            })
        {
            // Removing an obsolete control response leaves no work to start a new turn.
            // Native receipts and text-response restrictions are metadata, not new work.
            // Companion input and pending workflow/provider results keep their normal path.
            return Ok(StepResult::park(session));
        }

        session = crate::steered_sign_in::withdraw_for_steering(
            config.input_text_policy,
            &session,
            preamble_step_input.as_ref(),
            emit.as_ref(),
        )
        .await?;

        let now = config.clock.now_ms();
        let expired_authorizations = expired_approval_authorizations(now, &session);
        let approval_authorizations: Vec<_> = get_approval_audit_state(session.state.as_ref())
            .active_candidates
            .into_iter()
            .filter(|candidate| candidate.expires_at > now)
            .flat_map(|candidate| {
                candidate
                    .authorization_challenges
                    .unwrap_or_default()
                    .into_iter()
                    .map(move |challenge| (candidate.request_id.clone(), challenge))
            })
            .collect();
        // With a resolver, each policy and resolved approval batch owns its origin restore.
        // Without one, retain replay from the already prepared current context.
        let response_authorization_tools = if config.resolve_step_dynamic_tools.is_none()
            && should_prepare_approval_replay_tools(
                config.input_text_policy,
                now,
                &session,
                effective_step_input.as_ref(),
            ) {
            match &store {
                Some(ctx) => build_response_authorization_tools_with_agent(
                    &config.tools,
                    Some(&*ctx.lock()),
                    config.agent_approval.as_ref(),
                )?,
                None => config.tools.clone(),
            }
        } else {
            config.tools.clone()
        };
        let policy_preparation = match &store {
            Some(context) => Some(ApprovalPolicyPreparation {
                context: context.clone(),
                authored_tools: config.tools.clone(),
                agent_approval: config.agent_approval.clone(),
                prepare_turn: config.prepare_approval_turn.clone(),
                resolve: config.resolve_step_dynamic_tools.clone(),
                event: StepStartedData {
                    model_id: session
                        .agent
                        .model_reference
                        .as_ref()
                        .map(|reference| reference.id().to_string())
                        .unwrap_or_else(|| "dynamic".into()),
                    sequence: emission_state.sequence,
                    step_index: emission_state.step_index,
                    turn_id: emission_state.turn_id.clone(),
                },
                messages: prepare_history.project(&coordination_messages, session.state.as_ref()),
            }),
            _ => None,
        };
        let coordinated = match coordinate_approval_delivery_with_preparation(
            now,
            &session,
            effective_step_input.as_ref(),
            &response_authorization_tools,
            policy_preparation.as_ref(),
        )
        .await
        {
            Ok(coordinated) => coordinated,
            Err(error) if error.is_dynamic_connection_resolution() => {
                return recover_dynamic_connection_resolution(
                    error,
                    emit.as_ref(),
                    &emission_state,
                    session,
                    config.abort.as_ref(),
                    effective_step_input.as_ref(),
                )
                .await;
            }
            Err(error) => return Err(error),
        };
        session = coordinated.session.clone();
        crate::prompt_selection::publish_prompt_view(&session)?;
        if !coordinated.unavailable_requests.is_empty() {
            let mut retired = crate::hitl::approval_input_requests::retire_unavailable_approvals(
                &session,
                &coordination_messages,
                &coordinated.unavailable_requests,
            );
            retired.session = crate::prompt_origins::record_local_resolutions(
                &retired.session,
                &retired.resolved_inputs,
            )?;
            session = replace_session_history(&retired.session, retired.messages.clone());
            crate::applied_session::record(session.clone(), coordinated.step_input.clone());
            emit_resolved_inputs(config, emit.as_ref(), &session.session_id, &retired).await?;
        }
        let completed_approval_response = get_approval_audit_state(session.state.as_ref())
            .candidate_history
            .iter()
            .any(|candidate| {
                candidate.event_emitted != Some(true)
                    && matches!(
                        candidate.status,
                        ApprovalCandidateStatus::Rejected
                            | ApprovalCandidateStatus::Failed
                            | ApprovalCandidateStatus::TimedOut
                    )
            });
        if let Some(emit) = &emit {
            let completed_authorizations = expired_authorizations
                .into_iter()
                .map(|challenge| (challenge, "Approval response expired."))
                .chain(
                    approval_authorizations
                        .into_iter()
                        .filter(|(request_id, _)| {
                            coordinated.unavailable_requests.contains(request_id)
                        })
                        .map(|(_, challenge)| {
                            (
                                challenge,
                                crate::input_request_resolution::TOOL_UNAVAILABLE_MESSAGE,
                            )
                        }),
                );
            for (challenge, reason) in completed_authorizations {
                emit(
                    StreamEventBody::AuthorizationCompleted(AuthorizationCompletedData {
                        name: challenge.name,
                        outcome: AuthorizationOutcome::Failed,
                        sequence: emission_state.sequence,
                        step_index: emission_state.step_index,
                        turn_id: emission_state.turn_id.clone(),
                        attempt_id: challenge.attempt_id,
                        authorization: Some(challenge.challenge),
                        candidate_id: challenge.candidate_id,
                        reason: Some(reason.into()),
                    }),
                    None,
                )
                .await?;
            }
            for message in &coordinated.feedback {
                emit(
                    create_message_completed_event(
                        None,
                        Some(message.clone()),
                        emission_state.sequence,
                        emission_state.step_index,
                        emission_state.turn_id.clone(),
                    ),
                    None,
                )
                .await?;
            }
            let audit = get_approval_audit_state(session.state.as_ref());
            for candidate in audit
                .active_candidates
                .iter()
                .filter(|c| c.pending_event_emitted != Some(true))
            {
                let origin = crate::approval_candidates::approval_request_event(
                    session.state.as_ref(),
                    &candidate.request_id,
                );
                emit(
                    StreamEventBody::ApprovalCandidate(ApprovalCandidateData {
                        candidate_id: candidate.candidate_id.clone(),
                        outcome: ApprovalCandidateOutcome::Pending,
                        request_id: candidate.request_id.clone(),
                        responder_principal_id: candidate.responder.principal_id.clone(),
                        reason: None,
                        sequence: origin
                            .as_ref()
                            .map_or(emission_state.sequence, |event| event.sequence),
                        step_index: origin
                            .as_ref()
                            .map_or(emission_state.step_index, |event| event.step_index),
                        turn_id: origin.as_ref().map_or_else(
                            || emission_state.turn_id.clone(),
                            |event| event.turn_id.clone(),
                        ),
                    }),
                    None,
                )
                .await?;
                session = session.with_state(mark_approval_candidate_pending_event_emitted(
                    &candidate.candidate_id,
                    session.state.as_ref(),
                ));
            }
            for candidate in audit.candidate_history.iter().filter(|c| {
                c.event_emitted != Some(true) && c.status != ApprovalCandidateStatus::Allowed
            }) {
                let origin = crate::approval_candidates::approval_request_event(
                    session.state.as_ref(),
                    &candidate.request_id,
                );
                let outcome = match candidate.status {
                    ApprovalCandidateStatus::Rejected => ApprovalCandidateOutcome::Rejected,
                    ApprovalCandidateStatus::Failed => ApprovalCandidateOutcome::Failed,
                    ApprovalCandidateStatus::TimedOut => ApprovalCandidateOutcome::TimedOut,
                    ApprovalCandidateStatus::Stale => ApprovalCandidateOutcome::Stale,
                    ApprovalCandidateStatus::Pending
                    | ApprovalCandidateStatus::AuthorizationRequired => {
                        ApprovalCandidateOutcome::Pending
                    }
                    ApprovalCandidateStatus::Allowed => continue,
                };
                emit(
                    StreamEventBody::ApprovalCandidate(ApprovalCandidateData {
                        candidate_id: candidate.candidate_id.clone(),
                        outcome,
                        request_id: candidate.request_id.clone(),
                        responder_principal_id: candidate.responder.principal_id.clone(),
                        reason: candidate.reason.clone(),
                        sequence: origin
                            .as_ref()
                            .map_or(emission_state.sequence, |event| event.sequence),
                        step_index: origin
                            .as_ref()
                            .map_or(emission_state.step_index, |event| event.step_index),
                        turn_id: origin.as_ref().map_or_else(
                            || emission_state.turn_id.clone(),
                            |event| event.turn_id.clone(),
                        ),
                    }),
                    None,
                )
                .await?;
                session = session.with_state(mark_approval_candidate_history_event_emitted(
                    &candidate.candidate_id,
                    session.state.as_ref(),
                ));
            }
            for settlement in audit
                .settlements
                .iter()
                .filter(|s| s.event_emitted != Some(true))
            {
                let origin = crate::approval_candidates::approval_request_event(
                    session.state.as_ref(),
                    &settlement.request_id,
                );
                emit(
                    StreamEventBody::ApprovalSettled(ApprovalSettledData {
                        deciding_receipt_id: origin
                            .as_ref()
                            .and(settlement.deciding_receipt_id.clone()),
                        outcome: match settlement.outcome {
                            crate::approval_candidates::ApprovalSettlementOutcome::Allowed => {
                                ApprovalSettledOutcome::Approved
                            }
                            crate::approval_candidates::ApprovalSettlementOutcome::Cancelled => {
                                ApprovalSettledOutcome::Cancelled
                            }
                        },
                        request_id: settlement.request_id.clone(),
                        responder_principal_id: settlement.actor.principal_id.clone(),
                        sequence: origin
                            .as_ref()
                            .map_or(emission_state.sequence, |event| event.sequence),
                        step_index: origin
                            .as_ref()
                            .map_or(emission_state.step_index, |event| event.step_index),
                        turn_id: origin.as_ref().map_or_else(
                            || emission_state.turn_id.clone(),
                            |event| event.turn_id.clone(),
                        ),
                    }),
                    None,
                )
                .await?;
                session = session.with_state(mark_approval_settlement_event_emitted(
                    &settlement.request_id,
                    session.state.as_ref(),
                ));
            }
        }
        match coordinated.kind {
            ApprovalDeliveryKind::Park => return Ok(StepResult::park(session)),
            ApprovalDeliveryKind::ContinueCoordination => {
                if completed_approval_response
                    && get_approval_audit_state(session.state.as_ref())
                        .active_candidates
                        .is_empty()
                    && get_pending_authorization(session.state.as_ref()).is_none()
                    && let Some(emit) = &emit
                    && config.mode == RunMode::Conversation
                {
                    emit(session_waiting_event(&session.continuation_token), None).await?;
                }
                let continued = match &coordinated.step_input {
                    None => session,
                    Some(step_input) => queue_deferred_step_input(&session, step_input),
                };
                return Ok(StepResult::new(StepNext::Continue, continued));
            }
            _ => {}
        }
        if !coordinated.challenges.is_empty() {
            if let Some(emit) = &emit {
                for challenge in &coordinated.challenges {
                    emit(
                        StreamEventBody::AuthorizationRequired(AuthorizationRequiredData {
                            principal_identity: challenge.principal_identity.clone(),
                            principal_id: challenge
                                .principal
                                .as_ref()
                                .and_then(|principal| principal.user_id())
                                .map(str::to_string),
                            description: challenge.challenge.instructions.clone().unwrap_or_else(
                                || format!("Authorization required for {}", challenge.name),
                            ),
                            name: challenge.name.clone(),
                            sequence: emission_state.sequence,
                            step_index: emission_state.step_index,
                            turn_id: emission_state.turn_id.clone(),
                            attempt_id: None,
                            authorization: Some(challenge.challenge.clone()),
                            candidate_id: challenge.candidate_id.clone(),
                            webhook_url: Some(challenge.hook_url.clone()),
                        }),
                        None,
                    )
                    .await?;
                }
            }
            let parked = match &coordinated.step_input {
                None => session,
                Some(step_input) => queue_deferred_step_input(&session, step_input),
            };
            let state = set_pending_authorization(parked.state.as_ref(), &coordinated.challenges);
            let state = crate::clear_context::remember_authorization_coordinates(
                state,
                &coordinated.challenges,
                crate::pending_input_batches::PendingInputBatchEvent {
                    sequence: emission_state.sequence,
                    step_index: emission_state.step_index,
                    turn_id: emission_state.turn_id.clone(),
                },
            )?;
            return Ok(StepResult::park(parked.with_state(Some(state))));
        }

        // Only the first complete approval batch resolves in this step. Restore its origin
        // again so another candidate's later policy cannot supply this request's approval key.
        let response_authorization_tools = if let Some(batch) = pending_coordination.as_ref()
            && resolved_coordination.outcome == CoordinationOutcome::Resolved
            && has_tail_approval_response(&coordination_messages)
        {
            // Completed workflows resume approved local siblings with their original tools.
            // Restoring resources does not advance the public turn or reauthorize a response.
            if let (Some(ctx), Some(resolve)) = (&store, &config.resolve_step_dynamic_tools) {
                resolve(crate::types::ResolveStepDynamicToolsInput {
                    ctx: ctx.clone(),
                    event: StepStartedData {
                        model_id: session
                            .agent
                            .model_reference
                            .as_ref()
                            .map(|reference| reference.id().to_string())
                            .unwrap_or_else(|| "dynamic".into()),
                        sequence: batch.event.sequence,
                        step_index: batch.event.step_index,
                        turn_id: batch.event.turn_id.clone(),
                    },
                    messages: prepare_history
                        .project(&coordination_messages, session.state.as_ref()),
                })
                .await?;
                build_response_authorization_tools_with_agent(
                    &config.tools,
                    Some(&*ctx.lock()),
                    config.agent_approval.as_ref(),
                )?
            } else {
                response_authorization_tools
            }
        } else {
            match &policy_preparation {
                Some(preparation) => preparation
                    .tools_for_answered_batch(
                        config.input_text_policy,
                        &session,
                        coordinated.step_input.as_ref(),
                    )
                    .await?
                    .unwrap_or(response_authorization_tools),
                None => response_authorization_tools,
            }
        };
        let resolve_key = resolve_approval_key_from_tools(&response_authorization_tools);
        let active_turn_id_for_input = pending_coordination
            .map(|batch| batch.event.turn_id)
            .unwrap_or_else(|| active_turn_id(&emission_state));
        let published_question_message = match incoming_question.as_ref() {
            Some((scope, incoming)) => {
                publish_held_question_message(
                    config,
                    emit.as_ref(),
                    &session,
                    incoming,
                    scope,
                    store.as_ref(),
                )
                .await?
            }
            None => None,
        };
        if let Some(published) = published_question_message.as_ref()
            && let Some(preamble) = preamble_step_input.as_mut()
            && preamble.message.as_ref() == Some(published)
        {
            // Only suppress the exact publication duplicate; resolution/model history still
            // receives the original accepted text, parts, auth and native answer evidence.
            preamble.message = None;
        }

        let mut pending = resolve_pending_input_with_policies(
            config.input_text_policy,
            config.approval_wait_message_policy,
            config.mode != RunMode::Conversation,
            Some(&coordination_messages),
            Some(&resolve_key),
            Some(active_turn_id_for_input.as_str()),
            !is_harness_between_turns(&session),
            &session,
            coordinated.step_input.as_ref(),
        )?;
        crate::prompt_selection::publish_prompt_view(&pending.session)?;
        crate::applied_session::record(
            pending.session.with_history(pending.messages.clone()),
            if pending.consumed_message || pending.deferred_message {
                None
            } else {
                effective_step_input.clone()
            },
        );
        if pending.outcome == ResolutionOutcome::Unresolved {
            let holds_input = crate::prompt_selection::current_question_hold(&pending.session)?
                .is_some()
                || crate::prompt_selection::current_approval_hold(&pending.session)?.is_some();
            let holds_budget =
                crate::input_requests::has_pending_session_limit_input(&pending.session)?;
            let mut parked_session =
                if resolved_coordination.outcome == CoordinationOutcome::Resolved {
                    pending
                        .session
                        .with_history(validate_harness_model_messages(
                            coordination_messages.clone(),
                        )?)
                } else {
                    pending.session.clone()
                };
            if let Some(emit) = &emit
                && config.mode == RunMode::Conversation
                && !holds_input
                && !holds_budget
                && pending.deferred_message
                && has_step_input(input.as_ref())
            {
                let deferred_input = create_turn_input_messages(effective_step_input.as_ref());
                if let Some(store) = &store {
                    let projected = prepare_history
                        .project(&parked_session.history, parked_session.state.as_ref());
                    let mut guard = store.lock();
                    prepare_dynamic_instruction_preamble(&mut guard, projected);
                    prepare_memory_preamble(
                        &mut guard,
                        adam_context::keys::PreparedMemoryPreamble {
                            projector: context_projector(config),
                            history: parked_session.history.to_vec(),
                            input: deferred_input.clone(),
                            state: parked_session.state.clone(),
                        },
                    );
                }
                let trace = self.prepare_preamble_trace(&emission_state).await?;
                let mut preamble_messages = parked_session.history.clone();
                preamble_messages.extend(deferred_input.iter().cloned());
                let preamble_result = emit_turn_preamble(
                    emit,
                    preamble_step_input
                        .as_ref()
                        .unwrap_or(&StepInput::default()),
                    &emission_state,
                    prepare_history.project(&preamble_messages, parked_session.state.as_ref()),
                    config.runtime_identity.as_ref(),
                    trace.as_ref(),
                )
                .await;
                let (instruction_messages, memory_commit) = drain_store(store.as_ref());
                let mut history = parked_session.history.clone();
                if let Some(commit) = &memory_commit {
                    history.extend(commit.recalled_messages.iter().cloned());
                }
                history.extend(instruction_messages);
                parked_session = HarnessSession {
                    history: validate_harness_model_messages(history)?,
                    state: memory_commit
                        .as_ref()
                        .map(|c| Some(c.state.clone()))
                        .unwrap_or_else(|| parked_session.state.clone()),
                    ..parked_session
                };
                match preamble_result {
                    Err(error) => {
                        return self
                            .fail_boundary_event(
                                Some(emit),
                                error,
                                &HarnessEmissionState {
                                    assistant_output_started: None,
                                    session_started: true,
                                    sequence: emission_state.sequence,
                                    step_index: 0,
                                    turn_id: active_turn_id(&emission_state),
                                },
                                parked_session,
                                has_delegated_caller,
                            )
                            .await;
                    }
                    Ok(next) => emission_state = next,
                }
                emission_state = emit_turn_epilogue_with_history(
                    emit,
                    &emission_state,
                    config.mode,
                    &parked_session.continuation_token,
                    &parked_session.history,
                )
                .await?;
                return Ok(StepResult::park(set_harness_emission_state(
                    &parked_session,
                    &emission_state,
                )));
            }
            if resolved_coordination.outcome == CoordinationOutcome::Resolved {
                if let Some(emit) = &emit
                    && config.mode == RunMode::Conversation
                    && !holds_input
                    && !holds_budget
                {
                    emission_state = emit_turn_epilogue_with_history(
                        emit,
                        &emission_state,
                        config.mode,
                        &parked_session.continuation_token,
                        &parked_session.history,
                    )
                    .await?;
                    parked_session = set_harness_emission_state(&parked_session, &emission_state);
                }
                return Ok(StepResult::park(parked_session));
            }
            if (completed_approval_response
                || (pending.consumed_message
                    && crate::prompt_selection::has_typed_question_waiting(&pending.session)?))
                && get_pending_authorization(pending.session.state.as_ref()).is_none()
                && let Some(emit) = &emit
                && config.mode == RunMode::Conversation
                && !holds_input
                && !holds_budget
            {
                // A refused response settles its delivery, not the original request or turn.
                emit(
                    session_waiting_event(&pending.session.continuation_token),
                    None,
                )
                .await?;
            }
            return Ok(StepResult::park(pending.session));
        }

        pending.session = crate::prompt_origins::record_local_resolutions(
            &pending.session,
            &pending.resolved_inputs,
        )?;
        emit_resolved_inputs(config, emit.as_ref(), &session.session_id, &pending).await?;

        if config.mode == RunMode::Conversation
            && let Some(hold) = crate::prompt_selection::current_question_hold(&pending.session)?
            && !pending.resolved_inputs.is_empty()
            && pending
                .resolved_inputs
                .iter()
                .all(|batch| batch.event.turn_id != hold.turn_id)
            && find_approval_resumes(&pending.messages).is_empty()
        {
            // Settling an older non-executable response cannot fund a provider call while
            // this turn still awaits its own Question. Retain the real denial and audit.
            return Ok(StepResult::park(
                pending
                    .session
                    .with_history(validate_harness_model_messages(pending.messages)?),
            ));
        }

        // Answers (including native receipt evidence) were consumed above. Only steering data
        // waits for the response that can open with the provider's deferred result.
        let awaiting_provider = !is_harness_between_turns(&pending.session)
            && awaits_provider_tool_result(&pending.messages);
        if awaiting_provider {
            if let Some(input) = effective_step_input.as_mut() {
                let mut steering = take_steering_input(input);
                if pending.consumed_message || pending.deferred_message {
                    steering.message = None;
                    steering.message_auth = None;
                    steering.input_text = None;
                    steering.message_source_delivery_id = None;
                    steering.framework_message_kind = None;
                }
                if pending.deferred_context {
                    steering.context = None;
                    steering.history = None;
                    steering.client_context = None;
                }
                if has_step_input(Some(&steering))
                    || steering.context.is_some()
                    || steering.client_context.is_some()
                {
                    pending.session = queue_deferred_step_input(&pending.session, &steering);
                }
            }
            if let Some(input) = preamble_step_input.as_mut() {
                let _ = take_steering_input(input);
            }
        }

        if let Some(context) = &store {
            if let Some(report) = &completion_report {
                crate::authorization::restore_completion_report(
                    &mut context.lock(),
                    report.clone(),
                );
            }
            if let Some(install) = &authorization_scope {
                crate::authorization::install_native_authorization_scope(
                    &mut context.lock(),
                    install.clone(),
                );
            }
        }
        let signin =
            crate::signin_resume::prepare(store.as_ref(), &pending.session, config).await?;
        if config.mode == RunMode::Conversation
            && signin.calls.is_empty()
            && find_approval_resumes(&pending.messages).is_empty()
            && crate::prompt_selection::current_authorization_hold(&pending.session)?.is_some()
        {
            // A completed callback may finish one captured call while siblings still wait.
            // Keep its actual result, then let the remaining native sign-in own progression.
            let mut parked = pending
                .session
                .with_history(validate_harness_model_messages(pending.messages)?);
            if let Some(input) = effective_step_input.as_mut() {
                let mut steering = take_steering_input(input);
                steering.output_schema = input.output_schema.take();
                if pending.consumed_message || pending.deferred_message {
                    steering.message = None;
                    steering.message_auth = None;
                    steering.input_text = None;
                    steering.message_source_delivery_id = None;
                    steering.framework_message_kind = None;
                }
                if pending.deferred_context {
                    steering.context = None;
                    steering.history = None;
                    steering.client_context = None;
                }
                if has_step_input(Some(&steering))
                    || steering.context.is_some()
                    || steering.client_context.is_some()
                    || steering.output_schema.is_some()
                {
                    parked = queue_deferred_step_input(&parked, &steering);
                }
            }
            return Ok(StepResult::park(parked));
        }
        let mut approval_replay_tools = crate::approval_tool_bindings::prepare(
            store.as_ref(),
            &pending.session,
            &pending.messages,
            config,
        )
        .await?;

        for (id, tool) in signin.tools {
            if approval_replay_tools.tools.insert(id, tool).is_some() {
                return Err(HarnessError::type_error(
                    "A call has conflicting retained executors.",
                ));
            }
        }
        approval_replay_tools.contexts.extend(signin.contexts);

        // --- Turn preamble --------------------------------------------------------------
        let turn_id = active_turn_id(&emission_state);
        let mut stored_client_context =
            get_turn_client_context_state(pending.session.state.as_ref(), &turn_id);
        let client_context: Option<Vec<String>> = if pending.deferred_context {
            None
        } else {
            effective_step_input
                .as_ref()
                .and_then(|input| input.client_context.clone())
        };
        let active_client_context = client_context
            .clone()
            .or_else(|| stored_client_context.as_ref().map(|c| c.messages.clone()));
        let ephemeral_context_messages: Vec<ModelMessage> = active_client_context
            .clone()
            .unwrap_or_default()
            .into_iter()
            .map(|content| {
                create_framework_user_message(UserMessageKind::ContextInstruction, content)
            })
            .collect();
        let mut prepared_turn_input = if pending.deferred_context {
            Vec::new()
        } else {
            crate::messages::create_imported_history_messages(
                effective_step_input
                    .as_ref()
                    .and_then(|i| i.history.as_deref())
                    .unwrap_or_default(),
            )
        };
        if let Some(context) = effective_step_input
            .as_ref()
            .and_then(|input| input.context.as_ref())
            && !pending.deferred_context
        {
            for entry in context {
                prepared_turn_input.push(create_framework_user_message(
                    UserMessageKind::ContextInstruction,
                    entry.clone(),
                ));
            }
        }
        let framework_message_kind =
            framework_message_kind_for_step_input(effective_step_input.as_ref());
        let normalized_turn_content = normalize_user_content(
            effective_step_input
                .as_ref()
                .and_then(|i| i.message.as_ref()),
        );
        let staged_turn_content = match normalized_turn_content {
            Some(content) if !pending.deferred_message && !pending.consumed_message => {
                Some(stage_attachments_to_sandbox(content).await?)
            }
            _ => None,
        };
        if let Some(content) = &staged_turn_content {
            // The upload has already been stored. Cancellation before a model checkpoint must
            // recover this reference rather than replaying the original inline bytes or URL.
            crate::applied_session::record(
                pending.session.with_history(pending.messages.clone()),
                Some(StepInput {
                    message: Some(content.clone()),
                    ..effective_step_input.clone().unwrap_or_default()
                }),
            );
        }
        let has_user_message = staged_turn_content.is_some() && framework_message_kind.is_none();
        if let Some(content) = staged_turn_content {
            prepared_turn_input.push(match framework_message_kind {
                None => create_user_message(UserMessageKind::User, content, None),
                Some(kind) => create_framework_user_message(kind, content),
            });
        }

        let mut instruction_messages: Vec<ModelMessage> = Vec::new();
        let mut memory_commit: Option<adam_context::keys::PendingMemoryCommit> = None;
        if let Some(emit) = &emit
            && !awaiting_provider
            && (has_step_input(effective_step_input.as_ref())
                || has_step_input(coordinated.step_input.as_ref()))
        {
            if let Some(store) = &store {
                let projected = prepare_history
                    .project(&pending.session.history, pending.session.state.as_ref());
                let mut input_messages = ephemeral_context_messages.clone();
                input_messages.extend(prepared_turn_input.iter().cloned());
                let mut guard = store.lock();
                prepare_dynamic_instruction_preamble(&mut guard, projected);
                prepare_memory_preamble(
                    &mut guard,
                    adam_context::keys::PreparedMemoryPreamble {
                        projector: context_projector(config),
                        history: pending.messages.to_vec(),
                        input: input_messages,
                        state: pending.session.state.clone(),
                    },
                );
            }
            let trace = self.prepare_preamble_trace(&emission_state).await?;
            let mut preamble_messages = pending.messages.clone();
            preamble_messages.extend(ephemeral_context_messages.iter().cloned());
            preamble_messages.extend(prepared_turn_input.iter().cloned());
            let mut publication_input = preamble_step_input.clone().unwrap_or_default();
            if pending.deferred_message {
                // Open the turn for the result drain; publish its queued message when that
                // input is consumed, preserving the original deferred input and attribution.
                publication_input.message = None;
            }
            let preamble_result = emit_turn_preamble(
                emit,
                &publication_input,
                &emission_state,
                prepare_history.project(&preamble_messages, pending.session.state.as_ref()),
                config.runtime_identity.as_ref(),
                trace.as_ref(),
            )
            .await;
            let (drained_instructions, drained_commit) = drain_store(store.as_ref());
            instruction_messages = drained_instructions;
            memory_commit = drained_commit;
            match preamble_result {
                Err(error) => {
                    let mut history = pending.session.history.clone();
                    if let Some(commit) = &memory_commit {
                        history.extend(commit.recalled_messages.iter().cloned());
                    }
                    history.extend(instruction_messages);
                    history.extend(prepared_turn_input.iter().cloned());
                    let failed_session = HarnessSession {
                        history: validate_harness_model_messages(history)?,
                        state: memory_commit
                            .as_ref()
                            .map(|c| Some(c.state.clone()))
                            .unwrap_or_else(|| pending.session.state.clone()),
                        ..pending.session.clone()
                    };
                    return self
                        .fail_boundary_event(
                            Some(emit),
                            error,
                            &HarnessEmissionState {
                                assistant_output_started: None,
                                session_started: true,
                                sequence: emission_state.sequence,
                                step_index: 0,
                                turn_id: active_turn_id(&emission_state),
                            },
                            failed_session,
                            has_delegated_caller,
                        )
                        .await;
                }
                Ok(next) => emission_state = next,
            }
            if let Some(instrumentation) = &config.instrumentation {
                instrumentation.set_turn_id(&emission_state.turn_id);
            }
        }

        let history_length = pending.session.history.len();
        let mut preamble_messages = memory_commit
            .as_ref()
            .map(|commit| commit.recalled_messages.clone())
            .unwrap_or_default();
        preamble_messages.extend(instruction_messages);
        {
            let mut history = pending.session.history.clone();
            history.extend(preamble_messages.iter().cloned());
            session = set_harness_emission_state(
                &HarnessSession {
                    history: validate_harness_model_messages(history)?,
                    state: memory_commit
                        .as_ref()
                        .map(|c| Some(c.state.clone()))
                        .unwrap_or_else(|| pending.session.state.clone()),
                    ..pending.session.clone()
                },
                &emission_state,
            );
        }
        session = crate::held_turn::running(&session, &emission_state)?;
        // Recall and instruction messages precede the pending transcript: its final tool
        // approval response still identifies the original executable approved call.
        let mut messages = pending.messages.clone();
        if !preamble_messages.is_empty() {
            let split = history_length.min(messages.len());
            let tail = messages.split_off(split);
            messages.extend(preamble_messages);
            messages.extend(tail);
        }
        let mut messages = validate_harness_model_messages(messages)?;

        // A resolved session-limit continuation prompt grants a fresh budget or ends the session.
        match apply_session_limit_continuation(
            config,
            emit.as_ref(),
            &emission_state,
            pending.limit_continuation,
            &session,
        )
        .await?
        {
            Err(result) => return Ok(result),
            Ok(next) => session = next,
        }

        let repaired = repair_tool_history(
            &messages,
            prepared_turn_input.is_empty(),
            &session,
            &pending.resolved_inputs,
        )?;
        session = crate::turn_input::inserted(&session, &repaired.insertions);
        if let Some(context) = &mut stored_client_context {
            for position in &repaired.insertions {
                if *position <= context.insertion_index {
                    context.insertion_index += 1;
                }
            }
        }
        messages = repaired.messages;

        // Announce the parked-agents listing before any new user input.
        let agent_store = get_agent_handle_store(session.state.as_ref())?;
        if !has_unanswered_tool_call(&messages) {
            let task_agent_views = match current_background_tool_executor() {
                Some(executor) => Some(executor.read_agent_views().await?),
                None => None,
            };
            let agent_views: Option<Vec<AgentView>> = match task_agent_views {
                Some(views) if !views.is_empty() => {
                    let store_views = project_parked_agent_handles(
                        agent_store.as_ref().unwrap_or(&Default::default()),
                    )
                    .into_iter()
                    .map(|handle| AgentView {
                        availability: AgentAvailability::Available,
                        id: handle.identity().id.clone(),
                        name: handle.identity().name.clone(),
                        status_line: match &handle {
                            AgentHandle::Parked { last_status, .. } => Some(last_status.clone()),
                            _ => None,
                        },
                        task_id: None,
                        task_status: None,
                    });
                    Some(store_views.chain(views).collect())
                }
                _ => None,
            };
            let projected = prepare_history.project(&messages, session.state.as_ref());
            if let Some(announcement) = resolve_agents_announcement(
                agent_views.as_deref(),
                &projected,
                agent_store.as_ref(),
            ) {
                messages.push(create_framework_user_message(
                    UserMessageKind::ContextState,
                    announcement,
                ));
            }
        }

        // Keep ephemeral client context at the same position across durable steps.
        let mut turn_client_context = stored_client_context.clone();
        if let Some(client_context) = &client_context {
            turn_client_context = Some(TurnClientContextState {
                insertion_index: stored_client_context
                    .as_ref()
                    .map(|c| c.insertion_index)
                    .unwrap_or(messages.len()),
                messages: client_context.clone(),
                turn_id: turn_id.clone(),
            });
        }
        if let Some(context) = &turn_client_context {
            session = set_turn_client_context_state(&session, context);
        }
        if has_user_message && follows_tool_results(&messages) {
            messages.push(ModelMessage::assistant_text(TOOL_RESULT_BOUNDARY));
        }
        session =
            crate::turn_input::admit(&session, &turn_id, messages.len(), &prepared_turn_input);
        messages.extend(prepared_turn_input.iter().cloned());
        session = session.with_history(messages.clone());
        crate::applied_session::record(session.clone(), None);
        // Start hooks may cancel after publication. Retain admitted state before stopping,
        // and do not enter model resolution or authored definition callbacks after that decision.
        throw_if_turn_aborted(config.abort.as_ref())?;

        let create_model_messages = |durable: &[ModelMessage],
                                     context: Option<&TurnClientContextState>|
         -> Vec<ModelMessage> {
            let Some(context) = context.filter(|c| !c.messages.is_empty()) else {
                return durable.to_vec();
            };
            let insertion_index = context.insertion_index.min(durable.len());
            let mut result = durable[..insertion_index].to_vec();
            result.extend(context.messages.iter().map(|content| {
                create_framework_user_message(UserMessageKind::ContextInstruction, content.clone())
            }));
            result.extend(durable[insertion_index..].iter().cloned());
            result
        };
        let mut projected_messages = validate_harness_model_messages(prepare_history.project(
            &create_model_messages(&messages, turn_client_context.as_ref()),
            session.state.as_ref(),
        ))?;

        // Accepted callbacks retain their opening capture. Finish that work before invoking
        // any current resolver; the next Continue prepares the actual provider call.
        let accepted_work_only = !signin.calls.is_empty()
            || (config.prepare_dynamic_definitions.is_some()
                && !find_approval_resumes(&messages).is_empty());

        // --- Model + tools --------------------------------------------------------------
        let resolved_model: ResolvedRuntimeModel = {
            let outcome: HarnessResult<ResolvedRuntimeModel> = async {
                if !accepted_work_only
                    && let (Some(ctx), Some(dispatch)) =
                        (&store, &config.dispatch_dynamic_model_event)
                {
                    dispatch(crate::types::DispatchDynamicModelEventInput {
                        ctx: ctx.clone(),
                        event: StreamEventBody::StepStarted(StepStartedData {
                            model_id: String::new(),
                            sequence: emission_state.sequence,
                            step_index: emission_state.step_index,
                            turn_id: active_turn_id(&emission_state),
                        }),
                        messages: projected_messages.clone(),
                    })
                    .await?;
                }
                resolve_effective_runtime_model(config, store.as_ref(), &session).await
            }
            .await;
            match outcome {
                Ok(resolved) => resolved,
                Err(error) => {
                    return self
                        .fail_model_selection(
                            emit.as_ref(),
                            error,
                            &emission_state,
                            session,
                            has_delegated_caller,
                        )
                        .await;
                }
            }
        };
        session = resolved_model.session;
        let model = resolved_model.model;
        let cache_path = detect_prompt_cache_path(model.as_ref());
        let marker = (cache_path == PromptCachePath::AnthropicDirect).then(|| {
            anthropic_cache_marker_with_ttl(
                session
                    .agent
                    .model_reference
                    .as_ref()
                    .and_then(|reference| reference.model.prompt_cache_ttl),
            )
        });
        let attribution_headers = build_gateway_attribution_headers(&model, config);
        projected_messages =
            validate_harness_model_messages(normalize_model_messages(&prepare_history.project(
                &create_model_messages(&messages, turn_client_context.as_ref()),
                session.state.as_ref(),
            )))?;

        if !accepted_work_only
            && let Some(emit) = &emit
            && let Err(error) = emit_step_started(
                emit,
                &emission_state,
                require_session_model_reference(&session)?.id(),
                Some(projected_messages.clone()),
            )
            .await
        {
            return self
                .fail_boundary_event(
                    Some(emit),
                    error,
                    &emission_state,
                    session,
                    has_delegated_caller,
                )
                .await;
        }
        // step.started subscribers have finished; cancellation precedes authored preparation.
        throw_if_turn_aborted(config.abort.as_ref())?;
        if !accepted_work_only
            && let (Some(ctx), Some(prepare)) = (&store, &config.prepare_dynamic_definitions)
        {
            let prepared = prepare(crate::types::PrepareDynamicDefinitionsInput {
                ctx: ctx.clone(),
                step: StepStartedData {
                    model_id: require_session_model_reference(&session)?.id().to_string(),
                    sequence: emission_state.sequence,
                    step_index: emission_state.step_index,
                    turn_id: active_turn_id(&emission_state),
                },
                messages: projected_messages.clone(),
            })
            .await;
            if let Err(error) = prepared {
                if error.is_dynamic_connection_resolution() {
                    return recover_dynamic_connection_resolution(
                        error,
                        emit.as_ref(),
                        &emission_state,
                        session,
                        config.abort.as_ref(),
                        None,
                    )
                    .await;
                }
                if error.is_sandbox_files()
                    && config.mode == RunMode::Conversation
                    && !has_delegated_caller
                    && let Some(emit) = &emit
                {
                    throw_if_turn_aborted(config.abort.as_ref())?;
                    return self
                        .fail_sandbox_files(emit, error, &emission_state, session)
                        .await;
                }
                return Err(error);
            }
        }
        let response_tools_for_approval = match &store {
            Some(ctx) => build_response_authorization_tools_with_agent(
                &config.tools,
                Some(&*ctx.lock()),
                config.agent_approval.as_ref(),
            )?,
            None => build_response_authorization_tools_with_agent(
                &config.tools,
                None,
                config.agent_approval.as_ref(),
            )?,
        };
        let approval_key_resolver = resolve_approval_key_from_tools(&response_tools_for_approval);
        let approved_tools = get_approved_tools(&session, Some(&approval_key_resolver));

        let is_first_turn = emission_state.sequence == 0;
        let (has_schedule_provenance, is_child, task_delivery_phase, task_delivery_policy) =
            match &store {
                Some(store) => {
                    let guard = store.lock();
                    (
                        is_first_turn && guard.has(&SCHEDULE_ID_KEY),
                        guard.has(&PARENT_SESSION_KEY),
                        guard.get(&TURN_TASK_DELIVERY_KEY).copied(),
                        guard.get(&TASK_DELIVERY_POLICY_KEY).copied(),
                    )
                }
                None => (false, false, None, None),
            };
        let delivery_policy = resolve_delivery_policy(ResolveDeliveryPolicyInput {
            has_output_schema: session.output_schema.is_some(),
            is_child,
            is_first_turn,
            has_schedule_provenance,
            task_delivery_policy,
            task_delivery_phase,
        });

        // --- Execute the model call -----------------------------------------------------
        let auth = store
            .as_ref()
            .and_then(|store| store.lock().get(&AUTH_KEY).cloned().flatten());
        let mut call = ModelCallState {
            provider_call_ids: self.provider_call_ids.clone(),
            attempt_calls: crate::emission::AttemptCalls::default(),
            inline_completion_journal: self.inline_completion_journal.clone(),
            config,
            emit: emit.clone(),
            terminal_emit,
            step_publication,
            interrupted_usage: None,
            store: store.clone(),
            session: session.clone(),
            messages: messages.clone(),
            projected_messages: projected_messages.clone(),
            prepared_turn_input: prepared_turn_input.clone(),
            turn_client_context: turn_client_context.clone(),
            emission_state: emission_state.clone(),
            model: model.clone(),
            marker,
            cache_path,
            attribution_headers,
            approved_tools,
            completion_report,
            authorization_scope,
            signin_calls: signin.calls,
            signin_origins: signin.origins,
            approval_replay_tools: approval_replay_tools.tools,
            approval_replay_contexts: approval_replay_tools.contexts,
            delivery_instruction: delivery_policy.instruction.map(str::to_string),
            turn_id: turn_id.clone(),
            auth,
            request_envelope_tokens: 0.0,
            compaction_failure: None,
            model_call_coordination_tools: config.tools.clone(),
            current_history: messages.clone(),
            current_history_state: None,
            model_messages_len: 0,
            empty_delivery_enabled: delivery_policy.allows_empty_delivery,
            has_delegated_caller,
            generation: self.generation.clone(),
            attempt_index: &mut self.attempt_index,
        };

        // Approval authorizes existing work, not another model call. Session spend limits
        // still gate the model call after these workflows have actually completed.
        if let Some(dispatched) = dispatch_approved_workflow_calls(ApprovedWorkflowDispatchInput {
            messages: &messages,
            resolved_inputs: &pending.resolved_inputs,
            session: &session,
            tools: &response_tools_for_approval,
            retained_tools: &call.approval_replay_tools,
            contexts: &call.approval_replay_contexts,
            config,
            emit: emit.as_ref(),
            abort: &self.generation.signal,
        })
        .await?
        {
            let session =
                set_harness_emission_state(&dispatched.session, &advance_step(&emission_state));
            return Ok(if dispatched.pending {
                StepResult::park(session)
            } else {
                StepResult::new(StepNext::Continue, session)
            });
        }

        if accepted_work_only {
            let outcome = call
                .run_single_model_call(
                    &ModelCallOptions {
                        accepted_work_only: true,
                        suppress_step_started_emission: true,
                        ..Default::default()
                    },
                    0,
                )
                .await;
            let result = match outcome {
                Ok(result) => result,
                Err(error) => {
                    if call.terminal_publication_rejected() {
                        return Err(error);
                    }
                    throw_if_session_stream_dead(&error)?;
                    if error.is_boundary_hook() {
                        let failed = call.fail_model_call(error).await?;
                        crate::authorization::completion_failure_settled(
                            call.completion_report.as_ref(),
                        );
                        return Ok(failed);
                    }
                    throw_if_turn_aborted(config.abort.as_ref())?;
                    if self.generation.interrupted() {
                        call.publish_steered_step_terminal().await?;
                        return call.finish_steered_step();
                    }
                    return Err(error);
                }
            };
            return Box::pin(handle_step_result(HandleStepResultInput {
                config,
                emit: emit.as_ref(),
                emission_state: call.emission_state.clone(),
                request_envelope_tokens: None,
                durable_model_prompt_message_count: None,
                quiet_root_model_response: false,
                prompt_messages: call.current_history.clone(),
                result: &result,
                session: call.session.clone(),
                coordination_tools: call.model_call_coordination_tools.clone(),
                retained_tools: call.approval_replay_tools.clone(),
            }))
            .await
            .map(StepResult::without_model_call);
        }

        let limit_result = enforce_session_usage_limit(
            config,
            emit.as_ref(),
            &emission_state,
            &projected_messages,
            &session,
        )
        .await?;
        if let Some(result) = limit_result {
            return Ok(result);
        }

        // A failed model call does not end the turn. Once the short retries inside
        // `run_one_model_call` are used up, the step is reissued: a new model call on the same
        // conversation, with a note that the earlier call gave no reply. Reissues share the
        // turn's recovery budget; when it is used up the turn stops with the failure.
        let spent_before_step =
            ModelCallRecoveryState::for_turn(&call.session, &emission_state.turn_id);
        let mut recovery = spent_before_step.clone();
        let mut call_options = ModelCallOptions {
            suppress_step_started_emission: true,
            ..Default::default()
        };
        let mut provider_tools_dropped = false;
        let result: HarnessStepResult = loop {
            let error = match call.run_one_model_call(call_options.clone()).await {
                Ok(result) => break result,
                Err(error) => error,
            };
            if call.terminal_publication_rejected() {
                return Err(error);
            }
            throw_if_session_stream_dead(&error)?;
            if error.is_boundary_hook() {
                let failed = call.fail_model_call(error).await?;
                crate::authorization::completion_failure_settled(call.completion_report.as_ref());
                return Ok(failed);
            }
            throw_if_turn_aborted(config.abort.as_ref())?;
            // A summary failure owns this turn's failure; neither ordinary model reissue nor
            // durable step replay should rerun compaction or lose the already-admitted input.
            if let Some(compaction_error) = call.compaction_failure.clone() {
                return call.fail_model_call(compaction_error).await;
            }
            if self.generation.interrupted() {
                call.publish_steered_step_terminal().await?;
                return call.finish_steered_step();
            }
            if is_turn_cancellation(&error) {
                return Err(error);
            }
            // A gateway-rejected provider tool is dropped once; the call is sent without it.
            if !provider_tools_dropped
                && let Some(degraded) = call.drop_unsupported_provider_tools(&error, &call_options)
            {
                provider_tools_dropped = true;
                call_options = degraded;
                continue;
            }
            let failure = describe_model_call_failure(&error);
            let pause_ms = match failure.recovery {
                ModelCallRecovery::Reissue => recovery.next_pause_ms(failure.retry_after_ms),
                ModelCallRecovery::Stop | ModelCallRecovery::Person => None,
            };
            let Some(pause_ms) = pause_ms else {
                return call.fail_model_call(error).await;
            };
            recovery = recovery.recovered(pause_ms);
            call.record_reissue(&error, &failure, &recovery, pause_ms);
            // Cancellation, and steering through the generation's listener, wake the pause at
            // once.
            let signal = self.generation.signal.clone();
            tokio::select! {
                () = config.clock.sleep(pause_ms) => {}
                () = signal.cancelled() => {}
            }
            throw_if_turn_aborted(config.abort.as_ref())?;
            if self.generation.interrupted() {
                call.publish_steered_step_terminal().await?;
                return call.finish_steered_step();
            }
            let reasoning_override = call.next_reissue_reasoning(&error, &call_options);
            call_options = ModelCallOptions {
                reasoning_override,
                retry_reason: Some(failure.code.as_str()),
                suppress_step_started_emission: true,
                trailing_user_note: Some(call.reissue_note(&error)),
                ..call_options
            };
        };
        // A call that failed after its inline tools ran comes back as a step that holds their
        // results. The step is kept, so the next model call reads the results and no tool runs
        // twice. The failure still counts against the turn's budget; when the budget is used
        // up the turn stops after the step is stored.
        let mut stop_after_step: Option<HarnessError> = None;
        if let Some(interrupted) = &result.interrupted {
            let failure = describe_model_call_failure(&interrupted.0);
            if failure.recovery == ModelCallRecovery::Reissue && recovery.has_failures_left() {
                recovery = recovery.recovered(0);
                call.record_reissue(&interrupted.0, &failure, &recovery, 0);
            } else {
                stop_after_step = Some(interrupted.0.clone());
            }
        }
        if recovery != spent_before_step {
            call.session = recovery.store(&call.session);
        }
        let session = call.session.clone();
        let emission_state = call.emission_state.clone();

        // --- Step-side observability tags ----------------------------------------------
        // Observed attempts were already charged at disposition. Preserve the kept-step
        // turn reset even when its Finish omitted usage, without charging the answer again.
        let next_turn_usage = accumulate_turn_usage(
            get_turn_usage_state(session.state.as_ref()).as_ref(),
            &active_turn_id(&emission_state),
            None,
        );
        let session = set_turn_usage_state(&session, &next_turn_usage);
        call.session = session.clone();
        tracing::debug!(
            model = %adam_model::format_gateway_id(model.provider(), model.model_id()),
            input_tokens = next_turn_usage.turn.input_tokens,
            output_tokens = next_turn_usage.turn.output_tokens,
            cost_usd = next_turn_usage.turn.cost_usd,
            tool_count = config.tools.len(),
            "$eve step usage"
        );

        // --- Handle result --------------------------------------------------------------
        let handled: HarnessResult<StepResult> = async {
            self.generation.check()?;
            let emission = if self.generation.output_started() {
                HarnessEmissionState {
                    assistant_output_started: Some(true),
                    ..emission_state.clone()
                }
            } else {
                emission_state.clone()
            };
            let durable_prompt_count = match &turn_client_context {
                Some(context) if !context.messages.is_empty() => None,
                _ => Some(call.model_messages_len),
            };
            Box::pin(handle_step_result(HandleStepResultInput {
                config,
                emit: emit.as_ref(),
                emission_state: emission,
                request_envelope_tokens: Some(call.request_envelope_tokens),
                durable_model_prompt_message_count: durable_prompt_count,
                quiet_root_model_response: !call.has_delegated_caller
                    && result.finish_reason == adam_model::FinishReason::Stop
                    && is_empty_model_response(&result)
                    && result.response_messages.is_empty(),
                prompt_messages: call.current_history.clone(),
                result: &result,
                session: session.clone(),
                coordination_tools: call.model_call_coordination_tools.clone(),
                retained_tools: call.approval_replay_tools.clone(),
            }))
            .await
        }
        .await;
        match handled {
            Ok(step_result) => {
                if let (Some(store), Some(history_state)) = (&store, &call.current_history_state) {
                    store.lock().set(&HISTORY_STATE_KEY, history_state.clone());
                }
                if let Some(error) = stop_after_step
                    && matches!(step_result.next, StepNext::Continue)
                {
                    call.emission_state =
                        get_harness_emission_state(step_result.session.state.as_ref());
                    call.session = step_result.session;
                    return call.fail_model_call(error).await;
                }
                Ok(step_result)
            }
            Err(error) => {
                throw_if_session_stream_dead(&error)?;
                throw_if_turn_aborted(config.abort.as_ref())?;
                if self.generation.interrupted() {
                    call.publish_steered_step_terminal().await?;
                    return call.finish_steered_step();
                }
                Err(error)
            }
        }
    }

    async fn prepare_preamble_trace(
        &self,
        emission_state: &HarnessEmissionState,
    ) -> HarnessResult<Option<adam_protocol::RuntimeTraceContext>> {
        match &self.config.instrumentation {
            Some(instrumentation) => {
                instrumentation
                    .prepare_preamble(PreparePreambleInput {
                        sequence: emission_state.sequence,
                        session_started: emission_state.session_started,
                        turn_id: active_turn_id(emission_state),
                    })
                    .await
            }
            None => Ok(None),
        }
    }

    async fn fail_model_selection(
        &self,
        emit: Option<&HarnessEmitFn>,
        error: HarnessError,
        failure_state: &HarnessEmissionState,
        session: HarnessSession,
        has_delegated_caller: bool,
    ) -> HarnessResult<StepResult> {
        throw_if_session_stream_dead(&error)?;
        if is_turn_cancellation(&error) {
            return Err(error);
        }
        throw_if_turn_aborted(self.config.abort.as_ref())?;
        if let Some(instrumentation) = &self.config.instrumentation {
            instrumentation.record_error(&error);
        }
        let Some(emit) = emit else {
            return Err(error);
        };
        let error_id = create_error_id();
        let message = error.error_message();
        // A task run or a delegated call has a caller that waits for the result. In a
        // conversation the person can send a message to continue, so only this turn fails.
        if self.config.mode == RunMode::Conversation && !has_delegated_caller {
            tracing::error!(error = %error, error_id, session_id = %session.session_id, turn_id = %failure_state.turn_id, "model selection failed — parking session");
            return park_unprepared_step(
                emit,
                failure_state,
                session,
                UnpreparedStep {
                    event_code: "MODEL_SELECTION_FAILED",
                    failure: FailureCode::ModelChoiceFailed,
                    message,
                    error_id,
                },
            )
            .await;
        }
        tracing::error!(error = %error, error_id, session_id = %session.session_id, turn_id = %failure_state.turn_id, "model selection failed terminally");
        let mut details = JsonObject::new();
        details.insert("errorId".into(), JsonValue::String(error_id));
        emit_failed_step(
            emit,
            failure_state,
            "MODEL_SELECTION_FAILED",
            Some(details),
            &message,
            &session.session_id,
            None,
        )
        .await?;
        Ok(StepResult::new(
            StepNext::Done(StepDone::error(message)),
            session,
        ))
    }

    /// The agent's files did not reach its sandbox, so this step called no model.
    async fn fail_sandbox_files(
        &self,
        emit: &HarnessEmitFn,
        error: HarnessError,
        state: &HarnessEmissionState,
        session: HarnessSession,
    ) -> HarnessResult<StepResult> {
        if let Some(instrumentation) = &self.config.instrumentation {
            instrumentation.record_error(&error);
        }
        let error_id = create_error_id();
        // The private native cause stays in this log; the event carries the safe message.
        tracing::error!(
            %error,
            cause = std::error::Error::source(&error).map(tracing::field::display),
            error_id,
            session_id = %session.session_id,
            turn_id = %state.turn_id,
            "the agent's sandbox files could not be written — parking session"
        );
        park_unprepared_step(
            emit,
            state,
            session,
            UnpreparedStep {
                event_code: "SANDBOX_PREPARATION_FAILED",
                failure: FailureCode::SandboxFilesNotWritten,
                message: error.error_message(),
                error_id,
            },
        )
        .await
    }

    async fn fail_boundary_event(
        &self,
        emit: Option<&HarnessEmitFn>,
        error: HarnessError,
        failure_state: &HarnessEmissionState,
        session: HarnessSession,
        has_delegated_caller: bool,
    ) -> HarnessResult<StepResult> {
        throw_if_session_stream_dead(&error)?;
        throw_if_turn_aborted(self.config.abort.as_ref())?;
        if is_turn_cancellation(&error) {
            return Err(error);
        }
        if error.is_dynamic_model_selection() {
            return self
                .fail_model_selection(emit, error, failure_state, session, has_delegated_caller)
                .await;
        }
        let Some(emit) = emit else {
            return Err(error);
        };
        if self.config.mode != RunMode::Conversation || !error.is_boundary_hook() {
            return Err(error);
        }
        if let Some(instrumentation) = &self.config.instrumentation {
            instrumentation.record_error(&error);
        }
        let error_id = create_error_id();
        let message = error.error_message();
        tracing::error!(error = %error, error_id, session_id = %session.session_id, turn_id = %failure_state.turn_id, "turn boundary handler failed — parking session");
        let mut details = JsonObject::new();
        details.insert("errorId".into(), JsonValue::String(error_id));
        let emission_state = emit_recoverable_failed_turn(
            emit,
            failure_state,
            "EVENT_HANDLER_FAILED",
            Some(details),
            &message,
            &session.continuation_token,
            None,
        )
        .await?;
        let mut parked = session.clone();
        parked.output_schema = None;
        Ok(
            StepResult::park(set_harness_emission_state(&parked, &emission_state))
                .with_settled_turn(SettledTurn {
                    output: JsonValue::String(message),
                    is_error: Some(true),
                    usage: None,
                    notify_caller: None,
                }),
        )
    }

    /// Runs the compaction pipeline once if the input-token estimate is over the threshold.
    async fn maybe_compact(
        &self,
        input: MaybeCompactInput<'_>,
    ) -> HarnessResult<CompactionOutcome> {
        let config = self.config;
        let mut messages = input.messages.clone();
        let mut session = input.session.clone();
        let prompt_messages = input
            .prompt_messages
            .clone()
            .unwrap_or_else(|| messages.to_vec());
        let projected_prompt = validate_harness_model_messages(match &config.history_projector {
            Some(projector) => projector(&prompt_messages, session.state.as_ref()),
            None => prompt_messages.clone(),
        })?;
        let previous_envelope = get_request_envelope_tokens(&session).unwrap_or(0.0);
        let envelope = input.request_envelope_tokens.unwrap_or(0.0);
        let canonical = canonicalize_memory_records(&messages)?;
        let ordinary = validate_harness_model_messages(match &config.history_projector {
            Some(projector) => projector(&canonical.ordinary, session.state.as_ref()),
            None => canonical.ordinary.clone(),
        })?;
        // Protected memory/client context is present in the actual prompt but cannot be
        // summarized as ordinary conversation. The selected turn model owns this window.
        let protected_tokens =
            (estimate_tokens(&projected_prompt) - estimate_tokens(&ordinary)).max(0.0);
        let fixed_tokens = envelope + protected_tokens;
        let window = session
            .agent
            .model_reference
            .as_ref()
            .and_then(|reference| reference.model.context_window_tokens);
        let threshold = if input.request_envelope_tokens.is_some() && !input.force {
            compaction_threshold(session.compaction.threshold, window, fixed_tokens)?
        } else {
            Some(session.compaction.threshold)
        };
        let Some(threshold) = threshold else {
            return Ok(CompactionOutcome {
                compacted: false,
                messages,
                session,
            });
        };
        let budget = CompactionConfig {
            threshold,
            ..session.compaction.clone()
        };
        let needs_summary =
            input.force || should_compact(&projected_prompt, &budget, envelope, previous_envelope);
        let needs_memory_canonicalization = should_canonicalize_memory(&messages)?;
        if !needs_summary && !needs_memory_canonicalization {
            return Ok(CompactionOutcome {
                compacted: false,
                messages,
                session,
            });
        }
        let model_reference = require_session_model_reference(&session)?;
        let compaction = resolve_compaction_model(
            session.agent.compaction_model_reference.as_ref(),
            input.model,
            &model_reference,
            &config.resolve_model,
        )
        .await?;
        let compaction_model_reference = session
            .agent
            .compaction_model_reference
            .clone()
            .unwrap_or(model_reference);
        let auth = current_context().and_then(|ctx| ctx.lock().get(&AUTH_KEY).cloned().flatten());
        let provider_options = merge_provider_safety_identifier(
            &compaction_model_reference,
            compaction.provider_options.as_ref(),
            auth.as_ref(),
        );
        let model_id =
            adam_model::format_gateway_id(compaction.model.provider(), compaction.model.model_id());
        let owned_input = crate::turn_input::mark_compaction(&session, &mut messages);
        // Budget estimates used unmarked input. Actual compaction must preserve native input
        // markers so a later provider refusal can remove only this turn's admitted messages.
        let canonical = canonicalize_memory_records(&messages)?;
        let ordinary = validate_harness_model_messages(match &config.history_projector {
            Some(projector) => projector(&canonical.ordinary, session.state.as_ref()),
            None => canonical.ordinary.clone(),
        })?;
        let opened = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // Runtime-only native capability: completion must use the very same accepted opening
        // as capture, including when a single compaction makes several summary calls.
        let opening = Arc::new(parking_lot::Mutex::new(None::<MemoryCompactionIdentity>));
        let opening_input = MemoryCompactionOpeningInput {
            session_id: session.session_id.clone(),
            sequence: input.emission_state.sequence,
            step_index: input.emission_state.step_index,
            turn_id: input.emission_state.turn_id.clone(),
            mode: if input.force {
                MemoryCompactionMode::Manual
            } else {
                MemoryCompactionMode::Automatic
            },
            model_id: model_id.clone(),
            history: input.messages.to_vec(),
            principal: auth,
        };
        let open: crate::compaction::CompactionStart = {
            let opened = opened.clone();
            let opening = opening.clone();
            let emit = input.emit.cloned();
            let before = input.messages.clone();
            let state = session.state.clone();
            let projected = projected_prompt.clone();
            let event = StreamEventBody::CompactionRequested(CompactionRequestedData {
                model_id: model_id.clone(),
                sequence: input.emission_state.sequence,
                session_id: session.session_id.clone(),
                turn_id: input.emission_state.turn_id.clone(),
                usage_input_tokens: Some(get_input_token_count(
                    &projected_prompt,
                    &session.compaction,
                    envelope,
                    previous_envelope,
                ) as u64),
            });
            let abort = config.abort.clone();
            Arc::new(move || {
                let (opened, opening, opening_input, emit, before, state, projected, event, abort) = (
                    opened.clone(),
                    opening.clone(),
                    opening_input.clone(),
                    emit.clone(),
                    before.clone(),
                    state.clone(),
                    projected.clone(),
                    event.clone(),
                    abort.clone(),
                );
                Box::pin(async move {
                    throw_if_turn_aborted(abort.as_ref())?;
                    if opened.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        return Ok(());
                    }
                    let accepted =
                        crate::usage_handoff::open_memory_compaction(opening_input).await?;
                    *opening.lock() = accepted.clone();
                    if let Some(emit) = emit {
                        if let Some(ctx) = current_context() {
                            prepare_memory_compaction_with_opening(
                                &mut ctx.lock(),
                                before.to_vec(),
                                state,
                                accepted,
                            );
                        }
                        emit(event, Some(projected)).await?;
                    }
                    Ok(())
                })
            })
        };
        let history_compaction = CompactionConfig {
            threshold: (threshold as f64 - fixed_tokens).max(1.0) as u64,
            last_known_input_tokens: session.compaction.last_known_input_tokens.map(|tokens| {
                (tokens as f64 - previous_envelope.min(envelope) - protected_tokens).max(0.0) as u64
            }),
            ..session.compaction.clone()
        };
        let compacted_ordinary = if needs_summary {
            if let Some(journal) = &self.inline_completion_journal {
                journal.check_admission().await?;
            } else if config.tools.values().any(|tool| {
                matches!(
                    tool.behavior
                        .as_ref()
                        .and_then(|behavior| behavior.handling.as_ref()),
                    Some(crate::execute_tool::PreparedToolHandling::Inline { .. })
                )
            }) {
                return Err(crate::inline_completion::unavailable());
            }
            compact_messages_with_start(
                &ordinary,
                &compaction.model,
                &history_compaction,
                provider_options.as_ref(),
                build_gateway_attribution_headers(&compaction.model, config),
                config.abort.as_ref(),
                input.force,
                input.request_envelope_tokens.map(|_| {
                    (get_input_token_count(
                        &projected_prompt,
                        &session.compaction,
                        envelope,
                        previous_envelope,
                    ) - fixed_tokens)
                        .max(0.0)
                }),
                Some(open.clone()),
                input.summary_usage,
            )
            .await?
        } else {
            ordinary.clone()
        };
        let mut next_messages = canonical.memory.clone();
        next_messages.extend(compacted_ordinary);
        messages = validate_harness_model_messages(next_messages)?.into();
        session = crate::turn_input::finish_compaction(&session, &mut messages, owned_input);
        if input.request_envelope_tokens.is_some() && !input.force {
            // Private provenance markers are not part of the provider's request envelope.
            let cleaned_ordinary = canonicalize_memory_records(&messages)?.ordinary;
            assert_compacted_history_fits_window(&cleaned_ordinary, window, fixed_tokens)?;
        }
        if !opened.load(std::sync::atomic::Ordering::SeqCst) {
            if messages == input.messages {
                return Ok(CompactionOutcome {
                    compacted: false,
                    messages,
                    session,
                });
            }
            open().await?;
        }
        if let Some(on_compaction) = &config.on_compaction {
            messages.extend(on_compaction()?);
        }
        if let Some(emit) = input.emit {
            if let Some(ctx) = current_context() {
                prepare_memory_compaction_with_opening(
                    &mut ctx.lock(),
                    messages.to_vec(),
                    session.state.clone(),
                    opening.lock().clone(),
                );
            }
            let projected = match &config.history_projector {
                Some(projector) => projector(&messages, session.state.as_ref()),
                None => messages.to_vec(),
            };
            emit(
                StreamEventBody::CompactionCompleted(CompactionCompletedData {
                    model_id,
                    sequence: input.emission_state.sequence,
                    session_id: session.session_id.clone(),
                    turn_id: input.emission_state.turn_id.clone(),
                }),
                Some(projected),
            )
            .await?;
            if let Some(ctx) = current_context()
                && let Some(commit) = drain_memory_commit(&mut ctx.lock())
            {
                messages.extend(commit.recalled_messages);
                messages = validate_harness_model_messages(messages)?;
                session.state = Some(commit.state);
            }
        }
        let next_session = replace_session_history(&session, messages.clone());
        Ok(CompactionOutcome {
            compacted: true,
            messages,
            session: next_session,
        })
    }
}

/// Adapts the harness projector to the context-tier projector shape used by memory recall.
fn context_projector(
    config: &ToolLoopHarnessConfig,
) -> Option<adam_context::keys::HistoryViewProjector> {
    let projector = config.history_projector.clone()?;
    Some(Arc::new(
        move |input: &adam_context::keys::HistoryViewProjectionInput| {
            projector(&input.messages, input.state.as_ref())
        },
    ))
}

/// Drains the preamble side channels: user-role instruction results and the memory commit.
fn drain_store(
    store: Option<&SharedContext>,
) -> (
    Vec<ModelMessage>,
    Option<adam_context::keys::PendingMemoryCommit>,
) {
    let Some(store) = store else {
        return (Vec::new(), None);
    };
    let mut guard = store.lock();
    let instructions = drain_dynamic_instruction_user_messages(&mut guard);
    let commit = drain_memory_commit(&mut guard);
    (instructions, commit)
}

/// Per-step model call state shared by attempts and recovery stages.
struct ModelCallState<'a> {
    provider_call_ids: crate::provider_call_ids::ProviderCallIds,
    attempt_calls: crate::emission::AttemptCalls,
    inline_completion_journal: Option<Arc<dyn crate::inline_completion::InlineCompletionJournal>>,
    config: &'a ToolLoopHarnessConfig,
    emit: Option<HarnessEmitFn>,
    /// Same native instrumented sink, before its generation-admission wrapper.
    terminal_emit: Option<HarnessEmitFn>,
    step_publication: Arc<parking_lot::Mutex<StepPublication>>,
    interrupted_usage: Option<crate::turn_tag_state::TokenUsageDelta>,
    store: Option<SharedContext>,
    session: HarnessSession,
    messages: SessionHistory,
    projected_messages: Vec<ModelMessage>,
    prepared_turn_input: Vec<ModelMessage>,
    turn_client_context: Option<TurnClientContextState>,
    emission_state: HarnessEmissionState,
    model: SharedModel,
    marker: Option<JsonObject>,
    cache_path: PromptCachePath,
    attribution_headers: BTreeMap<String, String>,
    approved_tools: HashSet<String>,
    authorization_scope: Option<crate::authorization::NativeAuthorizationScope>,
    completion_report: Option<Arc<crate::authorization::CompletionReport>>,
    signin_calls: Vec<crate::model_call::ResumedCall>,
    signin_origins: BTreeMap<String, crate::pending_input_batches::PendingInputBatchEvent>,
    approval_replay_tools: HarnessToolMap,
    approval_replay_contexts: std::collections::HashMap<String, SharedContext>,
    delivery_instruction: Option<String>,
    turn_id: String,
    auth: Option<adam_protocol::SessionAuthContext>,
    request_envelope_tokens: f64,
    compaction_failure: Option<HarnessError>,
    model_call_coordination_tools: HarnessToolMap,
    current_history: SessionHistory,
    current_history_state: Option<adam_context::keys::HistoryState>,
    model_messages_len: usize,
    empty_delivery_enabled: bool,
    has_delegated_caller: bool,
    generation: GenerationSteering,
    attempt_index: &'a mut u32,
}

impl<'a> ModelCallState<'a> {
    fn is_unusable_empty_response(&self, step: &HarnessStepResult) -> bool {
        is_empty_model_response(step)
            && (self.has_delegated_caller || step.finish_reason != adam_model::FinishReason::Stop)
    }

    fn effective_reasoning(
        &self,
        opts: &ModelCallOptions,
    ) -> Option<adam_definitions::agent::Reasoning> {
        opts.reasoning_override
            .or_else(|| {
                self.session
                    .agent
                    .model_reference
                    .as_ref()
                    .and_then(|reference| reference.reasoning)
            })
            .or(self.session.agent.reasoning)
    }

    fn next_reissue_reasoning(
        &self,
        error: &HarnessError,
        current: &ModelCallOptions,
    ) -> Option<adam_definitions::agent::Reasoning> {
        if error.empty_response_finish_reason() == Some(adam_model::FinishReason::Length)
            && let Some(current_reasoning) = self.effective_reasoning(current)
            && let Some(stepped_down) = step_down_reasoning(current_reasoning)
        {
            return Some(stepped_down);
        }
        current.reasoning_override
    }

    fn empty_model_response_error(
        &self,
        step_result: &HarnessStepResult,
        max_output_tokens: Option<u64>,
    ) -> HarnessError {
        let reasoning_tokens = step_result.usage.map(|usage| usage.reasoning_tokens);
        let output_tokens = step_result.usage.map(|usage| usage.output_tokens);
        let generation_id = read_gateway_generation_id(step_result.provider_metadata.as_ref());
        tracing::warn!(
            finish_reason = step_result.finish_reason.as_str(),
            reasoning_tokens,
            output_tokens,
            max_output_tokens,
            generation_id = generation_id.as_deref(),
            session_id = %self.session.session_id,
            turn_id = %self.emission_state.turn_id,
            "model returned an unusable empty response"
        );
        HarnessError::EmptyModelResponse {
            cause: None,
            finish_reason: Some(step_result.finish_reason),
        }
    }

    fn create_model_messages(&self, durable: &[ModelMessage]) -> Vec<ModelMessage> {
        let Some(context) = self
            .turn_client_context
            .as_ref()
            .filter(|c| !c.messages.is_empty())
        else {
            return durable.to_vec();
        };
        let insertion_index = context.insertion_index.min(durable.len());
        let mut result = durable[..insertion_index].to_vec();
        result.extend(context.messages.iter().map(|content| {
            create_framework_user_message(UserMessageKind::ContextInstruction, content.clone())
        }));
        result.extend(durable[insertion_index..].iter().cloned());
        result
    }

    fn project(&self, messages: &[ModelMessage]) -> Vec<ModelMessage> {
        match &self.config.history_projector {
            Some(projector) => projector(messages, self.session.state.as_ref()),
            None => messages.to_vec(),
        }
    }

    fn create_request_messages(&self) -> CurrentMessages {
        let history_state = self
            .store
            .as_ref()
            .and_then(|store| store.lock().get(&HISTORY_STATE_KEY).cloned());
        let mut current = CurrentMessages::new(
            &self.messages,
            history_state.as_ref(),
            &self.prepared_turn_input,
            Some(&self.projected_messages),
        );
        if let Some(store) = &self.store {
            current.add_system(
                build_dynamic_instruction_messages(&*store.lock())
                    .into_iter()
                    .filter_map(|message| match message {
                        ModelMessage::System {
                            content,
                            provider_options,
                        } => Some(SystemMessage {
                            content,
                            provider_options,
                        }),
                        _ => None,
                    }),
            );
        }
        let task_context = if self.store.as_ref().is_some_and(|s| {
            s.lock().get(&TURN_TASK_DELIVERY_KEY).copied() == Some(TaskDeliveryPhase::Initiating)
        }) {
            resolve_initiating_task_context(self.session.state.as_ref(), &self.turn_id)
                .ok()
                .flatten()
                .map(|context| context.context)
        } else {
            None
        };
        let available_skills = self
            .store
            .as_ref()
            .and_then(|store| store.lock().get(&PENDING_SKILL_ANNOUNCEMENT_KEY).cloned());
        current.add_announcements(&adam_context::keys::HistoryState {
            available_skills,
            task_state: task_context,
            delivery_instruction: self.delivery_instruction.clone(),
            ..Default::default()
        });
        if let Some(store) = &self.store {
            current.add_keyed_announcements(&crate::announcements::get_pending_announcements(
                &store.lock(),
            ));
        }
        let pending_requests: Vec<adam_protocol::InputRequest> =
            get_pending_input_batches(self.session.state.as_ref())
                .into_iter()
                .flat_map(|batch| batch.requests)
                .collect();
        if let Some(pending_approvals) = render_pending_approvals_instruction(&pending_requests) {
            current.add(&pending_approvals, UserMessageKind::ContextState, false);
        }
        current
    }

    /// The system blocks for one model call: the static base prompt first, then everything that
    /// can change between requests (see [`layout_system_instructions`]).
    fn prepare_model_instructions(
        &self,
        current: &CurrentMessages,
        extra_system_note: Option<&str>,
    ) -> Vec<SystemMessage> {
        let base = (!self.session.agent.system.is_empty())
            .then(|| SystemMessage::new(self.session.agent.system.clone()));
        let dynamic: Vec<SystemMessage> = extra_system_note
            .map(SystemMessage::new)
            .into_iter()
            .chain(current.system_messages())
            .collect();
        layout_system_instructions(base, &dynamic, self.marker.as_ref())
    }

    /// Use the same retry framing for the measured envelope and the actual request.
    fn request_framing(
        &self,
        current: &CurrentMessages,
        options: &ModelCallOptions,
        messages: Vec<ModelMessage>,
    ) -> (Vec<SystemMessage>, Vec<ModelMessage>) {
        let system_note = options
            .trailing_user_note
            .as_deref()
            .filter(|_| awaits_provider_tool_result(&messages));
        let extra = match (options.extra_system_note.as_deref(), system_note) {
            (Some(extra), Some(note)) => Some(format!("{extra}\n\n{note}")),
            (None, Some(note)) => Some(note.to_string()),
            (extra, None) => extra.map(str::to_string),
        };
        let instructions = self.prepare_model_instructions(current, extra.as_deref());
        let messages = if system_note.is_some() {
            messages
        } else {
            with_trailing_user_note(messages, options.trailing_user_note.as_deref())
        };
        (instructions, messages)
    }

    fn terminal_publication_rejected(&self) -> bool {
        self.step_publication.lock().terminal_rejected
    }

    fn publish_steered_step_terminal(
        &mut self,
    ) -> adam_definitions::BoxFuture<'_, HarnessResult<()>> {
        Box::pin(async move {
            throw_if_turn_aborted(self.config.abort.as_ref())?;
            if let (Some(store), Some(history_state)) = (&self.store, &self.current_history_state) {
                store.lock().set(&HISTORY_STATE_KEY, history_state.clone());
            }
            let announced_open_step = self.step_publication.lock().open_for(&self.emission_state);
            if announced_open_step && let Some(emit) = &self.terminal_emit {
                // Close only the announced native step. Keep the original sink's hooks, fencing
                // and instrumentation, bypassing only the generation guard that now rejects output.
                let usage = self.interrupted_usage.map(|delta| StepUsage {
                    cost_usd: delta.cost_usd,
                    input_tokens: delta.input_tokens,
                    output_tokens: delta.output_tokens,
                    cache_read_tokens: delta.cache_read_tokens,
                    cache_write_tokens: delta.cache_write_tokens,
                });
                let boundary = StepPublicationBoundary {
                    sequence: self.emission_state.sequence,
                    step_index: self.emission_state.step_index,
                    turn_id: self.emission_state.turn_id.clone(),
                    kind: StepPublicationBoundaryKind::Terminal,
                };
                emit(
                    StreamEventBody::StepCompleted(StepCompletedData {
                        finish_reason: adam_protocol::AssistantStepFinishReason::Other,
                        sequence: self.emission_state.sequence,
                        step_index: self.emission_state.step_index,
                        turn_id: self.emission_state.turn_id.clone(),
                        usage,
                        provider_metadata: None,
                    }),
                    None,
                )
                .await?;
                self.step_publication.lock().observe_boundary(&boundary);
            }
            throw_if_turn_aborted(self.config.abort.as_ref())?;
            Ok(())
        })
    }

    fn finish_steered_step(&mut self) -> HarnessResult<StepResult> {
        let session = set_harness_emission_state(
            &self.session.with_history(self.current_history.clone()),
            &advance_step(&self.emission_state),
        );
        let mut result = StepResult::new(StepNext::Continue, session);
        result.steered = true;
        Ok(result)
    }

    fn prepare_model_tools(
        &mut self,
        opts: &ModelCallOptions,
    ) -> HarnessResult<PreparedModelTools> {
        let harness_tools = build_harness_tools_with_dynamic_subagents(
            self.config,
            &self.config.tools,
            self.store.as_ref(),
        )?;
        let harness_tools = match &self.store {
            Some(context) => build_response_authorization_tools_with_agent(
                &harness_tools,
                Some(&*context.lock()),
                self.config.agent_approval.as_ref(),
            )?,
            None => harness_tools,
        };
        let background_batch = create_background_tool_call_batch();
        let approval_memory = crate::approval_memory::approval_memory(&self.session);
        let advertised_harness_tools = get_advertised_tools(&self.session, &harness_tools);
        self.model_call_coordination_tools = advertised_harness_tools.clone();
        let model_reference = require_session_model_reference(&self.session)?;
        let mut flat_tools = build_tool_set_with_provider_tools(
            BuildToolSetInput {
                approval_memory: Some(&approval_memory),
                approved_tools: &self.approved_tools,
                background_batch: &background_batch,
                capabilities: self.config.capabilities.as_ref(),
                disabled_provider_tools: opts.disabled_provider_tools.as_ref(),
                tools: &advertised_harness_tools,
            },
            &model_reference,
        )?;
        if let Some(schema) = &self.session.output_schema {
            flat_tools.insert(
                FINAL_OUTPUT_TOOL_NAME.to_string(),
                build_final_output_tool(schema),
            );
        }
        if let Some(marker) = &self.marker {
            let mut specs: Vec<_> = flat_tools.values().map(|t| t.spec.clone()).collect();
            apply_last_tool_cache_breakpoint(&mut specs, marker);
            for (tool, spec) in flat_tools.values_mut().zip(specs) {
                tool.spec = spec;
            }
        }
        let mut approval_resume_tools = ModelToolSet::new();
        for (call_id, definition) in &self.approval_replay_tools {
            let replay_batch = create_background_tool_call_batch();
            let mut built = crate::tools::build_tool_set_from_definitions_with_memory(
                &self.approved_tools,
                &replay_batch,
                self.config.capabilities.as_ref(),
                opts.disabled_provider_tools.as_ref(),
                std::slice::from_ref(definition),
                Some(&approval_memory),
            )?;
            let tool = built.shift_remove(&definition.name).ok_or_else(|| {
                HarnessError::message("The approved tool is no longer available.")
            })?;
            approval_resume_tools.insert(call_id.clone(), tool);
        }

        // Starting a local effect protects the generation from steering (eve wraps `execute`
        // and `onInputAvailable` with `protectToolExecution`).
        for tool in flat_tools
            .values_mut()
            .chain(approval_resume_tools.values_mut())
        {
            if let Some(execute) = tool.execute.take() {
                let generation = self.generation.clone();
                tool.execute = Some(Arc::new(move |input, options| {
                    if let Err(error) = generation.protect_tool_execution() {
                        let message = error.to_string();
                        return Box::pin(async move {
                            Err(adam_definitions::tool::ToolError::message(message))
                        });
                    }
                    execute(input, options)
                }));
            }
            if let Some(on_input_available) = tool.on_input_available.take() {
                let generation = self.generation.clone();
                tool.on_input_available = Some(Arc::new(move |call_id, input| {
                    generation.protect_tool_execution()?;
                    on_input_available(call_id, input)
                }));
            }
        }
        Ok(PreparedModelTools {
            effective_tools: flat_tools,
            approval_resume_tools,
            background_batch,
            advertised_harness_tools,
        })
    }

    fn run_single_model_call<'call>(
        &'call mut self,
        opts: &'call ModelCallOptions,
        attempt_index: u32,
    ) -> futures::future::BoxFuture<'call, HarnessResult<HarnessStepResult>> {
        // Keep nested model/stream state machines off the worker stack in debug builds.
        Box::pin(async move {
            let config = self.config;
            // A failed settlement write cannot let the replacement model run first.
            if let Some(emit) = &self.emit {
                if let Some(sink) = crate::usage_handoff::current_session_delivery_sink() {
                    for descriptor in sink.abandoned_provider_calls().await? {
                        self.attempt_calls.track_provider(descriptor);
                    }
                }
                self.attempt_calls.settle(emit).await?;
            }
            let mut prepared = self.prepare_model_tools(opts)?;
            let mut current = self.create_request_messages();
            let (mut instructions, framed_messages) =
                self.request_framing(&current, opts, current.non_system_messages());
            self.request_envelope_tokens = estimate_request_envelope(
                &self.projected_messages,
                merge_system_instructions(&instructions).as_ref(),
                &framed_messages,
                &tool_specs(&prepared.effective_tools),
            );
            let client_context_tail_length = self
                .turn_client_context
                .as_ref()
                .map(|context| self.messages.len().saturating_sub(context.insertion_index));
            let summary_usage =
                crate::attempt_usage::SummaryUsage::new(crate::attempt_usage::AttemptUsageOwner {
                    session_id: self.session.session_id.clone(),
                    turn_id: active_turn_id(&self.emission_state),
                    step_index: self.emission_state.step_index,
                    attempt_index,
                    purpose: crate::attempt_usage::AttemptUsagePurpose::Model,
                });
            let compaction = if opts.accepted_work_only {
                CompactionOutcome {
                    compacted: false,
                    messages: self.messages.clone(),
                    session: self.session.clone(),
                }
            } else {
                let input = MaybeCompactInput {
                    summary_usage: Some(&summary_usage),
                    emit: self.emit.as_ref(),
                    emission_state: &self.emission_state,
                    force: false,
                    messages: self.messages.clone(),
                    model: &self.model,
                    prompt_messages: Some(self.create_model_messages(&self.messages)),
                    request_envelope_tokens: Some(self.request_envelope_tokens),
                    session: &self.session,
                };
                let execution = StepExecution {
                    provider_call_ids: self.provider_call_ids.clone(),
                    inline_completion_journal: self.inline_completion_journal.clone(),
                    config,
                    generation: self.generation.clone(),
                    attempt_index: 0,
                };
                match execution.maybe_compact(input).await {
                    Ok(mut outcome) => {
                        outcome.session = summary_usage.apply(&outcome.session);
                        outcome
                    }
                    Err(error) => {
                        self.session = summary_usage.apply(&self.session);
                        self.compaction_failure = Some(error.clone());
                        return Err(error);
                    }
                }
            };
            self.session = compaction.session;
            if compaction.compacted {
                self.messages = compaction.messages;
                if let (Some(context), Some(tail_length)) =
                    (&self.turn_client_context, client_context_tail_length)
                {
                    let updated = TurnClientContextState {
                        insertion_index: self.messages.len().saturating_sub(tail_length),
                        ..context.clone()
                    };
                    self.session = set_turn_client_context_state(&self.session, &updated);
                    self.turn_client_context = Some(updated);
                }
                self.session.compaction = self.session.compaction.without_measurements();
                self.projected_messages =
                    validate_harness_model_messages(normalize_model_messages(
                        &self.project(&self.create_model_messages(&self.messages)),
                    ))?;
                current = self.create_request_messages();
                prepared = self.prepare_model_tools(opts)?;
                let framed = self.request_framing(&current, opts, current.non_system_messages());
                instructions = framed.0;
                self.request_envelope_tokens = estimate_request_envelope(
                    &self.projected_messages,
                    merge_system_instructions(&instructions).as_ref(),
                    &framed.1,
                    &tool_specs(&prepared.effective_tools),
                );
            }
            // New announcements join durable history, so they must not inflate the envelope baseline.
            self.request_envelope_tokens = (self.request_envelope_tokens
                - (estimate_tokens(&current.history()) - estimate_tokens(&self.messages)))
            .max(0.0);
            if !opts.accepted_work_only {
                let (request_instructions, request_messages) =
                    self.request_framing(&current, opts, current.non_system_messages());
                let request_envelope = estimate_request_envelope(
                    &request_messages,
                    merge_system_instructions(&request_instructions).as_ref(),
                    &request_messages,
                    &tool_specs(&prepared.effective_tools),
                );
                assert_compacted_history_fits_window(
                    &request_messages,
                    self.session
                        .agent
                        .model_reference
                        .as_ref()
                        .and_then(|reference| reference.model.context_window_tokens),
                    request_envelope,
                )?;
            }
            self.generation.begin()?;
            let model_messages = hydrate_sandbox_attachments(current.non_system_messages()).await?;
            self.model_messages_len = model_messages.len();
            self.current_history = current.history();
            self.current_history_state = Some(current.history_state());
            self.session = crate::turn_input::inserted(&self.session, current.history_insertions())
                .with_history(self.current_history.clone());
            self.messages = self.current_history.clone();
            self.projected_messages = validate_harness_model_messages(normalize_model_messages(
                &self.project(&self.create_model_messages(&self.messages)),
            ))?;
            if let Some(store) = &self.store {
                store
                    .lock()
                    .set(&HISTORY_STATE_KEY, current.history_state());
            }
            crate::applied_session::record(self.session.clone(), None);
            let (instructions, mut call_messages) =
                self.request_framing(&current, opts, model_messages);

            // prepareStep: cache and provider metadata.
            if self.cache_path == PromptCachePath::AnthropicDirect
                && let Some(marker) = &self.marker
            {
                apply_conversation_cache_control(&mut call_messages, marker);
            }
            let model_reference = require_session_model_reference(&self.session)?;
            let provider_options = merge_provider_safety_identifier(
                &model_reference,
                reference_provider_options(&model_reference).as_ref(),
                self.auth.as_ref(),
            );
            let provider_options = if self.cache_path == PromptCachePath::GatewayAuto {
                Some(merge_gateway_auto_caching(provider_options.as_ref()))
            } else {
                provider_options
            };

            let instrumentation = (!opts.accepted_work_only)
                .then_some(config.instrumentation.as_ref())
                .flatten();
            let mut runtime_context = match instrumentation {
                Some(instrumentation) => instrumentation
                    .resolve_runtime_context(&crate::types::RuntimeContextInput {
                        emission_state: self.emission_state.clone(),
                        instructions: merge_system_instructions(&instructions).map(|i| i.content),
                        message_count: call_messages.len(),
                        model_input: instrumentation
                            .captures_model_input()
                            .then(|| instrumentation_model_input(&instructions, &call_messages)),
                        session_id: self.session.session_id.clone(),
                    })
                    .unwrap_or_else(|error| {
                        // eve's runtime-context resolution is warning-only: a throwing resolver never
                        // breaks the turn, the model call just runs without its contribution.
                        tracing::warn!(
                            error.message = %error,
                            session_id = %self.session.session_id,
                            "instrumentation runtime context resolver failed"
                        );
                        JsonObject::new()
                    }),
                None => JsonObject::new(),
            };
            if let Some(reason) = opts.retry_reason {
                runtime_context.insert("eve.retry.reason".into(), JsonValue::String(reason.into()));
            }
            let attempt = instrumentation.and_then(|instrumentation| {
                instrumentation.prepare_attempt(crate::types::PrepareAttemptInput {
                    attempt_index,
                    runtime_context,
                    step_index: self.emission_state.step_index,
                    turn_id: active_turn_id(&self.emission_state),
                })
            });

            // Freeze the actual owner before opening the provider or invoking stream callbacks.
            let usage_observation = (!opts.accepted_work_only)
                .then(|| {
                    crate::attempt_usage::AttemptUsage::reserve(
                        crate::attempt_usage::AttemptUsageOwner {
                            purpose: crate::attempt_usage::AttemptUsagePurpose::Model,
                            session_id: self.session.session_id.clone(),
                            turn_id: active_turn_id(&self.emission_state),
                            step_index: self.emission_state.step_index,
                            attempt_index,
                        },
                    )
                })
                .transpose()?;
            if usage_observation.is_some() {
                // A new actual model attempt must not inherit an earlier attempt/summary's usage.
                self.interrupted_usage = None;
            }
            let applied = crate::applied_session::current();
            if let (Some(applied), Some(observation)) = (&applied, &usage_observation) {
                applied.observe_usage(observation.clone());
            }
            let max_output_tokens = model_reference.model.max_output_tokens;
            let effective_reasoning = opts
                .reasoning_override
                .or(model_reference.reasoning)
                .or(self.session.agent.reasoning);
            let writer_stop = CancelToken::new();
            let settings = ModelCallSettings {
                usage_observation: usage_observation.clone(),
                inline_completion_journal: self.inline_completion_journal.clone(),
                model: self.model.clone(),
                instructions: instructions.clone(),
                tools: prepared.effective_tools.clone(),
                approval_resume_tools: prepared.approval_resume_tools.clone(),
                approval_resume_contexts: self.approval_replay_contexts.clone(),
                headers: self.attribution_headers.clone(),
                reasoning: effective_reasoning,
                provider_options,
                max_output_tokens,
                abort: CancelToken::any([self.generation.signal.clone(), writer_stop.clone()]),
                approvals_enabled: true,
            };
            let background_batch = prepared.background_batch.clone();
            let advertised_harness_tools = prepared.advertised_harness_tools.clone();
            let emit_step_started_flag = !opts.suppress_step_started_emission;

            if let (Some(context), Some(install)) = (&self.store, &self.authorization_scope) {
                crate::authorization::install_native_authorization_scope(
                    &mut context.lock(),
                    install.clone(),
                );
            }
            let signin_calls = self.signin_calls.clone();
            let completion_report = self.completion_report.clone();
            self.provider_call_ids.include_session(&self.session)?;
            let provider_call_ids = self.provider_call_ids.clone();
            let run = move |settings, messages| {
                provider_call_ids.sync_scope(|| {
                    crate::model_call::run_prepared_work(
                        settings,
                        messages,
                        signin_calls.clone(),
                        opts.accepted_work_only,
                        completion_report.clone(),
                    )
                })
            };

            let outcome: HarnessResult<HarnessStepResult> = async {
                if let Some(emit) = self.emit.clone() {
                    if emit_step_started_flag {
                        emit_step_started(
                            &emit,
                            &self.emission_state,
                            model_reference.id(),
                            Some(call_messages.clone()),
                        )
                        .await?;
                    }
                    if let Some(observation) = &usage_observation {
                        observation.set_model_reference(model_reference.id())?;
                        observation.mark_public_start();
                    }
                    if !opts.accepted_work_only
                        && let Some(attempt) = &attempt
                    {
                        attempt.start(model_reference.id()).await;
                    }
                    let hidden_runtime_action_tool_names: Vec<String> = config
                        .tools
                        .iter()
                        .filter(|(name, tool)| {
                            tool.runtime_action.is_some()
                                && !advertised_harness_tools.contains_key(*name)
                        })
                        .map(|(name, _)| name.clone())
                        .collect();
                    let mut excluded: HashSet<String> = HashSet::from([
                        ASK_QUESTION_TOOL_NAME.to_string(),
                        FINAL_OUTPUT_TOOL_NAME.to_string(),
                    ]);
                    excluded.extend(hidden_runtime_action_tool_names);
                    let (stream, outcome) = run(settings, call_messages.clone()).into_parts();
                    let emitted = emit_stream_content(
                        &emit,
                        &self.emission_state,
                        stream,
                        Some(&StreamActionEmissionOptions {
                            attempt_calls: Some(self.attempt_calls.clone()),
                            result_origins: self.signin_origins.clone(),
                            excluded_action_tool_names: excluded.clone(),
                            tools: advertised_harness_tools.clone(),
                        }),
                    )
                    .await?;
                    throw_if_turn_aborted(config.abort.as_ref())?;
                    self.generation.check()?;
                    let step_result = outcome.wait().await?;
                    if !opts.accepted_work_only {
                        self.observe_call_end(&step_result, &background_batch)?;
                    }
                    if step_result.finish_reason == adam_model::FinishReason::ContentFilter {
                        return Err(HarnessError::ContentFiltered {
                            generation_id: read_gateway_generation_id(
                                step_result.provider_metadata.as_ref(),
                            ),
                        });
                    }
                    if self.is_unusable_empty_response(&step_result)
                        && extract_tool_result_call_ids(&step_result.response_messages).is_empty()
                        && emitted.inline_authorization_results.is_empty()
                        && emitted.trailing_inline_tool_result_parts.is_empty()
                    {
                        return Err(
                            self.empty_model_response_error(&step_result, max_output_tokens)
                        );
                    }
                    if !opts.accepted_work_only {
                        // A kept inline result is not a successful provider disposition. Publish
                        // the existing StepCompleted boundary with the failed native fact in place.
                        if step_result.interrupted.is_some()
                            && let Some(observation) = &usage_observation
                        {
                            observation.mark_model_terminal(
                                crate::usage_handoff::ModelAttemptOutcome::Failed,
                            );
                        }
                        emit_step_actions(
                            &emit,
                            &self.emission_state,
                            &step_result,
                            &emitted.emitted_action_call_ids,
                            &emitted.invalid_input_tool_call_ids,
                            &excluded,
                            &emitted.handled_inline_tool_result_call_ids,
                            &advertised_harness_tools,
                        )
                        .await?;
                        if step_result.interrupted.is_none()
                            && let Some(observation) = &usage_observation
                        {
                            observation.mark_model_terminal(
                                crate::usage_handoff::ModelAttemptOutcome::Completed,
                            );
                        }
                    }
                    let mut result = step_result;
                    for authorization in emitted.inline_authorization_results {
                        result
                            .tool_results
                            .retain(|r| r.tool_call_id != authorization.tool_call_id);
                        result.tool_results.push(authorization);
                    }
                    result.response_messages = append_missing_tool_result_messages(
                        &emitted.trailing_inline_tool_result_parts,
                        &result.response_messages,
                    );
                    result
                        .invalid_input_tool_call_ids
                        .extend(emitted.invalid_input_tool_call_ids);
                    return Ok(result);
                }
                let (mut stream, outcome) = run(settings, call_messages.clone()).into_parts();
                use futures::StreamExt;
                let mut stream_error: Option<HarnessError> = None;
                while let Some(part) = stream.next().await {
                    if let crate::model_call::HarnessStreamPart::Error(error) = part {
                        stream_error = Some(error);
                    }
                }
                if let Some(error) = stream_error {
                    return Err(error);
                }
                throw_if_turn_aborted(config.abort.as_ref())?;
                self.generation.check()?;
                let step_result = outcome.wait().await?;
                if !opts.accepted_work_only {
                    self.observe_call_end(&step_result, &background_batch)?;
                }
                if step_result.finish_reason == adam_model::FinishReason::ContentFilter {
                    return Err(HarnessError::ContentFiltered {
                        generation_id: read_gateway_generation_id(
                            step_result.provider_metadata.as_ref(),
                        ),
                    });
                }
                if self.is_unusable_empty_response(&step_result)
                    && extract_tool_result_call_ids(&step_result.response_messages).is_empty()
                {
                    return Err(self.empty_model_response_error(&step_result, max_output_tokens));
                }
                if let Some(observation) = &usage_observation {
                    let outcome = if !opts.accepted_work_only && step_result.interrupted.is_some() {
                        crate::usage_handoff::ModelAttemptOutcome::Failed
                    } else {
                        crate::usage_handoff::ModelAttemptOutcome::Completed
                    };
                    observation.mark_model_terminal(outcome);
                }
                Ok(step_result)
            }
            .await;
            // Every actual disposition consumes this attempt's latest typed Finish once, even
            // when filtering, stream delivery, steering or cancellation discarded the answer.
            if let Some(usage) = usage_observation
                .as_ref()
                .and_then(|observation| observation.take_for_call())
            {
                self.interrupted_usage = Some(usage.delta());
                self.session = usage.apply(&self.session);
            }
            if let Some(applied) = &applied {
                applied.credit_usage();
            }
            if let Err(error) = &outcome
                && crate::session_stream_write_error::find_session_stream_write_error(error)
                    .is_some()
            {
                writer_stop.cancel();
                if let Some(attempt) = &attempt {
                    attempt.abandon().await;
                }
                throw_if_session_stream_dead(error)?;
            }
            let mut outcome = outcome;
            if let Some(emit) = &self.emit {
                match &outcome {
                    Ok(result) if result.interrupted.is_none() => self.attempt_calls.clear(),
                    _ => {
                        if let Ok(result) = &outcome {
                            self.attempt_calls.retain_step(result);
                        }
                        let critical = outcome
                            .as_ref()
                            .err()
                            .is_some_and(HarnessError::is_boundary_hook);
                        if let Err(error) = self.attempt_calls.settle(emit).await
                            && !critical
                        {
                            outcome = Err(error);
                        }
                    }
                }
            }
            if let Err(error) = &outcome
                && crate::session_stream_write_error::find_session_stream_write_error(error)
                    .is_some()
            {
                writer_stop.cancel();
                if let Some(attempt) = &attempt {
                    attempt.abandon().await;
                }
                throw_if_session_stream_dead(error)?;
            }
            let result = match outcome {
                Ok(result) => {
                    if let Some(attempt) = &attempt {
                        match &result.interrupted {
                            Some(interrupted) => attempt.fail(&interrupted.0).await,
                            None => attempt.complete().await,
                        }
                    }
                    Ok(result)
                }
                Err(error) => {
                    let terminal_rejected = self.terminal_publication_rejected();
                    if let Some(observation) = &usage_observation {
                        observation
                            .mark_model_terminal(crate::usage_handoff::ModelAttemptOutcome::Failed);
                    }
                    if let Some(attempt) = &attempt {
                        if self.generation.interrupted() && !terminal_rejected {
                            attempt.complete().await;
                        } else {
                            attempt.fail(&error).await;
                        }
                    }
                    if terminal_rejected {
                        return Err(error);
                    }
                    self.generation.check()?;
                    Err(rethrow_no_output_as_empty_response(error))
                }
            };
            if let Some(observation) = &usage_observation {
                observation.publish_terminal().await?;
            }
            result
        })
    }

    /// `onLanguageModelCallEnd`: registers completed background calls.
    fn observe_call_end(
        &mut self,
        result: &HarnessStepResult,
        background_batch: &BackgroundToolCallBatch,
    ) -> HarnessResult<()> {
        if self.generation.interrupted() {
            return Ok(());
        }
        if result.interrupted.is_some()
            || !matches!(
                result.finish_reason,
                adam_model::FinishReason::Stop | adam_model::FinishReason::ToolCalls
            )
        {
            return Ok(());
        }
        for call in &result.tool_calls {
            if call.provider_executed || is_invalid_tool_call(call) {
                continue;
            }
            background_batch.register(&call.tool_call_id, &call.input, &call.tool_name)?;
        }
        Ok(())
    }

    fn run_one_model_call(
        &mut self,
        opts: ModelCallOptions,
    ) -> futures::future::BoxFuture<'_, HarnessResult<HarnessStepResult>> {
        Box::pin(async move {
            let signal = self.generation.signal.clone();
            let mut attempt: u32 = 1;
            loop {
                if signal.is_cancelled() {
                    return Err(if self.generation.interrupted() {
                        HarnessError::GenerationSteered
                    } else {
                        HarnessError::turn_cancelled()
                    });
                }
                let attempt_index = *self.attempt_index;
                *self.attempt_index += 1;
                let call_opts = ModelCallOptions {
                    suppress_step_started_emission: if attempt == 1 {
                        opts.suppress_step_started_emission
                    } else {
                        true
                    },
                    ..opts.clone()
                };
                match self.run_single_model_call(&call_opts, attempt_index).await {
                    Ok(result) => return Ok(result),
                    Err(error) => {
                        if self.terminal_publication_rejected() {
                            return Err(error);
                        }
                        throw_if_session_stream_dead(&error)?;
                        if signal.is_cancelled() {
                            return Err(error);
                        }
                        if error.is_boundary_hook()
                            || self.compaction_failure.is_some()
                            || attempt == MODEL_CALL_MAX_ATTEMPTS
                            || classify_model_call_error(&error) != ModelCallErrorClass::Retry
                        {
                            return Err(error);
                        }
                        let delay_ms = MODEL_CALL_RETRY_BASE_DELAY_MS * 2u64.pow(attempt - 1)
                            + (self.config.clock.random_unit() * 250.0).floor() as u64;
                        tracing::warn!(attempt, delay_ms, session_id = %self.session.session_id, turn_id = %self.emission_state.turn_id, error = %error, "model call failed transiently — retrying");
                        // Steering (through the generation's listener) or cancellation wakes the
                        // backoff immediately.
                        tokio::select! {
                            () = self.config.clock.sleep(delay_ms) => {}
                            () = signal.cancelled() => {}
                        }
                        attempt += 1;
                    }
                }
            }
        })
    }

    /// The call options without the provider tools a gateway rejected, or `None` when the
    /// failure is not such a rejection.
    fn drop_unsupported_provider_tools(
        &self,
        error: &HarnessError,
        current: &ModelCallOptions,
    ) -> Option<ModelCallOptions> {
        let unsupported_types = extract_unsupported_provider_tool_types(error);
        let mut tools_to_disable: Vec<String> = Vec::new();
        for kind in &unsupported_types {
            if let Some(name) = resolve_framework_tool_from_upstream_type(kind)
                && !tools_to_disable.iter().any(|n| n == name)
            {
                tools_to_disable.push(name.to_string());
            }
        }
        if tools_to_disable.is_empty() {
            return None;
        }
        tracing::warn!(disabled = ?tools_to_disable, session_id = %self.session.session_id, turn_id = %self.emission_state.turn_id, upstream_types = ?unsupported_types, "disabling unsupported provider tool(s); retrying step once");
        Some(ModelCallOptions {
            disabled_provider_tools: Some(tools_to_disable.iter().cloned().collect()),
            extra_system_note: Some(build_disabled_tool_note(&tools_to_disable)),
            suppress_step_started_emission: true,
            ..current.clone()
        })
    }

    /// One log line for each reissue, with the failure's code, so a rising rate stays visible.
    /// The reissued attempt carries the same code as its retry reason in the instrumentation.
    fn record_reissue(
        &self,
        error: &HarnessError,
        failure: &ModelCallFailure,
        recovery: &ModelCallRecoveryState,
        pause_ms: u64,
    ) {
        tracing::warn!(
            code = failure.code.as_str(),
            effect = failure.effect.as_str(),
            recovered_failures = recovery.failures,
            pause_ms,
            waited_ms = recovery.waited_ms,
            session_id = %self.session.session_id,
            turn_id = %self.emission_state.turn_id,
            error = %error,
            "model call failed — reissuing the step"
        );
    }

    /// The framework note a reissued call ends with.
    fn reissue_note(&self, error: &HarnessError) -> String {
        if error.empty_response_finish_reason() == Some(adam_model::FinishReason::Length) {
            build_empty_length_response_nudge(self.empty_delivery_enabled)
        } else if error.is_empty_model_response() {
            build_empty_response_nudge(self.empty_delivery_enabled)
        } else {
            MODEL_CALL_REISSUE_NOTE.to_string()
        }
    }

    /// The same failure, or for a conversation that did not fit, the one that says no new
    /// conversation fits either.
    fn over_limit_failure(&self, failure: ModelCallFailure) -> ModelCallFailure {
        if failure.code == FailureCode::ConversationTooLong && self.no_conversation_fits() {
            return ModelCallFailure {
                code: FailureCode::ModelContextTooSmall,
                ..failure
            };
        }
        failure
    }

    /// Whether what the agent sends with every message (instructions, tools, memory and
    /// client context) is what fills the model's context, so that a new conversation has no
    /// more room than this one.
    ///
    /// With a known window, that is when this fixed part alone passes the point where a
    /// conversation is shortened. When a server measured a request to be over its own limit,
    /// the first message of a conversation tells it: if nearly all of that request is the fixed
    /// part, a shorter message does not fit either. A first message that is itself large leaves
    /// the advice to send a short one. The same rule serves a server that counts the room for the
    /// reply: once a message was answered, that room was there, and the conversation grew.
    fn no_conversation_fits(&self) -> bool {
        let prompt = self.project(&self.create_model_messages(&self.messages));
        let conversation = match canonicalize_memory_records(&self.messages) {
            Ok(canonical) => self.project(&canonical.ordinary),
            Err(_) => return false,
        };
        let conversation_tokens = estimate_tokens(&conversation);
        let fixed_tokens = self.request_envelope_tokens
            + (estimate_tokens(&prompt) - conversation_tokens).max(0.0);
        let window = self
            .session
            .agent
            .model_reference
            .as_ref()
            .and_then(|reference| reference.model.context_window_tokens);
        if window.is_some_and(|window| fixed_tokens >= window as f64 * DEFAULT_THRESHOLD_PERCENT) {
            return true;
        }
        let first_message = !self
            .messages
            .iter()
            .any(|message| matches!(message, ModelMessage::Assistant { .. }));
        first_message
            && fixed_tokens >= (fixed_tokens + conversation_tokens) * DEFAULT_THRESHOLD_PERCENT
    }

    /// Stops the turn on a model-call failure that was not recovered: its recovery budget is
    /// used up, the request itself was refused, or only a person can decide.
    ///
    /// A conversation parks (`step.failed`, `turn.failed`, `session.waiting`) and stays open
    /// for the next message, whatever the failure: a failed model call never ends a session.
    /// A task run has nobody to ask, so the task fails with the failure envelope as its output.
    async fn fail_model_call(&mut self, final_error: HarnessError) -> HarnessResult<StepResult> {
        throw_if_session_stream_dead(&final_error)?;
        let config = self.config;
        if let Some(instrumentation) = &config.instrumentation {
            instrumentation.record_error(&final_error);
        }
        let Some(emit) = self.emit.clone() else {
            return Err(final_error);
        };
        let is_boundary_failure = final_error.is_boundary_hook();
        if is_boundary_failure
            && let Some(ctx) = current_context()
            && let Some((applied, _)) = crate::applied_session::read(&ctx)
        {
            self.session = applied;
        }

        let is_admission_refusal = model_admission_refusal(&final_error).is_some();
        if !is_admission_refusal
            && let Some(stream_write_details) =
                extract_workflow_stream_write_error_details(&final_error)
        {
            let error_id = create_error_id();
            tracing::error!(details = ?stream_write_details, error_id, error = %final_error, session_id = %self.session.session_id, turn_id = %self.emission_state.turn_id, "workflow stream write failed — parking session for retry by the user");
            let mut details = stream_write_details;
            details.insert("errorId".into(), JsonValue::String(error_id));
            let emission_state = emit_recoverable_failed_turn(
                &emit,
                &self.emission_state,
                "WORKFLOW_STREAM_WRITE_FAILED",
                Some(details),
                &final_error.error_message(),
                &self.session.continuation_token,
                None,
            )
            .await?;
            return Ok(StepResult::park(set_harness_emission_state(
                &self.session,
                &emission_state,
            )));
        }
        // A failed boundary hook is not a model-call failure: it keeps its present handling
        // and carries no envelope.
        let failure = (!is_boundary_failure)
            .then(|| self.over_limit_failure(describe_model_call_failure(&final_error)));
        let envelope = failure.as_ref().map(ModelCallFailure::envelope);
        let classification = if is_boundary_failure {
            ModelCallErrorClass::Recoverable
        } else {
            classify_model_call_error(&final_error)
        };
        let error_id = create_error_id();
        let catalog_summary: Option<SemanticErrorSummary> =
            if is_admission_refusal || is_boundary_failure {
                None
            } else {
                summarize_known_error(&final_error)
            };
        let upstream_rejection: Option<UpstreamRejectionSummary> = if catalog_summary.is_none() {
            extract_upstream_rejection_message(&final_error)
        } else {
            None
        };
        let error_message = catalog_summary
            .as_ref()
            .map(|s| s.message.clone())
            .or_else(|| upstream_rejection.as_ref().map(|r| r.message.clone()))
            .unwrap_or_else(|| final_error.error_message());
        let failure_output = match catalog_summary.as_ref().and_then(|s| s.hint.clone()) {
            Some(hint) => format!("{error_message} {hint}"),
            None => error_message.clone(),
        };
        let model_call_details = extract_model_call_error_details(&final_error);
        let details = build_model_call_failure_details(
            catalog_summary.as_ref(),
            &final_error,
            &error_id,
            &model_call_details,
            upstream_rejection.as_ref(),
        );
        let session_id = self.session.session_id.clone();
        let turn_id = self.emission_state.turn_id.clone();
        let code = failure.as_ref().map(|failure| failure.code.as_str());
        let failure_code = if final_error.is_compaction_over_limit() {
            "COMPACTION_FAILED"
        } else {
            "MODEL_CALL_FAILED"
        };

        if classification == ModelCallErrorClass::Terminal {
            match &catalog_summary {
                Some(summary) => {
                    tracing::error!(error_id, code, hint = ?summary.hint, session_id, turn_id, "{}: {}", summary.name, summary.message)
                }
                None => {
                    tracing::error!(error_id, code, session_id, turn_id, error = %final_error, "{}", upstream_rejection.as_ref().map(|r| r.message.clone()).unwrap_or_else(|| "the model call was rejected".into()))
                }
            }
        }

        if config.mode == RunMode::Task {
            // A decision for a person keeps its present handling: the failure goes back to the
            // durable step. Every other failure was reissued inside the turn's budget, or
            // cannot succeed when it is sent again, so nothing above the harness sends it again.
            if failure.is_some_and(|failure| failure.recovery == ModelCallRecovery::Person) {
                tracing::warn!(error_id, code, session_id, turn_id, error = %final_error, "model call needs a decision in task mode — rethrowing for durable step retry");
                return Err(final_error);
            }
            tracing::error!(error_id, code, session_id, turn_id, error = %final_error, "model call failed; failing the task run");
            emit_failed_step(
                &emit,
                &self.emission_state,
                failure_code,
                Some(details),
                &error_message,
                &session_id,
                envelope.as_ref(),
            )
            .await?;
            let output = match &envelope {
                Some(envelope) => serde_json::to_value(envelope)
                    .unwrap_or_else(|_| JsonValue::String(failure_output.clone())),
                None => JsonValue::String(failure_output),
            };
            return Ok(StepResult::new(
                StepNext::Done(StepDone::error(output)),
                self.session.clone(),
            ));
        }

        tracing::error!(error_id, code, session_id, turn_id, error = %final_error, "model call failed — parking session for retry by the user");
        let emission_state = emit_recoverable_failed_turn(
            &emit,
            &self.emission_state,
            failure_code,
            Some(details),
            &error_message,
            &self.session.continuation_token,
            envelope.as_ref(),
        )
        .await?;
        let mut session = self.session.clone();
        if catalog_summary
            .as_ref()
            .is_some_and(|summary| summary.has_tag(SemanticErrorTag::Refused))
        {
            session =
                crate::turn_input::without_refused_input(&session, &self.emission_state.turn_id);
        }
        session.output_schema = None;
        Ok(
            StepResult::park(set_harness_emission_state(&session, &emission_state))
                .with_settled_turn(SettledTurn {
                    output: JsonValue::String(failure_output),
                    is_error: Some(true),
                    usage: None,
                    notify_caller: None,
                }),
        )
    }
}

/// eve's `modelInput` snapshot: the prepared instructions (a bare string, a system message when
/// it carries provider options, or an array of system messages when the cache layout splits the
/// base prompt from per-request text) and the exact messages sent to the model.
fn instrumentation_model_input(
    instructions: &[SystemMessage],
    messages: &[ModelMessage],
) -> JsonValue {
    fn system_message(message: &SystemMessage) -> JsonValue {
        serde_json::json!({
            "content": message.content,
            "providerOptions": message.provider_options,
            "role": "system",
        })
    }
    let instructions = match instructions {
        [] => JsonValue::Null,
        [message] if message.provider_options.is_none() => {
            JsonValue::String(message.content.clone())
        }
        [message] => system_message(message),
        many => JsonValue::Array(many.iter().map(system_message).collect()),
    };
    let mut input = JsonObject::new();
    if !instructions.is_null() {
        input.insert("instructions".into(), instructions);
    }
    input.insert(
        "messages".into(),
        serde_json::to_value(messages).unwrap_or_else(|_| JsonValue::Array(Vec::new())),
    );
    JsonValue::Object(input)
}

fn take_steering_input(input: &mut StepInput) -> StepInput {
    StepInput {
        message: input.message.take(),
        message_auth: input.message_auth.take(),
        input_text: input.input_text.take(),
        message_source_delivery_id: input.message_source_delivery_id.take(),
        context: input.context.take(),
        history: input.history.take(),
        client_context: input.client_context.take(),
        framework_message_kind: input.framework_message_kind.take(),
        text_responses_disabled: input.text_responses_disabled,
        ..StepInput::default()
    }
}

fn with_trailing_user_note(
    mut messages: Vec<ModelMessage>,
    note: Option<&str>,
) -> Vec<ModelMessage> {
    if let Some(note) = note {
        messages.push(create_framework_user_message(
            UserMessageKind::ExecutionRetry,
            note,
        ));
    }
    messages
}

fn build_disabled_tool_note(tool_names: &[String]) -> String {
    let list = tool_names.join(", ");
    let noun = if tool_names.len() == 1 {
        "tool is"
    } else {
        "tools are"
    };
    format!(
        "The following {noun} not available with the current model and has been removed: {list}. Proceed using the remaining tools or your training knowledge."
    )
}

const MODEL_CALL_REISSUE_NOTE: &str = "The previous model call failed and gave no reply. The work before it stands. Continue the current user request. Reuse completed results when they satisfy the request. If existing results are stale or insufficient, use the appropriate read tools to get fresh results. Do not repeat writes or other side effects that already completed. Do not mention this notice.";

const EMPTY_RESPONSE_NUDGE: &str = "Your previous reply was empty and was not delivered. Continue the current user request. Reuse completed results when they satisfy the request. If existing results are stale or insufficient, use the appropriate read tools to get fresh results. Do not repeat writes or other side effects that already completed. Do not mention this notice.";

const EMPTY_LENGTH_RESPONSE_NUDGE: &str = "Your previous response exhausted its token budget while reasoning; answer directly with concise reasoning.";

fn step_down_reasoning(
    reasoning: adam_definitions::agent::Reasoning,
) -> Option<adam_definitions::agent::Reasoning> {
    use adam_definitions::agent::Reasoning;
    match reasoning {
        Reasoning::Max => Some(Reasoning::Xhigh),
        Reasoning::Xhigh => Some(Reasoning::High),
        Reasoning::High => Some(Reasoning::Medium),
        Reasoning::Medium => Some(Reasoning::Low),
        Reasoning::Low => Some(Reasoning::Minimal),
        Reasoning::Minimal | Reasoning::None | Reasoning::ProviderDefault => None,
    }
}

fn build_empty_response_nudge(empty_delivery_enabled: bool) -> String {
    if !empty_delivery_enabled {
        return EMPTY_RESPONSE_NUDGE.to_string();
    }
    format!(
        "{EMPTY_RESPONSE_NUDGE} If the current task explicitly requires conditional delivery and there is nothing to report, reply with exactly {}.",
        adam_tasks::EMPTY_DELIVERY_SENTINEL
    )
}

fn build_empty_length_response_nudge(empty_delivery_enabled: bool) -> String {
    if !empty_delivery_enabled {
        return EMPTY_LENGTH_RESPONSE_NUDGE.to_string();
    }
    format!(
        "{EMPTY_LENGTH_RESPONSE_NUDGE} If the current task explicitly requires conditional delivery and there is nothing to report, reply with exactly {}.",
        adam_tasks::EMPTY_DELIVERY_SENTINEL
    )
}

fn build_model_call_failure_details(
    catalog_summary: Option<&SemanticErrorSummary>,
    error: &HarnessError,
    error_id: &str,
    model_call_details: &JsonObject,
    upstream_rejection: Option<&UpstreamRejectionSummary>,
) -> JsonObject {
    let mut details = JsonObject::new();
    if let Some(summary) = catalog_summary {
        details.insert("errorId".into(), JsonValue::String(error_id.into()));
        details.insert("message".into(), JsonValue::String(summary.message.clone()));
        details.insert("name".into(), JsonValue::String(summary.name.clone()));
        details.insert(
            "semanticErrorId".into(),
            JsonValue::String(summary.id.clone()),
        );
        for (key, value) in model_call_details {
            details.insert(key.clone(), value.clone());
        }
        if let Some(hint) = &summary.hint {
            details.insert("hint".into(), JsonValue::String(hint.clone()));
        }
        return details;
    }
    if let Some(rejection) = upstream_rejection {
        details.insert("errorId".into(), JsonValue::String(error_id.into()));
        details.insert("message".into(), JsonValue::String(error.error_message()));
        details.insert("name".into(), JsonValue::String(rejection.name.clone()));
        for (key, value) in model_call_details {
            details.insert(key.clone(), value.clone());
        }
        return details;
    }
    let mut details = error.format(error_id);
    for (key, value) in model_call_details {
        details.insert(key.clone(), value.clone());
    }
    details
}

struct HandleStepResultInput<'a> {
    config: &'a ToolLoopHarnessConfig,
    emit: Option<&'a HarnessEmitFn>,
    emission_state: HarnessEmissionState,
    request_envelope_tokens: Option<f64>,
    durable_model_prompt_message_count: Option<usize>,
    quiet_root_model_response: bool,
    prompt_messages: SessionHistory,
    result: &'a HarnessStepResult,
    session: HarnessSession,
    coordination_tools: HarnessToolMap,
    retained_tools: HarnessToolMap,
}

/// Processes the step result: extracts input requests, decides whether to park, continue the
/// tool loop, or terminate.
async fn handle_step_result(input: HandleStepResultInput<'_>) -> HarnessResult<StepResult> {
    let HandleStepResultInput {
        config,
        emit,
        mut emission_state,
        request_envelope_tokens,
        durable_model_prompt_message_count,
        quiet_root_model_response,
        prompt_messages,
        result,
        session,
        coordination_tools,
        retained_tools,
    } = input;
    let resolved_step_output =
        resolve_assistant_step_text(&result.response_messages, Some(&result.text));
    let empty_delivery = result.finish_reason != adam_model::FinishReason::ToolCalls
        && result.tool_calls.is_empty()
        && adam_tasks::has_empty_delivery_sentinel(resolved_step_output.as_deref());
    let invalid_input_tool_errors: Vec<_> = result
        .tool_calls
        .iter()
        .filter(|call| call.tool_name != FINAL_OUTPUT_TOOL_NAME)
        .filter_map(get_invalid_tool_call_input_error)
        .collect();
    let mut invalid_input_tool_call_ids: HashSet<String> =
        result.invalid_input_tool_call_ids.clone();
    invalid_input_tool_call_ids.extend(
        result
            .tool_calls
            .iter()
            .filter(|c| is_invalid_tool_call(c))
            .map(|c| c.tool_call_id.clone()),
    );
    invalid_input_tool_call_ids.extend(
        invalid_input_tool_errors
            .iter()
            .map(|e| e.tool_call_id.clone()),
    );
    let raw_response_messages: Vec<ModelMessage> = if empty_delivery {
        Vec::new()
    } else {
        append_missing_tool_result_messages(
            &invalid_input_tool_errors
                .iter()
                .map(crate::action_result_helpers::create_tool_result_message_part_from_tool_error)
                .collect::<Vec<_>>(),
            &result.response_messages,
        )
    };
    let raw_response_messages = stage_tool_result_media(raw_response_messages).await?;
    let step_output = if empty_delivery {
        None
    } else {
        resolved_step_output
    };

    let mut provider_executed_outcome_ids: HashSet<String> = HashSet::new();
    for part in &result.content {
        match part {
            StepContentPart::ToolResult(r) if r.provider_executed => {
                provider_executed_outcome_ids.insert(r.tool_call_id.clone());
            }
            StepContentPart::ToolError(e) if e.provider_executed => {
                provider_executed_outcome_ids.insert(e.tool_call_id.clone());
            }
            _ => {}
        }
    }
    for r in &result.tool_results {
        if r.provider_executed {
            provider_executed_outcome_ids.insert(r.tool_call_id.clone());
        }
    }
    let normalized =
        normalize_provider_tool_history(&raw_response_messages, &provider_executed_outcome_ids);
    let response_messages = normalized.messages;

    let base_session = set_request_envelope_tokens(
        &HarnessSession {
            compaction: create_next_compaction_config(
                &session.compaction,
                durable_model_prompt_message_count,
                result,
            ),
            ..session.clone()
        },
        if result.usage.is_some() && durable_model_prompt_message_count.is_some() {
            request_envelope_tokens
        } else {
            None
        },
    );

    let approval_requests =
        extract_tool_approval_input_requests(&result.content, Some(&invalid_input_tool_call_ids))?;
    let approval_call_ids: HashSet<String> = approval_requests
        .iter()
        .map(|r| r.action.call_id.clone())
        .collect();
    let mut excluded_for_questions = invalid_input_tool_call_ids.clone();
    excluded_for_questions.extend(approval_call_ids);
    let question_requests = extract_question_input_requests(
        &result.tool_calls,
        &excluded_for_questions,
        &coordination_tools,
    )?;
    let mut input_requests = approval_requests.clone();
    input_requests.extend(question_requests);
    let pending_approvals = render_pending_approvals_snippet(&approval_requests);
    // Keep outcomes from resumed work ahead of the framework pending-approval message.
    let pending_response_start = response_messages
        .iter()
        .position(|m| !matches!(m, ModelMessage::Tool { .. }));
    let committed_response_messages: Vec<ModelMessage> = match pending_response_start {
        None => response_messages.clone(),
        Some(index) => response_messages[..index].to_vec(),
    };
    let pending_response_messages: Vec<ModelMessage> =
        response_messages[committed_response_messages.len()..].to_vec();
    let mut parked_input_history = prompt_messages.clone();
    parked_input_history.extend(committed_response_messages.iter().cloned());
    if let Some(snippet) = &pending_approvals {
        parked_input_history.push(create_framework_user_message(
            UserMessageKind::ContextState,
            snippet.clone(),
        ));
    }
    let parked_input_history = validate_harness_model_messages(parked_input_history)?;
    let advertised_coordination_tools = get_advertised_tools(&base_session, &coordination_tools);
    let mut blocked_call_ids = extract_tool_result_call_ids(&response_messages);
    blocked_call_ids.extend(
        approval_requests
            .iter()
            .map(|request| request.action.call_id.clone()),
    );
    let mut pending_coordination: Vec<CoordinationRequest> = Vec::new();
    for tool_call in &result.tool_calls {
        if invalid_input_tool_call_ids.contains(&tool_call.tool_call_id)
            || blocked_call_ids.contains(&tool_call.tool_call_id)
        {
            continue;
        }
        if !is_deferred_harness_tool(coordination_tools.get(&tool_call.tool_name)) {
            continue;
        }
        if !is_deferred_harness_tool(advertised_coordination_tools.get(&tool_call.tool_name)) {
            tracing::warn!(call_id = %tool_call.tool_call_id, session_id = %base_session.session_id, tool_name = %tool_call.tool_name, "deferred tool call blocked because tool is not advertised");
            continue;
        }
        let admitted = result.admitted_workflow_tasks.iter().find(|task| {
            task.call_id == tool_call.tool_call_id && task.tool_name == tool_call.tool_name
        });
        if let Some(task) = admitted {
            let input = crate::coordination::resolve_tool_call_input_object(
                &tool_call.input,
                &tool_call.tool_call_id,
                &tool_call.tool_name,
            )?;
            if !task.has_valid_admission() || task.input != input {
                return Err(HarnessError::message(
                    "The deferred workflow call changed after its policy gate.",
                ));
            }
            pending_coordination.push(CoordinationRequest::Task(task.clone()));
        } else {
            if advertised_coordination_tools
                .get(&tool_call.tool_name)
                .is_some_and(|definition| definition.workflow_id.is_some())
            {
                return Err(HarnessError::message(
                    "The deferred workflow call did not pass its policy gate.",
                ));
            }
            match create_coordination_request_from_tool_call(
                tool_call,
                &advertised_coordination_tools,
            )? {
                CoordinationRequest::RuntimeAction(action) => {
                    pending_coordination.push(CoordinationRequest::RuntimeAction(action))
                }
                CoordinationRequest::Task(_) => {
                    return Err(HarnessError::message(
                        "The deferred workflow call did not pass its policy gate.",
                    ));
                }
            }
        }
    }

    let event = PendingCoordinationEventMetadata {
        sequence: emission_state.sequence,
        step_index: emission_state.step_index,
        turn_id: emission_state.turn_id.clone(),
    };
    let batch_event = PendingInputBatchEvent {
        sequence: emission_state.sequence,
        step_index: emission_state.step_index,
        turn_id: emission_state.turn_id.clone(),
    };
    if !pending_coordination.is_empty() {
        let mut runtime_actions = Vec::new();
        let mut tasks = Vec::new();
        for request in pending_coordination {
            match request {
                CoordinationRequest::RuntimeAction(action) => runtime_actions.push(action),
                CoordinationRequest::Task(task) => tasks.push(task),
            }
        }
        if input_requests.is_empty() {
            let parked = set_pending_coordination_batch(
                runtime_actions,
                tasks,
                event,
                None,
                response_messages,
                &base_session.with_history(validate_harness_model_messages(prompt_messages)?),
            )?;
            let parked = crate::held_turn::coordination(&parked)?;
            return Ok(StepResult::park(set_harness_emission_state(
                &parked,
                &advance_step(&emission_state),
            )));
        }
        let has_tasks = !tasks.is_empty();
        let parked = set_pending_coordination_batch(
            runtime_actions,
            tasks,
            event,
            None,
            pending_response_messages,
            &base_session.with_history(parked_input_history),
        )?;
        let parked = append_pending_input_batch_for_tools(
            &parked,
            Some(batch_event),
            None,
            input_requests.clone(),
            Some(response_policy_request_ids(config, &approval_requests)?),
            Vec::new(),
            &config.tools,
        );
        let parked = crate::pending_input_batches::retain_last_workflow_calls(
            &parked,
            &result.pending_workflow_calls,
        );
        if has_tasks {
            let parked = crate::task_prompt_publication::defer_current(&parked)?;
            let parked = crate::held_turn::coordination(&parked)?;
            crate::prompt_selection::publish_prompt_view(&parked)?;
            return Ok(StepResult::park(set_harness_emission_state(
                &parked,
                &advance_step(&emission_state),
            )));
        }
        let parked = crate::held_turn::latest_input(&parked)?;
        let parked = crate::prompt_selection::record_local_requests(&parked).unwrap_or(parked);
        crate::prompt_selection::publish_prompt_view(&parked)?;
        if let Some(emit) = emit {
            emit(
                StreamEventBody::InputRequested(InputRequestedData {
                    requests: input_requests,
                    sequence: emission_state.sequence,
                    step_index: emission_state.step_index,
                    turn_id: emission_state.turn_id.clone(),
                }),
                None,
            )
            .await?;
        }
        return Ok(StepResult::park(set_harness_emission_state(
            &parked,
            &advance_step(&emission_state),
        )));
    }

    // --- Park on input requests -------------------------------------------------------
    if !input_requests.is_empty() {
        let response_auth_required = response_policy_request_ids(config, &approval_requests)?;
        let mut parked = append_pending_input_batch_for_tools(
            &base_session.with_history(parked_input_history),
            Some(batch_event),
            None,
            input_requests.clone(),
            Some(response_auth_required),
            pending_response_messages,
            &config.tools,
        );
        parked = crate::pending_input_batches::retain_last_workflow_calls(
            &parked,
            &result.pending_workflow_calls,
        );
        parked = crate::held_turn::latest_input(&parked)?;
        parked = crate::prompt_selection::record_local_requests(&parked).unwrap_or(parked);
        // A fresh question belongs to the current unfinished turn, not an older stored prompt.
        // Publish the same current-owner scope used by native input selection.
        let scoped = set_harness_emission_state(&parked, &emission_state);
        let holds_input = crate::prompt_selection::current_question_hold(&scoped)?.is_some()
            || crate::prompt_selection::current_approval_hold(&scoped)?.is_some();
        let mut parked = if holds_input { scoped } else { parked };
        crate::prompt_selection::publish_prompt_view(&parked)?;
        if let Some(emit) = emit {
            emit(
                StreamEventBody::InputRequested(InputRequestedData {
                    requests: input_requests,
                    sequence: emission_state.sequence,
                    step_index: emission_state.step_index,
                    turn_id: emission_state.turn_id.clone(),
                }),
                None,
            )
            .await?;
            if config.mode == RunMode::Conversation && !holds_input {
                emission_state = emit_turn_epilogue_with_history(
                    emit,
                    &emission_state,
                    config.mode,
                    &parked.continuation_token,
                    &parked.history,
                )
                .await?;
                parked = set_harness_emission_state(&parked, &emission_state);
            }
        }
        let parked = if holds_input && config.mode == RunMode::Conversation {
            set_harness_emission_state(&parked, &advance_step(&emission_state))
        } else {
            parked
        };
        let next = if holds_input && config.mode == RunMode::Conversation {
            // Earlier deferred input cannot answer a question that had not been published yet.
            StepNext::Park
        } else if has_runnable_deferred_step_input(&parked)? {
            StepNext::Continue
        } else {
            StepNext::Park
        };
        return Ok(StepResult::new(next, parked));
    }

    // --- Park on authorization request ------------------------------------------------
    let mut all_messages = prompt_messages.clone();
    all_messages.extend(response_messages.iter().cloned());
    if let Some(interrupt) =
        resolve_inline_authorization_interrupt(&all_messages, &result.tool_results)
    {
        let authorization_origin = crate::pending_input_batches::PendingInputBatchEvent {
            sequence: emission_state.sequence,
            step_index: emission_state.step_index,
            turn_id: emission_state.turn_id.clone(),
        };
        if let Some(emit) = emit {
            for superseded in get_superseded_authorization_challenges(
                base_session.state.as_ref(),
                &interrupt.challenges,
            ) {
                emit(
                    StreamEventBody::AuthorizationCompleted(AuthorizationCompletedData {
                        name: superseded.name.clone(),
                        outcome: AuthorizationOutcome::Failed,
                        sequence: emission_state.sequence,
                        step_index: emission_state.step_index,
                        turn_id: emission_state.turn_id.clone(),
                        attempt_id: superseded.attempt_id.clone(),
                        authorization: Some(superseded.challenge.clone()),
                        candidate_id: None,
                        reason: Some("Superseded by a newer authorization attempt.".into()),
                    }),
                    None,
                )
                .await?;
            }
            for challenge in &interrupt.challenges {
                emit(
                    StreamEventBody::AuthorizationRequired(AuthorizationRequiredData {
                        principal_identity: challenge.principal_identity.clone(),
                        principal_id: challenge
                            .principal
                            .as_ref()
                            .and_then(|principal| principal.user_id())
                            .map(str::to_string),
                        description: challenge.challenge.instructions.clone().unwrap_or_else(
                            || format!("Authorization required for {}", challenge.name),
                        ),
                        name: challenge.name.clone(),
                        sequence: emission_state.sequence,
                        step_index: emission_state.step_index,
                        turn_id: emission_state.turn_id.clone(),
                        attempt_id: challenge.attempt_id.clone(),
                        authorization: Some(challenge.challenge.clone()),
                        candidate_id: None,
                        webhook_url: Some(challenge.hook_url.clone()),
                    }),
                    None,
                )
                .await?;
            }
        }
        let base_session = crate::signin_resume::capture(
            &base_session,
            &result.tool_results,
            &coordination_tools,
            &config.tools,
            &retained_tools,
            &authorization_origin,
        )?;
        let parked = HarnessSession {
            history: validate_harness_model_messages(interrupt.history)?.into(),
            state: Some(crate::clear_context::remember_authorization_coordinates(
                set_pending_authorization(base_session.state.as_ref(), &interrupt.challenges),
                &interrupt.challenges,
                authorization_origin,
            )?),
            ..base_session
        };
        let scoped = set_harness_emission_state(&parked, &emission_state);
        if config.mode == RunMode::Conversation {
            if crate::prompt_selection::current_authorization_hold(&scoped)?.is_some() {
                emission_state = advance_step(&emission_state);
            } else if let Some(emit) = emit {
                emission_state = emit_turn_epilogue_with_history(
                    emit,
                    &emission_state,
                    config.mode,
                    &parked.continuation_token,
                    &parked.history,
                )
                .await?;
            }
        }
        return Ok(StepResult::park(set_harness_emission_state(
            &scoped,
            &emission_state,
        )));
    }

    // --- Continue or terminate --------------------------------------------------------
    let continuation_messages = response_messages;
    let mut updated_history = prompt_messages.clone();
    updated_history.extend(continuation_messages.iter().cloned());
    let mut next_session =
        base_session.with_history(validate_harness_model_messages(updated_history)?);
    if quiet_root_model_response && awaits_provider_tool_result(&prompt_messages) {
        // This real response completed without an Assistant message to close the old tail.
        // Retire only the existing deferred provider-result framing, never an action outcome.
        let repaired = crate::provider_tool_history::repair_deferred_provider_calls(
            &next_session.history,
            false,
        );
        next_session = crate::turn_input::inserted(&next_session, &repaired.insertions)
            .with_history(validate_harness_model_messages(repaired.messages)?);
    }
    let called_final_output =
        next_session.output_schema.is_some() && extract_final_output(result).is_some();
    let continue_loop = !called_final_output
        && (matches!(
            continuation_messages.last(),
            Some(ModelMessage::Tool { .. })
        ) || normalized.outcome_ends_response
            || has_runnable_deferred_step_input(&next_session)?);
    if continue_loop {
        if emit.is_some() {
            emission_state = advance_step(&emission_state);
            next_session = set_harness_emission_state(&next_session, &emission_state);
        }
        return Ok(StepResult::new(StepNext::Continue, next_session));
    }

    let schema = next_session.output_schema.clone();
    let has_pending_tasks = config.mode == RunMode::Task
        && (adam_tasks::workflow_tool_runs::has_pending_background_workflow_tool_runs(
            next_session.state.as_ref(),
            None,
        )
        .map_err(|error| HarnessError::message(error.to_string()))?
            || current_background_tool_executor()
                .is_some_and(|executor| executor.has_pending_tasks()));
    if has_pending_tasks {
        return defer_task_turn(
            emit,
            emission_state,
            &prompt_messages,
            result,
            schema.as_ref(),
            next_session,
            step_output,
        )
        .await;
    }
    if config.mode == RunMode::Task {
        return finish_task_turn(
            emit,
            emission_state,
            &prompt_messages,
            result,
            schema.as_ref(),
            next_session,
            step_output,
        )
        .await;
    }
    finish_conversation_turn(
        emit,
        emission_state,
        &prompt_messages,
        result,
        schema.as_ref(),
        next_session,
        step_output,
    )
    .await
}

/// Keeps a task session open until its background work settles.
async fn defer_task_turn(
    emit: Option<&HarnessEmitFn>,
    mut emission_state: HarnessEmissionState,
    history: &[ModelMessage],
    result: &HarnessStepResult,
    schema: Option<&JsonObject>,
    session: HarnessSession,
    step_output: Option<String>,
) -> HarnessResult<StepResult> {
    let mut session = clear_turn_client_context_state(&session);
    let structured = schema.and_then(|_| extract_final_output(result));
    if let Some(structured) = &structured {
        session = persist_structured_assistant_turn(&session, history, structured);
        session.output_schema = schema.cloned();
    }
    if let Some(emit) = emit {
        emission_state = emit_turn_epilogue_with_history(
            emit,
            &emission_state,
            RunMode::Conversation,
            &session.continuation_token,
            &session.history,
        )
        .await?;
        session = set_harness_emission_state(&session, &emission_state);
    }
    Ok(StepResult::park(session).with_settled_turn(SettledTurn {
        output: structured.unwrap_or_else(|| JsonValue::String(step_output.unwrap_or_default())),
        is_error: None,
        usage: None,
        notify_caller: None,
    }))
}

async fn emit_structured_result(
    emit: &HarnessEmitFn,
    emission_state: &HarnessEmissionState,
    structured: &JsonValue,
    mode: RunMode,
    continuation_token: &str,
    history: &[ModelMessage],
) -> HarnessResult<HarnessEmissionState> {
    emit(
        StreamEventBody::ResultCompleted(ResultCompletedData {
            result: structured.clone(),
            sequence: emission_state.sequence,
            step_index: emission_state.step_index,
            turn_id: emission_state.turn_id.clone(),
        }),
        None,
    )
    .await?;
    emit_turn_epilogue_with_history(emit, emission_state, mode, continuation_token, history).await
}

/// Closes a terminal task turn. Task runs cannot park, so an unmet output schema fails.
async fn finish_task_turn(
    emit: Option<&HarnessEmitFn>,
    mut emission_state: HarnessEmissionState,
    history: &[ModelMessage],
    result: &HarnessStepResult,
    schema: Option<&JsonObject>,
    session: HarnessSession,
    step_output: Option<String>,
) -> HarnessResult<StepResult> {
    let mut session = clear_turn_client_context_state(&session);
    let Some(_schema) = schema else {
        if let Some(emit) = emit {
            emission_state = emit_turn_epilogue_with_history(
                emit,
                &emission_state,
                RunMode::Task,
                &session.continuation_token,
                &session.history,
            )
            .await?;
            session = set_harness_emission_state(&session, &emission_state);
        }
        return Ok(StepResult::new(
            StepNext::Done(StepDone::output(step_output.unwrap_or_default())),
            session,
        ));
    };
    let Some(structured) = extract_final_output(result) else {
        session.output_schema = None;
        if let Some(emit) = emit {
            emit_failed_step(
                emit,
                &emission_state,
                OUTPUT_SCHEMA_NOT_FULFILLED_CODE,
                None,
                OUTPUT_SCHEMA_NOT_FULFILLED_MESSAGE,
                &session.session_id,
                None,
            )
            .await?;
        }
        return Ok(StepResult::new(
            StepNext::Done(StepDone::error(OUTPUT_SCHEMA_NOT_FULFILLED_MESSAGE)),
            session,
        ));
    };
    session = persist_structured_assistant_turn(&session, history, &structured);
    if let Some(emit) = emit {
        emission_state = emit_structured_result(
            emit,
            &emission_state,
            &structured,
            RunMode::Task,
            &session.continuation_token,
            &session.history,
        )
        .await?;
        session = set_harness_emission_state(&session, &emission_state);
    }
    Ok(StepResult::new(
        StepNext::Done(StepDone::output(structured)),
        session,
    ))
}

/// Closes a terminal conversation turn. An unmet output schema parks recoverably.
async fn finish_conversation_turn(
    emit: Option<&HarnessEmitFn>,
    mut emission_state: HarnessEmissionState,
    history: &[ModelMessage],
    result: &HarnessStepResult,
    schema: Option<&JsonObject>,
    session: HarnessSession,
    step_output: Option<String>,
) -> HarnessResult<StepResult> {
    let mut session = clear_turn_client_context_state(&session);
    let Some(_schema) = schema else {
        if let Some(emit) = emit {
            emission_state = emit_turn_epilogue_with_history(
                emit,
                &emission_state,
                RunMode::Conversation,
                &session.continuation_token,
                &session.history,
            )
            .await?;
            session = set_harness_emission_state(&session, &emission_state);
        }
        return Ok(StepResult::park(session).with_settled_turn(SettledTurn {
            output: JsonValue::String(step_output.unwrap_or_default()),
            is_error: None,
            usage: None,
            notify_caller: None,
        }));
    };
    let Some(structured) = extract_final_output(result) else {
        session.output_schema = None;
        if let Some(emit) = emit {
            emission_state = emit_recoverable_failed_turn(
                emit,
                &emission_state,
                OUTPUT_SCHEMA_NOT_FULFILLED_CODE,
                None,
                OUTPUT_SCHEMA_NOT_FULFILLED_MESSAGE,
                &session.continuation_token,
                None,
            )
            .await?;
            session = set_harness_emission_state(&session, &emission_state);
        }
        return Ok(StepResult::park(session).with_settled_turn(SettledTurn {
            output: JsonValue::String(OUTPUT_SCHEMA_NOT_FULFILLED_MESSAGE.into()),
            is_error: Some(true),
            usage: None,
            notify_caller: None,
        }));
    };
    session = persist_structured_assistant_turn(&session, history, &structured);
    if let Some(emit) = emit {
        emission_state = emit_structured_result(
            emit,
            &emission_state,
            &structured,
            RunMode::Conversation,
            &session.continuation_token,
            &session.history,
        )
        .await?;
        session = set_harness_emission_state(&session, &emission_state);
    }
    Ok(StepResult::park(session).with_settled_turn(SettledTurn {
        output: structured,
        is_error: None,
        usage: None,
        notify_caller: None,
    }))
}

/// Why a step ended before it called its model.
struct UnpreparedStep {
    event_code: &'static str,
    failure: FailureCode,
    message: String,
    error_id: String,
}

/// Fails the turn of a step that could not call its model, and leaves the session open. Earlier
/// steps of the turn may have run tools, and their results stay in the history. So the typed
/// failure says that the work before the call stands and that a message continues it.
async fn park_unprepared_step(
    emit: &HarnessEmitFn,
    state: &HarnessEmissionState,
    session: HarnessSession,
    step: UnpreparedStep,
) -> HarnessResult<StepResult> {
    let mut details = JsonObject::new();
    details.insert("errorId".into(), JsonValue::String(step.error_id));
    let failure = FailureEnvelope::new(step.failure, FailureEffect::None, true, None);
    let emission = emit_recoverable_failed_turn(
        emit,
        state,
        step.event_code,
        Some(details),
        &step.message,
        &session.continuation_token,
        Some(&failure),
    )
    .await?;
    let parked = HarnessSession {
        output_schema: None,
        ..session
    };
    Ok(
        StepResult::park(set_harness_emission_state(&parked, &emission)).with_settled_turn(
            SettledTurn {
                output: step.message.into(),
                is_error: Some(true),
                usage: None,
                notify_caller: None,
            },
        ),
    )
}

/// Settles only a native connection preparation failure. The failed delivery is consumed by
/// this checkpoint; another message starts recovery. Callers retain their admitted history.
pub async fn recover_dynamic_connection_resolution(
    error: HarnessError,
    emit: Option<&HarnessEmitFn>,
    state: &HarnessEmissionState,
    session: HarnessSession,
    abort: Option<&CancelToken>,
    unconsumed_input: Option<&StepInput>,
) -> HarnessResult<StepResult> {
    throw_if_turn_aborted(abort)?;
    let Some(emit) = emit.filter(|_| error.is_dynamic_connection_resolution()) else {
        return Err(error);
    };
    let session = match unconsumed_input {
        Some(input) => {
            let messages = create_turn_input_messages(Some(input));
            let admitted = crate::turn_input::admit(
                &session,
                &active_turn_id(state),
                session.history.len(),
                &messages,
            );
            let mut history = session.history.clone();
            history.extend(messages);
            admitted.with_history(validate_harness_model_messages(history)?)
        }
        None => session,
    };
    let error_id = create_error_id();
    // Error::source retains the original private native cause; public failure content is safe.
    tracing::error!(%error, error_id, session_id = %session.session_id,
        "dynamic connection preparation failed — parking session");
    let message = error.error_message();
    let mut details = JsonObject::new();
    details.insert("errorId".into(), error_id.into());
    let emission = emit_recoverable_failed_turn(
        emit,
        state,
        "EVENT_HANDLER_FAILED",
        Some(details),
        &message,
        &session.continuation_token,
        None,
    )
    .await?;
    let parked = HarnessSession {
        output_schema: None,
        ..session
    };
    Ok(
        StepResult::park(set_harness_emission_state(&parked, &emission)).with_settled_turn(
            SettledTurn {
                output: message.into(),
                is_error: Some(true),
                usage: None,
                notify_caller: None,
            },
        ),
    )
}

/// Re-exported for the session layer's steering/telemetry needs.
pub fn tool_loop_model_call_max_attempts() -> u32 {
    MODEL_CALL_MAX_ATTEMPTS
}

#[allow(dead_code)]
fn _unused(
    _: &CancelToken,
    _: &ActionResultData,
    _: ActionResultStatus,
    _: &UserContent,
    _: &AuthorizationChallenge,
) {
}

#[cfg(test)]
mod tests {
    //! End-to-end harness-step tests, ported from `harness/tool-loop.test.ts` (the
    //! `createToolLoopHarness` describe block) onto `adam_model::MockModel`.

    use super::*;
    use crate::execute_tool::HarnessToolDefinition;
    use crate::types::{HandleEventFn, ResolveModelFn, SessionAgent};
    use adam_compiler::manifest::CompiledRuntimeModelReference;
    use adam_definitions::agent::ModelRouting;
    use adam_definitions::approval::Approval;
    use adam_definitions::tool::ToolOutcome;
    use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
    use adam_protocol::{ActionResultStatus, InputResponse, UserContent};
    use parking_lot::Mutex as PlMutex;
    use serde_json::json;
    use std::sync::Arc as StdArc;

    mod deferred_input_publication;
    mod ported;

    fn object(value: serde_json::Value) -> JsonObject {
        match value {
            serde_json::Value::Object(map) => map.into_iter().collect(),
            other => panic!("expected an object, got {other}"),
        }
    }

    /// Deterministic clock: fixed wall clock, instant sleeps, fixed jitter.
    struct TestClock;

    impl crate::types::HarnessClock for TestClock {
        fn now_ms(&self) -> u64 {
            1_767_225_600_000
        }
        fn sleep(&self, _ms: u64) -> adam_definitions::BoxFuture<'static, ()> {
            Box::pin(async {})
        }
        fn random_unit(&self) -> f64 {
            0.5
        }
    }

    /// An active eve context: approval policies build a `SessionContext` from it.
    fn test_context() -> adam_context::SharedContext {
        let mut container = adam_context::ContextContainer::default();
        container.set(
            &adam_context::keys::SESSION_KEY,
            adam_context::keys::Session {
                auth: adam_protocol::SessionAuth::default(),
                parent: None,
                session_id: "sess-test".into(),
                turn: adam_protocol::SessionTurn {
                    id: "turn_0".into(),
                    sequence: 0,
                },
            },
        );
        adam_context::share(container)
    }

    #[derive(Default)]
    struct EventCollector {
        events: PlMutex<Vec<StreamEventBody>>,
    }

    impl EventCollector {
        fn new() -> StdArc<Self> {
            StdArc::new(Self::default())
        }
        fn emit_fn(self: &StdArc<Self>) -> HandleEventFn {
            let collector = StdArc::clone(self);
            Arc::new(move |event, _messages| {
                let collector = StdArc::clone(&collector);
                Box::pin(async move {
                    collector.events.lock().push(event);
                    Ok(())
                })
            })
        }
        /// eve's `getCompatibilityEventTypes`: the durable types minus the streamed deltas.
        fn compatibility_types(&self) -> Vec<&'static str> {
            self.events
                .lock()
                .iter()
                .map(|event| event.event_type())
                .filter(|event_type| {
                    !matches!(
                        *event_type,
                        "message.appended"
                            | "reasoning.appended"
                            | "reasoning.completed"
                            | "action.input.appended"
                            | "action.partial"
                    )
                })
                .collect()
        }
        fn types(&self) -> Vec<&'static str> {
            self.events
                .lock()
                .iter()
                .map(|event| event.event_type())
                .collect()
        }
        fn find(&self, event_type: &str) -> Option<StreamEventBody> {
            self.events
                .lock()
                .iter()
                .find(|event| event.event_type() == event_type)
                .cloned()
        }
        fn clear(&self) {
            self.events.lock().clear();
        }
    }

    fn model_reference() -> RuntimeModelReference {
        RuntimeModelReference {
            model: CompiledRuntimeModelReference {
                id: "test-model".into(),
                routing: ModelRouting::External {
                    provider: "eve-mock".into(),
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

    fn test_session() -> HarnessSession {
        HarnessSession {
            agent: SessionAgent {
                model_reference: Some(model_reference()),
                system: "test".into(),
                ..SessionAgent::default()
            },
            compaction: CompactionConfig {
                recent_window_size: 10,
                threshold: 100_000,
                ..CompactionConfig::default()
            },
            continuation_token: "http:test".into(),
            session_id: "sess-test".into(),
            ..HarnessSession::default()
        }
    }

    fn resolve_model(model: MockModel) -> ResolveModelFn {
        let model: SharedModel = Arc::new(model);
        Arc::new(move |_reference, _instance| {
            let model = model.clone();
            Box::pin(async move { Ok(model) })
        })
    }

    fn config(
        mode: RunMode,
        tools: HarnessToolMap,
        model: MockModel,
        collector: &StdArc<EventCollector>,
    ) -> ToolLoopHarnessConfig {
        let mut config = ToolLoopHarnessConfig::new(mode, tools, resolve_model(model));
        config.handle_event = Some(collector.emit_fn());
        config.clock = Arc::new(TestClock);
        config.deployment_host = None;
        config
    }

    fn user_input(message: &str) -> StepInput {
        StepInput {
            message: Some(UserContent::Text(message.into())),
            ..StepInput::default()
        }
    }

    fn inline_tool(name: &str, output: JsonValue) -> HarnessToolDefinition {
        let mut tool = HarnessToolDefinition::new(
            name,
            "A test tool.",
            object(json!({ "type": "object", "properties": {} })),
        );
        tool.execute = Some(HarnessToolDefinition::execute_fn(
            move |_input, _options| {
                let output = output.clone();
                async move { Ok(ToolOutcome::Value(output)) }
            },
        ));
        tool
    }

    fn tool_map(tools: Vec<HarnessToolDefinition>) -> HarnessToolMap {
        tools
            .into_iter()
            .map(|tool| (tool.name.clone(), tool))
            .collect()
    }

    /// `prepare_model_tools` folds `build_dynamic_tools`'s narrowest-scope-first order (step,
    /// then turn, then session) into a map with `entry(..).or_insert(..)` so the *first* entry
    /// for a name — the narrowest scope — keeps its slot; a plain `.collect()` would instead let
    /// the *last* one (session) win, exactly backwards. This mirrors eve's dynamic-tool merge
    /// order (`agent-tools` fixture's `dynamic-tools/overwrite` eval and
    /// `agent/tools/dynamic-overwrite.rs`: a `turn.started` tool must shadow a same-named
    /// `session.started` one).
    #[test]
    fn dynamic_tool_merge_lets_a_narrower_scope_win_a_same_named_collision() {
        let scoped = |scope: &str| {
            HarnessToolDefinition::new(
                "shared",
                format!("shared tool, {scope} version"),
                object(json!({ "type": "object", "properties": {} })),
            )
        };
        let mut by_name = HarnessToolMap::new();
        // Narrowest first, exactly as `build_dynamic_tools` orders its result.
        for tool in [scoped("step"), scoped("turn"), scoped("session")] {
            by_name.entry(tool.name.clone()).or_insert(tool);
        }
        let winner = by_name.get("shared").expect("shared tool present");
        assert_eq!(winner.description, "shared tool, step version");
    }

    // --- (1) a plain text reply in conversation mode ------------------------------------------

    #[tokio::test]
    async fn emits_session_turn_and_step_lifecycle_events_on_first_user_message() {
        let collector = EventCollector::new();
        let harness = ToolLoopHarness::new(config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            MockModel::text("Hello!"),
            &collector,
        ));

        let result = harness
            .run_step(test_session(), Some(user_input("Hi")))
            .await
            .unwrap();

        assert_eq!(
            collector.compatibility_types(),
            vec![
                "session.started",
                "turn.started",
                "message.received",
                "step.started",
                "message.completed",
                "step.completed",
                "turn.completed",
                "session.waiting",
            ]
        );
        assert!(collector.types().contains(&"message.appended"));
        assert!(result.next.is_park(), "{:?}", result.next);
        let StreamEventBody::MessageCompleted(completed) =
            collector.find("message.completed").unwrap()
        else {
            panic!("expected message.completed");
        };
        assert_eq!(completed.message.as_deref(), Some("Hello!"));
        assert_eq!(completed.turn_id, "turn_0");
    }

    #[tokio::test]
    async fn does_not_emit_turn_preamble_on_tool_continuation_no_input() {
        let collector = EventCollector::new();
        let harness = ToolLoopHarness::new(config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            MockModel::text("42"),
            &collector,
        ));
        let mut session = test_session();
        session.history = vec![ModelMessage::user_text("prior")].into();
        // A continuation resumes an open turn.
        session = set_harness_emission_state(
            &session,
            &HarnessEmissionState {
                assistant_output_started: None,
                session_started: true,
                sequence: 0,
                step_index: 0,
                turn_id: "turn_0".into(),
            },
        );

        harness.run_step(session, None).await.unwrap();

        assert_eq!(
            collector.compatibility_types(),
            vec![
                "step.started",
                "message.completed",
                "step.completed",
                "turn.completed",
                "session.waiting",
            ]
        );
    }

    // --- (2) a tool call with an inline execute tool, then a text reply -----------------------

    #[tokio::test]
    async fn emits_actions_requested_and_action_result_on_tool_call_step() {
        let collector = EventCollector::new();
        let model = MockModel::respond(|request| {
            if request.tool_results.is_empty() {
                MockModelResponse {
                    text: Some("Let me add those.".into()),
                    tool_calls: vec![MockModelToolCall {
                        name: "add".into(),
                        input: Some(json!({ "a": 1, "b": 2 })),
                        id: Some("call-1".into()),
                    }],
                    usage: None,
                }
            } else {
                MockModelResponse::from("42")
            }
        });
        let harness = ToolLoopHarness::new(config(
            RunMode::Conversation,
            tool_map(vec![inline_tool("add", json!("42"))]),
            model,
            &collector,
        ));

        let first = harness
            .run_step(test_session(), Some(user_input("Add 1 and 2")))
            .await
            .unwrap();

        assert_eq!(
            collector.compatibility_types(),
            vec![
                "session.started",
                "turn.started",
                "message.received",
                "step.started",
                "message.completed",
                "actions.requested",
                "action.result",
                "step.completed",
            ]
        );
        assert!(first.next.is_continue(), "{:?}", first.next);

        let StreamEventBody::ActionsRequested(requested) =
            collector.find("actions.requested").unwrap()
        else {
            panic!("expected actions.requested");
        };
        assert_eq!(requested.actions.len(), 1);
        assert_eq!(requested.actions[0].call_id(), "call-1");
        assert_eq!(requested.sequence, 0);
        assert_eq!(requested.step_index, 0);
        assert_eq!(requested.turn_id, "turn_0");

        let StreamEventBody::ActionResult(action_result) = collector.find("action.result").unwrap()
        else {
            panic!("expected action.result");
        };
        assert_eq!(action_result.result.call_id(), "call-1");
        assert_eq!(*action_result.result.output(), json!("42"));
        assert_eq!(action_result.status, ActionResultStatus::Completed);

        // The second step finishes the turn with the model's text reply.
        collector.clear();
        let second = harness.run_step(first.session, None).await.unwrap();
        assert_eq!(
            collector.compatibility_types(),
            vec![
                "step.started",
                "message.completed",
                "step.completed",
                "turn.completed",
                "session.waiting",
            ]
        );
        assert!(second.next.is_park(), "{:?}", second.next);
    }

    // --- (3) an approval-gated tool parks, then resumes ---------------------------------------

    #[tokio::test]
    async fn parks_tool_approval_with_one_durable_model_visible_projection() {
        let collector = EventCollector::new();
        let executed = StdArc::new(PlMutex::new(0u32));
        let counter = StdArc::clone(&executed);
        let mut deploy = HarnessToolDefinition::new(
            "deploy",
            "Deploys the app.",
            object(json!({ "type": "object", "properties": {} })),
        );
        deploy.approval = Some(Approval::always());
        deploy.execute = Some(HarnessToolDefinition::execute_fn(
            move |_input, _options| {
                let counter = StdArc::clone(&counter);
                async move {
                    *counter.lock() += 1;
                    Ok(ToolOutcome::Value(json!("deployed")))
                }
            },
        ));
        let model = MockModel::respond(|request| {
            if request.tool_results.is_empty() {
                MockModelResponse {
                    text: None,
                    tool_calls: vec![MockModelToolCall {
                        name: "deploy".into(),
                        input: Some(json!({ "target": "prod" })),
                        id: Some("call-deploy".into()),
                    }],
                    usage: None,
                }
            } else {
                MockModelResponse::from("Deployed.")
            }
        });
        let harness = ToolLoopHarness::new(config(
            RunMode::Conversation,
            tool_map(vec![deploy]),
            model,
            &collector,
        ));

        let ctx = test_context();
        let parked = adam_context::scoped(
            ctx.clone(),
            harness.run_step(test_session(), Some(user_input("deploy"))),
        )
        .await
        .unwrap();

        if let Some(StreamEventBody::StepFailed(failed)) = collector.find("step.failed") {
            panic!(
                "the approval step failed: {} / {}",
                failed.code, failed.message
            );
        }
        assert!(parked.next.is_park(), "{:?}", parked.next);
        assert!(
            collector.types().contains(&"input.requested"),
            "{:?}",
            collector.types()
        );
        assert_eq!(*executed.lock(), 0, "a parked tool must not execute");
        assert!(
            crate::pending_input_batches::has_pending_input_batch(parked.session.state.as_ref()),
            "the parked session must carry a pending input batch"
        );

        let StreamEventBody::InputRequested(requested) = collector.find("input.requested").unwrap()
        else {
            panic!("expected input.requested");
        };
        let request_id = requested.requests[0].request_id.clone();

        collector.clear();
        let resumed = adam_context::scoped(
            ctx,
            harness.run_step(
                parked.session,
                Some(StepInput {
                    input_responses: Some(vec![InputResponse {
                        option_id: Some("approve".into()),
                        request_id,
                        text: None,
                    }]),
                    ..StepInput::default()
                }),
            ),
        )
        .await
        .unwrap();

        if let Some(StreamEventBody::StepFailed(failed)) = collector.find("step.failed") {
            panic!(
                "the approval resume failed: {} / {}",
                failed.code, failed.message
            );
        }

        assert_eq!(*executed.lock(), 1, "the approved tool must run once");
        assert!(
            !crate::pending_input_batches::has_pending_input_batch(resumed.session.state.as_ref()),
            "the resumed session must clear its pending input batch"
        );
    }

    // --- (4) clear_only and compact_only ------------------------------------------------------

    #[tokio::test]
    async fn clears_history_without_running_a_model_turn() {
        let collector = EventCollector::new();
        let mut cfg = config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            MockModel::text("unused"),
            &collector,
        );
        cfg.clear_only = true;
        let harness = ToolLoopHarness::new(cfg);
        let mut session = test_session();
        session.history = vec![
            ModelMessage::user_text("prior"),
            ModelMessage::assistant_text("answer"),
        ]
        .into();

        let result = harness.run_step(session, None).await.unwrap();

        assert_eq!(
            collector.compatibility_types(),
            vec!["context.cleared", "session.waiting"]
        );
        assert!(result.next.is_park());
        assert!(result.session.history.is_empty());
    }

    #[tokio::test]
    async fn compacts_without_running_a_model_turn() {
        let collector = EventCollector::new();
        let mut cfg = config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            MockModel::text("Summary of the conversation."),
            &collector,
        );
        cfg.compact_only = true;
        let harness = ToolLoopHarness::new(cfg);
        let mut session = test_session();
        session.history = vec![
            ModelMessage::user_text("prior"),
            ModelMessage::assistant_text("answer"),
        ]
        .into();

        let result = harness.run_step(session, None).await.unwrap();

        assert!(result.next.is_park());
        let types = collector.compatibility_types();
        assert_eq!(types.last().copied(), Some("session.waiting"));
        assert!(
            !types.contains(&"step.started"),
            "compact-only must not run a model turn: {types:?}"
        );
    }

    #[tokio::test]
    async fn pending_inline_journal_blocks_manual_compaction_after_context_reset() {
        struct PendingJournal(Arc<std::sync::atomic::AtomicUsize>);
        impl crate::inline_completion::InlineCompletionJournal for PendingJournal {
            fn begin(
                &self,
                _: crate::inline_completion::InlineCompletionCall,
            ) -> adam_definitions::BoxFuture<
                '_,
                HarnessResult<Arc<dyn adam_definitions::tool::ToolCompletionLease>>,
            > {
                Box::pin(async { Err(crate::inline_completion::unavailable()) })
            }
            fn check_admission(&self) -> adam_definitions::BoxFuture<'_, HarnessResult<()>> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async { Err(crate::inline_completion::unavailable()) })
            }
        }
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = calls.clone();
        let model = MockModel::respond(move |_| {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            MockModelResponse::from("must not summarize pending credentials")
        });
        let collector = EventCollector::new();
        let mut cfg = config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            model,
            &collector,
        );
        cfg.compact_only = true;
        let mut session = test_session();
        session.history = vec![
            ModelMessage::user_text("prior"),
            ModelMessage::assistant_text("answer"),
        ]
        .into();
        let admissions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let resets = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut context = adam_context::ContextContainer::new();
        context.set_virtual_context(
            &crate::inline_completion::INLINE_COMPLETION_JOURNAL_KEY,
            Arc::new(PendingJournal(admissions.clone()))
                as Arc<dyn crate::inline_completion::InlineCompletionJournal>,
        );
        let context = adam_context::share(context);
        let reset = context.clone();
        let observed_resets = resets.clone();
        let resolve = cfg.resolve_model.clone();
        cfg.resolve_model = Arc::new(move |reference, instance| {
            observed_resets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            reset.lock().clear_virtual_context();
            resolve(reference, instance)
        });
        let result =
            adam_context::scoped(context, ToolLoopHarness::new(cfg).run_step(session, None))
                .await
                .unwrap();
        assert!(result.next.is_park());
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(resets.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(admissions.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn compact_only_parks_an_empty_session_without_compacting() {
        let collector = EventCollector::new();
        let mut cfg = config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            MockModel::text("unused"),
            &collector,
        );
        cfg.compact_only = true;
        let harness = ToolLoopHarness::new(cfg);

        let result = harness.run_step(test_session(), None).await.unwrap();

        assert!(result.next.is_park());
        assert_eq!(collector.compatibility_types(), vec!["session.waiting"]);
    }

    // --- (5) task mode with an output schema and the final_output tool ------------------------

    #[tokio::test]
    async fn returns_done_when_task_mode_finishes_with_stop() {
        let collector = EventCollector::new();
        let harness = ToolLoopHarness::new(config(
            RunMode::Task,
            HarnessToolMap::new(),
            MockModel::text("All done."),
            &collector,
        ));

        let result = harness
            .run_step(test_session(), Some(user_input("do the thing")))
            .await
            .unwrap();

        let StepNext::Done(done) = &result.next else {
            panic!("expected a done step, got {:?}", result.next);
        };
        assert_eq!(done.output, json!("All done."));
        assert!(
            collector.types().contains(&"session.completed"),
            "task mode completes the session: {:?}",
            collector.types()
        );
        assert!(!collector.types().contains(&"session.waiting"));
    }

    #[tokio::test]
    async fn produces_structured_task_output_when_a_schema_is_in_effect() {
        let collector = EventCollector::new();
        let model = MockModel::respond(|request| {
            assert!(
                request.tools.iter().any(|tool| tool.name == "final_output"),
                "a schema in effect advertises final_output: {:?}",
                request.tools.iter().map(|t| &t.name).collect::<Vec<_>>()
            );
            MockModelResponse {
                text: None,
                tool_calls: vec![MockModelToolCall {
                    name: "final_output".into(),
                    input: Some(json!({ "answer": "42" })),
                    id: Some("call-final".into()),
                }],
                usage: None,
            }
        });
        let harness = ToolLoopHarness::new(config(
            RunMode::Task,
            HarnessToolMap::new(),
            model,
            &collector,
        ));
        let mut session = test_session();
        session.output_schema = Some(object(json!({
            "type": "object",
            "properties": { "answer": { "type": "string" } },
            "required": ["answer"],
            "additionalProperties": false,
        })));

        let result = harness
            .run_step(session, Some(user_input("what is the answer?")))
            .await
            .unwrap();

        let StepNext::Done(done) = &result.next else {
            panic!("expected a done step, got {:?}", result.next);
        };
        assert_eq!(done.output, json!({ "answer": "42" }));
        assert_eq!(done.is_error, None);
    }

    /// Port of `harness/tool-input-validation.integration.test.ts` ("rejects invalid final_output
    /// input instead of terminating the task"): an invalid `final_output` call (a non-string
    /// `answer`) does not end the task; it comes back as an `error-text` tool result and the loop
    /// asks the model again, which then succeeds with valid input.
    #[tokio::test]
    async fn rejects_invalid_final_output_input_instead_of_terminating_the_task() {
        let collector = EventCollector::new();
        let model = MockModel::respond(|request| {
            let (id, answer) = if request.prior_model_calls == 0 {
                ("final-invalid", json!(42))
            } else {
                ("final-valid", json!("done"))
            };
            MockModelResponse {
                text: None,
                tool_calls: vec![MockModelToolCall {
                    name: "final_output".into(),
                    input: Some(json!({ "answer": answer })),
                    id: Some(id.into()),
                }],
                usage: None,
            }
        });
        let harness = ToolLoopHarness::new(config(
            RunMode::Task,
            HarnessToolMap::new(),
            model.clone(),
            &collector,
        ));
        let mut session = test_session();
        session.output_schema = Some(object(json!({
            "type": "object",
            "properties": { "answer": { "type": "string" } },
            "required": ["answer"],
            "additionalProperties": false,
        })));

        let invalid_result = harness
            .run_step(session, Some(user_input("Finish the task.")))
            .await
            .unwrap();

        assert!(
            invalid_result.next.is_continue(),
            "expected the invalid final_output call to continue the tool loop, got {:?}",
            invalid_result.next
        );
        let invalid_tool_result = invalid_result
            .session
            .history
            .iter()
            .find_map(|message| match message {
                ModelMessage::Tool { content, .. } => content.iter().find_map(|part| match part {
                    ToolContentPart::ToolResult {
                        tool_call_id,
                        tool_name,
                        output,
                        ..
                    } if tool_call_id == "final-invalid" => {
                        Some((tool_name.clone(), output.clone()))
                    }
                    _ => None,
                }),
                _ => None,
            })
            .unwrap_or_else(|| {
                panic!(
                    "no tool result for final-invalid in {:?}",
                    invalid_result.session.history
                )
            });
        assert_eq!(invalid_tool_result.0, "final_output");
        assert!(
            matches!(
                invalid_tool_result.1,
                adam_protocol::ToolResultOutput::ErrorText { .. }
            ),
            "{:?}",
            invalid_tool_result.1
        );

        let valid_result = harness
            .run_step(invalid_result.session, None)
            .await
            .unwrap();

        let calls = model.calls();
        assert_eq!(calls.len(), 2);
        assert!(
            calls[1]
                .tool_results
                .iter()
                .any(|result| result.id == "final-invalid"),
            "expected the retry call to see the invalid call's tool result: {:?}",
            calls[1].tool_results
        );
        let StepNext::Done(done) = &valid_result.next else {
            panic!("expected a done step, got {:?}", valid_result.next);
        };
        assert_eq!(done.output, json!({ "answer": "done" }));
    }

    #[tokio::test]
    async fn does_not_offer_final_output_when_no_schema_is_in_effect() {
        let collector = EventCollector::new();
        let model = MockModel::respond(|request| {
            assert!(
                !request.tools.iter().any(|tool| tool.name == "final_output"),
                "final_output must stay hidden without a schema"
            );
            MockModelResponse::from("plain answer")
        });
        let harness = ToolLoopHarness::new(config(
            RunMode::Task,
            HarnessToolMap::new(),
            model,
            &collector,
        ));

        harness
            .run_step(test_session(), Some(user_input("hello")))
            .await
            .unwrap();
    }
}
