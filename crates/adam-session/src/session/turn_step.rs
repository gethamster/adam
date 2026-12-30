//! One atomic, session-owner-executed turn step (`execution/session/turn-step.ts`).
//!
//! `turn_step` is the durable boundary: everything between two of its invocations — deserializing
//! the context, running the channel adapter's `deliver` hook, hydrating the session from its
//! checkpoint, a bounded batch of harness model calls, and the projection back onto the durable
//! step contract — happens inside one journaled step and is replayed from its recorded result.

use std::sync::Arc;

use adam_channel::adapter::default_deliver_result;
use adam_context::keys::{
    AUTH_KEY, CAPABILITIES_KEY, CHANNEL_DELIVERY_KEY, INITIATOR_AUTH_KEY, MODE_KEY,
    PARENT_SESSION_KEY, SESSION_TITLE_KEY, STATIC_MODEL_REFERENCE_KEY, TASK_DELIVERY_POLICY_KEY,
    TURN_DELIVERY_IDS_KEY, TURN_TASK_DELIVERY_KEY,
};
use adam_context::{ContextReaderExt, deserialize_context, scoped, serialize_context, share};
use adam_harness::active_turn_id::active_turn_id;
use adam_harness::emission_state::is_harness_between_turns;
use adam_harness::messages::coalesce_turn_inputs;
use adam_harness::turn_cancellation::throw_if_turn_aborted;
use adam_harness::types::{HarnessSession, StepInput, StepResult};
use adam_protocol::{RunMode, TaskDeliveryPolicy, UserContent};
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use adam_tasks::{
    CohortPhase, TaskDeliveryPhase, resolve_initiating_task_context, resolve_task_delivery_context,
};

use crate::cancelled_model_call_batch::{
    CompletedModelCallCheckpoint, create_cancelled_model_call_batch_result,
};
use crate::channel_context::set_channel_context;
use crate::durable_session_store::create_durable_session_state;
use crate::durable_session_store::read_durable_session;
use crate::effective_agent_config::resolve_effective_agent_runtime;
use crate::effective_output_schema::resolve_effective_output_schema;
use crate::error::{SessionError, SessionResult};
use crate::eve_workflow_attributes::{derive_session_title, derive_session_title_from_text};
use crate::history_view::ExecutionHistoryView;
use crate::model_call_batching::run_model_call_batch;
use crate::node_step::{
    CreateExecutionNodeStepInput, create_execution_node_step, input_text_policy_from_context,
    model_resolver_from_context,
};
use crate::reconcile_session_continuation_token::reconcile_session_continuation_token;
use crate::session::event_sink::{
    HookTurnCancellation, NoSessionEventSinkExtensions, SessionEventSinkExtensions,
    SessionEventSinkInput, create_session_event_sink_with_cancellation,
};
use crate::session::pending_turn_state::derive_pending_state;
use crate::session::turn_principal::Speakers;
use crate::session::turn_step_result::resolve_session_step_result_for_turn;
use crate::session::turn_step_types::{
    DurableStepAction, DurableStepResult, DurableStepResultFields, TurnStepControl, TurnStepInput,
};

fn validate_native_delivery_indices(
    result: &StepInput,
    payload: &adam_protocol::session::DeliverPayload,
    source_indices: &Option<adam_channel::adapter::DeliveryInputIndices>,
    native_origin: Option<&super::delivery_state::DeliveryOrigin>,
) -> SessionResult<()> {
    if native_origin.is_some()
        && result
            .input_responses
            .as_ref()
            .is_some_and(|responses| !responses.is_empty())
    {
        let indices = source_indices.as_ref().ok_or_else(|| {
            super::delivery_publication::source_refusal(
                "The channel response has no native source coordinates.",
            )
        })?;
        let responses = result
            .input_responses
            .as_ref()
            .expect("checked response vector");
        if indices.input_responses.len() != responses.len()
            || responses
                .iter()
                .zip(&indices.input_responses)
                .any(|(response, index)| {
                    index.and_then(|index| {
                        payload
                            .input_responses
                            .as_ref()
                            .and_then(|responses| responses.get(index))
                    }) != Some(response)
                })
        {
            return Err(super::delivery_publication::source_refusal(
                "The channel response changed its native answer coordinates.",
            ));
        }
    }
    Ok(())
}

fn bind_native_delivery_carriers(
    result: &mut StepInput,
    payload: &adam_protocol::session::DeliverPayload,
    source_indices: &Option<adam_channel::adapter::DeliveryInputIndices>,
    origin: &super::delivery_state::DeliveryOrigin,
) {
    let mut carriers = adam_protocol::SessionDeliveryCarriers::default();
    // A typed answer the runtime bound from this native payload keeps the payload's carrier even
    // when the adapter rewrote the displayed text. Only that raw answer can respond: an
    // adapter's own text or answer never matches it, and stays without answer credit.
    let runtime_answer = matches!(payload.message, Some(adam_protocol::UserContent::Text(_)))
        && matches!(result.message, Some(adam_protocol::UserContent::Text(_)))
        && result.input_text.is_some()
        && result.input_text == adam_protocol::read_input_text(&payload.extra);
    if result.message.is_some()
        && payload.message.is_some()
        && (runtime_answer
            || source_indices
                .as_ref()
                .is_some_and(|indices| indices.message))
    {
        carriers.message = Some(adam_protocol::SessionDeliveryCarrier {
            source_event_id: origin.event_id.clone(),
            payload_index: origin.payload_index,
            response_index: None,
            kind: adam_protocol::SessionDeliveryCarrierKind::Message,
        });
    }
    carriers.attributed_responses = source_indices
        .as_ref()
        .map(|indices| {
            indices
                .input_responses
                .iter()
                .map(|index| {
                    index
                        .and_then(|index| origin.response_indices.get(index).copied())
                        .map(|native_index| adam_protocol::SessionDeliveryCarrier {
                            source_event_id: origin.event_id.clone(),
                            payload_index: origin.payload_index,
                            response_index: native_index,
                            kind: if native_index.is_some() {
                                adam_protocol::SessionDeliveryCarrierKind::InputResponse
                            } else {
                                adam_protocol::SessionDeliveryCarrierKind::Message
                            },
                        })
                })
                .collect()
        })
        .unwrap_or_default();
    if carriers.message.is_none() {
        result.text_responses_disabled = true;
    }
    result.session_delivery_carriers = Some(Box::new(carriers));
}

fn retain_native_delivery_ids(
    guard: &mut adam_context::ContextContainer,
    raw_delivery: &adam_protocol::DeliverHookPayload,
    initial_emission_state: &adam_context::emission_state::HarnessEmissionState,
) {
    guard.set(&TURN_TASK_DELIVERY_KEY, TaskDeliveryPhase::None);
    let has_turn_input = raw_delivery.payloads.iter().any(|payload| {
        payload.message.is_some()
            || payload
                .input_responses
                .as_ref()
                .is_some_and(|responses| !responses.is_empty())
    });
    if has_turn_input {
        let ids: Vec<String> = raw_delivery
            .delivery_metadata
            .iter()
            .flatten()
            .map(|entry| entry.metadata.delivery_id.clone())
            .collect();
        // A task notification continues the accepted parent answer; without its own
        // public delivery IDs it must not replace that inherited ownership.
        if !ids.is_empty() || raw_delivery.task_delivery_id.is_none() {
            let next = if initial_emission_state.turn_id.is_empty() {
                ids
            } else {
                let mut merged = guard
                    .get(&TURN_DELIVERY_IDS_KEY)
                    .cloned()
                    .unwrap_or_default();
                for id in ids {
                    if !merged.contains(&id) {
                        merged.push(id);
                    }
                }
                merged
            };
            guard.set(&TURN_DELIVERY_IDS_KEY, next);
        }
    } else if !initial_emission_state.session_started
        && let Some(delivery) = guard.get(&CHANNEL_DELIVERY_KEY).cloned()
    {
        guard.set(&TURN_DELIVERY_IDS_KEY, vec![delivery.delivery_id]);
    }
}

/// Extra wiring one turn step needs that never crosses the durable boundary.
#[derive(Clone)]
pub struct TurnStepDependencies {
    /// Actual turn-step engine; absent for non-native scripted calls.
    #[doc(hidden)]
    pub tool_channel_engine: Option<Arc<adam_workflow::Engine>>,
    /// Native per-attempt publication recorder. This handle is never restored from JSON.
    #[doc(hidden)]
    pub held_request_admission: Option<HeldRequestAdmission>,
    /// New messages withdraw unanswered approvals unless the runtime intentionally joins their wait.
    pub approval_wait_message_policy: adam_harness::types::ApprovalWaitMessagePolicy,
    /// Model calls this step may run before committing
    /// (`experimental.workflow.modelCallsPerStep`).
    pub model_calls_per_step: u32,
    pub extensions: Arc<dyn SessionEventSinkExtensions>,
    pub session_writable: adam_workflow::RunWritable,
    /// Replaces [`run_session_step`] inside the durable `turnStep` boundary. `None` in
    /// production; tests of the turn loop (`turn.test.ts` mocks `turnStep`) script it here.
    pub step_runner: Option<TurnStepRunner>,
    /// Replaces the harness node step (`createExecutionNodeStep`'s returned step function) inside
    /// an otherwise real [`run_session_step`]. `None` in production; `turn-step.test.ts` mocks
    /// `createExecutionNodeStep` and scripts the model call here. It runs inside the step's
    /// context scope, exactly where the real harness step would.
    pub harness_step: Option<HarnessStepRunner>,
    /// Replaces the compiled bundle the step rehydrates from its serialized context. The
    /// compiled-bundle cache is process-wide, so `turn-step.test.ts`'s per-test
    /// `vi.mocked(getCompiledRuntimeAgentBundle).mockResolvedValue(bundle)` becomes a per-step
    /// override. Only compiled with the `test-seams` feature; never on in production.
    #[cfg(feature = "test-seams")]
    pub bundle_override: Option<adam_runtime::runtime_context_keys::CompiledBundle>,
    /// Replaces the identity stage of the step's history projection (`turn-step.test.ts` mocks
    /// `identityHistoryViewProjector` to hide messages from, or fail, the model-facing view).
    /// Only compiled with the `test-seams` feature; never on in production.
    #[cfg(feature = "test-seams")]
    pub history_identity_stage: Option<crate::history_view::HistoryIdentityStage>,
}

/// A scripted stand-in for one harness model call; see [`TurnStepDependencies::harness_step`].
pub type HarnessStepRunner = Arc<
    dyn Fn(
            HarnessStepCall,
        )
            -> futures::future::BoxFuture<'static, Result<StepResult, adam_channel::BoxError>>
        + Send
        + Sync,
>;

/// What the real harness node step would have been built with and called on (eve's mocked
/// `createExecutionNodeStep(input)(session, stepInput)`).
pub struct HarnessStepCall {
    pub session: HarnessSession,
    pub input: Option<StepInput>,
    /// The session event sink's handler (`input.handleEvent`).
    pub handle_event: adam_harness::types::HandleEventFn,
    /// The prepared model-facing history (`input.historyView`).
    pub history_view: adam_harness::history_view::PreparedHistoryView,
}

/// A scripted stand-in for [`run_session_step`]; see [`TurnStepDependencies::step_runner`].
pub type TurnStepRunner = Arc<
    dyn Fn(TurnStepInput) -> futures::future::BoxFuture<'static, SessionResult<DurableStepResult>>
        + Send
        + Sync,
>;

impl TurnStepDependencies {
    pub fn new(session_writable: adam_workflow::RunWritable) -> Self {
        TurnStepDependencies {
            tool_channel_engine: None,
            held_request_admission: None,
            approval_wait_message_policy: Default::default(),
            model_calls_per_step: 1,
            extensions: Arc::new(NoSessionEventSinkExtensions),
            session_writable,
            step_runner: None,
            harness_step: None,
            #[cfg(feature = "test-seams")]
            bundle_override: None,
            #[cfg(feature = "test-seams")]
            history_identity_stage: None,
        }
    }
}

#[doc(hidden)]
pub use super::held_request_admission::HeldRequestAdmission;

/// Runs a bounded batch of harness model calls inside one durable step boundary.
pub async fn run_session_step(
    input: &TurnStepInput,
    deps: &TurnStepDependencies,
    workflow_ctx: &adam_workflow::WorkflowCtx,
) -> SessionResult<DurableStepResult> {
    let _held_admission = deps
        .held_request_admission
        .as_ref()
        .map(HeldRequestAdmission::guard);
    let journal = crate::inline_completion::CompletionLog::for_workflow(workflow_ctx);
    // This private stream exists independently of the deployment's current mounts or checkpoint.
    journal.validate().await?;
    crate::inline_completion::authorization::validate_session(
        &journal,
        Some(&input.session_state.session_id),
    )
    .await?;
    let outcome = run_session_step_with_completion_journal(input, deps, workflow_ctx).await;
    if outcome.as_ref().err().is_some_and(|error| {
        adam_harness::session_stream_write_error::find_session_stream_write_error(error).is_some()
    }) {
        // The public writer's native failure remains the current invocation's cause. The
        // durable authorization begin independently blocks every subsequent admission.
        return outcome;
    }
    if outcome.is_err() {
        // A failed hydration or cancellation cannot hide an unresolved earlier effect.
        // A settled failure may still checkpoint; the journal guards the next model call.
        journal.check_admission().await?;
    }
    outcome
}

fn run_session_step_with_completion_journal<'a>(
    input: &'a TurnStepInput,
    deps: &'a TurnStepDependencies,
    workflow_ctx: &'a adam_workflow::WorkflowCtx,
) -> futures::future::BoxFuture<'a, SessionResult<DurableStepResult>> {
    Box::pin(async move {
        // The delivery as accepted, before authorization callbacks are matched out of it.
        let mut raw_delivery = input
            .input
            .as_ref()
            .and_then(|input| input.delivery.clone());
        let mut delivery = raw_delivery.clone();
        let runtime_results = input
            .input
            .as_ref()
            .and_then(|input| input.runtime_results.clone());

        let durable_session = read_durable_session(&input.session_state)?;
        let mut container = deserialize_context(input.serialized_context.clone()).await?;
        #[cfg(feature = "test-seams")]
        if let Some(bundle) = &deps.bundle_override {
            container.set(&BUNDLE_KEY, bundle.clone());
        }
        let adapter = container
            .get(&CHANNEL_KEY)
            .cloned()
            .ok_or_else(|| SessionError::message("The session context is missing its channel."))?;
        let bundle = container
            .get(&BUNDLE_KEY)
            .cloned()
            .ok_or_else(|| SessionError::message("The session context is missing its bundle."))?;
        let effective_agent = resolve_effective_agent_runtime(&bundle, &container)?;
        // Only a successfully reconstructed current callback may supersede legacy quota state.
        let durable_session =
            crate::durable_session_store::normalize_session_usage_checkpoint(&durable_session)?;
        let mode = container
            .get(&MODE_KEY)
            .copied()
            .unwrap_or(RunMode::Conversation);
        let capabilities = container.get(&CAPABILITIES_KEY).copied();
        let admission_session = hydrate(&durable_session, &effective_agent)?;
        let previous_auth = container.get(&AUTH_KEY).cloned();
        // A text that an earlier build already took into this turn has the rights it had then.
        let speakers = if input
            .input
            .as_ref()
            .is_some_and(|input| input.recorded_together)
        {
            Speakers::Together
        } else {
            Speakers::Apart
        };
        // A callback answers its exact runtime-owned challenge, including a responder's sign-in.
        // Take it before filtering foreign conversational input; it never changes turn ownership.
        let completed_auths = crate::authorization_callback_match::take_authorization_callbacks(
            &mut container,
            &durable_session,
            &mut delivery,
        )?;
        let durable_session = completed_auths.session;
        let completed_auths = completed_auths.matches;
        let foreign_active_delivery =
            super::turn_principal::holds_turn_principal(&admission_session)
                && delivery.as_ref().is_some_and(|delivery| {
                    !super::turn_principal::delivery_matches_turn_principal_with(
                        previous_auth.as_ref().and_then(Option::as_ref),
                        delivery,
                        speakers,
                    )
                });
        if foreign_active_delivery {
            // External actor/project conflicts retain their durable rejection receipt. A
            // structured responder is interpreted separately and never changes execution auth.
            if let Some(incoming) = &delivery
                && incoming.payloads.iter().any(|payload| {
                    payload.message.is_some()
                        || payload.context.is_some()
                        || payload.output_schema.is_some()
                })
                && let Some(auth) = incoming.auth.clone()
                && let Err(error) = super::external_turn_auth::delivery_auth_with(
                    previous_auth.as_ref().and_then(Option::as_ref),
                    auth,
                    false,
                    speakers,
                )
            {
                tracing::warn!(%error, "rejected unauthorized steering delivery; continuing admitted turn");
                emit_actor_scope_rejection(input, deps, incoming).await?;
                delivery = None;
            }
            // Foreign text belongs in the owner's input queue, never this turn. Only current,
            // structured answers can cross the boundary, under their responder's identity.
            let pending_ids = adam_harness::input_requests::get_pending_input_request_ids(
                admission_session.state.as_ref(),
            );
            if let Some(incoming) = &mut delivery {
                let selected: Vec<_> = incoming
                    .payloads
                    .iter()
                    .enumerate()
                    .filter_map(|(index, payload)| {
                        let responses: Vec<_> = payload
                            .input_responses
                            .iter()
                            .flatten()
                            .filter(|response| pending_ids.contains(&response.request_id))
                            .cloned()
                            .collect();
                        (!responses.is_empty()).then_some((
                            index,
                            adam_protocol::DeliverPayload {
                                approval_response_source_id: payload
                                    .approval_response_source_id
                                    .clone(),
                                input_responses: Some(responses),
                                state: payload.state.clone(),
                                ..Default::default()
                            },
                        ))
                    })
                    .collect();
                *incoming = crate::deliver_payloads::select_deliver_payloads(incoming, &selected);
                if incoming.payloads.is_empty() {
                    delivery = None;
                }
            }
            raw_delivery = delivery.clone();
        }
        // Refresh claims only for the fixed turn owner. A separately authenticated responder
        // cannot replace the execution principal, including on an anonymous response.
        if !foreign_active_delivery
            && let Some(auth) = delivery.as_ref().and_then(|delivery| delivery.auth.clone())
        {
            let auth = super::external_turn_auth::delivery_auth_with(
                previous_auth.as_ref().and_then(Option::as_ref),
                auth,
                is_harness_between_turns(&admission_session),
                speakers,
            );
            match auth {
                Err(error) => {
                    tracing::warn!(%error, "rejected unauthorized steering delivery; continuing admitted turn");
                    if let Some(incoming) = &delivery {
                        emit_actor_scope_rejection(input, deps, incoming).await?;
                    }
                    raw_delivery = None;
                    delivery = None;
                }
                Ok(auth) => {
                    container.set(&AUTH_KEY, auth.clone());
                    if !container.has(&INITIATOR_AUTH_KEY) {
                        container.set(&INITIATOR_AUTH_KEY, auth);
                    }
                }
            }
        }

        // A callback-only normal sign-in resumes its original execution requester. A remaining
        // delivery owns its own input; approval candidates keep their separate responder binding.
        if delivery.is_none()
            && let Some(requester) = completed_auths
                .iter()
                .find_map(|matched| matched.requester.as_ref())
        {
            container.set(&AUTH_KEY, requester.clone());
        }

        // A delivery's explicit policy replaces the session's; the inbox reads the persisted value
        // when it selects the next input (`TaskDeliveryPolicyKey`).
        let task_delivery_policy = raw_delivery
            .as_ref()
            .and_then(|delivery| delivery.task_delivery_policy)
            .or_else(|| container.get(&TASK_DELIVERY_POLICY_KEY).copied())
            .unwrap_or(TaskDeliveryPolicy::Auto);
        container.set(&TASK_DELIVERY_POLICY_KEY, task_delivery_policy);

        // `getBackgroundTaskDelivery(delivery)`: a child task waking this session.
        let background_task_delivery_id = delivery
            .as_ref()
            .filter(|delivery| delivery.task_delivery_id.is_some())
            .and_then(|delivery| match &delivery.task_delivery_ids {
                Some(ids) => ids.first().cloned(),
                None => delivery.task_delivery_id.clone(),
            });

        let mut initial_session = hydrate(&durable_session, &effective_agent)?;
        if let Ok(reconciled) = crate::session::prompt_reconciliation::reconcile_prompt_state(
            &deps.session_writable,
            &initial_session,
        )
        .await
        {
            initial_session = reconciled;
        }
        initial_session = crate::inline_completion::authorization::fold(
            &crate::inline_completion::CompletionLog::for_workflow(workflow_ctx),
            &initial_session,
        )
        .await?;
        // A failed legacy read leaves native matching unavailable. Explicit structured admission
        // remains governed by its original owner; publish_prompt_view marks the read API unavailable.

        #[cfg(feature = "test-seams")]
        let identity_stage = deps.history_identity_stage.clone();
        #[cfg(not(feature = "test-seams"))]
        let identity_stage = None;
        let provider_call_ids = match super::provider_call_ids::seed(
            workflow_ctx,
            &deps.session_writable,
            &initial_session,
            input.abort.as_ref(),
        )
        .await
        {
            Ok(ids) => ids,
            Err(error) if error.is_turn_cancellation() => {
                let retained = if foreign_active_delivery {
                    None
                } else {
                    delivery.as_ref().and_then(|delivery| {
                        delivery
                        .payloads
                        .iter()
                        .filter_map(|payload| {
                            let message = payload.message.clone()?;
                            let input = StepInput {
                                message: Some(message),
                                ..Default::default()
                            };
                            Some(
                                if adam_tasks::delivery_context::background_task_delivery_id(
                                    delivery,
                                )
                                .is_some()
                                {
                                    adam_tasks::delivery_context::mark_background_task_step_input(
                                        input,
                                    )
                                } else {
                                    input
                                },
                            )
                        })
                        .reduce(|left, right| coalesce_turn_inputs(&left, &right))
                    })
                };
                if let Some(raw_delivery) = &raw_delivery {
                    retain_native_delivery_ids(
                        &mut container,
                        raw_delivery,
                        &input.session_state.emission_state,
                    );
                }
                return create_cancelled_model_call_batch_result(
                    &input.serialized_context,
                    None,
                    &share(container),
                    &initial_session,
                    retained.as_ref(),
                )
                .await;
            }
            Err(error) => return Err(error),
        };
        let history = ExecutionHistoryView::with_identity_stage(&initial_session, identity_stage)?;
        let initial_emission_state = input.session_state.emission_state.clone();

        if !initial_emission_state.session_started
            && !container.has(&SESSION_TITLE_KEY)
            && !container.has(&PARENT_SESSION_KEY)
        {
            let message: Option<UserContent> = raw_delivery.as_ref().and_then(|delivery| {
                delivery
                    .payloads
                    .iter()
                    .find_map(|payload| payload.message.clone())
            });
            // eve: `deriveSessionTitle(rawDelivery?.title ?? message)`.
            let title = match raw_delivery
                .as_ref()
                .and_then(|delivery| delivery.title.as_deref())
            {
                Some(title) => derive_session_title_from_text(title),
                None => message.as_ref().and_then(derive_session_title),
            };
            if let Some(title) = title {
                container.set(&SESSION_TITLE_KEY, title);
            }
        }

        let ctx = share(container);
        if let Some(recorder) = &deps.held_request_admission {
            ctx.lock()
                .set_virtual_context(&super::held_request_admission::RECORDER, recorder.clone());
        }
        crate::inline_completion::install_inline_completion_journal(&ctx, workflow_ctx);
        let background_tool_execution_provider =
            crate::tasks::parent::tool_execution::BackgroundToolExecutionProvider {
                workflow_ctx: workflow_ctx.clone(),
            };
        // The host-installed instrumentation runtime binds itself to this step: it supplies the
        // harness's instrumentation hooks and the event-sink observer, and parks the turn span's
        // identity on session state so a worker retry re-parents onto the same span.
        let instrumentation =
            match crate::session::instrumentation::session_instrumentation_installer() {
                None => crate::session::instrumentation::BoundSessionInstrumentation::default(),
                Some(installer) => {
                    installer
                        .bind(
                            crate::session::instrumentation::BindSessionInstrumentationInput {
                                ctx: &ctx,
                                agent_name: bundle
                                    .resolved_agent()
                                    .config
                                    .as_ref()
                                    .map(|config| config.name.as_str())
                                    .unwrap_or(effective_agent.turn_agent.id.as_str()),
                                root_session_id: &initial_session.session_id,
                                session_id: &initial_session.session_id,
                                environment: crate::node_step::instrumentation_environment(),
                                adam_version: crate::node_step::ADAM_VERSION,
                                has_input: delivery.is_some() || runtime_results.is_some(),
                                session_state: initial_session.state.as_ref(),
                            },
                        )
                        .await
                }
            };
        if let Some((key, value)) = &instrumentation.session_state_patch {
            let mut state = initial_session.state.clone().unwrap_or_default();
            state.insert(key.clone(), value.clone());
            initial_session = initial_session.with_state(Some(state));
        }
        // Prepare only the session trace boundary here, before the delivery is instrumented; turn
        // trace state stays owned by the tool loop (eve: preparing it this early would persist stale
        // principals and a stale start time for deliveries that never start a turn, the park path).
        if let (Some(delivery), Some(harness)) = (&raw_delivery, &instrumentation.harness) {
            // eve omits `turnId` from this call (unlike the tool loop's own `preparePreambleTrace`),
            // so only the session boundary is prepared here; an empty turn id is adam's "no turn"
            // sentinel for `prepare_preamble`, matching `active_turn_id`'s treatment elsewhere.
            harness
                .prepare_preamble(adam_harness::types::PreparePreambleInput {
                    sequence: initial_emission_state.sequence,
                    session_started: initial_emission_state.session_started,
                    turn_id: String::new(),
                })
                .await?;
            harness
                .start_channel_deliveries(adam_harness::types::StartChannelDeliveriesInput {
                    sequence: initial_emission_state.sequence,
                    turn_id: active_turn_id(&initial_emission_state),
                    delivery: delivery.clone(),
                })
                .await?;
        }
        // Definitions and dynamic connection scopes survive across turn steps. Each provider scope
        // closes its lazily initialized clients when the step ends (see `connection_provider`).
        let connection_registry = crate::connection_provider::connection_registry_for_session(
            &bundle,
            &initial_session.session_id,
        );
        // The runtime's resolver-driven lifecycles for this node: the per-event dispatcher the sink
        // routes `observe` through, and the four resolver hooks the harness config takes.
        let lifecycles = Arc::new(adam_runtime::lifecycles::SessionLifecycles::new(
            adam_runtime::lifecycles::SessionLifecyclesInput {
                bundle: bundle.clone(),
                turn_agent: effective_agent.turn_agent.clone(),
                catalog: crate::node_step::default_model_catalog().unwrap_or_else(|| {
                    Arc::new(adam_model::catalog::GatewayModelCatalog::new(None))
                }),
                // The deployed code revision: the compiled-artifact cache key, which folds in the
                // source-graph hash, so a rebuild invalidates session-scoped dynamic resolutions.
                runtime_revision:
                    adam_runtime::loaders::resolve_runtime_compiled_artifacts_versioned_cache_key(
                        &adam_runtime::runtime_session::get_active_runtime_session(),
                        &bundle.compiled_artifacts_source,
                    ),
                abort: input.abort.clone(),
                connection_registry: Some(Arc::new(
                    crate::connection_provider::RuntimeConnectionRegistry(
                        connection_registry.clone(),
                    ),
                )),
                prepared_tool_lowering: crate::node_step::default_prepared_tool_lowering(),
                memory_instrumentation: None,
            },
        ));
        adam_harness::prompt_selection::publish_prompt_view_in(&ctx, &initial_session)?;
        let hook_cancellation = match (
            input.input.as_ref().and_then(|payload| payload.control),
            input.abort.as_ref(),
        ) {
            (Some(TurnStepControl::Clear | TurnStepControl::Compact), _) => {
                HookTurnCancellation::Ineligible
            }
            (None, Some(abort)) => HookTurnCancellation::Active {
                turn_id: active_turn_id(&initial_emission_state),
                abort: abort.clone(),
            },
            (None, None) if !bundle.hook_registry().is_empty() => {
                return Err(SessionError::message(
                    "Authored turn hooks require the owning cancellation signal.",
                ));
            }
            (None, None) => HookTurnCancellation::Ineligible,
        };
        let sink = create_session_event_sink_with_cancellation(
            SessionEventSinkInput {
                adapter: adapter.clone(),
                ctx: ctx.clone(),
                agent_id: effective_agent.turn_agent.id.clone(),
                agent_name: bundle
                    .resolved_agent()
                    .config
                    .as_ref()
                    .map(|config| config.name.clone()),
                hook_registry: Arc::new(bundle.hook_registry().clone()),
                session_writable: deps.session_writable.clone(),
                session_id: initial_session.session_id.clone(),
                is_first_turn: initial_emission_state.sequence == 0,
                extensions: Arc::new(LifecycleEventSinkExtensions {
                    lifecycles: lifecycles.clone(),
                    inner: match &instrumentation.extensions {
                        None => deps.extensions.clone(),
                        Some(extensions) => Arc::new(ChainedEventSinkExtensions {
                            first: extensions.clone(),
                            second: deps.extensions.clone(),
                        }),
                    },
                }),
            },
            hook_cancellation,
        );

        // Run the adapter's deliver hook for each queued payload and coalesce the resulting step
        // inputs; runtime results ride the same input.
        let previous_adapter_state = match (&delivery, is_harness_between_turns(&initial_session)) {
            (Some(_), false) => Some(sink.adapter_ctx.state_snapshot()),
            (Some(_), true) if foreign_active_delivery => Some(sink.adapter_ctx.state_snapshot()),
            _ => None,
        };
        let mut resolved: Option<StepInput> = None;
        if let Some(delivery) = &delivery {
            delivery
                .validate_original_delivery_auth()
                .map_err(SessionError::message)?;
            let mut results: Vec<StepInput> = Vec::new();
            let mut consumed_content = Vec::new();
            for (payload_index, payload) in delivery.payloads.iter().enumerate() {
                // `payload.state` (`ChannelRespondOptions.state` / `ChannelSendOptions.state` reaching
                // an already-running session) is the channel's to consume: eve's turn step hands the
                // payload straight to the adapter's `deliver` hook, and only a *new* session shallow-
                // merges the patch onto the adapter (`ChannelAddress::deliver`). The hook must see the
                // live state untouched — Teams merges `pendingApprovalCards` with the existing entries
                // winning — so no generic merge runs here; an adapter without a hook drops the patch.
                let original = delivery
                    .original_delivery_auth
                    .as_ref()
                    .map(|entries| &entries[payload_index]);
                let delivered_auth = match original {
                    Some(original) => original
                        .auth
                        .clone()
                        .unwrap_or_else(|| previous_auth.clone().flatten()),
                    None => delivery
                        .auth
                        .clone()
                        .unwrap_or_else(|| ctx.lock().get(&AUTH_KEY).cloned().flatten()),
                };
                let response_source = original
                    .and_then(|entry| entry.source_delivery_id.clone())
                    .or_else(|| {
                        delivery
                            .delivery_metadata
                            .iter()
                            .flatten()
                            .find(|entry| entry.payload_index == payload_index as u64)
                            .map(|entry| format!("channel:{}", entry.metadata.delivery_id))
                            .or_else(|| {
                                payload
                                    .approval_response_source_id
                                    .as_ref()
                                    .map(|source| format!("queue:{source}"))
                            })
                    });
                if foreign_active_delivery {
                    ctx.lock().set(&AUTH_KEY, delivered_auth.clone());
                }
                let projected = if adapter.behavior.has_deliver() {
                    scoped(
                        ctx.clone(),
                        adapter
                            .behavior
                            .deliver_with_source_indices(payload, &sink.adapter_ctx),
                    )
                    .await
                    .map_err(SessionError::from_box)?
                } else {
                    adam_channel::adapter::AdapterDelivery {
                        input: default_deliver_result(payload),
                        source_indices: Some(
                            adam_channel::adapter::DeliveryInputIndices::identity(payload),
                        ),
                    }
                };
                let source_indices = projected.source_indices;
                let outcome = projected.input;
                if outcome.is_none()
                    && let (Some(capture), Some(origin)) = (
                        adam_harness::usage_handoff::current_session_delivery_sink(),
                        input.input.as_ref().and_then(|input| {
                            input
                                .delivery_origins
                                .iter()
                                .find(|origin| origin.selected_index == payload_index)
                        }),
                    )
                {
                    capture.record_skipped_delivery(&origin.event_id, origin.payload_index)?;
                }

                if foreign_active_delivery {
                    ctx.lock().set(&AUTH_KEY, previous_auth.clone().flatten());
                }
                if let Some(mut result) = outcome {
                    for message in result.history.as_deref().unwrap_or_default() {
                        adam_protocol::validate_session_history(std::slice::from_ref(message))
                            .map_err(|error| SessionError::message(error.to_string()))?;
                    }
                    // Adapter/serialized selectors cannot choose a native carrier.
                    result.session_delivery_carriers = None;
                    let native_origin = input.input.as_ref().and_then(|input| {
                        input
                            .delivery_origins
                            .iter()
                            .find(|origin| origin.selected_index == payload_index)
                    });
                    validate_native_delivery_indices(
                        &result,
                        payload,
                        &source_indices,
                        native_origin,
                    )?;

                    // Adapter output cannot choose the authenticated responder attribution.
                    result.attributed_input_responses =
                        result.input_responses.take().map(|responses| {
                            responses
                                .into_iter()
                                .map(|response| adam_protocol::AttributedInputResponse {
                                    auth: delivered_auth.clone(),
                                    source_delivery_id: response_source.clone(),
                                    response,
                                })
                                .collect()
                        });
                    // Adapter output cannot manufacture acknowledgement credit. Match only the
                    // exact structured answer retained beside this native turn input.
                    result.native_approval_receipts = result
                        .attributed_input_responses
                        .iter()
                        .flatten()
                        .filter_map(|entry| {
                            let evidence = input
                                .input
                                .as_ref()
                                .map(|input| input.receipt_evidence.as_slice())
                                .unwrap_or_default();
                            let receipt = super::delivery_receipts::receipt_for_response(
                                evidence,
                                &initial_session.session_id,
                                payload.approval_response_source_id.as_deref(),
                                &entry.response,
                            )?;
                            adam_protocol::NativeApprovalReceipt::for_admitted_response(
                                receipt,
                                &initial_session.session_id,
                                entry.auth.clone(),
                                entry.source_delivery_id.clone(),
                                entry.response.clone(),
                            )
                        })
                        .collect();
                    adam_channel::input_text::bind_delivered_input_text(
                        payload,
                        &mut result,
                        delivered_auth.clone(),
                        response_source.clone(),
                    );
                    if let Some(origin) = input.input.as_ref().and_then(|input| {
                        input
                            .delivery_origins
                            .iter()
                            .find(|origin| origin.selected_index == payload_index)
                    }) {
                        bind_native_delivery_carriers(
                            &mut result,
                            payload,
                            &source_indices,
                            origin,
                        );
                    }
                    if foreign_active_delivery {
                        // A responder's button answer cannot steer through adapter-added text.
                        result.message = None;
                        result.message_auth = None;
                        result.input_text = None;
                        result.message_source_delivery_id = None;
                        if let Some(carriers) = result.session_delivery_carriers.as_mut() {
                            carriers.message = None;
                        }
                        result.context = None;
                        result.history = None;
                        result.client_context = None;
                        result.output_schema = None;
                    }
                    if let Some(origin) = native_origin {
                        consumed_content.push(
                            adam_harness::usage_handoff::SessionDeliveryContent {
                                source_event_id: origin.event_id.clone(),
                                payload_index: origin.payload_index,
                                parts: result
                                    .message
                                    .as_ref()
                                    .map(adam_protocol::project_user_content_parts)
                                    .unwrap_or_default(),
                                history: result.history.clone(),
                            },
                        );
                    }
                    // `getBackgroundTaskDelivery(delivery)`: a task-owned delivery stamps its
                    // messages with the `execution.background_task` framework kind.
                    results.push(
                        if adam_tasks::delivery_context::background_task_delivery_id(delivery)
                            .is_some()
                        {
                            adam_tasks::delivery_context::mark_background_task_step_input(result)
                        } else {
                            result
                        },
                    );
                }
            }
            if let Some(capture) = adam_harness::usage_handoff::current_session_delivery_sink() {
                capture.consume_deliveries(&consumed_content).await?;
            }
            resolved = results
                .into_iter()
                .reduce(|left, right| coalesce_turn_inputs(&left, &right));
        }

        let ignored_active_delivery =
            delivery.is_some() && resolved.is_none() && !is_harness_between_turns(&initial_session);
        {
            let mut guard = ctx.lock();
            if ignored_active_delivery || foreign_active_delivery {
                // The adapter sees the responder, while execution and the reply destination
                // remain bound to the person who owns the turn.
                match previous_auth.clone() {
                    None => {
                        guard.delete(&AUTH_KEY);
                    }
                    Some(auth) => {
                        guard.set(&AUTH_KEY, auth);
                    }
                }
                if let Some(state) = previous_adapter_state {
                    *sink.adapter_ctx.state.lock() = state;
                }
            }
            if !ignored_active_delivery && let Some(raw_delivery) = &raw_delivery {
                retain_native_delivery_ids(&mut guard, raw_delivery, &initial_emission_state);
            }
            if raw_delivery.is_some() {
                let state = sink.adapter_ctx.state_snapshot();
                set_channel_context(&mut guard, adapter.with_state(state));
            }
        }

        if let Some(runtime_results) = &runtime_results {
            let mut next = resolved.unwrap_or_default();
            next.runtime_action_results = Some(runtime_results.results.clone());
            resolved = Some(next);
        }

        // A task wake carries its cohort's `[Task state]` as delivery context and selects the
        // pending/settled delivery policy (`resolveTaskDeliveryContext`).
        let mut task_root_turn_id: Option<String> = None;
        if let (Some(next), Some(task_delivery_id)) =
            (resolved.as_mut(), &background_task_delivery_id)
            && let Some(task_context) = resolve_task_delivery_context(
                initial_session.state.as_ref(),
                task_delivery_id,
                task_delivery_policy,
            )
            .map_err(|error| SessionError::message(error.to_string()))?
        {
            task_root_turn_id = Some(task_context.root_turn_id.clone());
            ctx.lock().set(
                &TURN_TASK_DELIVERY_KEY,
                match task_context.phase {
                    CohortPhase::Pending => TaskDeliveryPhase::Pending,
                    CohortPhase::Settled => TaskDeliveryPhase::Settled,
                },
            );
            next.context
                .get_or_insert_with(Vec::new)
                .push(task_context.context);
        }
        // Tasks this turn has launched keep the launch-acknowledgement policy
        // (`resolveInitiatingTaskContext`).
        {
            let mut guard = ctx.lock();
            // `activityCohort.updateActivityRootForDelivery`: the cohort this turn reports under.
            crate::activity_cohort::update_activity_root_for_delivery(
                &mut guard,
                &active_turn_id(&initial_emission_state),
                if ignored_active_delivery || foreign_active_delivery {
                    None
                } else {
                    raw_delivery.as_ref()
                },
                initial_session.state.as_ref(),
                task_root_turn_id.as_deref(),
            );
            if matches!(
                guard.get(&TURN_TASK_DELIVERY_KEY).copied(),
                Some(TaskDeliveryPhase::None | TaskDeliveryPhase::Initiating)
            ) && resolve_initiating_task_context(
                initial_session.state.as_ref(),
                &active_turn_id(&initial_emission_state),
            )
            .map_err(|error| SessionError::message(error.to_string()))?
            .is_some()
            {
                guard.set(&TURN_TASK_DELIVERY_KEY, TaskDeliveryPhase::Initiating);
            }
        }

        // A delivery the adapter fully consumed while the session is parked never starts a turn.
        if delivery.is_some() && resolved.is_none() && is_harness_between_turns(&initial_session) {
            let aliased = {
                let guard = ctx.lock();
                reconcile_session_continuation_token(&*guard, &initial_session)
            };
            let next_state = if aliased == initial_session {
                input.session_state.clone()
            } else {
                create_durable_session_state(&aliased)
            };
            let serialized = serialize_context(&ctx.lock())?;
            return Ok(DurableStepResult {
                action: DurableStepAction::Park {
                    pending: derive_pending_state(&aliased),
                    settled: None,
                },
                fields: DurableStepResultFields {
                    workflow_agents: Default::default(),
                    background_task_context: None,
                    background_task_state: None,
                    background_tasks: None,
                    serialized_context: serialized,
                    session_state: next_state,
                },
            });
        }

        {
            let mut guard = ctx.lock();
            let static_model = match &effective_agent.turn_agent.model {
                adam_runtime::bootstrap::RuntimeTurnAgentModel::Static(model) => {
                    Some(adam_context::keys::RuntimeModelReference {
                        model: model.clone(),
                        reasoning: effective_agent.turn_agent.reasoning,
                    })
                }
                _ => None,
            };
            // Set before the runtime-revision refresh below, as eve does: session-scoped resolvers
            // read the effective model.
            guard.set_virtual_context(&STATIC_MODEL_REFERENCE_KEY, static_model);
            // Framework tools (`connection_search`, wrapped connection tools) and `ctx.get_token` /
            // `ctx.require_auth` reach the connections tier through `ConnectionProvider`, which runs
            // inside the step's context scope: that scope clears every virtual value first, so an
            // install here would be gone before the first model call.
            // The origin interactive sign-in callbacks are minted against (`CallbackBaseUrlKey` from
            // `resolveWorkflowCallbackBaseUrl(getWorkflowMetadata().url)` in eve's turn step).
            // Without it every `start_authorization` fails closed with "no authorization callback
            // URL could be minted".
            if let Some(base_url) = crate::workflow_callback_url::callback_base_url() {
                guard.set(
                    &adam_harness::authorization::CALLBACK_BASE_URL_KEY,
                    base_url,
                );
            }
        }

        // Session-scoped dynamic tools and subagents follow the deployed code revision (eve's
        // `refreshDynamicSession{Subagents,Tools}ForRuntimeRevision`): a fresh session records the
        // revision its first resolution counts against; a resumed one re-resolves when the
        // deployment changed, and turn-scoped tool callbacks a fresh process lost are re-registered.
        let runtime_identity =
            crate::node_step::build_runtime_identity(&bundle.node, &effective_agent.turn_agent);
        if !initial_emission_state.session_started {
            lifecycles.seed_runtime_revision(&ctx);
        } else {
            let messages = history.initial().messages.clone();
            let refresh_event = adam_protocol::SessionStartedData {
                invocation: None,
                runtime: Some(runtime_identity.clone()),
                trace: None,
            };
            scoped(
                ctx.clone(),
                lifecycles.refresh_for_runtime_revision(&ctx, &refresh_event, &messages),
            )
            .await
            .map_err(SessionError::from_box)?;
            // Only the active parked turn owns callbacks to restore. Between turns, the next
            // turn.started event must establish its context before authored resolvers run.
            if !is_harness_between_turns(&initial_session) {
                let turn_started =
                    adam_protocol::StreamEventBody::TurnStarted(adam_protocol::TurnStartedData {
                        sequence: initial_emission_state.sequence,
                        turn_id: active_turn_id(&initial_emission_state),
                        trace: None,
                    });
                scoped(
                    ctx.clone(),
                    lifecycles.rebind_turn_dynamic_tool_callbacks(&ctx, &turn_started, &messages),
                )
                .await
                .map_err(SessionError::from_box)?;
            }
        }

        let model_resolver = model_resolver_from_context(&*ctx.lock())?;
        let control = input.input.as_ref().and_then(|input| input.control);
        let history_projector = history.projector();
        let harness = create_execution_node_step(CreateExecutionNodeStepInput {
            session_usage_limit: effective_agent.session_usage_limit.clone(),
            approval_wait_message_policy: deps.approval_wait_message_policy,
            input_text_policy: input_text_policy_from_context(&*ctx.lock()),
            steering: input.steering.clone(),
            abort: input.abort.clone(),
            capabilities,
            clear_only: control == Some(TurnStepControl::Clear),
            compact_only: control == Some(TurnStepControl::Compact),
            handle_event: Some(sink.handle_event.clone()),
            history_projector: Some(history_projector),
            history_view: Some(history.initial().clone()),
            instrumentation: instrumentation.harness.clone(),
            mode,
            model_resolver,
            model_resolution_scope: adam_runtime::model::RuntimeModelResolutionScope {
                module_map: bundle.module_map.clone(),
                node_id: bundle.node_id.clone(),
            },
            node: bundle.node.clone(),
            turn_agent: effective_agent.turn_agent.clone(),
            tasks_enabled: None,
            lifecycles: Some(lifecycles.clone()),
        })
        .with_provider_call_ids(provider_call_ids);

        // `runStep`: the harness step runs inside the framework context scope, so the session
        // provider has published `eve.session` before any tool executes.
        let harness = Arc::new(harness);
        let agent_output_schema = effective_agent.turn_agent.output_schema.clone();
        let emit = sink.handle_event.clone();
        let history_view = history.initial().clone();
        // The checkpoint of the last model call that committed inside the batch: cancellation
        // commits it rather than discarding the work it already did.
        let completed_model_call: Arc<parking_lot::Mutex<Option<CompletedModelCallCheckpoint>>> =
            Arc::new(parking_lot::Mutex::new(None));
        let authorization_reports: Arc<
            parking_lot::Mutex<Vec<Arc<adam_harness::authorization::CompletionReport>>>,
        > = Arc::default();
        // Entry cancellation uses the same durable cancellation conversion as a cancelled batch.
        // It must settle before park-resume stages without escaping as a failed native attempt.
        let outcome = if let Err(error) = throw_if_turn_aborted(input.abort.as_ref()) {
            Err(SessionError::from(error))
        } else {
            let resolved_for_batch = resolved.clone();
            run_model_call_batch(
            input.steering.as_ref(),
            resolved.clone(),
            initial_session.clone(),
            deps.model_calls_per_step,
            |batch| {
                let harness = harness.clone();
                let ctx = ctx.clone();
                let agent_output_schema = agent_output_schema.clone();
                let resolved_for_batch = resolved_for_batch.clone();
                let completed_auths = completed_auths.clone();
                let emit = emit.clone();
                let history_view = history_view.clone();
                let completed_model_call = completed_model_call.clone();
                let authorization_reports = authorization_reports.clone();
                let background_tool_execution_provider = background_tool_execution_provider.clone();
                let channel_engine = deps.tool_channel_engine.clone();
                let channel_bundle = bundle.clone();
                let channel_session = initial_session.session_id.clone();
                let channel_turn = active_turn_id(&initial_emission_state);

                let refresh_turn_agent = effective_agent.turn_agent.clone();
                let refresh_threshold = effective_agent.threshold_percent;
                let preamble_projector = history.projector();
                let preamble_identity = runtime_identity.clone();
                let resume_connections = lifecycles.connections().clone();
                async move {
                    let session = if batch.first_call {
                        resolve_effective_output_schema(
                            agent_output_schema.as_ref(),
                            resolved_for_batch.as_ref(),
                            mode,
                            &batch.session,
                        )
                    } else {
                        batch.session
                    };
                    let resume_auths = batch.first_call && !completed_auths.is_empty();
                    let resume_ctx = ctx.clone();
                    let resume_emit = emit.clone();
                    let resume_abort = input.abort.clone();
                    let resume_static_model = resume_ctx
                        .lock()
                        .get(&STATIC_MODEL_REFERENCE_KEY)
                        .cloned()
                        .flatten();
                    let step_input = batch.step_input;
                    let harness_for_step = harness.clone();
                    let scripted_step = deps.harness_step.clone();
                    let scripted_emit = emit.clone();
                    let scripted_history = history_view.clone();
                    let completion_workflow = workflow_ctx.clone();
                    let report_sink = authorization_reports.clone();
                    let result: SessionResult<StepResult> = scoped(
                        ctx.clone(),
                        adam_runtime::lifecycles::run_step::run_harness_step(
                            ctx.clone(),
                            session,
                            // eve's `frameworkProviders` order: session, connection, sandbox,
                            // then the background tool-execution scope. `SkillsProvider` has no
                            // eve counterpart (eve reads `resolvedAgent.skills` straight off the
                            // bundle inline in `load_skill`'s execute function); it runs after
                            // sandbox since it only needs the bundle already on context.
                            &[
                                &crate::connection_provider::ConnectionProvider,
                                &crate::sandbox_provider::SandboxProvider,
                                &crate::skills_provider::SkillsProvider,
                                &background_tool_execution_provider,
                            ],
                            move |session| {
                                Box::pin(async move {
                                    // Providers clear temporary context before entering this callback.
                                    // Bind the actual turn capability after that reset and delivery
                                    // projection, just before executing this native harness scope.
                                    if let Some(engine) = channel_engine {
                                        let captured = crate::tools::channel_to::capture(
                                            &resume_ctx.lock(), &channel_session, &channel_turn, "",
                                        ).map_err(adam_channel::BoxError::from)?;
                                        let channel = crate::tools::channel_to::native_context(
                                            engine, channel_bundle, captured,
                                            resume_abort.clone().unwrap_or_default(),
                                        )?;
                                        resume_ctx.lock().set_virtual_context(
                                            &adam_context::keys::TOOL_CHANNEL_KEY, channel,
                                        );
                                    }
                                    crate::inline_completion::install_inline_completion_journal(
                                        &resume_ctx,
                                        &completion_workflow,
                                    );
                                    adam_connections::scoped_authorization::install_signin_scope(&mut resume_ctx.lock());
                                    // The authorization-resume preamble runs inside the provider
                                    // scope (eve's `runBackgroundStep`), so memory recall and
                                    // resolvers see `eve.session`.
                                    // The provider scope cleared every virtual value; eve re-sets
                                    // the static model inside `runBackgroundStep` for the same
                                    // reason.
                                    resume_ctx.lock().set_virtual_context(
                                        &STATIC_MODEL_REFERENCE_KEY,
                                        resume_static_model,
                                    );
                                    // Restore the exact captured resources before approval work.
                                    if let Err(error) = resume_connections.rehydrate(&resume_ctx).await {
                                        if error.downcast_ref::<adam_harness::HarnessError>()
                                            .is_some_and(adam_harness::HarnessError::is_dynamic_connection_resolution)
                                        {
                                            let state = adam_harness::emission_state::get_harness_emission_state(session.state.as_ref());
                                            return adam_harness::tool_loop::recover_dynamic_connection_resolution(
                                                adam_harness::HarnessError::from_box(error), Some(&resume_emit), &state, session,
                                                resume_abort.as_ref(), step_input.as_ref(),
                                            ).await.map_err(adam_channel::BoxError::from);
                                        }
                                        return Err(error);
                                    }
                                    let session = if resume_auths {
                                        resume_authorization_turn(ResumeAuthorizationTurn {
                                            workflow: &completion_workflow,
                                            ctx: &resume_ctx,
                                            emit: &resume_emit,
                                            completed_auths: &completed_auths,
                                            projector: &preamble_projector,
                                            runtime_identity: &preamble_identity,
                                            step_input: step_input.as_ref(),
                                            session,
                                        })
                                        .await
                                        .map_err(adam_channel::BoxError::from)?
                                    } else {
                                        session
                                    };
                                    // eve's `refreshSessionFromTurnAgent({ session:
                                    // lifecycleSession, turnAgent })`: a resumed session runs
                                    // under the current deployment's system prompt, tools and
                                    // compaction thresholds, not the ones it was created with.
                                    let session = crate::session::refresh_session_from_turn_agent(
                                        &session,
                                        &refresh_turn_agent,
                                        refresh_threshold,
                                    )
                                    .map_err(adam_channel::BoxError::from)?;
                                    let _completion_owner = adam_harness::authorization::completion_report_owner();
                                    let completion_report = adam_harness::authorization::current_completion_report();
                                    if let Some(report) = &completion_report { report_sink.lock().push(report.clone()); }
                                    let result = match scripted_step {
                                        Some(scripted) => {
                                            scripted(HarnessStepCall {
                                                session,
                                                input: step_input,
                                                handle_event: scripted_emit,
                                                history_view: scripted_history,
                                            })
                                            .await
                                        }
                                        None => Box::pin(harness_for_step.run_step(session, step_input))
                                            .await.map_err(adam_channel::BoxError::from),
                                    };
                                    adam_harness::authorization::check_unhandled_completion_report(completion_report.as_ref())
                                        .map_err(adam_channel::BoxError::from)?;
                                    result
                                })
                            },
                        ),
                    )
                    .await
                    .map_err(SessionError::from_box);
                    let mut result = result?;
                    result.session = result.session.with_state(adam_harness::authorization::fold_completion_reports(
                        &result.session.session_id,result.session.state.as_ref(),&authorization_reports.lock(),
                    )?);
                    // The waiting boundary may reach the client before this step returns; its
                    // settled result wins over a cancellation of that completed turn.
                    if result.settled_turn.is_none() {
                        throw_if_turn_aborted(input.abort.as_ref())?;
                    }
                    *completed_model_call.lock() = Some(CompletedModelCallCheckpoint {
                        result: result.clone(),
                        serialized_context: serialize_context(&ctx.lock())?,
                    });
                    adam_harness::applied_session::checkpoint_usage(&ctx, &result.session);
                    Ok(result)
                }
            },
        )
        .await
        };

        instrumentation.finish();
        let step_result = match outcome {
            Ok(result) => result,
            Err(error) => {
                // The native dead sink owns this failure even if its caller cancelled meanwhile.
                // Its usage-only handoff and fresh writer retry cannot be replaced by rollback.
                if adam_harness::session_stream_write_error::find_session_stream_write_error(&error)
                    .is_some()
                {
                    return Err(error);
                }
                // A trusted cleanup failure must never become cancellation rollback of effects.
                if error.is_boundary_hook() {
                    return Err(error);
                }
                let cancelled = error.is_turn_cancellation()
                    || input
                        .abort
                        .as_ref()
                        .is_some_and(|abort| abort.is_cancelled());
                if !cancelled && !super::turn_step_progress::active() {
                    return Err(error);
                }
                let checkpoint = completed_model_call.lock().clone();
                let mut cancelled_result = create_cancelled_model_call_batch_result(
                    &input.serialized_context,
                    checkpoint.as_ref(),
                    &ctx,
                    &initial_session,
                    resolved.as_ref(),
                )
                .await?;
                for state in std::iter::once(&mut cancelled_result.fields.session_state)
                    .chain(cancelled_result.fields.background_task_state.iter_mut())
                {
                    state.snapshot.session.state =
                        adam_harness::authorization::fold_completion_reports(
                            &state.session_id,
                            state.snapshot.session.state.as_ref(),
                            &authorization_reports.lock(),
                        )?;
                }
                if !cancelled {
                    super::turn_step_progress::retain(cancelled_result);
                    return Err(error);
                }
                return Ok(cancelled_result);
            }
        };

        let aliased = {
            let guard = ctx.lock();
            reconcile_session_continuation_token(&*guard, &step_result.session)
        };
        let aliased = match &deps.held_request_admission {
            Some(recorder) => recorder.fold(&aliased)?,
            None => aliased,
        };
        let next_serialized_context = serialize_context(&ctx.lock())?;
        let step_result = step_result.with_session(aliased);
        let mut durable = resolve_session_step_result_for_turn(
            &step_result,
            next_serialized_context,
            mode,
            &input.serialized_context,
            Some(&active_turn_id(&initial_emission_state)),
            control.is_none(),
        )?;
        // `resolveWorkflowAgentMetadata(ctx)`: eve resolves the callable-agent snapshot from the
        // live step context when it dispatches the coordination batch. The owner dispatches after
        // this step returns, so the snapshot rides out with the durable result.
        durable.fields.workflow_agents =
            crate::tools::workflow::agent_metadata::resolve_workflow_agent_metadata(&ctx.lock());
        if matches!(durable.action, DurableStepAction::Done { .. }) {
            sink.close().await?;
        }
        Ok(durable)
    })
}

async fn emit_actor_scope_rejection(
    input: &TurnStepInput,
    deps: &TurnStepDependencies,
    delivery: &adam_protocol::DeliverHookPayload,
) -> SessionResult<()> {
    let delivery_ids: Vec<String> = delivery
        .delivery_metadata
        .iter()
        .flatten()
        .map(|metadata| metadata.metadata.delivery_id.clone())
        .collect();
    let rejection = adam_protocol::StreamEventBody::DeliveryRejected(
        adam_protocol::message::DeliveryRejectedData {
            delivery_ids: delivery_ids.clone(),
            reason: "actor_scope_conflict".into(),
            turn_id: input.session_state.emission_state.turn_id.clone(),
        },
    );
    let stamped = adam_protocol::stamp_message_stream_event(rejection, Some(&delivery_ids));
    deps.session_writable
        .write(adam_protocol::encode_message_stream_event(&stamped))
        .await
        .map(|_| ())
        .map_err(|error| SessionError::message(error.to_string()))
}

struct ResumeAuthorizationTurn<'a> {
    workflow: &'a adam_workflow::WorkflowCtx,
    ctx: &'a adam_context::SharedContext,
    emit: &'a adam_harness::types::HarnessEmitFn,
    completed_auths: &'a [crate::authorization_callback_match::MatchedAuthorizationCallback],
    projector: &'a adam_harness::history_view::HistoryViewProjector,
    runtime_identity: &'a adam_protocol::RuntimeIdentity,
    step_input: Option<&'a StepInput>,
    session: HarnessSession,
}

/// Announces matched callbacks on the actual execution owner. A current held sign-in keeps
/// its original turn; an older completed checkpoint opens the normal next-turn preamble.
/// That preamble still supplies current/deferred input to instruction and memory recall,
/// and commits their results before the retained call resumes.
async fn resume_authorization_turn(
    input: ResumeAuthorizationTurn<'_>,
) -> SessionResult<HarnessSession> {
    let ResumeAuthorizationTurn {
        workflow,
        ctx,
        emit,
        completed_auths,
        projector,
        runtime_identity,
        step_input,
        mut session,
    } = input;
    let mut emission_state =
        adam_harness::emission_state::get_harness_emission_state(session.state.as_ref());
    // Candidate callbacks must restore the parked approval before the normal harness
    // opens a new turn and clears its original step tool metadata.
    if is_harness_between_turns(&session)
        && completed_auths
            .iter()
            .any(|matched| matched.challenge.candidate_id.is_none())
    {
        let (turn_input, _) = adam_harness::pending_input_batches::consume_deferred_step_input(
            &session,
            step_input.cloned(),
            false,
        );
        let turn_input = adam_harness::messages::create_turn_input_messages(turn_input.as_ref());
        {
            let mut guard = ctx.lock();
            adam_context::lifecycles::prepare_dynamic_instruction_preamble(
                &mut guard,
                projector(&session.history, session.state.as_ref()),
            );
            let memory_projector = projector.clone();
            adam_context::lifecycles::prepare_memory_preamble(
                &mut guard,
                adam_context::keys::PreparedMemoryPreamble {
                    projector: Some(Arc::new(
                        move |input: &adam_context::keys::HistoryViewProjectionInput| {
                            memory_projector(&input.messages, input.state.as_ref())
                        },
                    )),
                    history: session.history.to_vec(),
                    input: turn_input.clone(),
                    state: session.state.clone(),
                },
            );
        }
        let mut preamble_messages = session.history.clone();
        preamble_messages.extend(turn_input);
        let preamble = adam_harness::emission::emit_turn_preamble(
            emit,
            &Default::default(),
            &emission_state,
            projector(&preamble_messages, session.state.as_ref()),
            Some(runtime_identity),
            None,
        )
        .await;
        let (instruction_messages, memory_commit) = {
            let mut guard = ctx.lock();
            (
                adam_context::lifecycles::drain_dynamic_instruction_user_messages(&mut guard),
                adam_context::lifecycles::drain_memory_commit(&mut guard),
            )
        };
        let mut next_history = session.history.clone();
        if let Some(commit) = &memory_commit {
            next_history.extend(commit.recalled_messages.iter().cloned());
        }
        next_history.extend(instruction_messages);
        let next_state = match &memory_commit {
            Some(commit) => Some(commit.state.clone()),
            None => session.state.clone(),
        };
        session = session
            .with_history(adam_harness::messages::validate_harness_model_messages(
                next_history,
            )?)
            .with_state(next_state);
        emission_state = preamble?;
        session =
            adam_harness::emission_state::set_harness_emission_state(&session, &emission_state);
    }
    let publisher = crate::inline_completion::authorization::AuthorizationPublisher::new(
        crate::inline_completion::CompletionLog::for_workflow(workflow),
        session.clone(),
        adam_harness::pending_input_batches::PendingInputBatchEvent {
            sequence: emission_state.sequence,
            step_index: emission_state.step_index,
            turn_id: emission_state.turn_id.clone(),
        },
    );
    crate::authorization_callback_match::install_authorization_completions(
        &mut ctx.lock(),
        emit,
        completed_auths,
        &emission_state,
        publisher,
    );
    Ok(session)
}

/// Rehydrates the durable checkpoint against the effective turn agent.
fn hydrate(
    durable: &crate::durable_session_store::DurableSession,
    effective_agent: &crate::effective_agent_config::EffectiveAgentRuntime,
) -> SessionResult<HarnessSession> {
    crate::session::hydrate_durable_session(
        durable,
        &effective_agent.turn_agent,
        effective_agent.threshold_percent,
    )
}

/// The active turn id of one emission state, for callers that need it without hydrating the
/// session (`harness/active-turn-id.ts`).
pub fn step_turn_id(state: &adam_context::emission_state::HarnessEmissionState) -> String {
    active_turn_id(state)
}

/// Runs two installed extension sets in order: the host's instrumentation first, then whatever
/// the session's own dependencies carried.
struct ChainedEventSinkExtensions {
    first: Arc<dyn SessionEventSinkExtensions>,
    second: Arc<dyn SessionEventSinkExtensions>,
}

impl SessionEventSinkExtensions for ChainedEventSinkExtensions {
    fn observe<'a>(
        &'a self,
        ctx: &'a adam_context::SharedContext,
        event: &'a adam_protocol::StreamEvent,
        messages: Option<&'a [adam_protocol::ModelMessage]>,
    ) -> adam_definitions::BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            self.first.observe(ctx, event, messages).await?;
            self.second.observe(ctx, event, messages).await
        })
    }
}

/// Routes the event sink's `observe` hook to the runtime's resolver lifecycles, then on to
/// whatever the host installed (instrumentation, the activity collector).
struct LifecycleEventSinkExtensions {
    lifecycles: Arc<adam_runtime::lifecycles::SessionLifecycles>,
    inner: Arc<dyn SessionEventSinkExtensions>,
}

impl SessionEventSinkExtensions for LifecycleEventSinkExtensions {
    fn observe<'a>(
        &'a self,
        ctx: &'a adam_context::SharedContext,
        event: &'a adam_protocol::StreamEvent,
        messages: Option<&'a [adam_protocol::ModelMessage]>,
    ) -> adam_definitions::BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            self.lifecycles
                .observe(ctx, &event.body, messages)
                .await
                .map_err(SessionError::from_box)?;
            // Host observers (instrumentation, the activity collector) are best-effort:
            // eve's `observeSessionActivity` is fire-and-forget, so their failures never fail
            // the turn the way a lifecycle dispatch failure above does.
            if let Err(error) = self.inner.observe(ctx, event, messages).await {
                tracing::warn!(%error, "session event observer failed");
            }
            Ok(())
        })
    }
}
