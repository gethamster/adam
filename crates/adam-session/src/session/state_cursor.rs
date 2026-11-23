//! The one mutable serialized-context / session-state pair owned by a session workflow
//! (`execution/session/state-cursor.ts`).
//!
//! Steps return transitions; the cursor adopts them and claims any continuation address a step
//! introduced, so every hook the session answers to is registered before the next step runs.

use adam_protocol::JsonObject;
use adam_workflow::RunWritable;

use crate::child_session_runtime::{ChildSessionRuntime, SessionStateTransition};
use crate::durable_session_store::DurableSessionState;
use crate::error::SessionResult;
use crate::session::hook_tokens::session_hook_tokens;
use crate::session_inbox::SessionInbox;

/// Owns the live `(serializedContext, sessionState)` pair of one session.
pub struct SessionStateCursor {
    inbox: SessionInbox,
    session_writable: RunWritable,
    serialized_context: JsonObject,
    session_state: DurableSessionState,
}

impl SessionStateCursor {
    pub fn new(
        inbox: SessionInbox,
        session_writable: RunWritable,
        serialized_context: JsonObject,
        session_state: DurableSessionState,
    ) -> Self {
        SessionStateCursor {
            inbox,
            session_writable,
            serialized_context,
            session_state,
        }
    }

    pub fn serialized_context(&self) -> &JsonObject {
        &self.serialized_context
    }

    pub fn session_state(&self) -> &DurableSessionState {
        &self.session_state
    }

    /// Finishes only this routing source's accepted answer. The completed source is verified
    /// inside its own sibling step; publication never invokes the answer transport again.
    pub(crate) async fn publish_completed_relay_answers(
        &mut self,
        source: crate::child_session_runtime::CompletedRelaySource,
    ) -> SessionResult<()> {
        let Some(step_id) = source.step_id else {
            return Ok(());
        };
        let Some(value) = source
            .output
            .get("relayRouting")
            .filter(|value| !value.is_null())
        else {
            return Ok(());
        };
        let routing: crate::child_session_runtime::NativeRelayRouting =
            serde_json::from_value(value.clone())?;
        if routing.answers.is_empty() {
            return Ok(());
        }
        let source = adam_workflow::store::SessionCompletedSource {
            step_id,
            input: source.input,
            output: source.output,
        };
        let input = serde_json::json!({"source":source,"serializedContext":self.serialized_context,"sessionState":self.session_state});
        let writable = self.session_writable.clone();
        let recorded=self.workflow_ctx().step("publishRelayedAnswers",input,move|step,input|{
            let writable=writable.clone();
            async move {
                let result=async {
                    // An interrupted attempt may have invoked an authored callback. Its unknown
                    // ACK cannot authorize callback/effect replay, even after a physical rollback.
                    if step.attempt!=1{return Err(super::delivery_state::invalid());}
                    let source:adam_workflow::store::SessionCompletedSource=serde_json::from_value(input["source"].clone())?;
                    let routing=super::delivery_settlement::verified_relay_routing(&step,&source).await?;
                    let state:DurableSessionState=serde_json::from_value(input["sessionState"].clone())?;
                    let mut context:JsonObject=serde_json::from_value(input["serializedContext"].clone())?;
                    let Some(routing)=routing else{
                        if super::delivery_publication::enabled(&context){return Err(super::delivery_state::invalid());}
                        return Ok(SessionStateTransition::default());
                    };
                    if state.session_id!=step.run_id || state.emission_state.turn_id!=routing.parent_turn_id{return Err(super::delivery_state::invalid());}
                    let bound=step.bind_writable(&writable)?;
                    bound.write_many(Vec::new()).await?;
                    let mut ids=context.get(adam_context::keys::TURN_DELIVERY_IDS_KEY.name()).cloned().map(serde_json::from_value::<Vec<String>>).transpose()?.unwrap_or_default();
                    for source in routing.answers.iter().flat_map(|answer|&answer.sources){for id in source.delivery_ids(){if !ids.contains(id){ids.push(id.clone());}}}
                    context.insert(adam_context::keys::TURN_DELIVERY_IDS_KEY.name().into(),serde_json::to_value(ids)?);
                    let mut groups=std::collections::BTreeMap::new();
                    for answer in &routing.answers{
                        let request=&answer.request;
                        let source=serde_json::to_string(&("relay",&request.route.child_continuation_token,&request.route.input_source))?;
                        groups.entry((source,request.event.sequence,request.event.step_index,request.event.turn_id.clone())).or_insert_with(Vec::new).push(adam_protocol::InputResolution{
                            request_id:request.request.request_id.clone(),kind:request.request.kind,outcome:adam_protocol::InputResolutionOutcome::Answered,response:Some(answer.response.clone()),
                        });
                    }
                    for ((source,sequence,step_index,turn_id),resolutions) in groups{
                        let published=publish_session_events_with_source(&step,&bound,crate::child_session_runtime::SessionEventPublicationInput{
                            serialized_context:context.clone(),session_state:state.clone(),events:vec![adam_protocol::StreamEventBody::InputResolved(adam_protocol::InputResolvedData{sequence,step_index,turn_id,resolutions})],turn_id:routing.parent_turn_id.clone(),
                        },false,Some(source)).await?;
                        if let Some(next)=published.transition.serialized_context{context=next;}
                    }
                    let receiving_call_open = relay_receiving_call_is_open(&state, &routing)?;
                    if !routing.parent_turn_id.is_empty()&&!routing.remaining.is_empty()&&!routing.has_parent_work&&!routing.cancelled&&!receiving_call_open{
                        let published=publish_session_events_with_source(&step,&bound,crate::child_session_runtime::SessionEventPublicationInput{
                            serialized_context:context.clone(),session_state:state.clone(),events:vec![adam_protocol::create_session_waiting_event(&state.continuation_token)],turn_id:routing.parent_turn_id.clone(),
                        },false,None).await?;
                        if let Some(next)=published.transition.serialized_context{context=next;}
                    }
                    if super::delivery_publication::enabled(&context){super::delivery_settlement::publish_relay_answer_facts(&step,&input,&source,&routing).await?;}
                    bound.write_many(Vec::new()).await?;
                    Ok::<_,crate::error::SessionError>(SessionStateTransition{serialized_context:Some(context),session_state:None})
                }.await;
                // Retain failure as a completed outcome: a cold replay does not re-run hooks,
                // forwarding or a tool after the operation's ACK became unknown.
                Ok(match result {Ok(value)=>serde_json::json!({"ok":value}),Err(error)=>serde_json::json!({"error":crate::child_session_steps::encode_error(&error)})})
            }
        }).await?;
        let transition: SessionStateTransition =
            crate::child_session_steps::decode_envelope(recorded)?;
        self.apply(&transition).await
    }

    /// Reads the current unreported contribution without advancing its notification watermark.
    pub(crate) fn unreported_session_usage(&self) -> adam_protocol::TokenUsage {
        let session = adam_harness::types::HarnessSession {
            state: self.session_state.session_state().cloned(),
            ..Default::default()
        };
        adam_harness::turn_tag_state::take_session_usage_delta(&session).0
    }

    /// Advances only the notification watermark, without claiming hooks or adding operations.
    pub(crate) fn take_session_usage_delta(&mut self) -> adam_protocol::TokenUsage {
        let session = adam_harness::types::HarnessSession {
            state: self.session_state.session_state().cloned(),
            ..Default::default()
        };
        let (usage, reported) = adam_harness::turn_tag_state::take_session_usage_delta(&session);
        self.session_state.snapshot.session.state = reported.state;
        usage
    }

    /// Consumes the journaled terminal sandbox checkpoint without re-claiming disposed inboxes.
    pub(crate) fn apply_terminal_sandbox_checkpoint(
        &mut self,
        state: DurableSessionState,
    ) -> SessionResult<()> {
        let mut expected = self.session_state.clone();
        expected.snapshot.session.sandbox_state = None;
        if state != expected {
            return Err(crate::error::SessionError::message(
                "Terminal sandbox checkpoint changed unrelated session state.",
            ));
        }
        self.session_state = state;
        Ok(())
    }

    /// Retains the cursor's actual writable; the routing wrapper must bind its step before use.
    pub fn event_publication(&self) -> crate::child_session_runtime::SessionEventPublication {
        crate::child_session_runtime::SessionEventPublication::new(
            self.session_writable.clone(),
            &self.session_state,
            &self.serialized_context,
        )
    }

    pub fn session_writable(&self) -> &RunWritable {
        &self.session_writable
    }

    /// The workflow run that owns this session.
    pub fn workflow_ctx(&self) -> &adam_workflow::WorkflowCtx {
        self.inbox.workflow_ctx()
    }

    /// Stamps and writes one event onto the session stream as the durable step `step_name`
    /// (eve's `emitWorkflowToolRunReportStep`, and the `subagent.completed` write inside
    /// `recordTerminalTaskViewsStep`). The workflow body never writes the stream itself: the
    /// executor only polls the body while it waits on durable operations, so a body-level write
    /// holding the store's writer permit would deadlock against the executor's journal writes.
    pub async fn emit_session_event_step(
        &self,
        step_name: &str,
        event: adam_protocol::StreamEventBody,
    ) -> SessionResult<()> {
        let writable = self.session_writable.clone();
        let delivery_ids: Option<Vec<String>> = self
            .serialized_context
            .get(adam_context::keys::TURN_DELIVERY_IDS_KEY.name())
            .cloned()
            .map(serde_json::from_value)
            .transpose()?;
        let input = serde_json::to_value(&event)?;
        self.workflow_ctx()
            .step(step_name, input, move |step, input| {
                let writable = writable.clone();
                let delivery_ids = delivery_ids.clone();
                async move {
                    let writable = step
                        .bind_writable(&writable)
                        .map_err(adam_workflow::StepError::from)?;
                    let event: adam_protocol::StreamEventBody = serde_json::from_value(input)
                        .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                    let stamped =
                        adam_protocol::stamp_message_stream_event(event, delivery_ids.as_deref());
                    writable
                        .write(adam_protocol::encode_message_stream_event(&stamped))
                        .await
                        .map_err(adam_workflow::StepError::from)?;
                    Ok(adam_protocol::JsonValue::Null)
                }
            })
            .await?;
        Ok(())
    }

    /// Publishes a workflow report through authored hooks in its existing durable operation.
    /// A completed historical null output is adopted without re-running publication.
    pub(crate) async fn publish_workflow_report(
        &mut self,
        event: adam_protocol::StreamEventBody,
        turn_id: String,
        can_cancel_turn: bool,
    ) -> SessionResult<bool> {
        let writable = self.session_writable.clone();
        let publication = crate::child_session_runtime::SessionEventPublicationInput {
            serialized_context: self.serialized_context.clone(),
            session_state: self.session_state.clone(),
            events: vec![event.clone()],
            turn_id,
        };
        // Keep the old operation's exact name/input; old completed histories return null.
        let output = self
            .workflow_ctx()
            .step(
                "emitWorkflowToolRunReport",
                serde_json::to_value(event)?,
                move |step, _| {
                    let (writable, publication) = (writable.clone(), publication.clone());
                    async move {
                        let result =
                            publish_session_events(&step, &writable, publication, can_cancel_turn)
                                .await
                                .map_err(|error| {
                                    adam_workflow::StepError::fatal(error.to_string())
                                })?;
                        serde_json::to_value(result)
                            .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))
                    }
                },
            )
            .await?;
        let Some(result) = decode_report_publication(output)? else {
            return Ok(false);
        };
        self.apply(&result.transition).await?;
        Ok(result.cancelled)
    }

    pub(crate) async fn publish_task_result(
        &mut self,
        children: &dyn ChildSessionRuntime,
        result: adam_protocol::ActionResultData,
        cancellation: super::event_sink::HookTurnCancellation,
    ) -> SessionResult<()> {
        use super::event_sink::HookTurnCancellation;
        if let HookTurnCancellation::Active { turn_id, .. } = &cancellation
            && (result.turn_id != *turn_id
                || adam_harness::active_turn_id::active_turn_id(&self.session_state.emission_state)
                    != *turn_id
                || result
                    .task
                    .as_ref()
                    .is_none_or(|task| task.phase != adam_protocol::TaskCallPhase::Receipt))
        {
            return Err(crate::error::SessionError::message(
                "Task receipt does not own the active turn.",
            ));
        }
        let event = adam_protocol::StreamEventBody::ActionResult(result);
        let operation = children.prepare_task_call_result(
            self.serialized_context(),
            self.session_state(),
            self.session_writable(),
            event.clone(),
            cancellation.clone(),
        );
        let during = cancellation.clone();
        let recorded = self.workflow_ctx().step("emitTaskCallResult", serde_json::to_value(event)?, move |_step, _| {
            let operation = operation.clone(); let during = during.clone();
            async move {
                Ok(match operation().await {
                    Ok(transition) => serde_json::json!({"ok": crate::child_session_runtime::SessionEventPublicationResult {
                        transition, cancelled: matches!(&during, HookTurnCancellation::Active { abort, .. } if abort.is_cancelled()),
                    }}),
                    Err(error) => serde_json::json!({"error": crate::child_session_steps::encode_error(&error)}),
                })
            }
        }).await?;
        let result: crate::child_session_runtime::SessionEventPublicationResult =
            crate::child_session_steps::decode_envelope(recorded)?;
        self.apply(&result.transition).await?;
        if result.cancelled {
            match cancellation {
                HookTurnCancellation::Active { abort, .. } => abort.cancel(),
                HookTurnCancellation::Ineligible => {
                    return Err(crate::error::SessionError::message(
                        "Background task outcome cannot cancel a turn.",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Owns background completion durability for both raw and step-wrapped child runtimes.
    pub async fn emit_background_subagent_completed_step(
        &self,
        children: &dyn ChildSessionRuntime,
        event: adam_protocol::StreamEventBody,
    ) -> SessionResult<SessionStateTransition> {
        self.emit_background_result_step(children, event, "emitSubagentCompleted", None)
            .await
    }

    /// Closes a superseded task prompt without borrowing a current turn's cancellation.
    pub(crate) async fn emit_task_input_request_replaced_step(
        &self,
        children: &dyn ChildSessionRuntime,
        replacement: adam_harness::proxy_input_requests::ProxyInputRequestReplacement,
    ) -> SessionResult<SessionStateTransition> {
        self.emit_background_result_step(
            children,
            replacement.event,
            "emitTaskInputRequestReplaced",
            Some(replacement.input_source),
        )
        .await
    }

    /// Withdraws an ended owner's question through the original relay's channel and hooks.
    pub(crate) async fn emit_finished_run_question_step(
        &self,
        children: &dyn ChildSessionRuntime,
        withdrawn: adam_harness::proxy_input_requests::ProxyInputRequestReplacement,
    ) -> SessionResult<SessionStateTransition> {
        self.emit_background_result_step(
            children,
            withdrawn.event,
            "emitFinishedRunQuestionWithdrawn",
            Some(withdrawn.input_source),
        )
        .await
    }

    /// Reuses the existing runtime's generic typed-event preparation for raw hosts and hooks.
    async fn emit_background_result_step(
        &self,
        children: &dyn ChildSessionRuntime,
        event: adam_protocol::StreamEventBody,
        step_name: &str,
        input_source: Option<String>,
    ) -> SessionResult<SessionStateTransition> {
        let operation = match &input_source {
            Some(source) => children.prepare_task_input_request_replaced(
                self.serialized_context(),
                self.session_state(),
                self.session_writable(),
                event.clone(),
                source.clone(),
            ),
            None => children.prepare_background_subagent_completed(
                self.serialized_context(),
                self.session_state(),
                self.session_writable(),
                event.clone(),
            ),
        };
        let source_aware = input_source.is_some();
        let original = std::sync::Arc::new(self.session_state.clone());
        let modern = super::delivery_publication::enabled(&self.serialized_context);
        let input = match input_source {
            Some(input_source) => serde_json::json!({"event":event,"inputSource":input_source}),
            None => serde_json::to_value(event)?,
        };
        let original_input = input.clone();
        let recorded = self
            .workflow_ctx()
            .step(step_name, input, move |step, _input| {
                let operation = operation.clone();
                let original=original.clone();
                async move {
                    let recorder=source_aware.then(||super::held_request_admission::HeldRequestAdmission::new(original.session_id.clone(),&step));
                    let _guard=recorder.as_ref().map(|recorder|recorder.guard());
                    let result=match &recorder{Some(recorder)=>recorder.scope(operation()).await,None=>operation().await};
                    Ok(match result {
                        Ok(value) => if let Some(recorder)=&recorder{
                            let admission=recorder.relay_admission(&original,&value).map_err(|error|adam_workflow::StepError::fatal(error.to_string()))?;
                            serde_json::json!({"ok":value,"relayAdmission":admission,"nativeStepId":step.step_id})
                        }else{serde_json::json!({"ok":value})},
                        Err(error) => serde_json::json!({
                            "error": crate::child_session_steps::encode_error(&error)
                        }),
                    })
                }
            })
            .await?;
        if modern
            && recorded
                .get("relayAdmission")
                .is_some_and(|value| !value.is_null())
        {
            super::delivery_settlement::publish_relay_admission(
                self.workflow_ctx(),
                &original_input,
                &recorded,
            )
            .await?;
        }
        // Old completed histories already published. Never reemit or backfill their hooks.
        if recorded.is_null() {
            Ok(SessionStateTransition::default())
        } else {
            crate::child_session_steps::decode_envelope(recorded)
        }
    }

    /// Applies a transition after claiming every continuation address it introduced.
    pub async fn apply(&mut self, transition: &SessionStateTransition) -> SessionResult<()> {
        let serialized_context = transition
            .serialized_context
            .clone()
            .unwrap_or_else(|| self.serialized_context.clone());
        let session_state = transition
            .session_state
            .clone()
            .unwrap_or_else(|| self.session_state.clone());
        self.inbox
            .claim_session_hooks(&session_hook_tokens(&serialized_context, &session_state))
            .await?;
        self.serialized_context = serialized_context;
        self.session_state = session_state;
        Ok(())
    }

    /// Builds the input for one turn step from the current cursor position.
    pub fn create_step_input(
        &self,
        input: Option<super::turn_step_types::TurnStepPayload>,
        abort: Option<adam_definitions::context::CancelToken>,
        steering: Option<adam_definitions::context::CancelToken>,
    ) -> super::turn_step_types::TurnStepInput {
        super::turn_step_types::TurnStepInput {
            abort,
            steering,
            input,
            serialized_context: self.serialized_context.clone(),
            session_state: self.session_state.clone(),
        }
    }
}

/// One owning Session publication within an already journaled operation. The writable is
/// bound before callback/context restoration; neither event IDs nor serialized context mint it.
pub(crate) async fn publish_session_events(
    step: &adam_workflow::StepCtx,
    writable: &RunWritable,
    input: crate::child_session_runtime::SessionEventPublicationInput,
    can_cancel_turn: bool,
) -> SessionResult<crate::child_session_runtime::SessionEventPublicationResult> {
    publish_session_events_with_source(step, writable, input, can_cancel_turn, None).await
}

async fn publish_session_events_with_source(
    step: &adam_workflow::StepCtx,
    writable: &RunWritable,
    input: crate::child_session_runtime::SessionEventPublicationInput,
    can_cancel_turn: bool,
    input_source: Option<String>,
) -> SessionResult<crate::child_session_runtime::SessionEventPublicationResult> {
    use super::event_sink::{
        HookTurnCancellation, NoSessionEventSinkExtensions, SessionEventSinkInput,
        create_session_event_sink_with_source,
    };
    use crate::child_session_runtime::{SessionEventPublicationResult, SessionStateTransition};
    use adam_context::{ContextReaderExt, serialize_context, share};

    let writable = step.bind_writable(writable)?;
    // Refuse a retained callback from a completed/replaced attempt before context or effects.
    writable.write_many(Vec::new()).await?;
    let durable = crate::durable_session_store::read_durable_session(&input.session_state)?;
    if writable.run_id() != durable.session_id {
        return Err(crate::error::SessionError::message(
            "Publication writable does not own this session.",
        ));
    }
    if !can_cancel_turn && input.turn_id.is_empty() && input.events.is_empty() {
        // A real ended cursor still proves this current routing attempt before forwarding.
        // It has no event coordinates or cancellation authority to restore or publish.
        writable.write_many(Vec::new()).await?;
        return Ok(SessionEventPublicationResult {
            transition: SessionStateTransition::default(),
            cancelled: false,
        });
    }
    if can_cancel_turn
        && (input.turn_id.is_empty() || input.session_state.emission_state.turn_id != input.turn_id)
    {
        return Err(crate::error::SessionError::message(
            "Publication does not own the running turn.",
        ));
    }
    let container = adam_context::deserialize_context(input.serialized_context.clone()).await?;
    let adapter = container
        .get(&adam_runtime::runtime_context_keys::CHANNEL_KEY)
        .cloned()
        .ok_or_else(|| {
            crate::error::SessionError::message("The session context is missing its channel.")
        })?;
    let bundle = container
        .get(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
        .cloned()
        .ok_or_else(|| {
            crate::error::SessionError::message("The session context is missing its bundle.")
        })?;
    let effective =
        crate::effective_agent_config::resolve_effective_agent_runtime(&bundle, &container)?;
    let session = crate::session::hydrate_durable_session(
        &durable,
        &effective.turn_agent,
        effective.threshold_percent,
    )?;
    let ctx = share(container);
    let projection = adam_context::session_provider::derive_session(&ctx, session.state.as_ref())
        .map_err(crate::error::SessionError::Other)?;
    ctx.lock()
        .set_virtual_context(&adam_context::keys::SESSION_KEY, projection);
    let abort = adam_definitions::context::CancelToken::new();
    let scope = if can_cancel_turn {
        HookTurnCancellation::Active {
            turn_id: input.turn_id,
            abort: abort.clone(),
        }
    } else {
        HookTurnCancellation::Ineligible
    };
    let sink = create_session_event_sink_with_source(
        SessionEventSinkInput {
            adapter,
            ctx: ctx.clone(),
            agent_id: effective.turn_agent.id,
            agent_name: bundle
                .resolved_agent()
                .config
                .as_ref()
                .map(|config| config.name.clone()),
            hook_registry: std::sync::Arc::new(bundle.hook_registry().clone()),
            session_writable: writable.clone(),
            session_id: durable.session_id,
            extensions: std::sync::Arc::new(NoSessionEventSinkExtensions),
            is_first_turn: false,
        },
        scope,
        input_source,
    );
    for event in input.events {
        (sink.handle_event)(event, None).await?;
        if abort.is_cancelled() {
            break;
        }
    }
    // Hooks and channel callbacks may await; retain the same attempt through the final decision.
    writable.write_many(Vec::new()).await?;
    let serialized_context = serialize_context(&ctx.lock())?;
    Ok(SessionEventPublicationResult {
        transition: SessionStateTransition {
            serialized_context: (serialized_context != input.serialized_context)
                .then_some(serialized_context),
            session_state: None,
        },
        cancelled: abort.is_cancelled(),
    })
}

fn decode_report_publication(
    output: adam_protocol::JsonValue,
) -> SessionResult<Option<crate::child_session_runtime::SessionEventPublicationResult>> {
    if output.is_null() {
        return Ok(None);
    }
    Ok(Some(serde_json::from_value(output)?))
}

#[cfg(test)]
mod publication_tests {
    use super::*;

    #[test]
    fn completed_legacy_report_is_adopted_without_a_new_decision() {
        assert!(
            decode_report_publication(serde_json::Value::Null)
                .unwrap()
                .is_none()
        );
        let result = decode_report_publication(serde_json::json!({
            "transition": {"serializedContext": {"hook.adopted": true}, "sessionState": null},
            "cancelled": true
        }))
        .unwrap()
        .unwrap();
        assert!(result.cancelled);
        assert_eq!(
            result.transition.serialized_context.unwrap()["hook.adopted"],
            true
        );
    }

    #[test]
    fn unknown_or_partial_publication_is_not_permission_to_forward() {
        for output in [
            serde_json::json!({}),
            serde_json::json!({"cancelled": false}),
            serde_json::json!({"transition": {}, "cancelled": "false"}),
            serde_json::json!({"transition": {}, "cancelled": false, "unknown": true}),
        ] {
            assert!(decode_report_publication(output).is_err());
        }
    }
}

// Remaining questions pause delivery, but cannot publish a completed-session boundary while
// their exact parent receiving call is still part of the current native coordination batch.
fn relay_receiving_call_is_open(
    state: &DurableSessionState,
    routing: &crate::child_session_runtime::NativeRelayRouting,
) -> SessionResult<bool> {
    let batch = adam_harness::coordination::get_pending_coordination_batch(state.session_state());
    let Some(batch) = batch else {
        if state.session_state().is_some_and(|state| {
            state.contains_key(adam_harness::coordination::PENDING_COORDINATION_BATCH_KEY)
        }) {
            return Err(super::delivery_state::invalid());
        }
        return Ok(false);
    };
    Ok(batch.event.turn_id == routing.parent_turn_id
        && batch.event.sequence == state.emission_state.sequence
        && routing.remaining.iter().any(|request| {
            request.route.request_owner.as_ref().is_some_and(|owner| {
                batch.tasks.iter().any(|call| call.call_id == owner.call_id)
                    || batch
                        .runtime_actions
                        .iter()
                        .any(|call| call.call_id == owner.call_id)
            })
        }))
}
