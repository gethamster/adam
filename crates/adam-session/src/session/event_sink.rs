//! Binds adapter context and event fan-out to one step's stream writer
//! (`execution/session/event-sink.ts`).
//!
//! Every event the harness emits passes through here: the adapter's own event handler may
//! transform it, it is stamped once (so the persisted chunk and the hook subscribers agree on the
//! id), written to the run's append-only stream, and then dispatched to the authored stream-event
//! hooks. `adam-instrumentation` and the dynamic-resolver lifecycles attach through
//! [`SessionEventSinkExtensions`], which the host installs; a deployment without them pays
//! nothing.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adam_channel::adapter::ChannelAdapter;
use adam_channel::adapter_context::{AdapterContext, build_adapter_context};
use adam_context::SharedContext;
use adam_definitions::BoxFuture;
use adam_definitions::context::CancelToken;
use adam_harness::session_stream_write_error::SessionStreamWriteError;
use adam_harness::types::HarnessEmitFn;
use adam_harness::usage_handoff::{ProviderCallCommit, ProviderCallDescriptor, ProviderCallEmitFn};
use adam_harness::{HarnessError, HarnessResult};
use adam_protocol::{
    JsonObject, ModelMessage, StreamEvent, StreamEventBody, encode_message_stream_event,
    stamp_message_stream_event,
};
use adam_runtime::hook_registry::RuntimeHookRegistry;
use adam_workflow::RunWritable;
use tracing::Instrument;

use crate::channel_context::set_channel_context;
use crate::error::SessionResult;
use crate::scheduled_launch_delivery::{
    ScheduledLaunchDeliveryInput, scheduled_launch_delivery_event,
};

/// Optional per-event extensions installed by the host (instrumentation, dynamic resolvers,
/// activity observation). Each hook runs after the event is durably written.
pub trait SessionEventSinkExtensions: Send + Sync {
    /// Observes one stamped event.
    fn observe<'a>(
        &'a self,
        _ctx: &'a SharedContext,
        _event: &'a StreamEvent,
        _messages: Option<&'a [ModelMessage]>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async { Ok(()) })
    }
}

/// The no-op extension set.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoSessionEventSinkExtensions;

impl SessionEventSinkExtensions for NoSessionEventSinkExtensions {}

/// Everything one step needs to emit events.
pub struct SessionEventSink {
    pub adapter_ctx: AdapterContext,
    pub handle_event: HarnessEmitFn,
    writer: Arc<SessionWriter>,
}

/// The sink owns failure, while the run's append handle remains usable by a fresh retry.
#[derive(Clone)]
struct SessionWriter {
    writable: RunWritable,
    publication: Option<Arc<dyn adam_harness::usage_handoff::SessionDeliveryDecisionSink>>,
    failure: Arc<parking_lot::Mutex<Option<SessionStreamWriteError>>>,
    append: Arc<tokio::sync::Mutex<()>>,
}

impl SessionWriter {
    fn new(writable: RunWritable, session_id: &str) -> Self {
        let writer = Self {
            writable,
            publication: adam_harness::usage_handoff::current_session_delivery_sink(),
            failure: Arc::default(),
            append: Arc::default(),
        };
        if let Some(owner) = writer
            .publication
            .as_ref()
            .and_then(|sink| sink.provider_call_owner())
            && (owner.run_id != writer.writable.run_id() || owner.run_id != session_id)
        {
            writer.latch_failure(HarnessError::message(
                "The native provider-call publisher does not own this Session writer.",
            ));
        }
        writer
    }

    fn latch_failure(&self, cause: HarnessError) -> HarnessError {
        let actual =
            adam_harness::session_stream_write_error::find_session_stream_write_error(&cause)
                .unwrap_or_else(|| SessionStreamWriteError::from_writer(Box::new(cause)));
        let mut failure = self.failure.lock();
        let first = failure.get_or_insert(actual).clone();
        HarnessError::SessionStreamWrite(first)
    }

    fn bind_provider_call_emitter(&self, dispatch: &ProviderCallEmitFn) {
        let Some(publication) = &self.publication else {
            return;
        };
        if publication.provider_call_owner().is_none() || self.ensure_live().is_err() {
            return;
        }
        if let Err(cause) = publication.bind_provider_call_emitter(Arc::downgrade(dispatch)) {
            self.latch_failure(cause);
        }
    }

    fn ensure_live(&self) -> HarnessResult<()> {
        if let Some(publication) = &self.publication {
            publication.ensure_publication_live()?;
        }
        match self.failure.lock().as_ref() {
            Some(error) => Err(HarnessError::SessionStreamWrite(error.clone())),
            None => Ok(()),
        }
    }

    /// Existing owned empty-batch semantics validate the captured attempt without appending.
    async fn validate_owner(&self) -> HarnessResult<()> {
        self.ensure_live()?;
        assert_stream_write_outside_body();
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
            self.latch_failure(HarnessError::message(
                "The Session owner probe requires an active Tokio runtime.",
            ))
        })?;
        let writable = self.writable.clone();
        let mut task = ObservationTask {
            handle: runtime.spawn(
                async move { writable.write_many(Vec::new()).await }
                    .instrument(tracing::Span::current()),
            ),
            armed: true,
        };
        let result = (&mut task.handle).await;
        task.armed = false;
        let result = result.unwrap_or_else(|_| {
            Err(adam_workflow::error::WorldError::Storage(
                "The Session owner probe task did not complete.".into(),
            ))
        });
        if let Err(cause) = result {
            return Err(self.latch_failure(HarnessError::SessionStreamWrite(
                SessionStreamWriteError::from_writer(Box::new(cause)),
            )));
        }
        self.ensure_live()
    }

    fn stamp_event<'a>(
        &'a self,
        event: StreamEventBody,
        delivery_ids: Option<Vec<String>>,
    ) -> BoxFuture<'a, HarnessResult<Box<StreamEvent>>> {
        Box::pin(async move {
            self.ensure_live()?;
            let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
                self.latch_failure(HarnessError::message(
                    "The Session event metadata requires an active Tokio runtime.",
                ))
            })?;
            let mut task = ObservationTask {
                handle:
                    runtime.spawn(
                        async move {
                            Box::new(stamp_message_stream_event(event, delivery_ids.as_deref()))
                        }
                        .instrument(tracing::Span::current()),
                    ),
                armed: true,
            };
            let result = (&mut task.handle).await;
            task.armed = false;
            result.map_err(|_| {
                self.latch_failure(HarnessError::message(
                    "The Session event metadata task did not complete.",
                ))
            })
        })
    }

    fn write_normalized<'a>(
        &'a self,
        original: &'a StreamEventBody,
        descriptors: &'a [ProviderCallDescriptor],
        event: &'a StreamEvent,
    ) -> BoxFuture<'a, HarnessResult<(u64, Option<ProviderCallCommit>)>> {
        Box::pin(async move {
            let _append = self.append.lock().await;
            self.ensure_live()?;
            assert_stream_write_outside_body();
            let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
                self.latch_failure(HarnessError::message(
                    "The Session stream encoding requires an active Tokio runtime.",
                ))
            })?;
            let event_to_encode = event.clone();
            // Legacy serialization recurses through the event body. Poll it outside the deep
            // Harness callback stack while retaining this writer's append order.
            let mut encoding = ObservationTask {
                handle: runtime.spawn(
                    async move { encode_message_stream_event(&event_to_encode) }
                        .instrument(tracing::Span::current()),
                ),
                armed: true,
            };
            let bytes = (&mut encoding.handle).await;
            encoding.armed = false;
            let bytes = bytes.map_err(|_| {
                self.latch_failure(HarnessError::message(
                    "The Session stream encoding task did not complete.",
                ))
            })?;
            self.ensure_live()?;
            if let Some(publication) = &self.publication {
                if is_call_event(original) {
                    let commit = publication
                        .publish_call_event(descriptors, original, Some(event), Some(bytes.clone()))
                        .await?;
                    if let Some(commit) = commit {
                        let position = commit.position.ok_or_else(|| {
                            self.latch_failure(HarnessError::message(
                                "The native call publication has no physical position.",
                            ))
                        })?;
                        return Ok((position, Some(commit)));
                    }
                    if !descriptors.is_empty() {
                        return Err(self.latch_failure(HarnessError::message(
                            "The native provider-call publication could not be committed.",
                        )));
                    }
                }
                if let Some(position) = publication.publish_normalized(event, bytes.clone()).await?
                {
                    return Ok((position, None));
                }
            } else if !descriptors.is_empty() {
                return Err(self.latch_failure(HarnessError::message(
                    "The native provider-call publisher is unavailable.",
                )));
            }
            self.ensure_live()?;
            assert_stream_write_outside_body();
            let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
                self.latch_failure(HarnessError::message(
                    "The Session stream write requires an active Tokio runtime.",
                ))
            })?;
            let writable = self.writable.clone();
            let mut task = StreamAppendTask {
                handle: runtime.spawn(
                    async move { writable.write(bytes).await }.instrument(tracing::Span::current()),
                ),
                writer: self,
                armed: true,
            };
            let result = (&mut task.handle).await;
            task.armed = false;
            let result = result.unwrap_or_else(|_| {
                Err(adam_workflow::error::WorldError::Storage(
                    "The Session stream write task did not complete.".into(),
                ))
            });
            self.ensure_live()?;
            match result {
                Ok(position) => Ok((position, None)),
                Err(cause) => Err(self.latch_failure(HarnessError::SessionStreamWrite(
                    SessionStreamWriteError::from_writer(Box::new(cause)),
                ))),
            }
        })
    }

    async fn publish_suppressed_call(
        &self,
        original: &StreamEventBody,
        descriptors: &[ProviderCallDescriptor],
    ) -> HarnessResult<Option<ProviderCallCommit>> {
        if !is_call_event(original) {
            return Ok(None);
        }
        let _append = self.append.lock().await;
        self.ensure_live()?;
        let Some(publication) = &self.publication else {
            return if descriptors.is_empty() {
                Ok(None)
            } else {
                Err(self.latch_failure(HarnessError::message(
                    "The native provider-call publisher is unavailable.",
                )))
            };
        };
        let commit = publication
            .publish_call_event(descriptors, original, None, None)
            .await?;
        if commit
            .as_ref()
            .is_some_and(|commit| commit.position.is_some())
        {
            return Err(self.latch_failure(HarnessError::message(
                "A suppressed native call publication cannot claim a physical position.",
            )));
        }
        if commit.is_none() && !descriptors.is_empty() {
            return Err(self.latch_failure(HarnessError::message(
                "The suppressed native provider-call publication could not be committed.",
            )));
        }
        Ok(commit)
    }

    async fn acknowledge_call(&self, commit: Option<ProviderCallCommit>) -> HarnessResult<()> {
        self.ensure_live()?;
        let Some(commit) = commit else {
            return Ok(());
        };
        let publication = self.publication.as_ref().ok_or_else(|| {
            self.latch_failure(HarnessError::message(
                "The native provider-call publisher is unavailable.",
            ))
        })?;
        publication.acknowledge_call_event(commit).await
    }

    async fn close(&self) -> SessionResult<()> {
        let _append = self.append.lock().await;
        self.ensure_live()?;
        self.writable.close().await?;
        Ok(())
    }
}

#[track_caller]
fn assert_stream_write_outside_body() {
    assert!(
        !cfg!(debug_assertions) || !adam_workflow::body_guard::in_workflow_body_poll(),
        "workflow body called WorldStore::stream_write_owned outside ctx.step: a body may only reach \
         the store through durable operations (run the I/O inside a step)"
    );
}

struct StreamAppendTask<'a> {
    handle: tokio::task::JoinHandle<Result<u64, adam_workflow::error::WorldError>>,
    writer: &'a SessionWriter,
    armed: bool,
}

impl Drop for StreamAppendTask<'_> {
    fn drop(&mut self) {
        if self.armed {
            // The append may commit before cancellation is observed. Freeze this writer
            // before requesting abort; neither cancellation nor an absent ACK proves rollback.
            self.writer.latch_failure(HarnessError::message(
                "The Session stream write outcome was not observed.",
            ));
            self.handle.abort();
        }
    }
}

struct ObservationTask<T> {
    handle: tokio::task::JoinHandle<T>,
    armed: bool,
}

impl<T> Drop for ObservationTask<T> {
    fn drop(&mut self) {
        if self.armed {
            // Neither an empty owner probe nor encoding publishes content. Abort the
            // observation without claiming an uncertain business write or freezing the writer.
            self.handle.abort();
        }
    }
}

fn is_call_event(event: &StreamEventBody) -> bool {
    matches!(
        event,
        StreamEventBody::ActionsRequested(_) | StreamEventBody::ActionResult(_)
    )
}

/// Inputs to [`create_session_event_sink`].
pub struct SessionEventSinkInput {
    pub adapter: ChannelAdapter,
    pub ctx: SharedContext,
    /// Retained for callers and diagnostics; the hook context itself is rebuilt per event from
    /// the runtime bundle on the context (`adam_runtime::lifecycles::hook_lifecycle`).
    pub agent_id: String,
    pub agent_name: Option<String>,
    pub hook_registry: Arc<RuntimeHookRegistry>,
    pub session_writable: RunWritable,
    pub session_id: String,
    pub extensions: Arc<dyn SessionEventSinkExtensions>,
    /// Whether this step belongs to the session's first turn (emission sequence 0); a scheduled
    /// root's first-turn background launch is withheld from delivery
    /// ([`crate::scheduled_launch_delivery`]).
    pub is_first_turn: bool,
}

/// Cancellation authority supplied by the actual publication owner, never inferred from a
/// persisted event's turn id. Settlement, child forwarding and maintenance are ineligible.
#[derive(Clone, Debug)]
pub enum HookTurnCancellation {
    Ineligible,
    Active { turn_id: String, abort: CancelToken },
}

impl HookTurnCancellation {
    fn permits(&self, event: &StreamEventBody) -> bool {
        let Self::Active { turn_id, .. } = self else {
            return false;
        };
        if turn_id.is_empty() {
            return false;
        }
        // Only events of the still-running owner are cancellable. A completed/failed turn,
        // clear operation, session boundary or child's event must never borrow this authority.
        let event_turn = match event {
            StreamEventBody::MessageReceived(data) => &data.turn_id,
            StreamEventBody::MessageAppended(data) => &data.turn_id,
            StreamEventBody::MessageCompleted(data) => &data.turn_id,
            StreamEventBody::ReasoningAppended(data) => &data.turn_id,
            StreamEventBody::ReasoningCompleted(data) => &data.turn_id,
            StreamEventBody::ActionPartial(data) => &data.turn_id,
            StreamEventBody::ActionResult(data) => &data.turn_id,
            StreamEventBody::ActionsRequested(data) => &data.turn_id,
            StreamEventBody::InputRequested(data) => &data.turn_id,
            StreamEventBody::InputResolved(data) => &data.turn_id,
            StreamEventBody::AuthorizationRequired(data) => &data.turn_id,
            StreamEventBody::AuthorizationCompleted(data) => &data.turn_id,
            StreamEventBody::TurnStarted(data) => &data.turn_id,
            StreamEventBody::StepStarted(data) => &data.turn_id,
            StreamEventBody::StepCompleted(data) => &data.turn_id,
            StreamEventBody::CompactionRequested(data) => &data.turn_id,
            StreamEventBody::CompactionCompleted(data) => &data.turn_id,
            _ => return false,
        };
        event_turn == turn_id
    }

    fn ends_owner(&self, event: &StreamEventBody) -> bool {
        let Self::Active { turn_id, .. } = self else {
            return false;
        };
        match event {
            StreamEventBody::TurnCompleted(data) => &data.turn_id == turn_id,
            StreamEventBody::TurnFailed(data) => &data.turn_id == turn_id,
            StreamEventBody::TurnCancelled(data) => &data.turn_id == turn_id,
            StreamEventBody::SessionCompleted | StreamEventBody::SessionFailed(_) => true,
            _ => false,
        }
    }

    fn cancel(&self) {
        if let Self::Active { abort, .. } = self {
            abort.cancel();
        }
    }
}

/// Builds an explicitly noncancellable sink for standalone or non-owning publication.
/// Owning Session routes use [`create_session_event_sink_with_cancellation`] instead.
pub fn create_session_event_sink(input: SessionEventSinkInput) -> SessionEventSink {
    create_session_event_sink_with_cancellation(input, HookTurnCancellation::Ineligible)
}

/// Builds the common event sink with explicit authority from its publication owner.
pub fn create_session_event_sink_with_cancellation(
    input: SessionEventSinkInput,
    cancellation: HookTurnCancellation,
) -> SessionEventSink {
    create_session_event_sink_with_source(input, cancellation, None)
}

/// Retains a publication's native request source across adapter forwarding.
pub fn create_session_event_sink_with_source(
    input: SessionEventSinkInput,
    cancellation: HookTurnCancellation,
    input_source: Option<String>,
) -> SessionEventSink {
    let mut adapter_ctx = build_adapter_context(&input.adapter, input.ctx.clone());
    adapter_ctx.input_source = input_source;
    let writer = Arc::new(SessionWriter::new(
        input.session_writable.clone(),
        &input.session_id,
    ));
    let adapter = input.adapter.clone();
    let ctx = input.ctx.clone();
    let emit_adapter_ctx = adapter_ctx.clone();
    let hook_registry = input.hook_registry.clone();
    let extensions = input.extensions.clone();
    let stream = writer.clone();
    let is_first_turn = input.is_first_turn;
    let session_id = input.session_id.clone();
    let owner_ended = Arc::new(AtomicBool::new(false));
    // Retain the native handle strongly: authored context scopes may clear virtual values.
    let held_admission =
        super::held_request_admission::current(&ctx, &session_id, input.session_writable.run_id());

    let dispatch: ProviderCallEmitFn = Arc::new(move |descriptors, event, messages| {
        let adapter = adapter.clone();
        let adapter_ctx = emit_adapter_ctx.clone();
        let ctx = ctx.clone();
        let hook_registry = hook_registry.clone();
        let extensions = extensions.clone();
        let stream = stream.clone();
        let session_id = session_id.clone();
        let held_admission = held_admission.clone();
        let cancellation = cancellation.clone();
        let owner_ended = owner_ended.clone();
        let acknowledgement_stream = stream.clone();
        let outcome = Box::pin(async move {
            stream.ensure_live()?;
            if !descriptors.is_empty() && !is_call_event(&event) {
                return Err(stream.latch_failure(HarnessError::message(
                    "A native provider-call descriptor requires a call publication.",
                )));
            }
            // Retain the original source before forwarding, normalization or adapter callbacks.
            let original = Box::new(event.clone());
            if cancellation.ends_owner(&event) {
                owner_ended.store(true, Ordering::Release);
            }
            if matches!(&cancellation, HookTurnCancellation::Active { .. }) {
                stream.validate_owner().await?;
            }
            // Reserve before any provider/forwarding await. Commit only after the actual
            // normalized publication succeeds; authored hooks may hold this step open later.
            let held_reservation = match &held_admission {
                Some(recorder) => recorder.reserve(&event).await?,
                None => None,
            };
            // The display view includes this native event before adapter callbacks run.
            adam_channel::next_prompt::observe_prompt_event(&mut ctx.lock(), &event);
            // eve's `activityCohort.updateActivityBlockers(ctx, event)`, before any forwarding.
            crate::activity_cohort::update_activity_blockers(&mut ctx.lock(), &event);
            // A task child's HITL/authorization transitions go to the parent's session callback
            // instead of this session's own stream (`forwardTaskEventToSessionCallback`).
            let forwarded =
                crate::task_event_callback::forward_task_event_to_session_callback(&ctx, &event)
                    .await
                    .map_err(|error| adam_harness::HarnessError::message(error.to_string()))?;
            stream.ensure_live()?;
            let deliverable = if forwarded {
                None
            } else {
                let guard = ctx.lock();
                scheduled_launch_delivery_event(
                    event.clone(),
                    ScheduledLaunchDeliveryInput {
                        is_first_turn,
                        is_scheduled: adam_context::ContextReaderExt::get(
                            &*guard,
                            &adam_context::keys::SCHEDULE_ID_KEY,
                        )
                        .is_some(),
                        task_phase: adam_context::ContextReaderExt::get(
                            &*guard,
                            &adam_context::keys::TURN_TASK_DELIVERY_KEY,
                        )
                        .copied(),
                    },
                )
            };
            // A forwarded task event, or a scheduled launch event withheld from delivery, is
            // stamped for the lifecycle observers but never written to this session's stream.
            let suppressed = !forwarded && deliverable.is_none();
            let mut boundary_error = None;
            let (stamped, call_commit) = if let Some(deliverable) = deliverable {
                let to_emit = match crate::inline_completion::channel::call_event_handler(
                    &adapter,
                    &deliverable,
                    &adapter_ctx,
                )
                .await
                {
                    Ok(event) => event,
                    Err(failure) => {
                        boundary_error = Some(failure.error);
                        failure.event
                    }
                };
                stream.ensure_live()?;
                let state = adapter_ctx.state_snapshot();
                let delivery_ids = {
                    let mut guard = ctx.lock();
                    set_channel_context(&mut guard, adapter.with_state(state));
                    adam_context::ContextReaderExt::get(
                        &*guard,
                        &adam_context::keys::TURN_DELIVERY_IDS_KEY,
                    )
                    .cloned()
                };
                let stamped = stream.stamp_event(to_emit, delivery_ids).await?;
                let (position, call_commit) = stream
                    .write_normalized(&original, &descriptors, &stamped)
                    .await?;
                adam_context::dynamic_resolve_context::record_dynamic_commit(
                    &mut ctx.lock(),
                    &stamped,
                    position,
                );
                (stamped, call_commit)
            } else {
                let call_commit = stream
                    .publish_suppressed_call(&original, &descriptors)
                    .await?;
                let delivery_ids = adam_context::ContextReaderExt::get(
                    &*ctx.lock(),
                    &adam_context::keys::TURN_DELIVERY_IDS_KEY,
                )
                .cloned();
                (stream.stamp_event(event, delivery_ids).await?, call_commit)
            };
            if !suppressed && let Some(recorder) = &held_admission {
                recorder.commit(held_reservation, &stamped.body);
            }
            // Commit the normalized event and adapter state before stopping admission. This
            // mirrors authored boundary-hook failures and leaves the session usable next turn.
            if let Some(error) = boundary_error {
                let error = adam_harness::HarnessError::message(error.to_string());
                return Err(match stamped.event_type() {
                    "turn.started" | "step.started" => {
                        adam_harness::HarnessError::boundary_hook(error)
                    }
                    _ => error,
                });
            }
            // Lifecycle dispatch failures propagate exactly like eve's event sink (no catch
            // around `dispatchDynamicModelEvent` and friends): a `session.started` model
            // resolver that fails must surface as the turn's `MODEL_SELECTION_FAILED` with its
            // own cause, not as a later "selection is required" from an empty context slot.
            stream.ensure_live()?;
            extensions
                .observe(&ctx, &stamped, messages.as_deref())
                .await
                .map_err(|error| match error {
                    crate::error::SessionError::Other(inner) => {
                        adam_harness::HarnessError::from_box(inner)
                    }
                    other => adam_harness::HarnessError::message(other.to_string()),
                })?;
            stream.ensure_live()?;
            // Best-effort activity presentation (`void observeSessionActivity(...)`): projected
            // from the context as it stands now, submitted without holding up the turn.
            if let Some(submitter) = crate::tasks::child::notify::task_activity_submitter()
                && let Some((sink, events)) =
                    crate::session_activity_projection::prepare_session_activity(
                        &ctx,
                        &stamped,
                        &session_id,
                    )
            {
                tokio::spawn(async move {
                    crate::tasks::child::notify::submit_activity(
                        Some(&sink),
                        events,
                        Some(submitter.as_ref()),
                    )
                    .await;
                });
            }
            if suppressed {
                return Ok(call_commit);
            }
            // Authored hook failures propagate (eve's `hook-lifecycle.ts`): the harness turns a
            // `turn.started` / `step.started` failure into the recoverable boundary-hook cascade
            // and any other failure into the turn's own error path.
            if matches!(&cancellation, HookTurnCancellation::Active { .. }) {
                stream.validate_owner().await?;
            }
            if cancellation.ends_owner(&stamped.body) {
                owner_ended.store(true, Ordering::Release);
            }
            let cancelled = adam_runtime::lifecycles::hook_lifecycle::dispatch_stream_event_hooks(
                adam_runtime::lifecycles::hook_lifecycle::DispatchStreamEventHooksInput {
                    ctx: &ctx,
                    registry: &hook_registry,
                    event: &stamped,
                    can_cancel_turn: !owner_ended.load(Ordering::Acquire)
                        && cancellation.permits(&stamped.body),
                },
            )
            .await?;
            if matches!(&cancellation, HookTurnCancellation::Active { .. }) {
                stream.validate_owner().await?;
            }
            if cancelled {
                cancellation.cancel();
            }
            Ok(call_commit)
        });
        Box::pin(async move {
            let outcome: HarnessResult<Option<ProviderCallCommit>> = outcome.await;
            // Preserve the existing post-dispatch dead-writer guard before recording full ACK.
            // Nothing in the common dispatch can fail after this acknowledgement succeeds.
            acknowledgement_stream.ensure_live()?;
            acknowledgement_stream.acknowledge_call(outcome?).await
        })
    });

    writer.bind_provider_call_emitter(&dispatch);
    // Only this ordinary public handle owns the typed dispatch strongly. The publication
    // capture holds its weak reference, so the writer/capture/dispatch graph has no cycle.
    let ordinary: HarnessEmitFn =
        Arc::new(move |event, messages| dispatch(Vec::new(), event, messages));
    let handle_event = ordinary;
    SessionEventSink {
        adapter_ctx,
        handle_event,
        writer,
    }
}

impl SessionEventSink {
    /// Closes the session stream; only a terminal `done` step does this.
    pub async fn close(&self) -> SessionResult<()> {
        self.writer.close().await
    }
}

/// The step's serialized adapter state, for writing back onto the context.
pub fn adapter_state_snapshot(adapter_ctx: &AdapterContext) -> JsonObject {
    adapter_ctx.state_snapshot()
}

#[cfg(test)]
mod cancellation_scope_tests {
    use super::HookTurnCancellation;
    use adam_definitions::context::CancelToken;
    use adam_protocol::{
        CompactionCompletedData, ContextClearedData, StepStartedData, StreamEventBody,
        SubagentCompletedData, TurnCancelledData, TurnCompletedData, TurnStartedData,
    };

    fn active(abort: &CancelToken) -> HookTurnCancellation {
        HookTurnCancellation::Active {
            turn_id: "turn_7".into(),
            abort: abort.clone(),
        }
    }

    fn owning_boundaries() -> [StreamEventBody; 3] {
        [
            StreamEventBody::TurnStarted(TurnStartedData {
                sequence: 7,
                turn_id: "turn_7".into(),
                trace: None,
            }),
            StreamEventBody::StepStarted(StepStartedData {
                model_id: "model".into(),
                sequence: 7,
                step_index: 0,
                turn_id: "turn_7".into(),
            }),
            StreamEventBody::CompactionCompleted(CompactionCompletedData {
                model_id: "model".into(),
                sequence: 7,
                session_id: "session".into(),
                turn_id: "turn_7".into(),
            }),
        ]
    }

    #[test]
    fn running_owner_allows_start_and_automatic_compaction_boundaries() {
        let abort = CancelToken::new();
        let scope = active(&abort);
        for event in owning_boundaries() {
            assert!(scope.permits(&event));
        }
        assert!(!abort.is_cancelled());
    }

    #[test]
    fn maintenance_scope_cannot_borrow_matching_historical_turn_id() {
        for event in owning_boundaries() {
            assert!(!HookTurnCancellation::Ineligible.permits(&event));
        }
    }

    #[test]
    fn repeated_cancellation_of_the_same_live_owner_is_idempotent() {
        let abort = CancelToken::new();
        let scope = active(&abort);
        let foreign = StreamEventBody::TurnStarted(TurnStartedData {
            sequence: 8,
            turn_id: "turn_8".into(),
            trace: None,
        });
        assert!(!scope.permits(&foreign));
        assert!(!scope.ends_owner(&foreign));
        assert!(scope.ends_owner(&StreamEventBody::SessionCompleted));
        scope.cancel();
        assert!(abort.is_cancelled());
        // A cancelled token alone does not prove that its scoped publication owner ended.
        for event in owning_boundaries() {
            assert!(scope.permits(&event));
        }
        assert!(!scope.permits(&foreign));
    }

    #[test]
    fn clear_settlement_and_child_events_cannot_cancel_the_owner() {
        let scope = active(&CancelToken::new());
        let events = [
            StreamEventBody::ContextCleared(ContextClearedData {
                sequence: 7,
                session_id: "session".into(),
                turn_id: "turn_7".into(),
            }),
            StreamEventBody::TurnCompleted(TurnCompletedData {
                sequence: 7,
                turn_id: "turn_7".into(),
            }),
            StreamEventBody::TurnCancelled(TurnCancelledData {
                sequence: 7,
                turn_id: "turn_7".into(),
            }),
            StreamEventBody::SessionCompleted,
            StreamEventBody::SubagentCompleted(SubagentCompletedData {
                background_task: None,
                call_id: "call".into(),
                output: "done".into(),
                subagent_name: "child".into(),
            }),
        ];
        for event in events {
            assert!(!scope.permits(&event));
        }
    }
}
