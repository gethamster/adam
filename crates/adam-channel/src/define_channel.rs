//! `define_channel` (`public/definitions/channel.ts`, `shared/channel-definition.ts`).

use std::future::Future;
use std::sync::Arc;

use adam_context::{SharedContext, build_callback_context_from};
use adam_definitions::channel::{
    ChannelCors, ChannelDelivery, ChannelDeliveryReplacement, DEFINE_CHANNEL_ADAPTER_KIND,
    HTTP_ADAPTER_KIND, normalize_channel_cors,
};
use adam_definitions::context::SessionContext;
use adam_protocol::{
    ActionPartialData, ActionResultData, ActionsRequestedData, ApprovalCandidateData,
    ApprovalSettledData, AuthorizationCompletedData, AuthorizationRequiredData, ChannelAudience,
    CompactionCompletedData, CompactionRequestedData, ContextClearedData, DeliverPayload,
    InputRequestedData, InputResolvedData, JsonObject, JsonValue, MessageAppendedData,
    MessageCompletedData, ReasoningAppendedData, ReasoningCompletedData, SessionFailedData,
    SessionWaitingData, StepInput, StreamEventBody, TurnCancelledData, TurnCompletedData,
    TurnFailedData, TurnPolicy, TurnStartedData,
};

use crate::BoxError;
use crate::BoxFuture;
use crate::adapter::{
    AdapterBehavior, AdapterInstrumentation, AudienceOnlyBehavior, AudienceProjector,
    ChannelAdapter, FetchFileContext, FetchFileFn, FetchFileResult, MetadataProjector,
    default_deliver_result,
};
use crate::adapter_context::{AdapterContext, SharedAdapterState};
use crate::audience::{AudienceContext, create_metadata_audience_projector};
use crate::channel_operations::ChannelReceiveContext;
use crate::compiled_channel::{Channel, CompiledChannel, ReceiveFn, ReceiveInput};
use crate::delivery::Delivery;
use crate::routes::RouteDefinition;
use crate::session::{SessionContinuation, SessionHandle};
use crate::upload_policy::{UploadPolicy, UploadPolicyInput, merge_upload_policy};

/// Channel context passed to event handlers and `deliver`: the channel-owned context `C` (built
/// by the definition's `context` factory) plus continuation routing, state and the live session.
#[derive(Clone)]
pub struct ChannelContext<C> {
    /// The value returned by the definition's `context()` factory (`()` when none).
    pub channel: Arc<C>,
    /// Mutable adapter state; writes are snapshotted at the step boundary.
    pub state: SharedAdapterState,
    /// Durable context accessor.
    pub ctx: SharedContext,
    pub session: SessionHandle,
}

impl<C> ChannelContext<C> {
    /// Continuation routing (`ChannelContinuationOps`).
    pub fn continuation(&self) -> Option<SessionContinuation> {
        self.session.continuation()
    }
    pub fn state_snapshot(&self) -> JsonObject {
        self.state.lock().clone()
    }
}

/// The `context(state, session)` factory.
pub type ContextFactory<C> =
    Arc<dyn Fn(SharedAdapterState, SessionHandle) -> Result<C, BoxError> + Send + Sync>;

/// The authored `deliver(payload, ctx)` hook: `None` preserves the original delivery; an
/// empty replacement explicitly drops it.
pub type DeliverFn<C> = Arc<
    dyn Fn(
            ChannelDelivery,
            ChannelContext<C>,
        ) -> BoxFuture<'static, Result<Option<ChannelDeliveryReplacement>, BoxError>>
        + Send
        + Sync,
>;

/// Handler for one lifecycle event: `(data, channel, ctx)`.
pub type EventHandler<T, C> = Arc<
    dyn Fn(
            T,
            ChannelContext<C>,
            Arc<dyn SessionContext>,
        ) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

/// Handler for `session.failed`: `(data, channel)` with no session context.
pub type SessionFailedHandler<C> = Arc<
    dyn Fn(SessionFailedData, ChannelContext<C>) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

/// The `metadata(state)` projector.
pub type MetadataFn = Arc<dyn Fn(&JsonObject) -> Result<JsonValue, BoxError> + Send + Sync>;

/// The `audience(input)` classifier.
pub type AudienceFn =
    Arc<dyn Fn(&AudienceContext) -> Result<ChannelAudience, BoxError> + Send + Sync>;

macro_rules! channel_events {
    ($( $field:ident : $name:literal => $variant:ident ( $data:ty ) ),* $(,)?) => {
        /// Optional handlers keyed by session lifecycle event name (`ChannelEvents`).
        pub struct ChannelEvents<C> {
            $( pub $field: Option<EventHandler<$data, C>>, )*
            /// The `session.failed` handler receives only `data` and the channel context.
            pub session_failed: Option<SessionFailedHandler<C>>,
            pub session_completed: Option<EventHandler<(), C>>,
        }

        impl<C> Default for ChannelEvents<C> {
            fn default() -> Self {
                Self {
                    $( $field: None, )*
                    session_failed: None,
                    session_completed: None,
                }
            }
        }

        impl<C> Clone for ChannelEvents<C> {
            fn clone(&self) -> Self {
                Self {
                    $( $field: self.$field.clone(), )*
                    session_failed: self.session_failed.clone(),
                    session_completed: self.session_completed.clone(),
                }
            }
        }

        impl<C: Send + Sync + 'static> ChannelEvents<C> {
            /// Event types with a declared handler, in `ChannelEvents` key order.
            pub fn declared(&self) -> Vec<&'static str> {
                let mut names = Vec::new();
                $( if self.$field.is_some() { names.push($name); } )*
                if self.session_failed.is_some() { names.push("session.failed"); }
                if self.session_completed.is_some() { names.push("session.completed"); }
                names
            }

            pub fn is_empty(&self) -> bool {
                self.declared().is_empty()
            }

            $(
                pub fn $field<F, Fut>(mut self, handler: F) -> Self
                where
                    F: Fn($data, ChannelContext<C>, Arc<dyn SessionContext>) -> Fut + Send + Sync + 'static,
                    Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
                {
                    self.$field = Some(Arc::new(move |data, channel, ctx| Box::pin(handler(data, channel, ctx))));
                    self
                }
            )*

            pub fn session_failed<F, Fut>(mut self, handler: F) -> Self
            where
                F: Fn(SessionFailedData, ChannelContext<C>) -> Fut + Send + Sync + 'static,
                Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
            {
                self.session_failed = Some(Arc::new(move |data, channel| Box::pin(handler(data, channel))));
                self
            }

            pub fn session_completed<F, Fut>(mut self, handler: F) -> Self
            where
                F: Fn((), ChannelContext<C>, Arc<dyn SessionContext>) -> Fut + Send + Sync + 'static,
                Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
            {
                self.session_completed = Some(Arc::new(move |data, channel, ctx| Box::pin(handler(data, channel, ctx))));
                self
            }

            /// Dispatches one event to its handler. `None` when no handler is declared.
            pub fn dispatch(
                &self,
                event: &StreamEventBody,
                channel: ChannelContext<C>,
                session_context: impl Fn() -> Result<Arc<dyn SessionContext>, BoxError>,
            ) -> Option<BoxFuture<'static, Result<(), BoxError>>> {
                match event {
                    $(
                        StreamEventBody::$variant(data) => self.$field.as_ref().map(|handler| {
                            let data = data.clone();
                            match session_context() {
                                Ok(ctx) => handler(data, channel, ctx),
                                Err(error) => Box::pin(async move { Err(error) }) as BoxFuture<'static, Result<(), BoxError>>,
                            }
                        }),
                    )*
                    StreamEventBody::SessionFailed(data) => self.session_failed.as_ref().map(|handler| handler(data.clone(), channel)),
                    StreamEventBody::SessionCompleted => self.session_completed.as_ref().map(|handler| {
                        match session_context() {
                            Ok(ctx) => handler((), channel, ctx),
                            Err(error) => Box::pin(async move { Err(error) }) as BoxFuture<'static, Result<(), BoxError>>,
                        }
                    }),
                    _ => None,
                }
            }
        }
    };
}

channel_events! {
    approval_candidate: "approval.candidate" => ApprovalCandidate(ApprovalCandidateData),
    approval_settled: "approval.settled" => ApprovalSettled(ApprovalSettledData),
    context_cleared: "context.cleared" => ContextCleared(ContextClearedData),
    compaction_requested: "compaction.requested" => CompactionRequested(CompactionRequestedData),
    compaction_completed: "compaction.completed" => CompactionCompleted(CompactionCompletedData),
    turn_started: "turn.started" => TurnStarted(TurnStartedData),
    actions_requested: "actions.requested" => ActionsRequested(ActionsRequestedData),
    action_partial: "action.partial" => ActionPartial(ActionPartialData),
    action_result: "action.result" => ActionResult(ActionResultData),
    message_completed: "message.completed" => MessageCompleted(MessageCompletedData),
    message_appended: "message.appended" => MessageAppended(MessageAppendedData),
    reasoning_appended: "reasoning.appended" => ReasoningAppended(ReasoningAppendedData),
    reasoning_completed: "reasoning.completed" => ReasoningCompleted(ReasoningCompletedData),
    input_requested: "input.requested" => InputRequested(InputRequestedData),
    input_resolved: "input.resolved" => InputResolved(InputResolvedData),
    turn_failed: "turn.failed" => TurnFailed(TurnFailedData),
    turn_completed: "turn.completed" => TurnCompleted(TurnCompletedData),
    turn_cancelled: "turn.cancelled" => TurnCancelled(TurnCancelledData),
    session_waiting: "session.waiting" => SessionWaiting(SessionWaitingData),
    authorization_required: "authorization.required" => AuthorizationRequired(AuthorizationRequiredData),
    authorization_completed: "authorization.completed" => AuthorizationCompleted(AuthorizationCompletedData),
}

/// The object passed to [`define_channel`]. `routes` is required; `state` seeds durable adapter
/// state, `context` builds the per-step `channel` argument for `events` and `deliver`, `events`
/// handle session lifecycle, `receive` accepts cross-channel handoffs, `fetch_file` stages
/// remote file URLs, `audience` classifies conversation visibility, and `metadata` projects
/// custom observability data.
pub struct ChannelDefinition<C = ()> {
    /// Policy used by message sends that do not provide an explicit override.
    pub turn_policy: Option<TurnPolicy>,
    pub deliver: Option<DeliverFn<C>>,
    pub state: Option<JsonObject>,
    /// CORS policy for this channel's HTTP routes.
    pub cors: Option<ChannelCors>,
    pub context: Option<ContextFactory<C>>,
    pub routes: Vec<RouteDefinition>,
    pub receive: Option<ReceiveFn>,
    pub events: ChannelEvents<C>,
    pub fetch_file: Option<FetchFileFn>,
    /// Optional final-bytes size and MIME limits, including adapter-resolved files.
    pub upload_policy: Option<UploadPolicyInput>,
    pub metadata: Option<MetadataFn>,
    pub audience: Option<AudienceFn>,
    /// Identifier of the adapter family this channel belongs to (`slack`, ...). Defaults to
    /// `http` for stateless channels and `defineChannel` for stateful ones.
    pub kind_hint: Option<String>,
}

impl<C> Default for ChannelDefinition<C> {
    fn default() -> Self {
        Self {
            turn_policy: None,
            deliver: None,
            state: None,
            cors: None,
            context: None,
            routes: Vec::new(),
            receive: None,
            events: ChannelEvents::default(),
            fetch_file: None,
            upload_policy: None,
            metadata: None,
            audience: None,
            kind_hint: None,
        }
    }
}

impl<C: Send + Sync + 'static> ChannelDefinition<C> {
    pub fn new(routes: Vec<RouteDefinition>) -> Self {
        Self {
            routes,
            ..Default::default()
        }
    }
    pub fn routes(mut self, routes: Vec<RouteDefinition>) -> Self {
        self.routes = routes;
        self
    }
    pub fn turn_policy(mut self, policy: TurnPolicy) -> Self {
        self.turn_policy = Some(policy);
        self
    }
    pub fn cors(mut self, cors: impl Into<ChannelCors>) -> Self {
        self.cors = Some(cors.into());
        self
    }
    pub fn state(mut self, state: impl serde::Serialize) -> Self {
        let value = serde_json::to_value(state).expect("serializable state");
        self.state = Some(match value {
            JsonValue::Object(object) => object,
            _ => JsonObject::new(),
        });
        self
    }
    pub fn context<F>(mut self, factory: F) -> Self
    where
        F: Fn(SharedAdapterState, SessionHandle) -> Result<C, BoxError> + Send + Sync + 'static,
    {
        self.context = Some(Arc::new(factory));
        self
    }
    pub fn deliver<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(ChannelDelivery, ChannelContext<C>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<ChannelDeliveryReplacement>, BoxError>> + Send + 'static,
    {
        self.deliver = Some(Arc::new(move |payload, ctx| Box::pin(f(payload, ctx))));
        self
    }
    pub fn events(mut self, events: ChannelEvents<C>) -> Self {
        self.events = events;
        self
    }
    pub fn receive<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(ReceiveInput, ChannelReceiveContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Delivery, BoxError>> + Send + 'static,
    {
        let receive: crate::compiled_channel::ReceiveFn = Arc::new(move |input, ctx| {
            if let Err(error) = ctx.require_delivery_publication() {
                return Box::pin(async move { Err(error) });
            }
            if let Err(error) = adam_protocol::validate_session_history(
                input.history.as_deref().unwrap_or_default(),
            ) {
                return Box::pin(async move { Err(Box::new(error) as BoxError) });
            }
            Box::pin(f(input, ctx))
        });
        self.receive = Some(receive);
        self
    }
    pub fn fetch_file<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(String, Option<FetchFileContext>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<FetchFileResult>, BoxError>> + Send + 'static,
    {
        self.fetch_file = Some(Arc::new(move |url, context| Box::pin(f(url, context))));
        self
    }
    pub fn upload_policy(mut self, policy: UploadPolicyInput) -> Self {
        self.upload_policy = Some(policy);
        self
    }
    pub fn metadata<F>(mut self, f: F) -> Self
    where
        F: Fn(&JsonObject) -> Result<JsonValue, BoxError> + Send + Sync + 'static,
    {
        self.metadata = Some(Arc::new(f));
        self
    }
    pub fn audience<F>(mut self, f: F) -> Self
    where
        F: Fn(&AudienceContext) -> Result<ChannelAudience, BoxError> + Send + Sync + 'static,
    {
        self.audience = Some(Arc::new(f));
        self
    }
    pub fn kind_hint(mut self, kind: impl Into<String>) -> Self {
        self.kind_hint = Some(kind.into());
        self
    }
}

/// Error raised when a channel definition is invalid (CORS options).
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct DefineChannelError(pub String);

/// Builds a [`Channel`] from a [`ChannelDefinition`]. The file path supplies the channel name;
/// there is no `name` field.
pub fn define_channel<C: Send + Sync + 'static>(definition: ChannelDefinition<C>) -> Channel {
    try_define_channel(definition).unwrap_or_else(|error| panic!("{error}"))
}

/// [`define_channel`] returning CORS normalization errors instead of panicking.
pub fn try_define_channel<C: Send + Sync + 'static>(
    definition: ChannelDefinition<C>,
) -> Result<Channel, DefineChannelError> {
    let cors = normalize_channel_cors(definition.cors.as_ref())
        .map_err(|error| DefineChannelError(error.to_string()))?;
    let has_state = definition.state.is_some();
    let event_names = definition.events.declared();
    let routes = definition.routes.clone();
    let receive = definition.receive.clone();
    let turn_policy = definition.turn_policy;
    let upload_policy = definition
        .upload_policy
        .clone()
        .map(|input| merge_upload_policy(input, None))
        .transpose()
        .map_err(|error| DefineChannelError(error.to_string()))?;
    let adapter = build_adapter(definition, upload_policy);
    let mut compiled = CompiledChannel::new(routes, adapter, cors, receive, turn_policy);
    compiled.has_state = has_state;
    compiled.event_names = event_names;
    Ok(Arc::new(compiled))
}

/// The behavior of a `define_channel` adapter.
struct DefinedChannelBehavior<C> {
    context: Option<ContextFactory<C>>,
    deliver: Option<DeliverFn<C>>,
    events: ChannelEvents<C>,
    fetch_file: Option<FetchFileFn>,
    instrumentation: AdapterInstrumentation,
    event_types: Vec<&'static str>,
}

impl<C: Send + Sync + 'static> DefinedChannelBehavior<C> {
    fn channel_context(&self, base: &AdapterContext) -> Result<ChannelContext<C>, BoxError> {
        let state = base.state.clone();
        let session = base.session.clone();
        let factory = self.context.clone();
        let channel = base.extension::<C>(move || match factory {
            Some(factory) => factory(state, session),
            None => Err("channel context factory missing".into()),
        });
        let channel = match channel {
            Ok(channel) => channel,
            Err(error) if self.context.is_none() => {
                // `C` is a unit-like marker without a factory: only `()` is supported.
                return Err(format!(
                    "define_channel: no context() factory for the channel context type ({error})"
                )
                .into());
            }
            Err(error) => return Err(error),
        };
        Ok(ChannelContext {
            channel,
            state: base.state.clone(),
            ctx: base.ctx.clone(),
            session: base.session.clone(),
        })
    }
}

impl<C: Send + Sync + 'static> AdapterBehavior for DefinedChannelBehavior<C> {
    fn has_deliver(&self) -> bool {
        true
    }

    fn deliver<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<Option<StepInput>, BoxError>> {
        Box::pin(async move { Ok(self.deliver_with_source_indices(payload, ctx).await?.input) })
    }

    fn deliver_with_source_indices<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<crate::adapter::AdapterDelivery, BoxError>> {
        Box::pin(async move {
            let replacement = match &self.deliver {
                Some(deliver) => {
                    let channel = self.channel_context(ctx)?;
                    deliver(
                        ChannelDelivery {
                            message: payload.message.clone(),
                            input_responses: payload.input_responses.clone(),
                            context: payload.context.clone(),
                            history: payload.history.clone(),
                            output_schema: payload.output_schema.clone(),
                            answer_text: adam_protocol::read_input_text(&payload.extra),
                            state: payload.state.clone(),
                        },
                        channel,
                    )
                    .await?
                }
                None => None,
            };
            let answer_text = replacement
                .as_ref()
                .and_then(|replacement| replacement.answer_text.clone())
                .or_else(|| adam_protocol::read_input_text(&payload.extra));
            let original_projection = replacement.is_none();
            let public_payload = replacement.map(|replacement| DeliverPayload {
                message: replacement.message,
                input_responses: replacement.input_responses,
                context: replacement.context,
                history: replacement.history,
                output_schema: replacement.output_schema,
                ..Default::default()
            });
            // Project before restoring private context: an explicit empty replacement must
            // remain a drop even when the original delivery carried private client context.
            let Some(mut delivered) =
                default_deliver_result(public_payload.as_ref().unwrap_or(payload))
            else {
                return Ok(crate::adapter::AdapterDelivery {
                    input: None,
                    source_indices: None,
                });
            };
            delivered.client_context = adam_protocol::read_client_context(&payload.extra);
            let original_is_text =
                matches!(payload.message, Some(adam_protocol::UserContent::Text(_)));
            let delivered_is_text =
                matches!(delivered.message, Some(adam_protocol::UserContent::Text(_)));
            delivered.input_text = (original_is_text && delivered_is_text)
                .then_some(answer_text)
                .flatten();
            delivered.text_responses_disabled |= !original_is_text && delivered_is_text;
            Ok(crate::adapter::AdapterDelivery {
                input: Some(delivered),
                source_indices: original_projection
                    .then(|| crate::adapter::DeliveryInputIndices::identity(payload)),
            })
        })
    }

    fn event_types(&self) -> Vec<&'static str> {
        self.event_types.clone()
    }

    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let channel = self.channel_context(ctx)?;
            match self.events.dispatch(event, channel, || {
                let callback = {
                    let receiver = ctx.ctx.lock();
                    build_callback_context_from(&*receiver)?
                };
                Ok(Arc::new(callback) as Arc<dyn SessionContext>)
            }) {
                Some(future) => future.await,
                None => Ok(()),
            }
        })
    }

    fn has_adapter_context_factory(&self) -> bool {
        true
    }

    fn fetch_file(&self) -> Option<FetchFileFn> {
        self.fetch_file.clone()
    }

    fn instrumentation(&self) -> AdapterInstrumentation {
        self.instrumentation.clone()
    }
}

/// `()` channel context: built without a factory.
fn unit_context_factory<C: Send + Sync + 'static>() -> Option<ContextFactory<C>> {
    use std::any::TypeId;
    if TypeId::of::<C>() == TypeId::of::<()>() {
        Some(Arc::new(|_, _| {
            let unit: Box<dyn std::any::Any> = Box::new(());
            unit.downcast::<C>()
                .map(|boxed| *boxed)
                .map_err(|_| "unreachable: unit context".into())
        }))
    } else {
        None
    }
}

fn build_adapter<C: Send + Sync + 'static>(
    definition: ChannelDefinition<C>,
    upload_policy: Option<UploadPolicy>,
) -> ChannelAdapter {
    let has_state = definition.state.is_some();
    let has_context = definition.context.is_some();
    let has_fetch_file = definition.fetch_file.is_some();
    let has_metadata = definition.metadata.is_some();
    let has_behavior = has_state
        || has_context
        || has_metadata
        || upload_policy.is_some()
        || definition.deliver.is_some();
    let has_event_handlers = !definition.events.is_empty();
    let legacy_audience_kind = definition
        .kind_hint
        .clone()
        .unwrap_or_else(|| DEFINE_CHANNEL_ADAPTER_KIND.to_string());

    if !has_behavior && !has_event_handlers && !has_fetch_file {
        let kind = definition
            .kind_hint
            .clone()
            .unwrap_or_else(|| HTTP_ADAPTER_KIND.to_string());
        return match definition.audience {
            None => ChannelAdapter::bare(kind),
            Some(audience) => ChannelAdapter::new(
                kind,
                None,
                Arc::new(AudienceOnlyBehavior {
                    audience: audience as AudienceProjector,
                }),
            ),
        };
    }

    let metadata_projector: Option<MetadataProjector> =
        definition.metadata.clone().map(|metadata| {
            Arc::new(move |state: Option<&JsonObject>| {
                let empty = JsonObject::new();
                let projected = metadata(state.unwrap_or(&empty))?;
                Ok(match projected {
                    JsonValue::Object(mut object) => {
                        object.remove("audience");
                        JsonValue::Object(object)
                    }
                    other => other,
                })
            }) as MetadataProjector
        });
    let audience_projector: Option<AudienceProjector> =
        match (&definition.audience, &definition.metadata) {
            (Some(audience), _) => Some(audience.clone() as AudienceProjector),
            (None, Some(metadata)) => Some(create_metadata_audience_projector(
                legacy_audience_kind,
                Arc::new({
                    let metadata = metadata.clone();
                    move |state: Option<&JsonObject>| {
                        let empty = JsonObject::new();
                        metadata(state.unwrap_or(&empty))
                    }
                }),
            )),
            (None, None) => None,
        };

    let event_types = definition.events.declared();
    let behavior = DefinedChannelBehavior {
        context: definition.context.or_else(unit_context_factory::<C>),
        deliver: definition.deliver,
        events: definition.events,
        fetch_file: definition.fetch_file,
        instrumentation: AdapterInstrumentation {
            metadata: metadata_projector,
            audience: audience_projector,
        },
        event_types,
    };
    let adapter = ChannelAdapter::new(
        definition
            .kind_hint
            .unwrap_or_else(|| DEFINE_CHANNEL_ADAPTER_KIND.to_string()),
        Some(definition.state.unwrap_or_default()),
        Arc::new(behavior),
    );
    match upload_policy {
        Some(policy) => adapter.with_upload_policy(policy),
        None => adapter,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::ChannelResponse;
    use crate::routes::post;
    use adam_definitions::channel::ChannelExport;
    use http::StatusCode;

    fn routes() -> Vec<RouteDefinition> {
        vec![post("/hook", |_, _| async {
            Ok(ChannelResponse::new(StatusCode::OK))
        })]
    }

    #[test]
    fn stateless_channels_use_the_http_adapter_kind() {
        let channel = define_channel(ChannelDefinition::<()>::new(routes()));
        assert_eq!(channel.adapter.kind, "http");
        assert!(!channel.adapter.carries_behavior());
        assert_eq!(channel.adapter.state, None);
        let described = channel.describe();
        assert_eq!(described.routes.len(), 1);
        assert_eq!(described.adapter_kind, "http");
        assert!(!described.has_state);
    }

    #[test]
    fn stateful_channels_get_the_define_channel_kind_and_behavior() {
        let channel = define_channel(
            ChannelDefinition::<()>::new(routes())
                .state(serde_json::json!({ "count": 0 }))
                .events(ChannelEvents::default().session_failed(|_, _| async { Ok(()) })),
        );
        assert_eq!(channel.adapter.kind, "defineChannel");
        assert!(channel.adapter.carries_behavior());
        assert_eq!(channel.adapter.state.as_ref().unwrap()["count"], 0);
        assert_eq!(channel.event_names, vec!["session.failed"]);
        assert_eq!(channel.route_signature().unwrap(), "POST /hook");
    }

    #[test]
    fn kind_hint_overrides_the_default_kind() {
        let channel = define_channel(ChannelDefinition::<()>::new(routes()).kind_hint("slack"));
        assert_eq!(channel.adapter.kind, "slack");
    }

    #[test]
    fn audience_only_channels_stay_behaviorless() {
        let channel = define_channel(
            ChannelDefinition::<()>::new(routes()).audience(|_| Ok(ChannelAudience::Public)),
        );
        assert_eq!(channel.adapter.kind, "http");
        assert!(!channel.adapter.carries_behavior());
        assert!(channel.adapter.instrumentation().audience.is_some());
    }

    #[test]
    fn invalid_cors_is_rejected() {
        let error = try_define_channel(ChannelDefinition::<()>::new(routes()).cors(
            ChannelCors::Options(adam_definitions::channel::ChannelCorsOptions {
                origin: Some(adam_definitions::channel::CorsOrigin::List(vec![
                    String::new(),
                ])),
                ..Default::default()
            }),
        ))
        .unwrap_err();
        assert!(error.to_string().contains("cors.origin"));
    }
}

#[cfg(test)]
#[path = "define_channel_eve_tests.rs"]
mod define_channel_eve_tests;
