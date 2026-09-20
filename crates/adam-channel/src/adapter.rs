//! Channel adapters (`channel/adapter.ts`).
//!
//! An adapter is a durable `kind` discriminator, an optional JSON state snapshot, and a bundle of
//! behavior functions ([`AdapterBehavior`]). The runtime serializes `{ kind, state }` at step
//! boundaries and re-attaches the behavior from the [`crate::registry::RuntimeAdapterRegistry`]
//! on rehydration (`{ ...adapterConfig, state }`).

use std::sync::Arc;

use adam_protocol::{
    ChannelAudience, DeliverPayload, JsonObject, JsonValue, SessionWaitingData, StepInput,
    StreamEventBody, read_client_context,
};
use bytes::Bytes;

use crate::activity_renderer::ChannelActivityPresentation;
use crate::adapter_context::AdapterContext;
use crate::audience::AudienceContext;
use crate::{BoxError, BoxFuture};

/// Enriched return shape from a channel's `fetch_file` function. Return only `bytes` when
/// nothing else is known; `media_type` / `filename` override the values the channel populated at
/// ingestion time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchFileResult {
    pub bytes: Bytes,
    pub media_type: Option<String>,
    pub filename: Option<String>,
}

impl From<Bytes> for FetchFileResult {
    fn from(bytes: Bytes) -> Self {
        Self {
            bytes,
            media_type: None,
            filename: None,
        }
    }
}

impl From<Vec<u8>> for FetchFileResult {
    fn from(bytes: Vec<u8>) -> Self {
        Bytes::from(bytes).into()
    }
}

/// Runtime context supplied while resolving a channel-owned file URL.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FetchFileContext {
    pub state: JsonObject,
}

/// Fetches bytes for a URL encountered in a file part. `Ok(None)` lets the URL pass through to
/// the model provider unchanged.
pub type FetchFileFn = Arc<
    dyn Fn(
            String,
            Option<FetchFileContext>,
        ) -> BoxFuture<'static, Result<Option<FetchFileResult>, BoxError>>
        + Send
        + Sync,
>;

/// Projects adapter state into instrumentation metadata (`ChannelInstrumentationMetadataProjector`).
pub type MetadataProjector =
    Arc<dyn Fn(Option<&JsonObject>) -> Result<JsonValue, BoxError> + Send + Sync>;

/// Classifies who can observe the originating conversation (`ChannelAudienceProjector`).
pub type AudienceProjector =
    Arc<dyn Fn(&AudienceContext) -> Result<ChannelAudience, BoxError> + Send + Sync>;

/// Framework-owned observability projection hooks for an adapter.
#[derive(Clone, Default)]
pub struct AdapterInstrumentation {
    pub metadata: Option<MetadataProjector>,
    pub audience: Option<AudienceProjector>,
}

impl AdapterInstrumentation {
    pub fn is_empty(&self) -> bool {
        self.metadata.is_none() && self.audience.is_none()
    }
}

/// The behavior half of a [`ChannelAdapter`]. Every method has a no-op default so a bare
/// discriminator adapter (`{ kind }`) needs no implementation.
pub trait AdapterBehavior: Send + Sync {
    /// Whether this adapter declares its own `deliver` hook.
    fn has_deliver(&self) -> bool {
        false
    }

    /// Inbound hook: fires once per delivery before the harness starts. Return `Some` to override
    /// the input the harness sees, or `None` for the default payload projection.
    fn deliver<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        _ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<Option<StepInput>, BoxError>> {
        Box::pin(async move { Ok(default_deliver_result(payload)) })
    }

    /// Event types this adapter declares a handler for.
    fn event_types(&self) -> Vec<&'static str> {
        Vec::new()
    }

    /// Runs the handler for one outbound event, if declared. Side effects only.
    fn on_event<'a>(
        &'a self,
        _event: &'a StreamEventBody,
        _ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }

    /// Whether this adapter builds a custom per-step context (`createAdapterContext`).
    fn has_adapter_context_factory(&self) -> bool {
        false
    }

    fn fetch_file(&self) -> Option<FetchFileFn> {
        None
    }

    fn instrumentation(&self) -> AdapterInstrumentation {
        AdapterInstrumentation::default()
    }
}

/// Behaviorless adapter: a bare discriminator.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoBehavior;

impl AdapterBehavior for NoBehavior {}

/// Discriminator + audience-only adapter (the `defineChannel` fast path with an `audience`
/// hook but no other behavior).
pub struct AudienceOnlyBehavior {
    pub audience: AudienceProjector,
}

impl AdapterBehavior for AudienceOnlyBehavior {
    fn instrumentation(&self) -> AdapterInstrumentation {
        AdapterInstrumentation {
            metadata: None,
            audience: Some(self.audience.clone()),
        }
    }
}

/// Plain-object channel adapter with durable state, an optional inbound delivery hook, event
/// handlers, and optional attachment resolution.
#[derive(Clone)]
pub struct ChannelAdapter {
    /// Stable durable identifier for serialization across step boundaries. Unique across all
    /// adapters visible to one runtime bundle.
    pub kind: String,
    /// Initial / current state. `None` for bare discriminators.
    pub state: Option<JsonObject>,
    pub behavior: Arc<dyn AdapterBehavior>,
    /// Hidden activity presentation stamped by channel wrappers (`Symbol.for(...)` in eve).
    pub activity_presentation: Option<Arc<ChannelActivityPresentation>>,
}

impl std::fmt::Debug for ChannelAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelAdapter")
            .field("kind", &self.kind)
            .field("state", &self.state)
            .field("has_deliver", &self.behavior.has_deliver())
            .field("event_types", &self.behavior.event_types())
            .field(
                "has_activity_presentation",
                &self.activity_presentation.is_some(),
            )
            .finish()
    }
}

impl ChannelAdapter {
    /// A bare discriminator adapter.
    pub fn bare(kind: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            state: None,
            behavior: Arc::new(NoBehavior),
            activity_presentation: None,
        }
    }

    pub fn new(
        kind: impl Into<String>,
        state: Option<JsonObject>,
        behavior: Arc<dyn AdapterBehavior>,
    ) -> Self {
        Self {
            kind: kind.into(),
            state,
            behavior,
            activity_presentation: None,
        }
    }

    /// Rehydrates this adapter config with a serialized state (`{ ...config, state }`).
    pub fn with_state(&self, state: JsonObject) -> Self {
        Self {
            kind: self.kind.clone(),
            state: Some(state),
            behavior: self.behavior.clone(),
            activity_presentation: self.activity_presentation.clone(),
        }
    }

    /// `{ ...adapter, state: { ...adapter.state, ...patch } }`.
    pub fn merge_state(&self, patch: &JsonObject) -> Self {
        let mut state = self.state.clone().unwrap_or_default();
        for (key, value) in patch {
            state.insert(key.clone(), value.clone());
        }
        self.with_state(state)
    }

    /// Whether the adapter carries any authored behavior beyond the bare `kind` (and `state`).
    pub fn carries_behavior(&self) -> bool {
        self.activity_presentation.is_some()
            || self.behavior.has_deliver()
            || self.behavior.fetch_file().is_some()
            || self.behavior.has_adapter_context_factory()
            || !self.behavior.event_types().is_empty()
    }

    /// The `{ kind, state }` snapshot written to durable context.
    pub fn serialize(&self) -> adam_context::keys::SerializedChannelAdapter {
        adam_context::keys::SerializedChannelAdapter {
            kind: self.kind.clone(),
            state: self.state.clone().unwrap_or_default(),
        }
    }

    pub fn instrumentation(&self) -> AdapterInstrumentation {
        self.behavior.instrumentation()
    }

    pub fn fetch_file(&self) -> Option<FetchFileFn> {
        self.behavior.fetch_file()
    }
}

/// Returns the durable kind for an adapter (`getAdapterKind`).
pub fn get_adapter_kind(adapter: &ChannelAdapter) -> &str {
    &adapter.kind
}

/// Produces the default [`StepInput`] when no custom adapter `deliver` hook is defined
/// (`defaultDeliverResult`).
///
/// Passes through both `message` and `inputResponses` so tool-approval responses reach the
/// harness even when the channel has no bespoke deliver logic.
pub fn default_deliver_result(payload: &DeliverPayload) -> Option<StepInput> {
    let client_context = read_client_context(&payload.extra);
    if let Some(message) = &payload.message {
        return Some(
            StepInput {
                input_responses: payload.input_responses.clone(),
                message: Some(message.clone()),
                context: payload.context.clone(),
                output_schema: payload.output_schema.clone(),
                ..Default::default()
            }
            .with_client_context(client_context),
        );
    }
    if let Some(responses) = &payload.input_responses
        && !responses.is_empty()
    {
        return Some(
            StepInput {
                input_responses: Some(responses.clone()),
                context: payload.context.clone(),
                output_schema: payload.output_schema.clone(),
                ..Default::default()
            }
            .with_client_context(client_context),
        );
    }
    let has_context = payload
        .context
        .as_ref()
        .is_some_and(|context| !context.is_empty());
    let has_client_context = client_context
        .as_ref()
        .is_some_and(|context| !context.is_empty());
    if has_context || has_client_context {
        return Some(
            StepInput {
                context: payload.context.clone(),
                output_schema: payload.output_schema.clone(),
                ..Default::default()
            }
            .with_client_context(client_context),
        );
    }
    if let Some(schema) = &payload.output_schema {
        return Some(StepInput {
            output_schema: Some(schema.clone()),
            ..Default::default()
        });
    }
    None
}

/// Calls an adapter's event handler for a given event (`callAdapterEventHandler`). Throwing
/// handlers are logged and swallowed so a downstream delivery failure does not corrupt the event
/// stream write path. Returns the event with the waiting continuation token filled in.
pub async fn call_adapter_event_handler(
    adapter: &ChannelAdapter,
    event: &StreamEventBody,
    ctx: &AdapterContext,
) -> StreamEventBody {
    let event_for_handler = with_waiting_continuation_token(event, ctx);
    if adapter
        .behavior
        .event_types()
        .contains(&event_for_handler.event_type())
        && let Err(error) = adapter.behavior.on_event(&event_for_handler, ctx).await
    {
        tracing::error!(
            adapter_kind = %adapter.kind,
            event_type = event.event_type(),
            error = %error,
            "adapter event handler threw — event swallowed"
        );
    }
    with_waiting_continuation_token(&event_for_handler, ctx)
}

fn with_waiting_continuation_token(
    event: &StreamEventBody,
    ctx: &AdapterContext,
) -> StreamEventBody {
    match event {
        StreamEventBody::SessionWaiting(data) => {
            StreamEventBody::SessionWaiting(SessionWaitingData {
                continuation_token: ctx
                    .session
                    .continuation()
                    .map(|continuation| continuation.token)
                    .unwrap_or_else(|| ctx.session.id()),
                wait: data.wait,
            })
        }
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{InputResponse, UserContent};

    #[test]
    fn default_deliver_result_projects_payloads() {
        let empty = DeliverPayload::default();
        assert_eq!(default_deliver_result(&empty), None);

        let message = DeliverPayload {
            message: Some(UserContent::text("hi")),
            context: Some(vec!["ctx".into()]),
            ..Default::default()
        };
        let projected = default_deliver_result(&message).unwrap();
        assert_eq!(projected.message, Some(UserContent::text("hi")));
        assert_eq!(projected.context, Some(vec!["ctx".to_string()]));

        let responses = DeliverPayload {
            input_responses: Some(vec![InputResponse {
                request_id: "r1".into(),
                option_id: Some("yes".into()),
                text: None,
            }]),
            ..Default::default()
        };
        let projected = default_deliver_result(&responses).unwrap();
        assert_eq!(projected.message, None);
        assert_eq!(projected.input_responses.unwrap().len(), 1);

        let mut extra = JsonObject::new();
        adam_protocol::attach_client_context(&mut extra, Some(&["client".to_string()]));
        let client_only = DeliverPayload {
            extra,
            ..Default::default()
        };
        let projected = default_deliver_result(&client_only).unwrap();
        assert_eq!(projected.client_context, Some(vec!["client".to_string()]));

        let schema_only = DeliverPayload {
            output_schema: Some(JsonObject::new()),
            ..Default::default()
        };
        assert!(
            default_deliver_result(&schema_only)
                .unwrap()
                .output_schema
                .is_some()
        );
    }

    #[test]
    fn bare_adapters_carry_no_behavior() {
        let adapter = ChannelAdapter::bare("http");
        assert!(!adapter.carries_behavior());
        let rehydrated = adapter.with_state(JsonObject::new());
        assert_eq!(rehydrated.kind, "http");
        let merged =
            rehydrated.merge_state(&serde_json::from_value(serde_json::json!({"a": 1})).unwrap());
        assert_eq!(merged.state.unwrap()["a"], 1);
    }
}
