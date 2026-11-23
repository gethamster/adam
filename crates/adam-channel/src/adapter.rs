//! Channel adapters (`channel/adapter.ts`).
//!
//! An adapter is a durable `kind` discriminator, an optional JSON state snapshot, and a bundle of
//! behavior functions ([`AdapterBehavior`]). The runtime serializes `{ kind, state }` at step
//! boundaries and re-attaches the behavior from the [`crate::registry::RuntimeAdapterRegistry`]
//! on rehydration (`{ ...adapterConfig, state }`).

use std::error::Error;
use std::fmt;
use std::sync::Arc;

use adam_context::ContextReaderExt;
use adam_protocol::{
    ChannelAudience, DeliverPayload, JsonObject, JsonValue, SessionWaitingData, StepInput,
    StreamEventBody, read_client_context,
};
use bytes::Bytes;

use crate::activity_renderer::ChannelActivityPresentation;
use crate::adapter_context::AdapterContext;
use crate::audience::AudienceContext;
use crate::upload_policy::UploadPolicy;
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

/// Positional data returned by native delivery code, never accepted from channel JSON.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeliveryInputIndices {
    pub message: bool,
    /// One original payload response index for each returned response; None is generated.
    pub input_responses: Vec<Option<usize>>,
}
impl DeliveryInputIndices {
    pub fn identity(payload: &DeliverPayload) -> Self {
        Self {
            message: payload.message.is_some(),
            input_responses: (0..payload.input_responses.as_ref().map_or(0, Vec::len))
                .map(Some)
                .collect(),
        }
    }
}
#[derive(Clone, Debug)]
pub struct AdapterDelivery {
    pub input: Option<StepInput>,
    pub source_indices: Option<DeliveryInputIndices>,
}

/// The behavior half of a [`ChannelAdapter`]. Every method has a no-op default so a bare
/// discriminator adapter (`{ kind }`) needs no implementation.
pub trait AdapterBehavior: Send + Sync {
    /// Whether this adapter declares its own `deliver` hook.
    fn has_deliver(&self) -> bool {
        false
    }

    /// Native inbound hook: fires once per delivery before the harness starts. `Some` supplies
    /// the resolved Harness input; `None` drops the delivery. Authored definitions translate
    /// their public no-replacement contract at the `define_channel` boundary.
    fn deliver<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        _ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<Option<StepInput>, BoxError>> {
        Box::pin(async move { Ok(default_deliver_result(payload)) })
    }

    /// Optional native coordinate bridge. Custom hooks supply exact positions after filtering
    /// or reordering; generated/unmapped output cannot acquire human-answer permission.
    fn deliver_with_source_indices<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<AdapterDelivery, BoxError>> {
        Box::pin(async move {
            Ok(AdapterDelivery {
                input: self.deliver(payload, ctx).await?,
                source_indices: None,
            })
        })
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
    /// Native final-bytes policy, rebound from the owning adapter registry after deserialization.
    pub upload_policy: Option<UploadPolicy>,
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
            upload_policy: None,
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
            upload_policy: None,
            activity_presentation: None,
        }
    }

    /// Rehydrates this adapter config with a serialized state (`{ ...config, state }`).
    pub fn with_state(&self, state: JsonObject) -> Self {
        Self {
            kind: self.kind.clone(),
            state: Some(state),
            behavior: self.behavior.clone(),
            upload_policy: self.upload_policy.clone(),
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

    /// Applies the channel's merged policy to every final file staged by the harness.
    pub fn with_upload_policy(self, upload_policy: UploadPolicy) -> Self {
        Self {
            upload_policy: Some(upload_policy),
            ..self
        }
    }

    /// Whether the adapter carries any authored behavior beyond the bare `kind` (and `state`).
    pub fn carries_behavior(&self) -> bool {
        self.activity_presentation.is_some()
            || self.upload_policy.is_some()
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
                input_text: matches!(message, adam_protocol::UserContent::Text(_))
                    .then(|| adam_protocol::read_input_text(&payload.extra))
                    .flatten(),
                context: payload.context.clone(),
                history: payload.history.clone(),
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
                history: payload.history.clone(),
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
    if has_context || has_client_context || payload.history.as_ref().is_some_and(|h| !h.is_empty())
    {
        return Some(
            StepInput {
                context: payload.context.clone(),
                history: payload.history.clone(),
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

/// A trusted channel handler could not establish a boundary required for execution.
///
/// This runtime-only marker is never reconstructed from event JSON. Use a fixed, safe message:
/// credentials and backend error causes must not cross into the session stream or model history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChannelBoundaryError {
    message: &'static str,
}

impl ChannelBoundaryError {
    /// Creates a boundary failure with a safe, static message and no backend cause.
    pub const fn new(message: &'static str) -> Self {
        Self { message }
    }
}

impl fmt::Display for ChannelBoundaryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message)
    }
}

impl Error for ChannelBoundaryError {}

/// A critical handler failure together with the event normalized by that handler.
#[derive(Debug)]
pub struct AdapterEventFailure {
    pub event: StreamEventBody,
    pub error: ChannelBoundaryError,
}

fn channel_boundary_error(error: &(dyn Error + 'static)) -> Option<ChannelBoundaryError> {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(boundary) = error.downcast_ref::<ChannelBoundaryError>() {
            return Some(*boundary);
        }
        current = error.source();
    }
    None
}

/// Calls an adapter handler and normalizes its event, including waiting continuation aliases.
///
/// Ordinary delivery failures are logged and swallowed. A trusted [`ChannelBoundaryError`]
/// propagates with the normalized event so the caller can persist it before stopping execution.
/// Only the marker's safe message is retained, even when another error wraps it.
pub async fn call_adapter_event_handler(
    adapter: &ChannelAdapter,
    event: &StreamEventBody,
    ctx: &AdapterContext,
) -> Result<StreamEventBody, AdapterEventFailure> {
    let event_for_handler = with_waiting_continuation_token(event, ctx);
    if adapter
        .behavior
        .event_types()
        .contains(&event_for_handler.event_type())
        && let Err(error) = adapter.behavior.on_event(&event_for_handler, ctx).await
    {
        if let Some(error) = channel_boundary_error(error.as_ref()) {
            return Err(AdapterEventFailure {
                event: with_waiting_continuation_token(&event_for_handler, ctx),
                error,
            });
        }
        let continuation = ctx
            .ctx
            .lock()
            .get(&adam_context::keys::CONTINUATION_TOKEN_KEY)
            .cloned();
        let local_continuation = ctx.session.continuation().map(|address| address.token);
        // This private framework state is read only to omit known secrets from diagnostics.
        // It never authorizes a resume or changes the error/control path.
        let state = ctx.state_snapshot();
        let parent = (adapter.kind == "subagent")
            .then(|| {
                state
                    .get("parentContinuationToken")
                    .and_then(JsonValue::as_str)
            })
            .flatten();
        let capabilities: Vec<&str> = [
            continuation.as_deref(),
            local_continuation.as_deref(),
            parent,
        ]
        .into_iter()
        .flatten()
        .filter(|token| !token.is_empty())
        .collect();
        let diagnostic = if capabilities.is_empty()
            || (adapter.kind == "subagent" && parent.is_none_or(str::is_empty))
        {
            crate::capability_error::format_capability_error(
                &std::io::Error::other(
                    "Adapter event handler failed without a bound continuation.",
                ),
                &[],
            )
        } else {
            crate::capability_error::format_capability_error(error.as_ref(), &capabilities)
        };
        tracing::error!(
            adapter_kind = %adapter.kind,
            event_type = event.event_type(),
            error_id = %diagnostic.error_id,
            error = %diagnostic.message,
            error_detail = %diagnostic.detail,
            "adapter event handler threw — event swallowed"
        );
    }
    Ok(with_waiting_continuation_token(&event_for_handler, ctx))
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
    use adam_context::ContextReaderExt;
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

    // Ported 1:1 from eve `channel/adapter.test.ts`.

    struct FetchBehavior(fn(String) -> Option<FetchFileResult>);

    impl AdapterBehavior for FetchBehavior {
        fn fetch_file(&self) -> Option<FetchFileFn> {
            let f = self.0;
            Some(Arc::new(move |url, _ctx| {
                Box::pin(async move { Ok(f(url)) })
            }))
        }
    }

    async fn fetch(adapter: &ChannelAdapter, url: &str) -> Option<FetchFileResult> {
        (adapter.fetch_file().unwrap())(url.to_string(), None)
            .await
            .unwrap()
    }

    #[test]
    fn treats_the_fetch_file_field_as_optional() {
        assert!(ChannelAdapter::bare("noop").fetch_file().is_none());
    }

    #[tokio::test]
    async fn accepts_a_fetch_file_function_that_returns_a_buffer() {
        let adapter = ChannelAdapter::new(
            "custom",
            None,
            Arc::new(FetchBehavior(|url| {
                Some(format!("url={url}").into_bytes().into())
            })),
        );
        let result = fetch(&adapter, "https://example.com/file").await.unwrap();
        assert_eq!(&result.bytes[..], b"url=https://example.com/file");
    }

    #[tokio::test]
    async fn accepts_a_fetch_file_function_that_returns_a_fetch_file_result() {
        let adapter = ChannelAdapter::new(
            "custom",
            None,
            Arc::new(FetchBehavior(|url| {
                Some(FetchFileResult {
                    bytes: Bytes::from(format!("url={url}")),
                    filename: Some("test.txt".into()),
                    media_type: Some("text/plain".into()),
                })
            })),
        );
        let result = fetch(&adapter, "https://example.com/file").await.unwrap();
        assert_eq!(&result.bytes[..], b"url=https://example.com/file");
        assert_eq!(result.media_type.as_deref(), Some("text/plain"));
        assert_eq!(result.filename.as_deref(), Some("test.txt"));
    }

    #[tokio::test]
    async fn accepts_a_fetch_file_function_that_returns_null() {
        let adapter = ChannelAdapter::new("custom", None, Arc::new(FetchBehavior(|_| None)));
        assert_eq!(fetch(&adapter, "https://example.com/unknown").await, None);
    }

    #[test]
    fn get_adapter_kind_returns_the_declared_kind() {
        assert_eq!(get_adapter_kind(&ChannelAdapter::bare("slack")), "slack");
    }

    #[test]
    fn default_deliver_result_passes_both_message_and_input_responses_through() {
        let result = default_deliver_result(&DeliverPayload {
            message: Some(UserContent::text("hi")),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(result.message, Some(UserContent::text("hi")));
        assert_eq!(result.input_responses, None);
        assert_eq!(result.context, None);
    }

    #[test]
    fn default_deliver_result_forwards_context_with_message_payloads() {
        let context = vec!["thread background".to_string()];
        let result = default_deliver_result(&DeliverPayload {
            message: Some(UserContent::text("hi")),
            context: Some(context.clone()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(result.message, Some(UserContent::text("hi")));
        assert_eq!(result.context, Some(context));
    }

    #[test]
    fn default_deliver_result_forwards_ephemeral_context_separately() {
        let ephemeral = vec!["Client context:\ncurrent page".to_string()];
        let mut extra = JsonObject::new();
        adam_protocol::attach_client_context(&mut extra, Some(&ephemeral));
        let result = default_deliver_result(&DeliverPayload {
            message: Some(UserContent::text("hi")),
            extra,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(result.message, Some(UserContent::text("hi")));
        assert_eq!(result.input_responses, None);
        assert_eq!(result.context, None);
        assert_eq!(result.client_context, Some(ephemeral));
    }

    #[test]
    fn default_deliver_result_forwards_context_with_input_responses_payloads() {
        let context = vec!["thread background".to_string()];
        let responses = vec![InputResponse {
            request_id: "req-1".into(),
            option_id: None,
            text: Some("yes".into()),
        }];
        let result = default_deliver_result(&DeliverPayload {
            input_responses: Some(responses.clone()),
            context: Some(context.clone()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(result.input_responses, Some(responses));
        assert_eq!(result.context, Some(context));
        assert_eq!(result.message, None);
    }

    #[test]
    fn default_deliver_result_accepts_context_only_payloads() {
        let context = vec!["thread background".to_string()];
        let result = default_deliver_result(&DeliverPayload {
            context: Some(context.clone()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            result,
            StepInput {
                context: Some(context),
                ..Default::default()
            }
        );
    }

    #[test]
    fn default_deliver_result_returns_undefined_when_the_payload_is_empty() {
        assert_eq!(default_deliver_result(&DeliverPayload::default()), None);
    }

    fn waiting_context(continuation_token: Option<&str>) -> AdapterContext {
        let mut container = adam_context::ContextContainer::new();
        container.set(&adam_context::keys::SESSION_ID_KEY, "session-1".to_string());
        if let Some(token) = continuation_token {
            container.set(
                &adam_context::keys::CONTINUATION_TOKEN_KEY,
                token.to_string(),
            );
        }
        AdapterContext::new(JsonObject::new(), adam_context::share(container))
    }

    struct AliasOnWaiting(std::sync::Mutex<Option<String>>);

    impl AdapterBehavior for AliasOnWaiting {
        fn event_types(&self) -> Vec<&'static str> {
            vec!["session.waiting"]
        }

        fn on_event<'a>(
            &'a self,
            event: &'a StreamEventBody,
            ctx: &'a AdapterContext,
        ) -> BoxFuture<'a, Result<(), BoxError>> {
            Box::pin(async move {
                if let StreamEventBody::SessionWaiting(data) = event {
                    *self.0.lock().unwrap() = Some(data.continuation_token.clone());
                }
                ctx.session.continuation().unwrap().alias("C1:T1")
            })
        }
    }

    #[tokio::test]
    async fn publishes_a_waiting_handler_s_aliased_channel_address() {
        let ctx = waiting_context(Some("slack:temporary"));
        let behavior = Arc::new(AliasOnWaiting(std::sync::Mutex::new(None)));
        let adapter = ChannelAdapter::new("slack", None, behavior.clone());
        let event = call_adapter_event_handler(
            &adapter,
            &adam_protocol::create_session_waiting_event("slack:temporary"),
            &ctx,
        )
        .await
        .expect("adapter handler");
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            serde_json::json!({
                "data": { "continuationToken": "C1:T1", "wait": "next-user-message" },
                "type": "session.waiting",
            })
        );
        assert_eq!(behavior.0.lock().unwrap().as_deref(), Some("temporary"));
        assert_eq!(
            ctx.ctx
                .lock()
                .get(&adam_context::keys::CONTINUATION_TOKEN_KEY)
                .cloned()
                .as_deref(),
            Some("slack:C1:T1")
        );
    }

    #[tokio::test]
    async fn publishes_the_session_id_for_an_id_only_waiting_session() {
        let ctx = waiting_context(None);
        let event = call_adapter_event_handler(
            &ChannelAdapter::bare("http"),
            &adam_protocol::create_session_waiting_event(""),
            &ctx,
        )
        .await
        .expect("adapter handler");
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            serde_json::json!({
                "data": { "continuationToken": "session-1", "wait": "next-user-message" },
                "type": "session.waiting",
            })
        );
    }
    #[derive(Debug)]
    struct WrappedBoundaryError(ChannelBoundaryError);

    impl fmt::Display for WrappedBoundaryError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("private backend details that must not reach the session")
        }
    }

    impl Error for WrappedBoundaryError {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(&self.0)
        }
    }

    struct FailingWaitingHandler {
        critical: bool,
    }

    impl AdapterBehavior for FailingWaitingHandler {
        fn event_types(&self) -> Vec<&'static str> {
            vec!["session.waiting"]
        }

        fn on_event<'a>(
            &'a self,
            event: &'a StreamEventBody,
            ctx: &'a AdapterContext,
        ) -> BoxFuture<'a, Result<(), BoxError>> {
            Box::pin(async move {
                let StreamEventBody::SessionWaiting(data) = event else {
                    panic!("expected waiting event");
                };
                assert_eq!(data.continuation_token, "temporary");
                ctx.session.continuation().unwrap().alias("C1:T2")?;
                ctx.state.lock().insert("attempted".into(), true.into());
                if self.critical {
                    Err(Box::new(WrappedBoundaryError(ChannelBoundaryError::new(
                        "Credential cleanup could not be confirmed.",
                    ))) as BoxError)
                } else {
                    // A serialized marker name is ordinary adapter data, never an admission signal.
                    Err(r#"{"name":"ChannelBoundaryError","message":"delivery failed"}"#.into())
                }
            })
        }
    }

    #[tokio::test]
    async fn critical_handler_error_preserves_normalized_event_and_adapter_state() {
        let ctx = waiting_context(Some("slack:temporary"));
        let adapter = ChannelAdapter::new(
            "slack",
            None,
            Arc::new(FailingWaitingHandler { critical: true }),
        );
        let failure = call_adapter_event_handler(
            &adapter,
            &adam_protocol::create_session_waiting_event("slack:temporary"),
            &ctx,
        )
        .await
        .expect_err("typed critical error must propagate through its wrapper");
        assert_eq!(
            failure.error.to_string(),
            "Credential cleanup could not be confirmed."
        );
        assert_eq!(
            serde_json::to_value(failure.event).unwrap()["data"]["continuationToken"],
            "C1:T2"
        );
        assert_eq!(ctx.state_snapshot()["attempted"], true);
        assert!(failure.error.source().is_none());
    }

    #[tokio::test]
    async fn ordinary_handler_failure_still_publishes_the_aliased_waiting_event() {
        let ctx = waiting_context(Some("slack:temporary"));
        let adapter = ChannelAdapter::new(
            "slack",
            None,
            Arc::new(FailingWaitingHandler { critical: false }),
        );
        let event = call_adapter_event_handler(
            &adapter,
            &adam_protocol::create_session_waiting_event("slack:temporary"),
            &ctx,
        )
        .await
        .expect("ordinary delivery error remains nonfatal");
        assert_eq!(
            serde_json::to_value(event).unwrap()["data"]["continuationToken"],
            "C1:T2"
        );
    }
}
