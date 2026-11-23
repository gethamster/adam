//! The value `define_channel` returns (`channel/compiled-channel.ts`), plus the `isChannel`
//! narrowing helper (`public/channels/index.ts`, re-exported by `public/instrumentation/index.ts`
//! for `agent/instrumentation/` authors).

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use adam_definitions::Export;
use adam_definitions::channel::{
    ChannelDescriptor, ChannelExport, NormalizedChannelCorsOptions, RouteDescriptor,
};
use adam_protocol::{JsonObject, JsonValue, SessionAuthContext, TurnPolicy, UserContent};
use parking_lot::Mutex;

use crate::BoxError;
use crate::BoxFuture;
use crate::activity_renderer::{ChannelActivityPresentation, attach_channel_activity_presentation};
use crate::adapter::ChannelAdapter;
use crate::channel_operations::ChannelReceiveContext;
use crate::delivery::Delivery;
use crate::routes::RouteDefinition;

/// Input passed to a channel's `receive` callback when another channel or schedule proactively
/// routes a message to it (`GenericReceiveInput`).
#[derive(Clone, Debug, PartialEq)]
pub struct ReceiveInput {
    /// Prior plain user/assistant conversation, validated before receiver effects.
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    /// Durable caller context forwarded into the receiving native delivery.
    pub context: Option<Vec<String>>,
    /// Explicit workflow title for a newly started session.
    pub title: Option<String>,
    /// Explicit output contract for this delivery; omission does not select an agent default.
    pub output_schema: Option<adam_protocol::JsonObject>,
    /// Forward unchanged into the receiving session send to deduplicate retries.
    pub idempotency_key: Option<String>,
    pub message: UserContent,
    /// Channel-specific target (Slack channel id, phone number, ...).
    pub target: JsonValue,
    pub auth: Option<SessionAuthContext>,
}

impl ReceiveInput {
    /// Deserializes the target into the channel's typed target shape.
    pub fn target_as<T: serde::de::DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_value(self.target.clone())
    }
}

/// The proactive `receive` hook.
pub type ReceiveFn = Arc<
    dyn Fn(ReceiveInput, ChannelReceiveContext) -> BoxFuture<'static, Result<Delivery, BoxError>>
        + Send
        + Sync,
>;

// eve keeps a process-wide map because a channel module can be evaluated once for its route and
// again for a resolver import; adam calls `__adam_default()` more than once for the same reason.
static CHANNEL_INSTRUMENTATION_KINDS: LazyLock<Mutex<HashMap<String, String>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Compiled channel: routes, adapter, CORS, the optional `receive` hook and the turn policy.
pub struct CompiledChannel {
    pub routes: Vec<RouteDefinition>,
    pub adapter: ChannelAdapter,
    pub cors: Option<NormalizedChannelCorsOptions>,
    pub receive: Option<ReceiveFn>,
    pub turn_policy: Option<TurnPolicy>,
    /// The `__metadata` phantom: an authored JSON description of the instrumentation shape.
    pub metadata: JsonObject,
    /// Whether the definition declared `state`.
    pub has_state: bool,
    /// Event handler names the definition declares.
    pub event_names: Vec<&'static str>,
    stamped_instrumentation_kind: Mutex<Option<String>>,
}

impl std::fmt::Debug for CompiledChannel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledChannel")
            .field("routes", &self.routes)
            .field("adapter", &self.adapter)
            .field("cors", &self.cors)
            .field("has_receive", &self.receive.is_some())
            .field("turn_policy", &self.turn_policy)
            .finish()
    }
}

/// The opaque channel value exported from `agent/channels/<name>.rs`.
pub type Channel = Arc<CompiledChannel>;

impl CompiledChannel {
    pub fn new(
        routes: Vec<RouteDefinition>,
        adapter: ChannelAdapter,
        cors: Option<NormalizedChannelCorsOptions>,
        receive: Option<ReceiveFn>,
        turn_policy: Option<TurnPolicy>,
    ) -> Self {
        Self {
            routes,
            adapter,
            cors,
            receive,
            turn_policy,
            metadata: JsonObject::new(),
            has_state: false,
            event_names: Vec::new(),
            stamped_instrumentation_kind: Mutex::new(None),
        }
    }

    /// Creates a separate immutable callback binding for one retained extension mount.
    pub fn with_extension_config_scope(
        &self,
        scope: &adam_definitions::extension_scope::ExtensionConfigScope,
    ) -> Channel {
        Arc::new(Self {
            routes: crate::extension_scope::routes(&self.routes, scope),
            adapter: crate::extension_scope::adapter(&self.adapter, scope),
            cors: self.cors.clone(),
            receive: self.receive.as_ref().map(|callback| {
                let callback = callback.clone();
                let scope = scope.clone();
                Arc::new(move |input, context| scope.call_future(|| callback(input, context)))
                    as ReceiveFn
            }),
            turn_policy: self.turn_policy,
            metadata: self.metadata.clone(),
            has_state: self.has_state,
            event_names: self.event_names.clone(),
            stamped_instrumentation_kind: Mutex::new(None),
        })
    }

    pub fn with_metadata(mut self, metadata: JsonObject) -> Self {
        self.metadata = metadata;
        self
    }

    /// Wraps the channel into the slot export.
    pub fn into_export(self: Arc<Self>) -> Export {
        Export::Channel(self as Arc<dyn ChannelExport>)
    }

    /// `channelRouteSignature`: sorted `METHOD path` lines, or `None` without routes.
    pub fn route_signature(&self) -> Option<String> {
        if self.routes.is_empty() {
            return None;
        }
        let mut lines: Vec<String> = self
            .routes
            .iter()
            .map(|route| format!("{} {}", route.method().as_str(), route.path()))
            .collect();
        lines.sort();
        Some(lines.join("\n"))
    }

    pub fn route_descriptors(&self) -> Vec<RouteDescriptor> {
        self.routes
            .iter()
            .map(RouteDefinition::descriptor)
            .collect()
    }
}

impl ChannelExport for CompiledChannel {
    fn describe(&self) -> ChannelDescriptor {
        ChannelDescriptor {
            routes: self.route_descriptors(),
            cors: self.cors.clone(),
            adapter_kind: self.adapter.kind.clone(),
            has_receive: self.receive.is_some(),
            has_state: self.has_state,
            turn_policy: self.turn_policy,
            event_names: self.event_names.iter().map(|n| n.to_string()).collect(),
        }
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

/// Downcasts a shared channel export to a compiled channel handle, or returns it back.
pub fn into_compiled_channel(
    value: Arc<dyn ChannelExport>,
) -> Result<Channel, Arc<dyn Any + Send + Sync>> {
    value.into_any_arc().downcast::<CompiledChannel>()
}

/// Downcasts a channel export to a compiled channel (`isCompiledChannel`).
pub fn as_compiled_channel(value: &dyn ChannelExport) -> Option<&CompiledChannel> {
    value.as_any().downcast_ref::<CompiledChannel>()
}

/// Returns the instrumentation kind for a channel value (`getChannelInstrumentationKind`):
/// the stamped kind, an adapter kind already namespaced as `channel:<name>`, or the kind
/// recorded for the same route signature by another instance of the same module.
pub fn get_channel_instrumentation_kind(channel: &CompiledChannel) -> Option<String> {
    if let Some(kind) = channel.stamped_instrumentation_kind.lock().clone()
        && !kind.is_empty()
    {
        return Some(kind);
    }
    if channel.adapter.kind.starts_with("channel:") {
        return Some(channel.adapter.kind.clone());
    }
    let signature = channel.route_signature()?;
    CHANNEL_INSTRUMENTATION_KINDS
        .lock()
        .get(&signature)
        .cloned()
}

/// Stamps the runtime-derived instrumentation kind (`setChannelInstrumentationKind`).
pub fn set_channel_instrumentation_kind(channel: &CompiledChannel, kind: &str) {
    *channel.stamped_instrumentation_kind.lock() = Some(kind.to_string());
    if let Some(signature) = channel.route_signature() {
        CHANNEL_INSTRUMENTATION_KINDS
            .lock()
            .insert(signature, kind.to_string());
    }
}

/// Attaches activity renderers to a channel's adapter (`setChannelActivityRenderers`).
pub fn set_channel_activity_renderers(
    channel: &mut CompiledChannel,
    presentation: ChannelActivityPresentation,
) {
    attach_channel_activity_presentation(&mut channel.adapter, presentation);
}

/// Normalizes one authored channel export into the compiled shape
/// (`internal/authored-definition/channel.ts`).
pub fn normalize_channel_definition<'a>(
    value: &'a dyn ChannelExport,
    message: &str,
) -> Result<&'a CompiledChannel, BoxError> {
    as_compiled_channel(value).ok_or_else(|| {
        format!(
            "{message} Use `define_channel(...)` (or a wrapper like `slack_channel` / `eve_channel`) — bare `{{ fetch, receive? }}` channel objects are no longer supported."
        )
        .into()
    })
}

/// A channel projection carried by an instrumentation event or a dynamic-resolver context
/// (`InstrumentationChannel`, `public/channels/index.ts`). `kind` is absent for the
/// `DynamicResolveContext.channel` shape when the resolver has not yet attached a channel.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InstrumentationChannelInput {
    pub kind: Option<String>,
    pub metadata: JsonObject,
}

/// Narrows an instrumentation channel input to a specific `agent/channels/*` value by comparing
/// its `kind` against the target's compiler-stamped identity (`isChannel`). The comparison is by
/// stamped kind, not by reference, so a separately evaluated copy of the same authored channel
/// still matches.
pub fn is_channel(input: &InstrumentationChannelInput, target: &CompiledChannel) -> bool {
    input.kind.as_deref() == get_channel_instrumentation_kind(target).as_deref()
}

#[cfg(test)]
#[path = "compiled_channel_eve_ports.rs"]
mod eve_ports;
