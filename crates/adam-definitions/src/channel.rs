//! Channel descriptors and CORS normalization (`public/definitions/channel.ts`, `channel/cors.ts`).
//!
//! Full channel behavior (route handlers, adapters) lives in `adam-channel`, which depends on HTTP
//! types. This crate only knows the serializable descriptor the compiler freezes and the
//! type-erased [`ChannelExport`] the runtime downcasts.

use std::any::Any;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

/// Public input to an authored channel delivery hook. Private runtime context stays outside
/// this value; mutate durable channel state through the hook's channel context.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ChannelDelivery {
    pub message: Option<adam_protocol::UserContent>,
    pub input_responses: Option<Vec<adam_protocol::InputResponse>>,
    pub context: Option<Vec<String>>,
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    pub output_schema: Option<adam_protocol::JsonObject>,
    /// What the person typed when `message` wraps it for the model. Pending questions and
    /// approvals match this text; the model still reads `message`.
    pub answer_text: Option<String>,
    /// Per-delivery patch. The hook chooses which entries to apply to channel state.
    pub state: Option<adam_protocol::JsonObject>,
}

impl ChannelDelivery {
    /// Keeps the public turn input while removing the input-only state patch.
    pub fn into_replacement(self) -> ChannelDeliveryReplacement {
        ChannelDeliveryReplacement {
            message: self.message,
            input_responses: self.input_responses,
            context: self.context,
            history: self.history,
            output_schema: self.output_schema,
            answer_text: self.answer_text,
        }
    }
}

/// Public replacement returned by an authored delivery hook. An empty replacement drops the
/// delivery; returning no replacement preserves the original input and its private context.
/// Omitting `answer_text` preserves the original raw text; `Some("")` explicitly answers nothing.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ChannelDeliveryReplacement {
    pub message: Option<adam_protocol::UserContent>,
    pub input_responses: Option<Vec<adam_protocol::InputResponse>>,
    pub context: Option<Vec<String>>,
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    pub output_schema: Option<adam_protocol::JsonObject>,
    /// Replaces the raw answer while keeping the model-facing `message` separate.
    pub answer_text: Option<String>,
}

/// Native admission for effects owned by one actual channel event callback. The session seals
/// its identity; callers cannot supply session, source, event, or lease identifiers.
pub trait ChannelEventCompletion: Send + Sync {
    /// Opaque native owner partition. Associated native state must retain this capability or
    /// its lease; this string never reconstructs authority from files, JSON, or caller input.
    fn owner_id(&self) -> &str;
    /// Durably begins the operation before any resource effect. Unavailable or stale authority
    /// must refuse the effect. A failed or uncertain append never authorizes execution.
    fn begin(
        &self,
    ) -> crate::BoxFuture<'_, Result<Arc<dyn ChannelCompletionLease>, crate::BoxError>>;
}

/// Retained native authority to acknowledge positive cleanup for one channel operation.
/// This lease is independent of tool execution and is never serialized into channel state.
pub trait ChannelCompletionLease: Send + Sync {
    /// Retaining this lease keeps the exact native owner generation alive for registry state.
    fn owner_id(&self) -> &str;
    fn id(&self) -> &str;
    fn acknowledge(&self) -> crate::BoxFuture<'_, Result<(), crate::BoxError>>;
}

/// HTTP method a route handles.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ChannelMethod {
    Get,
    Head,
    Post,
    Put,
    Patch,
    Delete,
    Options,
}

/// Method-like discriminator used by compiled channel route entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ChannelRouteMethod {
    Get,
    Head,
    Post,
    Put,
    Patch,
    Delete,
    Options,
    Websocket,
}

impl From<ChannelMethod> for ChannelRouteMethod {
    fn from(value: ChannelMethod) -> Self {
        match value {
            ChannelMethod::Get => ChannelRouteMethod::Get,
            ChannelMethod::Head => ChannelRouteMethod::Head,
            ChannelMethod::Post => ChannelRouteMethod::Post,
            ChannelMethod::Put => ChannelRouteMethod::Put,
            ChannelMethod::Patch => ChannelRouteMethod::Patch,
            ChannelMethod::Delete => ChannelRouteMethod::Delete,
            ChannelMethod::Options => ChannelRouteMethod::Options,
        }
    }
}

impl ChannelRouteMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            ChannelRouteMethod::Get => "GET",
            ChannelRouteMethod::Head => "HEAD",
            ChannelRouteMethod::Post => "POST",
            ChannelRouteMethod::Put => "PUT",
            ChannelRouteMethod::Patch => "PATCH",
            ChannelRouteMethod::Delete => "DELETE",
            ChannelRouteMethod::Options => "OPTIONS",
            ChannelRouteMethod::Websocket => "WEBSOCKET",
        }
    }
}

/// Serializable route entry: method + verbatim app path.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RouteDescriptor {
    pub method: ChannelRouteMethod,
    pub path: String,
}

/// `"*"` or an explicit list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum WildcardOrList {
    Wildcard(Star),
    List(Vec<String>),
}

adam_protocol::literal_marker!(Star = "*");

/// Allowed origins: `"*"`, the literal `null` origin, or exact origins.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CorsOrigin {
    Any(Star),
    Null(NullOrigin),
    List(Vec<String>),
}

adam_protocol::literal_marker!(NullOrigin = "null");

/// Serializable subset of CORS options supported by channel routes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelCorsOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<CorsOrigin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub methods: Option<WildcardOrList>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_headers: Option<WildcardOrList>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expose_headers: Option<WildcardOrList>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age: Option<CorsMaxAge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preflight: Option<CorsPreflight>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CorsMaxAge {
    Seconds(u64),
    Text(String),
    Off(adam_protocol::False),
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CorsPreflight {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_code: Option<u16>,
}

/// `true` (permissive), `false` (untouched), or explicit options.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChannelCors {
    Enabled(bool),
    Options(ChannelCorsOptions),
}

/// The normalized CORS options stored in the compiled manifest.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NormalizedChannelCorsOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<CorsOrigin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub methods: Option<WildcardOrList>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_headers: Option<WildcardOrList>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expose_headers: Option<WildcardOrList>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials: Option<bool>,
    /// Seconds as a string, or `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age: Option<NormalizedMaxAge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preflight: Option<CorsPreflight>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum NormalizedMaxAge {
    Text(String),
    Off(adam_protocol::False),
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("{0}")]
pub struct CorsError(pub String);

/// Normalizes an authored CORS policy (`normalizeChannelCors`). `false`/absent → `None`; `true` → `{}`.
pub fn normalize_channel_cors(
    cors: Option<&ChannelCors>,
) -> Result<Option<NormalizedChannelCorsOptions>, CorsError> {
    let options = match cors {
        None | Some(ChannelCors::Enabled(false)) => return Ok(None),
        Some(ChannelCors::Enabled(true)) => {
            return Ok(Some(NormalizedChannelCorsOptions::default()));
        }
        Some(ChannelCors::Options(options)) => options,
    };
    let mut normalized = NormalizedChannelCorsOptions::default();
    if let Some(origin) = &options.origin {
        if let CorsOrigin::List(entries) = origin
            && entries.iter().any(String::is_empty)
        {
            return Err(CorsError(
                "Expected channel cors.origin entries to be non-empty strings.".into(),
            ));
        }
        normalized.origin = Some(origin.clone());
    }
    for (label, value, slot) in [
        ("methods", &options.methods, &mut normalized.methods),
        (
            "allowHeaders",
            &options.allow_headers,
            &mut normalized.allow_headers,
        ),
        (
            "exposeHeaders",
            &options.expose_headers,
            &mut normalized.expose_headers,
        ),
    ] {
        if let Some(value) = value {
            if let WildcardOrList::List(entries) = value
                && entries.iter().any(String::is_empty)
            {
                return Err(CorsError(format!(
                    "Expected channel cors.{label} entries to be non-empty strings."
                )));
            }
            *slot = Some(value.clone());
        }
    }
    normalized.credentials = options.credentials;
    normalized.max_age = match &options.max_age {
        None => None,
        Some(CorsMaxAge::Off(_)) => Some(NormalizedMaxAge::Off(adam_protocol::False)),
        Some(CorsMaxAge::Seconds(seconds)) => Some(NormalizedMaxAge::Text(seconds.to_string())),
        Some(CorsMaxAge::Text(text)) => {
            if text.is_empty() {
                return Err(CorsError(
                    "Expected channel cors.maxAge to be false, a string, or a number.".into(),
                ));
            }
            Some(NormalizedMaxAge::Text(text.clone()))
        }
    };
    if let Some(preflight) = &options.preflight {
        if let Some(status) = preflight.status_code
            && !(100..=599).contains(&status)
        {
            return Err(CorsError(
                "Expected channel cors.preflight.statusCode to be an HTTP status code.".into(),
            ));
        }
        normalized.preflight = Some(preflight.clone());
    }
    Ok(Some(normalized))
}

/// Adapter kind assigned to stateless channels defined without a hint.
pub const HTTP_ADAPTER_KIND: &str = "http";
/// Adapter kind assigned to stateful `define_channel` channels without a hint.
pub const DEFINE_CHANNEL_ADAPTER_KIND: &str = "defineChannel";
/// Sentinel kind written by `define_channel` (`eve:channel`).
pub const CHANNEL_SENTINEL: &str = "eve:channel";

/// Session lifecycle events a channel definition may handle (22, `ChannelEvents`).
pub const CHANNEL_EVENT_TYPES: [&str; 22] = [
    "approval.candidate",
    "approval.settled",
    "context.cleared",
    "compaction.requested",
    "compaction.completed",
    "turn.started",
    "actions.requested",
    "action.partial",
    "action.result",
    "message.completed",
    "message.appended",
    "reasoning.appended",
    "reasoning.completed",
    "input.requested",
    "turn.failed",
    "turn.completed",
    "turn.cancelled",
    "session.failed",
    "session.completed",
    "session.waiting",
    "authorization.required",
    "authorization.completed",
];

/// Everything the compiler needs to know about a channel without running it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelDescriptor {
    pub routes: Vec<RouteDescriptor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cors: Option<NormalizedChannelCorsOptions>,
    /// `http`, `defineChannel`, or the wrapper's kind hint (`slack`, ...).
    pub adapter_kind: String,
    pub has_receive: bool,
    pub has_state: bool,
    pub turn_policy: Option<adam_protocol::TurnPolicy>,
    /// Event handler names the channel declares, for instrumentation and diagnostics.
    #[serde(default)]
    pub event_names: Vec<String>,
}

/// Type-erased channel value produced by `define_channel`; `adam-channel` downcasts it.
pub trait ChannelExport: Send + Sync + Any {
    fn describe(&self) -> ChannelDescriptor;
    /// Framework-retained mount ancestry; never reconstructed from a request or wire field.
    fn extension_config_scope(&self) -> Option<crate::extension_scope::ExtensionConfigScope> {
        None
    }
    fn as_any(&self) -> &dyn Any;
    /// Converts the shared handle into an `Any` handle so callers can downcast without cloning.
    fn into_any_arc(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn Any + Send + Sync>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_cors() {
        assert_eq!(normalize_channel_cors(None).unwrap(), None);
        assert_eq!(
            normalize_channel_cors(Some(&ChannelCors::Enabled(false))).unwrap(),
            None
        );
        assert_eq!(
            normalize_channel_cors(Some(&ChannelCors::Enabled(true))).unwrap(),
            Some(NormalizedChannelCorsOptions::default())
        );
        let options = ChannelCorsOptions {
            origin: Some(CorsOrigin::List(vec!["https://a".into()])),
            methods: Some(WildcardOrList::Wildcard(Star)),
            max_age: Some(CorsMaxAge::Seconds(600)),
            preflight: Some(CorsPreflight {
                status_code: Some(204),
            }),
            ..Default::default()
        };
        let normalized = normalize_channel_cors(Some(&ChannelCors::Options(options)))
            .unwrap()
            .unwrap();
        assert_eq!(
            normalized.max_age,
            Some(NormalizedMaxAge::Text("600".into()))
        );
        assert_eq!(serde_json::to_value(&normalized).unwrap()["methods"], "*");
        let bad = ChannelCorsOptions {
            origin: Some(CorsOrigin::List(vec![String::new()])),
            ..Default::default()
        };
        assert!(normalize_channel_cors(Some(&ChannelCors::Options(bad))).is_err());
        let bad_status = ChannelCorsOptions {
            preflight: Some(CorsPreflight {
                status_code: Some(42),
            }),
            ..Default::default()
        };
        assert!(normalize_channel_cors(Some(&ChannelCors::Options(bad_status))).is_err());
    }
}

/// Descriptive channel projection for an authored tool; these fields confer no authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ToolChannelInfo {
    pub kind: String,
    pub continuation_token: Option<String>,
    pub metadata: adam_protocol::JsonObject,
}
impl Default for ToolChannelInfo {
    fn default() -> Self {
        Self {
            kind: "unknown".into(),
            continuation_token: None,
            metadata: Default::default(),
        }
    }
}

/// Existing native cross-channel options, shared by routes and authored tools.
#[derive(Clone, Debug, Default)]
pub struct CrossChannelSendOptions {
    /// Prior plain user/assistant conversation, validated before receiver effects.
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    /// Durable caller context inserted before this delivery message.
    pub context: Option<Vec<String>>,
    /// Workflow title for work started by this send.
    pub title: Option<String>,
    /// Explicit turn output contract forwarded unchanged to the receiving channel.
    pub output_schema: Option<adam_protocol::JsonObject>,
    pub idempotency_key: Option<String>,
    pub auth: Option<adam_protocol::SessionAuthContext>,
    pub turn_policy: Option<adam_protocol::TurnPolicy>,
    pub task_delivery_policy: Option<adam_protocol::TaskDeliveryPolicy>,
}

/// A selected declared channel target. Sending starts independently owned channel work.
pub trait ToolChannelTarget: Send + Sync {
    fn send(
        &self,
        message: adam_protocol::UserContent,
        options: CrossChannelSendOptions,
    ) -> crate::BoxFuture<'_, Result<crate::Delivery, crate::BoxError>>;
}

pub type ToolChannelToFn = Arc<
    dyn Fn(
            &dyn ChannelExport,
            serde_json::Value,
        ) -> Result<Box<dyn ToolChannelTarget>, crate::BoxError>
        + Send
        + Sync,
>;

/// Native transient capability; never serialized into tool inputs or channel metadata.
#[derive(Clone)]
pub struct ToolChannelContext {
    pub channel: ToolChannelInfo,
    pub to: ToolChannelToFn,
}
impl std::fmt::Debug for ToolChannelContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolChannelContext")
            .field("channel", &self.channel)
            .finish_non_exhaustive()
    }
}
