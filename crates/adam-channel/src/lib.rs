//! `adam-channel`: the channel surface of adam (eve `channel/*`, `public/definitions/channel.ts`,
//! `runtime/channels/registry.ts`, `runtime/resolve-channel.ts`).
//!
//! A channel is a set of routes plus an adapter. Routes receive a runtime-agnostic
//! [`ChannelRequest`] and answer with a [`ChannelResponse`]; the host (`adam-host`) converts to and
//! from its HTTP server types. Adapters carry JSON-snapshotted durable state and behavior functions
//! that the runtime re-attaches from the [`RuntimeAdapterRegistry`] after every step boundary.
//!
//! The [`Runtime`] trait is the ingress every route and schedule uses to create sessions and
//! dispatch commands. `adam-session` implements it.
//!
//! Wire names stay `eve` (`eve.channel`, `channel:<name>`, `eve:app`) so durable state written by
//! eve deployments rehydrates unchanged.

// Route results are `T | Response` unions in eve; boxing every early-return response would only
// obscure the handler code, and parse results carry the parsed value by design.
#![allow(
    clippy::type_complexity,
    clippy::result_large_err,
    clippy::large_enum_variant
)]

pub mod activity_renderer;
pub mod activity_sink;
pub mod adapter;
pub mod adapter_context;
pub mod attachment_error;
pub mod audience;
pub mod capability_error;
pub mod channel_address;
pub mod channel_operations;
pub mod compiled_channel;
pub mod conversation_context;
pub mod cross_channel_receive;
pub mod define_channel;
pub mod delivery;
pub mod delivery_metadata;
mod extension_scope;
pub mod forwarded_principal;
pub mod http;
pub mod http_adapter;
pub mod inactive_prompt;
pub mod input_text;
pub mod instrumentation;
pub mod invocation;
pub mod invoke_tool;
pub mod ip_allow_list;
pub mod next_prompt;
pub mod pending_authorization;
#[doc(hidden)]
pub mod prompt_queue;
pub mod registry;
pub mod resolve_text;
pub mod resolved;
pub mod route_context;
pub mod routes;
pub mod runtime;
pub mod schedule;
pub mod schedule_auth;
pub mod send_input;
pub mod session;
pub mod session_callback;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub mod undelivered_reply;
pub mod upload_policy;
pub mod websocket_upgrade;

pub use activity_renderer::*;
pub use activity_sink::*;
pub use adapter::*;
pub use adapter_context::*;
pub use attachment_error::{EveAttachmentError, EveAttachmentErrorKind, attachment_error};
pub use audience::*;
pub use channel_address::*;
pub use channel_operations::*;
pub use compiled_channel::*;
pub use conversation_context::*;
pub use cross_channel_receive::*;
pub use define_channel::*;
pub use delivery::{
    AcceptedCommand, CancelTarget, Delivery, DeliveryCommand, DeliveryControl,
    DeliveryControlOptions, DeliveryReadOptions, DeliveryRuntimeError, SessionLineReadOptions,
    SessionLineStream,
};
pub use delivery_metadata::*;
pub use forwarded_principal::*;
pub use http::*;
pub use http_adapter::*;
pub use instrumentation::*;
pub use ip_allow_list::*;
pub use registry::*;
pub use resolve_text::*;
pub use resolved::*;
pub use route_context::*;
pub use routes::*;
pub use runtime::*;
pub use schedule::*;
pub use schedule_auth::*;
pub use send_input::*;
pub use session::*;
pub use session_callback::*;
pub use upload_policy::*;
pub use websocket_upgrade::*;

pub use adam_definitions::channel::{
    CHANNEL_EVENT_TYPES, CHANNEL_SENTINEL, ChannelCors, ChannelCorsOptions, ChannelDelivery,
    ChannelDeliveryReplacement, ChannelDescriptor, ChannelExport, ChannelMethod,
    ChannelRouteMethod, CorsError, CorsMaxAge, CorsOrigin, CorsPreflight,
    DEFINE_CHANNEL_ADAPTER_KIND, HTTP_ADAPTER_KIND, NormalizedChannelCorsOptions, NormalizedMaxAge,
    RouteDescriptor, WildcardOrList, normalize_channel_cors,
};
pub use adam_protocol::{
    CancelTurnResult, ChannelDeliveryMetadata, ChannelDeliveryMetadataEntry, ClearSessionResult,
    CompactSessionResult, DEFAULT_TURN_POLICY, DeliverPayload, GetEventStreamOptions,
    ResetSessionResult, RunSessionLimits, SendCommand, SessionAuthContext, SessionCallback,
    SessionCapabilities, SessionCommand, SessionCommandResult, SessionParent,
    SessionSendCommandResult, SessionTraceContext, SessionTurn, StepInput, TurnCaller, TurnPolicy,
};

/// Error type used across the channel surface.
pub type BoxError = adam_definitions::BoxError;
/// Boxed future used by channel callbacks.
pub type BoxFuture<'a, T> = adam_definitions::BoxFuture<'a, T>;

#[cfg(test)]
mod final_upload_policy_tests;

// Display-only current pending prompt; matching and authorization remain native-owned.
pub use next_prompt::next_prompt;
/// Bounded MCP principal transport encoding; parsing never grants trust.
pub mod mcp_forwarded_principal;
