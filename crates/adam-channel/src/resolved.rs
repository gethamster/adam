//! Runtime-owned channel definitions (`runtime/types.ts` `ResolvedChannelDefinition`,
//! `runtime/resolve-channel.ts`).

use std::sync::Arc;

use adam_compiler::manifest::CompiledChannelDefinition;
use adam_definitions::channel::{
    ChannelRouteMethod, HTTP_ADAPTER_KIND, NormalizedChannelCorsOptions,
};
use adam_protocol::TurnPolicy;
use http::StatusCode;

use crate::BoxError;
use crate::adapter::ChannelAdapter;
use crate::compiled_channel::{Channel, ReceiveFn, set_channel_instrumentation_kind};
use crate::http::json_error;
use crate::routes::{RouteHandler, WebSocketRouteHandler, route_handler};

/// One resolved channel route with a live handler and the channel's `receive` hook.
#[derive(Clone)]
pub struct ResolvedChannelDefinition {
    pub name: String,
    pub method: ChannelRouteMethod,
    pub url_path: String,
    pub cors: Option<NormalizedChannelCorsOptions>,
    /// Always answers: the matched HTTP handler, or a 404 when the route is WebSocket-only.
    pub fetch: RouteHandler,
    pub handler: Option<RouteHandler>,
    pub websocket: Option<WebSocketRouteHandler>,
    pub receive: Option<ReceiveFn>,
    /// The `define_channel` value; framework-internal channels omit it.
    pub definition: Option<Channel>,
    pub adapter: Option<ChannelAdapter>,
    pub turn_policy: Option<TurnPolicy>,
    pub logical_path: String,
    pub source_id: String,
    pub export_name: Option<String>,
}

impl std::fmt::Debug for ResolvedChannelDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedChannelDefinition")
            .field("name", &self.name)
            .field("method", &self.method)
            .field("url_path", &self.url_path)
            .field("has_handler", &self.handler.is_some())
            .field("has_websocket", &self.websocket.is_some())
            .finish()
    }
}

/// Error raised while attaching a channel definition (`ResolveAgentError`).
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ResolveChannelError {
    pub message: String,
    pub logical_path: String,
    pub source_id: String,
}

/// Resolves one compiled channel entry into a runtime-owned definition with a live handler.
///
/// Rewrites a behavior-carrying adapter's `kind` to the path-derived `channel:<name>` registry
/// key and stamps the same kind on the channel value.
pub fn resolve_channel_definition(
    definition: &CompiledChannelDefinition,
    channel: Channel,
) -> Result<ResolvedChannelDefinition, ResolveChannelError> {
    let matched_route = channel
        .routes
        .iter()
        .find(|route| route.method() == definition.method && route.path() == definition.url_path);

    let channel_kind = format!("channel:{}", definition.name);
    set_channel_instrumentation_kind(&channel, &channel_kind);

    let mut adapter = channel.adapter.clone();
    if adapter.kind != HTTP_ADAPTER_KIND {
        adapter.kind = channel_kind;
    }

    let http_route = match matched_route {
        Some(route) if definition.method != ChannelRouteMethod::Websocket => route.as_http(),
        _ => None,
    };
    let websocket_route = match matched_route {
        Some(route) if definition.method == ChannelRouteMethod::Websocket => route.as_websocket(),
        _ => None,
    };

    let handler = http_route.map(|route| route.handler.clone());
    let fetch: RouteHandler = match &handler {
        Some(handler) => handler.clone(),
        None => route_handler(|_, _| async {
            Ok(json_error(
                StatusCode::NOT_FOUND,
                "No matching route handler.",
            ))
        }),
    };

    Ok(ResolvedChannelDefinition {
        name: definition.name.clone(),
        method: definition.method,
        url_path: definition.url_path.clone(),
        cors: definition.cors.clone(),
        fetch,
        handler,
        websocket: websocket_route.map(|route| route.handler.clone()),
        receive: channel.receive.clone(),
        definition: Some(channel.clone()),
        adapter: Some(adapter),
        turn_policy: channel.turn_policy,
        logical_path: definition.logical_path.clone(),
        source_id: definition.source_id.clone(),
        export_name: definition.export_name.clone(),
    })
}

/// Wraps an attach failure with the eve wording.
pub fn resolve_failure(
    definition: &CompiledChannelDefinition,
    error: BoxError,
) -> ResolveChannelError {
    ResolveChannelError {
        message: format!(
            "Failed to attach the channel definition from \"{}\": {error}",
            definition.logical_path
        ),
        logical_path: definition.logical_path.clone(),
        source_id: definition.source_id.clone(),
    }
}

/// Builds a framework-internal fetch-only channel (no `define_channel` value).
pub fn framework_channel_definition(
    name: impl Into<String>,
    method: ChannelRouteMethod,
    url_path: impl Into<String>,
    handler: RouteHandler,
    logical_path: impl Into<String>,
    source_id: impl Into<String>,
) -> ResolvedChannelDefinition {
    ResolvedChannelDefinition {
        name: name.into(),
        method,
        url_path: url_path.into(),
        cors: None,
        fetch: handler.clone(),
        handler: Some(handler),
        websocket: None,
        receive: None,
        definition: None,
        adapter: None,
        turn_policy: None,
        logical_path: logical_path.into(),
        source_id: source_id.into(),
        export_name: None,
    }
}

/// Shared list of resolved channels.
pub type ResolvedChannels = Arc<Vec<ResolvedChannelDefinition>>;
