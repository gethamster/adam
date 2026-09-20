//! Route definitions and the route handler contract (`channel/routes.ts`).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;

use adam_definitions::channel::{ChannelMethod, ChannelRouteMethod, RouteDescriptor};
use adam_protocol::JsonValue;
use bytes::Bytes;
use parking_lot::Mutex;

use crate::BoxError;
use crate::BoxFuture;
use crate::channel_operations::{ChannelFrom, ChannelResolveSession};
use crate::cross_channel_receive::CrossChannelToFn;
use crate::http::{ChannelRequest, ChannelResponse};
use crate::route_context::TypeMap;
use crate::session::AttachSessionFn;

/// Keeps background work alive after the route returns its response.
pub type WaitUntilFn = Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>;

/// Second argument passed to every route handler.
#[derive(Clone)]
pub struct RouteHandlerArgs {
    /// Binds a raw channel-local address to its current-owner operations.
    pub from: ChannelFrom,
    /// Snapshots the session currently owning a raw channel-local address.
    pub resolve_session: ChannelResolveSession,
    /// Attaches a fixed operation handle to one exact durable session ID without performing I/O.
    pub attach_session: AttachSessionFn,
    /// Selects a proactive target on another channel.
    pub to: CrossChannelToFn,
    /// Path parameters matched for the current route.
    pub params: BTreeMap<String, String>,
    /// Keeps background work alive after the route returns its response.
    pub wait_until: WaitUntilFn,
    /// Best-effort client IP reported by the host, or `None` when unavailable.
    pub request_ip: Option<String>,
    /// Host-attached extras (`channel-route-context.ts`).
    pub extensions: TypeMap,
}

impl RouteHandlerArgs {
    pub fn wait_until(&self, task: impl Future<Output = ()> + Send + 'static) {
        (self.wait_until)(Box::pin(task));
    }
}

/// HTTP route handler.
pub type RouteHandler = Arc<
    dyn Fn(
            ChannelRequest,
            RouteHandlerArgs,
        ) -> BoxFuture<'static, Result<ChannelResponse, BoxError>>
        + Send
        + Sync,
>;

/// Wraps an async closure into a [`RouteHandler`].
pub fn route_handler<F, Fut>(f: F) -> RouteHandler
where
    F: Fn(ChannelRequest, RouteHandlerArgs) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<ChannelResponse, BoxError>> + Send + 'static,
{
    Arc::new(move |request, args| Box::pin(f(request, args)))
}

/// Peer of a connected WebSocket, passed to every hook.
pub trait WebSocketPeer: Send + Sync {
    fn id(&self) -> &str;
    fn context(&self) -> Arc<Mutex<serde_json::Map<String, JsonValue>>>;
    fn namespace(&self) -> &str;
    fn request(&self) -> &ChannelRequest;
    fn remote_address(&self) -> Option<&str>;
    fn topics(&self) -> BTreeSet<String>;
    fn close(&self, code: Option<u16>, reason: Option<String>);
    fn publish(&self, topic: &str, data: WebSocketData);
    fn send(&self, data: WebSocketData);
    fn subscribe(&self, topic: &str);
    fn terminate(&self);
    fn unsubscribe(&self, topic: &str);
}

/// Payload of a WebSocket frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WebSocketData {
    Text(String),
    Binary(Bytes),
}

impl From<&str> for WebSocketData {
    fn from(value: &str) -> Self {
        WebSocketData::Text(value.to_string())
    }
}
impl From<String> for WebSocketData {
    fn from(value: String) -> Self {
        WebSocketData::Text(value)
    }
}
impl From<Bytes> for WebSocketData {
    fn from(value: Bytes) -> Self {
        WebSocketData::Binary(value)
    }
}
impl From<JsonValue> for WebSocketData {
    fn from(value: JsonValue) -> Self {
        WebSocketData::Text(value.to_string())
    }
}

/// An inbound WebSocket frame passed to the `message` hook.
#[derive(Clone, Debug)]
pub struct WebSocketMessage {
    pub id: String,
    pub data: WebSocketData,
}

impl WebSocketMessage {
    pub fn text(&self) -> String {
        match &self.data {
            WebSocketData::Text(text) => text.clone(),
            WebSocketData::Binary(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        }
    }
    pub fn bytes(&self) -> Bytes {
        match &self.data {
            WebSocketData::Text(text) => Bytes::from(text.clone().into_bytes()),
            WebSocketData::Binary(bytes) => bytes.clone(),
        }
    }
    pub fn json<T: serde::de::DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_slice(&self.bytes())
    }
}

/// Return value of the `upgrade` hook.
pub enum WebSocketUpgradeResult {
    /// Proceed with defaults.
    Proceed,
    /// Proceed, attaching context, headers, or a namespace; `handled` marks the upgrade as
    /// consumed by the hook.
    Accept {
        context: Option<serde_json::Map<String, JsonValue>>,
        handled: bool,
        headers: BTreeMap<String, String>,
        namespace: Option<String>,
    },
    /// Reject the handshake with a response.
    Reject(ChannelResponse),
}

/// Lifecycle callbacks for a WebSocket connection.
#[derive(Clone, Default)]
pub struct WebSocketRouteHooks {
    pub open: Option<
        Arc<
            dyn Fn(Arc<dyn WebSocketPeer>) -> BoxFuture<'static, Result<(), BoxError>>
                + Send
                + Sync,
        >,
    >,
    pub message: Option<
        Arc<
            dyn Fn(
                    Arc<dyn WebSocketPeer>,
                    WebSocketMessage,
                ) -> BoxFuture<'static, Result<(), BoxError>>
                + Send
                + Sync,
        >,
    >,
    pub close: Option<
        Arc<
            dyn Fn(
                    Arc<dyn WebSocketPeer>,
                    Option<u16>,
                    Option<String>,
                ) -> BoxFuture<'static, Result<(), BoxError>>
                + Send
                + Sync,
        >,
    >,
    pub error: Option<
        Arc<
            dyn Fn(Arc<dyn WebSocketPeer>, BoxError) -> BoxFuture<'static, Result<(), BoxError>>
                + Send
                + Sync,
        >,
    >,
    pub upgrade: Option<
        Arc<
            dyn Fn(ChannelRequest) -> BoxFuture<'static, Result<WebSocketUpgradeResult, BoxError>>
                + Send
                + Sync,
        >,
    >,
}

impl WebSocketRouteHooks {
    pub fn on_open<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Arc<dyn WebSocketPeer>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.open = Some(Arc::new(move |peer| Box::pin(f(peer))));
        self
    }
    pub fn on_message<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Arc<dyn WebSocketPeer>, WebSocketMessage) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.message = Some(Arc::new(move |peer, message| Box::pin(f(peer, message))));
        self
    }
    pub fn on_close<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Arc<dyn WebSocketPeer>, Option<u16>, Option<String>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.close = Some(Arc::new(move |peer, code, reason| {
            Box::pin(f(peer, code, reason))
        }));
        self
    }
    pub fn on_error<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Arc<dyn WebSocketPeer>, BoxError) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.error = Some(Arc::new(move |peer, error| Box::pin(f(peer, error))));
        self
    }
    pub fn on_upgrade<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(ChannelRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<WebSocketUpgradeResult, BoxError>> + Send + 'static,
    {
        self.upgrade = Some(Arc::new(move |request| Box::pin(f(request))));
        self
    }
}

/// Handler for a `ws` route: runs once per upgrade request and returns the hooks.
pub type WebSocketRouteHandler = Arc<
    dyn Fn(
            ChannelRequest,
            RouteHandlerArgs,
        ) -> BoxFuture<'static, Result<WebSocketRouteHooks, BoxError>>
        + Send
        + Sync,
>;

/// An HTTP route descriptor (method, path, handler).
#[derive(Clone)]
pub struct HttpRouteDefinition {
    pub method: ChannelMethod,
    pub path: String,
    pub handler: RouteHandler,
}

/// A WebSocket route descriptor produced by [`ws`].
#[derive(Clone)]
pub struct WebSocketRouteDefinition {
    pub path: String,
    pub handler: WebSocketRouteHandler,
}

/// A single channel route.
#[derive(Clone)]
pub enum RouteDefinition {
    Http(HttpRouteDefinition),
    WebSocket(WebSocketRouteDefinition),
}

impl std::fmt::Debug for RouteDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.method().as_str(), self.path())
    }
}

impl RouteDefinition {
    pub fn method(&self) -> ChannelRouteMethod {
        match self {
            RouteDefinition::Http(route) => route.method.into(),
            RouteDefinition::WebSocket(_) => ChannelRouteMethod::Websocket,
        }
    }
    pub fn path(&self) -> &str {
        match self {
            RouteDefinition::Http(route) => &route.path,
            RouteDefinition::WebSocket(route) => &route.path,
        }
    }
    pub fn descriptor(&self) -> RouteDescriptor {
        RouteDescriptor {
            method: self.method(),
            path: self.path().to_string(),
        }
    }
    pub fn as_http(&self) -> Option<&HttpRouteDefinition> {
        match self {
            RouteDefinition::Http(route) => Some(route),
            RouteDefinition::WebSocket(_) => None,
        }
    }
    pub fn as_websocket(&self) -> Option<&WebSocketRouteDefinition> {
        match self {
            RouteDefinition::Http(_) => None,
            RouteDefinition::WebSocket(route) => Some(route),
        }
    }
    pub fn is_http(&self) -> bool {
        matches!(self, RouteDefinition::Http(_))
    }
    pub fn is_websocket(&self) -> bool {
        matches!(self, RouteDefinition::WebSocket(_))
    }
}

fn http_route<F, Fut>(method: ChannelMethod, path: impl Into<String>, handler: F) -> RouteDefinition
where
    F: Fn(ChannelRequest, RouteHandlerArgs) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<ChannelResponse, BoxError>> + Send + 'static,
{
    RouteDefinition::Http(HttpRouteDefinition {
        method,
        path: path.into(),
        handler: route_handler(handler),
    })
}

macro_rules! route_helper {
    ($(#[$meta:meta])* $name:ident, $method:expr) => {
        $(#[$meta])*
        pub fn $name<F, Fut>(path: impl Into<String>, handler: F) -> RouteDefinition
        where
            F: Fn(ChannelRequest, RouteHandlerArgs) -> Fut + Send + Sync + 'static,
            Fut: Future<Output = Result<ChannelResponse, BoxError>> + Send + 'static,
        {
            http_route($method, path, handler)
        }
    };
}

route_helper!(/// Declares an HTTP `GET` route at `path`.
    get, ChannelMethod::Get);
route_helper!(/// Declares an HTTP `HEAD` route at `path`.
    head, ChannelMethod::Head);
route_helper!(/// Declares an HTTP `POST` route at `path`.
    post, ChannelMethod::Post);
route_helper!(/// Declares an HTTP `PUT` route at `path`.
    put, ChannelMethod::Put);
route_helper!(/// Declares an HTTP `PATCH` route at `path`.
    patch, ChannelMethod::Patch);
route_helper!(/// Declares an HTTP `DELETE` route at `path`.
    delete, ChannelMethod::Delete);
route_helper!(/// Declares an HTTP `OPTIONS` route at `path`.
    options, ChannelMethod::Options);

/// Declares a WebSocket channel route. The handler runs once per upgrade request and returns
/// the lifecycle hooks for that connection.
pub fn ws<F, Fut>(path: impl Into<String>, handler: F) -> RouteDefinition
where
    F: Fn(ChannelRequest, RouteHandlerArgs) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<WebSocketRouteHooks, BoxError>> + Send + 'static,
{
    RouteDefinition::WebSocket(WebSocketRouteDefinition {
        path: path.into(),
        handler: Arc::new(move |request, args| Box::pin(handler(request, args))),
    })
}

/// Declares an HTTP route from an already-boxed handler.
pub fn http_route_from(
    method: ChannelMethod,
    path: impl Into<String>,
    handler: RouteHandler,
) -> RouteDefinition {
    RouteDefinition::Http(HttpRouteDefinition {
        method,
        path: path.into(),
        handler,
    })
}
