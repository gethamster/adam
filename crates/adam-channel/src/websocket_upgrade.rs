//! Raw upgrade escape hatch (`channel/websocket-upgrade-server.ts`).
//!
//! eve exposes a Node `http.Server` facade so SDKs that bind `server.on("upgrade", ...)` can
//! run inside a `WS()` route. adam exposes the host's raw upgrade tuple through a request
//! extension: the host attaches [`RawWebSocketUpgrade`] to the upgrade request when it can hand
//! the socket over, and [`create_websocket_upgrade_route`] forwards it to registered listeners.

use std::any::Any;
use std::sync::Arc;

use http::StatusCode;
use parking_lot::Mutex;

use crate::BoxError;
use crate::BoxFuture;
use crate::http::{ChannelRequest, json_error};
use crate::routes::{WebSocketRouteHandler, WebSocketRouteHooks, WebSocketUpgradeResult};

/// Host-owned raw upgrade payload. The concrete type is host-specific (for example the hyper
/// `OnUpgrade` future); listeners downcast it.
pub struct RawWebSocketUpgrade {
    pub payload: Mutex<Option<Box<dyn Any + Send>>>,
}

impl RawWebSocketUpgrade {
    pub fn new(payload: Box<dyn Any + Send>) -> Self {
        Self {
            payload: Mutex::new(Some(payload)),
        }
    }
    /// Takes the raw payload; `None` once consumed.
    pub fn take(&self) -> Option<Box<dyn Any + Send>> {
        self.payload.lock().take()
    }
}

/// A listener for raw upgrades (`server.on("upgrade", listener)`).
pub type UpgradeListener = Arc<
    dyn Fn(ChannelRequest, Arc<RawWebSocketUpgrade>) -> BoxFuture<'static, Result<(), BoxError>>
        + Send
        + Sync,
>;

/// The escape-hatch server facade: a listener list plus a `ws` route handler that forwards
/// matched raw upgrade events into it.
#[derive(Clone, Default)]
pub struct WebSocketUpgradeServer {
    listeners: Arc<Mutex<Vec<UpgradeListener>>>,
}

impl WebSocketUpgradeServer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn on_upgrade<F, Fut>(&self, listener: F)
    where
        F: Fn(ChannelRequest, Arc<RawWebSocketUpgrade>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.listeners
            .lock()
            .push(Arc::new(move |request, upgrade| {
                Box::pin(listener(request, upgrade))
            }));
    }

    pub fn listener_count(&self) -> usize {
        self.listeners.lock().len()
    }

    /// The `ws` route handler that forwards raw upgrades to the listeners.
    pub fn route(&self) -> WebSocketRouteHandler {
        let listeners = self.listeners.clone();
        Arc::new(move |_, _| {
            let listeners = listeners.clone();
            Box::pin(async move {
                Ok(WebSocketRouteHooks::default().on_upgrade(move |request| {
                    let listeners = listeners.clone();
                    async move { dispatch_raw_upgrade(&listeners, request).await }
                }))
            })
        })
    }
}

/// Creates the server facade plus a `ws` route handler (`createWebSocketUpgradeServer`).
pub fn create_websocket_upgrade_route() -> (WebSocketUpgradeServer, WebSocketRouteHandler) {
    let server = WebSocketUpgradeServer::new();
    let route = server.route();
    (server, route)
}

async fn dispatch_raw_upgrade(
    listeners: &Mutex<Vec<UpgradeListener>>,
    request: ChannelRequest,
) -> Result<WebSocketUpgradeResult, BoxError> {
    let Some(upgrade) = request.extensions.get_arc::<RawWebSocketUpgrade>() else {
        return Ok(WebSocketUpgradeResult::Reject(json_error(
            StatusCode::NOT_IMPLEMENTED,
            "This WebSocket route cannot expose a Node upgrade event on the current host.",
        )));
    };
    let listeners: Vec<UpgradeListener> = listeners.lock().clone();
    if listeners.is_empty() {
        return Ok(WebSocketUpgradeResult::Reject(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "No upgrade listeners are registered on this WebSocket server bridge.",
        )));
    }
    for listener in listeners {
        listener(request.clone(), upgrade.clone()).await?;
    }
    Ok(WebSocketUpgradeResult::Accept {
        context: None,
        handled: true,
        headers: Default::default(),
        namespace: None,
    })
}

#[cfg(test)]
#[path = "websocket_upgrade_tests.rs"]
mod websocket_upgrade_tests;
