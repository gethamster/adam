//! Bridges axum's WebSocket upgrade to [`adam_channel::routes::WebSocketPeer`]
//! (`channel/routes.ts`'s `WS()` route contract; eve runs this over uWebSockets, adam over
//! axum/tokio-tungstenite).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, LazyLock};

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::routes::{
    WebSocketData, WebSocketMessage, WebSocketPeer, WebSocketRouteHandler, WebSocketUpgradeResult,
};
use adam_protocol::JsonValue;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use futures::{SinkExt, StreamExt};
use parking_lot::Mutex;
use tokio::sync::mpsc;

use crate::BoxError;

/// One process-wide topic hub: `publish(topic, ...)` fans a frame out to every peer currently
/// subscribed, mirroring eve's in-process `WebSocketTopicHub`. Scoped per process rather than per
/// channel because eve's own hub is host-wide too.
static TOPIC_HUB: LazyLock<Mutex<HashMap<String, Vec<Arc<PeerInner>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

struct PeerInner {
    id: String,
    namespace: String,
    request: ChannelRequest,
    remote_address: Option<String>,
    context: Arc<Mutex<serde_json::Map<String, JsonValue>>>,
    topics: Mutex<BTreeSet<String>>,
    outbox: mpsc::UnboundedSender<PeerCommand>,
}

enum PeerCommand {
    Send(Message),
    Close(Option<u16>, Option<String>),
}

/// [`WebSocketPeer`] backed by an axum `WebSocket` split sink driven on a dedicated task.
struct AxumWebSocketPeer {
    inner: Arc<PeerInner>,
}

impl WebSocketPeer for AxumWebSocketPeer {
    fn id(&self) -> &str {
        &self.inner.id
    }
    fn context(&self) -> Arc<Mutex<serde_json::Map<String, JsonValue>>> {
        self.inner.context.clone()
    }
    fn namespace(&self) -> &str {
        &self.inner.namespace
    }
    fn request(&self) -> &ChannelRequest {
        &self.inner.request
    }
    fn remote_address(&self) -> Option<&str> {
        self.inner.remote_address.as_deref()
    }
    fn topics(&self) -> BTreeSet<String> {
        self.inner.topics.lock().clone()
    }
    fn close(&self, code: Option<u16>, reason: Option<String>) {
        let _ = self.inner.outbox.send(PeerCommand::Close(code, reason));
    }
    fn publish(&self, topic: &str, data: WebSocketData) {
        publish_to_topic(topic, data);
    }
    fn send(&self, data: WebSocketData) {
        let _ = self
            .inner
            .outbox
            .send(PeerCommand::Send(to_axum_message(data)));
    }
    fn subscribe(&self, topic: &str) {
        self.inner.topics.lock().insert(topic.to_string());
        TOPIC_HUB
            .lock()
            .entry(topic.to_string())
            .or_default()
            .push(self.inner.clone());
    }
    fn terminate(&self) {
        let _ = self.inner.outbox.send(PeerCommand::Close(None, None));
    }
    fn unsubscribe(&self, topic: &str) {
        self.inner.topics.lock().remove(topic);
        if let Some(peers) = TOPIC_HUB.lock().get_mut(topic) {
            peers.retain(|peer| peer.id != self.inner.id);
        }
    }
}

fn publish_to_topic(topic: &str, data: WebSocketData) {
    let message = to_axum_message(data);
    let peers = TOPIC_HUB.lock().get(topic).cloned().unwrap_or_default();
    for peer in peers {
        let _ = peer.outbox.send(PeerCommand::Send(message.clone()));
    }
}

fn to_axum_message(data: WebSocketData) -> Message {
    match data {
        WebSocketData::Text(text) => Message::Text(text.into()),
        WebSocketData::Binary(bytes) => Message::Binary(bytes),
    }
}

fn from_axum_message(message: Message) -> Option<WebSocketData> {
    match message {
        Message::Text(text) => Some(WebSocketData::Text(text.to_string())),
        Message::Binary(bytes) => Some(WebSocketData::Binary(bytes)),
        Message::Ping(_) | Message::Pong(_) | Message::Close(_) => None,
    }
}

/// Runs one accepted WebSocket connection's `open` / `message` / `close` / `error` hooks
/// (`WebSocketRouteHooks`) against an axum socket until it closes.
pub async fn drive_websocket(
    socket: WebSocket,
    request: ChannelRequest,
    remote_address: Option<String>,
    namespace: String,
    headers: BTreeMap<String, String>,
    context: serde_json::Map<String, JsonValue>,
    hooks: adam_channel::routes::WebSocketRouteHooks,
) {
    let _ = headers; // Surfaced to the client by the upgrade response, not read back here.
    let (mut sink, mut stream) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<PeerCommand>();
    let inner = Arc::new(PeerInner {
        id: adam_protocol::ulid::create_ulid(),
        namespace,
        request,
        remote_address,
        context: Arc::new(Mutex::new(context)),
        topics: Mutex::new(BTreeSet::new()),
        outbox: tx,
    });
    let peer: Arc<dyn WebSocketPeer> = Arc::new(AxumWebSocketPeer {
        inner: inner.clone(),
    });

    if let Some(open) = &hooks.open
        && let Err(error) = open(peer.clone()).await
    {
        report_hook_error(&hooks, &peer, error).await;
    }

    let writer = tokio::spawn(async move {
        while let Some(command) = rx.recv().await {
            match command {
                PeerCommand::Send(message) => {
                    if sink.send(message).await.is_err() {
                        break;
                    }
                }
                PeerCommand::Close(code, reason) => {
                    let frame = CloseFrame {
                        code: code.unwrap_or(1000),
                        reason: reason.unwrap_or_default().into(),
                    };
                    let _ = sink.send(Message::Close(Some(frame))).await;
                    break;
                }
            }
        }
    });

    let mut close_code = None;
    let mut close_reason = None;
    while let Some(next) = stream.next().await {
        match next {
            Ok(Message::Close(frame)) => {
                close_code = frame.as_ref().map(|f| f.code);
                close_reason = frame.as_ref().map(|f| f.reason.to_string());
                break;
            }
            Ok(message) => {
                if let Some(data) = from_axum_message(message)
                    && let Some(handler) = &hooks.message
                {
                    let websocket_message = WebSocketMessage {
                        id: adam_protocol::ulid::create_ulid(),
                        data,
                    };
                    if let Err(error) = handler(peer.clone(), websocket_message).await {
                        report_hook_error(&hooks, &peer, error).await;
                    }
                }
            }
            Err(_) => break,
        }
    }

    for topics in TOPIC_HUB.lock().values_mut() {
        topics.retain(|candidate| candidate.id != inner.id);
    }
    if let Some(close) = &hooks.close {
        let _ = close(peer.clone(), close_code, close_reason).await;
    }
    drop(peer);
    let _ = writer.await;
}

async fn report_hook_error(
    hooks: &adam_channel::routes::WebSocketRouteHooks,
    peer: &Arc<dyn WebSocketPeer>,
    error: BoxError,
) {
    if let Some(on_error) = &hooks.error {
        let _ = on_error(peer.clone(), error).await;
    } else {
        tracing::error!(%error, "unhandled WebSocket hook error");
    }
}

/// Runs a channel's `ws()` handler for one upgrade request: resolves the
/// [`WebSocketRouteHooks`](adam_channel::routes::WebSocketRouteHooks)
/// (rejecting when the handler's own `upgrade` hook declines), then performs the axum upgrade and
/// drives the connection.
pub async fn handle_websocket_upgrade(
    handler: WebSocketRouteHandler,
    channel_request: ChannelRequest,
    args: adam_channel::routes::RouteHandlerArgs,
    ws: WebSocketUpgrade,
) -> Result<axum::response::Response, ChannelResponse> {
    let hooks = handler(channel_request.clone(), args)
        .await
        .map_err(|error| {
            // eve's `logError(log, "channel websocket handler threw", …)`: never echo the
            // handler's error text to the client, only an id to correlate with the log.
            let error_id = adam_protocol::ulid::create_ulid();
            tracing::error!(%error, error_id, path = %channel_request.path(), "channel websocket handler threw");
            adam_channel::http::json_error_with_id(
                http::StatusCode::INTERNAL_SERVER_ERROR,
                "Channel websocket handler failed.",
                error_id,
            )
        })?;

    let mut namespace = String::new();
    let mut context = serde_json::Map::new();
    let mut headers = BTreeMap::new();
    if let Some(upgrade_hook) = &hooks.upgrade {
        match upgrade_hook(channel_request.clone())
            .await
            .map_err(|error| {
                adam_channel::http::json_error(
                    http::StatusCode::INTERNAL_SERVER_ERROR,
                    error.to_string(),
                )
            })? {
            WebSocketUpgradeResult::Proceed => {}
            WebSocketUpgradeResult::Reject(response) => return Err(response),
            WebSocketUpgradeResult::Accept {
                context: accepted_context,
                headers: accepted_headers,
                namespace: accepted_namespace,
                handled: _,
            } => {
                context = accepted_context.unwrap_or_default();
                headers = accepted_headers;
                namespace = accepted_namespace.unwrap_or_default();
            }
        }
    }

    let remote_address = channel_request
        .header("x-forwarded-for")
        .map(|value| value.split(',').next().unwrap_or(value).trim().to_string());

    let response_headers = headers.clone();
    let mut response = ws.on_upgrade(move |socket| {
        drive_websocket(
            socket,
            channel_request,
            remote_address,
            namespace,
            headers,
            context,
            hooks,
        )
    });
    for (name, value) in &response_headers {
        if let (Ok(name), Ok(value)) = (
            http::HeaderName::from_bytes(name.as_bytes()),
            http::HeaderValue::from_str(value),
        ) {
            response.headers_mut().insert(name, value);
        }
    }
    Ok(response)
}
