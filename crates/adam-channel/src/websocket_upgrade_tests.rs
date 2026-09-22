//! Cases ported 1:1 from eve `channel/websocket-upgrade-server.test.ts`.
//!
//! eve hands SDKs a Node `http.Server` whose `"upgrade"` listeners receive the host's raw
//! `(request, socket, head)` tuple. adam's host attaches that tuple as a
//! [`RawWebSocketUpgrade`] request extension; listeners receive the request and the payload.

use std::sync::Arc;

use http::Method;
use serde_json::json;

use super::*;
use crate::define_channel::{ChannelDefinition, define_channel};
use crate::http::ChannelResponse;
use crate::routes::post;
use crate::testing::{RecordingRuntime, WaitUntilCollector, route_args};

/// A host-specific raw upgrade payload (eve's `{ head, socket }`).
struct NodeUpgrade {
    head: &'static str,
    socket_id: u32,
}

fn upgrade_request(url: &str, raw: Option<NodeUpgrade>) -> ChannelRequest {
    let mut request = ChannelRequest::new(Method::GET, url::Url::parse(url).unwrap());
    if let Some(raw) = raw {
        request
            .extensions
            .insert_arc(Arc::new(RawWebSocketUpgrade::new(Box::new(raw))));
    }
    request
}

async fn create_hooks(server: &WebSocketUpgradeServer) -> WebSocketRouteHooks {
    let channel = define_channel(ChannelDefinition::<()>::new(vec![post(
        "/unused".to_string(),
        |_request, _args| async { Ok(ChannelResponse::text(StatusCode::OK, "ok")) },
    )]));
    let args = route_args(
        &channel,
        "voice",
        Arc::new(RecordingRuntime::default()),
        &WaitUntilCollector::default(),
    );
    (server.route())(upgrade_request("https://eve.test/voice", None), args)
        .await
        .unwrap()
}

async fn run_upgrade(
    hooks: &WebSocketRouteHooks,
    request: ChannelRequest,
) -> WebSocketUpgradeResult {
    (hooks
        .upgrade
        .clone()
        .expect("the bridge registers an upgrade hook"))(request)
    .await
    .unwrap()
}

fn rejection(result: WebSocketUpgradeResult) -> (StatusCode, serde_json::Value) {
    let WebSocketUpgradeResult::Reject(response) = result else {
        panic!("expected a rejection response");
    };
    (response.status, response.body_json().unwrap())
}

#[test]
fn creates_an_unlistened_node_server_for_sdk_upgrade_listeners() {
    let (server, _route) = create_websocket_upgrade_route();
    assert_eq!(server.listener_count(), 0);
}

#[tokio::test]
async fn forwards_matched_raw_node_upgrades_into_registered_server_listeners() {
    let server = WebSocketUpgradeServer::new();
    let hooks = create_hooks(&server).await;
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let recorded = seen.clone();
    server.on_upgrade(move |request, upgrade| {
        let recorded = recorded.clone();
        async move {
            tokio::task::yield_now().await;
            let raw = upgrade.take().expect("raw upgrade payload");
            let raw = raw.downcast::<NodeUpgrade>().expect("node upgrade tuple");
            recorded.lock().push(format!(
                "{}?{}:{}:{}",
                request.url.path(),
                request.url.query().unwrap_or_default(),
                raw.head,
                raw.socket_id == 7
            ));
            Ok(())
        }
    });

    let result = run_upgrade(
        &hooks,
        upgrade_request(
            "https://eve.test/voice?token=abc",
            Some(NodeUpgrade {
                head: "head",
                socket_id: 7,
            }),
        ),
    )
    .await;

    assert!(matches!(
        result,
        WebSocketUpgradeResult::Accept { handled: true, .. }
    ));
    assert_eq!(*seen.lock(), vec!["/voice?token=abc:head:true".to_string()]);
}

#[tokio::test]
async fn fills_a_missing_node_request_url_from_the_web_upgrade_request() {
    let server = WebSocketUpgradeServer::new();
    let hooks = create_hooks(&server).await;
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let recorded = seen.clone();
    server.on_upgrade(move |request, _upgrade| {
        recorded.lock().push(format!(
            "{}?{}",
            request.url.path(),
            request.url.query().unwrap_or_default()
        ));
        async { Ok(()) }
    });

    let result = run_upgrade(
        &hooks,
        upgrade_request(
            "https://eve.test/voice?token=from-web-request",
            Some(NodeUpgrade {
                head: "head",
                socket_id: 1,
            }),
        ),
    )
    .await;

    assert!(matches!(
        result,
        WebSocketUpgradeResult::Accept { handled: true, .. }
    ));
    assert_eq!(
        *seen.lock(),
        vec!["/voice?token=from-web-request".to_string()]
    );
}

#[tokio::test]
async fn returns_a_clear_response_when_the_current_host_has_no_node_upgrade_tuple() {
    let server = WebSocketUpgradeServer::new();
    server.on_upgrade(|_request, _upgrade| async { Ok(()) });
    let hooks = create_hooks(&server).await;

    let result = run_upgrade(&hooks, upgrade_request("https://eve.test/voice", None)).await;

    assert_eq!(
        rejection(result),
        (
            StatusCode::NOT_IMPLEMENTED,
            json!({
                "error": "This WebSocket route cannot expose a Node upgrade event on the current host.",
                "ok": false,
            })
        )
    );
}

#[tokio::test]
async fn returns_a_clear_response_when_no_upgrade_listener_has_been_attached() {
    let server = WebSocketUpgradeServer::new();
    let hooks = create_hooks(&server).await;

    let result = run_upgrade(
        &hooks,
        upgrade_request(
            "https://eve.test/voice?token=abc",
            Some(NodeUpgrade {
                head: "head",
                socket_id: 1,
            }),
        ),
    )
    .await;

    assert_eq!(
        rejection(result),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({
                "error": "No upgrade listeners are registered on this WebSocket server bridge.",
                "ok": false,
            })
        )
    );
}
