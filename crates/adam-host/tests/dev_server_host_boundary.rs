//! The worker-host halves of eve's dev-server scenarios (the supervisor halves are in
//! `adam-cli/tests/dev_server_{drain,chaos}_scenario.rs`):
//!
//! - `test/scenarios/dev-server-drain.scenario.test.ts`: "reports a socket-derived client address
//!   despite forged forwarding headers".
//! - `test/scenarios/dev-server-chaos.scenario.test.ts`: "reports the socket peer as the client
//!   address despite forged headers" and "rejects untrusted internal transport requests on the
//!   public listener".
//!
//! `adam dev`'s proxy reaches its worker over loopback, and the worker's host must report that
//! socket peer, not client-supplied forwarding metadata, as a route's `requestIp`. The host is
//! served here exactly as a worker serves it (`into_make_service_with_connect_info`, development
//! mode).

mod support;

use support::*;

/// A development-mode host with one `GET /drain/request-ip` route answering its `requestIp`,
/// served on a loopback socket.
async fn serve_request_ip_host() -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let channel = define_channel(ChannelDefinition::<()>::new(vec![
        adam_channel::routes::get(
            "/drain/request-ip",
            |_request, args: RouteHandlerArgs| async move {
                Ok(ChannelResponse::text(
                    StatusCode::OK,
                    args.request_ip.unwrap_or_default(),
                ))
            },
        ),
    ]));
    let state = test_state_with_mode(
        Arc::default(),
        resolve("drain", channel),
        HostMode::Development,
    );
    let router = adam_host::dispatch::mount(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });
    (addr, server)
}

/// Sends one raw request and returns `(status, body)`.
async fn send(addr: SocketAddr, head: &str, body: &str) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "{head}\r\nHost: {addr}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("no status line: {response:?}"));
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, body)
}

#[tokio::test]
async fn reports_a_socket_derived_client_address_despite_forged_forwarding_headers() {
    let (addr, server) = serve_request_ip_host().await;
    let (status, address) = send(
        addr,
        "GET /drain/request-ip HTTP/1.1\r\nx-forwarded-for: 203.0.113.7",
        "",
    )
    .await;
    assert_eq!(status, 200);
    assert_ne!(address, "203.0.113.7");
    assert!(address.contains("127.0.0.1"), "{address:?}");
    server.abort();
}

#[tokio::test]
async fn reports_the_socket_peer_as_the_client_address_despite_forged_headers() {
    let (addr, server) = serve_request_ip_host().await;
    // Every client-address header name eve's dev parent trusts, forged.
    let (status, address) = send(
        addr,
        "GET /drain/request-ip HTTP/1.1\r\nx-eve-dev-client-address: 203.0.113.7\r\n\
         x-eve-dev-client-address-signature: forged\r\nx-forwarded-for: 203.0.113.7",
        "",
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(address, "127.0.0.1");
    server.abort();
}

/// eve's dev parent exposes an internal workflow transport (`/eve/v1/dev/internal/workflow-world`,
/// forwarded `/.well-known/workflow/v1/flow` deliveries) that must refuse untrusted callers. An
/// adam worker runs its workflow engine in-process, so the public listener must not serve either
/// path at all: a forged call is refused and never dispatched.
#[tokio::test]
async fn rejects_untrusted_internal_transport_requests_on_the_public_listener() {
    let (addr, server) = serve_request_ip_host().await;

    let (world_call, _) = send(
        addr,
        "POST /eve/v1/dev/internal/workflow-world HTTP/1.1",
        "{}",
    )
    .await;
    assert!(matches!(world_call, 401 | 404), "{world_call}");

    let (forged_delivery, _) = send(
        addr,
        "POST /.well-known/workflow/v1/flow HTTP/1.1\r\nx-eve-dev-workflow-delivery: forged\r\n\
         x-vqs-message-attempt: 1\r\nx-vqs-message-id: msg_forged\r\nx-vqs-queue-name: forged-queue",
        r#"{"runId":"wrun_forged"}"#,
    )
    .await;
    assert!(matches!(forged_delivery, 401 | 404), "{forged_delivery}");
    server.abort();
}
