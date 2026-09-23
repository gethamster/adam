//! "reports a socket-derived client address despite forged forwarding headers", from eve's
//! `test/scenarios/dev-server-drain.scenario.test.ts` (the supervisor cases are in
//! `adam-cli/tests/dev_server_drain_scenario.rs`).
//!
//! `adam dev`'s proxy reaches its worker over loopback, and the worker's host must report that
//! socket peer, not a client-supplied `x-forwarded-for`, as a route's `requestIp`. The host is
//! served here exactly as a worker serves it (`into_make_service_with_connect_info`).

mod support;

use support::*;

#[tokio::test]
async fn reports_a_socket_derived_client_address_despite_forged_forwarding_headers() {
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
    let state = test_state(Arc::default(), resolve("drain", channel));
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

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "GET /drain/request-ip HTTP/1.1\r\nHost: {addr}\r\nx-forwarded-for: 203.0.113.7\r\n\
         Connection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response:?}");
    let address = response.split("\r\n\r\n").nth(1).unwrap_or_default();
    assert_ne!(address, "203.0.113.7");
    assert!(address.contains("127.0.0.1"), "{address:?}");
    server.abort();
}
