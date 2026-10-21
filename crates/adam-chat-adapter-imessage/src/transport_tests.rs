//! Real HTTP/2 gRPC journeys against byte fixtures derived from the pinned provider protos.
use crate::*;
use http_body_util::{BodyExt, Full};
use hyper::{body::Bytes, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::Mutex;
use serde_json::json;
use std::{convert::Infallible, sync::Arc};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};
#[derive(Clone)]
struct Call {
    path: String,
    authorization: String,
    body: Vec<u8>,
}
async fn grpc(response: Vec<u8>) -> (String, Arc<Mutex<Vec<Call>>>, tokio::task::JoinHandle<()>) {
    grpc_status(response, "0").await
}
async fn grpc_status(
    response: Vec<u8>,
    status: &'static str,
) -> (String, Arc<Mutex<Vec<Call>>>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let task = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let response = response.clone();
            let calls = recorded.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let response = response.clone();
                    let calls = calls.clone();
                    async move {
                        let path = request.uri().path().to_owned();
                        let authorization = request.headers()["authorization"]
                            .to_str()
                            .unwrap()
                            .to_owned();
                        let body = request
                            .into_body()
                            .collect()
                            .await
                            .unwrap()
                            .to_bytes()
                            .to_vec();
                        calls.lock().push(Call {
                            path,
                            authorization,
                            body,
                        });
                        let mut frame = vec![0];
                        frame.extend_from_slice(&(response.len() as u32).to_be_bytes());
                        frame.extend_from_slice(&response);
                        Ok::<_, Infallible>(
                            hyper::Response::builder()
                                .header("content-type", "application/grpc")
                                .header("grpc-status", status)
                                .body(Full::new(Bytes::from(frame)))
                                .unwrap(),
                        )
                    }
                });
                let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    (format!("http://{address}"), calls, task)
}
async fn cloud() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST")).and(path("/projects/project-1/imessage/tokens")).and(header("authorization","Basic cHJvamVjdC0xOnNlY3JldA==")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"succeed":true,"data":{"type":"shared","token":"signed-token","expiresIn":3600}}))).expect(1).mount(&server).await;
    server
}
fn credentials() -> IMessageCredentials {
    IMessageCredentials {
        project_id: "project-1".into(),
        project_secret: "secret".into(),
    }
}
fn message_response(chat: &str) -> Vec<u8> {
    // MessageResponse.message(field1), Message.guid(field1), content(field2),
    // is_from_me(field21), chat_guids(field92). The field tags are fixed provider wire bytes.
    let mut message = hex::decode("0a056d73672d3112070a0568656c6c6fa80101e205").unwrap();
    message.push(chat.len() as u8);
    message.extend_from_slice(chat.as_bytes());
    let mut response = vec![0x0a, message.len() as u8];
    response.extend_from_slice(&message);
    response
}
#[tokio::test]
async fn native_send_uses_basic_exchange_bearer_grpc_and_exact_protobuf_tags() {
    let cloud = cloud().await;
    let chat = "iMessage;-;+15550000001";
    let (endpoint, calls, task) = grpc(message_response(chat)).await;
    let client = IMessageApiClient::with_grpc_endpoint(cloud.uri(), endpoint);
    let thread = format!("imessage:{chat}~+15550000002");
    let (id, raw) = client
        .post_message(&credentials(), &thread, &json!({"markdown":"**hello**"}))
        .await
        .unwrap();
    assert_eq!(id, "msg-1");
    assert_eq!(raw["content"]["text"], "hello");
    client
        .mark_read(&credentials(), &thread, "msg-1")
        .await
        .unwrap();
    let calls = calls.lock();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0].path,
        "/photon.imessage.v1.MessageService/SendTextMessage"
    );
    assert_eq!(calls[0].authorization, "Bearer signed-token");
    let body = &calls[0].body;
    assert_eq!(body[0], 0);
    assert_eq!(
        u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize,
        body.len() - 5
    );
    // chat_guid =1, text=2; plain-text Markdown was converted before transport.
    assert_eq!(
        &body[5..5 + 2 + chat.len()],
        [&[0x0a, chat.len() as u8][..], chat.as_bytes()].concat()
    );
    assert!(body.windows(7).any(|bytes| bytes == b"\x12\x05hello"));
    assert_eq!(
        calls[1].path,
        "/photon.imessage.v1.ChatService/MarkChatRead"
    );
    assert_eq!(
        &calls[1].body[5..],
        [&[0x0a, chat.len() as u8][..], chat.as_bytes()].concat()
    );
    task.abort();
}
#[tokio::test]
async fn by_id_lookup_rejects_foreign_conversation_before_an_edit_rpc() {
    let cloud = cloud().await;
    let (endpoint, calls, task) = grpc(message_response("foreign-chat")).await;
    let client = IMessageApiClient::with_grpc_endpoint(cloud.uri(), endpoint);
    assert!(
        client
            .edit_message(
                &credentials(),
                "imessage:iMessage;-;+15550000001",
                "msg-1",
                &json!({"markdown":"replace"})
            )
            .await
            .is_err()
    );
    let calls = calls.lock();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].path,
        "/photon.imessage.v1.MessageService/GetMessage"
    );
    assert_eq!(&calls[0].body[5..], b"\x12\x05msg-1");
    task.abort();
}

#[tokio::test]
async fn dedicated_tokens_select_the_exact_phone_and_reject_missing_or_ambiguous_routes() {
    let cloud = MockServer::start().await;
    Mock::given(method("POST")).and(path("/projects/project-1/imessage/tokens")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"succeed":true,"data":{"type":"dedicated","auth":{"first":"first-token","second":"second-token"},"numbers":{"first":"+15550000001","second":"+15550000002"},"expiresIn":3600}}))).expect(1).mount(&cloud).await;
    let chat = "iMessage;-;+15550000003";
    let (endpoint, calls, task) = grpc(message_response(chat)).await;
    let client = IMessageApiClient::with_grpc_endpoint(cloud.uri(), endpoint);
    client
        .post_message(
            &credentials(),
            &format!("imessage:{chat}~+15550000002"),
            &json!({"markdown":"hello"}),
        )
        .await
        .unwrap();
    assert!(
        client
            .post_message(
                &credentials(),
                &format!("imessage:{chat}"),
                &json!({"markdown":"hello"})
            )
            .await
            .is_err()
    );
    assert!(
        client
            .post_message(
                &credentials(),
                &format!("imessage:{chat}~+15559999999"),
                &json!({"markdown":"hello"})
            )
            .await
            .is_err()
    );
    assert_eq!(calls.lock().len(), 1);
    assert_eq!(calls.lock()[0].authorization, "Bearer second-token");
    task.abort();
}
#[tokio::test]
async fn rotated_project_secrets_require_a_new_token_exchange() {
    let cloud = MockServer::start().await;
    for (authorization, token) in [
        ("Basic cHJvamVjdC0xOnNlY3JldA==", "first-token"),
        ("Basic cHJvamVjdC0xOnJvdGF0ZWQ=", "second-token"),
    ] {
        Mock::given(method("POST"))
            .and(path("/projects/project-1/imessage/tokens"))
            .and(header("authorization", authorization))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({"succeed":true,"data":{"type":"shared","token":token,"expiresIn":3600}}),
            ))
            .expect(1)
            .mount(&cloud)
            .await;
    }
    let (endpoint, calls, task) = grpc(Vec::new()).await;
    let client = IMessageApiClient::with_grpc_endpoint(cloud.uri(), endpoint);
    client
        .mark_read(&credentials(), "imessage:chat-one", "one")
        .await
        .unwrap();
    let rotated = IMessageCredentials {
        project_id: "project-1".into(),
        project_secret: "rotated".into(),
    };
    client
        .mark_read(&rotated, "imessage:chat-one", "one")
        .await
        .unwrap();
    let calls = calls.lock();
    assert_eq!(
        calls
            .iter()
            .map(|call| call.authorization.as_str())
            .collect::<Vec<_>>(),
        vec!["Bearer first-token", "Bearer second-token"]
    );
    task.abort();
}
#[tokio::test]
async fn token_grants_with_expired_lifetimes_or_untrusted_host_ids_fail_before_grpc() {
    for data in [
        json!({"type":"shared","token":"token","expiresIn":0}),
        json!({"type":"dedicated","auth":{"evil.example":"token"},"numbers":{"evil.example":"+15550000001"},"expiresIn":3600}),
    ] {
        let cloud = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"succeed":true,"data":data})),
            )
            .mount(&cloud)
            .await;
        let (endpoint, calls, task) = grpc(Vec::new()).await;
        let client = IMessageApiClient::with_grpc_endpoint(cloud.uri(), endpoint);
        assert!(
            client
                .mark_read(&credentials(), "imessage:chat-one~+15550000001", "one")
                .await
                .is_err()
        );
        assert!(calls.lock().is_empty());
        task.abort();
    }
}

#[tokio::test]
async fn grpc_not_found_is_optional_but_authorization_errors_are_not_success() {
    for (status, optional) in [("5", true), ("7", false)] {
        let cloud = cloud().await;
        let (endpoint, calls, task) = grpc_status(Vec::new(), status).await;
        let client = IMessageApiClient::with_grpc_endpoint(cloud.uri(), endpoint);
        let result = client
            .fetch_message(&credentials(), "imessage:chat-one", "missing")
            .await;
        if optional {
            assert!(result.unwrap().is_none());
        } else {
            assert!(result.is_err());
        }
        assert_eq!(calls.lock().len(), 1);
        task.abort();
    }
}
#[tokio::test]
async fn provider_send_error_is_not_reported_as_published() {
    let cloud = cloud().await;
    let chat = "chat-one";
    let mut response = message_response(chat);
    response[1] += 3;
    response.extend_from_slice(&[0x90, 0x02, 0x01]); // Message.send_error_code field34=1.
    let (endpoint, _, task) = grpc(response).await;
    let client = IMessageApiClient::with_grpc_endpoint(cloud.uri(), endpoint);
    assert!(
        client
            .post_message(
                &credentials(),
                "imessage:chat-one",
                &json!({"markdown":"hello"})
            )
            .await
            .is_err()
    );
    task.abort();
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "Native transport fixture deadline bounds a rejected network call."
)]
async fn invalid_rpc_destinations_are_rejected_before_any_project_secret_exchange() {
    let cloud = cloud().await;
    for endpoint in [
        "http://not-loopback.invalid",
        "https://user:password@example.com",
        "https://example.com?token=query",
        "https://example.com#fragment",
    ] {
        let client = IMessageApiClient::with_grpc_endpoint(cloud.uri(), endpoint);
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            client.mark_read(&credentials(), "imessage:chat-one", "one"),
        )
        .await;
        assert!(
            cloud.received_requests().await.unwrap().is_empty(),
            "endpoint must fail before Basic exchange: {endpoint}"
        );
    }
    // This test intentionally expects zero exchanges, overriding cloud()'s ordinary expectation.
    cloud.reset().await;
}
#[tokio::test]
async fn oversized_token_grants_are_rejected_before_any_bearer_rpc() {
    let cloud = MockServer::start().await;
    let mut body = serde_json::to_vec(
        &json!({"succeed":true,"data":{"type":"shared","token":"signed-token","expiresIn":3600}}),
    )
    .unwrap();
    body.extend(std::iter::repeat_n(b' ', 128 * 1024));
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(body))
        .mount(&cloud)
        .await;
    let (endpoint, calls, task) = grpc(Vec::new()).await;
    let client = IMessageApiClient::with_grpc_endpoint(cloud.uri(), endpoint);
    assert!(
        client
            .mark_read(&credentials(), "imessage:chat-one", "one")
            .await
            .is_err()
    );
    assert!(calls.lock().is_empty());
    task.abort();
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "Native HTTP fixture must fail before its deliberate missing EOF."
)]
async fn unterminated_chunked_token_bodies_are_bounded_before_json_eof() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut buffer = [0; 2048];
        while !request.windows(4).any(|part| part == b"\r\n\r\n") {
            let size = stream.read(&mut buffer).await.unwrap();
            if size == 0 {
                return;
            }
            request.extend_from_slice(&buffer[..size]);
        }
        stream.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/json\r\n\r\n10001\r\n").await.unwrap();
        stream.write_all(&vec![b' '; 65537]).await.unwrap();
        stream.write_all(b"\r\n").await.unwrap();
        std::future::pending::<()>().await;
    });
    let client = IMessageApiClient::new(format!("http://{address}"));
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        client.mark_read(&credentials(), "imessage:chat-one", "one"),
    )
    .await
    .expect("byte limit must not wait for unterminated response EOF");
    assert!(result.unwrap_err().to_string().contains("size limit"));
    server.abort();
}
