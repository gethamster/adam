//! A malicious legacy server must not retain an unbounded, unfinished frame.
use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Notify,
};

struct Server {
    url: String,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn server(announce: bool) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let posted = Arc::new(Notify::new());
    let task = tokio::spawn(async move {
        let mut children = tokio::task::JoinSet::new();
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let posted = posted.clone();
            children.spawn(async move {
                let mut request=Vec::new();
                while !request.windows(4).any(|w|w==b"\r\n\r\n") {
                    let byte=socket.read_u8().await.unwrap(); request.push(byte);
                    assert!(request.len()<8192);
                }
                if request.starts_with(b"POST ") {
                    socket.write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n").await.unwrap();
                    posted.notify_one(); return;
                }
                socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n").await.unwrap();
                if announce {
                    let endpoint=b"event: endpoint\r\ndata: /messages\r\n\r\n";
                    socket.write_all(format!("{:x}\r\n",endpoint.len()).as_bytes()).await.unwrap();
                    socket.write_all(endpoint).await.unwrap(); socket.write_all(b"\r\n").await.unwrap();
                    posted.notified().await;
                }
                // No delimiter and no EOF: termination must come from the byte limit.
                let huge=vec![b'x';1024];
                socket.write_all(b"400\r\n").await.unwrap(); socket.write_all(&huge).await.unwrap();
                socket.write_all(b"\r\n").await.unwrap();
                let mut closed=[0]; let _=socket.read(&mut closed).await;
            });
        }
    });
    Server { url, task }
}
#[tokio::test]
async fn oversized_unterminated_frame_rejects_before_endpoint_even_without_eof() {
    let server = server(false).await;
    let result = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        SseClientTransport::connect_with_frame_limit(
            reqwest::Client::new(),
            &server.url,
            BTreeMap::new(),
            64,
        ),
    )
    .await;
    assert!(
        result.is_ok(),
        "an unfinished over-limit frame must not wait for EOF"
    );
    let error = result.unwrap().err().expect("must reject oversized frame");
    assert!(error.to_string().contains("frame exceeds"));
}
#[tokio::test]
async fn oversized_unterminated_frame_closes_a_pending_rpc_receive() {
    let server = server(true).await;
    let mut transport = SseClientTransport::connect_with_frame_limit(
        reqwest::Client::new(),
        &server.url,
        BTreeMap::new(),
        64,
    )
    .await
    .unwrap();
    let request=serde_json::from_value(serde_json::json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","arguments":{}}})).unwrap();
    transport.send(request).await.unwrap();
    let received =
        tokio::time::timeout(std::time::Duration::from_millis(500), transport.receive()).await;
    assert!(
        received.is_ok(),
        "oversized input must close pending RPC receive without EOF"
    );
    assert!(received.unwrap().is_none());
    transport.close().await.unwrap();
}

#[test]
fn fragmented_crlf_delimiters_reset_the_limit_and_preserve_fragmented_unicode() {
    let wire = "event: message\r\ndata: hé🙂\r\n\r\nevent: message\ndata: next\n\n";
    for chunk_size in 1..=wire.len() {
        let mut decoder = FrameDecoder::new(40);
        let mut frames = Vec::new();
        for chunk in wire.as_bytes().chunks(chunk_size) {
            for byte in chunk {
                if let Some(frame) = decoder.push(*byte).unwrap() {
                    frames.push(frame);
                }
            }
        }
        assert_eq!(
            frames.iter().map(|f| f.data.as_str()).collect::<Vec<_>>(),
            vec!["hé🙂", "next"]
        );
        assert!(decoder.pending.is_empty());
        assert!(decoder.pending.capacity() <= 40);
    }
}
#[test]
fn frame_limit_is_checked_before_retaining_the_next_byte() {
    let mut decoder = FrameDecoder::new(16);
    for _ in 0..16 {
        assert!(decoder.push(b'x').unwrap().is_none());
    }
    assert!(decoder.push(b'y').is_err());
    assert_eq!(decoder.pending, vec![b'x'; 16]);
    assert!(decoder.pending.capacity() <= 16);
    let mut decoder = FrameDecoder::new(9);
    for byte in b"data: x\n\n" {
        decoder.push(*byte).unwrap();
    }
    assert!(
        decoder.pending.is_empty(),
        "a completed frame exactly at the limit remains valid"
    );
}
#[tokio::test]
async fn over_limit_legacy_stream_fails_an_actual_pending_rmcp_initialize() {
    use rmcp::service::{ClientLifecycleMode, ClientServiceExt};
    let server = server(true).await;
    let transport = SseClientTransport::connect_with_frame_limit(
        reqwest::Client::new(),
        &server.url,
        BTreeMap::new(),
        64,
    )
    .await
    .unwrap();
    let initialized = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        ().serve_with_lifecycle(transport, ClientLifecycleMode::Initialize),
    )
    .await;
    assert!(
        initialized.is_ok(),
        "the rmcp request must stop when its incoming stream is closed"
    );
    assert!(initialized.unwrap().is_err());
}
