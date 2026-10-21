use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;
use tokio::time::{Duration, timeout};

struct Server {
    url: String,
    ready: oneshot::Receiver<()>,
    closed: oneshot::Receiver<()>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn server(endpoint: bool, eof: bool) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/sse", listener.local_addr().unwrap());
    let (ready_tx, ready) = oneshot::channel();
    let (closed_tx, closed) = oneshot::channel();
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            assert!(request.len() < 8192);
            request.push(socket.read_u8().await.unwrap());
        }
        if eof {
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
            return;
        }
        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n").await.unwrap();
        let frame: &[u8] = if endpoint {
            b"event: endpoint\ndata: /messages\n\n"
        } else {
            b": ready\n\n"
        };
        socket
            .write_all(format!("{:x}\r\n", frame.len()).as_bytes())
            .await
            .unwrap();
        socket.write_all(frame).await.unwrap();
        socket.write_all(b"\r\n").await.unwrap();
        let _ = ready_tx.send(());
        let mut byte = [0];
        if socket.read(&mut byte).await.unwrap_or(0) == 0 {
            let _ = closed_tx.send(());
        }
    });
    Server {
        url,
        ready,
        closed,
        task,
    }
}

#[tokio::test]
async fn eof_before_endpoint_rejects_startup_without_waiting_for_a_timeout() {
    let server = server(false, true).await;
    let result = timeout(
        Duration::from_secs(1),
        SseClientTransport::connect(reqwest::Client::new(), &server.url, BTreeMap::new()),
    )
    .await
    .expect("startup must settle after EOF");
    let error = result.err().expect("EOF is not a successful connection");
    assert!(
        matches!(error, SseTransportError::Protocol(ref message) if message.contains("before announcing"))
    );
}

#[tokio::test]
async fn cancelled_startup_closes_the_reader_before_an_endpoint_arrives() {
    let mut server = server(false, false).await;
    let url = server.url.clone();
    let (started_tx, started_rx) = oneshot::channel();
    let connect = tokio::spawn(async move {
        SseClientTransport::connect_with_reader_started(
            reqwest::Client::new(),
            &url,
            BTreeMap::new(),
            MAX_SSE_FRAME_BYTES,
            || {
                let _ = started_tx.send(());
            },
        )
        .await
    });
    timeout(Duration::from_secs(1), &mut server.ready)
        .await
        .unwrap()
        .unwrap();
    // The handle exists and startup has reached endpoint discovery, independently of timing.
    timeout(Duration::from_secs(1), started_rx)
        .await
        .unwrap()
        .unwrap();
    connect.abort();
    let error = match connect.await {
        Err(error) => error,
        Ok(_) => panic!("startup completed before cancellation"),
    };
    assert!(error.is_cancelled());
    timeout(Duration::from_millis(500), &mut server.closed)
        .await
        .expect("cancelled startup must not detach a live reader")
        .unwrap();
}

#[tokio::test]
async fn dropping_a_connected_transport_closes_its_reader() {
    let mut server = server(true, false).await;
    let transport = timeout(
        Duration::from_secs(1),
        SseClientTransport::connect(reqwest::Client::new(), &server.url, BTreeMap::new()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(transport.endpoint().ends_with("/messages"));
    drop(transport);
    timeout(Duration::from_millis(500), &mut server.closed)
        .await
        .expect("transport drop must close its reader")
        .unwrap();
}
