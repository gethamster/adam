//! Real socket controls: a buffered fixture cannot prove lazy request streaming.
#![allow(clippy::disallowed_methods)] // Bounded local fixture deadlines; no durable workflow body.
use super::*;
use futures::{Future, Stream};
use http_body_util::{BodyExt, Full};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::task::{Context, Poll};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;

pub(super) struct Tracked {
    first: Option<Bytes>,
    tail: Option<oneshot::Receiver<Bytes>>,
    finished: bool,
    dropped: Arc<AtomicBool>,
    polls: Arc<AtomicUsize>,
}
impl Stream for Tracked {
    type Item = ModelResult<Bytes>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        if let Some(first) = self.first.take() {
            return Poll::Ready(Some(Ok(first)));
        }
        if self.finished {
            return Poll::Ready(None);
        }
        let Some(tail) = self.tail.as_mut() else {
            return Poll::Pending;
        };
        match Pin::new(tail).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(value) => {
                self.finished = true;
                Poll::Ready(value.ok().map(Ok))
            }
        }
    }
}
impl Drop for Tracked {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
pub(super) fn tracked(first: Option<Bytes>) -> (UploadData, Arc<AtomicBool>, Arc<AtomicUsize>) {
    let dropped = Arc::new(AtomicBool::new(false));
    let polls = Arc::new(AtomicUsize::new(0));
    (
        UploadData::stream(Tracked {
            first,
            tail: None,
            finished: false,
            dropped: dropped.clone(),
            polls: polls.clone(),
        }),
        dropped,
        polls,
    )
}
fn gated() -> (UploadData, oneshot::Sender<Bytes>, Arc<AtomicBool>) {
    let (tx, rx) = oneshot::channel();
    let dropped = Arc::new(AtomicBool::new(false));
    (
        UploadData::stream(Tracked {
            first: Some(Bytes::from_static(b"FIRST-GATED-UPLOAD-BYTES")),
            tail: Some(rx),
            finished: false,
            dropped: dropped.clone(),
            polls: Arc::new(AtomicUsize::new(0)),
        }),
        tx,
        dropped,
    )
}
pub(super) async fn dropped_promptly(flag: &AtomicBool) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !flag.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("owned stream was retained after the upload ended");
}

struct SocketFixture {
    origin: String,
    prefix: oneshot::Receiver<Vec<u8>>,
    body: oneshot::Receiver<Vec<u8>>,
    requests: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for SocketFixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn socket_fixture() -> SocketFixture {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let (prefix_tx, prefix_rx) = oneshot::channel();
    let (body_tx, body_rx) = oneshot::channel();
    let prefix = Arc::new(Mutex::new(Some(prefix_tx)));
    let body = Arc::new(Mutex::new(Some(body_tx)));
    let requests = Arc::new(AtomicUsize::new(0));
    let count = requests.clone();
    let task = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let service = service_fn(move |mut request: hyper::Request<hyper::body::Incoming>| {
            let prefix = prefix.clone();
            let body = body.clone();
            let count = count.clone();
            async move {
                assert_eq!(request.uri().path(), "/v1/files");
                count.fetch_add(1, Ordering::SeqCst);
                let mut received = Vec::new();
                while let Some(frame) = request.body_mut().frame().await {
                    let Ok(frame) = frame else {
                        break;
                    };
                    if let Ok(bytes) = frame.into_data() {
                        received.extend_from_slice(&bytes);
                        if contains(&received, b"FIRST-GATED-UPLOAD-BYTES")
                            && let Some(tx) = prefix.lock().unwrap().take()
                        {
                            let _ = tx.send(received.clone());
                        }
                    }
                }
                if let Some(tx) = body.lock().unwrap().take() {
                    let _ = tx.send(received);
                }
                Ok::<_, Infallible>(
                    hyper::Response::builder()
                        .status(200)
                        .header("content-type", "application/json")
                        .body(Full::new(Bytes::from_static(b"{\"id\":\"file-streamed\"}")))
                        .unwrap(),
                )
            }
        });
        let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(socket), service)
            .await;
    });
    SocketFixture {
        origin,
        prefix: prefix_rx,
        body: body_rx,
        requests,
        task,
    }
}

#[tokio::test]
async fn stream_prefix_reaches_socket_before_tail_exists_and_fields_precede_file() {
    let mut server = socket_fixture().await;
    let (data, tail, dropped) = gated();
    let client = OpenAiFiles::new("stream-key").with_base_url(format!("{}/v1", server.origin));
    let mut options = UploadFileOptions::new(data);
    options.filename = Some("line\r\n\"\\name.txt".into());
    options.media_type = Some("text/plain\r\nX-Injection: blocked".into());
    options.provider_options = Some(object(
        json!({"openai":{"purpose":"batch","expiresAfter":172800}}),
    ));
    let upload = tokio::spawn(async move { upload_file(UploadApi::Files(&client), options).await });
    let prefix = tokio::time::timeout(Duration::from_secs(3), &mut server.prefix)
        .await
        .expect("upload buffered the stream instead of sending its prefix")
        .unwrap();
    assert!(
        !upload.is_finished(),
        "tail did not exist when the prefix was observed"
    );
    let text = String::from_utf8(prefix).unwrap();
    let positions = [
        "name=\"purpose\"",
        "name=\"expires_after[anchor]\"",
        "name=\"expires_after[seconds]\"",
        "name=\"file\"",
    ]
    .map(|part| text.find(part).unwrap());
    assert!(positions.windows(2).all(|p| p[0] < p[1]));
    assert!(text.contains("filename=\"line\\\"\\\\name.txt\""));
    assert!(text.contains("Content-Type: text/plainX-Injection: blocked\r\n"));
    assert!(!text.contains("\r\nX-Injection:"));
    tail.send(Bytes::from_static(b"TAIL-NOT-PREBUFFERED"))
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(3), upload)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(result.provider_reference["openai"], "file-streamed");
    let bytes = tokio::time::timeout(Duration::from_secs(3), &mut server.body)
        .await
        .unwrap()
        .unwrap();
    assert!(contains(
        &bytes,
        b"FIRST-GATED-UPLOAD-BYTESTAIL-NOT-PREBUFFERED"
    ));
    assert_eq!(server.requests.load(Ordering::SeqCst), 1);
    dropped_promptly(&dropped).await;
}

#[tokio::test]
async fn stream_blob_default_and_no_expiry_fields_match_the_source_multipart_body() {
    let server = MockServer::start().await;
    fixture(&server, json!({"id":"file-blob"})).await;
    let options = UploadFileOptions::new(UploadData::stream(futures::stream::iter([Ok(
        Bytes::from_static(b"stream bytes"),
    )])));
    let result = upload_file(UploadApi::Files(&api(&server)), options)
        .await
        .unwrap();
    assert_eq!(result.filename, None);
    let calls = server.received_requests().await.unwrap();
    let parts = multipart(&calls[0]);
    assert!(parts[0].0.contains("name=\"purpose\""));
    assert_eq!(field(&parts, "purpose"), b"assistants");
    let file = parts
        .iter()
        .find(|p| p.0.contains("name=\"file\""))
        .unwrap();
    assert!(file.0.contains("filename=\"blob\""));
    assert!(file.0.contains("Content-Type: application/octet-stream"));
    assert_eq!(file.1, b"stream bytes");
    assert!(!parts.iter().any(|p| p.0.contains("expires_after")));
}

#[tokio::test]
async fn abort_and_dropped_upload_future_release_a_source_stalled_after_its_prefix() {
    for cancel in [false, true] {
        let mut server = socket_fixture().await;
        let (data, _tail, dropped) = gated();
        let client = OpenAiFiles::new("stream-key").with_base_url(format!("{}/v1", server.origin));
        let abort = CancelToken::new();
        let mut options = UploadFileOptions::new(data);
        options.abort = Some(abort.clone());
        let upload =
            tokio::spawn(async move { upload_file(UploadApi::Files(&client), options).await });
        tokio::time::timeout(Duration::from_secs(3), &mut server.prefix)
            .await
            .unwrap()
            .unwrap();
        if cancel {
            abort.cancel();
            let error = tokio::time::timeout(Duration::from_secs(3), upload)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            assert!(matches!(error, ModelError::Aborted));
        } else {
            upload.abort();
            assert!(upload.await.unwrap_err().is_cancelled());
        }
        dropped_promptly(&dropped).await;
    }
}

#[tokio::test]
async fn early_status_and_malformed_response_dispose_stalled_stream_without_replay() {
    for (status, body) in [(400, "{}"), (401, "{}"), (200, "not-json")] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut headers = Vec::new();
            let mut byte = [0; 1];
            while !headers.ends_with(b"\r\n\r\n") {
                socket.read_exact(&mut byte).await.unwrap();
                headers.push(byte[0]);
            }
            let reply = format!(
                "HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
            socket.flush().await.unwrap();
        });
        let (data, dropped, _) = tracked(Some(Bytes::from_static(b"PRIVATE-STREAM-BYTES")));
        let auth = Arc::new(RotatingAuth {
            resolutions: AtomicUsize::new(0),
        });
        let client = OpenAiFiles::new(ModelAuth::Source(auth.clone()))
            .with_base_url(format!("http://{address}/v1"));
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            upload_file(UploadApi::Files(&client), UploadFileOptions::new(data)),
        )
        .await
        .unwrap();
        let error = result.unwrap_err();
        assert!(!format!("{error:?}").contains("PRIVATE-STREAM-BYTES"));
        if status == 200 {
            assert!(matches!(error, ModelError::Parse { .. }));
        } else {
            assert_eq!(error.status_code(), Some(status));
        }
        assert_eq!(auth.resolutions.load(Ordering::SeqCst), 1);
        dropped_promptly(&dropped).await;
        server.await.unwrap();
    }
}
