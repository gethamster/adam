use super::*;
use crate::http::{HttpRequest, RemoteHttp, ReqwestRemoteHttp};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Servers(Vec<tokio::task::JoinHandle<()>>);
impl Drop for Servers {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

async fn headers(stream: &mut tokio::net::TcpStream) -> String {
    let mut bytes = Vec::new();
    while !bytes.windows(4).any(|part| part == b"\r\n\r\n") {
        assert!(bytes.len() < 32 * 1024);
        let mut block = [0; 2048];
        let len = stream.read(&mut block).await.unwrap();
        assert_ne!(len, 0, "request ended before its headers");
        bytes.extend_from_slice(&block[..len]);
    }
    String::from_utf8_lossy(&bytes).to_ascii_lowercase()
}

#[tokio::test]
#[allow(clippy::disallowed_methods)]
async fn validated_remote_rpcs_never_forward_custom_credentials_to_a_redirect_target() {
    let target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_url = format!("http://{}/target", target.local_addr().unwrap());
    let origin_url = format!("http://{}", origin.local_addr().unwrap());
    let target_calls = Arc::new(AtomicUsize::new(0));
    let target_credentials = Arc::new(AtomicUsize::new(0));
    let origin_credentials = Arc::new(AtomicUsize::new(0));
    let calls = target_calls.clone();
    let credentials = target_credentials.clone();
    let target_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = target.accept().await {
            let request = headers(&mut stream).await;
            calls.fetch_add(1, Ordering::SeqCst);
            if request.contains("x-opening-credential: native-redirect-fixture") {
                credentials.fetch_add(1, Ordering::SeqCst);
            }
            let body = r#"{"ok":true,"status":"accepted","sessionId":"child"}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let credentials = origin_credentials.clone();
    let origin_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = origin.accept().await {
            let request = headers(&mut stream).await;
            if request.contains("x-opening-credential: native-redirect-fixture") {
                credentials.fetch_add(1, Ordering::SeqCst);
            }
            let response = format!(
                "HTTP/1.1 302 Found\r\nLocation: {target_url}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let _servers = Servers(vec![origin_task, target_task]);
    let transport = ReqwestRemoteHttp::default();
    let mut definition = remote(&origin_url);
    definition.headers = Some(HeadersValue::Static(BTreeMap::from([(
        "x-opening-credential".into(),
        "native-redirect-fixture".into(),
    )])));
    let action = action("verify redirect boundary");
    let session = session();
    let parent = parent();
    assert!(
        start_remote_agent_session(&transport, start(&definition, &action, &session, &parent))
            .await
            .is_err()
    );
    let continued = continue_remote_agent_session(
        &transport,
        ContinueRemoteAgentSession {
            activity_observer: None,
            auth: None,
            callback: None,
            message: "verify redirect boundary".into(),
            output_schema: None,
            remote: &definition,
            session_id: "child",
        },
    )
    .await
    .unwrap_err();
    assert!(
        is_ambiguous_remote_agent_continue_error(&continued),
        "a redirect response is not proof of no remote effects"
    );
    assert!(
        cancel_remote_agent_turn(&transport, &definition, "child", None, None, None, None)
            .await
            .is_err()
    );
    assert!(
        reset_remote_agent_session(&transport, &definition, "child", None)
            .await
            .is_err()
    );
    assert_eq!(origin_credentials.load(Ordering::SeqCst), 4);
    assert_eq!(target_calls.load(Ordering::SeqCst), 0);
    assert_eq!(target_credentials.load(Ordering::SeqCst), 0);
    // Positive control: the same local transport follows this redirect if refusal is omitted.
    transport
        .send(HttpRequest::post(origin_url).with_headers(BTreeMap::from([(
            "x-opening-credential".into(),
            "native-redirect-fixture".into(),
        )])))
        .await
        .unwrap();
    assert_eq!(target_calls.load(Ordering::SeqCst), 1);
    assert_eq!(target_credentials.load(Ordering::SeqCst), 1);
}
