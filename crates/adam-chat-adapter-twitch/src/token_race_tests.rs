//! A failed refresh can race a successful rotation from another instance of the same owner.
use crate::{TwitchAdapter, TwitchAdapterConfig, TwitchError};
use adam_chat_adapter::{Chat, ChatAdapter, ChatConfig, Concurrency, MemoryState, StateAdapter};
use serde_json::json;
use std::sync::Arc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::oneshot,
};

async fn held_grant(
    response: Vec<u8>,
) -> (
    String,
    oneshot::Receiver<()>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (started, received) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.windows(4).any(|window| window == b"\r\n\r\n") {
            let mut chunk = [0; 1024];
            let count = socket.read(&mut chunk).await.unwrap();
            assert!(count > 0);
            request.extend_from_slice(&chunk[..count]);
            assert!(request.len() <= 16_384);
        }
        started.send(()).unwrap();
        resume.await.unwrap();
        if !response.is_empty() {
            socket.write_all(&response).await.unwrap();
        }
    });
    (format!("http://{address}/oauth2"), received, release, task)
}

#[tokio::test]
async fn refresh_failures_re_read_a_newer_rotation_but_never_adopt_foreign_or_rejected_tokens() {
    use sha2::{Digest, Sha256};
    for kind in [
        "unauthorized",
        "transport",
        "malformed",
        "foreign-seed",
        "rejected-access",
    ] {
        let response = match kind {
            "transport" => Vec::new(),
            "malformed" => {
                b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nnope".to_vec()
            }
            _ => b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
        };
        let (endpoint, received, release, task) = held_grant(response).await;
        let state = Arc::new(MemoryState::new());
        let adapter = Arc::new(
            TwitchAdapter::new(TwitchAdapterConfig {
                client_id: "client-test".into(),
                client_secret: "secret-test".into(),
                webhook_secret: "event-secret-test".into(),
                bot_user_id: "7".into(),
                user_name: "helper".into(),
                api_url: None,
                auth_url: Some(endpoint),
                refresh_token: Some("initial-test".into()),
                user_access_token: None,
                encryption_key: None,
            })
            .unwrap(),
        );
        adapter
            .initialize(Chat::new(ChatConfig {
                user_name: "helper".into(),
                adapters: [("twitch".into(), adapter.clone() as Arc<dyn ChatAdapter>)].into(),
                state: state.clone(),
                concurrency: Concurrency::Sequential,
            }))
            .await
            .unwrap();
        let seed = format!("{:x}", Sha256::digest(b"initial-test"));
        let key = adapter.token_key(true);
        state.set(&key,json!({"access_token":"old-access","expires_at":1,"refresh_token":"old-rotation","seed":seed})).await.unwrap();
        let running = adapter.clone();
        let refresh = tokio::spawn(async move { running.token(true, Some("old-access")).await });
        received.await.unwrap();
        let current = json!({
            "access_token":if kind=="rejected-access" {"old-access"} else {"latest-access"},
            "expires_at":chrono::Utc::now().timestamp()+3600,"refresh_token":"latest-rotation",
            "seed":if kind=="foreign-seed" {"foreign-seed"} else {seed.as_str()}
        });
        state.set(&key, current.clone()).await.unwrap();
        release.send(()).unwrap();
        let result = refresh.await.unwrap();
        task.await.unwrap();
        if matches!(kind, "foreign-seed" | "rejected-access") {
            assert!(matches!(result, Err(TwitchError::Authentication)));
        } else {
            assert_eq!(result.unwrap(), "latest-access");
        }
        assert_eq!(state.get(&key).await.unwrap(), Some(current));
    }
}
