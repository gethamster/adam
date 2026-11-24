//! A local HTTP provider owns refresh grants across cold workflow engines.
use super::*;
use adam_definitions::connection::{
    Authorization, ConnectionAuthError, InteractiveAuthorizationDefinition, StartedAuthorization,
    TokenResult, define_interactive_authorization,
};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(super) struct Provider {
    address: std::net::SocketAddr,
    task: tokio::task::JoinHandle<()>,
    pub exchanges: Arc<AtomicUsize>,
    pub reject_lookups: Arc<AtomicBool>,
    pub deny_exchange: Arc<AtomicBool>,
}
impl Drop for Provider {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn read_body(stream: &mut tokio::net::TcpStream) -> Value {
    let mut bytes = Vec::new();
    loop {
        let mut buffer = [0; 2048];
        let size = stream.read(&mut buffer).await.unwrap();
        assert_ne!(size, 0);
        bytes.extend_from_slice(&buffer[..size]);
        if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            let header = std::str::from_utf8(&bytes[..end]).unwrap();
            let length = header
                .lines()
                .find_map(|line| line.strip_prefix("Content-Length: "))
                .unwrap()
                .parse::<usize>()
                .unwrap();
            if bytes.len() >= end + 4 + length {
                return serde_json::from_slice(&bytes[end + 4..end + 4 + length]).unwrap();
            }
        }
    }
}
async fn request(address: std::net::SocketAddr, body: Value) -> bool {
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let body = body.to_string();
    stream.write_all(format!("POST /provider HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response.ends_with("true")
}
impl Provider {
    pub async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let exchanges = Arc::new(AtomicUsize::new(0));
        let count = exchanges.clone();
        let reject_lookups = Arc::new(AtomicBool::new(false));
        let reject = reject_lookups.clone();
        let deny_exchange = Arc::new(AtomicBool::new(false));
        let deny = deny_exchange.clone();
        let task = tokio::spawn(async move {
            let mut grants = HashSet::new();
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let body = read_body(&mut stream).await;
                // Every lookup, start and exchange must retain the verified requester.
                assert_eq!(body["principal"]["id"], "owner-human");
                let key = body["name"].as_str().unwrap().to_owned();
                let authorized = if body["op"] == "exchange" {
                    assert_eq!(body["code"], "private-workflow-code");
                    count.fetch_add(1, Ordering::SeqCst);
                    if deny.load(Ordering::SeqCst) {
                        false
                    } else {
                        assert!(grants.insert(key), "a callback was exchanged twice");
                        true
                    }
                } else {
                    grants.contains(&key) && !reject.load(Ordering::SeqCst)
                };
                let body = authorized.to_string();
                stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            }
        });
        Self {
            address,
            task,
            exchanges,
            reject_lookups,
            deny_exchange,
        }
    }
    pub fn provider(&self, name: &'static str) -> Arc<dyn Authorization> {
        let address = self.address;
        define_interactive_authorization(InteractiveAuthorizationDefinition {
            display_name: Some(name.into()),
            connector: Some(name.into()),
            evict: None,
            get_token: Arc::new(move |input| {
                Box::pin(async move {
                    if request(
                        address,
                        json!({"op":"lookup", "name":name, "principal":input.principal}),
                    )
                    .await
                    {
                        Ok(token())
                    } else {
                        Err(ConnectionAuthError::required(name))
                    }
                })
            }),
            start_authorization: Arc::new(move |input, _| {
                Box::pin(async move {
                    assert_eq!(input.principal.user_id(), Some("owner-human"));
                    Ok(StartedAuthorization {
                        challenge: serde_json::from_value(
                            json!({"url":format!("https://idp.invalid/{name}")}),
                        )
                        .unwrap(),
                        resume: None,
                    })
                })
            }),
            complete_authorization: Arc::new(move |input| {
                Box::pin(async move {
                    if request(address, json!({"op":"exchange", "name":name, "principal":input.principal, "code":input.callback.params.get("code")})).await {
                        Ok(token())
                    } else {
                        Err(ConnectionAuthError::Failed(adam_protocol::ConnectionAuthorizationFailedError::new(name, Some("private-provider-denial-message".into()), Some("access_denied".into()), Some(false))))
                    }
                })
            }),
        })
    }
}
fn token() -> TokenResult {
    TokenResult {
        token: "private-workflow-service-bearer".into(),
        expires_at: None,
        provider_subject: None,
    }
}
