use super::*;
use axum::Router;
use axum::extract::{Request, State};
use axum::response::IntoResponse;
use http::StatusCode;

pub(super) struct Peer {
    pub origin: String,
    log: Log,
    task: tokio::task::JoinHandle<()>,
}
impl Peer {
    pub async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let log: Log = Arc::default();
        let captured = log.clone();
        let task = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new().fallback(receive).with_state(captured),
            )
            .await
            .unwrap();
        });
        Self { origin, log, task }
    }
    pub fn requests(&self) -> Vec<Value> {
        self.log.lock().unwrap().clone()
    }
    pub fn answers(&self, name: &str) -> Vec<Value> {
        self.requests()
            .into_iter()
            .filter(|r| {
                r["method"] == "POST"
                    && r["path"] == format!("/{name}/eve/v1/session/child-{name}")
                    && r["body"].get("answers").is_some()
            })
            .collect()
    }
    pub async fn create(&self, name: &str, ordinal: usize) -> Value {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let creates: Vec<_> = self
                    .requests()
                    .into_iter()
                    .filter(|r| {
                        r["method"] == "POST" && r["path"] == format!("/{name}/eve/v1/session")
                    })
                    .collect();
                if let Some(create) = creates.get(ordinal) {
                    return create.clone();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual remote create request")
    }
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn receive(State(log): State<Log>, request: Request) -> axum::response::Response {
    let (parts, body) = request.into_parts();
    let bytes = axum::body::to_bytes(body, 1024 * 1024).await.unwrap();
    let body = serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null);
    let path = parts.uri.path();
    let name = path.split('/').nth(1).unwrap();
    let version = if name == "remote2" { 2 } else { 3 };
    let ordinal = {
        let mut log = log.lock().unwrap();
        let ordinal = log.len();
        log.push(
            json!({"method":parts.method.as_str(),"path":path,"body":body,
            "authorization":parts.headers.get("authorization").map(|v|v.to_str().unwrap()),
            "definition":parts.headers.get("x-definition").map(|v|v.to_str().unwrap())}),
        );
        ordinal
    };
    let mut reply = json!({"ok":true,"status":"accepted","sessionId":format!("child-{name}")});
    if path.ends_with("/session") {
        reply["protocolVersion"] = json!(version);
    } else if !path.ends_with("/cancel") {
        reply["deliveryId"] = json!(format!("peer-answer-{ordinal}"));
    }
    (StatusCode::ACCEPTED, axum::Json(reply)).into_response()
}
