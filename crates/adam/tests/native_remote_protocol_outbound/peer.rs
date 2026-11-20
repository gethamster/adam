use super::*;
use axum::Router;
use axum::extract::{Request, State};
use axum::response::IntoResponse;
use http::StatusCode;

#[derive(Clone)]
struct StateData {
    mode: String,
    log: Log,
}

pub(super) struct Peer {
    pub origin: String,
    pub log: Log,
    task: tokio::task::JoinHandle<()>,
}

impl Peer {
    pub async fn start(mode: &str) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let log: Log = Arc::default();
        let state = StateData {
            mode: mode.into(),
            log: log.clone(),
        };
        let task = tokio::spawn(async move {
            axum::serve(listener, Router::new().fallback(receive).with_state(state))
                .await
                .unwrap();
        });
        Self { origin, log, task }
    }

    pub fn requests(&self) -> Vec<Value> {
        self.log.lock().unwrap().clone()
    }

    pub fn creates(&self, name: &str) -> Vec<Value> {
        self.requests()
            .into_iter()
            .filter(|r| r["method"] == "POST" && r["path"] == format!("/{name}/eve/v1/session"))
            .collect()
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

    pub fn continuations(&self, name: &str) -> Vec<Value> {
        self.requests()
            .into_iter()
            .filter(|r| {
                r["method"] == "POST"
                    && r["path"] == format!("/{name}/eve/v1/session/child-{name}")
                    && r["body"].get("callback").is_some()
            })
            .collect()
    }

    pub async fn wait_continuation(&self, name: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Some(request) = self.continuations(name).first() {
                    return request.clone();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "missing actual retained-handle continuation: {:?}",
                self.requests()
            )
        })
    }

    pub async fn wait_creates(&self, name: &str, count: usize) -> Vec<Value> {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let creates = self.creates(name);
                if creates.len() >= count {
                    return creates;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing create: {:?}", self.requests()))
    }

    pub async fn wait_answer(&self, name: &str, count: usize) -> Value {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let answers = self.answers(name);
                if answers.len() >= count {
                    return answers[count - 1].clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing answer: {:?}", self.requests()))
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn receive(State(state): State<StateData>, request: Request) -> axum::response::Response {
    let (parts, body) = request.into_parts();
    let bytes = axum::body::to_bytes(body, 1024 * 1024).await.unwrap();
    let path = parts.uri.path();
    let name = path.split('/').nth(1).unwrap_or("unknown");
    let body = serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null);
    let ordinal = {
        let mut log = state.log.lock().unwrap();
        let ordinal = log
            .iter()
            .filter(|r| r["method"] == parts.method.as_str() && r["path"] == path)
            .count();
        log.push(json!({
            "method":parts.method.as_str(),"path":path,"query":parts.uri.query(),"body":body,
            "authorization":parts.headers.get("authorization").map(|v|v.to_str().unwrap()),
            "definition":parts.headers.get("x-definition").map(|v|v.to_str().unwrap()),
        }));
        ordinal
    };
    if parts.method == http::Method::GET {
        return (
            StatusCode::OK,
            [
                ("content-type", "application/x-ndjson"),
                (adam_protocol::message::EVE_STREAM_VERSION_HEADER, "27"),
            ],
            "{\"type\":\"interaction.opened\",\"data\":{}}\n",
        )
            .into_response();
    }
    if path.ends_with("/cancel") {
        return (
            StatusCode::ACCEPTED,
            axum::Json(json!({
                "ok":true,"status":"accepted","sessionId":format!("child-{name}"),
            })),
        )
            .into_response();
    }
    if path.ends_with(&format!("/session/child-{name}")) {
        if body.get("callback").is_some() {
            if state.mode == "continuation-unknown" {
                return (StatusCode::ACCEPTED, "unreadable accepted continuation").into_response();
            }
            return (StatusCode::ACCEPTED, axum::Json(json!({
                "ok":true,"status":"accepted","protocolVersion":3,
                "sessionId":format!("child-{name}"),"deliveryId":format!("continue-{name}-{}",ordinal+1),
            }))).into_response();
        }
        if state.mode == "redirect-answer" {
            return (
                StatusCode::TEMPORARY_REDIRECT,
                [("location", "/redirect-target")],
            )
                .into_response();
        }
        return (StatusCode::ACCEPTED, axum::Json(json!({
            "ok":true,"status":"accepted",
            "sessionId":if state.mode == "wrong-receipt" {"wrong-child".into()} else {format!("child-{name}")},
            "deliveryId":if state.mode == "malformed-receipt" {String::new()} else {format!("answer-{name}-{}", ordinal + 1)},
        }))).into_response();
    }
    let mismatch = || {
        (
            StatusCode::CONFLICT,
            axum::Json(json!({
                "ok":false,"code":"REMOTE_AGENT_PROTOCOL_MISMATCH","protocolVersion":2,
            })),
        )
            .into_response()
    };
    match state.mode.as_str() {
        "downgrade2" if ordinal == 0 => return mismatch(),
        "second409" => return mismatch(),
        "invalid" => return (StatusCode::ACCEPTED, "not-json").into_response(),
        "partial" => return (StatusCode::ACCEPTED, axum::Json(json!({"ok":true,"sessionId":format!("child-{name}")}))).into_response(),
        "named409" => return (StatusCode::CONFLICT, axum::Json(json!({
            "ok":false,"code":"REMOTE_AGENT_PROTOCOL_MISMATCH","protocolVersion":2,"sessionId":format!("child-{name}"),
        }))).into_response(),
        _ => {}
    }
    let mut accepted = json!({"ok":true,"sessionId":format!("child-{name}"),"status":"accepted"});
    if !matches!(state.mode.as_str(), "native" | "missing-version") {
        accepted["protocolVersion"] = json!(match state.mode.as_str() {
            "accepted2" | "downgrade2" => 2,
            "future" => 4,
            _ => 3,
        });
    }
    (StatusCode::ACCEPTED, axum::Json(accepted)).into_response()
}
