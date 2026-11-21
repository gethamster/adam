//! Loopback Schedules/Queue service. Records and receipt leases belong to this service,
//! while every tested management/receive/renew/ACK request uses the configured HTTP adapters.
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use http::StatusCode;
use serde_json::{Value, json};
use tokio::sync::Notify;

#[derive(Clone, Debug)]
pub struct RequestLog {
    pub method: String,
    pub path: String,
    pub headers: BTreeMap<String, String>,
    pub body: Value,
}
#[derive(Clone, Debug)]
pub struct Record {
    pub namespace: String,
    pub name: String,
    pub wire: Value,
}
#[derive(Clone, Debug)]
struct Message {
    id: String,
    region: String,
    body: Value,
    delivery_count: u32,
    receipt: Option<String>,
    acknowledged: bool,
}
#[derive(Default)]
struct Remote {
    requests: Vec<RequestLog>,
    records: BTreeMap<(String, String), Record>,
    queue: VecDeque<Message>,
    next_id: u64,
    token_epoch: usize,
    fail_get: bool,
    fail_ack_before: bool,
    fail_ack_after: bool,
    fail_renew: bool,
}
#[derive(Default)]
pub struct ServiceState {
    remote: Mutex<Remote>,
    changed: Notify,
}
pub struct Service {
    pub origin: String,
    pub state: Arc<ServiceState>,
    task: Option<tokio::task::JoinHandle<()>>,
}
impl Service {
    pub fn start() -> adam_definitions::BoxFuture<'static, Self> {
        Box::pin(async {
            let state = Arc::new(ServiceState::default());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let origin = format!("http://{}", listener.local_addr().unwrap());
            let app = axum::Router::new()
                .fallback(receive)
                .with_state(state.clone());
            let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            Self {
                origin,
                state,
                task: Some(task),
            }
        })
    }
    pub fn token(&self) -> String {
        self.state.token()
    }
    pub fn rotate_token(&self) {
        self.state.remote.lock().unwrap().token_epoch += 1;
    }
    pub fn requests(&self) -> Vec<RequestLog> {
        self.state.remote.lock().unwrap().requests.clone()
    }
    pub fn records(&self) -> Vec<Record> {
        self.state
            .remote
            .lock()
            .unwrap()
            .records
            .values()
            .cloned()
            .collect()
    }
    pub fn record(&self, namespace: &str, name: &str) -> Record {
        self.state.remote.lock().unwrap().records[&(namespace.into(), name.into())].clone()
    }
    /// Authenticated service-side setup for a same-name record in another namespace.
    /// Its creator envelope is the unmodified envelope of an actual native-created record.
    pub fn alias<'a>(
        &'a self,
        source: &'a Record,
        name: &'a str,
    ) -> adam_definitions::BoxFuture<'a, Record> {
        Box::pin(async move {
            let mut body = serde_json::Map::new();
            for key in [
                "namespace",
                "expression",
                "timezone",
                "jitter",
                "target",
                "payload",
            ] {
                if let Some(value) = source.wire.get(key) {
                    body.insert(key.into(), value.clone());
                }
            }
            body.insert("name".into(), json!(name));
            let response = reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .post(format!("{}/v1/schedules", self.origin))
                .bearer_auth(self.token())
                .json(&body)
                .send()
                .await
                .unwrap();
            assert!(response.status().is_success());
            let _: Value = response.json().await.unwrap();
            self.record(&source.namespace, name)
        })
    }
    pub fn mutate_record(&self, namespace: &str, name: &str, change: impl FnOnce(&mut Value)) {
        change(
            &mut self
                .state
                .remote
                .lock()
                .unwrap()
                .records
                .get_mut(&(namespace.into(), name.into()))
                .unwrap()
                .wire,
        );
    }
    pub fn enqueue(&self, region: &str, body: Value) -> String {
        let mut remote = self.state.remote.lock().unwrap();
        remote.next_id += 1;
        let id = format!("service-message-{}", remote.next_id);
        remote.queue.push_back(Message {
            id: id.clone(),
            region: region.into(),
            body,
            delivery_count: 0,
            receipt: None,
            acknowledged: false,
        });
        drop(remote);
        self.state.changed.notify_waiters();
        id
    }
    /// The service owns lease expiry. A restart never fabricates a native journal receipt.
    pub fn expire_leases(&self) {
        for message in &mut self.state.remote.lock().unwrap().queue {
            if !message.acknowledged {
                message.receipt = None;
            }
        }
        self.state.changed.notify_waiters();
    }
    pub fn acked(&self, id: &str) -> bool {
        self.state
            .remote
            .lock()
            .unwrap()
            .queue
            .iter()
            .any(|m| m.id == id && m.acknowledged)
    }
    pub fn fail_get(&self, fail: bool) {
        self.state.remote.lock().unwrap().fail_get = fail;
    }
    pub fn fail_ack(&self, before: bool, after: bool) {
        let mut remote = self.state.remote.lock().unwrap();
        remote.fail_ack_before = before;
        remote.fail_ack_after = after;
    }
    pub fn fail_renew(&self, fail: bool) {
        self.state.remote.lock().unwrap().fail_renew = fail;
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "fixture HTTP service observes production lease renewal outside workflow bodies"
    )]
    pub fn wait_request<'a>(
        &'a self,
        method: &'a str,
        path: &'a str,
        count: usize,
    ) -> adam_definitions::BoxFuture<'a, Vec<RequestLog>> {
        Box::pin(async move {
            tokio::time::timeout(Duration::from_secs(80), async {
                loop {
                    let changed = self.state.changed.notified();
                    tokio::pin!(changed);
                    changed.as_mut().enable();
                    let requests: Vec<_> = self
                        .requests()
                        .into_iter()
                        .filter(|r| r.method == method && r.path.contains(path))
                        .collect();
                    if requests.len() >= count {
                        return requests;
                    }
                    changed.await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("missing {method} {path}: {:?}", self.requests()))
        })
    }
    pub fn close(mut self) -> adam_definitions::BoxFuture<'static, ()> {
        Box::pin(async move {
            if let Some(task) = self.task.take() {
                task.abort();
                let _ = task.await;
            }
        })
    }
}
impl Drop for Service {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}
impl ServiceState {
    pub fn token(&self) -> String {
        format!(
            "schedule-fixture-backend-{}",
            self.remote.lock().unwrap().token_epoch
        )
    }
}

async fn receive(State(state): State<Arc<ServiceState>>, request: Request) -> Response {
    let method = request.method().to_string();
    let uri = request.uri().to_string();
    let headers: BTreeMap<_, _> = request
        .headers()
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_string(),
                value.to_str().unwrap().to_string(),
            )
        })
        .collect();
    let bytes = axum::body::to_bytes(request.into_body(), 512 * 1024)
        .await
        .unwrap();
    let body: Value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    let url = reqwest::Url::parse(&format!("http://fixture{uri}")).unwrap();
    let path = url.path();
    let query: BTreeMap<String, String> = url
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let mut remote = state.remote.lock().unwrap();
    remote.requests.push(RequestLog {
        method: method.clone(),
        path: uri,
        headers: headers.clone(),
        body: body.clone(),
    });
    let authorized = headers.get("authorization")
        == Some(&format!(
            "Bearer schedule-fixture-backend-{}",
            remote.token_epoch
        ));
    let response = if !authorized {
        reply(
            StatusCode::UNAUTHORIZED,
            json!({"error":"fixture backend credential rejected"}),
        )
    } else if path.contains("/api/v3/topic/") {
        queue_request(&mut remote, &method, path, &headers)
    } else {
        schedule_request(&mut remote, &method, path, &query, body)
    };
    drop(remote);
    state.changed.notify_waiters();
    response
}
fn reply(status: StatusCode, value: Value) -> Response {
    (status, axum::Json(value)).into_response()
}
#[expect(
    clippy::disallowed_methods,
    reason = "fixture remote service owns wall-clock visibility leases outside native workflow bodies"
)]
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn schedule_request(
    remote: &mut Remote,
    method: &str,
    path: &str,
    query: &BTreeMap<String, String>,
    body: Value,
) -> Response {
    let suffix = path
        .split_once("/v1/schedules")
        .map(|(_, suffix)| suffix)
        .unwrap_or("invalid");
    if suffix.is_empty() && method == "POST" {
        remote.next_id += 1;
        let namespace = body["namespace"].as_str().unwrap().to_string();
        let name = body["name"].as_str().unwrap().to_string();
        let wire = json!({"scheduleId":format!("service-schedule-{}",remote.next_id),"name":name,
            "namespace":namespace,"expression":body["expression"],"timezone":body.get("timezone").cloned().unwrap_or(json!("UTC")),"jitter":body["jitter"],"source":"dynamic","state":"active",
            "createdAt":now_ms(),"updatedAt":now_ms(),"target":body["target"],"payload":body["payload"]});
        remote.records.insert(
            (namespace.clone(), name.clone()),
            Record {
                namespace,
                name,
                wire: wire.clone(),
            },
        );
        return reply(StatusCode::OK, wire);
    }
    let namespace = query.get("namespace").cloned().unwrap_or_default();
    if suffix.is_empty() && method == "GET" {
        let data: Vec<_> = remote
            .records
            .values()
            .filter(|r| r.namespace == namespace)
            .map(|r| r.wire.clone())
            .collect();
        return reply(StatusCode::OK, json!({"data":data,"cursor":null}));
    }
    let mut pieces = suffix.trim_start_matches('/').split('/');
    let name = pieces.next().unwrap_or_default().to_string();
    let action = pieces.next();
    let key = (namespace, name);
    if method == "GET" && remote.fail_get {
        return reply(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"resource read outage"}),
        );
    }
    let Some(record) = remote.records.get_mut(&key) else {
        return reply(StatusCode::NOT_FOUND, json!({"error":"not found"}));
    };
    match (method, action) {
        ("GET", None) => reply(StatusCode::OK, record.wire.clone()),
        ("PATCH", None) => {
            for field in ["expression", "timezone", "jitter", "payload"] {
                if let Some(value) = body.get(field) {
                    record.wire[field] = value.clone();
                }
            }
            record.wire["updatedAt"] = json!(now_ms());
            reply(StatusCode::OK, record.wire.clone())
        }
        ("POST", Some("enable" | "disable")) => {
            record.wire["state"] = json!(if action == Some("enable") {
                "active"
            } else {
                "inactive"
            });
            reply(StatusCode::OK, record.wire.clone())
        }
        ("POST", Some("invoke")) => reply(StatusCode::OK, json!({"success":true})),
        ("DELETE", None) => {
            remote.records.remove(&key);
            reply(StatusCode::OK, json!({"deleted":true}))
        }
        _ => reply(
            StatusCode::NOT_FOUND,
            json!({"error":"unknown schedule operation"}),
        ),
    }
}
fn queue_request(
    remote: &mut Remote,
    method: &str,
    path: &str,
    headers: &BTreeMap<String, String>,
) -> Response {
    if let Some((_, receipt)) = path.split_once("/lease/") {
        let Some(message) = remote
            .queue
            .iter_mut()
            .find(|m| m.receipt.as_deref() == Some(receipt))
        else {
            return reply(
                StatusCode::CONFLICT,
                json!({"error":"unknown service lease"}),
            );
        };
        return match method {
            "PATCH" if remote.fail_renew => reply(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error":"renew outage"}),
            ),
            "PATCH" => reply(StatusCode::OK, json!({"success":true})),
            "DELETE" if remote.fail_ack_before => reply(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error":"ack refused"}),
            ),
            "DELETE" => {
                message.acknowledged = true;
                if remote.fail_ack_after {
                    reply(
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!({"error":"committed ack lost"}),
                    )
                } else {
                    StatusCode::NO_CONTENT.into_response()
                }
            }
            _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
        };
    }
    if method != "POST" {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    assert_eq!(
        headers.get("accept").map(String::as_str),
        Some("application/x-ndjson")
    );
    assert_eq!(
        headers.get("vqs-max-messages").map(String::as_str),
        Some("1")
    );
    let region = path
        .split("/api/v3/")
        .next()
        .unwrap()
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap();
    let Some(message) = remote
        .queue
        .iter_mut()
        .find(|m| !m.acknowledged && m.receipt.is_none() && m.region == region)
    else {
        return StatusCode::NO_CONTENT.into_response();
    };
    message.delivery_count += 1;
    let receipt = format!("service-lease-{}-{}", message.id, message.delivery_count);
    message.receipt = Some(receipt.clone());
    let wire = json!({"messageId":message.id,"receiptHandle":receipt,"deliveryCount":message.delivery_count,
        "timestamp":"2026-11-21T00:00:00Z","expiresAt":"2026-11-22T00:00:00Z","contentType":"application/json",
        "body":base64(&serde_json::to_vec(&message.body).unwrap())});
    (
        StatusCode::OK,
        [("content-type", "application/x-ndjson")],
        format!("{wire}\n"),
    )
        .into_response()
}
fn base64(bytes: &[u8]) -> String {
    const CHARS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = ((chunk[0] as u32) << 16)
            | ((chunk.get(1).copied().unwrap_or(0) as u32) << 8)
            | chunk.get(2).copied().unwrap_or(0) as u32;
        out.push(CHARS[(n >> 18) as usize] as char);
        out.push(CHARS[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            CHARS[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            CHARS[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}
