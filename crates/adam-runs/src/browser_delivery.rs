//! Browser-owned conversation bindings and durable user operation receipts.
use crate::{
    RunApi,
    auth::{Action, AuthError},
    http::{ApiError, PromotionInput, UserSubmission},
    store::{RunError, RunScope},
};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::Row;
#[path = "browser_delivery/operations.rs"]
mod operations;
use operations::{effect, operation_state, reconcile_operations};
#[path = "browser_delivery/progress.rs"]
mod progress;
#[cfg(test)]
use progress::safe_pipeline;
use progress::{display_name, safe_delivery_progress};
#[path = "browser_delivery/projection.rs"]
mod projection;
use projection::bounded_snapshot;

#[derive(Clone)]
pub enum BrowserIdentity {
    Local(crate::local_auth::LocalBrowser),
    Oidc(crate::browser_auth::BrowserAuth),
}
impl From<crate::local_auth::LocalBrowser> for BrowserIdentity {
    fn from(value: crate::local_auth::LocalBrowser) -> Self {
        Self::Local(value)
    }
}
impl From<crate::browser_auth::BrowserAuth> for BrowserIdentity {
    fn from(value: crate::browser_auth::BrowserAuth) -> Self {
        Self::Oidc(value)
    }
}
impl BrowserIdentity {
    async fn subject(&self, h: &HeaderMap, r: &Request) -> Result<String, StatusCode> {
        match self {
            Self::Local(a) => {
                a.browser_subject(h, r.method.clone(), r.origin.clone(), r.csrf_token.clone())
                    .await
            }
            Self::Oidc(a) => {
                a.browser_subject(h, r.method.clone(), r.origin.clone(), r.csrf_token.clone())
                    .await
            }
        }
    }
}
#[derive(Clone)]
struct BrowserApi {
    api: RunApi,
    identity: BrowserIdentity,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    method: String,
    origin: Option<String>,
    csrf_token: Option<String>,
    #[serde(default)]
    session_id: String,
    #[serde(default)]
    data: Value,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Association {
    pub session_id: String,
    pub tenant_id: String,
    pub project_id: String,
    pub thread_id: String,
    pub brief_id: String,
    pub run_id: Option<String>,
}
fn key(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b':' | b'.'))
}
fn digest(value: &str) -> String {
    hex::encode(Sha256::digest(value.as_bytes()))
}
fn bad() -> ApiError {
    ApiError::Run(RunError::Invalid("browser request"))
}
async fn schema(api: &RunApi) -> Result<(), ApiError> {
    sqlx::raw_sql("CREATE TABLE IF NOT EXISTS browser_conversations (session_id TEXT PRIMARY KEY, actor TEXT NOT NULL, tenant_id TEXT NOT NULL, project_id TEXT NOT NULL, thread_id TEXT NOT NULL, brief_id TEXT NOT NULL, run_id TEXT); CREATE TABLE IF NOT EXISTS browser_submission_keys (session_id TEXT PRIMARY KEY, operation_key TEXT NOT NULL, request TEXT NOT NULL); CREATE TABLE IF NOT EXISTS browser_chat_claims (actor TEXT NOT NULL, operation_key TEXT NOT NULL, request TEXT NOT NULL, PRIMARY KEY(actor,operation_key)); CREATE TABLE IF NOT EXISTS browser_operations (session_id TEXT NOT NULL, operation_key TEXT NOT NULL, kind TEXT NOT NULL, request TEXT NOT NULL, state TEXT NOT NULL, result TEXT, started INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(session_id,operation_key));").execute(&api.store.pool).await.map_err(RunError::from)?;
    Ok(())
}
impl RunApi {
    pub async fn browser_association(
        &self,
        actor: &str,
        id: &str,
    ) -> Result<Option<Association>, crate::store::RunError> {
        // The tables are installed lazily to support existing databases without a version gate.
        schema(self)
            .await
            .map_err(|_| RunError::Invalid("conversation store"))?;
        let row = sqlx::query("SELECT * FROM browser_conversations WHERE session_id=? AND actor=?")
            .bind(id)
            .bind(actor)
            .fetch_optional(&self.store.pool)
            .await?;
        Ok(row.map(|r| Association {
            session_id: r.get("session_id"),
            tenant_id: r.get("tenant_id"),
            project_id: r.get("project_id"),
            thread_id: r.get("thread_id"),
            brief_id: r.get("brief_id"),
            run_id: r.get("run_id"),
        }))
    }
    pub(crate) async fn browser_bind(
        &self,
        actor: &str,
        id: &str,
        tenant: &str,
        project: &str,
    ) -> Result<Association, ApiError> {
        if !key(id) || !key(tenant) || !key(project) {
            return Err(bad());
        }
        if let Some(existing) = self.browser_association(actor, id).await? {
            self.authorizer
                .authorize_subject(actor, tenant, project, Action::Read)
                .await?;
            if existing.tenant_id != tenant || existing.project_id != project {
                return Err(ApiError::Mismatch);
            }
            self.authorizer
                .authorize_subject(actor, tenant, project, Action::Read)
                .await?;
            return Ok(existing);
        }
        self.authorizer
            .authorize_subject(actor, tenant, project, Action::Submit)
            .await?;
        if !self
            .project_repositories
            .iter()
            .any(|p| p.tenant_id == tenant && p.project_id == project)
        {
            return Err(AuthError::Forbidden.into());
        }
        schema(self).await?;
        let h = digest(&format!("{actor}\0{id}\0{tenant}\0{project}"));
        sqlx::query("INSERT INTO browser_conversations VALUES (?,?,?,?,?,?,NULL) ON CONFLICT(session_id) DO NOTHING").bind(id).bind(actor).bind(tenant).bind(project).bind(format!("thread-{}",&h[..32])).bind(format!("brief-{}",&h[..32])).execute(&self.store.pool).await.map_err(RunError::from)?;
        let a = self
            .browser_association(actor, id)
            .await?
            .ok_or(AuthError::Forbidden)?;
        if a.tenant_id != tenant || a.project_id != project {
            return Err(ApiError::Mismatch);
        }
        Ok(a)
    }
}
pub fn router(api: RunApi, identity: BrowserIdentity) -> Router {
    Router::new()
        .route("/internal/browser/delivery/{operation}", post(dispatch))
        .with_state(BrowserApi {
            api: api.clone(),
            identity,
        })
        .merge(
            Router::new()
                .route(
                    "/adam/v1/conversations/{session_id}",
                    get(operator_snapshot),
                )
                .route(
                    "/internal/v1/conversation-submit",
                    post(conversation_submit),
                )
                .with_state(api),
        )
}
async fn permission(api: &RunApi, actor: &str, a: &Association, action: Action) -> bool {
    api.authorizer
        .authorize_subject(actor, &a.tenant_id, &a.project_id, action)
        .await
        .is_ok()
}
async fn permissions(api: &RunApi, actor: &str, a: &Association) -> Value {
    json!({"submit":permission(api,actor,a,Action::Submit).await,"feedback":permission(api,actor,a,Action::Feedback).await,"accept":permission(api,actor,a,Action::Accept).await,"release":permission(api,actor,a,Action::Release).await})
}
#[allow(clippy::disallowed_methods)] // Host configuration; outside deterministic model workflows.
async fn snapshot(api: &RunApi, actor: &str, id: &str) -> Result<Value, ApiError> {
    let Some(a) = api.browser_association(actor, id).await? else {
        return Ok(
            json!({"association":null,"run":null,"permissions":{},"operations":[],"acceptance":null,"main_head":null}),
        );
    };
    api.authorizer
        .authorize_subject(actor, &a.tenant_id, &a.project_id, Action::Read)
        .await?;
    reconcile_operations(api, actor, &a).await?;
    if let Some(run_id) = &a.run_id {
        let scope = RunScope {
            tenant_id: a.tenant_id.clone(),
            project_id: a.project_id.clone(),
            run_id: run_id.clone(),
        };
        if matches!(api.store.get(&scope).await, Err(RunError::NotFound))
            && let Some(row) = sqlx::query(
                "SELECT operation_key,request FROM browser_submission_keys WHERE session_id=?",
            )
            .bind(id)
            .fetch_optional(&api.store.pool)
            .await
            .map_err(RunError::from)?
        {
            let input: UserSubmission =
                serde_json::from_str(&row.get::<String, _>("request")).map_err(|_| bad())?;
            // The known Delivery task was persisted before its branch was initialized.
            // This materializes its Run once the checkpoint head becomes available.
            let _ = crate::http::submit_for_user(
                api,
                actor,
                &row.get::<String, _>("operation_key"),
                input,
            )
            .await?;
        }
    }
    let mut run = if let Some(run_id) = &a.run_id {
        match api
            .store
            .get(&RunScope {
                tenant_id: a.tenant_id.clone(),
                project_id: a.project_id.clone(),
                run_id: run_id.clone(),
            })
            .await
        {
            Ok(r) => Some(r),
            Err(RunError::NotFound) => None,
            Err(e) => return Err(e.into()),
        }
    } else {
        None
    };
    if let Some(run) = run.as_mut()
        && let Some(preview) = run.preview.as_mut()
    {
        let allowed: Vec<String> = std::env::var("ADAM_BROWSER_PREVIEW_ORIGINS_JSON")
            .ok()
            .and_then(|v| serde_json::from_str(&v).ok())
            .unwrap_or_default();
        let valid = !preview.stale
            && run.preview_error.is_none()
            && run.validated_sha.as_deref() == Some(preview.commit_sha.as_str())
            && preview.access_state == "private"
            && url::Url::parse(&preview.url).is_ok_and(|u| {
                u.username().is_empty()
                    && u.password().is_none()
                    && u.scheme() == "http"
                    && u.host_str() == Some("127.0.0.1")
                    && allowed.contains(&u.origin().ascii_serialization())
            });
        if valid {
            preview.access_state = "local-loopback".into()
        } else {
            preview.url.clear();
            preview.access_state = "held".into()
        }
    }
    let rows=sqlx::query("SELECT operation_key,kind,request,state,result FROM browser_operations WHERE session_id=? ORDER BY rowid").bind(id).fetch_all(&api.store.pool).await.map_err(RunError::from)?;
    let operations:Vec<Value>=rows.into_iter().map(|r|json!({"idempotency_key":r.get::<String,_>("operation_key"),"kind":r.get::<String,_>("kind"),"state":r.get::<String,_>("state"),"source":"browser","request":serde_json::from_str::<Value>(&r.get::<String,_>("request")).unwrap_or(Value::Null),"result":r.get::<Option<String>,_>("result").and_then(|v|serde_json::from_str::<Value>(&v).ok())})).collect();
    let acceptance = operations
        .iter()
        .rev()
        .find(|o| o["kind"] == "accept" && o["state"] == "succeeded")
        .map(|o| {
            let mut v = o["request"].clone();
            v["idempotency_key"] = o["idempotency_key"].clone();
            v
        });
    let pipeline = if let (Some(h), Some(run_id)) = (&api.horde, &a.run_id) {
        h.summary(&a.project_id, run_id)
            .await
            .ok()
            .map(|value| safe_delivery_progress(&value))
    } else {
        None
    };
    let main_head = if let (Some(h), Some(r)) = (&api.horde, &run) {
        h.main_head(&r.project_id, &r.run_id)
            .await
            .ok()
            .and_then(|v| v.get("expected_main_head").cloned())
    } else {
        None
    };
    Ok(
        json!({"association":a,"run":run,"permissions":permissions(api,actor,&a).await,"operations":operations,"acceptance":acceptance,"main_head":main_head,"pipeline":pipeline}),
    )
}
fn required<'a>(v: &'a Value, name: &str) -> Result<&'a str, ApiError> {
    v.get(name).and_then(Value::as_str).ok_or_else(bad)
}
async fn dispatch(
    State(s): State<BrowserApi>,
    Path(op): Path<String>,
    headers: HeaderMap,
    Json(r): Json<Request>,
) -> Response {
    let result = dispatch_request(&s, &op, &headers, r).await;
    let mut response = match result {
        Ok((status, v)) => (status, Json(v)).into_response(),
        Err(e) => e.into_response(),
    };
    response
        .headers_mut()
        .insert("cache-control", "no-store".parse().unwrap());
    response
}
async fn dispatch_request(
    s: &BrowserApi,
    op: &str,
    headers: &HeaderMap,
    mut r: Request,
) -> Result<(StatusCode, Value), ApiError> {
    let actor = s.identity.subject(headers, &r).await.map_err(|e| match e {
        StatusCode::FORBIDDEN => ApiError::Auth(AuthError::Forbidden),
        StatusCode::UNAUTHORIZED => ApiError::Auth(AuthError::Unauthenticated),
        _ => ApiError::Auth(AuthError::Unavailable),
    })?;
    let write = matches!(
        op,
        "context" | "feedback" | "accept" | "promote" | "chatclaim" | "sync-retry"
    );
    if r.method != if write { "POST" } else { "GET" } {
        return Err(bad());
    }
    if op == "projects" {
        let mut projects = Vec::new();
        for p in s.api.project_repositories.iter() {
            let a = Association {
                session_id: String::new(),
                tenant_id: p.tenant_id.clone(),
                project_id: p.project_id.clone(),
                thread_id: String::new(),
                brief_id: String::new(),
                run_id: None,
            };
            if permission(&s.api, &actor, &a, Action::Read).await {
                projects.push(json!({"tenant_id":p.tenant_id,"project_id":p.project_id,"display_name":display_name(&p.repo),"permissions":permissions(&s.api,&actor,&a).await}));
            }
        }
        return Ok((StatusCode::OK, json!({"projects":projects})));
    }
    if op == "chatclaim" {
        let operation = required(&r.data, "idempotency_key")?;
        if !key(operation) {
            return Err(bad());
        }
        s.api
            .authorizer
            .authorize_subject(
                &actor,
                required(&r.data, "tenant_id")?,
                required(&r.data, "project_id")?,
                Action::Submit,
            )
            .await?;
        schema(&s.api).await?;
        let bytes = r.data.to_string();
        if bytes.len() > 65536 {
            return Err(bad());
        }
        sqlx::query("INSERT INTO browser_chat_claims VALUES (?,?,?) ON CONFLICT DO NOTHING")
            .bind(&actor)
            .bind(operation)
            .bind(&bytes)
            .execute(&s.api.store.pool)
            .await
            .map_err(RunError::from)?;
        let prior: String = sqlx::query_scalar(
            "SELECT request FROM browser_chat_claims WHERE actor=? AND operation_key=?",
        )
        .bind(actor)
        .bind(operation)
        .fetch_one(&s.api.store.pool)
        .await
        .map_err(RunError::from)?;
        if prior != bytes {
            return Err(ApiError::Mismatch);
        }
        return Ok((StatusCode::OK, json!({"claimed":true})));
    }
    if !key(&r.session_id) {
        return Err(bad());
    }
    if op == "context" {
        s.api
            .browser_bind(
                &actor,
                &r.session_id,
                required(&r.data, "tenant_id")?,
                required(&r.data, "project_id")?,
            )
            .await?;
        return Ok((
            StatusCode::OK,
            bounded_snapshot(snapshot(&s.api, &actor, &r.session_id).await?),
        ));
    }
    if op == "snapshot" {
        return Ok((
            StatusCode::OK,
            bounded_snapshot(snapshot(&s.api, &actor, &r.session_id).await?),
        ));
    }
    let a = s
        .api
        .browser_association(&actor, &r.session_id)
        .await?
        .ok_or(AuthError::Forbidden)?;
    if matches!(op, "sync" | "sync-retry") {
        s.api
            .authorizer
            .authorize_subject(
                &actor,
                &a.tenant_id,
                &a.project_id,
                if op == "sync" {
                    Action::Read
                } else {
                    Action::Release
                },
            )
            .await?;
        let releases = s
            .api
            .releases
            .as_ref()
            .ok_or(ApiError::PromotionUnavailable)?;
        let release_id = if op == "sync-retry" {
            Some(required(&r.data, "release_id")?)
        } else {
            None
        };
        let result = releases
            .synchronization(&a.tenant_id, &a.project_id, release_id)
            .await?;
        return Ok((StatusCode::OK, result));
    }
    let scope = RunScope {
        tenant_id: a.tenant_id.clone(),
        project_id: a.project_id.clone(),
        run_id: a.run_id.clone().ok_or_else(bad)?,
    };
    if op == "events" {
        s.api
            .authorizer
            .authorize_subject(&actor, &a.tenant_id, &a.project_id, Action::Read)
            .await?;
        return Ok((
            StatusCode::OK,
            serde_json::to_value(
                s.api
                    .store
                    .events(
                        &scope,
                        r.data.get("after").and_then(Value::as_i64).unwrap_or(0),
                        100,
                    )
                    .await?,
            )
            .map_err(|_| bad())?,
        ));
    }
    let action = match op {
        "feedback" => Action::Feedback,
        "accept" => Action::Accept,
        "promote" => Action::Release,
        _ => return Err(bad()),
    };
    s.api
        .authorizer
        .authorize_subject(&actor, &a.tenant_id, &a.project_id, action)
        .await?;
    reconcile_operations(&s.api, &actor, &a).await?;
    if op == "feedback" {
        r.data["target_commit_sha"] = r.data["commit_sha"].clone();
        r.data["feedback_id"] = json!(format!(
            "browser-{}",
            &digest(required(&r.data, "idempotency_key")?)[..32]
        ));
    }
    let operation_key = required(&r.data, "idempotency_key")?;
    if !key(operation_key) {
        return Err(bad());
    }
    let bytes = serde_json::to_string(&r.data).map_err(|_| bad())?;
    if bytes.len() > 16384
        || r.data
            .get("message")
            .and_then(Value::as_str)
            .is_some_and(|v| v.len() > 8192)
    {
        return Err(bad());
    }

    sqlx::query("INSERT INTO browser_operations(session_id,operation_key,kind,request,state) SELECT ?,?,?,?,'pending' WHERE NOT EXISTS (SELECT 1 FROM browser_operations WHERE session_id=? AND operation_key!=? AND state IN ('pending','running','unknown')) ON CONFLICT DO NOTHING").bind(&r.session_id).bind(operation_key).bind(op).bind(&bytes).bind(&r.session_id).bind(operation_key).execute(&s.api.store.pool).await.map_err(RunError::from)?;
    let row=sqlx::query("SELECT kind,request,state,result FROM browser_operations WHERE session_id=? AND operation_key=?").bind(&r.session_id).bind(operation_key).fetch_optional(&s.api.store.pool).await.map_err(RunError::from)?.ok_or(ApiError::Mismatch)?;
    if row.get::<String, _>("kind") != op || row.get::<String, _>("request") != bytes {
        return Err(ApiError::Mismatch);
    }
    if row.get::<String, _>("state") == "succeeded" {
        return Ok((
            StatusCode::OK,
            serde_json::from_str::<Value>(&row.get::<String, _>("result")).map_err(|_| bad())?,
        ));
    }
    if row.get::<String, _>("state") == "rejected" {
        return Ok((
            StatusCode::OK,
            json!({"idempotency_key":operation_key,"kind":op,"state":"rejected","result":row.get::<Option<String>,_>("result").and_then(|v|serde_json::from_str::<Value>(&v).ok())}),
        ));
    }
    let changed=sqlx::query("UPDATE browser_operations SET state='running',started=? WHERE session_id=? AND operation_key=? AND (state IN ('pending','unknown') OR (state='running' AND started<?))").bind(chrono::Utc::now().timestamp()).bind(&r.session_id).bind(operation_key).bind(chrono::Utc::now().timestamp()-120).execute(&s.api.store.pool).await.map_err(RunError::from)?.rows_affected();
    if changed == 1 {
        let api = s.api.clone();
        let kind = op.to_string();
        let id = r.session_id.clone();
        let data = r.data.clone();
        tokio::spawn(async move {
            let result = effect(&api, &actor, &a, &kind, &data).await;
            let (state, value) = match result {
                Ok(v) => (
                    operation_state(
                        &kind,
                        data["idempotency_key"].as_str().unwrap_or_default(),
                        &v,
                    ),
                    v,
                ),
                Err(e) => {
                    let rejected = matches!(
                        &e,
                        ApiError::Mismatch
                            | ApiError::Run(
                                RunError::Invalid(_) | RunError::Conflict | RunError::NotFound
                            )
                            | ApiError::Auth(AuthError::Forbidden | AuthError::Unauthenticated)
                    );
                    let status = e.into_response().status();
                    (
                        if rejected { "rejected" } else { "unknown" },
                        json!({"error":if rejected {"Checkpoint changed or the request was rejected before dispatch. Review the current preview."}else{"Operation outcome is uncertain; reconcile the original request."},"status":status.as_u16()}),
                    )
                }
            };
            let saved=sqlx::query("UPDATE browser_operations SET state=?,result=? WHERE session_id=? AND operation_key=?").bind(state).bind(value.to_string()).bind(id).bind(data["idempotency_key"].as_str().unwrap_or_default()).execute(&api.store.pool).await;
            if saved.is_err() {
                tracing::warn!(
                    "browser operation receipt persistence failed; reconcile original key"
                );
            }
        });
    }
    Ok((
        StatusCode::ACCEPTED,
        json!({"idempotency_key":operation_key,"kind":op,"state":"pending"}),
    ))
}
#[derive(Deserialize)]
struct ScopeQuery {
    tenant_id: String,
    project_id: String,
}
async fn operator_snapshot(
    State(api): State<RunApi>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(q): Query<ScopeQuery>,
) -> Result<Json<Value>, ApiError> {
    let actor = api
        .authorizer
        .authorize(&headers, &q.tenant_id, &q.project_id, Action::Read)
        .await?;
    let a = api
        .browser_association(&actor.actor_id, &id)
        .await?
        .ok_or(AuthError::Forbidden)?;
    if a.tenant_id != q.tenant_id || a.project_id != q.project_id {
        return Err(AuthError::Forbidden.into());
    }
    Ok(Json(snapshot(&api, &actor.actor_id, &id).await?))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Submit {
    subject: String,
    session_id: String,
    tenant_id: String,
    project_id: String,
    objective: String,
    idempotency_key: String,
}
async fn conversation_submit(
    State(api): State<RunApi>,
    headers: HeaderMap,
    Json(s): Json<Submit>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    use subtle::ConstantTimeEq;
    let supplied = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(AuthError::Unauthenticated)?;
    let expected = api
        .agent_lookup_token
        .as_ref()
        .ok_or(AuthError::Forbidden)?;
    if !bool::from(expected.as_bytes().ct_eq(supplied.as_bytes())) {
        return Err(AuthError::Forbidden.into());
    }
    if !key(&s.idempotency_key) || s.objective.trim().is_empty() || s.objective.len() > 8192 {
        return Err(bad());
    }
    let a = api
        .browser_bind(&s.subject, &s.session_id, &s.tenant_id, &s.project_id)
        .await?;
    api.authorizer
        .authorize_subject(&s.subject, &a.tenant_id, &a.project_id, Action::Submit)
        .await?;
    let existing = api
        .browser_association(&s.subject, &s.session_id)
        .await?
        .ok_or(AuthError::Forbidden)?;
    if existing.run_id.is_some() {
        let prior =
            sqlx::query("SELECT operation_key FROM browser_submission_keys WHERE session_id=?")
                .bind(&s.session_id)
                .fetch_optional(&api.store.pool)
                .await
                .map_err(RunError::from)?;
        if prior.is_none_or(|r| r.get::<String, _>("operation_key") != s.idempotency_key) {
            return Err(ApiError::Mismatch);
        }
    }
    sqlx::query("INSERT INTO browser_submission_keys VALUES (?,?,?) ON CONFLICT DO NOTHING")
        .bind(&s.session_id)
        .bind(&s.idempotency_key)
        .bind(
            serde_json::to_string(&UserSubmission {
                tenant_id: a.tenant_id.clone(),
                project_id: a.project_id.clone(),
                thread_id: a.thread_id.clone(),
                brief_id: a.brief_id.clone(),
                objective: s.objective.clone(),
            })
            .map_err(|_| bad())?,
        )
        .execute(&api.store.pool)
        .await
        .map_err(RunError::from)?;
    let original: String =
        sqlx::query_scalar("SELECT operation_key FROM browser_submission_keys WHERE session_id=?")
            .bind(&s.session_id)
            .fetch_one(&api.store.pool)
            .await
            .map_err(RunError::from)?;
    if original != s.idempotency_key {
        return Err(ApiError::Mismatch);
    }
    let stored: String =
        sqlx::query_scalar("SELECT request FROM browser_submission_keys WHERE session_id=?")
            .bind(&s.session_id)
            .fetch_one(&api.store.pool)
            .await
            .map_err(RunError::from)?;
    let requested = serde_json::to_string(&UserSubmission {
        tenant_id: a.tenant_id.clone(),
        project_id: a.project_id.clone(),
        thread_id: a.thread_id.clone(),
        brief_id: a.brief_id.clone(),
        objective: s.objective.clone(),
    })
    .map_err(|_| bad())?;
    if stored != requested {
        return Err(ApiError::Mismatch);
    }
    let result = crate::http::submit_for_user(
        &api,
        &s.subject,
        &s.idempotency_key,
        UserSubmission {
            tenant_id: a.tenant_id,
            project_id: a.project_id,
            thread_id: a.thread_id,
            brief_id: a.brief_id,
            objective: s.objective,
        },
    )
    .await?;
    if let Some(run) = result.1.0.pointer("/run/run_id").and_then(Value::as_str) {
        let updated=sqlx::query("UPDATE browser_conversations SET run_id=? WHERE session_id=? AND actor=? AND (run_id IS NULL OR run_id=?)").bind(run).bind(s.session_id).bind(s.subject).bind(run).execute(&api.store.pool).await.map_err(RunError::from)?.rows_affected();
        if updated != 1 {
            return Err(ApiError::Mismatch);
        }
    }
    Ok(result)
}

#[cfg(test)]
#[path = "browser_delivery/tests.rs"]
mod tests;
