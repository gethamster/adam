use std::path::{Component, Path as FsPath};
use std::sync::Arc;

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::auth::{Action, AuthError, Authorizer};
use crate::horde::{HordeClient, HordeError};
use crate::reconcile::{ReconcileError, ReleasesClient};
use crate::store::{
    AcceptanceInput, AcceptanceProof, CreateRun, EventPage, FeedbackInput, ReleaseClosure, Run,
    RunError, RunScope, RunStore,
};

#[derive(Clone)]
pub struct RunApi {
    pub store: RunStore,
    pub authorizer: Arc<dyn Authorizer>,
    pub horde: Option<Arc<HordeClient>>,
    pub acceptance_key: Option<Arc<Vec<u8>>>,
    pub releases: Option<Arc<ReleasesClient>>,
    pub signals_tokens: Arc<Vec<SignalsProjectToken>>,
    pub project_repositories: Arc<Vec<ProjectRepository>>,
    pub action_policies: Arc<Vec<ActionPolicy>>,
    pub agent_lookup_token: Option<Arc<String>>,
}

impl RunApi {
    pub fn new(store: RunStore, authorizer: Arc<dyn Authorizer>) -> Self {
        Self {
            store,
            authorizer,
            horde: None,
            acceptance_key: None,
            releases: None,
            signals_tokens: Arc::new(Vec::new()),
            project_repositories: Arc::new(Vec::new()),
            action_policies: Arc::new(Vec::new()),
            agent_lookup_token: None,
        }
    }

    pub fn with_horde(mut self, horde: Arc<HordeClient>) -> Self {
        self.horde = Some(horde);
        self
    }

    pub fn with_acceptance_key(mut self, key: Vec<u8>) -> Self {
        self.acceptance_key = Some(Arc::new(key));
        self
    }

    pub fn with_releases(mut self, releases: Arc<ReleasesClient>) -> Self {
        self.releases = Some(releases);
        self
    }

    pub fn with_signals(
        mut self,
        tokens: Vec<SignalsProjectToken>,
        policies: Vec<ActionPolicy>,
    ) -> Self {
        self.signals_tokens = Arc::new(tokens);
        self.action_policies = Arc::new(policies);
        self
    }

    pub fn with_project_repositories(
        mut self,
        repositories: Vec<ProjectRepository>,
    ) -> Result<Self, &'static str> {
        for (index, repository) in repositories.iter().enumerate() {
            if !valid_intent_id(&repository.tenant_id)
                || !valid_intent_id(&repository.project_id)
                || !valid_repo_path(&repository.repo)
                || repositories[..index].iter().any(|prior| {
                    prior.tenant_id == repository.tenant_id
                        && prior.project_id == repository.project_id
                })
            {
                return Err("invalid or duplicate project repository");
            }
        }
        self.project_repositories = Arc::new(repositories);
        Ok(self)
    }

    pub fn with_agent_lookup_token(mut self, token: String) -> Self {
        self.agent_lookup_token = Some(Arc::new(token));
        self
    }
}

#[derive(Deserialize)]
struct AgentRunLookup {
    subject: String,
    tenant_id: String,
    project_id: String,
    run_id: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectRepository {
    pub tenant_id: String,
    pub project_id: String,
    pub repo: String,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UserSubmission {
    pub(crate) tenant_id: String,
    pub(crate) project_id: String,
    pub(crate) thread_id: String,
    pub(crate) brief_id: String,
    pub(crate) objective: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentSubmission {
    subject: String,
    idempotency_key: String,
    #[serde(flatten)]
    submission: UserSubmission,
}

#[derive(Clone, Debug, Deserialize)]
pub struct SignalsProjectToken {
    pub tenant_id: String,
    pub project_id: String,
    pub token: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ActionPolicy {
    pub tenant_id: String,
    pub project_id: String,
    pub policy_id: String,
    pub kind: String,
    pub repo: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ActionIntentInput {
    tenant_id: String,
    project_id: String,
    thread_id: String,
    brief_id: String,
    kind: String,
    source_finding_id: String,
    policy_id: String,
    objective: String,
    repo: String,
}

#[derive(Deserialize)]
struct ProjectQuery {
    tenant_id: String,
    project_id: String,
}

#[derive(Deserialize)]
struct EventsQuery {
    tenant_id: String,
    project_id: String,
    #[serde(default)]
    after: i64,
    #[serde(default = "default_event_limit")]
    limit: i64,
}

fn default_event_limit() -> i64 {
    100
}

#[derive(Debug)]
pub(crate) enum ApiError {
    Auth(AuthError),
    Run(RunError),
    Bridge(HordeError),
    AcceptanceUnavailable,
    Releases(ReconcileError),
    PromotionUnavailable,
    Mismatch,
    Uncertain(Box<ApiError>),
}

impl From<AuthError> for ApiError {
    fn from(value: AuthError) -> Self {
        Self::Auth(value)
    }
}

impl From<RunError> for ApiError {
    fn from(value: RunError) -> Self {
        Self::Run(value)
    }
}

impl From<HordeError> for ApiError {
    fn from(value: HordeError) -> Self {
        Self::Bridge(value)
    }
}

impl From<ReconcileError> for ApiError {
    fn from(value: ReconcileError) -> Self {
        Self::Releases(value)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        if let Self::Uncertain(error) = self {
            return error.into_response();
        }
        let outcome_unknown = matches!(&self, Self::Bridge(HordeError::OutcomeUnknown));
        let bridge_rejected = matches!(&self, Self::Bridge(HordeError::Rejected));
        let releases_error = matches!(&self, Self::Releases(_));
        let (status, message) = match self {
            Self::Uncertain(_) => unreachable!("uncertain response unwrapped"),
            Self::Auth(AuthError::Unauthenticated) => {
                (StatusCode::UNAUTHORIZED, "authentication required")
            }
            Self::Auth(AuthError::Forbidden) => (StatusCode::FORBIDDEN, "project access denied"),
            Self::Auth(AuthError::Unavailable) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "identity provider unavailable",
            ),
            Self::Run(RunError::Invalid(_)) => (StatusCode::BAD_REQUEST, "invalid request"),
            Self::Run(RunError::NotFound) => (StatusCode::NOT_FOUND, "Run not found"),
            Self::Run(RunError::Conflict) | Self::Mismatch => (
                StatusCode::CONFLICT,
                "Run state conflicts with this request",
            ),
            Self::Run(RunError::Storage(error)) => {
                tracing::error!(%error, "Run storage failure");
                (StatusCode::INTERNAL_SERVER_ERROR, "Run storage unavailable")
            }
            Self::Bridge(HordeError::MissingGrant) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "Horde project bridge is not configured",
            ),
            Self::Bridge(HordeError::OutcomeUnknown) => (
                StatusCode::GATEWAY_TIMEOUT,
                "Delivery outcome is unknown; reconcile with the same idempotency key",
            ),
            Self::Bridge(error) => {
                tracing::warn!(%error, "feedback delivery to Horde failed");
                (
                    StatusCode::BAD_GATEWAY,
                    "Delivery rejected or could not complete the operation",
                )
            }
            Self::AcceptanceUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "acceptance signing is not configured",
            ),
            Self::PromotionUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "promotion services are not configured",
            ),
            Self::Releases(error) => {
                tracing::warn!(%error, "Releases promotion failed");
                (
                    StatusCode::BAD_GATEWAY,
                    "Releases promotion is unavailable or held",
                )
            }
        };
        let code = if outcome_unknown {
            "outcome_unknown"
        } else {
            match status {
                StatusCode::UNAUTHORIZED => "unauthorized",
                StatusCode::FORBIDDEN => "project_scope_violation",
                StatusCode::BAD_REQUEST => "invalid_request",
                StatusCode::NOT_FOUND => "not_found",
                StatusCode::CONFLICT => "conflict",
                StatusCode::SERVICE_UNAVAILABLE => "service_unavailable",
                StatusCode::BAD_GATEWAY => "upstream_failure",
                _ => "internal_error",
            }
        };
        let retryable =
            status.is_server_error() && !outcome_unknown && !bridge_rejected && !releases_error;
        (status, Json(json!({"schema_version":1,"error":{"code":code,"message":message,"retryable":retryable}}))).into_response()
    }
}

/// Mount this router beside Adam's conversational routes. The authorizer must verify
/// bearer identity and an explicit tenant/project grant before every data operation.
pub fn router(api: RunApi) -> Router {
    Router::new()
        .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
        .route("/adam/v1/runs/{run_id}", put(create).get(get_run))
        .route("/adam/v1/runs/{run_id}/events", get(get_events))
        .route("/adam/v1/runs/{run_id}/feedback", post(add_feedback))
        .route("/adam/v1/runs/{run_id}/accept", post(accept))
        .route("/adam/v1/runs/{run_id}/promote", post(promote))
        .route("/adam/v1/action-intents/{intent_id}", put(action_intent))
        .route("/internal/v1/run-lookup", post(agent_run_lookup))
        .route("/adam/v1/run-submissions/{key}", post(user_submission))
        .route("/internal/v1/run-submit", post(agent_submission))
        .route("/adam/v1/sync", get(get_sync))
        .route("/adam/v1/sync/{release_id}/retry", post(retry_sync))
        .with_state(api)
}

async fn get_sync(
    State(api): State<RunApi>,
    headers: HeaderMap,
    Query(query): Query<ProjectQuery>,
) -> Result<Json<Value>, ApiError> {
    api.authorizer
        .authorize(&headers, &query.tenant_id, &query.project_id, Action::Read)
        .await?;
    let releases = api
        .releases
        .as_ref()
        .ok_or(ApiError::PromotionUnavailable)?;
    Ok(Json(
        releases
            .synchronization(&query.tenant_id, &query.project_id, None)
            .await?,
    ))
}

async fn retry_sync(
    State(api): State<RunApi>,
    Path(release_id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<ProjectQuery>,
) -> Result<Json<Value>, ApiError> {
    api.authorizer
        .authorize(
            &headers,
            &query.tenant_id,
            &query.project_id,
            Action::Release,
        )
        .await?;
    let releases = api
        .releases
        .as_ref()
        .ok_or(ApiError::PromotionUnavailable)?;
    Ok(Json(
        releases
            .synchronization(&query.tenant_id, &query.project_id, Some(&release_id))
            .await?,
    ))
}

async fn create(
    State(api): State<RunApi>,
    Path(run_id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<CreateRun>,
) -> Result<Json<Run>, ApiError> {
    if input.run_id != run_id {
        return Err(ApiError::Mismatch);
    }
    api.authorizer
        .authorize(
            &headers,
            &input.tenant_id,
            &input.project_id,
            Action::Update,
        )
        .await?;
    let horde = api.horde.as_ref().ok_or(ApiError::PromotionUnavailable)?;
    let summary = horde.summary(&input.project_id, &input.run_id).await?;
    let run = summary.get("run").ok_or(ApiError::Mismatch)?;
    let bindings = [
        ("tenant_id", input.tenant_id.as_str()),
        ("project_id", input.project_id.as_str()),
        ("thread_id", input.thread_id.as_str()),
        ("brief_id", input.brief_id.as_str()),
        ("run_id", input.run_id.as_str()),
        ("branch_ref", input.branch_ref.as_str()),
    ]
    .iter()
    .all(|(field, expected)| run.get(*field).and_then(Value::as_str) == Some(*expected));
    let head = run
        .get("head_commit_sha")
        .or_else(|| run.get("commit_sha"))
        .and_then(Value::as_str);
    if !bindings || head != Some(input.commit_sha.as_str()) {
        return Err(ApiError::Mismatch);
    }
    Ok(Json(api.store.create(&input).await?))
}

async fn get_run(
    State(api): State<RunApi>,
    Path(run_id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<ProjectQuery>,
) -> Result<Json<Run>, ApiError> {
    api.authorizer
        .authorize(&headers, &query.tenant_id, &query.project_id, Action::Read)
        .await?;
    Ok(Json(
        api.store
            .get(&RunScope {
                tenant_id: query.tenant_id,
                project_id: query.project_id,
                run_id,
            })
            .await?,
    ))
}

async fn get_events(
    State(api): State<RunApi>,
    Path(run_id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<EventsQuery>,
) -> Result<Json<EventPage>, ApiError> {
    api.authorizer
        .authorize(&headers, &query.tenant_id, &query.project_id, Action::Read)
        .await?;
    Ok(Json(
        api.store
            .events(
                &RunScope {
                    tenant_id: query.tenant_id,
                    project_id: query.project_id,
                    run_id,
                },
                query.after,
                query.limit,
            )
            .await?,
    ))
}

async fn agent_run_lookup(
    State(api): State<RunApi>,
    headers: HeaderMap,
    Json(input): Json<AgentRunLookup>,
) -> Result<Json<Run>, ApiError> {
    let expected = api
        .agent_lookup_token
        .as_ref()
        .ok_or(ApiError::Auth(AuthError::Forbidden))?;
    let bearer = headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .ok_or(ApiError::Auth(AuthError::Unauthenticated))?;
    if expected.len() < 32 || !bool::from(expected.as_bytes().ct_eq(bearer.as_bytes())) {
        return Err(ApiError::Auth(AuthError::Forbidden));
    }
    api.authorizer
        .authorize_subject(
            &input.subject,
            &input.tenant_id,
            &input.project_id,
            Action::Read,
        )
        .await?;
    Ok(Json(
        api.store
            .get(&RunScope {
                tenant_id: input.tenant_id,
                project_id: input.project_id,
                run_id: input.run_id,
            })
            .await?,
    ))
}

async fn add_feedback(
    State(api): State<RunApi>,
    Path(run_id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<FeedbackInput>,
) -> Result<Json<Run>, ApiError> {
    let principal = api
        .authorizer
        .authorize(
            &headers,
            &input.tenant_id,
            &input.project_id,
            Action::Feedback,
        )
        .await?;
    feedback_for(&api, &principal.actor_id, run_id, input).await
}

pub(crate) async fn feedback_for(
    api: &RunApi,
    actor: &str,
    run_id: String,
    input: FeedbackInput,
) -> Result<Json<Run>, ApiError> {
    let scope = RunScope {
        tenant_id: input.tenant_id.clone(),
        project_id: input.project_id.clone(),
        run_id,
    };
    let run = api.store.add_feedback(&scope, actor, &input).await?;
    let Some(horde) = &api.horde else {
        return Ok(Json(run));
    };
    let feedback = run
        .feedback
        .iter()
        .find(|item| item.feedback_id == input.feedback_id)
        .ok_or(ApiError::Run(RunError::NotFound))?;
    if feedback.delivery_state == "delivered" {
        return Ok(Json(run));
    }
    horde.steer_feedback(&api.store, &run, feedback).await?;
    Ok(Json(
        api.store
            .mark_feedback_delivered(&scope, &input.feedback_id)
            .await?,
    ))
}

async fn accept(
    State(api): State<RunApi>,
    Path(run_id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<AcceptanceInput>,
) -> Result<Json<AcceptanceProof>, ApiError> {
    let principal = api
        .authorizer
        .authorize(
            &headers,
            &input.tenant_id,
            &input.project_id,
            Action::Accept,
        )
        .await?;
    let key = api
        .acceptance_key
        .as_ref()
        .ok_or(ApiError::AcceptanceUnavailable)?;
    let scope = RunScope {
        tenant_id: input.tenant_id.clone(),
        project_id: input.project_id.clone(),
        run_id,
    };
    Ok(Json(
        api.store
            .accept(&scope, &principal.actor_id, &input, key)
            .await?,
    ))
}

#[derive(Deserialize)]
pub(crate) struct PromotionInput {
    pub(crate) tenant_id: String,
    pub(crate) project_id: String,
    pub(crate) acceptance_idempotency_key: String,
    pub(crate) idempotency_key: String,
    pub(crate) expected_main_head: String,
}

async fn promote(
    State(api): State<RunApi>,
    Path(run_id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<PromotionInput>,
) -> Result<Json<Value>, ApiError> {
    api.authorizer
        .authorize(
            &headers,
            &input.tenant_id,
            &input.project_id,
            Action::Release,
        )
        .await?;
    promote_for(&api, run_id, input).await
}

pub(crate) async fn promote_for(
    api: &RunApi,
    run_id: String,
    input: PromotionInput,
) -> Result<Json<Value>, ApiError> {
    if !valid_key(&input.idempotency_key) || !valid_sha(&input.expected_main_head) {
        return Err(ApiError::Run(RunError::Invalid("promotion request")));
    }
    let scope = RunScope {
        tenant_id: input.tenant_id,
        project_id: input.project_id,
        run_id,
    };
    let releases = api
        .releases
        .as_ref()
        .ok_or(ApiError::PromotionUnavailable)?;
    let horde = api.horde.as_ref().ok_or(ApiError::PromotionUnavailable)?;
    let run = api.store.get(&scope).await?;
    let acceptance = api
        .store
        .get_acceptance(&scope, &input.acceptance_idempotency_key)
        .await?;
    if !acceptance_matches_run(&run, &acceptance, &input.idempotency_key) {
        return Err(ApiError::Mismatch);
    }
    if let Some(existing) = releases
        .get_release(&scope.tenant_id, &scope.project_id, &input.idempotency_key)
        .await?
    {
        if !release_identity_matches(&run, &acceptance, &input.idempotency_key, &existing) {
            return Err(ApiError::Uncertain(Box::new(ApiError::Mismatch)));
        }
        close_if_succeeded(
            api,
            &scope,
            &run,
            &acceptance,
            &input.idempotency_key,
            &existing,
        )
        .await
        .map_err(|e| ApiError::Uncertain(Box::new(e)))?;
        return Ok(Json(existing));
    }
    if run.state == "released" {
        return Err(ApiError::Mismatch);
    }
    let summary = horde.summary(&run.project_id, &run.run_id).await?;
    let checkpoint = summary
        .pointer("/run/checkpoint")
        .ok_or(ApiError::Mismatch)?;
    let current = checkpoint.get("current").and_then(Value::as_bool) == Some(true);
    let same_run = summary.pointer("/run/run_id").and_then(Value::as_str)
        == Some(run.run_id.as_str())
        && summary.pointer("/run/tenant_id").and_then(Value::as_str)
            == Some(run.tenant_id.as_str())
        && summary.pointer("/run/project_id").and_then(Value::as_str)
            == Some(run.project_id.as_str())
        && summary.pointer("/run/thread_id").and_then(Value::as_str)
            == Some(run.thread_id.as_str())
        && summary.pointer("/run/brief_id").and_then(Value::as_str) == Some(run.brief_id.as_str())
        && summary.pointer("/run/branch_ref").and_then(Value::as_str)
            == Some(run.branch_ref.as_str());
    let same_checkpoint = checkpoint.get("commit_sha").and_then(Value::as_str)
        == Some(acceptance.commit_sha.as_str())
        && checkpoint.get("validation_id").and_then(Value::as_str)
            == Some(acceptance.validation_id.as_str());
    let payload_b64 = checkpoint
        .pointer("/attestation/payload_b64")
        .and_then(Value::as_str)
        .ok_or(ApiError::Mismatch)?;
    let signature_hex = checkpoint
        .pointer("/attestation/signature_hex")
        .and_then(Value::as_str)
        .ok_or(ApiError::Mismatch)?;
    if !current || !same_run || !same_checkpoint {
        return Err(ApiError::Mismatch);
    }
    let main_head = horde.main_head(&run.project_id, &run.run_id).await?;
    if main_head.get("expected_main_head").and_then(Value::as_str)
        != Some(input.expected_main_head.as_str())
        || main_head.get("run_id").and_then(Value::as_str) != Some(run.run_id.as_str())
        || main_head.get("project_id").and_then(Value::as_str) != Some(run.project_id.as_str())
    {
        return Err(ApiError::Mismatch);
    }
    api.store
        .begin_promotion(&scope, &input.idempotency_key, &acceptance)
        .await?;
    let response = releases
        .promote(json!({
            "idempotency_key": input.idempotency_key,
            "expected_main_head": input.expected_main_head,
            "checkpoint_payload_b64": payload_b64,
            "checkpoint_signature_hex": signature_hex,
            "preview_id": acceptance.preview_id,
            "artifact_digest": acceptance.artifact_digest,
            "acceptance_payload_b64": acceptance.proof.payload_b64,
            "acceptance_signature_hex": acceptance.proof.signature_hex,
        }))
        .await?;
    if !release_identity_matches(&run, &acceptance, &input.idempotency_key, &response) {
        return Err(ApiError::Uncertain(Box::new(ApiError::Mismatch)));
    }
    close_if_succeeded(
        api,
        &scope,
        &run,
        &acceptance,
        &input.idempotency_key,
        &response,
    )
    .await
    .map_err(|e| ApiError::Uncertain(Box::new(e)))?;
    Ok(Json(response))
}

fn valid_key(value: &str) -> bool {
    (8..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn valid_sha(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

async fn user_submission(
    State(api): State<RunApi>,
    Path(key): Path<String>,
    headers: HeaderMap,
    input: Result<Json<UserSubmission>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Json(input) = input.map_err(|_| ApiError::Run(RunError::Invalid("submission")))?;
    let principal = api
        .authorizer
        .authorize(
            &headers,
            &input.tenant_id,
            &input.project_id,
            Action::Submit,
        )
        .await?;
    submit_for_user(&api, &principal.actor_id, &key, input).await
}

async fn agent_submission(
    State(api): State<RunApi>,
    headers: HeaderMap,
    input: Result<Json<AgentSubmission>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let expected = api
        .agent_lookup_token
        .as_ref()
        .ok_or(ApiError::Auth(AuthError::Forbidden))?;
    let bearer = headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .ok_or(ApiError::Auth(AuthError::Unauthenticated))?;
    if expected.len() < 32 || !bool::from(expected.as_bytes().ct_eq(bearer.as_bytes())) {
        return Err(ApiError::Auth(AuthError::Forbidden));
    }
    let Json(input) = input.map_err(|_| ApiError::Run(RunError::Invalid("submission")))?;
    api.authorizer
        .authorize_subject(
            &input.subject,
            &input.submission.tenant_id,
            &input.submission.project_id,
            Action::Submit,
        )
        .await?;
    submit_for_user(
        &api,
        &input.subject,
        &input.idempotency_key,
        input.submission,
    )
    .await
}

pub(crate) async fn submit_for_user(
    api: &RunApi,
    actor: &str,
    key: &str,
    input: UserSubmission,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if !valid_intent_id(key)
        || !valid_intent_id(&input.tenant_id)
        || !valid_intent_id(&input.project_id)
        || !valid_intent_id(&input.thread_id)
        || !valid_intent_id(&input.brief_id)
        || input.objective.trim().is_empty()
        || input.objective.len() > 8192
    {
        return Err(ApiError::Run(RunError::Invalid("submission")));
    }
    let repo = api
        .project_repositories
        .iter()
        .find(|repo| repo.tenant_id == input.tenant_id && repo.project_id == input.project_id)
        .ok_or(ApiError::Auth(AuthError::Forbidden))?;
    let mut hash = Sha256::new();
    for part in [&input.tenant_id, &input.project_id, key] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    let request_id = format!("user:{}", hex::encode(hash.finalize()));
    let bytes = serde_json::to_vec(&json!({"actor": actor, "input": input, "repo": repo.repo}))
        .map_err(|_| ApiError::Run(RunError::Invalid("submission")))?;
    let request_hash = hex::encode(Sha256::digest(bytes));
    let submission = ActionIntentInput {
        tenant_id: input.tenant_id,
        project_id: input.project_id,
        thread_id: input.thread_id,
        brief_id: input.brief_id,
        objective: input.objective,
        repo: repo.repo.clone(),
        kind: "run".into(),
        source_finding_id: String::new(),
        policy_id: String::new(),
    };
    let (status, Json(response)) =
        execute_submission(api, &request_id, &request_hash, submission).await?;
    Ok((
        status,
        Json(json!({"schema_version":1,"idempotency_key":key,"run":response})),
    ))
}

async fn action_intent(
    State(api): State<RunApi>,
    Path(intent_id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<ActionIntentInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if !valid_intent_id(&intent_id)
        || intent_id.starts_with("user:")
        || !valid_intent_id(&input.tenant_id)
        || !valid_intent_id(&input.project_id)
        || !valid_intent_id(&input.thread_id)
        || !valid_intent_id(&input.brief_id)
        || !valid_intent_id(&input.source_finding_id)
        || !valid_intent_id(&input.policy_id)
        || !matches!(input.kind.as_str(), "brief" | "run")
        || input.objective.trim().is_empty()
        || input.objective.len() > 8192
        || !valid_repo_path(&input.repo)
    {
        return Err(ApiError::Run(RunError::Invalid("action intent")));
    }
    let bearer = headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .ok_or(ApiError::Auth(AuthError::Unauthenticated))?;
    let authorized = api.signals_tokens.iter().any(|entry| {
        entry.tenant_id == input.tenant_id
            && entry.project_id == input.project_id
            && entry.token.len() >= 32
            && entry.token.as_bytes().ct_eq(bearer.as_bytes()).into()
    });
    if !authorized {
        return Err(ApiError::Auth(AuthError::Forbidden));
    }
    let policy = api.action_policies.iter().any(|p| {
        p.tenant_id == input.tenant_id
            && p.project_id == input.project_id
            && p.policy_id == input.policy_id
            && p.kind == input.kind
            && p.repo == input.repo
    });
    if !policy {
        return Err(ApiError::Auth(AuthError::Forbidden));
    }
    let bytes = serde_json::to_vec(&input)
        .map_err(|_| ApiError::Run(RunError::Invalid("action intent")))?;
    let request_hash = hex::encode(Sha256::digest(&bytes));
    execute_submission(&api, &intent_id, &request_hash, input).await
}

async fn execute_submission(
    api: &RunApi,
    intent_id: &str,
    request_hash: &str,
    input: ActionIntentInput,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let horde = api.horde.as_ref().ok_or(ApiError::PromotionUnavailable)?;
    let state = api
        .store
        .begin_action_intent(&input.tenant_id, &input.project_id, intent_id, request_hash)
        .await?;
    let run_id = match state.run_id {
        Some(id) => id,
        None => {
            let submit = horde
                .submit(
                    &input.project_id,
                    &input.objective,
                    &input.repo,
                    intent_id,
                    &input.thread_id,
                    &input.brief_id,
                )
                .await?;
            let id = submit
                .get("id")
                .and_then(Value::as_str)
                .ok_or(ApiError::Mismatch)?
                .to_string();
            // Store the Horde task ID before asking for its lazily created branch.
            // A lost response or a missing head must retry the same task.
            api.store
                .complete_action_intent(
                    &input.tenant_id,
                    &input.project_id,
                    intent_id,
                    request_hash,
                    &id,
                )
                .await?;
            id
        }
    };
    let scope = RunScope {
        tenant_id: input.tenant_id.clone(),
        project_id: input.project_id.clone(),
        run_id: run_id.clone(),
    };
    match api.store.get(&scope).await {
        Ok(run) => {
            return Ok((
                StatusCode::OK,
                Json(
                    json!({"intent_id":intent_id,"run_id":run_id,"thread_id":run.thread_id,
                    "brief_id":run.brief_id,"branch_ref":run.branch_ref,"state":"submitted"}),
                ),
            ));
        }
        Err(RunError::NotFound) => {}
        Err(error) => return Err(ApiError::Run(error)),
    }
    let summary = horde.summary(&input.project_id, &run_id).await?;
    let run = summary.get("run").ok_or(ApiError::Mismatch)?;
    let matches = [
        ("tenant_id", input.tenant_id.as_str()),
        ("project_id", input.project_id.as_str()),
        ("thread_id", input.thread_id.as_str()),
        ("brief_id", input.brief_id.as_str()),
        ("run_id", run_id.as_str()),
    ]
    .iter()
    .all(|(field, expected)| run.get(*field).and_then(Value::as_str) == Some(*expected));
    if !matches {
        return Err(ApiError::Mismatch);
    }
    let branch_ref = run
        .get("branch_ref")
        .and_then(Value::as_str)
        .ok_or(ApiError::Mismatch)?;
    let commit_sha = run
        .get("head_commit_sha")
        .and_then(Value::as_str)
        .or_else(|| run.get("commit_sha").and_then(Value::as_str));
    let Some(commit_sha) = commit_sha else {
        return Ok((
            StatusCode::ACCEPTED,
            Json(
                json!({"intent_id":intent_id,"run_id":run_id,"thread_id":input.thread_id,
                "brief_id":input.brief_id,"branch_ref":branch_ref,"state":"initializing",
                "task_status":summary.get("status")}),
            ),
        ));
    };
    api.store
        .create(&CreateRun {
            tenant_id: input.tenant_id,
            project_id: input.project_id,
            run_id: run_id.clone(),
            thread_id: input.thread_id,
            brief_id: input.brief_id,
            branch_ref: branch_ref.to_string(),
            commit_sha: commit_sha.to_string(),
            idempotency_key: format!("intent:{intent_id}"),
        })
        .await?;
    let run = api.store.get(&scope).await?;
    Ok((
        StatusCode::OK,
        Json(
            json!({"intent_id":intent_id,"run_id":run_id,"thread_id":run.thread_id,
            "brief_id":run.brief_id,"branch_ref":run.branch_ref,"state":"submitted"}),
        ),
    ))
}

fn valid_intent_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

fn valid_repo_path(value: &str) -> bool {
    value.len() <= 1024
        && FsPath::new(value).is_absolute()
        && !value.contains('\0')
        && !FsPath::new(value)
            .components()
            .any(|part| matches!(part, Component::ParentDir))
}

fn acceptance_matches_run(
    run: &Run,
    acceptance: &crate::store::AcceptanceRecord,
    idempotency_key: &str,
) -> bool {
    (run.state == "open"
        || (run.state == "released" && run.release_id.as_deref() == Some(idempotency_key)))
        && run.commit_sha == acceptance.commit_sha
        && run.validated_sha.as_deref() == Some(acceptance.commit_sha.as_str())
        && run.validation_id.as_deref() == Some(acceptance.validation_id.as_str())
        && run.preview.as_ref().is_some_and(|p| {
            !p.stale
                && p.preview_id == acceptance.preview_id
                && p.commit_sha == acceptance.commit_sha
                && p.artifact_digest == acceptance.artifact_digest
        })
        && run.preview_error.is_none()
        && run.feedback.iter().all(|f| f.delivery_state == "delivered")
}

pub(crate) fn release_identity_matches(
    run: &Run,
    acceptance: &crate::store::AcceptanceRecord,
    idempotency_key: &str,
    response: &Value,
) -> bool {
    [
        ("tenant_id", run.tenant_id.as_str()),
        ("project_id", run.project_id.as_str()),
        ("thread_id", run.thread_id.as_str()),
        ("brief_id", run.brief_id.as_str()),
        ("run_id", run.run_id.as_str()),
        ("branch_ref", run.branch_ref.as_str()),
        ("commit_sha", acceptance.commit_sha.as_str()),
        ("validation_id", acceptance.validation_id.as_str()),
        ("preview_id", acceptance.preview_id.as_str()),
        ("artifact_digest", acceptance.artifact_digest.as_str()),
        ("actor_id", acceptance.actor_id.as_str()),
        ("idempotency_key", idempotency_key),
    ]
    .iter()
    .all(|(field, expected)| response.get(*field).and_then(Value::as_str) == Some(*expected))
}

pub(crate) async fn close_if_succeeded(
    api: &RunApi,
    scope: &RunScope,
    run: &Run,
    acceptance: &crate::store::AcceptanceRecord,
    idempotency_key: &str,
    response: &Value,
) -> Result<(), ApiError> {
    if matches!(
        response.get("state").and_then(Value::as_str),
        Some("failed" | "held")
    ) && release_identity_matches(run, acceptance, idempotency_key, response)
    {
        api.store.clear_promotion(scope, idempotency_key).await?;
    }
    if response.get("state").and_then(Value::as_str) != Some("succeeded") {
        return Ok(());
    }
    if !release_identity_matches(run, acceptance, idempotency_key, response) {
        return Err(ApiError::Mismatch);
    }
    api.store
        .close_released_with_association(
            scope,
            &ReleaseClosure {
                tenant_id: run.tenant_id.clone(),
                project_id: run.project_id.clone(),
                release_id: idempotency_key.to_string(),
                idempotency_key: idempotency_key.to_string(),
                commit_sha: acceptance.commit_sha.clone(),
                artifact_digest: acceptance.artifact_digest.clone(),
            },
            Some(json!({"built_commit_sha": acceptance.commit_sha, "artifact_digest":acceptance.artifact_digest,
                "validated_tree_sha":response.get("validated_tree_sha"), "expected_main_head":response.get("expected_main_head"),
                "merge_commit_sha":response.get("merge_commit_sha"),"release_id":idempotency_key,"actor_id":acceptance.actor_id,"validation_id":acceptance.validation_id,"preview_id":acceptance.preview_id})),
        )
        .await?;
    api.store.clear_promotion(scope, idempotency_key).await?;
    Ok(())
}

#[cfg(test)]
mod error_contract_tests {
    use super::*;
    use http_body_util::BodyExt;

    #[tokio::test]
    async fn releases_failures_never_authorize_automatic_mutation_retry() {
        for error in [
            ReconcileError::ReleasesRejected,
            ReconcileError::ReleasesUnavailable,
            ReconcileError::ReleasesInvalidResponse,
        ] {
            let response = ApiError::Releases(error).into_response();
            assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["schema_version"], 1);
            assert_eq!(body["error"]["retryable"], false);
        }
    }
}
