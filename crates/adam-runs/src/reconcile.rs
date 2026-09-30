//! Reconcile Horde's signed, current Run checkpoint into a Releases preview and Adam's Run view.
//!
//! The private Horde bridge supplies the current head and checkpoint. Releases verifies the
//! checkpoint signature and builds the preview. Adam stores only a Releases response that matches
//! the exact Run, validation, commit, preview ID, and immutable artifact digest.

use std::{sync::Arc, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::Mutex;

use crate::{
    horde::{HordeClient, HordeError},
    store::{
        HeadUpdate, PreviewFailure, PreviewInput, Run, RunError, RunScope, RunStore,
        ValidationInput,
    },
};

const PAGE_SIZE: i64 = 100;

#[derive(Debug, Error)]
pub enum ReconcileError {
    #[error("invalid Releases URL or token")]
    InvalidReleasesConfig,
    #[error("Releases is unavailable")]
    ReleasesUnavailable,
    #[error("Releases rejected the request")]
    ReleasesRejected,
    #[error("Releases returned an invalid response")]
    ReleasesInvalidResponse,
    #[error("Horde summary has no matching current signed checkpoint")]
    InvalidCheckpoint,
    #[error(transparent)]
    Horde(#[from] HordeError),
    #[error(transparent)]
    Store(#[from] RunError),
}

impl ReconcileError {
    fn preview_reason(&self) -> &'static str {
        match self {
            Self::ReleasesUnavailable => "preview service unavailable",
            Self::ReleasesRejected => "preview request rejected",
            Self::ReleasesInvalidResponse => "preview response invalid",
            _ => "preview reconciliation failed",
        }
    }
}

#[derive(Clone)]
pub struct ReleasesClient {
    local_transport: bool,
    base: url::Url,
    token: String,
    client: reqwest::Client,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PreviewResponse {
    pub preview_id: String,
    pub tenant_id: String,
    pub project_id: String,
    pub thread_id: String,
    pub brief_id: String,
    pub run_id: String,
    pub branch_ref: String,
    pub commit_sha: String,
    pub validation_id: String,
    pub artifact_digest: Option<String>,
    pub url: Option<String>,
    pub state: String,
}

impl ReleasesClient {
    pub fn new(base_url: String, token: String) -> Result<Self, ReconcileError> {
        Self::new_with_local_transport(base_url, token, false)
    }

    pub fn new_with_local_transport(
        base_url: String,
        token: String,
        local: bool,
    ) -> Result<Self, ReconcileError> {
        let base = url::Url::parse(&base_url).map_err(|_| ReconcileError::InvalidReleasesConfig)?;
        let private_http = base.scheme() == "http"
            && base.host_str().is_some_and(|host| {
                matches!(host, "localhost" | "127.0.0.1" | "::1" | "[::1]")
                    || cluster_service_host(host)
                    || (local && host == "release")
            });
        if (base.scheme() != "https" && !private_http)
            || base.host_str().is_none()
            || base.username() != ""
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
            || base.path() != "/"
            || token.len() < 32
        {
            return Err(ReconcileError::InvalidReleasesConfig);
        }
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30 * 60))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| ReconcileError::InvalidReleasesConfig)?;
        Ok(Self {
            local_transport: local,
            base,
            token,
            client,
        })
    }

    async fn post(&self, path: &str, body: Value) -> Result<Value, ReconcileError> {
        let url = self
            .base
            .join(path)
            .map_err(|_| ReconcileError::InvalidReleasesConfig)?;
        let response = self
            .client
            .post(url)
            .bearer_auth(&self.token)
            .json(&body)
            .send()
            .await
            .map_err(|_| ReconcileError::ReleasesUnavailable)?;
        if !response.status().is_success() {
            return Err(
                if response.status().is_server_error()
                    || response.status() == StatusCode::TOO_MANY_REQUESTS
                {
                    ReconcileError::ReleasesUnavailable
                } else {
                    ReconcileError::ReleasesRejected
                },
            );
        }
        response
            .json()
            .await
            .map_err(|_| ReconcileError::ReleasesInvalidResponse)
    }

    /// Read imported GitHub contributions, or retry publication without promotion.
    pub async fn synchronization(
        &self,
        tenant_id: &str,
        project_id: &str,
        retry_release_id: Option<&str>,
    ) -> Result<Value, ReconcileError> {
        if !valid_scope_id(tenant_id)
            || !valid_scope_id(project_id)
            || retry_release_id.is_some_and(|id| !valid_scope_id(id))
        {
            return Err(ReconcileError::InvalidReleasesConfig);
        }
        let mut url = self.base.clone();
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| ReconcileError::InvalidReleasesConfig)?;
            segments.extend(["v1", "sync"]);
            if let Some(id) = retry_release_id {
                segments.extend([id, "retry"]);
            }
        }
        url.query_pairs_mut()
            .append_pair("tenant_id", tenant_id)
            .append_pair("project_id", project_id);
        let request = if retry_release_id.is_some() {
            self.client.post(url)
        } else {
            self.client.get(url)
        };
        let response = request
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|_| ReconcileError::ReleasesUnavailable)?;
        if !response.status().is_success() {
            return Err(
                if response.status().is_server_error()
                    || response.status() == StatusCode::TOO_MANY_REQUESTS
                {
                    ReconcileError::ReleasesUnavailable
                } else {
                    ReconcileError::ReleasesRejected
                },
            );
        }
        let value: Value = response
            .json()
            .await
            .map_err(|_| ReconcileError::ReleasesInvalidResponse)?;
        if value["tenant_id"].as_str() != Some(tenant_id)
            || value["project_id"].as_str() != Some(project_id)
        {
            return Err(ReconcileError::ReleasesInvalidResponse);
        }
        Ok(value)
    }

    pub async fn preview(
        &self,
        payload_b64: &str,
        signature_hex: &str,
    ) -> Result<PreviewResponse, ReconcileError> {
        let response = self
            .post(
                "v1/previews",
                json!({
                    "checkpoint_payload_b64": payload_b64,
                    "checkpoint_signature_hex": signature_hex,
                }),
            )
            .await?;
        serde_json::from_value(response).map_err(|_| ReconcileError::ReleasesInvalidResponse)
    }

    /// Send Adam's signed acceptance and promotion request to Releases.
    pub async fn promote(&self, body: Value) -> Result<Value, ReconcileError> {
        self.post("v1/releases", body).await
    }

    /// Inspect an earlier promotion before retrying any uncertain remote write.
    pub async fn get_release(
        &self,
        tenant_id: &str,
        project_id: &str,
        idempotency_key: &str,
    ) -> Result<Option<Value>, ReconcileError> {
        if !valid_scope_id(tenant_id)
            || !valid_scope_id(project_id)
            || idempotency_key.is_empty()
            || idempotency_key.len() > 128
            || !idempotency_key.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':')
            })
        {
            return Err(ReconcileError::InvalidReleasesConfig);
        }
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|_| ReconcileError::InvalidReleasesConfig)?
            .extend(["v1", "releases", idempotency_key]);
        url.query_pairs_mut()
            .append_pair("tenant_id", tenant_id)
            .append_pair("project_id", project_id);
        let response = self
            .client
            .get(url)
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|_| ReconcileError::ReleasesUnavailable)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(
                if response.status().is_server_error()
                    || response.status() == StatusCode::TOO_MANY_REQUESTS
                {
                    ReconcileError::ReleasesUnavailable
                } else {
                    ReconcileError::ReleasesRejected
                },
            );
        }
        response
            .json()
            .await
            .map(Some)
            .map_err(|_| ReconcileError::ReleasesInvalidResponse)
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct ReconcileReport {
    pub scanned: usize,
    pub ready: usize,
    pub failed: usize,
    pub skipped: usize,
}

pub struct PreviewReconciler {
    store: Arc<RunStore>,
    horde: Arc<HordeClient>,
    releases: Arc<ReleasesClient>,
    cursor: Mutex<i64>,
}

impl PreviewReconciler {
    pub fn new(
        store: Arc<RunStore>,
        horde: Arc<HordeClient>,
        releases: Arc<ReleasesClient>,
    ) -> Self {
        Self {
            store,
            horde,
            releases,
            cursor: Mutex::new(0),
        }
    }

    /// Inspect at most one page. Errors in one Run are counted; every later cycle retries it.
    pub async fn reconcile_once(&self) -> Result<ReconcileReport, ReconcileError> {
        let mut cursor = self.cursor.lock().await;
        let (runs, next) = self.store.open_runs_page(PAGE_SIZE, *cursor).await?;
        *cursor = next.unwrap_or(0);
        drop(cursor);
        let mut report = ReconcileReport::default();
        for run in runs {
            report.scanned += 1;
            match self.reconcile_run(run).await {
                Ok(ReconcileOutcome::Ready) => report.ready += 1,
                Ok(ReconcileOutcome::Skipped) => report.skipped += 1,
                Err(error) => {
                    report.failed += 1;
                    tracing::warn!(reason = %error, "preview reconciliation remains pending");
                }
            }
        }
        Ok(report)
    }

    async fn reconcile_run(&self, mut run: Run) -> Result<ReconcileOutcome, ReconcileError> {
        let summary = self.horde.summary(&run.project_id, &run.run_id).await?;
        let head = summary_head(&summary, &run)?;
        let scope = RunScope {
            tenant_id: run.tenant_id.clone(),
            project_id: run.project_id.clone(),
            run_id: run.run_id.clone(),
        };
        if run.commit_sha != head {
            let prior = run.commit_sha.clone();
            run = self
                .store
                .advance_head(
                    &scope,
                    &HeadUpdate {
                        tenant_id: run.tenant_id.clone(),
                        project_id: run.project_id.clone(),
                        expected_sha: prior.clone(),
                        commit_sha: head.clone(),
                        idempotency_key: keyed("reconcile-head", &[&run.run_id, &prior, &head]),
                    },
                )
                .await?;
        }
        let Some(checkpoint) = SignedCheckpoint::from_summary(&summary, &run)? else {
            return Ok(ReconcileOutcome::Skipped);
        };
        if run.validated_sha.as_deref() != Some(checkpoint.commit_sha.as_str())
            || run.validation_id.as_deref() != Some(checkpoint.validation_id.as_str())
        {
            run = self
                .store
                .set_validation(
                    &scope,
                    &ValidationInput {
                        tenant_id: run.tenant_id.clone(),
                        project_id: run.project_id.clone(),
                        idempotency_key: keyed("reconcile-validation", &[&checkpoint.preview_id]),
                        commit_sha: checkpoint.commit_sha.clone(),
                        validation_id: checkpoint.validation_id.clone(),
                    },
                )
                .await?;
        }
        if run.preview.as_ref().is_some_and(|preview| {
            !preview.stale
                && preview.preview_id == checkpoint.preview_id
                && preview.commit_sha == checkpoint.commit_sha
        }) && run.preview_error.is_none()
        {
            return Ok(ReconcileOutcome::Skipped);
        }

        let response = match self
            .releases
            .preview(&checkpoint.payload_b64, &checkpoint.signature_hex)
            .await
        {
            Ok(response) => response,
            Err(error) => {
                self.record_failure(&scope, &checkpoint, error.preview_reason())
                    .await?;
                return Err(error);
            }
        };
        if !response.matches_checkpoint(&run, &checkpoint) {
            self.record_failure(&scope, &checkpoint, "preview response invalid")
                .await?;
            return Err(ReconcileError::ReleasesInvalidResponse);
        }
        match response.state.as_str() {
            "ready" => {}
            "pending" | "built" | "deploying" => return Ok(ReconcileOutcome::Skipped),
            "held" | "retryable_failure" => {
                self.record_failure(&scope, &checkpoint, "preview not ready")
                    .await?;
                return Ok(ReconcileOutcome::Skipped);
            }
            _ => {
                self.record_failure(&scope, &checkpoint, "preview response invalid")
                    .await?;
                return Err(ReconcileError::ReleasesInvalidResponse);
            }
        }
        let (Some(digest), Some(url)) = (response.artifact_digest, response.url) else {
            self.record_failure(&scope, &checkpoint, "preview response invalid")
                .await?;
            return Err(ReconcileError::ReleasesInvalidResponse);
        };
        if !valid_digest(&digest)
            || !(valid_https_url(&url)
                || (self.releases.local_transport
                    && url::Url::parse(&url).is_ok_and(|u| {
                        u.scheme() == "http"
                            && matches!(u.host_str(), Some("127.0.0.1" | "localhost"))
                            && u.username().is_empty()
                            && u.password().is_none()
                    })))
        {
            self.record_failure(&scope, &checkpoint, "preview response invalid")
                .await?;
            return Err(ReconcileError::ReleasesInvalidResponse);
        }
        self.store
            .set_preview(
                &scope,
                &PreviewInput {
                    tenant_id: run.tenant_id,
                    project_id: run.project_id,
                    idempotency_key: keyed("reconcile-ready", &[&checkpoint.preview_id]),
                    commit_sha: checkpoint.commit_sha,
                    preview_id: checkpoint.preview_id,
                    artifact_digest: digest,
                    url,
                },
            )
            .await?;
        Ok(ReconcileOutcome::Ready)
    }

    async fn record_failure(
        &self,
        scope: &RunScope,
        checkpoint: &SignedCheckpoint,
        reason: &'static str,
    ) -> Result<(), ReconcileError> {
        self.store
            .fail_preview(
                scope,
                &PreviewFailure {
                    tenant_id: scope.tenant_id.clone(),
                    project_id: scope.project_id.clone(),
                    idempotency_key: keyed("reconcile-failed", &[&checkpoint.preview_id, reason]),
                    commit_sha: checkpoint.commit_sha.clone(),
                    error: reason.into(),
                },
            )
            .await?;
        Ok(())
    }
}

enum ReconcileOutcome {
    Ready,
    Skipped,
}

fn summary_head(summary: &Value, run: &Run) -> Result<String, ReconcileError> {
    let summary_run = &summary["run"];
    if summary_run["tenant_id"] != run.tenant_id
        || summary_run["project_id"] != run.project_id
        || summary_run["thread_id"] != run.thread_id
        || summary_run["brief_id"] != run.brief_id
        || summary_run["run_id"] != run.run_id
        || summary_run["branch_ref"] != run.branch_ref
    {
        return Err(ReconcileError::InvalidCheckpoint);
    }
    let head = summary_run["head_commit_sha"]
        .as_str()
        .or_else(|| summary_run["head_sha"].as_str())
        .ok_or(ReconcileError::InvalidCheckpoint)?;
    if !valid_sha(head)
        || ["head_commit_sha", "head_sha", "commit_sha"]
            .iter()
            .any(|field| {
                !summary_run[*field].is_null() && summary_run[*field].as_str() != Some(head)
            })
    {
        return Err(ReconcileError::InvalidCheckpoint);
    }
    Ok(head.into())
}

#[derive(Deserialize)]
struct CheckpointPayload {
    tenant_id: String,
    project_id: String,
    thread_id: String,
    brief_id: String,
    run_id: String,
    branch_ref: String,
    commit_sha: String,
    validation_id: String,
    passed_checks: Vec<Vec<String>>,
}

struct SignedCheckpoint {
    commit_sha: String,
    validation_id: String,
    preview_id: String,
    payload_b64: String,
    signature_hex: String,
}

impl SignedCheckpoint {
    fn from_summary(summary: &Value, run: &Run) -> Result<Option<Self>, ReconcileError> {
        let summary_run = &summary["run"];
        if ![
            "tenant_id",
            "project_id",
            "thread_id",
            "brief_id",
            "run_id",
            "branch_ref",
        ]
        .iter()
        .all(|field| summary_run[*field].as_str().is_some())
        {
            return Err(ReconcileError::InvalidCheckpoint);
        }
        if summary_run["tenant_id"] != run.tenant_id
            || summary_run["project_id"] != run.project_id
            || summary_run["thread_id"] != run.thread_id
            || summary_run["brief_id"] != run.brief_id
            || summary_run["run_id"] != run.run_id
            || summary_run["branch_ref"] != run.branch_ref
        {
            return Err(ReconcileError::InvalidCheckpoint);
        }
        let checkpoint = &summary_run["checkpoint"];
        if checkpoint.is_null() || checkpoint["current"] != true {
            return Ok(None);
        }
        let attestation = &checkpoint["attestation"];
        if attestation["algorithm"] != "hmac-sha256" {
            return Err(ReconcileError::InvalidCheckpoint);
        }
        let payload_b64 = attestation["payload_b64"]
            .as_str()
            .ok_or(ReconcileError::InvalidCheckpoint)?;
        let signature_hex = attestation["signature_hex"]
            .as_str()
            .ok_or(ReconcileError::InvalidCheckpoint)?;
        if signature_hex.len() != 64 || !signature_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ReconcileError::InvalidCheckpoint);
        }
        let payload = STANDARD
            .decode(payload_b64)
            .map_err(|_| ReconcileError::InvalidCheckpoint)?;
        let payload: CheckpointPayload =
            serde_json::from_slice(&payload).map_err(|_| ReconcileError::InvalidCheckpoint)?;
        if payload.tenant_id != run.tenant_id
            || payload.project_id != run.project_id
            || payload.thread_id != run.thread_id
            || payload.brief_id != run.brief_id
            || payload.run_id != run.run_id
            || payload.branch_ref != run.branch_ref
            || payload.commit_sha != run.commit_sha
            || payload.commit_sha != checkpoint["commit_sha"]
            || payload.validation_id != checkpoint["validation_id"]
            || payload.validation_id.is_empty()
            || payload.passed_checks.is_empty()
            || !valid_sha(&payload.commit_sha)
        {
            return Err(ReconcileError::InvalidCheckpoint);
        }
        let preview_id = preview_id_for(&payload);
        Ok(Some(Self {
            commit_sha: payload.commit_sha,
            validation_id: payload.validation_id,
            preview_id,
            payload_b64: payload_b64.into(),
            signature_hex: signature_hex.into(),
        }))
    }
}

impl PreviewResponse {
    fn matches_checkpoint(&self, run: &Run, checkpoint: &SignedCheckpoint) -> bool {
        self.preview_id == checkpoint.preview_id
            && self.tenant_id == run.tenant_id
            && self.project_id == run.project_id
            && self.thread_id == run.thread_id
            && self.brief_id == run.brief_id
            && self.run_id == run.run_id
            && self.branch_ref == run.branch_ref
            && self.commit_sha == checkpoint.commit_sha
            && self.validation_id == checkpoint.validation_id
    }
}

fn preview_id_for(payload: &CheckpointPayload) -> String {
    let mut hash = Sha256::new();
    for value in [
        &payload.tenant_id,
        &payload.project_id,
        &payload.run_id,
        &payload.commit_sha,
    ] {
        hash.update(value.as_bytes());
        hash.update([0]);
    }
    hash.update(payload.validation_id.as_bytes());
    hex::encode(hash.finalize())
}

fn keyed(prefix: &str, parts: &[&str]) -> String {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    format!("{prefix}-{}", hex::encode(hash.finalize()))
}

fn valid_sha(sha: &str) -> bool {
    matches!(sha.len(), 40 | 64) && sha.bytes().all(|b| b.is_ascii_hexdigit())
}

fn valid_digest(digest: &str) -> bool {
    let Some((image, hash)) = digest.rsplit_once("@sha256:") else {
        return false;
    };
    let Some((registry, repository)) = image.split_once('/') else {
        return false;
    };
    image.len() <= 512
        && !registry.is_empty()
        && !repository.is_empty()
        && (registry.contains('.') || registry.contains(':') || registry == "localhost")
        && image
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'/' | b':'))
        && !image.contains("..")
        && !image.contains("//")
        && hash.len() == 64
        && hash.bytes().all(|b| b.is_ascii_hexdigit())
}

fn valid_scope_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':'))
}

fn valid_https_url(value: &str) -> bool {
    url::Url::parse(value).is_ok_and(|url| {
        url.scheme() == "https"
            && url.host_str().is_some()
            && url.username() == ""
            && url.password().is_none()
    })
}

fn cluster_service_host(host: &str) -> bool {
    let labels: Vec<&str> = host.split('.').collect();
    let service_labels = match labels.as_slice() {
        [service, namespace, "svc"] => Some([*service, *namespace]),
        [service, namespace, "svc", "cluster", "local"] => Some([*service, *namespace]),
        _ => None,
    };
    service_labels.is_some_and(|pair| {
        pair.iter().all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label
                    .bytes()
                    .next()
                    .is_some_and(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
                && label
                    .bytes()
                    .last()
                    .is_some_and(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        })
    })
}

#[cfg(test)]
mod tests {
    use super::valid_digest;

    #[test]
    fn immutable_oci_reference_requires_registry_repository_and_hash() {
        let hash = "d".repeat(64);
        assert!(valid_digest(&format!(
            "us-docker.pkg.dev/tenant/preview@sha256:{hash}"
        )));
        for invalid in [
            format!("sha256:{hash}"),
            format!("preview@sha256:{hash}"),
            format!("us-docker.pkg.dev//preview@sha256:{hash}"),
            format!(
                "us-docker.pkg.dev/tenant/preview:latest@sha256:{}",
                "d".repeat(63)
            ),
        ] {
            assert!(!valid_digest(&invalid), "accepted {invalid}");
        }
    }
}
