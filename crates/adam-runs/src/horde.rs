use std::collections::HashMap;
use std::time::Duration;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::store::{Feedback, Run, RunScope, RunStore};

#[derive(Debug, Error)]
pub enum HordeError {
    #[error("invalid Horde bridge URL")]
    InvalidUrl,
    #[error("no Horde bridge grant for project")]
    MissingGrant,
    #[error("Horde bridge unavailable")]
    Unavailable,
    #[error("Horde operation outcome is unknown; reconcile with the same request ID")]
    OutcomeUnknown,
    #[error("Horde rejected the operation")]
    Rejected,
}

/// Calls the private, project-token-bound adapter in the same Horde pod.
/// The bridge binds the project again at the Horde CLI/daemon boundary.
#[derive(Clone)]
pub struct HordeClient {
    base: url::Url,
    tokens: HashMap<String, String>,
    client: reqwest::Client,
}

impl HordeClient {
    pub fn new(base: &str, tokens: HashMap<String, String>) -> Result<Self, HordeError> {
        Self::new_with_local_transport(base, tokens, false)
    }

    pub fn new_with_local_transport(
        base: &str,
        tokens: HashMap<String, String>,
        local: bool,
    ) -> Result<Self, HordeError> {
        let base = url::Url::parse(base).map_err(|_| HordeError::InvalidUrl)?;
        let private_http = base.scheme() == "http"
            && base.host_str().is_some_and(|host| {
                matches!(host, "localhost" | "127.0.0.1" | "::1" | "[::1")
                    || kubernetes_service_host(host)
                    || (local && host == "deliver-bridge")
            });
        if (base.scheme() != "https" && !private_http)
            || base.host_str().is_none()
            || base.username() != ""
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
            || base.path() != "/"
        {
            return Err(HordeError::InvalidUrl);
        }
        if tokens
            .iter()
            .any(|(project, token)| project.is_empty() || token.is_empty())
        {
            return Err(HordeError::MissingGrant);
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| HordeError::Unavailable)?;
        Ok(Self {
            base,
            tokens,
            client,
        })
    }

    async fn call(&self, project_id: &str, method: &str, args: Value) -> Result<Value, HordeError> {
        let token = self
            .tokens
            .get(project_id)
            .ok_or(HordeError::MissingGrant)?;
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|_| HordeError::InvalidUrl)?
            .pop_if_empty()
            .extend(["v1", "projects", project_id, "operations", method]);
        let response = self
            .client
            .post(url)
            .bearer_auth(token)
            .json(&args)
            .send()
            .await
            .map_err(|_| {
                if method == "submit_task" {
                    HordeError::OutcomeUnknown
                } else {
                    HordeError::Unavailable
                }
            })?;
        if !response.status().is_success() {
            let body: Value = response.json().await.unwrap_or(Value::Null);
            if body.pointer("/error/code").and_then(Value::as_str) == Some("outcome_unknown") {
                return Err(HordeError::OutcomeUnknown);
            }
            return Err(HordeError::Rejected);
        }
        response.json().await.map_err(|_| {
            if method == "submit_task" {
                HordeError::OutcomeUnknown
            } else {
                HordeError::Unavailable
            }
        })
    }

    pub async fn submit(
        &self,
        project_id: &str,
        objective: &str,
        repo: &str,
        request_id: &str,
        thread_id: &str,
        brief_id: &str,
    ) -> Result<Value, HordeError> {
        self.call(
            project_id,
            "submit_task",
            json!({
                "objective": objective, "repo": repo, "request_id": request_id,
                "thread_id": thread_id, "brief_id": brief_id,
            }),
        )
        .await
    }

    pub async fn summary(&self, project_id: &str, run_id: &str) -> Result<Value, HordeError> {
        self.call(project_id, "summary", json!({"task": run_id}))
            .await
    }

    pub async fn main_head(&self, project_id: &str, run_id: &str) -> Result<Value, HordeError> {
        self.call(project_id, "run_main_head", json!({"task": run_id}))
            .await
    }

    pub async fn steer_feedback(
        &self,
        store: &RunStore,
        run: &Run,
        feedback: &Feedback,
    ) -> Result<Value, HordeError> {
        let scope = RunScope {
            tenant_id: run.tenant_id.clone(),
            project_id: run.project_id.clone(),
            run_id: run.run_id.clone(),
        };
        let worker = match store
            .feedback_target(&scope, &feedback.feedback_id)
            .await
            .map_err(|_| HordeError::Unavailable)?
        {
            Some(bound) => bound,
            None => {
                let inspected = self
                    .call(&run.project_id, "inspect", json!({"task": run.run_id}))
                    .await?;
                let selected =
                    select_feedback_worker(&inspected, &run.run_id).ok_or(HordeError::Rejected)?;
                store
                    .bind_feedback_target(&scope, &feedback.feedback_id, &selected)
                    .await
                    .map_err(|_| HordeError::Unavailable)?
            }
        };
        let mut hasher = Sha256::new();
        for part in [
            &run.tenant_id,
            &run.project_id,
            &run.run_id,
            &feedback.feedback_id,
        ] {
            hasher.update((part.len() as u64).to_be_bytes());
            hasher.update(part.as_bytes());
        }
        let message_id = format!("adam-feedback:{}", hex::encode(hasher.finalize()));
        self.call(
            &run.project_id,
            "steer",
            json!({
                "task": run.run_id, "id": message_id, "body": feedback.body,
                "worker": worker, "actionable": true,
                "refs": {
                    "tenant_id": run.tenant_id, "project_id": run.project_id,
                    "thread_id": run.thread_id, "brief_id": run.brief_id,
                    "run_id": run.run_id, "branch_ref": run.branch_ref,
                    "target_commit_sha": feedback.commit_sha, "feedback_id": feedback.feedback_id,
                    "actor_id": feedback.actor_id, "path": feedback.path, "line": feedback.line
                }
            }),
        )
        .await
    }
}

/// Select one runnable implementation worker from Horde's project-scoped inspection.
/// Feedback never fans out to planners, reviewers, or an uncertain recipient set.
pub fn select_feedback_worker(inspect: &Value, run_id: &str) -> Option<String> {
    if inspect.pointer("/task/id").and_then(Value::as_str) != Some(run_id)
        || !matches!(
            inspect.pointer("/task/status").and_then(Value::as_str),
            Some("running" | "succeeded")
        )
    {
        return None;
    }
    let steps = inspect.get("steps")?.as_array()?;
    let workers = inspect.get("workers")?.as_array()?;
    let attempts = inspect.get("attempts")?.as_array()?;
    let mut selected = None;
    for worker in workers {
        if worker.get("status").and_then(Value::as_str) != Some("idle") {
            continue;
        }
        let Some(worker_id) = worker.get("id").and_then(Value::as_str) else {
            continue;
        };
        let Some(step_id) = worker.get("step").and_then(Value::as_str) else {
            continue;
        };
        let Some(step) = steps
            .iter()
            .find(|step| step.get("id").and_then(Value::as_str) == Some(step_id))
        else {
            continue;
        };
        let Some(name) = step.get("name").and_then(Value::as_str) else {
            continue;
        };
        if name != "implement" && !name.starts_with("implement.followup-") {
            continue;
        }
        let kind = step
            .get("spec")
            .and_then(Value::as_str)
            .and_then(|spec| serde_json::from_str::<Value>(spec).ok())
            .and_then(|spec| spec.get("kind").and_then(Value::as_str).map(str::to_owned));
        if step.get("state").and_then(Value::as_str) != Some("succeeded")
            || kind.as_deref() != Some("agent")
        {
            continue;
        }
        if !attempts.iter().any(|attempt| {
            attempt.get("worker").and_then(Value::as_str) == Some(worker_id)
                && attempt.get("step").and_then(Value::as_str) == Some(step_id)
        }) {
            continue;
        }
        if selected.replace(worker_id.to_owned()).is_some() {
            return None;
        }
    }
    selected
}

fn kubernetes_service_host(host: &str) -> bool {
    let labels: Vec<&str> = host.split('.').collect();
    let service = match labels.as_slice() {
        [service, namespace, "svc"] | [service, namespace, "svc", "cluster", "local"] => {
            [*service, *namespace]
        }
        _ => return false,
    };
    service.iter().all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    })
}

/// Retries the durable feedback outbox. Horde's stable message ID makes replays safe
/// when a response is lost after the message was accepted.
pub async fn deliver_pending_forever(store: RunStore, client: HordeClient) {
    let mut interval = tokio::time::interval(Duration::from_secs(10));
    loop {
        interval.tick().await;
        match store.pending_feedback(100).await {
            Ok(pending) => {
                for (run, feedback) in pending {
                    match client.steer_feedback(&store, &run, &feedback).await {
                        Ok(_) => {
                            let scope = RunScope {
                                tenant_id: run.tenant_id,
                                project_id: run.project_id,
                                run_id: run.run_id,
                            };
                            if let Err(error) = store
                                .mark_feedback_delivered(&scope, &feedback.feedback_id)
                                .await
                            {
                                tracing::warn!(%error, "could not mark Horde feedback delivered");
                            }
                        }
                        Err(error) => {
                            tracing::warn!(%error, run_id = %run.run_id, "Horde feedback delivery pending")
                        }
                    }
                }
            }
            Err(error) => tracing::warn!(%error, "could not scan pending Horde feedback"),
        }
    }
}
