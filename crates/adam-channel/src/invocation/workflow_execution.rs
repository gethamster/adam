//! Durable agent invocation over workflow runs (`internal/invocation/workflow-execution.ts`).
//!
//! [`WorkflowAgentInvocationExecution`] starts one task-mode session per invocation through the
//! route's [`RouteSessionCreator`], binds it to the caller with the reserved
//! [`INVOCATION_OWNER_ATTRIBUTE`]/[`INVOCATION_TOKEN_ATTRIBUTE`] workflow attributes, and reads
//! it back by folding the last [`INVOCATION_EVENT_WINDOW_SIZE`] persisted chunks of the run's
//! stream. Terminal runs report the workflow's return value (or a sanitized failure); pending
//! input is re-keyed with batch-scoped ids so a delayed retry can never answer a later batch.
//!
//! eve reads the workflow world directly. adam's channel tier sits below the session tier, so
//! the run store is reached through the [`InvocationRuns`] seam the host installs.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use adam_protocol::input::{InputRequest, InputResponse};
use adam_protocol::message::{
    AssistantStepFinishReason, InputRequestedData, InputResolution, SessionFailedData,
    StreamEventBody,
};
use adam_protocol::ndjson::NdjsonDecoder;
use adam_protocol::{
    RunMode, SessionAuthContext, SessionCapabilities, StreamEvent, UserContent,
    normalize_persisted_message_stream_event,
};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, SecondsFormat, Utc};
use futures::StreamExt;
use futures::stream::BoxStream;
use serde_json::Value as JsonValue;

use super::prepare_invocation_metadata;
use crate::BoxError;
use crate::channel_address::ChannelAddressDeliveryOptions;
use crate::channel_operations::ChannelFrom;
use crate::delivery::{CancelTarget, DeliveryControlOptions};
use crate::invocation::agent_invocation::{
    AgentInvocation, AgentInvocationAuthorizationRequest, AgentInvocationError,
    AgentInvocationMutationResult, AgentInvocationState,
};
use crate::invocation::metadata::{
    INVOCATION_OWNER_ATTRIBUTE, INVOCATION_TOKEN_ATTRIBUTE, invocation_input_request_id,
    invocation_owner_key,
};
use crate::route_context::{RouteSessionCreator, RouteSessionInput};
use crate::runtime::RunInputMessage;
use crate::send_input::SendPayload;

/// How many trailing stored chunks a read folds (`INVOCATION_EVENT_WINDOW_SIZE`).
pub const INVOCATION_EVENT_WINDOW_SIZE: i64 = 64;

/// Suggested client poll interval for non-terminal states.
pub const INVOCATION_POLL_AFTER_MS: u64 = 1_000;

/// Workflow run status as the invocation store reports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvocationRunStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl InvocationRunStatus {
    /// `isTerminalRunStatus`.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

/// The workflow run fields an invocation reads (`world.runs.get` result).
#[derive(Clone, Debug, PartialEq)]
pub struct InvocationRun {
    pub run_id: String,
    pub status: InvocationRunStatus,
    pub attributes: BTreeMap<String, String>,
    pub created_at: DateTime<Utc>,
    pub expired_at: Option<DateTime<Utc>>,
}

/// Why a run lookup failed. `NotFound` and `Expired` mirror `WorkflowRunNotFoundError` and
/// `RunExpiredError`, which every invocation operation reports as "not found".
#[derive(Debug, thiserror::Error)]
pub enum InvocationRunError {
    #[error("Workflow run \"{0}\" not found")]
    NotFound(String),
    #[error("Workflow run \"{0}\" has expired")]
    Expired(String),
    #[error(transparent)]
    Other(BoxError),
}

/// A window over a run's persisted NDJSON event stream (`getRun(id).getReadable(...)`).
pub struct InvocationReadable {
    /// Zero-based index of the last persisted chunk, or `-1` for an empty stream.
    pub tail_index: i64,
    /// Raw NDJSON chunks from the requested start index. May stay open after the tail (a live
    /// stream); readers stop after the number of stored chunks the tail index promises.
    pub chunks: BoxStream<'static, Result<Bytes, BoxError>>,
}

/// The durable run store an invocation reads (eve's `getWorld()` / `getRun(id)`).
///
/// Implemented by the host over its workflow engine and installed on route args as
/// [`RouteInvocationRuns`](crate::route_context::RouteInvocationRuns).
#[async_trait]
pub trait InvocationRuns: Send + Sync {
    /// `world.runs.get(runId)`.
    async fn get(&self, run_id: &str) -> Result<InvocationRun, InvocationRunError>;

    /// Payload-free ownership metadata, including an expired run's retained tombstone when
    /// supported by the store. Ordinary invocation reads continue to use [`Self::get`].
    async fn metadata(&self, run_id: &str) -> Result<InvocationRun, InvocationRunError> {
        let mut run = self.get(run_id).await?;
        run.attributes.retain(|key, _| {
            key == INVOCATION_OWNER_ATTRIBUTE || key == super::metadata::SESSION_OWNER_ATTRIBUTE
        });
        Ok(run)
    }

    /// `getRun(runId).getReadable({ startIndex })` plus its `getTailIndex()`. A negative
    /// `start_index` is relative to the tail (`-3` = the last three chunks).
    async fn readable(
        &self,
        run_id: &str,
        start_index: i64,
    ) -> Result<InvocationReadable, BoxError>;

    /// `getRun(runId).returnValue`: the completed workflow's raw return value.
    async fn return_value(&self, run_id: &str) -> Result<JsonValue, BoxError>;

    /// `getRun(runId).cancel()`.
    async fn cancel(&self, run_id: &str) -> Result<(), InvocationRunError>;
}

/// Reads one environment variable (injected so tests can stub `VERCEL*`).
pub type InvocationEnvLookup = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

// The production default of the injected lookup: a route handler, never a workflow body.
#[allow(clippy::disallowed_methods)]
fn process_env() -> InvocationEnvLookup {
    Arc::new(|name| std::env::var(name).ok())
}

/// Constructor input for [`WorkflowAgentInvocationExecution`].
pub struct WorkflowAgentInvocationExecutionInput {
    pub create_session: Arc<RouteSessionCreator>,
    pub from: ChannelFrom,
    pub runs: Arc<dyn InvocationRuns>,
}

/// Durable agent invocations backed by workflow runs (`WorkflowAgentInvocationExecution`).
#[derive(Clone)]
pub struct WorkflowAgentInvocationExecution {
    create_session: Arc<RouteSessionCreator>,
    from: ChannelFrom,
    runs: Arc<dyn InvocationRuns>,
    env: InvocationEnvLookup,
}

impl std::fmt::Debug for WorkflowAgentInvocationExecution {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkflowAgentInvocationExecution")
            .finish_non_exhaustive()
    }
}

impl WorkflowAgentInvocationExecution {
    pub fn new(input: WorkflowAgentInvocationExecutionInput) -> Self {
        Self {
            create_session: input.create_session,
            from: input.from,
            runs: input.runs,
            env: process_env(),
        }
    }

    /// Overrides the environment lookup used for the Vercel deployment reference.
    pub fn with_env(mut self, env: InvocationEnvLookup) -> Self {
        self.env = env;
        self
    }

    /// Starts a new invocation (`create`).
    pub async fn create(
        &self,
        auth: Option<&SessionAuthContext>,
        message: UserContent,
        output_schema: Option<adam_protocol::JsonObject>,
    ) -> Result<AgentInvocation, BoxError> {
        self.create_with_key(auth, message, output_schema, None)
            .await
    }

    /// Starts or recovers one principal-scoped submission. A key may be retried unchanged
    /// after a lost response; reusing it with different arguments is a conflict.
    pub async fn create_with_key(
        &self,
        auth: Option<&SessionAuthContext>,
        message: UserContent,
        output_schema: Option<adam_protocol::JsonObject>,
        idempotency_key: Option<&str>,
    ) -> Result<AgentInvocation, BoxError> {
        let metadata =
            prepare_invocation_metadata(auth, &message, output_schema.as_ref(), idempotency_key)?;
        let handle = self
            .create_session
            .create(RouteSessionInput {
                auth: auth.cloned(),
                capabilities: Some(SessionCapabilities {
                    request_input: Some(true),
                }),
                continuation_token: Some(metadata.continuation_token.clone()),
                external_invocation: Some(metadata),
                input: RunInputMessage {
                    message: Some(message),
                    output_schema,
                    ..Default::default()
                },
                mode: RunMode::Task,
                ..Default::default()
            })
            .await?;

        if idempotency_key.is_some() {
            return self
                .read(auth, &handle.session_id)
                .await?
                .ok_or_else(|| "Invocation run was unavailable after durable creation.".into());
        }
        let Some(run) = self.read_invocation_run(&handle.session_id, auth).await? else {
            return Err("Invocation run was unavailable after durable creation.".into());
        };
        Ok(working_invocation(
            handle.session_id,
            iso(&run.created_at),
            run.expired_at.as_ref().map(iso),
        ))
    }

    /// Reads an invocation's current state (`read`). `None` when it is unknown, expired, or owned
    /// by another principal.
    pub async fn read(
        &self,
        auth: Option<&SessionAuthContext>,
        invocation_id: &str,
    ) -> Result<Option<AgentInvocation>, BoxError> {
        let Some(run) = self.read_invocation_run(invocation_id, auth).await? else {
            return Ok(None);
        };

        if run.status.is_terminal() {
            let events = if run.status == InvocationRunStatus::Failed {
                self.read_recent_persisted_events(invocation_id).await?
            } else {
                Vec::new()
            };
            return Ok(Some(self.terminal_invocation(&run, &events).await?));
        }
        let events = self.read_recent_persisted_events(invocation_id).await?;
        Ok(Some(project_nonterminal(
            run.run_id,
            iso(&run.created_at),
            run.expired_at.as_ref().map(iso),
            &events,
        )))
    }

    /// Answers the pending input batch (`update`).
    pub async fn update(
        &self,
        auth: Option<&SessionAuthContext>,
        invocation_id: &str,
        responses: &[InputResponse],
    ) -> Result<AgentInvocationMutationResult, BoxError> {
        let Some(current) = self.read(auth, invocation_id).await? else {
            return Ok(AgentInvocationMutationResult::NotFound);
        };
        if !matches!(current.state, AgentInvocationState::InputRequired { .. }) {
            // A retry after a lost response is the common case here: the answer already
            // landed, so acknowledge it instead of demanding a new one.
            let events = self.read_recent_persisted_events(invocation_id).await?;
            if replays_resolved_batch(&events, responses) {
                return Ok(AgentInvocationMutationResult::Success {
                    invocation: current,
                });
            }
            return Ok(conflict("Invocation is not waiting for input."));
        }
        let Some(run) = self.read_invocation_run(invocation_id, auth).await? else {
            return Ok(AgentInvocationMutationResult::NotFound);
        };
        let Some(pending_batch) =
            latest_pending_input_batch(&self.read_recent_persisted_events(invocation_id).await?)
        else {
            return Ok(conflict(
                "Invocation input changed before the update could be applied.",
            ));
        };
        let mut response_ids = BTreeSet::new();
        let mut delivered_responses = Vec::with_capacity(responses.len());
        for response in responses {
            let Some(raw_request_id) = pending_batch.raw_request_ids.get(&response.request_id)
            else {
                return Ok(conflict(&format!(
                    "Unknown input request: {}",
                    response.request_id
                )));
            };
            response_ids.insert(response.request_id.clone());
            delivered_responses.push(InputResponse {
                request_id: raw_request_id.clone(),
                ..response.clone()
            });
        }
        if response_ids.len() != responses.len()
            || response_ids.len() != pending_batch.requests.len()
        {
            return Ok(conflict(
                "Responses must answer the complete pending input batch exactly once.",
            ));
        }
        let Some(token) = run.attributes.get(INVOCATION_TOKEN_ATTRIBUTE) else {
            return Ok(AgentInvocationMutationResult::NotFound);
        };
        let source = (self.from)(token)?;
        let delivered = source
            .internal_deliver(
                SendPayload {
                    input_responses: Some(delivered_responses),
                    ..Default::default()
                },
                ChannelAddressDeliveryOptions {
                    auth: auth.cloned(),
                    ..Default::default()
                },
            )
            .await;
        if let Err(error) = delivered {
            // eve maps a `RunExpiredError` from the delivery to "not found"; adam's delivery
            // error is opaque, so re-check the run the same way the read did.
            return match self.runs.get(invocation_id).await {
                Err(InvocationRunError::NotFound(_) | InvocationRunError::Expired(_)) => {
                    Ok(AgentInvocationMutationResult::NotFound)
                }
                _ => Err(error),
            };
        }

        Ok(AgentInvocationMutationResult::Success {
            invocation: working_invocation(
                invocation_id.to_string(),
                current.created_at,
                current.expires_at,
            ),
        })
    }

    /// Requests cooperative cancellation (`cancel`).
    pub async fn cancel(
        &self,
        auth: Option<&SessionAuthContext>,
        invocation_id: &str,
    ) -> Result<Option<AgentInvocation>, BoxError> {
        let current = self.read(auth, invocation_id).await?;
        match &current {
            None => return Ok(None),
            Some(invocation) if invocation.status().is_terminal() => return Ok(current),
            Some(_) => {}
        }
        let Some(run) = self.read_invocation_run(invocation_id, auth).await? else {
            return Ok(None);
        };
        let Some(token) = run.attributes.get(INVOCATION_TOKEN_ATTRIBUTE) else {
            return Ok(None);
        };
        let source = (self.from)(token)?;
        if let Err(error) = source
            .address()
            .cancel_delivery(
                CancelTarget::Current,
                None,
                None,
                DeliveryControlOptions {
                    auth: Some(auth.cloned()),
                    ..Default::default()
                },
            )
            .await
        {
            // A rejected or uncertain inbox write never authorizes killing the workflow.
            return match self.runs.get(invocation_id).await {
                Err(InvocationRunError::NotFound(_) | InvocationRunError::Expired(_)) => Ok(None),
                _ => Err(error),
            };
        }
        self.read(auth, invocation_id).await
    }

    async fn read_invocation_run(
        &self,
        invocation_id: &str,
        auth: Option<&SessionAuthContext>,
    ) -> Result<Option<InvocationRun>, BoxError> {
        match self.runs.get(invocation_id).await {
            Ok(run) => {
                if !run.attributes.contains_key(INVOCATION_TOKEN_ATTRIBUTE) {
                    return Ok(None);
                }
                let owner = run.attributes.get(INVOCATION_OWNER_ATTRIBUTE);
                Ok(
                    (owner.map(String::as_str) == Some(invocation_owner_key(auth).as_str()))
                        .then_some(run),
                )
            }
            Err(InvocationRunError::NotFound(_) | InvocationRunError::Expired(_)) => Ok(None),
            Err(InvocationRunError::Other(error)) => Err(error),
        }
    }

    async fn read_recent_persisted_events(
        &self,
        invocation_id: &str,
    ) -> Result<Vec<StreamEvent>, BoxError> {
        let readable = self
            .runs
            .readable(invocation_id, -INVOCATION_EVENT_WINDOW_SIZE)
            .await?;
        if readable.tail_index == -1 {
            return Ok(Vec::new());
        }
        let expected = readable
            .tail_index
            .checked_add(1)
            .filter(|count| *count > 0)
            .ok_or("Invocation history has an invalid recorded tail.")?
            .min(INVOCATION_EVENT_WINDOW_SIZE) as usize;

        let mut chunks = readable.chunks;
        let mut decoder = NdjsonDecoder::new();
        let mut events = Vec::new();
        for _ in 0..expected {
            let chunk = chunks
                .next()
                .await
                .ok_or("Invocation history ended before its recorded tail.")??;
            events.extend(
                decoder
                    .push(&chunk)
                    .into_iter()
                    .filter_map(|line| parse_invocation_history_event(line, invocation_id)),
            );
        }
        // The captured physical tail, rather than EOF on a live follower, ends this prefix.
        // A final saved record need not include a newline.
        events.extend(
            decoder
                .finish()
                .and_then(|line| parse_invocation_history_event(line, invocation_id)),
        );
        Ok(events)
    }

    async fn terminal_invocation(
        &self,
        run: &InvocationRun,
        events: &[StreamEvent],
    ) -> Result<AgentInvocation, BoxError> {
        let base = |state| AgentInvocation {
            invocation_id: run.run_id.clone(),
            created_at: iso(&run.created_at),
            expires_at: run.expired_at.as_ref().map(iso),
            state,
        };
        match run.status {
            InvocationRunStatus::Cancelled => Ok(base(AgentInvocationState::Cancelled)),
            InvocationRunStatus::Failed => Ok(base(AgentInvocationState::Failed {
                error: self.public_invocation_failure(&run.run_id, events),
            })),
            _ => {
                let returned = self.runs.return_value(&run.run_id).await?;
                let output = returned.get("output").cloned().unwrap_or(JsonValue::Null);
                Ok(base(AgentInvocationState::Completed {
                    result: Some(output),
                }))
            }
        }
    }

    fn public_invocation_failure(
        &self,
        run_id: &str,
        events: &[StreamEvent],
    ) -> AgentInvocationError {
        let event = events
            .iter()
            .rev()
            .find_map(|candidate| match &candidate.body {
                StreamEventBody::SessionFailed(data) => Some(data),
                _ => None,
            });
        let mut data = serde_json::Map::new();
        data.insert("runId".to_string(), JsonValue::String(run_id.to_string()));
        if let Some(event) = event {
            data.insert("eveCode".to_string(), JsonValue::String(event.code.clone()));
        }
        if let Some(deployment_id) = self.vercel_deployment_id() {
            data.insert(
                "vercelDeploymentId".to_string(),
                JsonValue::String(deployment_id),
            );
        }
        if let Some(error_id) = event
            .and_then(|event| event.details.as_ref())
            .and_then(|details| details.get("errorId"))
            .and_then(JsonValue::as_str)
        {
            data.insert(
                "errorId".to_string(),
                JsonValue::String(error_id.to_string()),
            );
        }

        let failure =
            |data: serde_json::Map<String, JsonValue>, message: String| AgentInvocationError {
                code: -32603,
                message,
                data: Some(JsonValue::Object(data)),
            };
        let Some(semantic) = event.and_then(semantic_failure) else {
            let Some(fallback) = event.and_then(fallback_failure) else {
                return failure(data, "Invocation failed.".to_string());
            };
            if let Some(name) = fallback.name {
                data.insert("name".to_string(), JsonValue::String(name));
            }
            return failure(data, fallback.message);
        };

        data.insert(
            "semanticErrorId".to_string(),
            JsonValue::String(semantic.id),
        );
        data.insert("name".to_string(), JsonValue::String(semantic.name));
        if let Some(hint) = semantic.hint {
            data.insert("hint".to_string(), JsonValue::String(hint));
        }
        failure(data, semantic.message)
    }

    fn vercel_deployment_id(&self) -> Option<String> {
        if (self.env)("VERCEL").as_deref() != Some("1") {
            return None;
        }
        (self.env)("VERCEL_DEPLOYMENT_ID")
            .map(|id| id.trim().to_string())
            .filter(|id| !id.is_empty())
    }
}

/// One pending `input.requested` batch re-keyed by batch-scoped request ids.
#[derive(Clone, Debug)]
struct PendingInputBatch {
    /// Public (batch-scoped) request id → the harness's raw request id.
    raw_request_ids: BTreeMap<String, String>,
    /// Public request id → the request as clients see it.
    requests: BTreeMap<String, InputRequest>,
}

fn pending_input_batch(event_id: &str, data: &InputRequestedData) -> PendingInputBatch {
    let mut raw_request_ids = BTreeMap::new();
    let mut requests = BTreeMap::new();
    for request in &data.requests {
        let request_id = invocation_input_request_id(event_id, &request.request_id);
        raw_request_ids.insert(request_id.clone(), request.request_id.clone());
        requests.insert(
            request_id.clone(),
            InputRequest {
                request_id,
                ..request.clone()
            },
        );
    }
    PendingInputBatch {
        raw_request_ids,
        requests,
    }
}

/// Removes resolved requests from a batch. The harness resolves a batch as a whole today, but
/// request-level bookkeeping keeps this correct if it ever resolves them separately.
fn without_resolved(
    batch: &PendingInputBatch,
    resolutions: &[InputResolution],
) -> Option<PendingInputBatch> {
    let resolved_raw_ids: BTreeSet<&str> = resolutions
        .iter()
        .map(|resolution| resolution.request_id.as_str())
        .collect();
    let mut raw_request_ids = BTreeMap::new();
    let mut requests = BTreeMap::new();
    for (request_id, raw_request_id) in &batch.raw_request_ids {
        if resolved_raw_ids.contains(raw_request_id.as_str()) {
            continue;
        }
        raw_request_ids.insert(request_id.clone(), raw_request_id.clone());
        if let Some(request) = batch.requests.get(request_id) {
            requests.insert(request_id.clone(), request.clone());
        }
    }
    (!raw_request_ids.is_empty()).then_some(PendingInputBatch {
        raw_request_ids,
        requests,
    })
}

struct ResolvedInputBatch {
    batch: PendingInputBatch,
    /// Raw request id → the accepted response (absent for e.g. an ignored request).
    responses: BTreeMap<String, Option<InputResponse>>,
}

struct FoldedInputBatches {
    pending: Option<PendingInputBatch>,
    resolved: Option<ResolvedInputBatch>,
}

fn event_id(event: &StreamEvent) -> &str {
    event.id().unwrap_or("")
}

/// Folds the event window into the currently pending batch and the most recently resolved
/// batch. Both are needed: the first to accept an answer, the second to recognize a client
/// re-sending an answer that already landed.
fn fold_input_batches(events: &[StreamEvent]) -> FoldedInputBatches {
    let mut pending: Option<PendingInputBatch> = None;
    let mut requested: Option<PendingInputBatch> = None;
    let mut resolved: Option<ResolvedInputBatch> = None;
    for event in events {
        match &event.body {
            StreamEventBody::InputRequested(data) => {
                let batch = pending_input_batch(event_id(event), data);
                requested = Some(batch.clone());
                pending = Some(batch);
            }
            StreamEventBody::InputResolved(data) => {
                let Some(batch) = &requested else { continue };
                let responses = data
                    .resolutions
                    .iter()
                    .map(|resolution| (resolution.request_id.clone(), resolution.response.clone()))
                    .collect();
                resolved = Some(ResolvedInputBatch {
                    batch: batch.clone(),
                    responses,
                });
                if let Some(current) = &pending {
                    pending = without_resolved(current, &data.resolutions);
                }
            }
            StreamEventBody::TurnStarted(_) => pending = None,
            _ => {}
        }
    }
    FoldedInputBatches { pending, resolved }
}

fn latest_pending_input_batch(events: &[StreamEvent]) -> Option<PendingInputBatch> {
    fold_input_batches(events).pending
}

/// True when `responses` exactly repeats the answers eve already accepted for the last batch.
fn replays_resolved_batch(events: &[StreamEvent], responses: &[InputResponse]) -> bool {
    let Some(resolved) = fold_input_batches(events).resolved else {
        return false;
    };
    if responses.len() != resolved.responses.len() {
        return false;
    }
    let mut seen = BTreeSet::new();
    for response in responses {
        let Some(raw_request_id) = resolved.batch.raw_request_ids.get(&response.request_id) else {
            return false;
        };
        if !seen.insert(raw_request_id.clone()) {
            return false;
        }
        let Some(accepted) = resolved.responses.get(raw_request_id) else {
            return false;
        };
        let accepted_option = accepted.as_ref().and_then(|a| a.option_id.as_deref());
        let accepted_text = accepted.as_ref().and_then(|a| a.text.as_deref());
        if accepted_option != response.option_id.as_deref()
            || accepted_text != response.text.as_deref()
        {
            return false;
        }
    }
    true
}

fn parse_invocation_history_event(
    line: Result<JsonValue, serde_json::Error>,
    invocation_id: &str,
) -> Option<StreamEvent> {
    // Preserve this reader's legacy event-shape policy; framing/counting grants no authority.
    match line.map_err(|error| error.to_string()).and_then(|value| {
        normalize_persisted_message_stream_event(value).map_err(|error| error.to_string())
    }) {
        Ok(event) => Some(event),
        Err(error) => {
            tracing::debug!(%error, invocation_id, "skipping unreadable invocation event");
            None
        }
    }
}

fn project_nonterminal(
    invocation_id: String,
    created_at: String,
    expires_at: Option<String>,
    events: &[StreamEvent],
) -> AgentInvocation {
    // Insertion-ordered by connection name, like eve's `Map`.
    let mut authorizations: Vec<AgentInvocationAuthorizationRequest> = Vec::new();
    let mut input_batch: Option<PendingInputBatch> = None;
    let mut result: Option<JsonValue> = None;
    for event in events {
        match &event.body {
            StreamEventBody::InputRequested(data) => {
                input_batch = Some(pending_input_batch(event_id(event), data));
            }
            StreamEventBody::InputResolved(data) => {
                if let Some(batch) = &input_batch {
                    input_batch = without_resolved(batch, &data.resolutions);
                }
            }
            StreamEventBody::TurnStarted(_) => {
                authorizations.clear();
                input_batch = None;
                result = None;
            }
            StreamEventBody::AuthorizationRequired(data) => {
                let authorization = AgentInvocationAuthorizationRequest {
                    authorization: data.authorization.clone(),
                    description: data.description.clone(),
                    name: data.name.clone(),
                    webhook_url: data.webhook_url.clone(),
                };
                match authorizations
                    .iter_mut()
                    .find(|existing| existing.name == data.name)
                {
                    Some(existing) => *existing = authorization,
                    None => authorizations.push(authorization),
                }
            }
            StreamEventBody::AuthorizationCompleted(data) => {
                authorizations.retain(|existing| existing.name != data.name);
            }
            StreamEventBody::MessageCompleted(data)
                if data.finish_reason != AssistantStepFinishReason::ToolCalls =>
            {
                if let Some(message) = &data.message {
                    result = Some(JsonValue::String(message.clone()));
                }
            }
            _ => {}
        }
    }
    let state = if !authorizations.is_empty() {
        AgentInvocationState::AuthorizationRequired {
            authorizations,
            poll_after_ms: INVOCATION_POLL_AFTER_MS,
            result,
        }
    } else if let Some(batch) = input_batch {
        AgentInvocationState::InputRequired {
            input_requests: batch.requests,
            result,
        }
    } else {
        AgentInvocationState::Working {
            poll_after_ms: INVOCATION_POLL_AFTER_MS,
            result,
        }
    };
    AgentInvocation {
        invocation_id,
        created_at,
        expires_at,
        state,
    }
}

fn working_invocation(
    invocation_id: String,
    created_at: String,
    expires_at: Option<String>,
) -> AgentInvocation {
    AgentInvocation {
        invocation_id,
        created_at,
        expires_at,
        state: AgentInvocationState::Working {
            poll_after_ms: INVOCATION_POLL_AFTER_MS,
            result: None,
        },
    }
}

/// `Date#toISOString()`: UTC with millisecond precision and a `Z` suffix.
fn iso(at: &DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Millis, true)
}

struct SemanticFailure {
    hint: Option<String>,
    id: String,
    message: String,
    name: String,
}

fn detail_str<'a>(event: &'a SessionFailedData, key: &str) -> Option<&'a str> {
    event
        .details
        .as_ref()
        .and_then(|details| details.get(key))
        .and_then(JsonValue::as_str)
}

fn semantic_failure(event: &SessionFailedData) -> Option<SemanticFailure> {
    let id = detail_str(event, "semanticErrorId").filter(|id| !id.trim().is_empty())?;
    let name = detail_str(event, "name").filter(|name| !name.trim().is_empty())?;
    let message = match detail_str(event, "message").map(str::trim) {
        Some(message) if !message.is_empty() => message.to_string(),
        _ => event.message.trim().to_string(),
    };
    if message.is_empty() {
        return None;
    }
    let hint = detail_str(event, "hint")
        .map(str::trim)
        .filter(|hint| !hint.is_empty())
        .map(str::to_string);
    Some(SemanticFailure {
        hint,
        id: id.to_string(),
        message,
        name: name.to_string(),
    })
}

struct FallbackFailure {
    message: String,
    name: Option<String>,
}

fn fallback_failure(event: &SessionFailedData) -> Option<FallbackFailure> {
    let message = event.message.trim();
    let name = detail_str(event, "name").map(str::trim).unwrap_or("");
    if message.is_empty() && name.is_empty() {
        return None;
    }
    Some(FallbackFailure {
        message: if message.is_empty() {
            name.to_string()
        } else {
            truncate_for_display(message, 160)
        },
        name: (!name.is_empty()).then(|| name.to_string()),
    })
}

/// Bounds a message to `max_chars` UTF-16 code units, ending in an ellipsis when cut
/// (`truncateForDisplay`).
fn truncate_for_display(value: &str, max_chars: usize) -> String {
    if value.encode_utf16().count() <= max_chars {
        return value.to_string();
    }
    let mut kept = String::new();
    let mut units = 0;
    for ch in value.chars() {
        let width = ch.len_utf16();
        if units + width > max_chars - 1 {
            break;
        }
        units += width;
        kept.push(ch);
    }
    format!("{}…", kept.trim_end())
}

fn conflict(message: &str) -> AgentInvocationMutationResult {
    AgentInvocationMutationResult::Conflict {
        message: message.to_string(),
    }
}
