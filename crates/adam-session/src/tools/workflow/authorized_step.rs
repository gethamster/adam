//! The native step, callback exchange reservation and outer owner-ACK boundary.
use super::*;
use adam_connections::authorization_context::AuthorizationContext;
use adam_connections::scoped_authorization::{ScopedAuthorization, complete_scoped_authorization};
use adam_definitions::tool::ToolError;
use adam_definitions::{BoxFuture, tool::WorkflowStepFn};
use adam_workflow::{RunWritable, StepCtx, StepError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::OnceLock;

const STEP_ONLY: &str =
    "Workflow credentials require ctx.step; pass the original context into the durable step.";
const UNPROVEN: &str = "Workflow authorization completion has no verified durable acknowledgement.";
const ACK_PENDING: &str = "Workflow authorization is waiting for its owner's acknowledgement.";

pub(in crate::tools::workflow) type NativeStep = Arc<
    dyn Fn(StepCtx, JsonValue) -> BoxFuture<'static, Result<JsonValue, ToolError>> + Send + Sync,
>;

tokio::task_local! { static ACTIVE: Arc<ActiveStep>; }
struct ActiveStep {
    identity: Arc<()>,
    step: StepCtx,
    auth: Arc<AuthorizationContext>,
    state: Arc<ExchangeState>,
}
#[derive(Default)]
struct ExchangeState {
    gate: tokio::sync::Mutex<()>,
    notices: Mutex<Vec<Notice>>,
    failed: AtomicBool,
    /// Set once the attempt asks for a credential; sealed so a retry can tell.
    credentials: AtomicBool,
}
impl ExchangeState {
    fn available(&self) -> Result<(), ConnectionAuthError> {
        if self.failed.load(Ordering::Acquire) {
            return Err(unproven());
        }
        if !self.notices.lock().is_empty() {
            return Err(ConnectionAuthError::Other(ACK_PENDING.into()));
        }
        Ok(())
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Notice {
    attempt_id: String,
    name: String,
    instance_id: Option<String>,
    completion: CompletionDisposition,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CompletionDisposition {
    outcome: AuthorizationOutcome,
    reason: Option<String>,
    retryable: Option<bool>,
}
impl CompletionDisposition {
    fn from_result(result: Result<bool, ConnectionAuthError>) -> Self {
        let retryable = match &result {
            Err(ConnectionAuthError::Failed(error)) => Some(error.retryable),
            _ => None,
        };
        let result = result.and_then(|completed| completed.then_some(()).ok_or_else(unproven));
        let (outcome, reason) =
            crate::authorization_callback_match::authorization_completion_outcome(result);
        Self {
            outcome,
            reason,
            retryable,
        }
    }
    fn authorized(&self) -> bool {
        self.outcome == AuthorizationOutcome::Authorized
    }
    fn failure(self, name: String) -> ConnectionAuthError {
        let message = "Connection authorization could not be completed.";
        match self.retryable {
            Some(retryable) => {
                ConnectionAuthError::Failed(adam_protocol::ConnectionAuthorizationFailedError::new(
                    name,
                    Some(message.into()),
                    self.reason,
                    Some(retryable),
                ))
            }
            None => ConnectionAuthError::Other(message.into()),
        }
    }
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
enum StepOutcome {
    Result {
        output: JsonValue,
    },
    Required {
        signal: adam_definitions::authorization::AuthorizationSignal,
    },
    Completed {
        notices: Vec<Notice>,
    },
}
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct ExchangeBinding {
    workflow_step: String,
    native_step: String,
    source: String,
    callback: String,
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
enum ExchangeRecord {
    Started {
        binding: ExchangeBinding,
    },
    Completed {
        binding: ExchangeBinding,
        completion: CompletionDisposition,
    },
}

fn unproven() -> ConnectionAuthError {
    ConnectionAuthError::Other(UNPROVEN.into())
}
fn digest(value: &impl Serialize) -> Result<String, ConnectionAuthError> {
    let bytes = serde_json::to_vec(value).map_err(|_| unproven())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}
pub(super) fn in_step() -> bool {
    ACTIVE.try_with(|_| ()).is_ok()
}
fn active(identity: &Arc<()>) -> Result<Arc<ActiveStep>, ConnectionAuthError> {
    ACTIVE
        .try_with(|active| {
            if Arc::ptr_eq(identity, &active.identity) {
                Ok(active.clone())
            } else {
                Err(unproven())
            }
        })
        .unwrap_or_else(|_| Err(ConnectionAuthError::Other(STEP_ONLY.into())))
}
pub(super) async fn get_token(
    identity: &Arc<()>,
    provider: ToolAuthProvider,
    options: Option<ToolAuthOptions>,
) -> Result<TokenResult, ConnectionAuthError> {
    let active = active(identity)?;
    active.state.credentials.store(true, Ordering::Release);
    // Parallel credential requests cannot consume a second callback while the first awaits ACK.
    let _gate = active.state.gate.lock().await;
    active.state.available()?;
    let result = active.auth.get_token(provider, options).await;
    active.state.available()?;
    result
}
pub(super) fn require_auth(
    identity: &Arc<()>,
    provider: ToolAuthProvider,
    options: Option<ToolAuthOptions>,
) -> ConnectionAuthError {
    match active(identity) {
        Ok(active) => {
            active.state.credentials.store(true, Ordering::Release);
            match active.state.available() {
                Ok(()) => active.auth.require_auth(provider, options),
                Err(error) => error,
            }
        }
        Err(error) => error,
    }
}

#[derive(Clone)]
struct StepAuthorization {
    first: Arc<OnceLock<String>>,
    source: String,
    pending: Vec<NamedAuthorizationResult>,
    completed: Vec<(String, Option<String>)>,
    token: String,
}
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct StepSeal {
    source: String,
    workflow_step: String,
    native_step: String,
    outcome: String,
    /// Whether the sealed attempt asked for a credential. Seals written before this field
    /// carry none and count as credential use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    credentials: Option<bool>,
}

/// A retry may run the step again only after attempts that provably used no credentials: a
/// step that may have spent or completed an authorization never reopens credentials.
fn retry_allowed(earlier: &[StepSeal]) -> bool {
    earlier.iter().all(|seal| seal.credentials == Some(false))
}

impl WorkflowBodyAuthorization {
    pub fn step(
        self: &Arc<Self>,
        name: &str,
        input: JsonValue,
        body: WorkflowStepFn,
    ) -> BoxFuture<'static, Result<JsonValue, ToolError>> {
        let body: NativeStep = Arc::new(move |_, input| body(input));
        self.native_step(name, input, body)
    }

    pub(in crate::tools::workflow) fn native_step(
        self: &Arc<Self>,
        name: &str,
        input: JsonValue,
        body: NativeStep,
    ) -> BoxFuture<'static, Result<JsonValue, ToolError>> {
        let this = self.clone();
        let name = name.to_owned();
        Box::pin(async move {
            this.check_available()?;
            // Composition stays in the existing actual native step, without workflow hooks.
            if in_step() {
                let active = active(&this.identity)?;
                return body(active.step.clone(), input).await;
            }
            let hook = this.ctx.create_hook(HookOptions {
                purpose: Some(HookPurpose::ConnectionAuthorization),
                ..Default::default()
            });
            let first_step = Arc::new(OnceLock::new());
            let source = digest(&(&this.from, &this.requester, &name, &input))?;
            let result = this
                .drive_step(&name, input, body, &hook, first_step, source)
                .await;
            hook.dispose();
            result
        })
    }

    async fn drive_step(
        self: &Arc<Self>,
        name: &str,
        input: JsonValue,
        body: NativeStep,
        hook: &HookHandle,
        first_step: Arc<OnceLock<String>>,
        source: String,
    ) -> Result<JsonValue, ToolError> {
        let mut callbacks = Vec::<NamedAuthorizationResult>::new();
        let mut authorized = Vec::<(String, Option<String>)>::new();
        loop {
            self.check_available()?;
            let (this, body, first, attempt_source) = (
                self.clone(),
                body.clone(),
                first_step.clone(),
                source.clone(),
            );
            let authorization = StepAuthorization {
                first,
                source: attempt_source,
                pending: callbacks.clone(),
                completed: authorized.clone(),
                token: hook.token().to_owned(),
            };
            let future = self.ctx.step(name, input.clone(), move |step, input| {
                let (this, body, authorization) =
                    (this.clone(), body.clone(), authorization.clone());
                async move { this.execute_step(step, input, body, authorization).await }
            });
            let native_step = future.step_id().to_owned();
            let _ = first_step.set(future.step_id().to_owned());
            let recorded = future.await.map_err(|error| {
                // This is replayed too: catching an uncertain step must not reopen credentials.
                self.owner_report_failed.store(true, Ordering::Release);
                ToolError::message(error.to_string())
            })?;
            let seal = StepSeal {
                source: source.clone(),
                workflow_step: first_step
                    .get()
                    .cloned()
                    .ok_or_else(|| ToolError::message(UNPROVEN))?,
                native_step: native_step.clone(),
                outcome: digest(&recorded)?,
                credentials: None,
            };
            let seal_input =
                serde_json::to_value(&seal).map_err(|_| ToolError::message(UNPROVEN))?;
            let verified = self
                .ctx
                .step(
                    "verifyWorkflowStepAuthorization",
                    seal_input,
                    move |step, value| async move {
                        let expected: StepSeal = serde_json::from_value(value)
                            .map_err(|_| StepError::fatal(UNPROVEN))?;
                        let writer = step
                            .writable(Some(&seal_namespace(&expected.native_step)))
                            .map_err(|_| StepError::fatal(UNPROVEN))?;
                        verify_seal(&writer, &expected)
                            .await
                            .map_err(|_| StepError::fatal(UNPROVEN))?;
                        Ok(JsonValue::Bool(true))
                    },
                )
                .await;
            if !matches!(verified, Ok(JsonValue::Bool(true))) {
                self.owner_report_failed.store(true, Ordering::Release);
                return Err(ToolError::message(UNPROVEN));
            }
            let outcome: StepOutcome = serde_json::from_value(recorded).map_err(|_| {
                self.owner_report_failed.store(true, Ordering::Release);
                ToolError::message(UNPROVEN)
            })?;
            match outcome {
                StepOutcome::Result { output } => return Ok(output),
                StepOutcome::Required { signal } => {
                    callbacks.extend(self.collect_callbacks(hook, signal.challenges).await?)
                }
                StepOutcome::Completed { notices } => {
                    let _report = self.completion_gate.lock().await;
                    if notices.is_empty() {
                        self.owner_report_failed.store(true, Ordering::Release);
                        return Err(ToolError::message(UNPROVEN));
                    }
                    for notice in notices {
                        let challenge = self
                            .pending
                            .lock()
                            .get(&notice.attempt_id)
                            .cloned()
                            .ok_or_else(|| ToolError::message(UNPROVEN))?;
                        if challenge.name != notice.name
                            || challenge.instance_id != notice.instance_id
                        {
                            self.owner_report_failed.store(true, Ordering::Release);
                            return Err(ToolError::message(UNPROVEN));
                        }
                        self.report_with_reason(
                            &challenge,
                            Some(notice.completion.outcome),
                            notice.completion.reason.clone(),
                        )
                        .await?;
                        self.pending.lock().shift_remove(&notice.attempt_id);
                        callbacks.retain(|entry| {
                            entry.result.attempt_id.as_deref() != Some(&notice.attempt_id)
                        });
                        if !notice.completion.authorized() {
                            self.owner_report_failed.store(true, Ordering::Release);
                            return Err(notice.completion.failure(notice.name).into());
                        }
                        authorized.push((notice.name, notice.instance_id));
                    }
                }
            }
        }
    }

    async fn execute_step(
        self: Arc<Self>,
        step: StepCtx,
        input: JsonValue,
        body: NativeStep,
        authorization: StepAuthorization,
    ) -> Result<JsonValue, StepError> {
        let StepAuthorization {
            first,
            source,
            pending,
            completed,
            token,
        } = authorization;
        let seal_writer = step
            .writable(Some(&seal_namespace(&step.step_id)))
            .map_err(|_| StepError::fatal(UNPROVEN))?;
        // An earlier attempt sealed its outcome but its completion was not saved. Run again only
        // when every earlier attempt provably used no credentials.
        let earlier = read_seals(&seal_writer)
            .await
            .map_err(|_| StepError::fatal(UNPROVEN))?;
        if !retry_allowed(&earlier) {
            return Err(StepError::fatal(UNPROVEN));
        }
        let native_step = step.step_id.clone();
        let seal_source = source.clone();
        let state = Arc::new(ExchangeState::default());
        if !pending.is_empty() || !completed.is_empty() {
            state.credentials.store(true, Ordering::Release);
        }
        let (completion_state, completion_step, completion_source) =
            (state.clone(), step.clone(), source);
        let workflow_step = first
            .get()
            .cloned()
            .ok_or_else(|| StepError::fatal(UNPROVEN))?;
        let sealed_workflow_step = workflow_step.clone();
        let complete = Arc::new(move |scoped: ScopedAuthorization| {
            let (state, step, source, workflow_step, completed) = (
                completion_state.clone(),
                completion_step.clone(),
                completion_source.clone(),
                workflow_step.clone(),
                completed.clone(),
            );
            Box::pin(async move {
                let acknowledged = completed.iter().any(|(name, instance)| {
                    name == &scoped.scope && instance == &scoped.instance_id
                });
                let result =
                    complete_exchange(&step, &workflow_step, &source, &state, scoped, acknowledged)
                        .await;
                if result.is_err() {
                    state.failed.store(true, Ordering::Release);
                }
                result
            }) as BoxFuture<'static, Result<bool, ConnectionAuthError>>
        });
        let auth = Arc::new(
            AuthorizationContext::with_principal_snapshot_and_completion(
                &self.tool_name,
                self.requester.clone(),
                Some(complete),
            ),
        );
        let active = Arc::new(ActiveStep {
            identity: self.identity.clone(),
            step: step.clone(),
            auth: auth.clone(),
            state: state.clone(),
        });
        let mut container = ContextContainer::new();
        container.set(
            &SESSION_ID_KEY,
            self.context
                .lock()
                .get(&SESSION_ID_KEY)
                .cloned()
                .ok_or_else(|| StepError::fatal(UNPROVEN))?,
        );
        container.set(&AUTH_KEY, self.requester.clone());
        {
            let context = self.context.lock();
            if let Some(base) = context.get(&CALLBACK_BASE_URL_KEY) {
                container.set(&CALLBACK_BASE_URL_KEY, base.clone());
            }
            container.set(&AUTHORIZATION_HOOK_KEY, token);
            container.set(&PENDING_AUTHORIZATION_RESULT_KEY, pending);
        }
        let outcome = adam_context::scoped(
            share(container),
            ACTIVE.scope(active, async {
                let result = body(step, input).await;
                if state.failed.load(Ordering::Acquire) {
                    return Err(StepError::fatal(UNPROVEN));
                }
                let notices = state.notices.lock().clone();
                if !notices.is_empty() {
                    return Ok(StepOutcome::Completed { notices });
                }
                match result {
                    Ok(output) => Ok(StepOutcome::Result { output }),
                    Err(ToolError::Authorization(error)) => {
                        let signal = auth
                            .execution()
                            .handle_error(error, None)
                            .await
                            .map_err(|error| StepError::fatal(error.to_string()))?;
                        Ok(StepOutcome::Required { signal })
                    }
                    Err(error) => Err(StepError::Failed(error.to_string())),
                }
            }),
        )
        .await?;
        let recorded = serde_json::to_value(outcome).map_err(|_| StepError::fatal(UNPROVEN))?;
        let seal = StepSeal {
            source: seal_source,
            workflow_step: sealed_workflow_step,
            native_step,
            outcome: digest(&recorded).map_err(|_| StepError::fatal(UNPROVEN))?,
            credentials: Some(state.credentials.load(Ordering::Acquire)),
        };
        seal_writer
            .write(serde_json::to_vec(&seal).map_err(|_| StepError::fatal(UNPROVEN))?)
            .await
            .map_err(|_| StepError::fatal(UNPROVEN))?;
        Ok(recorded)
    }
}

fn seal_namespace(step: &str) -> String {
    format!("eve.internal.workflow-step.{step}")
}
/// Every seal the step's attempts wrote, oldest first.
async fn read_seals(writer: &RunWritable) -> Result<Vec<StepSeal>, ConnectionAuthError> {
    let tail = writer.tail_index().await.map_err(|_| unproven())?;
    if tail < 0 {
        return Ok(Vec::new());
    }
    let count = usize::try_from(tail + 1).map_err(|_| unproven())?;
    let page = writer.read_chunks(0, count).await.map_err(|_| unproven())?;
    if page.start_index != 0 || page.chunks.len() != count {
        return Err(unproven());
    }
    page.chunks
        .iter()
        .map(|chunk| serde_json::from_slice(chunk).map_err(|_| unproven()))
        .collect()
}
/// The completed attempt's seal is the last; any earlier ones must have allowed its retry.
async fn verify_seal(writer: &RunWritable, expected: &StepSeal) -> Result<(), ConnectionAuthError> {
    let mut seals = read_seals(writer).await?;
    let Some(mut actual) = seals.pop() else {
        return Err(unproven());
    };
    if !retry_allowed(&seals) {
        return Err(unproven());
    }
    actual.credentials = None;
    if &actual != expected {
        return Err(unproven());
    }
    Ok(())
}

async fn append(writer: &RunWritable, record: ExchangeRecord) -> Result<(), ConnectionAuthError> {
    let bytes = serde_json::to_vec(&record).map_err(|_| unproven())?;
    writer.write(bytes).await.map_err(|_| unproven())?;
    Ok(())
}

async fn complete_exchange(
    step: &StepCtx,
    workflow_step: &str,
    source: &str,
    state: &ExchangeState,
    scoped: ScopedAuthorization,
    acknowledged: bool,
) -> Result<bool, ConnectionAuthError> {
    let Some(result) = adam_harness::authorization::get_authorization_results()
        .into_iter()
        .find(|entry| entry.name == scoped.scope && entry.result.instance_id == scoped.instance_id)
        .map(|entry| entry.result)
    else {
        return Ok(acknowledged);
    };
    let attempt_id = result
        .attempt_id
        .clone()
        .filter(|id| !id.is_empty())
        .ok_or_else(unproven)?;
    if result.principal.as_ref()
        != Some(
            &adam_connections::principal::resolve_connection_principal_from_auth(
                &scoped.scope,
                scoped.authorization.as_ref(),
                scoped.bound_responder.as_ref(),
                true,
            )?,
        )
    {
        return Err(unproven());
    }
    let callback = digest(&(&scoped.scope, &scoped.instance_id, &result))?;
    let namespace = format!("eve.internal.workflow-authorization.{callback}");
    let writer = step.writable(Some(&namespace)).map_err(|_| unproven())?;
    let binding = ExchangeBinding {
        workflow_step: workflow_step.into(),
        native_step: step.step_id.clone(),
        source: source.into(),
        callback,
    };
    let tail = writer.tail_index().await.map_err(|_| unproven())?;
    let completion = match tail {
        -1 => {
            append(
                &writer,
                ExchangeRecord::Started {
                    binding: ExchangeBinding {
                        workflow_step: binding.workflow_step.clone(),
                        native_step: binding.native_step.clone(),
                        source: binding.source.clone(),
                        callback: binding.callback.clone(),
                    },
                },
            )
            .await?;
            let completion =
                CompletionDisposition::from_result(complete_scoped_authorization(&scoped).await);
            append(
                &writer,
                ExchangeRecord::Completed {
                    binding,
                    completion: completion.clone(),
                },
            )
            .await?;
            completion
        }
        1 => {
            let page = writer.read_chunks(0, 2).await.map_err(|_| unproven())?;
            if page.start_index != 0 || page.chunks.len() != 2 {
                return Err(unproven());
            }
            let started: ExchangeRecord =
                serde_json::from_slice(&page.chunks[0]).map_err(|_| unproven())?;
            let completed: ExchangeRecord =
                serde_json::from_slice(&page.chunks[1]).map_err(|_| unproven())?;
            match (started, completed) {
                (
                    ExchangeRecord::Started { binding: original },
                    ExchangeRecord::Completed {
                        binding: finished,
                        completion,
                    },
                ) if original == binding && finished == binding => {
                    adam_harness::authorization::consume_authorization_result(
                        &scoped.scope,
                        scoped.instance_id.as_deref(),
                    )
                    .map_err(|_| unproven())?;
                    completion
                }
                _ => return Err(unproven()),
            }
        }
        _ => return Err(unproven()), // A reservation without completion must never re-exchange.
    };
    state.notices.lock().push(Notice {
        attempt_id,
        name: scoped.scope,
        instance_id: scoped.instance_id,
        completion,
    });
    // The native context's token cache is discarded without exposing it to authored code.
    Ok(false)
}

#[cfg(test)]
mod retry_tests {
    use super::*;

    fn seal(credentials: Option<bool>) -> StepSeal {
        StepSeal {
            source: "source".into(),
            workflow_step: "step_1".into(),
            native_step: "step_1".into(),
            outcome: "digest".into(),
            credentials,
        }
    }

    #[test]
    fn a_retry_runs_again_only_after_attempts_without_credentials() {
        assert!(retry_allowed(&[]));
        assert!(retry_allowed(&[seal(Some(false))]));
        assert!(retry_allowed(&[seal(Some(false)), seal(Some(false))]));
    }

    #[test]
    fn a_retry_after_credential_use_is_refused() {
        assert!(!retry_allowed(&[seal(Some(true))]));
        assert!(!retry_allowed(&[seal(Some(false)), seal(Some(true))]));
    }

    #[test]
    fn a_retry_after_a_seal_from_before_the_credential_record_is_refused() {
        let old: StepSeal = serde_json::from_value(serde_json::json!({
            "source": "source", "workflow_step": "step_1",
            "native_step": "step_1", "outcome": "digest"
        }))
        .unwrap();
        assert_eq!(old.credentials, None);
        assert!(!retry_allowed(&[old]));
    }
}
