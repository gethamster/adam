//! Executing one registered workflow body (`execution/tools/workflow/body.ts`).
//!
//! The body runs inside its own durable run, so its only channels to the world are the journaled
//! `WorkflowCtx` operations and the owner inbox it resumes with reports, requests and its final
//! outcome.

use std::sync::Arc;

use adam_definitions::connection::{
    ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider,
};
use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
use adam_definitions::sandbox::RuntimeSandboxSession;
use adam_definitions::skill::SkillHandle;
use adam_definitions::tool::{
    AgentInput, ToolContext, ToolError, ToolInputRequest, ToolInputResponse, ToolOutcome,
    WebhookOptions, WebhookRequest, WorkflowAgentMetadata, WorkflowStepFn, WorkflowToolContext,
    WorkflowWebhook,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{JsonValue, WorkflowToolRunOutcome, WorkflowToolRunRef};
use adam_workflow::{HookHandle, HookOptions, WorkflowCtx};
use futures::StreamExt;

use crate::tools::registry::read_registered_workflow;
use crate::tools::workflow::step_auth::{
    SharedWorkflowBodyAuthorization, WorkflowBodyAuthorization,
};
use crate::tools::workflow::types::WorkflowToolRunInput;
use crate::workflow_errors::{normalize_serializable_error, normalize_tool_error};

/// What one body produced.
pub struct WorkflowBodyResult {
    pub outcome: WorkflowToolRunOutcome,
    pub report_count: u64,
}

/// The run's identity, stamped on every message it sends.
pub fn create_workflow_body_ref(input: &WorkflowToolRunInput, run_id: &str) -> WorkflowToolRunRef {
    WorkflowToolRunRef {
        call_id: input.call_id.clone(),
        execution: input.execution,
        input: input.input.clone(),
        run_id: run_id.to_string(),
        sequence: input.session.turn.sequence,
        step_index: input.step_index,
        tool_name: input.tool_name.clone(),
        turn_id: input.session.turn.id.clone(),
        task_id: input.task_id.clone(),
    }
}

/// Executes one registered workflow body, reporting progress to its owner.
pub async fn execute_workflow_body(
    ctx: &WorkflowCtx,
    input: &WorkflowToolRunInput,
    abort: CancelToken,
) -> WorkflowBodyResult {
    let from = create_workflow_body_ref(input, &ctx.run_id());
    let Some(execute) = read_registered_workflow(&input.workflow_id) else {
        return WorkflowBodyResult {
            outcome: WorkflowToolRunOutcome::Failed {
                error: normalize_serializable_error(&format!(
                    "Tool \"{}\" is not registered as a workflow in this deployment ({}). The tool was renamed or removed after this run started.",
                    input.tool_name, input.workflow_id
                )),
            },
            report_count: 0,
        };
    };
    let authorization: SharedWorkflowBodyAuthorization = Arc::new(WorkflowBodyAuthorization::new(
        ctx.clone(),
        from.clone(),
        input.owner.inbox.clone(),
        abort.clone(),
        &input.session,
        &input.tool_name,
        crate::workflow_callback_url::callback_base_url(),
    ));
    let tool_ctx: Arc<dyn WorkflowToolContext> = Arc::new(WorkflowBodyContext {
        ctx: ctx.clone(),
        abort: abort.clone(),
        from: from.clone(),
        owner_inbox: input.owner.inbox.clone(),
        reply_to: input.hook_token.clone(),
        session: SessionInfo {
            id: input.session.id.clone(),
            auth: input.session.auth.clone(),
            turn: input.session.turn.clone(),
            parent: input.session.parent.clone(),
        },
        tool_name: input.tool_name.clone(),
        call_id: input.call_id.clone(),
        agents: input.agents.clone(),
        channel_context: input.channel_context.clone(),
        authorization: authorization.clone(),
    });
    let body_input = input
        .execute_input
        .clone()
        .unwrap_or_else(|| JsonValue::Object(input.input.clone()));
    let mut report_count = 0;
    // `executeAuthorizedStep`: a body that ends in `ctx.require_auth` is re-run once the
    // requester signed in, exactly as eve re-invokes the `"use step"` that raised it.
    let executed = loop {
        let attempt = execute(body_input.clone(), tool_ctx.clone()).await;
        match attempt {
            Err(ToolError::Authorization(error)) if !abort.is_cancelled() => {
                match authorization.resolve_body_error(error).await {
                    Ok(()) => continue,
                    Err(error) => break Err(ToolError::Authorization(error)),
                }
            }
            other => break other,
        }
    };
    authorization.settle(executed.is_ok()).await;
    let outcome = match executed {
        Ok(ToolOutcome::Value(output)) => WorkflowToolRunOutcome::Completed { output },
        Ok(ToolOutcome::Stream(mut stream)) => {
            let mut last: Option<JsonValue> = None;
            let mut failure: Option<ToolError> = None;
            while let Some(next) = stream.next().await {
                match next {
                    Ok(value) => {
                        if let Err(error) = crate::tools::workflow::workflow::send_owner_message(
                            ctx,
                            &input.owner.inbox,
                            serde_json::json!({
                                "kind": "report",
                                "from": from,
                                "update": value,
                            }),
                        )
                        .await
                        {
                            failure = Some(ToolError::message(error.to_string()));
                            break;
                        }
                        report_count += 1;
                        last = Some(value);
                    }
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                }
            }
            match failure {
                Some(error) => WorkflowToolRunOutcome::Failed {
                    error: normalize_tool_error(&error),
                },
                None => WorkflowToolRunOutcome::Completed {
                    output: last.unwrap_or(JsonValue::Null),
                },
            }
        }
        Ok(ToolOutcome::Authorization(_)) => WorkflowToolRunOutcome::Failed {
            error: normalize_serializable_error(
                &"A workflow tool body cannot request authorization inline.",
            ),
        },
        Err(error) => {
            if abort.is_cancelled() {
                WorkflowToolRunOutcome::Cancelled {
                    reason: Some(error.to_string()),
                }
            } else {
                WorkflowToolRunOutcome::Failed {
                    error: normalize_tool_error(&error),
                }
            }
        }
    };
    WorkflowBodyResult {
        outcome,
        report_count,
    }
}

/// The context a workflow body receives. Everything that needs the session (the sandbox, skills,
/// credentials) is unavailable: the body replays deterministically and the session belongs to the
/// turn that started it.
struct WorkflowBodyContext {
    ctx: WorkflowCtx,
    abort: CancelToken,
    from: WorkflowToolRunRef,
    owner_inbox: String,
    reply_to: String,
    session: SessionInfo,
    tool_name: String,
    call_id: String,
    /// The callable-agent snapshot the owner resolved at dispatch (`ctx.agents`).
    agents: std::collections::BTreeMap<String, WorkflowAgentMetadata>,
    channel_context: Option<Box<crate::tools::workflow::types::WorkflowToolChannelContext>>,
    /// Requester authorization (`ctx.get_token` / `ctx.require_auth`), resolved through the
    /// owning session's stream rather than a live turn context.
    authorization: SharedWorkflowBodyAuthorization,
}

impl WorkflowBodyContext {
    fn unavailable(&self, member: &str, hint: &str) -> BoxError {
        format!(
            "ctx.{member} is not available inside a workflow tool; {hint}. Tool \"{}\" runs as a durable workflow body, which only replays deterministic code.",
            self.tool_name
        )
        .into()
    }
}

impl SessionContext for WorkflowBodyContext {
    fn session(&self) -> &SessionInfo {
        &self.session
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async move {
            Err(self.unavailable("getSandbox()", "the session sandbox belongs to the turn"))
        })
    }
    fn get_skill(&self, _identifier: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        Err(self.unavailable("getSkill()", "skills are read through the session sandbox"))
    }
}

impl ToolContext for WorkflowBodyContext {
    fn channel(&self) -> adam_definitions::channel::ToolChannelInfo {
        self.channel_context
            .as_ref()
            .map(|snapshot| snapshot.channel.clone())
            .unwrap_or_default()
    }
    fn to(
        &self,
        _channel: &dyn adam_definitions::channel::ChannelExport,
        _target: JsonValue,
    ) -> Result<Box<dyn adam_definitions::channel::ToolChannelTarget>, BoxError> {
        Err(self.unavailable("to()", "use step_with_context to send from a durable step"))
    }

    fn abort(&self) -> &CancelToken {
        &self.abort
    }
    fn call_id(&self) -> &str {
        &self.call_id
    }
    fn tool_name(&self) -> &str {
        &self.tool_name
    }
    fn get_token(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        Box::pin(async move { self.authorization.get_token(provider, options).await })
    }
    fn require_auth(
        &self,
        provider: ToolAuthProvider,
        options: Option<ToolAuthOptions>,
    ) -> ToolError {
        ToolError::Authorization(self.authorization.require_auth(provider, options))
    }
}

impl WorkflowBodyContext {
    /// The delegated call one `ctx.agent()` / `ctx.ask()` makes on its owner.
    fn delegate_call(&self) -> crate::tools::workflow::agent_delegate::WorkflowDelegateCall<'_> {
        crate::tools::workflow::agent_delegate::WorkflowDelegateCall {
            ctx: &self.ctx,
            from: &self.from,
            owner_inbox: &self.owner_inbox,
            reply_to: &self.reply_to,
            abort: &self.abort,
        }
    }
}

impl WorkflowToolContext for WorkflowBodyContext {
    fn agent(
        &self,
        target: &str,
        input: AgentInput,
    ) -> BoxFuture<'_, Result<JsonValue, ToolError>> {
        self.agent_with_options(
            target,
            input,
            adam_definitions::tool::AgentSessionOptions::default(),
        )
    }
    fn agent_with_options(
        &self,
        target: &str,
        input: AgentInput,
        options: adam_definitions::tool::AgentSessionOptions,
    ) -> BoxFuture<'_, Result<JsonValue, ToolError>> {
        let target = target.to_string();
        Box::pin(async move {
            let Some(delegate) = crate::tools::workflow::agent_delegate::workflow_agent_delegate()
            else {
                return Err(ToolError::message(
                    "Agent delegation from a workflow tool requires the subagent runtime (adam-subagents).",
                ));
            };
            delegate
                .agent_with_options(self.delegate_call(), &target, input, options)
                .await
        })
    }
    fn agents(&self) -> std::collections::BTreeMap<String, WorkflowAgentMetadata> {
        self.agents.clone()
    }
    fn ask(
        &self,
        request: ToolInputRequest,
    ) -> BoxFuture<'_, Result<ToolInputResponse, ToolError>> {
        self.ask_with_options(
            request,
            adam_definitions::tool::WorkflowAskOptions::default(),
        )
    }
    fn ask_with_options(
        &self,
        request: ToolInputRequest,
        options: adam_definitions::tool::WorkflowAskOptions,
    ) -> BoxFuture<'_, Result<ToolInputResponse, ToolError>> {
        Box::pin(async move {
            if self
                .channel_context
                .as_ref()
                .and_then(|context| context.capabilities)
                .is_some_and(|capabilities| !capabilities.can_request_input())
            {
                return Ok(ToolInputResponse::unavailable());
            }
            let abort = match options.signal {
                Some(signal) => CancelToken::any([self.abort.clone(), signal]),
                None => self.abort.clone(),
            };
            if let Some(delegate) =
                crate::tools::workflow::agent_delegate::workflow_agent_delegate()
            {
                let call = crate::tools::workflow::agent_delegate::WorkflowDelegateCall {
                    abort: &abort,
                    ..self.delegate_call()
                };
                return delegate.ask(call, request).await;
            }
            if abort.is_cancelled() {
                return Ok(ToolInputResponse::cancelled());
            }
            Ok(ToolInputResponse::unavailable())
        })
    }
    fn sleep(&self, ms: u64) -> BoxFuture<'_, Result<(), ToolError>> {
        Box::pin(async move {
            let sleep = self.ctx.sleep(chrono::Duration::milliseconds(ms as i64));
            let cancelled = self.abort.cancelled();
            futures::pin_mut!(sleep, cancelled);
            match futures::future::select(cancelled, sleep).await {
                futures::future::Either::Left(_) => Err(ToolError::Cancelled),
                futures::future::Either::Right((result, _)) => {
                    result.map_err(|error| ToolError::message(error.to_string()))
                }
            }
        })
    }
    fn create_webhook(
        &self,
        options: WebhookOptions,
    ) -> Result<Box<dyn WorkflowWebhook>, ToolError> {
        Ok(Box::new(create_body_webhook(&self.ctx, options)))
    }
    fn step_with_context(
        &self,
        name: &str,
        input: JsonValue,
        body: adam_definitions::tool::WorkflowChannelStepFn,
    ) -> BoxFuture<'_, Result<JsonValue, ToolError>> {
        let Some(captured) = self.channel_context.as_deref().cloned() else {
            return Box::pin(async {
                Err(ToolError::message(
                    "This retained workflow has no native channel context.",
                ))
            });
        };
        if captured.session_id != self.session.id
            || captured.turn_id != self.session.turn.id
            || captured.call_id != self.call_id
        {
            return Box::pin(async {
                Err(ToolError::message(
                    "Workflow channel context does not belong to this original call.",
                ))
            });
        }
        let session = self.session.clone();
        let call_id = self.call_id.clone();
        let tool_name = self.tool_name.clone();
        let abort = self.abort.clone();
        let future = self.ctx.step(name, input, move |step, input| {
            let (captured, session, call_id, tool_name, abort, body) = (
                captured.clone(),
                session.clone(),
                call_id.clone(),
                tool_name.clone(),
                abort.clone(),
                body.clone(),
            );
            async move {
                // The actual current step supplies its engine. No body/global runtime fallback.
                let channel = crate::tools::channel_to::restore(
                    step.engine().clone(),
                    captured,
                    abort.clone(),
                )
                .await
                .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                let context = Arc::new(ChannelStepContext {
                    session,
                    call_id,
                    tool_name,
                    abort,
                    channel,
                });
                body(input, context)
                    .await
                    .map_err(|error| adam_workflow::StepError::Failed(error.to_string()))
            }
        });
        Box::pin(async move {
            future
                .await
                .map_err(|error| ToolError::message(error.to_string()))
        })
    }

    fn step(
        &self,
        name: &str,
        input: JsonValue,
        body: WorkflowStepFn,
    ) -> BoxFuture<'_, Result<JsonValue, ToolError>> {
        let future = self.ctx.step(name, input, move |_step, input| {
            let body = body.clone();
            async move {
                body(input)
                    .await
                    .map_err(|error| adam_workflow::StepError::Failed(error.to_string()))
            }
        });
        Box::pin(async move {
            future
                .await
                .map_err(|error| ToolError::message(error.to_string()))
        })
    }
}

/// Route path the workflow engine serves webhooks under (`WORKFLOW_WEBHOOK_ROUTE_PATTERN`).
pub const WORKFLOW_WEBHOOK_PATH_PREFIX: &str = "/.well-known/workflow/v1/webhook/";

/// `createWebhook` (`workflow-core-shim.ts`): a durable hook flagged `isWebhook`, its static
/// `respondWith` stored in the hook metadata, and its public URL minted from the deployment
/// origin.
pub fn create_body_webhook(ctx: &WorkflowCtx, options: WebhookOptions) -> BodyWebhook {
    let metadata = options
        .respond_with
        .map(|respond_with| serde_json::json!({ "respondWith": respond_with }));
    let hook = ctx.create_hook(HookOptions {
        metadata,
        is_webhook: true,
        ..HookOptions::default()
    });
    let base = crate::workflow_callback_url::callback_base_url().unwrap_or_default();
    let url = workflow_webhook_url(&base, hook.token());
    BodyWebhook { hook, url }
}

/// `${baseUrl}/.well-known/workflow/v1/webhook/${encodeURIComponent(token)}`.
pub fn workflow_webhook_url(base_url: &str, token: &str) -> String {
    format!(
        "{}{WORKFLOW_WEBHOOK_PATH_PREFIX}{}",
        base_url.trim_end_matches('/'),
        encode_uri_component(token)
    )
}

fn encode_uri_component(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => encoded.push(byte as char),
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

/// A webhook a workflow body opened.
pub struct BodyWebhook {
    hook: HookHandle,
    url: String,
}

impl WorkflowWebhook for BodyWebhook {
    fn token(&self) -> &str {
        self.hook.token()
    }
    fn url(&self) -> &str {
        &self.url
    }
    fn get_conflict(&self) -> BoxFuture<'_, Result<Option<String>, ToolError>> {
        Box::pin(async move {
            self.hook
                .get_conflict()
                .await
                .map_err(|error| ToolError::message(error.to_string()))
        })
    }
    fn next(&self) -> BoxFuture<'_, Result<WebhookRequest, ToolError>> {
        Box::pin(async move {
            let payload = self
                .hook
                .next()
                .await
                .map_err(|error| ToolError::message(error.to_string()))?;
            serde_json::from_value(payload).map_err(|error| {
                ToolError::message(format!("Malformed webhook request payload: {error}"))
            })
        })
    }
    fn dispose(&self) {
        self.hook.dispose();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mints_the_sdks_webhook_url_under_the_deployment_origin() {
        assert_eq!(
            workflow_webhook_url("https://agent.example/", "hk_abc"),
            "https://agent.example/.well-known/workflow/v1/webhook/hk_abc"
        );
        assert_eq!(
            workflow_webhook_url("", "a b/c"),
            "/.well-known/workflow/v1/webhook/a%20b%2Fc"
        );
    }
}

struct ChannelStepContext {
    session: SessionInfo,
    call_id: String,
    tool_name: String,
    abort: CancelToken,
    channel: adam_definitions::channel::ToolChannelContext,
}
impl adam_definitions::tool::WorkflowChannelStepContext for ChannelStepContext {
    fn session(&self) -> &SessionInfo {
        &self.session
    }
    fn call_id(&self) -> &str {
        &self.call_id
    }
    fn tool_name(&self) -> &str {
        &self.tool_name
    }
    fn abort(&self) -> &CancelToken {
        &self.abort
    }
    fn channel(&self) -> adam_definitions::channel::ToolChannelInfo {
        self.channel.channel.clone()
    }
    fn to(
        &self,
        channel: &dyn adam_definitions::channel::ChannelExport,
        target: JsonValue,
    ) -> Result<Box<dyn adam_definitions::channel::ToolChannelTarget>, BoxError> {
        (self.channel.to)(channel, target)
    }
}
