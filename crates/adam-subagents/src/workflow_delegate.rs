//! The owner-side implementation of `ctx.agent()` and `ctx.ask()` inside a workflow tool body
//! (`execution/tools/subagent/invoke-agent.ts` as `body.ts` reaches it).
//!
//! `adam-session` declares the seam ([`adam_session::tools::workflow::agent_delegate`]) because
//! the body lives there; the protocol itself is subagent-tier, so it is implemented here and
//! installed process-wide at boot.

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_definitions::tool::{AgentInput, ToolError, ToolInputRequest, ToolInputResponse};
use adam_protocol::{InternalAgentInput, JsonValue, WorkflowToolRequest};
use adam_session::tools::workflow::agent_delegate::{
    WorkflowAgentDelegate, WorkflowDelegateCall, set_workflow_agent_delegate,
};
use adam_session::tools::workflow::workflow::send_owner_message;

use crate::tools::invoke_agent::{InvokeAgentError, invoke_agent};

/// The installed delegate.
#[derive(Clone, Copy, Debug, Default)]
pub struct SubagentWorkflowDelegate;

impl WorkflowAgentDelegate for SubagentWorkflowDelegate {
    fn agent<'a>(
        &'a self,
        call: WorkflowDelegateCall<'a>,
        target: &'a str,
        input: AgentInput,
    ) -> BoxFuture<'a, Result<JsonValue, ToolError>> {
        self.agent_with_options(
            call,
            target,
            input,
            adam_definitions::tool::AgentSessionOptions::default(),
        )
    }
    fn agent_with_options<'a>(
        &'a self,
        call: WorkflowDelegateCall<'a>,
        target: &'a str,
        input: AgentInput,
        options: adam_definitions::tool::AgentSessionOptions,
    ) -> BoxFuture<'a, Result<JsonValue, ToolError>> {
        Box::pin(async move {
            let invocation = InternalAgentInput {
                model: options
                    .model
                    .clone()
                    .map(serde_json::to_value)
                    .transpose()
                    .map_err(ToolError::other)?,
                agent_id: input
                    .agent_id
                    .clone()
                    .filter(|agent_id| !agent_id.trim().is_empty()),
                message: input.message.clone(),
                output_schema: input.output_schema.clone(),
                target: target.to_string(),
            };
            // The shared `subagentToolExecuteWorkflow` body delegates to the agent its own tool
            // name selects, and owns the invocation id (the tool call id itself) so the reserved
            // handle, the child's result and the owning task's outcome all bind by it. An
            // authored body calling `ctx.agent("other", ...)` may call many times per tool call,
            // so it keeps eve's `{callId}:{replyHook}` form instead.
            let invocation_id = (target == call.from.tool_name).then(|| call.from.call_id.clone());
            invoke_agent(call, invocation, invocation_id)
                .await
                .map_err(|error| match error {
                    InvokeAgentError::Message(message) => ToolError::message(message),
                    InvokeAgentError::Thrown(value) => ToolError::Other(Box::new(
                        adam_session::workflow_errors::ThrownValue(value),
                    )),
                })
        })
    }

    fn ask<'a>(
        &'a self,
        call: WorkflowDelegateCall<'a>,
        request: ToolInputRequest,
    ) -> BoxFuture<'a, Result<ToolInputResponse, ToolError>> {
        Box::pin(async move {
            // The run's own reply hook carries the answer; the owner normalizes the question into
            // an `input.requested` batch on the parent stream and routes the response back here.
            // No `requestCoordinates`: that field's absence is what marks this a bare `ctx.ask()`
            // hook rather than a routed descendant session's own request (`ask.ts`'s `ask()`
            // never sets it; `session-workflow-tool-run.ts` keys the `answerHook` branch off its
            // absence).
            let replies = call
                .ctx
                .create_hook_unless_cancelled(
                    adam_workflow::HookOptions::default(),
                    call.abort.is_cancelled(),
                )
                .ok_or(ToolError::Cancelled)?;
            let message = serde_json::json!({
                "kind": "request",
                "from": call.from,
                "replyTo": replies.token(),
                "request": WorkflowToolRequest::Ask {
                    request: adam_protocol::ToolInputRequest {
                        allow_freeform: request.allow_freeform,
                        display: request.display,
                        options: request.options.clone(),
                        prompt: request.prompt.clone(),
                    },
                },
            });
            let result = async {
                send_owner_message(call.ctx, call.owner_inbox, message)
                    .await
                    .map_err(|error| ToolError::message(error.to_string()))?;
                read_ask_answer(&call, &replies).await
            }
            .await;
            replies.dispose();
            result
        })
    }
}

async fn read_ask_answer(
    call: &WorkflowDelegateCall<'_>,
    replies: &adam_workflow::HookHandle,
) -> Result<ToolInputResponse, ToolError> {
    use futures::FutureExt as _;

    let answer = if call.from.execution == adam_protocol::WorkflowToolExecution::Blocking {
        let received = {
            let answer = replies.next().fuse();
            let cancelled = call.abort.cancelled().fuse();
            futures::pin_mut!(answer, cancelled);
            futures::select_biased! {
                answer = answer => Some(answer),
                () = cancelled => None,
            }
        };
        match received {
            Some(answer) => answer,
            None => {
                // The owning inbox orders this withdrawal with answers already admitted there.
                // Keep waiting for its answer or its existing null acknowledgement; the signal
                // alone cannot decide which won or dispose the answer hook.
                withdraw_ask(call, replies.token()).await?;
                replies.next().await
            }
        }
    } else {
        // Background tasks retain their independent owner and cancellation lifecycle.
        replies.next().await
    }
    .map_err(|error| ToolError::message(error.to_string()))?;
    if answer.is_null() && call.from.execution == adam_protocol::WorkflowToolExecution::Blocking {
        return Err(ToolError::Cancelled);
    }
    serde_json::from_value(answer)
        .map_err(|_| ToolError::message("Invalid workflow answer response."))
}

async fn withdraw_ask(call: &WorkflowDelegateCall<'_>, reply_to: &str) -> Result<(), ToolError> {
    use adam_protocol::{
        InputRequestKind, InputResolution, InputResolutionOutcome, InputResolvedData,
    };

    let event = adam_protocol::SubagentAuthorizationEventHookPayload {
        input_source: None,
        call_id: call.from.call_id.clone(),
        child_session_id: call.from.run_id.clone(),
        event: adam_protocol::SubagentAuthorizationEvent::InputResolved(InputResolvedData {
            resolutions: vec![InputResolution {
                kind: InputRequestKind::Question,
                outcome: InputResolutionOutcome::Ignored,
                request_id: reply_to.into(),
                response: None,
            }],
            sequence: call.from.sequence,
            step_index: call.from.step_index,
            turn_id: call.from.turn_id.clone(),
        }),
        kind: Default::default(),
        subagent_name: call.from.tool_name.clone(),
    };
    send_owner_message(
        call.ctx,
        call.owner_inbox,
        serde_json::json!({
            "kind":"request", "from":call.from, "replyTo":reply_to,
            "request":WorkflowToolRequest::Authorization { event }
        }),
    )
    .await
    .map_err(|error| ToolError::message(error.to_string()))
}

/// Installs the delegate process-wide. Called by [`crate::runtime::install_subagent_runtime`].
pub fn install_workflow_agent_delegate() {
    set_workflow_agent_delegate(Arc::new(SubagentWorkflowDelegate));
}

#[cfg(test)]
mod ask_tests {
    use super::*;
    use adam_definitions::context::CancelToken;
    use adam_workflow::{
        Engine, EngineConfig, MemoryStore, RunStatus, StartOptions, WorkflowRegistry,
    };
    use serde_json::json;

    #[tokio::test]
    async fn cancelled_ask_refuses_before_creating_a_reply_hook_or_publishing() {
        let registry = WorkflowRegistry::new();
        registry.register_fn("workflow//tests//cancelledAsk", |ctx, _| {
            Box::pin(async move {
                let from = serde_json::from_value(json!({
                    "callId": "ask-call", "execution": "blocking", "input": {},
                    "runId": ctx.run_id(), "sequence": 0, "stepIndex": 0,
                    "toolName": "questions", "turnId": "ask-turn"
                }))
                .unwrap();
                // The linked execution signal is cancelled after constructing the future.
                let parent = CancelToken::new();
                let abort = CancelToken::any([parent.clone()]);
                let pending = SubagentWorkflowDelegate.ask(
                    WorkflowDelegateCall {
                        ctx: &ctx,
                        from: &from,
                        owner_inbox: "missing-owner",
                        reply_to: "control-is-not-an-answer-hook",
                        abort: &abort,
                    },
                    ToolInputRequest {
                        allow_freeform: Some(true),
                        display: None,
                        options: None,
                        prompt: "Should never be published".into(),
                    },
                );
                parent.cancel();
                assert!(matches!(pending.await, Err(ToolError::Cancelled)));
                Ok(json!({"cancelled": true}))
            })
        });
        let engine = Engine::new(
            Arc::new(MemoryStore::new()),
            registry,
            EngineConfig {
                park_after: std::time::Duration::ZERO,
                ..EngineConfig::for_deployment("build:test")
            },
        );
        let run = engine
            .start(
                "workflow//tests//cancelledAsk",
                JsonValue::Null,
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.execute_once(run.run_id()).await.unwrap();
        assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
        assert_eq!(
            run.return_value().await.unwrap(),
            json!({"cancelled": true})
        );
        assert!(
            engine
                .store()
                .list_hooks(run.run_id())
                .await
                .unwrap()
                .is_empty()
        );
        let events = adam_workflow::store::load_all_events(engine.store().as_ref(), run.run_id())
            .await
            .unwrap();
        assert!(events.iter().all(|event| {
            !serde_json::to_string(event)
                .unwrap()
                .contains("resumeOwnerHook")
        }));
    }

    #[tokio::test]
    async fn an_accepted_answer_survives_later_cancellation_and_native_replay() {
        let registry = WorkflowRegistry::new();
        let abort = CancelToken::new();
        let signal = abort.clone();
        let original_body = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let use_original_body = original_body.clone();
        registry.register_fn("workflow//tests//answeredAsk", move |ctx, _| {
            let abort = signal.clone();
            let original_body = use_original_body.clone();
            Box::pin(async move {
                let from = serde_json::from_value(json!({
                    "callId": "ask-call", "execution": "blocking", "input": {},
                    "runId": ctx.run_id(), "sequence": 0, "stepIndex": 0,
                    "toolName": "questions", "turnId": "ask-turn"
                }))
                .unwrap();
                let request = ToolInputRequest {
                    allow_freeform: Some(true),
                    display: None,
                    options: None,
                    prompt: "Choose".into(),
                };
                // Retain the exact pre-fix hook/send operation order, then replay it through
                // the current delegate. An upgrade must not insert an admission journal step.
                if original_body.load(std::sync::atomic::Ordering::Acquire) {
                    let replies = ctx.create_hook(adam_workflow::HookOptions::default());
                    send_owner_message(
                        &ctx,
                        "missing-owner",
                        json!({
                            "kind":"request", "from":from, "replyTo":replies.token(),
                            "request":WorkflowToolRequest::Ask { request }
                        }),
                    )
                    .await?;
                    let answer = replies.next().await?;
                    replies.dispose();
                    return Ok(answer);
                }
                let answer = SubagentWorkflowDelegate
                    .ask(
                        WorkflowDelegateCall {
                            ctx: &ctx,
                            from: &from,
                            owner_inbox: "missing-owner",
                            reply_to: "control-is-not-an-answer-hook",
                            abort: &abort,
                        },
                        request,
                    )
                    .await
                    .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                Ok(serde_json::to_value(answer).unwrap())
            })
        });
        let engine = Engine::new(
            Arc::new(MemoryStore::new()),
            registry,
            EngineConfig {
                park_after: std::time::Duration::ZERO,
                ..EngineConfig::for_deployment("build:test")
            },
        );
        let run = engine
            .start(
                "workflow//tests//answeredAsk",
                JsonValue::Null,
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.execute_once(run.run_id()).await.unwrap();
        let hooks = engine.store().list_hooks(run.run_id()).await.unwrap();
        assert_eq!(hooks.len(), 1);
        let accepted = json!({"text":"yes", "responder":{
            "authenticator":"test", "principalId":"answerer", "principalType":"user"
        }});
        engine
            .resume_hook(&hooks[0].token, accepted.clone())
            .await
            .unwrap();
        original_body.store(false, std::sync::atomic::Ordering::Release);
        abort.cancel();
        engine.execute_once(run.run_id()).await.unwrap();
        assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
        assert_eq!(run.return_value().await.unwrap(), accepted);
        let events = adam_workflow::store::load_all_events(engine.store().as_ref(), run.run_id())
            .await
            .unwrap();
        // A late cancellation may request withdrawal while the accepted answer is replaying.
        // It must preserve that answer and never publish the original question again.
        assert_eq!(events.iter().filter(|event| matches!(&event.data,
            adam_workflow::model::EventData::StepCreated { step_name, input }
                if step_name == "resumeOwnerHook" && input["message"]["request"]["kind"] == "ask"
        )).count(), 1);
    }
}

/// The subagent-tier [`adam_session::tasks::parent::steer_seam::BackgroundAgentSteerer`].
struct SubagentBackgroundAgentSteerer;

impl adam_session::tasks::parent::steer_seam::BackgroundAgentSteerer
    for SubagentBackgroundAgentSteerer
{
    fn steer<'a>(
        &'a self,
        ctx: &'a adam_context::SharedContext,
        handle: &'a adam_harness::handles::store::AgentHandle,
        call_id: &'a str,
        input: &'a adam_protocol::JsonObject,
        session: &'a adam_harness::types::HarnessSession,
    ) -> adam_definitions::BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            use crate::child_runtime::ChildRuntimeFactory as _;
            let Some(config) = crate::runtime::installed_subagent_tier_config() else {
                return Err("The subagent runtime is not installed.".into());
            };
            let bindings = crate::child_binding::ChildBindingLog::for_parent(
                &config.engine,
                &session.session_id,
            )
            .map_err(|_| "Private child binding storage is unavailable.".to_string())?;
            crate::tools::steer::steer_background_agent(
                ctx,
                handle,
                call_id,
                input,
                session,
                config.child_runtime(None, None),
                config.http.as_ref(),
                Some(&bindings),
            )
            .await
        })
    }
}

/// Registers the process-wide background-agent steerer. Called once at boot.
pub fn install_background_agent_steerer() {
    adam_session::tasks::parent::steer_seam::set_background_agent_steerer(std::sync::Arc::new(
        SubagentBackgroundAgentSteerer,
    ));
}
