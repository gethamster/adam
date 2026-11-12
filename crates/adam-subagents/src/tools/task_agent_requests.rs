//! Applying one workflow-owned agent request to the parent session
//! (`execution/tools/subagent/task-agent-requests.ts`).
//!
//! `agent-invoke` spawns the child with parent-owned material and `agent-settled` releases the
//! handle. Child authorization and HITL ride their own task envelope arms.

use adam_harness::types::HarnessSession;
use adam_protocol::{StreamEventBody, WorkflowToolAgentRequest};

use crate::tools::invoke_step::{SettledTaskAgentInvocation, settle_task_agent_invocation};

/// One agent request delivered from a workflow tool run to its owning session.
#[derive(Clone, Debug, PartialEq)]
pub struct AgentRequestDelivery {
    pub owner_id: String,
    /// The run's reply hook.
    pub reply_to: String,
    pub request: WorkflowToolAgentRequest,
    pub task_id: Option<String>,
}

/// What applying one request left for the owner to do.
#[derive(Clone, Debug, PartialEq)]
pub enum AppliedTaskAgentRequest {
    /// `agent-settled`: the handle was released; emit `completion` and acknowledge `reply_to`.
    Settled {
        settled: bool,
        completion: Option<StreamEventBody>,
        session: HarnessSession,
        /// The `agent-settled` acknowledgement the run is waiting on.
        acknowledge: String,
    },
    /// `agent-invoke`: the caller must run [`crate::tools::invoke_step::dispatch_agent_invocation`]
    /// with the owner-held material this crate cannot reach from here.
    Invoke {
        invocation_id: String,
        input: adam_protocol::InternalAgentInput,
        reply_to: String,
    },
    Checkpoint {
        checkpoint: adam_protocol::LocalAllowanceCheckpoint,
    },
}

/// Applies the settlement half of one workflow-owned agent request.
///
/// The dispatch half needs the durable step's own context and runtime handles, so it is returned
/// as [`AppliedTaskAgentRequest::Invoke`] for the session's coordination step to perform.
pub fn apply_task_agent_request(
    delivery: &AgentRequestDelivery,
    session: &HarnessSession,
    usage_accounted: bool,
) -> AppliedTaskAgentRequest {
    match &delivery.request {
        WorkflowToolAgentRequest::AgentSettled { result } => {
            let SettledTaskAgentInvocation {
                settled,
                completion,
                session,
            } = settle_task_agent_invocation(
                &delivery.owner_id,
                result,
                session,
                delivery.task_id.as_deref(),
                usage_accounted,
            );
            AppliedTaskAgentRequest::Settled {
                settled,
                completion,
                session,
                acknowledge: result.call_id.clone(),
            }
        }
        WorkflowToolAgentRequest::AgentInvoke {
            input,
            invocation_id,
        } => AppliedTaskAgentRequest::Invoke {
            invocation_id: invocation_id.clone(),
            input: input.clone(),
            reply_to: delivery.reply_to.clone(),
        },
        WorkflowToolAgentRequest::AllowanceCheckpoint { checkpoint } => {
            AppliedTaskAgentRequest::Checkpoint {
                checkpoint: checkpoint.clone(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    //! Port of `execution/tools/subagent/task-agent-requests.test.ts`.

    use super::*;
    use adam_harness::handles::store::{AgentAddress, AgentHandle, AgentIdentity, write_handles};
    use adam_protocol::{
        AgentTurnOutcome, AgentTurnResult, SubagentChildResult, TokenUsage, UserContent,
    };

    fn session() -> HarnessSession {
        let session = HarnessSession {
            continuation_token: "http:parent".into(),
            session_id: "parent-session".into(),
            ..Default::default()
        };
        write_handles(
            &session,
            vec![AgentHandle::Claimed {
                identity: AgentIdentity {
                    id: "ag_writer:abc".into(),
                    name: "writer".into(),
                    node_id: "node-1".into(),
                },
                operation_id: "op-1".into(),
                call_id: Some("call-1".into()),
                address: AgentAddress::Local {
                    session_id: "child-1".into(),
                    continuation_token: "subagent:parent:call-1".into(),
                },
                owner_id: "task_1".into(),
            }],
        )
        .expect("handles")
    }

    /// eve: "reuses the settlement step's flushed trace context during workflow replay". eve
    /// needs a mocked cache because `settleTaskAgentInvocationStep` is itself an async durable
    /// step whose result the workflow engine memoizes on replay. `apply_task_agent_request` has
    /// no async step of its own: it is a pure function of `(delivery, session)`, so calling it
    /// twice with identical inputs is trivially safe to replay without any separate cache.
    #[test]
    fn applying_the_same_delivery_twice_replays_identically() {
        let delivery = AgentRequestDelivery {
            owner_id: "task_1".into(),
            reply_to: "run-hook".into(),
            request: WorkflowToolAgentRequest::AgentInvoke {
                input: adam_protocol::InternalAgentInput {
                    model: None,
                    agent_id: None,
                    message: UserContent::Text("go".into()),
                    output_schema: None,
                    target: "writer".into(),
                },
                invocation_id: "call-1".into(),
            },
            task_id: Some("task_1".into()),
        };
        let session = session();
        let first = apply_task_agent_request(&delivery, &session, false);
        let replay = apply_task_agent_request(&delivery, &session, false);
        assert_eq!(first, replay);
    }

    #[test]
    fn an_invoke_request_is_handed_back_for_dispatch() {
        let applied = apply_task_agent_request(
            &AgentRequestDelivery {
                owner_id: "task_1".into(),
                reply_to: "run-hook".into(),
                request: WorkflowToolAgentRequest::AgentInvoke {
                    input: adam_protocol::InternalAgentInput {
                        model: None,
                        agent_id: None,
                        message: UserContent::Text("go".into()),
                        output_schema: None,
                        target: "writer".into(),
                    },
                    invocation_id: "call-1".into(),
                },
                task_id: Some("task_1".into()),
            },
            &session(),
            false,
        );
        assert_eq!(
            applied,
            AppliedTaskAgentRequest::Invoke {
                invocation_id: "call-1".into(),
                input: adam_protocol::InternalAgentInput {
                    model: None,
                    agent_id: None,
                    message: UserContent::Text("go".into()),
                    output_schema: None,
                    target: "writer".into(),
                },
                reply_to: "run-hook".into(),
            }
        );
    }

    #[test]
    fn a_settlement_releases_the_handle_and_acknowledges_the_run() {
        let applied = apply_task_agent_request(
            &AgentRequestDelivery {
                owner_id: "task_1".into(),
                reply_to: "run-hook".into(),
                request: WorkflowToolAgentRequest::AgentSettled {
                    result: SubagentChildResult {
                        local_allowance_checkpoint: None,
                        background_task: None,
                        call_id: "call-1".into(),
                        is_error: None,
                        kind: Default::default(),
                        origin: Default::default(),
                        outcome: AgentTurnOutcome::Terminal {
                            result: AgentTurnResult::Succeeded {
                                output: serde_json::json!("done"),
                            },
                            usage_delta: TokenUsage {
                                cache_read_tokens: 0,
                                cache_write_tokens: 0,
                                cost_usd: None,
                                input_tokens: 0,
                                output_tokens: 0,
                            },
                        },
                        output: serde_json::json!("done"),
                        subagent_name: "writer".into(),
                        usage: None,
                    },
                },
                task_id: None,
            },
            &session(),
            false,
        );
        match applied {
            AppliedTaskAgentRequest::Settled {
                settled,
                completion,
                acknowledge,
                session,
            } => {
                assert!(settled);
                assert_eq!(acknowledge, "call-1");
                assert!(completion.is_some());
                assert!(
                    adam_harness::handles::query::read_agent_handles(session.state.as_ref())
                        .is_empty()
                );
            }
            other => panic!("unexpected outcome {other:?}"),
        }
    }
}
