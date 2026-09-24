//! Preparing the trace for one dispatched child agent (`tracing/agent-invocation-coordinator.ts`).
//!
//! The coordination step that dispatches a subagent or remote agent calls
//! [`prepare_agent_invocation_trace`] before it starts the child: the returned
//! [`AgentChildTraceDispatch`] is what the child's run input carries, and the returned serialized
//! context is what the parent commits.

use adam_harness::types::SessionStateMap;
use adam_protocol::action_types::SubagentResult;
use adam_protocol::conversation::ConversationContext;
use adam_protocol::conversation::ConversationEnvironment;
use adam_protocol::instrumentation::{
    ForwardedTraceAssertion, InstrumentationDecision, apply_live_delivery_audience_ceiling,
    read_forwarded_trace_assertion,
};
use adam_protocol::session::SessionTraceContext;
use adam_protocol::{ChannelAudience, JsonObject};
use adam_tasks::workflow_tool_runs::get_blocking_workflow_tool_runs;
use adam_tracing::agent_span_id_generator::derive_agent_action_span_id;
use adam_tracing::agent_trace_state::AgentInvocationKind;
use adam_tracing::conversation_context::read_conversation_id;

use crate::agent_invocation_terminal::{invocation_error, record_nested_agent_invocation_terminal};
use crate::agent_trace_context_store::{
    RecordNestedAgentInvocationInput, read_action_trace_context, read_task_action_trace,
    read_turn_trace_context, record_action_invocation_kind, record_nested_agent_invocation,
};

/// What the dispatching step hands the child run (`AgentChildTraceDispatch`).
#[derive(Clone, Debug)]
pub struct AgentChildTraceDispatch {
    pub conversation_id: Option<String>,
    pub origin_audience: ChannelAudience,
    pub parent_trace_context: Option<SessionTraceContext>,
}

/// One dispatched agent invocation's identity.
#[derive(Clone, Debug)]
pub struct AgentInvocationIdentity {
    pub call_id: String,
    pub kind: AgentInvocationKind,
    pub name: String,
}

/// `prepareAgentInvocationTrace`'s input.
pub struct PrepareAgentInvocationTraceInput<'a> {
    pub conversation: Option<&'a ConversationContext>,
    pub invocation: AgentInvocationIdentity,
    /// The workflow run id that owns this dispatch, used to find the parent action.
    pub owner_id: &'a str,
    pub serialized_context: &'a JsonObject,
    pub session_id: &'a str,
    pub session_state: Option<&'a SessionStateMap>,
    pub start_time_ms: f64,
    pub task_id: Option<&'a str>,
    pub turn_id: &'a str,
}

/// The prepared dispatch plus the serialized context the parent must commit.
pub struct PreparedAgentInvocationTrace {
    pub dispatch: AgentChildTraceDispatch,
    pub serialized_context: JsonObject,
    invocation_call_id: String,
    session_id: String,
    turn_id: String,
}

impl PreparedAgentInvocationTrace {
    /// Records the failure terminal for a dispatch that never reached a child (`fail`).
    pub fn fail(&self, result: &SubagentResult, now_ms: f64) -> JsonObject {
        record_nested_agent_invocation_terminal(
            &self.invocation_call_id,
            &self.serialized_context,
            &self.session_id,
            adam_tracing::agent_trace_state::AgentActionTraceTerminalState {
                accepted_at_ms: Some(now_ms),
                error: Some(invocation_error(result.output())),
                outcome: adam_instrumentation::lifecycle::InstrumentationActionOutcome::Failed,
                usage: None,
            },
            Some(&self.turn_id),
        )
    }
}

pub fn prepare_agent_invocation_trace(
    input: PrepareAgentInvocationTraceInput<'_>,
) -> PreparedAgentInvocationTrace {
    let conversation_id = read_conversation_id(
        input
            .serialized_context
            .get(adam_context::keys::CONVERSATION_ID_KEY.name())
            .and_then(serde_json::Value::as_str),
    );
    let task_action = input.task_id.and_then(|task_id| {
        read_task_action_trace(input.serialized_context, input.session_id, task_id)
    });
    let parent_action_call_id = match input.task_id {
        None => get_blocking_workflow_tool_runs(input.session_state, None)
            .unwrap_or_default()
            .into_iter()
            .find(|run| run.address.run_id == input.owner_id)
            .map(|run| run.call_id),
        Some(_) => task_action.as_ref().map(|action| action.call_id.clone()),
    };
    let turn_id = task_action
        .as_ref()
        .map(|action| action.turn_id.clone())
        .unwrap_or_else(|| input.turn_id.to_string());
    let parent_turn_context =
        read_turn_trace_context(input.serialized_context, input.session_id, &turn_id);
    let live_audience = input
        .conversation
        .map(|conversation| conversation.audience)
        .unwrap_or(ChannelAudience::Unknown);
    let environment = input
        .conversation
        .map(|conversation| conversation.environment)
        .unwrap_or(ConversationEnvironment::Production);
    let outer_trace = parent_action_call_id
        .as_ref()
        .and_then(|call_id| {
            read_action_trace_context(
                input.serialized_context,
                input.session_id,
                &turn_id,
                call_id,
            )
        })
        .or(parent_turn_context);
    let output_decision = outer_trace
        .as_ref()
        .and_then(|trace| trace.decision)
        .map(|decision| {
            apply_live_delivery_audience_ceiling(
                decision,
                live_audience,
                outer_trace
                    .as_ref()
                    .and_then(|trace| trace.forwarded_trace_policy)
                    .as_ref(),
                environment,
            )
        });

    let serialized_context = match &parent_action_call_id {
        None => input.serialized_context.clone(),
        Some(parent_call_id) if parent_call_id == &input.invocation.call_id => {
            record_action_invocation_kind(
                input.serialized_context,
                input.session_id,
                &turn_id,
                &input.invocation.call_id,
                input.invocation.kind,
            )
        }
        Some(parent_call_id) => record_nested_agent_invocation(RecordNestedAgentInvocationInput {
            call_id: &input.invocation.call_id,
            kind: input.invocation.kind,
            name: &input.invocation.name,
            outer_call_id: parent_call_id,
            record_outputs: matches!(
                output_decision,
                Some(InstrumentationDecision::Record {
                    record_outputs: true,
                    ..
                })
            ),
            serialized_context: input.serialized_context,
            session_id: input.session_id,
            span_id: &derive_agent_action_span_id(
                input.session_id,
                &turn_id,
                &input.invocation.call_id,
            ),
            start_time_ms: input.start_time_ms,
            turn_id: &turn_id,
        }),
    };

    let caller_trace_context = read_action_trace_context(
        &serialized_context,
        input.session_id,
        &turn_id,
        &input.invocation.call_id,
    );
    let stored_parent_trace_context = caller_trace_context.or(outer_trace);
    let forwarded_trace_policy: Option<ForwardedTraceAssertion> = stored_parent_trace_context
        .as_ref()
        .and_then(|context| context.forwarded_trace_policy)
        .map(|policy| {
            read_forwarded_trace_assertion(Some(
                &serde_json::to_value(policy).expect("assertion serializes"),
            ))
            .expect("a present assertion always reads")
        });
    let parent_trace_context = stored_parent_trace_context.map(|context| match context.decision {
        None => context,
        Some(decision) => SessionTraceContext {
            decision: Some(apply_live_delivery_audience_ceiling(
                decision,
                live_audience,
                forwarded_trace_policy.as_ref(),
                environment,
            )),
            ..context
        },
    });

    PreparedAgentInvocationTrace {
        dispatch: AgentChildTraceDispatch {
            conversation_id,
            origin_audience: forwarded_trace_policy
                .map(|policy| policy.origin_audience)
                .unwrap_or(live_audience),
            parent_trace_context,
        },
        invocation_call_id: input.invocation.call_id.clone(),
        session_id: input.session_id.to_string(),
        turn_id,
        serialized_context,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_context_without_trace_state_still_dispatches() {
        let serialized = JsonObject::new();
        let prepared = prepare_agent_invocation_trace(PrepareAgentInvocationTraceInput {
            conversation: None,
            invocation: AgentInvocationIdentity {
                call_id: "call-1".into(),
                kind: AgentInvocationKind::SubagentCall,
                name: "researcher".into(),
            },
            owner_id: "run-1",
            serialized_context: &serialized,
            session_id: "s1",
            session_state: None,
            start_time_ms: 0.0,
            task_id: None,
            turn_id: "t1",
        });
        assert!(prepared.dispatch.parent_trace_context.is_none());
        assert_eq!(prepared.dispatch.origin_audience, ChannelAudience::Unknown);
        assert!(prepared.serialized_context.is_empty());
    }
}
