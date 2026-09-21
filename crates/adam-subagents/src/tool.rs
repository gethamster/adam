//! Building the [`RunInput`] of one delegated subagent child run (`subagents/tool.ts`).

use adam_channel::adapter::ChannelAdapter;
use adam_channel::instrumentation::ChannelInstrumentationProjection;
use adam_channel::runtime::{RunInput, RunInputMessage};
use adam_harness::types::HarnessSession;
use adam_protocol::{
    ActivityObserverConfig, ConversationContext, JsonObject, JsonValue, RunMode,
    RuntimeAgentDispatchRequest, SessionAuthContext, SessionCapabilities, UserContent,
};
use adam_runtime::graph::ResolvedAgentGraphBundle;
use adam_session::session::mint_subagent_continuation_token;

use crate::invocation::{
    SubagentInputFormatKind, SubagentParentContext, format_subagent_input,
    normalize_requested_output_schema,
};
use crate::token_budget::resolve_remaining_session_token_limits;

/// Where the child's synthesized prompt and default output schema come from.
#[derive(Clone, Debug, PartialEq)]
pub enum SubagentInputSource {
    /// A declared local subagent; its authored description is prepended to the child prompt.
    Local {
        description: String,
        output_schema: Option<JsonObject>,
    },
    /// The root agent delegating to itself (`agent`).
    Runtime { output_schema: Option<JsonObject> },
}

impl SubagentInputSource {
    pub fn output_schema(&self) -> Option<&JsonObject> {
        match self {
            SubagentInputSource::Local { output_schema, .. }
            | SubagentInputSource::Runtime { output_schema } => output_schema.as_ref(),
        }
    }
    pub fn is_runtime(&self) -> bool {
        matches!(self, SubagentInputSource::Runtime { .. })
    }
}

/// Result of [`build_subagent_run_input`].
///
/// Exposes the derived `child_continuation_token` alongside the [`RunInput`] so dispatch sites
/// never re-derive the token from `(call_id, parent_session_id)` on their own.
pub struct SubagentRunInputBuild {
    pub child_continuation_token: String,
    pub run_input: RunInput,
}

impl std::fmt::Debug for SubagentRunInputBuild {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubagentRunInputBuild")
            .field("child_continuation_token", &self.child_continuation_token)
            .finish_non_exhaustive()
    }
}

/// Everything a dispatch site supplies to build one child run.
pub struct BuildSubagentRunInput<'a> {
    pub action: &'a RuntimeAgentDispatchRequest,
    /// The delegating turn's principal. `None` means the request ran with no credentials.
    pub auth: Option<SessionAuthContext>,
    /// Parent's session capabilities. Forwarded verbatim so HITL readiness flows transparently
    /// down through a subagent chain.
    pub capabilities: Option<SessionCapabilities>,
    pub channel_metadata: Option<ChannelInstrumentationProjection>,
    /// Parent's immutable conversation classification.
    pub inherited_conversation: Option<ConversationContext>,
    /// Number of local subagent calls dispatched in this batch. The parent's remaining token
    /// quota is split evenly across them so parallel children are collectively, not individually,
    /// bounded by it. Remote agents run under their own deployment's limits and are not counted.
    pub fanout_size: u32,
    pub initiator_auth: Option<SessionAuthContext>,
    /// Runtime graph used to detect whether this declared child selected the dispatching parent's
    /// sandbox. Absence means no inheritance.
    pub graph: Option<&'a ResolvedAgentGraphBundle>,
    /// Durable session identity of the sandbox currently used by the parent.
    pub sandbox_session_id: Option<String>,
    pub self_agent: bool,
    pub parent: &'a SubagentParentContext,
    pub activity_observer: Option<ActivityObserverConfig>,
    pub session: &'a HarnessSession,
    pub source: &'a SubagentInputSource,
    /// Owning task when this child starts from a background workflow tool.
    pub task_id: Option<String>,
    /// The adapter registry entry for [`crate::adapter_state::SUBAGENT_ADAPTER_KIND`], so the child run carries live
    /// behavior instead of a bare discriminator.
    pub adapter: ChannelAdapter,
}

/// Builds the [`RunInput`] for one delegated subagent child run.
pub fn build_subagent_run_input(input: BuildSubagentRunInput<'_>) -> SubagentRunInputBuild {
    let BuildSubagentRunInput {
        action,
        auth,
        capabilities,
        channel_metadata,
        inherited_conversation,
        initiator_auth,
        session,
        source,
        ..
    } = input;

    let (call_id, node_id, subagent_name, action_input) = read_dispatch_action(action);

    let child_continuation_token =
        mint_subagent_continuation_token(&format!("{}:{call_id}", session.session_id));

    let inherited_limits = resolve_remaining_session_token_limits(session, input.fanout_size);
    let requested_output_schema =
        normalize_requested_output_schema(action_input.get("outputSchema"));

    let mut adapter_state = JsonObject::new();
    adapter_state.insert("callId".into(), JsonValue::String(call_id.to_string()));
    adapter_state.insert(
        "parentContinuationToken".into(),
        JsonValue::String(
            input
                .parent
                .continuation_token
                .clone()
                .unwrap_or_else(|| session.continuation_token.clone()),
        ),
    );
    adapter_state.insert(
        "parentSessionId".into(),
        JsonValue::String(session.session_id.clone()),
    );
    adapter_state.insert(
        "subagentName".into(),
        JsonValue::String(subagent_name.to_string()),
    );
    if let Some(task_id) = &input.task_id {
        adapter_state.insert("taskId".into(), JsonValue::String(task_id.clone()));
    }
    let shares_sandbox = input.self_agent || node_inherits_parent_sandbox(input.graph, node_id);
    if shares_sandbox {
        if let Some(sandbox_state) = &session.sandbox_state {
            adapter_state.insert(
                "parentSandboxState".into(),
                serde_json::to_value(sandbox_state).unwrap_or(JsonValue::Null),
            );
        }
        adapter_state.insert(
            "sandboxSessionId".into(),
            JsonValue::String(
                input
                    .sandbox_session_id
                    .clone()
                    .unwrap_or_else(|| session.session_id.clone()),
            ),
        );
    }

    let message = format_subagent_call_input_message(action_input, subagent_name, source);
    let run_input = RunInput {
        adapter: input.adapter.with_state(adapter_state),
        task_id: input.task_id.clone(),
        channel_name: None,
        channel_metadata,
        inherited_conversation,
        delivery: None,
        auth,
        audience_auth: None,
        capabilities,
        request_id: None,
        title: None,
        callback: None,
        activity_observer: input.activity_observer,
        continuation_token: Some(child_continuation_token.clone()),
        continuation_conflict_command: None,
        initiator_auth: Some(initiator_auth),
        input: RunInputMessage {
            message: Some(UserContent::Text(message)),
            context: None,
            output_schema: requested_output_schema.or_else(|| source.output_schema().cloned()),
            client_context: None,
        },
        mode: RunMode::Conversation,
        conversation_id: input.parent.conversation_id.clone(),
        parent: input.parent.lineage.clone(),
        parent_trace_context: input.parent.trace_context.clone(),
        limits: Some(inherited_limits),
        external_invocation: None,
    };

    SubagentRunInputBuild {
        child_continuation_token,
        run_input,
    }
}

/// `(call_id, node_id, delegation name, input)` of one agent dispatch request.
pub fn read_dispatch_action(
    action: &RuntimeAgentDispatchRequest,
) -> (&str, &str, &str, &JsonObject) {
    match action {
        RuntimeAgentDispatchRequest::SubagentCall {
            call_id,
            node_id,
            subagent_name,
            input,
            ..
        } => (call_id, node_id, subagent_name, input),
        RuntimeAgentDispatchRequest::RemoteAgentCall {
            call_id,
            node_id,
            remote_agent_name,
            input,
            ..
        } => (call_id, node_id, remote_agent_name, input),
    }
}

/// The model-visible `name` of one agent dispatch request (the tool it was called through).
pub fn dispatch_action_name(action: &RuntimeAgentDispatchRequest) -> &str {
    match action {
        RuntimeAgentDispatchRequest::SubagentCall { name, .. }
        | RuntimeAgentDispatchRequest::RemoteAgentCall { name, .. } => name,
    }
}

/// The `message` field of a dispatch action's model-facing input, defaulting to the empty string.
pub fn read_subagent_message(input: &JsonObject) -> &str {
    match input.get("message") {
        Some(JsonValue::String(message)) => message,
        _ => "",
    }
}

fn node_inherits_parent_sandbox(graph: Option<&ResolvedAgentGraphBundle>, node_id: &str) -> bool {
    graph
        .and_then(|graph| graph.nodes_by_node_id.get(node_id))
        .is_some_and(|node| {
            node.sandbox_registry
                .read()
                .sandbox
                .definition
                .inherits_parent
        })
}

/// Formats the synthesized child input message for one delegated subagent call.
fn format_subagent_call_input_message(
    action_input: &JsonObject,
    subagent_name: &str,
    source: &SubagentInputSource,
) -> String {
    let message = read_subagent_message(action_input);
    match source {
        SubagentInputSource::Local { description, .. } => format_subagent_input(
            SubagentInputFormatKind::Local,
            subagent_name,
            Some(description),
            message,
        ),
        SubagentInputSource::Runtime { .. } => format_subagent_input(
            SubagentInputFormatKind::Runtime,
            subagent_name,
            None,
            message,
        ),
    }
}
