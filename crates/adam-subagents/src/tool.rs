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

/// Where the child's synthesized prompt and default output schema come from.
#[derive(Clone, Debug, PartialEq)]
pub enum SubagentInputSource {
    /// A declared local subagent; its authored description is prepended to the child prompt.
    Local {
        description: String,
        /// Declaration metadata; only the dispatch action requests a turn output contract.
        output_schema: Option<JsonObject>,
    },
    /// The root agent delegating to itself (`agent`).
    Runtime { output_schema: Option<JsonObject> },
}

impl SubagentInputSource {
    /// Reads declaration metadata, independently of a dispatch action's turn output contract.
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
        idempotency_key: None,
        task_delivery_policy: None,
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
            history: None,
            input_text: None,
            message: Some(UserContent::Text(message)),
            context: None,
            output_schema: requested_output_schema,
            client_context: None,
            state: None,
        },
        mode: RunMode::Conversation,
        conversation_id: input.parent.conversation_id.clone(),
        parent: input.parent.lineage.clone(),
        parent_trace_context: input.parent.trace_context.clone(),
        limits: None,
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

#[cfg(test)]
mod tests {
    //! Port of `subagents/tool.test.ts` (`describe("buildSubagentRunInput")`).

    use super::*;
    use adam_protocol::{SessionParent, SessionTurn};
    use serde_json::json;

    fn session() -> HarnessSession {
        HarnessSession {
            continuation_token: "parent-token".into(),
            session_id: "parent-session".into(),
            ..Default::default()
        }
    }

    fn action_with(input: JsonValue, subagent_name: &str) -> RuntimeAgentDispatchRequest {
        serde_json::from_value(json!({
            "callId": "call-1",
            "description": "Delegate to linear.",
            "input": input,
            "kind": "subagent-call",
            "name": "linear",
            "nodeId": "subagents/linear",
            "subagentName": subagent_name,
        }))
        .expect("a subagent call")
    }

    fn action() -> RuntimeAgentDispatchRequest {
        action_with(
            json!({ "message": "Make an issue titled 'Resolve flaky test'." }),
            "linear",
        )
    }

    fn parent(session: &HarnessSession, id: &str, sequence: u64) -> SubagentParentContext {
        SubagentParentContext {
            conversation_id: None,
            lineage: Some(SessionParent {
                call_id: "call-1".into(),
                root_session_id: session
                    .root_session_id
                    .clone()
                    .unwrap_or_else(|| session.session_id.clone()),
                session_id: session.session_id.clone(),
                turn: SessionTurn {
                    id: id.into(),
                    sequence,
                },
            }),
            continuation_token: None,
            trace_context: None,
            origin_audience: None,
        }
    }

    struct Build<'a> {
        action: RuntimeAgentDispatchRequest,
        capabilities: Option<SessionCapabilities>,
        channel_metadata: Option<ChannelInstrumentationProjection>,
        graph: Option<&'a ResolvedAgentGraphBundle>,
        sandbox_session_id: Option<String>,
        self_agent: bool,
        parent: SubagentParentContext,
        session: HarnessSession,
        source: SubagentInputSource,
        task_id: Option<String>,
    }

    impl Build<'_> {
        fn new() -> Self {
            Build {
                action: action(),
                capabilities: None,
                channel_metadata: None,
                graph: None,
                sandbox_session_id: None,
                self_agent: false,
                parent: parent(&session(), "turn-0", 0),
                session: session(),
                source: SubagentInputSource::Runtime {
                    output_schema: None,
                },
                task_id: None,
            }
        }

        fn run(&self) -> SubagentRunInputBuild {
            build_subagent_run_input(BuildSubagentRunInput {
                action: &self.action,
                auth: None,
                capabilities: self.capabilities,
                channel_metadata: self.channel_metadata.clone(),
                inherited_conversation: None,
                initiator_auth: None,
                graph: self.graph,
                sandbox_session_id: self.sandbox_session_id.clone(),
                self_agent: self.self_agent,
                parent: &self.parent,
                activity_observer: None,
                session: &self.session,
                source: &self.source,
                task_id: self.task_id.clone(),
                adapter: ChannelAdapter::bare(crate::adapter_state::SUBAGENT_ADAPTER_KIND),
            })
        }
    }

    fn adapter_state(build: &SubagentRunInputBuild) -> JsonValue {
        JsonValue::Object(build.run_input.adapter.state.clone().unwrap_or_default())
    }

    fn output_schema(build: &SubagentRunInputBuild) -> Option<JsonValue> {
        build
            .run_input
            .input
            .output_schema
            .clone()
            .map(JsonValue::Object)
    }

    /// eve: "forwards parent capabilities to the child run input".
    #[test]
    fn forwards_parent_capabilities_to_the_child_run_input() {
        let mut build = Build::new();
        build.capabilities = Some(SessionCapabilities {
            request_input: Some(true),
        });
        assert_eq!(
            build.run().run_input.capabilities,
            Some(SessionCapabilities {
                request_input: Some(true)
            })
        );
    }

    /// eve: "leaves capabilities undefined when the parent has none".
    #[test]
    fn leaves_capabilities_undefined_when_the_parent_has_none() {
        assert_eq!(Build::new().run().run_input.capabilities, None);
    }

    /// eve: "sets the subagent adapter state with parent lineage metadata".
    #[test]
    fn sets_the_subagent_adapter_state_with_parent_lineage_metadata() {
        let mut build = Build::new();
        build.parent = parent(&session(), "turn-17", 5);
        let built = build.run();
        assert_eq!(
            built.run_input.adapter.kind,
            crate::adapter_state::SUBAGENT_ADAPTER_KIND
        );
        let state = adapter_state(&built);
        assert_eq!(state["callId"], "call-1");
        assert_eq!(state["parentContinuationToken"], "parent-token");
        assert_eq!(state["parentSessionId"], "parent-session");
        assert_eq!(state["subagentName"], "linear");
        assert_eq!(
            serde_json::to_value(&built.run_input.parent).unwrap(),
            json!({
                "callId": "call-1",
                "rootSessionId": "parent-session",
                "sessionId": "parent-session",
                "turn": { "id": "turn-17", "sequence": 5 },
            })
        );
        assert_eq!(
            built.run_input.continuation_token.as_deref(),
            Some(built.child_continuation_token.as_str())
        );
        assert_eq!(
            built.child_continuation_token,
            "subagent:parent-session:call-1"
        );
        assert_eq!(built.run_input.mode, RunMode::Conversation);
    }

    /// eve: "routes parent notifications to an active turn inbox when supplied".
    #[test]
    fn routes_parent_notifications_to_an_active_turn_inbox_when_supplied() {
        let mut build = Build::new();
        build.parent.continuation_token = Some("turn-inbox".into());
        assert_eq!(
            adapter_state(&build.run())["parentContinuationToken"],
            "turn-inbox"
        );
    }

    /// eve: "retains a background task identity beside an opaque parent reply hook".
    #[test]
    fn retains_a_background_task_identity_beside_an_opaque_parent_reply_hook() {
        let mut build = Build::new();
        build.parent.continuation_token = Some("invocation-reply-hook".into());
        build.task_id = Some("task-1".into());
        let built = build.run();
        let state = adapter_state(&built);
        assert_eq!(state["parentContinuationToken"], "invocation-reply-hook");
        assert_eq!(state["taskId"], "task-1");
        assert_eq!(built.run_input.task_id.as_deref(), Some("task-1"));
    }

    /// eve: "forwards channelMetadata to the child run input".
    #[test]
    fn forwards_channelmetadata_to_the_child_run_input() {
        let projection = json!({
            "kind": "channel:slack",
            "metadata": { "threadTs": "1234.5678", "userId": "U123" },
        });
        let mut build = Build::new();
        build.channel_metadata = Some(serde_json::from_value(projection.clone()).unwrap());
        assert_eq!(
            serde_json::to_value(build.run().run_input.channel_metadata).unwrap(),
            projection
        );
    }

    /// eve: "leaves channelMetadata undefined when the parent has none".
    #[test]
    fn leaves_channelmetadata_undefined_when_the_parent_has_none() {
        assert!(Build::new().run().run_input.channel_metadata.is_none());
    }

    /// eve: "threads outputSchema from action input to RunInput".
    #[test]
    fn threads_outputschema_from_action_input_to_runinput() {
        let schema = json!({ "type": "object", "properties": { "result": { "type": "string" } } });
        let mut build = Build::new();
        build.action = action_with(
            json!({ "message": "do something", "outputSchema": schema }),
            "linear",
        );
        let built = build.run();
        assert_eq!(output_schema(&built), Some(schema));
        assert_eq!(built.run_input.mode, RunMode::Conversation);
    }

    /// eve: "does not impose a declared local outputSchema on a persistent child".
    #[test]
    fn does_not_impose_a_declared_local_outputschema_on_a_persistent_child() {
        let schema = json!({ "properties": { "result": { "type": "string" } }, "type": "object" });
        let mut build = Build::new();
        build.source = SubagentInputSource::Local {
            description: "Research the request.".into(),
            output_schema: schema.as_object().cloned(),
        };
        let built = build.run();
        assert_eq!(output_schema(&built), None);
        assert_eq!(built.run_input.mode, RunMode::Conversation);
    }

    /// eve: "lets a per-call outputSchema override the local child's declared schema".
    #[test]
    fn lets_a_per_call_outputschema_override_the_local_child_s_declared_schema() {
        let declared =
            json!({ "properties": { "declared": { "type": "string" } }, "type": "object" });
        let requested =
            json!({ "properties": { "requested": { "type": "number" } }, "type": "object" });
        let mut build = Build::new();
        build.action = action_with(
            json!({ "message": "do something", "outputSchema": requested }),
            "linear",
        );
        build.source = SubagentInputSource::Local {
            description: "Research the request.".into(),
            output_schema: declared.as_object().cloned(),
        };
        assert_eq!(output_schema(&build.run()), Some(requested));
    }

    /// eve: "leaves outputSchema undefined when not provided".
    #[test]
    fn leaves_outputschema_undefined_when_not_provided() {
        assert_eq!(output_schema(&Build::new().run()), None);
    }

    /// eve: "treats an empty outputSchema as absent".
    #[test]
    fn treats_an_empty_outputschema_as_absent() {
        let mut build = Build::new();
        build.action = action_with(
            json!({ "message": "do something", "outputSchema": {} }),
            "linear",
        );
        assert_eq!(output_schema(&build.run()), None);
    }

    /// eve: "includes parentSandboxState and sandboxSessionId for self-delegation". eve's opaque
    /// fixture state is adam's typed backend session state here.
    #[test]
    fn includes_parentsandboxstate_and_sandboxsessionid_for_self_delegation() {
        let sandbox_state =
            json!({ "backendName": "local", "metadata": {}, "sessionKey": "parent-sandbox" });
        let mut build = Build::new();
        build.session.sandbox_state = Some(serde_json::from_value(sandbox_state.clone()).unwrap());
        build.action = action_with(
            json!({ "message": "Make an issue titled 'Resolve flaky test'." }),
            "agent",
        );
        build.self_agent = true;
        let state = adapter_state(&build.run());
        assert_eq!(state["parentSandboxState"], sandbox_state);
        assert_eq!(state["sandboxSessionId"], "parent-session");
    }

    fn parent_sandbox_state() -> JsonValue {
        json!({ "backendName": "local", "metadata": {}, "sessionKey": "parent-sandbox" })
    }

    /// eve: "preserves accepted forwarded trace policy through local subagents".
    #[test]
    fn preserves_accepted_forwarded_trace_policy_through_local_subagents() {
        let trace = json!({
            "decision": { "action": "record", "recordInputs": false, "recordOutputs": true },
            "forwardedTracePolicy": {
                "ceiling": { "recordInputs": false, "recordOutputs": true },
                "originAudience": "private",
            },
            "spanId": "1".repeat(16),
            "traceFlags": 1,
            "traceId": "2".repeat(32),
        });
        let mut build = Build::new();
        build.parent.trace_context = Some(serde_json::from_value(trace.clone()).unwrap());
        assert_eq!(
            serde_json::to_value(build.run().run_input.parent_trace_context).unwrap(),
            trace
        );
    }

    /// eve: "propagates an existing rootSessionId through a nested subagent chain".
    #[test]
    fn propagates_an_existing_rootsessionid_through_a_nested_subagent_chain() {
        let nested = HarnessSession {
            root_session_id: Some("root-session-from-top".into()),
            session_id: "intermediate-session".into(),
            ..session()
        };
        let mut build = Build::new();
        build.parent = parent(&nested, "turn-99", 1);
        build.session = nested;
        assert_eq!(
            serde_json::to_value(&build.run().run_input.parent).unwrap(),
            json!({
                "callId": "call-1",
                "rootSessionId": "root-session-from-top",
                "sessionId": "intermediate-session",
                "turn": { "id": "turn-99", "sequence": 1 },
            })
        );
    }

    #[test]
    fn child_run_does_not_inherit_numeric_quota_or_an_owner_top_up_route() {
        let built = Build::new().run();
        assert!(built.run_input.limits.is_none());
        assert!(adapter_state(&built).get("localAllowance").is_none());
    }

    /// eve: "hands the parent's trace window down to the child, and omits it when absent".
    #[test]
    fn hands_the_parent_s_trace_window_down_to_the_child_and_omits_it_when_absent() {
        let trace = json!({ "spanId": "2".repeat(16), "traceFlags": 1, "traceId": "1".repeat(32) });
        let mut build = Build::new();
        build.parent.trace_context = Some(serde_json::from_value(trace.clone()).unwrap());
        assert_eq!(
            serde_json::to_value(build.run().run_input.parent_trace_context).unwrap(),
            trace
        );
        assert!(Build::new().run().run_input.parent_trace_context.is_none());
    }

    fn message(build: &SubagentRunInputBuild) -> String {
        match &build.run_input.input.message {
            Some(UserContent::Text(text)) => text.clone(),
            other => panic!("expected a text message, got {other:?}"),
        }
    }

    /// eve: "passes a resolved local subagent description into the child message".
    #[test]
    fn passes_a_resolved_local_subagent_description_into_the_child_message() {
        let mut build = Build::new();
        if let RuntimeAgentDispatchRequest::SubagentCall { description, .. } = &mut build.action {
            *description = "Runtime action event description.".into();
        }
        build.source = SubagentInputSource::Local {
            description: "Local delegate subagent description.".into(),
            output_schema: None,
        };
        let message = message(&build.run());
        assert_eq!(
            message,
            [
                "You are the subagent \"linear\".",
                "Description: Local delegate subagent description.",
                "",
                "The caller delegated the following task to you. Complete it and return the result directly. The caller may send follow-up messages after you answer.",
                "",
                "Caller message:",
                "Make an issue titled 'Resolve flaky test'.",
            ]
            .join("\n")
        );
        assert!(!message.contains("Runtime action event description."));
    }

    fn built_in_agent_action() -> RuntimeAgentDispatchRequest {
        serde_json::from_value(json!({
            "callId": "call-1",
            "description": "Delegate a focused subtask to a fresh copy of yourself.",
            "input": { "message": "Make an issue titled 'Resolve flaky test'." },
            "kind": "subagent-call",
            "name": "agent",
            "nodeId": "root",
            "subagentName": "agent",
        }))
        .expect("a subagent call")
    }

    /// eve: "does not pass the built-in agent tool description into the child message".
    #[test]
    fn does_not_pass_the_built_in_agent_tool_description_into_the_child_message() {
        let mut build = Build::new();
        build.action = built_in_agent_action();
        let message = message(&build.run());
        assert_eq!(
            message,
            [
                "You are the subagent \"agent\".",
                "",
                "The caller delegated the following task to you. Complete it and return the result directly. The caller may send follow-up messages after you answer.",
                "",
                "Caller message:",
                "Make an issue titled 'Resolve flaky test'.",
            ]
            .join("\n")
        );
        assert!(!message.contains("Delegate a focused subtask to a fresh copy of yourself."));
    }

    /// eve: "does not impose the root agent's declared outputSchema on a fresh copy".
    #[test]
    fn does_not_impose_the_root_agent_s_declared_outputschema_on_a_fresh_copy() {
        let schema = json!({ "properties": { "result": { "type": "string" } }, "type": "object" });
        let mut build = Build::new();
        build.action = built_in_agent_action();
        build.self_agent = true;
        build.source = SubagentInputSource::Runtime {
            output_schema: schema.as_object().cloned(),
        };
        let built = build.run();
        assert_eq!(output_schema(&built), None);
        assert_eq!(built.run_input.mode, RunMode::Conversation);
    }

    #[test]
    fn absent_or_empty_call_schemas_never_acquire_declared_source_defaults() {
        let declared = json!({"type":"object","properties":{"declared":{"type":"string"}}})
            .as_object()
            .unwrap()
            .clone();
        for source in [
            SubagentInputSource::Local {
                description: "writer".into(),
                output_schema: Some(declared.clone()),
            },
            SubagentInputSource::Runtime {
                output_schema: Some(declared.clone()),
            },
        ] {
            for schema in [JsonValue::Null, json!({}), json!("invalid")] {
                let mut build = Build::new();
                build.source = source.clone();
                build.action =
                    action_with(json!({"message":"work","outputSchema":schema}), "linear");
                assert_eq!(output_schema(&build.run()), None);
            }
        }
    }

    /// eve: "carries parent sandbox state for declared subagents that opt into sharing".
    #[tokio::test]
    async fn carries_parent_sandbox_state_for_declared_subagents_that_opt_into_sharing() {
        let graph = crate::test_support::inheriting_graph("subagents/linear").await;
        let mut build = Build::new();
        build.graph = Some(&graph);
        build.session.sandbox_state = Some(serde_json::from_value(parent_sandbox_state()).unwrap());
        let state = adapter_state(&build.run());
        assert_eq!(state["parentSandboxState"], parent_sandbox_state());
        assert_eq!(state["sandboxSessionId"], "parent-session");
    }

    /// eve: "preserves the root sandbox identity through nested inheritance".
    #[tokio::test]
    async fn preserves_the_root_sandbox_identity_through_nested_inheritance() {
        let graph = crate::test_support::inheriting_graph("subagents/linear").await;
        let intermediate = HarnessSession {
            session_id: "intermediate-child-session".into(),
            ..session()
        };
        let mut build = Build::new();
        build.graph = Some(&graph);
        build.sandbox_session_id = Some("root-sandbox-session".into());
        build.parent = parent(&intermediate, "turn-0", 0);
        build.session = intermediate;
        assert_eq!(
            adapter_state(&build.run())["sandboxSessionId"],
            "root-sandbox-session"
        );
    }

    /// eve: "carries the parent session id before the inherited sandbox has been opened".
    #[tokio::test]
    async fn carries_the_parent_session_id_before_the_inherited_sandbox_has_been_opened() {
        let graph = crate::test_support::inheriting_graph("subagents/linear").await;
        let mut build = Build::new();
        build.graph = Some(&graph);
        let state = adapter_state(&build.run());
        assert_eq!(state["sandboxSessionId"], "parent-session");
        assert_eq!(state.get("parentSandboxState"), None);
    }
}
