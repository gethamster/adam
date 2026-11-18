//! Builders for the framework's reserved `$eve.*` workflow attributes
//! (`execution/eve-workflow-attributes.ts`).
//!
//! Each builder returns a sparse `$eve.*` map for
//! [`adam_runtime::attributes::normalize_eve_attributes`]. Builders are pure data-to-data
//! transforms over the serialized run context so the workflow body, step bodies and tests all
//! call them identically.
//!
//! Tag inventory:
//! - `$eve.type`         — `"session" | "turn" | "subagent"`
//! - `$eve.parent`       — sessionId of the **immediate** parent
//! - `$eve.root`         — sessionId of the **root** session in the chain
//! - `$eve.parent_call`  — parent task tool-call id (subagent rows only)
//! - `$eve.parent_turn`  — parent turn id that dispatched the subagent (subagent rows only)
//! - `$eve.subagent`     — active compiled graph node id (subagent rows only)
//! - `$eve.trigger`      — channel adapter kind (session/subagent rows)
//! - `$eve.title`        — truncated session title from the first user message
//! - `$eve.channel_request_id` — inbound channel request id
//! - `$eve.schedule`     — authored schedule that created the session
//! - `$eve.is_trace_content_visible` — whether observability may read content-bearing data
//! - `$eve.is_otel_trace_enabled` — whether hosted Agent Runs OTEL is enabled for the run
//! - `$eve.trace_id`     — sampled trace seed available in the serialized context

use std::collections::BTreeMap;

use adam_context::key_names::CHANNEL_CONTEXT_KEY_NAME;
use adam_protocol::instrumentation::{
    ForwardedTraceSeedState, InstrumentationContentContext, InstrumentationDecision,
    ResolvedForwardedTraceState, resolve_forwarded_trace_seed,
    should_capture_instrumentation_content,
};
use adam_protocol::{
    ChannelAudience, ConversationEnvironment, JsonObject, JsonValue, UserContent, UserContentPart,
    normalize_conversation_context,
};
use adam_runtime::attributes::EveAttributeValue;

/// Serialized slot names read by the builders (`#context/keys.js`).
const CHANNEL_REQUEST_ID_SLOT: &str = "eve.channelRequestId";
const SCHEDULE_ID_SLOT: &str = "eve.scheduleId";
const SESSION_TITLE_SLOT: &str = "eve.sessionTitle";
const SESSION_TRACE_SEED_SLOT: &str = "eve.sessionTraceSeed";
const OTEL_TRACE_ENABLED_SLOT: &str = "eve.otelTraceEnabled";
const CONVERSATION_SLOT: &str = "eve.conversation";
const PARENT_SESSION_SLOT: &str = "eve.parentSession";

/// The reserved title attribute the turn step sets once it derives a title.
pub const TITLE_ATTRIBUTE: &str = "$eve.title";

/// Maximum visible length (in code points) of a derived `$eve.title`
/// (`EVE_SESSION_TITLE_MAX_CHARS`).
pub const EVE_SESSION_TITLE_MAX_CHARS: usize = 125;

/// Sparse `$eve.*` attribute payload (`Record<string, EveAttributeValue>`).
pub type EveAttributes = BTreeMap<String, EveAttributeValue>;

/// Active compiled graph node id for the session's agent (`SessionIdentitySummary`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionIdentitySummary {
    pub node_id: String,
}

/// Parent session lineage decoded from the serialized run context (`SessionParentLineage`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ParentLineage {
    pub call_id: Option<String>,
    pub root_session_id: Option<String>,
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
}

fn non_empty(value: Option<&JsonValue>) -> Option<String> {
    value
        .and_then(JsonValue::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
}

/// Reads the active channel kind (`readChannelKind`).
pub fn read_channel_kind(serialized_context: &JsonObject) -> Option<String> {
    non_empty(
        serialized_context
            .get(CHANNEL_CONTEXT_KEY_NAME)
            .and_then(|channel| channel.get("kind")),
    )
}

/// Reads the untrusted durable seed state the way eve's `resolveForwardedTraceSeed` sees it:
/// `forwardedTracePolicy` distinguishes absent from present-with-any-value.
fn read_trace_seed(
    serialized_context: &JsonObject,
) -> Option<(&JsonValue, ForwardedTraceSeedState)> {
    let seed = serialized_context.get(SESSION_TRACE_SEED_SLOT)?;
    let object = seed.as_object();
    let state = ForwardedTraceSeedState {
        decision: object.and_then(|o| o.get("decision")).cloned(),
        forwarded_trace_policy: object.and_then(|o| o.get("forwardedTracePolicy")).cloned(),
        trace_flags: object
            .and_then(|o| o.get("traceFlags"))
            .and_then(JsonValue::as_f64)
            .map(|flags| flags as i64 as u32)
            .unwrap_or(0),
    };
    Some((seed, state))
}

fn resolve_seed(state: &ForwardedTraceSeedState) -> ResolvedForwardedTraceState {
    resolve_forwarded_trace_seed(Some(state), None).expect("a present seed always resolves")
}

/// Whether observability may read content-bearing workflow data (`isWorkflowTraceContentVisible`).
pub fn is_workflow_trace_content_visible(serialized_context: &JsonObject) -> bool {
    let trace_state = read_trace_seed(serialized_context).map(|(_, state)| resolve_seed(&state));
    if let Some(trace_state) = &trace_state
        && (trace_state.forwarded_trace_policy.is_some()
            || read_parent_session_id(serialized_context).is_some())
    {
        return matches!(
            trace_state.decision,
            Some(InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: true,
            })
        );
    }
    let conversation = serialized_context
        .get(CONVERSATION_SLOT)
        .and_then(normalize_conversation_context);
    let visible_by_default =
        should_capture_instrumentation_content(InstrumentationContentContext {
            audience: conversation
                .as_ref()
                .map(|c| c.audience)
                .unwrap_or(ChannelAudience::Unknown),
            environment: conversation
                .as_ref()
                .map(|c| c.environment)
                .unwrap_or(ConversationEnvironment::Production),
        });
    // An OTEL-enabled root's own decision may withhold already-visible content. A serialized
    // decision alone cannot grant visibility to an otherwise private conversation.
    if !visible_by_default || !is_workflow_otel_trace_enabled(serialized_context) {
        return visible_by_default;
    }
    match trace_state.and_then(|state| state.decision) {
        None => visible_by_default,
        Some(decision) => matches!(
            decision,
            InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: true,
            }
        ),
    }
}

/// Whether hosted Agent Runs OTEL is enabled for the run (`isWorkflowOtelTraceEnabled`).
pub fn is_workflow_otel_trace_enabled(serialized_context: &JsonObject) -> bool {
    serialized_context.get(OTEL_TRACE_ENABLED_SLOT) == Some(&JsonValue::Bool(true))
}

/// The sampled trace id carried by the serialized seed (`readSessionTraceId`).
pub fn read_session_trace_id(serialized_context: &JsonObject) -> Option<String> {
    let (seed, state) = read_trace_seed(serialized_context)?;
    let trace_state = resolve_seed(&state);
    if trace_state.trace_flags & 1 != 1 {
        return None;
    }
    non_empty(seed.get("traceId"))
}

/// Reads the parent lineage a delegated session carries (`readParentLineage`).
pub fn read_parent_lineage(serialized_context: &JsonObject) -> ParentLineage {
    let Some(parent) = serialized_context.get(PARENT_SESSION_SLOT) else {
        return ParentLineage::default();
    };
    ParentLineage {
        call_id: non_empty(parent.get("callId")),
        root_session_id: non_empty(parent.get("rootSessionId")),
        session_id: non_empty(parent.get("sessionId")),
        turn_id: non_empty(parent.get("turn").and_then(|turn| turn.get("id"))),
    }
}

/// Reads the immediate parent session id (`readParentSessionId`).
pub fn read_parent_session_id(serialized_context: &JsonObject) -> Option<String> {
    read_parent_lineage(serialized_context).session_id
}

/// Reads the root session id recorded on a serialized context (`readRootSessionId`).
pub fn read_root_session_id(serialized_context: &JsonObject) -> Option<String> {
    read_parent_lineage(serialized_context).root_session_id
}

/// Reads the inbound channel request id (`readChannelRequestId`).
pub fn read_channel_request_id(serialized_context: &JsonObject) -> Option<String> {
    non_empty(serialized_context.get(CHANNEL_REQUEST_ID_SLOT))
}

/// Reads the schedule name inherited from a schedule dispatch scope (`readScheduleId`).
pub fn read_schedule_id(serialized_context: &JsonObject) -> Option<String> {
    non_empty(serialized_context.get(SCHEDULE_ID_SLOT))
}

/// Reads the bounded title stored for a top-level session (`readSessionTitle`).
pub fn read_session_title(serialized_context: &JsonObject) -> Option<String> {
    non_empty(serialized_context.get(SESSION_TITLE_SLOT))
}

/// Derives `$eve.title` from free text (`deriveSessionTitle` over a string): whitespace runs
/// collapse to one space, and long titles are cut by code point with a trailing ellipsis.
pub fn derive_session_title_from_text(text: &str) -> Option<String> {
    if text.is_empty() {
        return None;
    }
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return None;
    }
    if collapsed.chars().count() <= EVE_SESSION_TITLE_MAX_CHARS {
        return Some(collapsed);
    }
    let clipped: String = collapsed
        .chars()
        .take(EVE_SESSION_TITLE_MAX_CHARS - 1)
        .collect();
    Some(format!("{clipped}…"))
}

/// Derives `$eve.title` from the first user message (`deriveSessionTitle`). Multimodal messages
/// contribute only their text parts, joined by one space.
pub fn derive_session_title(message: &UserContent) -> Option<String> {
    let text = match message {
        UserContent::Text(text) => text.clone(),
        UserContent::Parts(parts) => {
            let texts: Vec<&str> = parts
                .iter()
                .filter_map(|part| match part {
                    UserContentPart::Text { text, .. } => Some(text.as_str()),
                    _ => None,
                })
                .collect();
            if texts.is_empty() {
                return None;
            }
            texts.join(" ")
        }
    };
    derive_session_title_from_text(&text)
}

/// Builds the `$eve.*` payload for a top-level session run (`buildSessionAttributes`).
/// `$eve.root` is omitted: the session row is the root.
pub fn build_session_attributes(serialized_context: &JsonObject) -> EveAttributes {
    let mut attributes = EveAttributes::new();
    let mut put = |key: &str, value: EveAttributeValue| {
        attributes.insert(key.to_string(), value);
    };
    put(
        "$eve.channel_request_id",
        read_channel_request_id(serialized_context).into(),
    );
    put("$eve.schedule", read_schedule_id(serialized_context).into());
    put(
        "$eve.is_otel_trace_enabled",
        is_workflow_otel_trace_enabled(serialized_context).into(),
    );
    put(
        "$eve.is_trace_content_visible",
        is_workflow_trace_content_visible(serialized_context).into(),
    );
    put(
        "$eve.trace_id",
        read_session_trace_id(serialized_context).into(),
    );
    put("$eve.type", "session".into());
    put("$eve.trigger", read_channel_kind(serialized_context).into());
    put(
        TITLE_ATTRIBUTE,
        read_session_title(serialized_context).into(),
    );
    attributes
}

/// Inputs of [`build_subagent_root_attributes`].
#[derive(Clone, Debug)]
pub struct SubagentRootAttributesInput<'a> {
    pub identity: SessionIdentitySummary,
    pub parent_call_id: Option<String>,
    pub parent_session_id: String,
    pub parent_turn_id: Option<String>,
    pub root_session_id: String,
    pub serialized_context: &'a JsonObject,
}

/// Builds the `$eve.*` payload for a delegated subagent root run
/// (`buildSubagentRootAttributes`). `$eve.root` carries the **root** session id so every
/// descendant groups under one query.
pub fn build_subagent_root_attributes(input: SubagentRootAttributesInput<'_>) -> EveAttributes {
    let ctx = input.serialized_context;
    let mut attributes = EveAttributes::new();
    let mut put = |key: &str, value: EveAttributeValue| {
        attributes.insert(key.to_string(), value);
    };
    put(
        "$eve.channel_request_id",
        read_channel_request_id(ctx).into(),
    );
    put(
        "$eve.is_otel_trace_enabled",
        is_workflow_otel_trace_enabled(ctx).into(),
    );
    put(
        "$eve.is_trace_content_visible",
        is_workflow_trace_content_visible(ctx).into(),
    );
    put("$eve.trace_id", read_session_trace_id(ctx).into());
    put("$eve.type", "subagent".into());
    put("$eve.parent", input.parent_session_id.into());
    put("$eve.parent_call", input.parent_call_id.into());
    put("$eve.parent_turn", input.parent_turn_id.into());
    put("$eve.root", input.root_session_id.into());
    put("$eve.subagent", input.identity.node_id.into());
    put("$eve.trigger", read_channel_kind(ctx).into());
    attributes
}

#[cfg(test)]
mod tests {
    //! eve `execution/eve-workflow-attributes.test.ts`, 1:1.
    use super::*;
    use serde_json::{Value, json};

    fn obj(value: Value) -> JsonObject {
        value.as_object().cloned().expect("object")
    }

    fn public_conversation() -> Value {
        json!({
            "audience": "public",
            "channel": { "kind": "channel:slack", "name": "slack" },
            "environment": "production",
            "mode": "conversation",
            "principalType": "anonymous",
        })
    }

    fn unknown_conversation() -> Value {
        json!({
            "audience": "unknown",
            "channel": { "kind": "http" },
            "environment": "production",
            "mode": "conversation",
            "principalType": "anonymous",
        })
    }

    fn slack_channel_ctx() -> JsonObject {
        obj(json!({
            "eve.channel": { "kind": "slack", "state": { "team": "T1" } },
            "eve.conversation": public_conversation(),
            "eve.sessionTitle": "ship the thing please",
        }))
    }

    fn subagent_chain_ctx() -> JsonObject {
        obj(json!({
            "eve.channel": { "kind": "slack", "state": {} },
            "eve.conversation": public_conversation(),
            "eve.parentSession": {
                "callId": "call_subagent_0",
                "sessionId": "wrun_parent_subagent",
                "rootSessionId": "wrun_top_level_session",
                "turn": { "id": "turn_0", "sequence": 0 },
            },
        }))
    }

    fn with(mut base: JsonObject, key: &str, value: Value) -> JsonObject {
        base.insert(key.into(), value);
        base
    }

    fn text(value: &str) -> EveAttributeValue {
        EveAttributeValue::Text(value.into())
    }

    fn attrs(entries: &[(&str, EveAttributeValue)]) -> EveAttributes {
        entries
            .iter()
            .map(|(key, value)| (key.to_string(), value.clone()))
            .collect()
    }

    fn linear_input(ctx: &JsonObject) -> SubagentRootAttributesInput<'_> {
        SubagentRootAttributesInput {
            identity: SessionIdentitySummary {
                node_id: "subagents/linear".into(),
            },
            parent_call_id: Some("call_subagent_0".into()),
            parent_session_id: "wrun_parent_subagent".into(),
            parent_turn_id: Some("turn_0".into()),
            root_session_id: "wrun_top_level_session".into(),
            serialized_context: ctx,
        }
    }

    // ---- readChannelKind ----
    #[test]
    fn returns_the_channel_kind_when_the_slot_is_well_formed() {
        assert_eq!(
            read_channel_kind(&slack_channel_ctx()).as_deref(),
            Some("slack")
        );
    }

    #[test]
    fn returns_undefined_when_the_channel_slot_is_missing_or_malformed() {
        assert_eq!(read_channel_kind(&JsonObject::new()), None);
        assert_eq!(
            read_channel_kind(&obj(json!({"eve.channel": {"kind": ""}}))),
            None
        );
        assert_eq!(
            read_channel_kind(&obj(json!({"eve.channel": {"kind": 42}}))),
            None
        );
    }

    // ---- readScheduleId ----
    #[test]
    fn reads_only_a_non_empty_schedule_name() {
        assert_eq!(
            read_schedule_id(&obj(json!({"eve.scheduleId": "dynamic-tasks"}))).as_deref(),
            Some("dynamic-tasks")
        );
        assert_eq!(read_schedule_id(&obj(json!({"eve.scheduleId": ""}))), None);
        assert_eq!(read_schedule_id(&obj(json!({"eve.scheduleId": 42}))), None);
    }

    // ---- isWorkflowTraceContentVisible ----
    #[test]
    fn reads_audience_from_the_shared_serialized_conversation_slot() {
        assert!(is_workflow_trace_content_visible(&obj(
            json!({"eve.conversation": public_conversation()})
        )));
    }

    #[test]
    fn uses_the_effective_decision_from_a_forwarded_trace_seed() {
        let ctx = obj(json!({
            "eve.conversation": unknown_conversation(),
            "eve.sessionTraceSeed": {
                "decision": { "action": "record", "recordInputs": true, "recordOutputs": true },
                "forwardedTracePolicy": {
                    "ceiling": { "recordInputs": true, "recordOutputs": true },
                    "originAudience": "public",
                },
                "spanId": "1".repeat(16),
                "traceFlags": 1,
                "traceId": "2".repeat(32),
            },
            "eve.channelInstrumentation": { "kind": "eve", "metadata": {} },
        }));
        assert!(is_workflow_trace_content_visible(&ctx));
        assert_eq!(
            build_session_attributes(&ctx)["$eve.is_trace_content_visible"],
            EveAttributeValue::Bool(true)
        );
    }

    #[test]
    fn uses_the_inherited_decision_for_a_verified_local_subagent() {
        let ctx = obj(json!({
            "eve.channel": { "audience": "unknown", "kind": "agent/local" },
            "eve.sessionTraceSeed": {
                "decision": { "action": "record", "recordInputs": true, "recordOutputs": true },
                "spanId": "1".repeat(16),
                "traceFlags": 1,
                "traceId": "2".repeat(32),
            },
            "eve.parentSession": {
                "callId": "call-1",
                "rootSessionId": "root-session",
                "sessionId": "parent-session",
                "turn": { "id": "turn-1", "sequence": 0 },
            },
        }));
        assert!(is_workflow_trace_content_visible(&ctx));
        let attributes = build_subagent_root_attributes(SubagentRootAttributesInput {
            identity: SessionIdentitySummary {
                node_id: "subagents/general".into(),
            },
            parent_call_id: Some("call-1".into()),
            parent_session_id: "parent-session".into(),
            parent_turn_id: Some("turn-1".into()),
            root_session_id: "root-session".into(),
            serialized_context: &ctx,
        });
        assert_eq!(
            attributes["$eve.is_trace_content_visible"],
            EveAttributeValue::Bool(true)
        );
    }

    #[test]
    fn does_not_trust_an_unbound_serialized_trace_decision() {
        assert!(!is_workflow_trace_content_visible(&obj(json!({
            "eve.channel": { "audience": "unknown", "kind": "http" },
            "eve.sessionTraceSeed": {
                "decision": { "action": "record", "recordInputs": true, "recordOutputs": true },
                "spanId": "1".repeat(16),
                "traceFlags": 1,
                "traceId": "2".repeat(32),
            },
        }))));
    }

    #[test]
    fn a_root_trace_policy_can_withhold_content_but_never_grant_visibility() {
        let decisions = [
            (json!({"action": "drop"}), false),
            (
                json!({"action": "record", "recordInputs": false, "recordOutputs": true}),
                false,
            ),
            (
                json!({"action": "record", "recordInputs": true, "recordOutputs": false}),
                false,
            ),
            (
                json!({"action": "record", "recordInputs": false, "recordOutputs": false}),
                false,
            ),
            (
                json!({"action": "record", "recordInputs": true, "recordOutputs": true}),
                true,
            ),
            (
                json!({"action": "record", "recordInputs": "true", "recordOutputs": true}),
                false,
            ),
        ];
        for audience in ["public", "private", "unknown"] {
            for environment in ["production", "development"] {
                for otel in [false, true] {
                    for (decision, records_all) in &decisions {
                        let mut conversation = public_conversation();
                        conversation["audience"] = json!(audience);
                        conversation["environment"] = json!(environment);
                        let ctx = obj(json!({
                            "eve.conversation": conversation,
                            "eve.otelTraceEnabled": otel,
                            "eve.sessionTraceSeed": {"decision": decision, "traceFlags": 1},
                        }));
                        let default_visible = audience == "public" || environment == "development";
                        let expected = default_visible && (!otel || *records_all);
                        assert_eq!(is_workflow_trace_content_visible(&ctx), expected, "{ctx:?}");
                        assert_eq!(
                            build_session_attributes(&ctx)["$eve.is_trace_content_visible"],
                            EveAttributeValue::Bool(expected),
                            "{ctx:?}"
                        );
                    }
                }
            }
        }
        for seed in [json!({}), json!({"traceFlags": 1})] {
            assert!(is_workflow_trace_content_visible(&obj(json!({
                "eve.conversation": public_conversation(),
                "eve.otelTraceEnabled": true,
                "eve.sessionTraceSeed": seed,
            }))));
        }
    }

    #[test]
    fn does_not_infer_forwarded_acceptance_from_projected_metadata() {
        let ctx = obj(json!({
            "eve.conversation": unknown_conversation(),
            "eve.channelInstrumentation": { "kind": "eve", "metadata": {} },
        }));
        assert!(!is_workflow_trace_content_visible(&ctx));
        assert_eq!(
            build_session_attributes(&ctx)["$eve.is_trace_content_visible"],
            EveAttributeValue::Bool(false)
        );
    }

    #[test]
    fn keeps_workflow_content_hidden_for_a_directional_forwarded_ceiling() {
        let ctx = obj(json!({
            "eve.channel": { "audience": "private", "kind": "eve" },
            "eve.sessionTraceSeed": {
                "decision": { "action": "record", "recordInputs": false, "recordOutputs": true },
                "forwardedTracePolicy": {
                    "ceiling": { "recordInputs": false, "recordOutputs": true },
                    "originAudience": "private",
                },
                "spanId": "1".repeat(16),
                "traceFlags": 1,
                "traceId": "2".repeat(32),
            },
        }));
        assert!(!is_workflow_trace_content_visible(&ctx));
        assert_eq!(
            build_session_attributes(&ctx)["$eve.is_trace_content_visible"],
            EveAttributeValue::Bool(false)
        );
    }

    #[test]
    fn keeps_workflow_content_hidden_for_malformed_forwarded_seed_state() {
        assert!(!is_workflow_trace_content_visible(&obj(json!({
            "eve.channel": { "audience": "public", "kind": "eve" },
            "eve.sessionTraceSeed": {
                "decision": { "action": "record", "recordInputs": true, "recordOutputs": true },
                "forwardedTracePolicy": { "originAudience": "public" },
                "spanId": "1".repeat(16),
                "traceFlags": 1,
                "traceId": "2".repeat(32),
            },
        }))));
    }

    // ---- readParentSessionId ----
    #[test]
    fn returns_the_immediate_parents_session_id() {
        assert_eq!(
            read_parent_session_id(&subagent_chain_ctx()).as_deref(),
            Some("wrun_parent_subagent")
        );
    }

    #[test]
    fn parent_session_id_is_undefined_for_top_level_runs() {
        assert_eq!(read_parent_session_id(&JsonObject::new()), None);
    }

    // ---- readParentLineage ----
    #[test]
    fn returns_the_parent_session_call_turn_and_root_ids() {
        assert_eq!(
            read_parent_lineage(&subagent_chain_ctx()),
            ParentLineage {
                call_id: Some("call_subagent_0".into()),
                root_session_id: Some("wrun_top_level_session".into()),
                session_id: Some("wrun_parent_subagent".into()),
                turn_id: Some("turn_0".into()),
            }
        );
    }

    #[test]
    fn returns_an_empty_lineage_for_top_level_runs() {
        assert_eq!(
            read_parent_lineage(&JsonObject::new()),
            ParentLineage::default()
        );
    }

    // ---- readRootSessionId ----
    #[test]
    fn reads_the_denormalized_root_session_id_the_parent_carries() {
        assert_eq!(
            read_root_session_id(&subagent_chain_ctx()).as_deref(),
            Some("wrun_top_level_session")
        );
    }

    #[test]
    fn root_session_id_is_undefined_for_top_level_runs() {
        assert_eq!(read_root_session_id(&JsonObject::new()), None);
    }

    #[test]
    fn root_session_id_is_undefined_when_a_malformed_parent_omits_the_root() {
        assert_eq!(
            read_root_session_id(&obj(json!({
                "eve.parentSession": {
                    "sessionId": "wrun_parent",
                    "turn": { "id": "turn_0", "sequence": 0 },
                },
            }))),
            None
        );
    }

    // ---- readChannelRequestId ----
    #[test]
    fn returns_the_channel_request_id_when_the_context_slot_is_well_formed() {
        assert_eq!(
            read_channel_request_id(&obj(json!({"eve.channelRequestId": "req_123"}))).as_deref(),
            Some("req_123")
        );
    }

    #[test]
    fn channel_request_id_is_undefined_when_the_slot_is_missing_or_malformed() {
        assert_eq!(read_channel_request_id(&JsonObject::new()), None);
        assert_eq!(
            read_channel_request_id(&obj(json!({"eve.channelRequestId": ""}))),
            None
        );
        assert_eq!(
            read_channel_request_id(&obj(json!({"eve.channelRequestId": 42}))),
            None
        );
    }

    // ---- deriveSessionTitle ----
    #[test]
    fn collapses_whitespace_and_trims_plain_string_messages() {
        assert_eq!(
            derive_session_title(&UserContent::text("  hello\n\nworld   ")).as_deref(),
            Some("hello world")
        );
    }

    #[test]
    fn joins_the_text_parts_of_a_multimodal_user_content_array() {
        let message: UserContent = serde_json::from_value(json!([
            { "type": "text", "text": "look at" },
            { "type": "image", "image": "https://example.com/a.png" },
            { "type": "text", "text": "this" },
        ]))
        .expect("user content");
        assert_eq!(
            derive_session_title(&message).as_deref(),
            Some("look at this")
        );
    }

    #[test]
    fn returns_undefined_when_no_plain_text_content_is_available() {
        assert_eq!(derive_session_title(&UserContent::text("")), None);
        let image_only: UserContent =
            serde_json::from_value(json!([{ "type": "image", "image": "https://x" }]))
                .expect("user content");
        assert_eq!(derive_session_title(&image_only), None);
    }

    #[test]
    fn truncates_long_titles_to_the_max_code_points_with_a_trailing_ellipsis() {
        let title = derive_session_title(&UserContent::text(
            "x".repeat(EVE_SESSION_TITLE_MAX_CHARS + 120),
        ))
        .expect("title");
        assert_eq!(title.chars().count(), EVE_SESSION_TITLE_MAX_CHARS);
        assert!(title.ends_with('…'));
    }

    #[test]
    fn never_splits_a_surrogate_pair_at_the_truncation_boundary() {
        let leading = "x".repeat(EVE_SESSION_TITLE_MAX_CHARS - 1);
        let title = derive_session_title(&UserContent::text(format!("{leading}🚀tail")));
        assert_eq!(title, Some(format!("{leading}…")));
    }

    // ---- buildSessionAttributes ----
    #[test]
    fn emits_type_session_with_trigger_and_stored_title() {
        assert_eq!(
            build_session_attributes(&slack_channel_ctx()),
            attrs(&[
                ("$eve.channel_request_id", EveAttributeValue::Undefined),
                ("$eve.is_otel_trace_enabled", EveAttributeValue::Bool(false)),
                (
                    "$eve.is_trace_content_visible",
                    EveAttributeValue::Bool(true)
                ),
                ("$eve.schedule", EveAttributeValue::Undefined),
                ("$eve.trace_id", EveAttributeValue::Undefined),
                ("$eve.type", text("session")),
                ("$eve.trigger", text("slack")),
                ("$eve.title", text("ship the thing please")),
            ])
        );
    }

    #[test]
    fn omits_the_title_when_the_root_context_has_none() {
        assert_eq!(
            build_session_attributes(&JsonObject::new())["$eve.title"],
            EveAttributeValue::Undefined
        );
    }

    #[test]
    fn marks_unknown_sessions_denied_while_retaining_their_stored_title() {
        let attributes = build_session_attributes(&obj(json!({"eve.sessionTitle": "hi"})));
        assert_eq!(attributes["$eve.trigger"], EveAttributeValue::Undefined);
        assert_eq!(
            attributes["$eve.is_trace_content_visible"],
            EveAttributeValue::Bool(false)
        );
        assert_eq!(
            attributes["$eve.is_otel_trace_enabled"],
            EveAttributeValue::Bool(false)
        );
        assert_eq!(attributes["$eve.title"], text("hi"));
    }

    #[test]
    fn stamps_hosted_otel_enablement_without_suppressing_the_stored_title() {
        let attributes = build_session_attributes(&obj(json!({
            "eve.otelTraceEnabled": true,
            "eve.sessionTitle": "private prompt",
        })));
        assert_eq!(
            attributes["$eve.is_otel_trace_enabled"],
            EveAttributeValue::Bool(true)
        );
        assert_eq!(
            attributes["$eve.is_trace_content_visible"],
            EveAttributeValue::Bool(false)
        );
        assert_eq!(attributes["$eve.title"], text("private prompt"));
    }

    #[test]
    fn allows_unknown_session_content_in_development() {
        let mut conversation = unknown_conversation();
        conversation["environment"] = json!("development");
        let attributes = build_session_attributes(&obj(json!({
            "eve.conversation": conversation,
            "eve.sessionTitle": "local prompt",
        })));
        assert_eq!(
            attributes["$eve.is_trace_content_visible"],
            EveAttributeValue::Bool(true)
        );
        assert_eq!(attributes["$eve.title"], text("local prompt"));
    }

    #[test]
    fn session_emits_the_channel_request_id_when_present() {
        let ctx = with(
            slack_channel_ctx(),
            "eve.channelRequestId",
            json!("req_session"),
        );
        assert_eq!(
            build_session_attributes(&ctx)["$eve.channel_request_id"],
            text("req_session")
        );
    }

    #[test]
    fn emits_the_schedule_while_retaining_the_target_channel_trigger() {
        let ctx = with(
            slack_channel_ctx(),
            "eve.scheduleId",
            json!("dynamic-tasks"),
        );
        let attributes = build_session_attributes(&ctx);
        assert_eq!(attributes["$eve.schedule"], text("dynamic-tasks"));
        assert_eq!(attributes["$eve.trigger"], text("slack"));
    }

    #[test]
    fn session_emits_the_trace_id_from_a_sampled_trace_seed() {
        let ctx = with(
            slack_channel_ctx(),
            "eve.sessionTraceSeed",
            json!({ "spanId": "a".repeat(16), "traceFlags": 1, "traceId": "b".repeat(32) }),
        );
        assert_eq!(
            build_session_attributes(&ctx)["$eve.trace_id"],
            text(&"b".repeat(32))
        );
    }

    #[test]
    fn withholds_the_trace_id_from_an_unsampled_trace_seed() {
        let ctx = with(
            slack_channel_ctx(),
            "eve.sessionTraceSeed",
            json!({ "spanId": "a".repeat(16), "traceFlags": 0, "traceId": "b".repeat(32) }),
        );
        assert_eq!(
            build_session_attributes(&ctx)["$eve.trace_id"],
            EveAttributeValue::Undefined
        );
    }

    // ---- buildSubagentRootAttributes ----
    #[test]
    fn emits_type_subagent_with_parent_root_session_subagent_node_and_trigger() {
        let ctx = subagent_chain_ctx();
        assert_eq!(
            build_subagent_root_attributes(linear_input(&ctx)),
            attrs(&[
                ("$eve.channel_request_id", EveAttributeValue::Undefined),
                ("$eve.is_otel_trace_enabled", EveAttributeValue::Bool(false)),
                (
                    "$eve.is_trace_content_visible",
                    EveAttributeValue::Bool(true)
                ),
                ("$eve.trace_id", EveAttributeValue::Undefined),
                ("$eve.type", text("subagent")),
                ("$eve.parent", text("wrun_parent_subagent")),
                ("$eve.parent_call", text("call_subagent_0")),
                ("$eve.parent_turn", text("turn_0")),
                ("$eve.root", text("wrun_top_level_session")),
                ("$eve.subagent", text("subagents/linear")),
                ("$eve.trigger", text("slack")),
            ])
        );
    }

    #[test]
    fn subagent_emits_the_channel_request_id_when_present() {
        let ctx = with(
            subagent_chain_ctx(),
            "eve.channelRequestId",
            json!("req_subagent"),
        );
        let mut input = linear_input(&ctx);
        input.parent_call_id = None;
        input.parent_turn_id = None;
        assert_eq!(
            build_subagent_root_attributes(input)["$eve.channel_request_id"],
            text("req_subagent")
        );
    }

    #[test]
    fn subagent_emits_the_trace_id_from_a_sampled_trace_seed() {
        let ctx = with(
            subagent_chain_ctx(),
            "eve.sessionTraceSeed",
            json!({ "spanId": "e".repeat(16), "traceFlags": 1, "traceId": "f".repeat(32) }),
        );
        assert_eq!(
            build_subagent_root_attributes(linear_input(&ctx))["$eve.trace_id"],
            text(&"f".repeat(32))
        );
    }

    // ---- readSessionTraceId ----
    #[test]
    fn returns_the_trace_id_from_a_sampled_seed() {
        assert_eq!(
            read_session_trace_id(&obj(json!({
                "eve.sessionTraceSeed": { "spanId": "a".repeat(16), "traceFlags": 1, "traceId": "b".repeat(32) },
            }))),
            Some("b".repeat(32))
        );
    }

    #[test]
    fn trace_id_is_undefined_for_an_unsampled_seed() {
        assert_eq!(
            read_session_trace_id(&obj(json!({
                "eve.sessionTraceSeed": { "spanId": "a".repeat(16), "traceFlags": 0, "traceId": "b".repeat(32) },
            }))),
            None
        );
    }

    #[test]
    fn trace_id_is_undefined_when_a_malformed_durable_decision_resolves_to_drop() {
        assert_eq!(
            read_session_trace_id(&obj(json!({
                "eve.sessionTraceSeed": {
                    "decision": { "action": "record", "recordInputs": "yes", "recordOutputs": true },
                    "spanId": "a".repeat(16),
                    "traceFlags": 1,
                    "traceId": "b".repeat(32),
                },
            }))),
            None
        );
    }

    #[test]
    fn trace_id_is_undefined_when_no_seed_is_present() {
        assert_eq!(read_session_trace_id(&JsonObject::new()), None);
    }
}
