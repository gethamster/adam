//! Runtime action requests and results (`shared/action-types.ts`).

use serde::{Deserialize, Serialize};

use crate::agent_turn_outcome::AgentTurnOutcome;
use crate::json::{JsonObject, JsonValue};
use crate::token_usage::TokenUsage;

crate::literal_marker!(ToolCallKind = "tool-call");
crate::literal_marker!(ToolResultKind = "tool-result");
crate::literal_marker!(SubagentResultKind = "subagent-result");
crate::literal_marker!(ChildOrigin = "child");
crate::literal_marker!(DispatchOrigin = "dispatch");
crate::literal_marker!(WorkflowTaskKind = "workflow-task");
crate::literal_marker!(WorkingStatus = "working");

/// Eve-owned `tool-call` action requested by the model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ToolCallActionRequest {
    pub call_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_call_id: Option<String>,
    pub input: JsonObject,
    #[serde(default)]
    pub kind: ToolCallKind,
    pub tool_name: String,
}

/// Eve-owned action request surfaced by the harness.
///
/// `tool-call` covers ordinary model-visible calls, including framework task controls. Deferred
/// workflow and subagent execution uses [`WorkflowTaskRequest`] instead.
///
/// [`RuntimeActionRequest::WorkflowToolCall`] is eve's in-process marked `tool-call`
/// (`markRuntimeWorkflowToolAction`): it serializes as a plain `tool-call` exactly as eve's does
/// (the marker is a non-enumerable symbol, so it never reaches the wire), while the older explicit
/// `workflow-tool-call` protocol kind still deserializes into it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "kebab-case",
    deny_unknown_fields,
    into = "RuntimeActionRequestWire"
)]
pub enum RuntimeActionRequest {
    LoadSkill {
        #[serde(rename = "callId")]
        call_id: String,
        input: JsonObject,
    },
    RemoteAgentCall {
        #[serde(rename = "callId")]
        call_id: String,
        description: String,
        input: JsonObject,
        name: String,
        #[serde(rename = "nodeId")]
        node_id: String,
        #[serde(rename = "remoteAgentName")]
        remote_agent_name: String,
    },
    SubagentCall {
        #[serde(rename = "callId")]
        call_id: String,
        description: String,
        input: JsonObject,
        name: String,
        #[serde(rename = "nodeId")]
        node_id: String,
        #[serde(rename = "subagentName")]
        subagent_name: String,
    },
    ToolCall {
        #[serde(rename = "callId")]
        call_id: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "parentCallId"
        )]
        parent_call_id: Option<String>,
        input: JsonObject,
        #[serde(rename = "toolName")]
        tool_name: String,
    },
    WorkflowToolCall {
        #[serde(rename = "callId")]
        call_id: String,
        input: JsonObject,
        #[serde(rename = "toolName")]
        tool_name: String,
        #[serde(rename = "workflowId")]
        workflow_id: String,
    },
}

/// The serialized shape of [`RuntimeActionRequest`]: every variant but the marked workflow call,
/// which is written as the plain `tool-call` eve puts on the wire.
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
enum RuntimeActionRequestWire {
    LoadSkill {
        #[serde(rename = "callId")]
        call_id: String,
        input: JsonObject,
    },
    RemoteAgentCall {
        #[serde(rename = "callId")]
        call_id: String,
        description: String,
        input: JsonObject,
        name: String,
        #[serde(rename = "nodeId")]
        node_id: String,
        #[serde(rename = "remoteAgentName")]
        remote_agent_name: String,
    },
    SubagentCall {
        #[serde(rename = "callId")]
        call_id: String,
        description: String,
        input: JsonObject,
        name: String,
        #[serde(rename = "nodeId")]
        node_id: String,
        #[serde(rename = "subagentName")]
        subagent_name: String,
    },
    ToolCall {
        #[serde(rename = "callId")]
        call_id: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "parentCallId"
        )]
        parent_call_id: Option<String>,
        input: JsonObject,
        #[serde(rename = "toolName")]
        tool_name: String,
    },
}

impl From<RuntimeActionRequest> for RuntimeActionRequestWire {
    fn from(value: RuntimeActionRequest) -> Self {
        match value {
            RuntimeActionRequest::LoadSkill { call_id, input } => {
                RuntimeActionRequestWire::LoadSkill { call_id, input }
            }
            RuntimeActionRequest::RemoteAgentCall {
                call_id,
                description,
                input,
                name,
                node_id,
                remote_agent_name,
            } => RuntimeActionRequestWire::RemoteAgentCall {
                call_id,
                description,
                input,
                name,
                node_id,
                remote_agent_name,
            },
            RuntimeActionRequest::SubagentCall {
                call_id,
                description,
                input,
                name,
                node_id,
                subagent_name,
            } => RuntimeActionRequestWire::SubagentCall {
                call_id,
                description,
                input,
                name,
                node_id,
                subagent_name,
            },
            RuntimeActionRequest::ToolCall {
                call_id,
                parent_call_id,
                input,
                tool_name,
            } => RuntimeActionRequestWire::ToolCall {
                call_id,
                parent_call_id,
                input,
                tool_name,
            },
            RuntimeActionRequest::WorkflowToolCall {
                call_id,
                input,
                tool_name,
                ..
            } => RuntimeActionRequestWire::ToolCall {
                call_id,
                parent_call_id: None,
                input,
                tool_name,
            },
        }
    }
}

impl RuntimeActionRequest {
    pub fn call_id(&self) -> &str {
        match self {
            RuntimeActionRequest::LoadSkill { call_id, .. }
            | RuntimeActionRequest::RemoteAgentCall { call_id, .. }
            | RuntimeActionRequest::SubagentCall { call_id, .. }
            | RuntimeActionRequest::ToolCall { call_id, .. }
            | RuntimeActionRequest::WorkflowToolCall { call_id, .. } => call_id,
        }
    }
    /// A child observation has a distinct identity from any actual model call.
    pub fn parent_call_id(&self) -> Option<&str> {
        match self {
            Self::ToolCall { parent_call_id, .. } => parent_call_id.as_deref(),
            _ => None,
        }
    }
    pub fn input(&self) -> &JsonObject {
        match self {
            RuntimeActionRequest::LoadSkill { input, .. }
            | RuntimeActionRequest::RemoteAgentCall { input, .. }
            | RuntimeActionRequest::SubagentCall { input, .. }
            | RuntimeActionRequest::ToolCall { input, .. }
            | RuntimeActionRequest::WorkflowToolCall { input, .. } => input,
        }
    }
    /// Reads the in-process marker or the older explicit protocol action kind
    /// (`isRuntimeWorkflowToolAction`). The marker does not survive serialization, as eve's
    /// symbol does not.
    pub fn is_workflow_tool_action(&self) -> bool {
        matches!(self, RuntimeActionRequest::WorkflowToolCall { .. })
    }
}

impl From<ToolCallActionRequest> for RuntimeActionRequest {
    fn from(value: ToolCallActionRequest) -> Self {
        RuntimeActionRequest::ToolCall {
            call_id: value.call_id,
            parent_call_id: value.parent_call_id,
            input: value.input,
            tool_name: value.tool_name,
        }
    }
}

impl TryFrom<RuntimeActionRequest> for ToolCallActionRequest {
    type Error = RuntimeActionRequest;
    fn try_from(value: RuntimeActionRequest) -> Result<Self, Self::Error> {
        match value {
            RuntimeActionRequest::ToolCall {
                call_id,
                parent_call_id,
                input,
                tool_name,
            } => Ok(ToolCallActionRequest {
                call_id,
                parent_call_id,
                input,
                kind: ToolCallKind,
                tool_name,
            }),
            other => Err(other),
        }
    }
}

/// Internal agent dispatch request owned by a workflow task (`RuntimeAgentDispatchRequest`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum RuntimeAgentDispatchRequest {
    RemoteAgentCall {
        #[serde(rename = "callId")]
        call_id: String,
        description: String,
        input: JsonObject,
        name: String,
        #[serde(rename = "nodeId")]
        node_id: String,
        #[serde(rename = "remoteAgentName")]
        remote_agent_name: String,
    },
    SubagentCall {
        #[serde(rename = "callId")]
        call_id: String,
        description: String,
        input: JsonObject,
        name: String,
        #[serde(rename = "nodeId")]
        node_id: String,
        #[serde(rename = "subagentName")]
        subagent_name: String,
    },
}

/// One workflow task requested by the harness. The turn owner starts the durable run named by
/// `workflow_id`; blocking tools wait for its result, while background tools settle after task
/// admission.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowTaskRequest {
    /// Integrity evidence minted after the exact call passed its native policy gate.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::workflow_admission::decode_admission"
    )]
    pub admission: Option<crate::workflow_admission::WorkflowTaskAdmission>,
    pub call_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execute_input: Option<JsonValue>,
    pub input: JsonObject,
    #[serde(default)]
    pub kind: WorkflowTaskKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub tool_name: String,
    pub workflow_id: String,
}

/// Runtime-owned authored tool-result projected back into a harness resume call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ToolResultActionResult {
    pub call_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
    #[serde(default)]
    pub kind: ToolResultKind,
    pub output: JsonValue,
    pub tool_name: String,
}

/// Historical admission marker retained for reading existing streams.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BackgroundTaskReceipt {
    pub status: WorkingStatus,
    pub task_id: String,
}

/// Subagent result produced by a dispatched child session and delivered back through the parent's
/// resume hook. See `action-types.ts` for the at-least-once dispatch trade-off.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SubagentChildResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_task: Option<BackgroundTaskReceipt>,
    pub call_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
    #[serde(default)]
    pub kind: SubagentResultKind,
    #[serde(default)]
    pub origin: ChildOrigin,
    pub outcome: AgentTurnOutcome,
    pub output: JsonValue,
    pub subagent_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<TokenUsage>,
}

/// Subagent failure synthesized on the parent side when no child produced a result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SubagentDispatchFailure {
    pub call_id: String,
    pub is_error: crate::True,
    #[serde(default)]
    pub kind: SubagentResultKind,
    #[serde(default)]
    pub origin: DispatchOrigin,
    pub output: JsonValue,
    pub subagent_name: String,
}

/// Runtime-owned subagent result, discriminated on `origin`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SubagentResult {
    Child(SubagentChildResult),
    Dispatch(SubagentDispatchFailure),
}

impl SubagentResult {
    pub fn call_id(&self) -> &str {
        match self {
            SubagentResult::Child(r) => &r.call_id,
            SubagentResult::Dispatch(r) => &r.call_id,
        }
    }
    pub fn subagent_name(&self) -> &str {
        match self {
            SubagentResult::Child(r) => &r.subagent_name,
            SubagentResult::Dispatch(r) => &r.subagent_name,
        }
    }
    pub fn output(&self) -> &JsonValue {
        match self {
            SubagentResult::Child(r) => &r.output,
            SubagentResult::Dispatch(r) => &r.output,
        }
    }
    pub fn is_error(&self) -> bool {
        match self {
            SubagentResult::Child(r) => r.is_error == Some(true),
            SubagentResult::Dispatch(_) => true,
        }
    }
}

/// Runtime-owned action result produced by framework-owned loading code.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LoadSkillActionResult {
    pub call_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
    pub output: JsonValue,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// Runtime-owned action result produced by framework-owned runtime code.
#[derive(Clone, Debug, PartialEq)]
pub enum RuntimeActionResult {
    LoadSkillResult(LoadSkillActionResult),
    SubagentResult(SubagentResult),
    ToolResult(ToolResultActionResult),
}

impl RuntimeActionResult {
    pub fn parent_call_id(&self) -> Option<&str> {
        match self {
            Self::ToolResult(result) => result.parent_call_id.as_deref(),
            _ => None,
        }
    }

    pub fn call_id(&self) -> &str {
        match self {
            RuntimeActionResult::LoadSkillResult(r) => &r.call_id,
            RuntimeActionResult::SubagentResult(r) => r.call_id(),
            RuntimeActionResult::ToolResult(r) => &r.call_id,
        }
    }
    pub fn output(&self) -> &JsonValue {
        match self {
            RuntimeActionResult::LoadSkillResult(r) => &r.output,
            RuntimeActionResult::SubagentResult(r) => r.output(),
            RuntimeActionResult::ToolResult(r) => &r.output,
        }
    }
    pub fn is_error(&self) -> bool {
        match self {
            RuntimeActionResult::LoadSkillResult(r) => r.is_error == Some(true),
            RuntimeActionResult::SubagentResult(r) => r.is_error(),
            RuntimeActionResult::ToolResult(r) => r.is_error == Some(true),
        }
    }
    pub fn kind(&self) -> &'static str {
        match self {
            RuntimeActionResult::LoadSkillResult(_) => "load-skill-result",
            RuntimeActionResult::SubagentResult(_) => "subagent-result",
            RuntimeActionResult::ToolResult(_) => "tool-result",
        }
    }
}

impl Serialize for RuntimeActionResult {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            RuntimeActionResult::LoadSkillResult(r) => {
                // `kind` first, then the struct fields, mirroring zod's schema key order.
                #[derive(Serialize)]
                #[serde(rename_all = "camelCase")]
                struct Wire<'a> {
                    call_id: &'a str,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    is_error: Option<bool>,
                    kind: &'static str,
                    output: &'a JsonValue,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    name: Option<&'a str>,
                }
                Wire {
                    call_id: &r.call_id,
                    is_error: r.is_error,
                    kind: "load-skill-result",
                    output: &r.output,
                    name: r.name.as_deref(),
                }
                .serialize(s)
            }
            RuntimeActionResult::SubagentResult(r) => r.serialize(s),
            RuntimeActionResult::ToolResult(r) => r.serialize(s),
        }
    }
}

impl<'de> Deserialize<'de> for RuntimeActionResult {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let value = JsonValue::deserialize(d)?;
        let kind = value
            .get("kind")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| D::Error::missing_field("kind"))?;
        match kind {
            "load-skill-result" => {
                let mut object = value
                    .as_object()
                    .cloned()
                    .ok_or_else(|| D::Error::custom("expected an object"))?;
                object.remove("kind");
                LoadSkillActionResult::deserialize(JsonValue::Object(object))
                    .map(RuntimeActionResult::LoadSkillResult)
                    .map_err(D::Error::custom)
            }
            "subagent-result" => SubagentResult::deserialize(value)
                .map(RuntimeActionResult::SubagentResult)
                .map_err(D::Error::custom),
            "tool-result" => ToolResultActionResult::deserialize(value)
                .map(RuntimeActionResult::ToolResult)
                .map_err(D::Error::custom),
            other => Err(D::Error::unknown_variant(
                other,
                &["load-skill-result", "subagent-result", "tool-result"],
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn tool_call_round_trips_with_its_kind() {
        let value =
            json!({"callId": "c1", "input": {"a": 1}, "kind": "tool-call", "toolName": "bash"});
        let parsed: ToolCallActionRequest = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(&parsed).unwrap(), value);
        let as_enum: RuntimeActionRequest = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(&as_enum).unwrap(), value);
        assert!(
            serde_json::from_value::<ToolCallActionRequest>(
                json!({"callId": "c1", "input": {}, "kind": "nope", "toolName": "x"})
            )
            .is_err()
        );
    }

    #[test]
    fn nested_tool_call_preserves_parent_while_legacy_wire_stays_unchanged() {
        let nested = json!({"callId":"parent:1","parentCallId":"parent","input":{"x":1},"kind":"tool-call","toolName":"notes__save"});
        let parsed: ToolCallActionRequest = serde_json::from_value(nested.clone()).unwrap();
        assert_eq!(serde_json::to_value(&parsed).unwrap(), nested);
        let action = RuntimeActionRequest::from(parsed);
        assert_eq!(serde_json::to_value(&action).unwrap(), nested);
        let restored: RuntimeActionRequest = serde_json::from_value(nested.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(ToolCallActionRequest::try_from(restored).unwrap()).unwrap(),
            nested
        );
        assert!(
            serde_json::from_value::<RuntimeActionRequest>(
                json!({"callId":"c","parentCallId":42,"input":{},"kind":"tool-call","toolName":"x"})
            )
            .is_err()
        );
    }

    #[test]
    fn nested_tool_result_preserves_parent_and_legacy_omission() {
        for parent in [None, Some("parent")] {
            let mut value = json!({"callId":"parent:1","kind":"tool-result","toolName":"notes__save","output":true});
            if let Some(parent) = parent {
                value["parentCallId"] = json!(parent);
            }
            let result: RuntimeActionResult = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(serde_json::to_value(result).unwrap(), value);
        }
    }

    #[test]
    fn a_marked_workflow_tool_call_serializes_as_a_plain_tool_call() {
        let marked = RuntimeActionRequest::WorkflowToolCall {
            call_id: "c1".into(),
            input: JsonObject::new(),
            tool_name: "delegate".into(),
            workflow_id: "workflow//x".into(),
        };
        let plain =
            json!({"callId": "c1", "input": {}, "kind": "tool-call", "toolName": "delegate"});
        assert_eq!(serde_json::to_value(&marked).unwrap(), plain);
        // The older explicit protocol kind still reads back as the marked call.
        let older: RuntimeActionRequest = serde_json::from_value(json!({
            "callId": "c1", "input": {}, "kind": "workflow-tool-call",
            "toolName": "delegate", "workflowId": "workflow//x",
        }))
        .unwrap();
        assert!(older.is_workflow_tool_action());
    }

    #[test]
    fn action_result_dispatches_on_kind() {
        let tool = json!({"callId": "c", "kind": "tool-result", "output": "ok", "toolName": "t"});
        let parsed: RuntimeActionResult = serde_json::from_value(tool.clone()).unwrap();
        assert!(matches!(parsed, RuntimeActionResult::ToolResult(_)));
        assert_eq!(serde_json::to_value(&parsed).unwrap(), tool);

        let skill =
            json!({"callId": "c", "kind": "load-skill-result", "output": {"x": 1}, "name": "s"});
        let parsed: RuntimeActionResult = serde_json::from_value(skill.clone()).unwrap();
        assert_eq!(serde_json::to_value(&parsed).unwrap(), skill);

        let child = json!({
            "callId": "c", "kind": "subagent-result", "origin": "child",
            "outcome": {"kind": "terminal", "result": {"kind": "succeeded", "output": 1}, "usageDelta": {"cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 1, "outputTokens": 2}},
            "output": 1, "subagentName": "s"
        });
        let parsed: RuntimeActionResult = serde_json::from_value(child.clone()).unwrap();
        assert!(matches!(
            parsed,
            RuntimeActionResult::SubagentResult(SubagentResult::Child(_))
        ));
        assert_eq!(serde_json::to_value(&parsed).unwrap(), child);

        let dispatch = json!({"callId": "c", "isError": true, "kind": "subagent-result", "origin": "dispatch", "output": "boom", "subagentName": "s"});
        let parsed: RuntimeActionResult = serde_json::from_value(dispatch.clone()).unwrap();
        assert!(matches!(
            parsed,
            RuntimeActionResult::SubagentResult(SubagentResult::Dispatch(_))
        ));
        assert_eq!(serde_json::to_value(&parsed).unwrap(), dispatch);
    }
}
