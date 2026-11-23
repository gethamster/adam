//! Messages between authored workflow tool runs and their owning session
//! (`execution/tools/workflow/messages.ts`, `execution/tools/subagent/invoke-agent.ts`).

use serde::{Deserialize, Serialize};

use crate::action_types::SubagentChildResult;
use crate::input::{InputDisplay, InputOption, InputRequest};
use crate::json::{JsonObject, JsonValue};
use crate::session::{ResponderIdentity, SubagentAuthorizationEventHookPayload};
use crate::user_content::UserContent;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowToolRunOwner {
    pub inbox: String,
}

/// Input a workflow tool passes to `agent()`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InternalAgentInput {
    /// Private authored model selection; validated by the receiving local child owner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub message: UserContent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    pub target: String,
}

/// Requests the owner must apply on the run's behalf because they touch owner-held state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum WorkflowToolAgentRequest {
    AgentInvoke {
        input: InternalAgentInput,
        #[serde(rename = "invocationId")]
        invocation_id: String,
    },
    AgentSettled {
        result: SubagentChildResult,
    },
}

/// A question authored with `ask()` from a workflow tool, before owner normalization.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolInputRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_freeform: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<InputDisplay>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<Vec<InputOption>>,
    pub prompt: String,
}

/// The outcome of asking for input; cancellation and unavailable input carry no answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolInputResponseStatus {
    #[default]
    Answered,
    Cancelled,
    Unavailable,
}

impl ToolInputResponseStatus {
    fn is_answered(&self) -> bool {
        *self == Self::Answered
    }
}

/// The human's answer to a [`ToolInputRequest`], or its non-answer outcome.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", try_from = "ToolInputResponseWire")]
pub struct ToolInputResponse {
    /// Answered remains implicit in the supported earlier wire form.
    #[serde(default, skip_serializing_if = "ToolInputResponseStatus::is_answered")]
    pub status: ToolInputResponseStatus,
    /// Accepted answerer, independent of the workflow run's requester authentication.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_responder"
    )]
    pub responder: Option<ResponderIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

impl ToolInputResponse {
    pub fn cancelled() -> Self {
        Self {
            status: ToolInputResponseStatus::Cancelled,
            ..Self::default()
        }
    }

    pub fn unavailable() -> Self {
        Self {
            status: ToolInputResponseStatus::Unavailable,
            ..Self::default()
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolInputResponseWire {
    #[serde(default)]
    status: ToolInputResponseStatus,
    #[serde(default, deserialize_with = "deserialize_responder")]
    responder: Option<ResponderIdentity>,
    #[serde(default)]
    option_id: Option<String>,
    #[serde(default)]
    text: Option<String>,
}

impl TryFrom<ToolInputResponseWire> for ToolInputResponse {
    type Error = &'static str;

    fn try_from(value: ToolInputResponseWire) -> Result<Self, Self::Error> {
        if value.status != ToolInputResponseStatus::Answered
            && (value.responder.is_some() || value.option_id.is_some() || value.text.is_some())
        {
            return Err("A non-answer cannot contain answer content or a responder.");
        }
        Ok(Self {
            status: value.status,
            responder: value.responder,
            option_id: value.option_id,
            text: value.text,
        })
    }
}

fn deserialize_responder<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<ResponderIdentity>, D::Error> {
    use serde::de::Error;
    Option::<JsonValue>::deserialize(d)?
        .map(|value| crate::session::parse_responder_identity(&value).map_err(D::Error::custom))
        .transpose()
}

/// Server-derived remote answer coordinates. IDs locate private authority; they do not grant it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteWorkflowAnswerTarget {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    /// Parent runtime node whose registry authored the remote. Missing on older retained routes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_node_id: Option<String>,
    pub name: String,
    pub url: String,
    pub resolver_id: String,
}

/// One request a workflow tool run sends to its owner.
#[derive(Clone, Debug, PartialEq)]
pub enum WorkflowToolRequest {
    Agent(WorkflowToolAgentRequest),
    Interaction {
        payload: crate::SubagentInteractionHookPayload,
    },
    Authorization {
        event: SubagentAuthorizationEventHookPayload,
    },
    Ask {
        request: ToolInputRequest,
    },
    Input(InputRequest),
    InputBatch {
        requests: Vec<InputRequest>,
    },
}

impl Serialize for WorkflowToolRequest {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            WorkflowToolRequest::Agent(request) => request.serialize(s),
            WorkflowToolRequest::Interaction { payload } => {
                #[derive(Serialize)]
                struct Wire<'a> {
                    kind: &'static str,
                    payload: &'a crate::SubagentInteractionHookPayload,
                }
                Wire {
                    kind: "interaction-request",
                    payload,
                }
                .serialize(s)
            }
            WorkflowToolRequest::Authorization { event } => {
                #[derive(Serialize)]
                struct Wire<'a> {
                    event: &'a SubagentAuthorizationEventHookPayload,
                    kind: &'static str,
                }
                Wire {
                    event,
                    kind: "authorization-request",
                }
                .serialize(s)
            }
            WorkflowToolRequest::Ask { request } => {
                #[derive(Serialize)]
                struct Wire<'a> {
                    kind: &'static str,
                    request: &'a ToolInputRequest,
                }
                Wire {
                    kind: "ask",
                    request,
                }
                .serialize(s)
            }
            WorkflowToolRequest::Input(request) => request.serialize(s),
            WorkflowToolRequest::InputBatch { requests } => {
                #[derive(Serialize)]
                struct Wire<'a> {
                    kind: &'static str,
                    requests: &'a [InputRequest],
                }
                Wire {
                    kind: "input-batch",
                    requests,
                }
                .serialize(s)
            }
        }
    }
}

impl<'de> Deserialize<'de> for WorkflowToolRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let value = JsonValue::deserialize(d)?;
        let kind = value
            .get("kind")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| D::Error::missing_field("kind"))?;
        match kind {
            "agent-invoke" | "agent-settled" => WorkflowToolAgentRequest::deserialize(value)
                .map(WorkflowToolRequest::Agent)
                .map_err(D::Error::custom),
            "interaction-request" => {
                let payload = value
                    .get("payload")
                    .ok_or_else(|| D::Error::missing_field("payload"))?;
                crate::SubagentInteractionHookPayload::deserialize(payload)
                    .map(|payload| WorkflowToolRequest::Interaction { payload })
                    .map_err(D::Error::custom)
            }
            "authorization-request" => {
                let event = value
                    .get("event")
                    .ok_or_else(|| D::Error::missing_field("event"))?;
                SubagentAuthorizationEventHookPayload::deserialize(event)
                    .map(|event| WorkflowToolRequest::Authorization { event })
                    .map_err(D::Error::custom)
            }
            "ask" => {
                let request = value
                    .get("request")
                    .ok_or_else(|| D::Error::missing_field("request"))?;
                ToolInputRequest::deserialize(request)
                    .map(|request| WorkflowToolRequest::Ask { request })
                    .map_err(D::Error::custom)
            }
            "input-batch" => {
                let requests = value
                    .get("requests")
                    .ok_or_else(|| D::Error::missing_field("requests"))?;
                Vec::<InputRequest>::deserialize(requests)
                    .map(|requests| WorkflowToolRequest::InputBatch { requests })
                    .map_err(D::Error::custom)
            }
            "question" | "session-limit" | "tool-approval" => InputRequest::deserialize(value)
                .map(WorkflowToolRequest::Input)
                .map_err(D::Error::custom),
            other => Err(D::Error::unknown_variant(
                other,
                &[
                    "agent-invoke",
                    "agent-settled",
                    "authorization-request",
                    "interaction-request",
                    "ask",
                    "input-batch",
                    "question",
                    "session-limit",
                    "tool-approval",
                ],
            )),
        }
    }
}

/// Identifies the sending workflow tool run to an owner shared by many runs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowToolRunRef {
    pub call_id: String,
    pub execution: WorkflowToolExecution,
    pub input: JsonObject,
    pub run_id: String,
    pub sequence: u64,
    pub step_index: u64,
    pub tool_name: String,
    pub turn_id: String,
    /// Set when this run executes a session-owned (background) task; absent for a blocking run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkflowToolExecution {
    Background,
    Blocking,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "lowercase")]
pub enum WorkflowToolRunOutcome {
    Completed {
        output: JsonValue,
    },
    Failed {
        error: JsonValue,
    },
    Cancelled {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowToolRunReport {
    pub from: WorkflowToolRunRef,
    pub update: JsonValue,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestCoordinates {
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowToolRunRequestMessage {
    /// Publication source correlation; native invocation ownership is checked separately.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_source: Option<String>,
    /// Preserved runtime provenance for a child prompt; absent for the workflow's own ask hook.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_owner: Option<crate::session::SubagentInputRequestOwner>,
    pub from: WorkflowToolRunRef,
    pub reply_to: String,
    pub request: WorkflowToolRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_coordinates: Option<RequestCoordinates>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowToolRunOutcomeMessage {
    pub from: WorkflowToolRunRef,
    pub result: WorkflowToolRunOutcome,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum WorkflowToolRunMessage {
    Report(WorkflowToolRunReport),
    Request(WorkflowToolRunRequestMessage),
    Outcome(WorkflowToolRunOutcomeMessage),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum WorkflowToolRunControlMessage {
    Cancel {
        reason: String,
    },
    /// Interrupts a blocking call body while leaving its owning turn and Tasks alive.
    Interrupt,
}

pub fn is_workflow_tool_run_control_message(value: &JsonValue) -> bool {
    match value.get("kind").and_then(JsonValue::as_str) {
        Some("cancel") => value.get("reason").is_some_and(JsonValue::is_string),
        Some("interrupt") => true,
        _ => false,
    }
}

#[cfg(test)]
mod responder_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn non_answer_outcomes_carry_no_answer_or_identity() {
        for response in [
            ToolInputResponse::cancelled(),
            ToolInputResponse::unavailable(),
        ] {
            let value = serde_json::to_value(&response).unwrap();
            assert_eq!(value.as_object().unwrap().len(), 1);
            assert_eq!(
                serde_json::from_value::<ToolInputResponse>(value).unwrap(),
                response
            );
        }
        for status in ["cancelled", "unavailable"] {
            for extra in [
                json!({"text":"answer"}),
                json!({"optionId":"yes"}),
                json!({"responder":{"authenticator":"test","principalId":"human","principalType":"user"}}),
            ] {
                let mut value = extra;
                value["status"] = json!(status);
                assert!(serde_json::from_value::<ToolInputResponse>(value).is_err());
            }
        }
    }

    #[test]
    fn answers_preserve_old_wire_defaults_and_project_only_public_identity() {
        let legacy = json!({"optionId":"yes", "text":"accepted"});
        let answer: ToolInputResponse = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(answer.status, ToolInputResponseStatus::Answered);
        assert!(answer.responder.is_none());
        assert_eq!(serde_json::to_value(answer).unwrap(), legacy);
        let old_target = json!({"name":"remote","url":"https://remote.test","resolverId":"remote"});
        let target: RemoteWorkflowAnswerTarget =
            serde_json::from_value(old_target.clone()).unwrap();
        assert!(target.owner_node_id.is_none());
        assert_eq!(serde_json::to_value(target).unwrap(), old_target);
        let auth: crate::SessionAuthContext = serde_json::from_value(json!({"attributes":{"token":"private-canary"},"authenticator":"verified","principalId":"bob","principalType":"user","issuer":"issuer","subject":"private-subject"})).unwrap();
        let public = ResponderIdentity::from(&auth);
        assert_eq!(
            serde_json::to_value(public).unwrap(),
            json!({"authenticator":"verified","principalId":"bob","principalType":"user","issuer":"issuer"})
        );
        for responder in [
            json!({"principalId":"bob"}),
            json!({"authenticator":"x","principalId":"bob","principalType":"user","attributes":{}}),
            json!({"authenticator":"x","principalId":7,"principalType":"user"}),
        ] {
            assert!(
                serde_json::from_value::<ToolInputResponse>(
                    json!({"text":"answer","responder":responder})
                )
                .is_err()
            );
        }
    }
}
