//! Private remote callback relay vocabulary. These are not native public stream events.

use serde::{Deserialize, Serialize};

use crate::{JsonObject, JsonValue, inbox::SessionInboxAddress};

crate::literal_marker!(SubagentInteractionKind = "subagent-interaction");

/// The callback-token owner's typed relay input for a current remote child.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentInteractionHookPayload {
    pub call_id: String,
    pub child_session_id: String,
    pub subagent_name: String,
    #[serde(default)]
    pub kind: SubagentInteractionKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route: Option<SubagentInteractionRoute>,
    pub events: Vec<SubagentInteractionEvent>,
}

/// Child-supplied route hints. The parent must replace remote authority from its binding.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentInteractionRoute {
    pub child_continuation_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_session_inbox: Option<SessionInboxAddress>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<SubagentInteractionRemote>,
}

/// An untrusted remote route claim received over the callback capability.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SubagentInteractionRemote {
    pub name: String,
    pub url: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forward_principal: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolver_id: Option<String>,
}

/// Child coordinates are deliberately distinct from the parent's stream coordinates.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RemoteInteractionSubject {
    Call {
        #[serde(rename = "callId")]
        call_id: String,
    },
    Turn {
        #[serde(rename = "turnId")]
        turn_id: String,
    },
    Task {
        #[serde(rename = "taskId")]
        task_id: String,
    },
    Response {
        #[serde(rename = "responseId")]
        response_id: String,
    },
}

/// The four lifecycle facts accepted on the remote callback channel.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum SubagentInteractionEvent {
    #[serde(rename = "interaction.opened")]
    Opened(RemoteInteractionOpened),
    #[serde(rename = "interaction.settled")]
    Settled(RemoteInteractionSettled),
    #[serde(rename = "response.admitted")]
    ResponseAdmitted(RemoteResponseAdmitted),
    #[serde(rename = "response.settled")]
    ResponseSettled(RemoteResponseSettled),
}

/// The child's original request, retained for ownership and native presentation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteInteractionOpened {
    pub interaction_id: String,
    pub subject: RemoteInteractionSubject,
    pub request: RemoteInteractionRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<RemoteInteractionOrigin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<RemoteInteractionAudience>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteInteractionAudience {
    pub principal_ids: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteInteractionOrigin {
    pub session_id: String,
    pub interaction_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call: Option<RemoteInteractionCall>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteInteractionCall {
    pub call_id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<JsonValue>,
}

/// Presentation vocabulary is open; unfamiliar hints do not create runtime authority.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteInteractionRequest {
    pub kind: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<Vec<RemoteInteractionOption>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_freeform: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<RemoteInteractionLink>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sign_in: Option<RemoteSignInChallenge>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteInteractionLink {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteInteractionOption {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub style: Option<String>,
}

/// Child grant and waitsOn claims are intentionally absent and dropped on decoding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteSignInChallenge {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub callback_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<RemoteSignInPrincipal>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteSignInPrincipal {
    pub r#type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteInteractionSettled {
    pub interaction_id: String,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<JsonObject>,
}

/// Delivery IDs associate admission only; they are not native committed receipts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteResponseAdmitted {
    pub interaction_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteResponseSettled {
    pub interaction_id: String,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Retained original coordinates of a child interaction and its actual parent mirror position.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteInteractionOwner {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_continuation_token: Option<String>,
    pub call_id: String,
    pub child_session_id: String,
    pub subagent_name: String,
    pub interaction_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_source: Option<String>,
    pub subject: RemoteInteractionSubject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<RemoteInteractionOrigin>,
    pub parent_position: crate::RequestCoordinates,
    pub request: RemoteInteractionRequest,
}

impl SubagentInteractionHookPayload {
    /// Checks callback identity and source coordinates without granting route authority.
    pub fn is_valid(&self) -> bool {
        if self.call_id.is_empty()
            || self.child_session_id.is_empty()
            || self.subagent_name.is_empty()
        {
            return false;
        }
        if let Some(route) = &self.route {
            if route.child_continuation_token.is_empty()
                || route.input_source.as_ref().is_some_and(String::is_empty)
                || route
                    .child_session_inbox
                    .as_ref()
                    .is_some_and(|inbox| inbox.session_id.is_empty())
                || route.remote.as_ref().is_some_and(|remote| {
                    remote.name.is_empty()
                        || remote.session_id.is_empty()
                        || url::Url::parse(&remote.url).is_err()
                        || remote.resolver_id.as_ref().is_some_and(String::is_empty)
                })
            {
                return false;
            }
        }
        self.events.iter().all(|event| match event {
            SubagentInteractionEvent::Opened(data) => {
                !data.interaction_id.is_empty()
                    && data.subject.is_valid()
                    && !data.request.kind.is_empty()
                    && data.origin.as_ref().is_none_or(|origin| {
                        !origin.session_id.is_empty()
                            && !origin.interaction_id.is_empty()
                            && origin
                                .call
                                .as_ref()
                                .is_none_or(|call| !call.call_id.is_empty())
                    })
            }
            SubagentInteractionEvent::Settled(data) => {
                !data.interaction_id.is_empty() && !data.outcome.is_empty()
            }
            SubagentInteractionEvent::ResponseAdmitted(data) => !data.interaction_id.is_empty(),
            SubagentInteractionEvent::ResponseSettled(data) => {
                !data.interaction_id.is_empty() && !data.outcome.is_empty()
            }
        })
    }
}

impl RemoteInteractionSubject {
    pub fn is_valid(&self) -> bool {
        match self {
            Self::Call { call_id } => !call_id.is_empty(),
            Self::Turn { turn_id } => !turn_id.is_empty(),
            Self::Task { task_id } => !task_id.is_empty(),
            Self::Response { response_id } => !response_id.is_empty(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HookPayload;
    use serde_json::json;

    #[test]
    fn all_current_subjects_round_trip_without_child_turn_or_sequence() {
        for subject in [
            json!({"callId":"call"}),
            json!({"turnId":"turn"}),
            json!({"taskId":"task"}),
            json!({"responseId":"response"}),
        ] {
            let value = json!({"kind":"subagent-interaction","callId":"parent-call","childSessionId":"child","subagentName":"remote","events":[
                {"type":"interaction.opened","data":{"interactionId":"interaction","subject":subject,"request":{"kind":"question","prompt":"Question?"}}},
                {"type":"response.admitted","data":{"interactionId":"interaction","deliveryId":"delivery"}},
                {"type":"response.settled","data":{"interactionId":"interaction","outcome":"refused"}},
                {"type":"interaction.settled","data":{"interactionId":"interaction","outcome":"accepted"}}
            ]});
            let parsed: HookPayload = serde_json::from_value(value.clone()).unwrap();
            let HookPayload::SubagentInteraction(payload) = &parsed else {
                panic!("wrong payload")
            };
            assert!(payload.is_valid());
            assert_eq!(serde_json::to_value(parsed).unwrap(), value);
        }
    }
}
