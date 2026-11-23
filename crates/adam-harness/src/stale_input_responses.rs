//! `harness/stale-input-responses.ts`.

use std::collections::{HashMap, HashSet};

use adam_protocol::{InputRequest, InputResponse, UserContent};
use serde_json::json;

use crate::error::HarnessResult;
use crate::input_extraction::extract_historical_input_requests;
use crate::input_request_class::is_approval_request;
use crate::messages::{append_user_content, normalize_user_content};
use crate::session_limit_continuation::is_session_limit_continuation_request_id;
use crate::types::{AttributedInputResponse, HarnessToolMap, StepInput};

#[derive(Clone, Debug, PartialEq)]
pub enum StaleResponseConversion {
    Unchanged {
        step_input: Option<StepInput>,
    },
    Converted {
        display_message: UserContent,
        step_input: StepInput,
    },
}

impl StaleResponseConversion {
    pub fn step_input(&self) -> Option<&StepInput> {
        match self {
            StaleResponseConversion::Unchanged { step_input } => step_input.as_ref(),
            StaleResponseConversion::Converted { step_input, .. } => Some(step_input),
        }
    }
    pub fn into_step_input(self) -> Option<StepInput> {
        match self {
            StaleResponseConversion::Unchanged { step_input } => step_input,
            StaleResponseConversion::Converted { step_input, .. } => Some(step_input),
        }
    }
}

/// Removes stale answers to session-limit continuation prompts from the step input.
pub fn drop_stale_session_limit_continuation_responses(
    pending_request_ids: &HashSet<String>,
    step_input: Option<&StepInput>,
) -> Option<StepInput> {
    drop_retired_request_responses(pending_request_ids, &HashSet::new(), step_input)
}

pub(crate) fn drop_retired_request_responses(
    pending_request_ids: &HashSet<String>,
    retired_request_ids: &HashSet<String>,
    step_input: Option<&StepInput>,
) -> Option<StepInput> {
    let step_input = step_input?;
    let responses = step_input.input_responses.clone().unwrap_or_default();
    let attributed = step_input
        .attributed_input_responses
        .clone()
        .unwrap_or_default();
    let keep = |request_id: &str| {
        pending_request_ids.contains(request_id)
            || (!is_session_limit_continuation_request_id(request_id)
                && !retired_request_ids.contains(request_id))
    };
    let retained: Vec<InputResponse> = responses
        .iter()
        .filter(|r| keep(&r.request_id))
        .cloned()
        .collect();
    let retained_attributed: Vec<AttributedInputResponse> = attributed
        .iter()
        .filter(|entry| keep(&entry.response.request_id))
        .cloned()
        .collect();
    if retained.len() == responses.len() && retained_attributed.len() == attributed.len() {
        return Some(step_input.clone());
    }
    let mut result = step_input.clone();
    result.session_delivery_carriers = crate::usage_handoff::project_delivery_carriers(
        step_input,
        &responses
            .iter()
            .enumerate()
            .filter(|(_, response)| keep(&response.request_id))
            .map(|(index, _)| index)
            .collect::<Vec<_>>(),
        &attributed
            .iter()
            .enumerate()
            .filter(|(_, entry)| keep(&entry.response.request_id))
            .map(|(index, _)| index)
            .collect::<Vec<_>>(),
        true,
    );
    result.input_responses = (!retained.is_empty()).then_some(retained);
    result.attributed_input_responses =
        (!retained_attributed.is_empty()).then_some(retained_attributed);
    Some(result)
}

/// A response is stale when its request id is not in the currently pending HITL batch. Stale
/// responses become plain user-message text so a stale approval cannot authorize an earlier call.
pub fn convert_stale_responses_to_user_message(
    history: &[adam_protocol::ModelMessage],
    pending_request_ids: &HashSet<String>,
    step_input: Option<&StepInput>,
    tools: &HarnessToolMap,
) -> HarnessResult<StaleResponseConversion> {
    let Some(step_input) = step_input else {
        return Ok(StaleResponseConversion::Unchanged { step_input: None });
    };
    let responses = step_input.input_responses.clone().unwrap_or_default();
    let attributed = step_input
        .attributed_input_responses
        .clone()
        .unwrap_or_default();
    if responses.is_empty() && attributed.is_empty() {
        return Ok(StaleResponseConversion::Unchanged {
            step_input: Some(step_input.clone()),
        });
    }
    let mut current_responses = Vec::new();
    let mut current_attributed = Vec::new();
    let mut stale_responses = Vec::new();
    let mut plain_positions = Vec::new();
    let mut attributed_positions = Vec::new();
    for (index, response) in responses.into_iter().enumerate() {
        if pending_request_ids.contains(&response.request_id) {
            plain_positions.push(index);
            current_responses.push(response);
        } else {
            stale_responses.push(response);
        }
    }
    for (index, entry) in attributed.into_iter().enumerate() {
        if pending_request_ids.contains(&entry.response.request_id) {
            attributed_positions.push(index);
            current_attributed.push(entry);
        } else {
            stale_responses.push(entry.response);
        }
    }
    if stale_responses.is_empty() {
        return Ok(StaleResponseConversion::Unchanged {
            step_input: Some(step_input.clone()),
        });
    }
    let request_ids: HashSet<String> = stale_responses
        .iter()
        .map(|r| r.request_id.clone())
        .collect();
    let requests = extract_historical_input_requests(history, &request_ids, tools)?;
    let model_message = append_optional_user_content(
        step_input.message.as_ref(),
        &format_model_message(&stale_responses, &requests),
    );
    let display_message = append_optional_user_content(
        step_input.message.as_ref(),
        &format_display_message(&stale_responses, &requests),
    );
    let mut converted = step_input.clone();
    converted.session_delivery_carriers = crate::usage_handoff::project_delivery_carriers(
        step_input,
        &plain_positions,
        &attributed_positions,
        false,
    );
    converted.message = Some(model_message);
    converted.input_responses = (!current_responses.is_empty()).then_some(current_responses);
    converted.attributed_input_responses =
        (!current_attributed.is_empty()).then_some(current_attributed);
    Ok(StaleResponseConversion::Converted {
        display_message,
        step_input: converted,
    })
}

fn format_model_message(
    responses: &[InputResponse],
    requests: &HashMap<String, InputRequest>,
) -> String {
    let resolved: Vec<serde_json::Value> = responses
        .iter()
        .map(|response| {
            let request = requests.get(&response.request_id);
            let option = request
                .and_then(|r| r.options.as_ref())
                .and_then(|options| {
                    options
                        .iter()
                        .find(|o| Some(&o.id) == response.option_id.as_ref())
                });
            let mut details = serde_json::Map::new();
            if let Some(option_id) = &response.option_id {
                details.insert("optionId".into(), json!(option_id));
            }
            if let Some(option) = option {
                let mut selected = serde_json::Map::new();
                selected.insert("id".into(), json!(option.id));
                selected.insert("label".into(), json!(option.label));
                if let Some(description) = &option.description {
                    selected.insert("description".into(), json!(description));
                }
                details.insert("selectedOption".into(), serde_json::Value::Object(selected));
            }
            if let Some(text) = &response.text {
                details.insert("text".into(), json!(text));
            }
            let mut entry = serde_json::Map::new();
            entry.insert("requestId".into(), json!(response.request_id));
            entry.insert("response".into(), serde_json::Value::Object(details));
            if let Some(request) = request {
                entry.insert("prompt".into(), json!(request.prompt));
                entry.insert(
                    "requestType".into(),
                    json!(if is_approval_request(request) {
                        "approval"
                    } else {
                        "question"
                    }),
                );
            }
            serde_json::Value::Object(entry)
        })
        .collect();
    let may_include_approval = responses.iter().any(|response| {
        requests
            .get(&response.request_id)
            .is_none_or(is_approval_request)
    });
    let approval_notice = if may_include_approval {
        " This does not authorize an earlier action; request approval again if that action is still needed."
    } else {
        ""
    };
    [
        "The user submitted the following response to an earlier interactive prompt.".to_string(),
        format!("Treat it as new input at the current point in the conversation and decide whether it is still relevant.{approval_notice}"),
        serde_json::to_string_pretty(&resolved).expect("serializes"),
    ]
    .join("\n")
}

fn format_display_message(
    responses: &[InputResponse],
    requests: &HashMap<String, InputRequest>,
) -> String {
    responses
        .iter()
        .map(|response| {
            if let Some(text) = &response.text
                && !text.is_empty()
            {
                return text.clone();
            }
            requests
                .get(&response.request_id)
                .and_then(|r| r.options.as_ref())
                .and_then(|options| {
                    options
                        .iter()
                        .find(|o| Some(&o.id) == response.option_id.as_ref())
                })
                .map(|option| option.label.clone())
                .or_else(|| response.option_id.clone())
                .unwrap_or_else(|| "Response to an earlier interactive prompt".into())
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn append_optional_user_content(existing: Option<&UserContent>, appended: &str) -> UserContent {
    match normalize_user_content(existing) {
        None => UserContent::Text(appended.to_string()),
        Some(existing) => append_user_content(&existing, &UserContent::Text(appended.to_string())),
    }
}

#[cfg(test)]
mod tests {
    //! Port of `harness/stale-input-responses.test.ts`.

    use super::*;
    use crate::execute_tool::{HarnessToolDefinition, PreparedToolBehavior, PreparedToolHandling};
    use adam_definitions::tool::{RequestInputKind, ToolAvailabilityCondition};
    use adam_protocol::{
        AssistantContentPart, AssistantMessageContent, AttributedInputResponse, ModelMessage,
        SessionAuthContext,
    };
    use serde_json::json;

    fn question_tools() -> HarnessToolMap {
        let mut tools = HarnessToolMap::new();
        let mut definition =
            HarnessToolDefinition::new("ask_question", "Ask a question.", serde_json::Map::new());
        definition.behavior = Some(PreparedToolBehavior {
            availability: vec![ToolAvailabilityCondition::RequiresRequestInput],
            handling: Some(PreparedToolHandling::RequestInput {
                request: RequestInputKind::Question,
            }),
            presentation: None,
        });
        tools.insert("ask_question".into(), definition);
        tools
    }

    fn approval_history() -> Vec<ModelMessage> {
        vec![ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(vec![
                AssistantContentPart::ToolCall {
                    tool_call_id: "call-1".into(),
                    tool_name: "bash".into(),
                    input: json!({ "command": "deploy --force" }),
                    provider_executed: None,
                    provider_options: None,
                },
                AssistantContentPart::ToolApprovalRequest {
                    approval_id: "approval-1".into(),
                    tool_call_id: "call-1".into(),
                    is_automatic: None,
                },
            ]),
            provider_options: None,
        }]
    }

    fn question_history() -> Vec<ModelMessage> {
        vec![ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(vec![AssistantContentPart::ToolCall {
                tool_call_id: "question-1".into(),
                tool_name: "ask_question".into(),
                input: json!({
                    "allowFreeform": true,
                    "options": [
                        { "id": "current", "label": "Use current context" },
                        { "id": "candidate", "label": "Use the candidate" },
                    ],
                    "prompt": "Which context should I use?",
                }),
                provider_executed: None,
                provider_options: None,
            }]),
            provider_options: None,
        }]
    }

    fn response(request_id: &str, option_id: &str) -> InputResponse {
        InputResponse {
            option_id: Some(option_id.into()),
            request_id: request_id.into(),
            text: None,
        }
    }

    fn responses_input(responses: Vec<InputResponse>) -> StepInput {
        StepInput {
            input_responses: Some(responses),
            ..Default::default()
        }
    }

    fn pending(ids: &[&str]) -> HashSet<String> {
        ids.iter().map(|id| id.to_string()).collect()
    }

    fn text(content: &UserContent) -> String {
        match content {
            UserContent::Text(text) => text.clone(),
            other => panic!("expected plain text, got {other:?}"),
        }
    }

    fn converted(conversion: StaleResponseConversion) -> (String, StepInput) {
        match conversion {
            StaleResponseConversion::Converted {
                display_message,
                step_input,
            } => (text(&display_message), step_input),
            other => panic!("Expected the stale response to be converted, got {other:?}"),
        }
    }

    #[test]
    fn converts_a_stale_approval_into_a_non_authorizing_user_message() {
        let result = convert_stale_responses_to_user_message(
            &approval_history(),
            &HashSet::new(),
            Some(&responses_input(vec![response("approval-1", "approve")])),
            &question_tools(),
        )
        .expect("converts");

        let (display_message, step_input) = converted(result);
        assert_eq!(display_message, "Approve");
        assert_eq!(step_input.input_responses, None);
        let message = text(step_input.message.as_ref().expect("message"));
        assert!(message.contains("Approve tool call: bash"));
        assert!(message.contains("\"label\": \"Approve\""));
        assert!(message.contains("This does not authorize an earlier action"));
    }

    #[test]
    fn converts_an_attributed_stale_question_selection_using_its_option_label() {
        let step_input = StepInput {
            attributed_input_responses: Some(vec![AttributedInputResponse {
                source_delivery_id: None,
                auth: Some(SessionAuthContext {
                    attributes: Default::default(),
                    authenticator: "test".into(),
                    issuer: None,
                    principal_id: "user-1".into(),
                    principal_type: "user".into(),
                    subject: None,
                }),
                response: response("question-1", "candidate"),
            }]),
            ..Default::default()
        };

        let result = convert_stale_responses_to_user_message(
            &question_history(),
            &HashSet::new(),
            Some(&step_input),
            &question_tools(),
        )
        .expect("converts");

        let (display_message, step_input) = converted(result);
        assert_eq!(display_message, "Use the candidate");
        let message = text(step_input.message.as_ref().expect("message"));
        assert!(message.contains("Which context should I use?"));
        assert!(message.contains("\"requestType\": \"question\""));
        assert!(!message.contains("This does not authorize an earlier action"));
    }

    #[test]
    fn keeps_responses_for_pending_requests_structured_while_converting_stale_ones() {
        let result = convert_stale_responses_to_user_message(
            &question_history(),
            &pending(&["question-2"]),
            Some(&responses_input(vec![
                response("question-2", "alpha"),
                response("question-1", "candidate"),
            ])),
            &question_tools(),
        )
        .expect("converts");

        let (_, step_input) = converted(result);
        assert_eq!(
            step_input.input_responses,
            Some(vec![response("question-2", "alpha")])
        );
        let message = text(step_input.message.as_ref().expect("message"));
        assert!(message.contains("question-1"));
        assert!(!message.contains("question-2"));
    }

    #[test]
    fn keeps_the_non_authorization_notice_when_request_metadata_is_missing() {
        let result = convert_stale_responses_to_user_message(
            &[],
            &HashSet::new(),
            Some(&responses_input(vec![response("approval-gone", "approve")])),
            &question_tools(),
        )
        .expect("converts");

        let (display_message, step_input) = converted(result);
        assert_eq!(display_message, "approve");
        let message = text(step_input.message.as_ref().expect("message"));
        assert!(message.contains("approval-gone"));
        assert!(message.contains("This does not authorize an earlier action"));
    }

    #[test]
    fn returns_unchanged_when_every_response_matches_the_pending_batch() {
        let step_input = responses_input(vec![response("approval-1", "approve")]);
        let result = convert_stale_responses_to_user_message(
            &approval_history(),
            &pending(&["approval-1"]),
            Some(&step_input),
            &question_tools(),
        )
        .expect("unchanged");

        assert_eq!(
            result,
            StaleResponseConversion::Unchanged {
                step_input: Some(step_input),
            }
        );
    }

    #[test]
    fn retired_native_responses_preserve_current_ids_companion_text_and_attribution() {
        let input = StepInput {
            message: Some(UserContent::text("new work")),
            input_responses: Some(vec![
                response("retired", "approve"),
                response("reused", "approve"),
            ]),
            attributed_input_responses: Some(vec![
                AttributedInputResponse {
                    response: response("retired", "approve"),
                    auth: None,
                    source_delivery_id: None,
                },
                AttributedInputResponse {
                    response: response("unknown", "approve"),
                    auth: None,
                    source_delivery_id: None,
                },
            ]),
            ..Default::default()
        };
        let kept = drop_retired_request_responses(
            &pending(&["reused"]),
            &pending(&["retired", "reused"]),
            Some(&input),
        )
        .unwrap();
        assert_eq!(kept.message, input.message);
        assert_eq!(
            kept.input_responses,
            Some(vec![response("reused", "approve")])
        );
        assert_eq!(
            kept.attributed_input_responses.unwrap()[0]
                .response
                .request_id,
            "unknown"
        );
    }

    #[test]
    fn drops_a_stale_session_limit_continuation_answer_and_keeps_the_rest_of_the_input() {
        let mut input = responses_input(vec![response("sess-1:limit:input:12", "stop")]);
        input.message = Some(UserContent::Text("also do this".into()));

        let step_input =
            drop_stale_session_limit_continuation_responses(&HashSet::new(), Some(&input));

        let step_input = step_input.expect("step input");
        assert_eq!(step_input.input_responses, None);
        assert_eq!(
            step_input.message,
            Some(UserContent::Text("also do this".into()))
        );
    }

    #[test]
    fn keeps_pending_and_non_continuation_responses_while_dropping_stale_continuation_answers() {
        let input = responses_input(vec![
            response("question-1", "candidate"),
            response("sess-1:limit:input:12", "continue"),
            response("sess-1:limit:input:20", "stop"),
        ]);

        let step_input = drop_stale_session_limit_continuation_responses(
            &pending(&["question-1", "sess-1:limit:input:20"]),
            Some(&input),
        );

        assert_eq!(
            step_input.expect("step input").input_responses,
            Some(vec![
                response("question-1", "candidate"),
                response("sess-1:limit:input:20", "stop"),
            ])
        );
    }

    #[test]
    fn returns_the_input_unchanged_when_nothing_is_dropped() {
        let input = responses_input(vec![response("question-1", "candidate")]);

        assert_eq!(
            drop_stale_session_limit_continuation_responses(&HashSet::new(), Some(&input)),
            Some(input.clone())
        );
    }

    #[test]
    fn converts_remaining_stale_responses_after_the_drop_pass() {
        let pending_request_ids = HashSet::new();
        let step_input = drop_stale_session_limit_continuation_responses(
            &pending_request_ids,
            Some(&responses_input(vec![
                response("question-1", "candidate"),
                response("sess-1:limit:input:12", "stop"),
            ])),
        );

        let result = convert_stale_responses_to_user_message(
            &question_history(),
            &pending_request_ids,
            step_input.as_ref(),
            &question_tools(),
        )
        .expect("converts");

        let (_, step_input) = converted(result);
        assert_eq!(step_input.input_responses, None);
        let message = text(step_input.message.as_ref().expect("message"));
        assert!(message.contains("question-1"));
        assert!(!message.contains("limit:input"));
    }
}
