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
    let step_input = step_input?;
    let responses = step_input.input_responses.clone().unwrap_or_default();
    let attributed = step_input
        .attributed_input_responses
        .clone()
        .unwrap_or_default();
    let keep = |request_id: &str| {
        pending_request_ids.contains(request_id)
            || !is_session_limit_continuation_request_id(request_id)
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
    for response in responses {
        if pending_request_ids.contains(&response.request_id) {
            current_responses.push(response);
        } else {
            stale_responses.push(response);
        }
    }
    for entry in attributed {
        if pending_request_ids.contains(&entry.response.request_id) {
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
