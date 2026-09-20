//! Framework message helpers (`harness/messages.ts`).

use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, ChannelDeliveryMetadataEntry,
    DeliverHookPayload, InputResponse, JsonObject, ModelMessage, UserContent, UserContentPart,
    UserMessageContent, UserMessageKind,
};

use crate::error::{HarnessError, HarnessResult};
use crate::types::StepInput;

/// Builds a classified user-role message for model history (`createUserMessage`).
pub fn create_user_message(
    kind: UserMessageKind,
    content: impl Into<UserMessageContent>,
    metadata: Option<JsonObject>,
) -> ModelMessage {
    ModelMessage::user_with_kind(kind, content.into(), metadata)
}

/// Builds a framework-authored user-role message for model history.
pub fn create_framework_user_message(
    kind: UserMessageKind,
    content: impl Into<UserMessageContent>,
) -> ModelMessage {
    debug_assert!(kind.is_framework());
    ModelMessage::user_with_kind(kind, content.into(), None)
}

/// True when a user-role message was authored by the framework.
pub fn is_framework_user_message(message: &ModelMessage) -> bool {
    message.is_framework_user_message()
}

/// True when a user-role model message has the required semantic classification.
pub fn is_user_model_message(message: &ModelMessage) -> bool {
    matches!(message, ModelMessage::User { kind: Some(_), .. })
}

/// Validates that every user-role message is classified before history retains it.
pub fn validate_harness_model_messages(
    messages: Vec<ModelMessage>,
) -> HarnessResult<Vec<ModelMessage>> {
    for message in &messages {
        if let ModelMessage::User { kind: None, .. } = message {
            return Err(HarnessError::type_error(
                "Expected every user-role model message to have a kind.",
            ));
        }
    }
    Ok(messages)
}

/// Marks an execution-owned delivery so its model message retains provenance.
pub fn mark_framework_step_input(mut input: StepInput, kind: UserMessageKind) -> StepInput {
    input.framework_message_kind = Some(kind);
    input
}

/// Returns the framework reason for an execution-owned user message, when present.
pub fn framework_message_kind_for_step_input(input: Option<&StepInput>) -> Option<UserMessageKind> {
    input?
        .framework_message_kind
        .filter(|kind| kind.is_framework())
}

/// Merges two step inputs into one (`coalesceTurnInputs`).
pub fn coalesce_turn_inputs(a: &StepInput, b: &StepInput) -> StepInput {
    let input_responses =
        coalesce_input_responses(a.input_responses.as_deref(), b.input_responses.as_deref());
    let message = coalesce_message(a.message.as_ref(), b.message.as_ref());
    let context = coalesce_context(a.context.as_deref(), b.context.as_deref());
    let framework_message_kind = coalesce_framework_message_kind(a, b);
    let ephemeral_context =
        coalesce_context(a.client_context.as_deref(), b.client_context.as_deref());
    let output_schema = b.output_schema.clone().or_else(|| a.output_schema.clone());

    StepInput {
        attributed_input_responses: None,
        input_responses,
        message,
        message_auth: None,
        context,
        output_schema,
        runtime_action_results: None,
        client_context: ephemeral_context,
        framework_message_kind,
    }
}

/// Removes text parts with no model-visible content from a user message.
pub fn normalize_user_content(content: Option<&UserContent>) -> Option<UserContent> {
    match content? {
        UserContent::Text(text) => {
            (!text.trim().is_empty()).then(|| UserContent::Text(text.clone()))
        }
        UserContent::Parts(parts) => {
            let kept: Vec<UserContentPart> = parts
                .iter()
                .filter(|part| match part {
                    UserContentPart::Text { text, .. } => !text.trim().is_empty(),
                    _ => true,
                })
                .cloned()
                .collect();
            (!kept.is_empty()).then_some(UserContent::Parts(kept))
        }
    }
}

/// The user-role messages one step input contributes (`createTurnInputMessages`).
pub fn create_turn_input_messages(input: Option<&StepInput>) -> Vec<ModelMessage> {
    let mut messages: Vec<ModelMessage> = input
        .and_then(|input| input.client_context.clone())
        .unwrap_or_default()
        .into_iter()
        .chain(
            input
                .and_then(|input| input.context.clone())
                .unwrap_or_default(),
        )
        .map(|content| create_framework_user_message(UserMessageKind::ContextInstruction, content))
        .collect();
    let Some(content) = normalize_user_content(input.and_then(|input| input.message.as_ref()))
    else {
        return messages;
    };
    let kind = framework_message_kind_for_step_input(input).unwrap_or(UserMessageKind::User);
    messages.push(create_user_message(kind, content, None));
    messages
}

/// Removes blank text blocks that some providers reject from model-bound history.
pub fn normalize_model_messages(messages: &[ModelMessage]) -> Vec<ModelMessage> {
    messages
        .iter()
        .filter_map(|message| match message {
            ModelMessage::System { content, .. } => {
                (!content.trim().is_empty()).then(|| message.clone())
            }
            ModelMessage::User {
                content,
                kind,
                metadata,
                provider_options,
            } => match content {
                UserMessageContent::Text(text) => {
                    (!text.trim().is_empty()).then(|| message.clone())
                }
                UserMessageContent::Parts(parts) => {
                    let kept: Vec<UserContentPart> = parts
                        .iter()
                        .filter(|part| match part {
                            UserContentPart::Text { text, .. } => !text.trim().is_empty(),
                            _ => true,
                        })
                        .cloned()
                        .collect();
                    if kept.is_empty() {
                        None
                    } else if kept.len() == parts.len() {
                        Some(message.clone())
                    } else {
                        Some(ModelMessage::User {
                            content: UserMessageContent::Parts(kept),
                            kind: *kind,
                            metadata: metadata.clone(),
                            provider_options: provider_options.clone(),
                        })
                    }
                }
            },
            ModelMessage::Assistant {
                content,
                provider_options,
            } => match content {
                AssistantMessageContent::Text(text) => {
                    (!text.trim().is_empty()).then(|| message.clone())
                }
                AssistantMessageContent::Parts(parts) => {
                    let kept: Vec<AssistantContentPart> = parts
                        .iter()
                        .filter(|part| match part {
                            AssistantContentPart::Text { text, .. } => !text.trim().is_empty(),
                            _ => true,
                        })
                        .cloned()
                        .collect();
                    if kept.is_empty() {
                        None
                    } else if kept.len() == parts.len() {
                        Some(message.clone())
                    } else {
                        Some(ModelMessage::Assistant {
                            content: AssistantMessageContent::Parts(kept),
                            provider_options: provider_options.clone(),
                        })
                    }
                }
            },
            ModelMessage::Tool { content, .. } => (!content.is_empty()).then(|| message.clone()),
        })
        .collect()
}

/// Extracts the final visible assistant text from model response messages
/// (`resolveAssistantStepText`).
pub fn resolve_assistant_step_text(
    messages: &[ModelMessage],
    fallback: Option<&str>,
) -> Option<String> {
    for message in messages.iter().rev() {
        if !matches!(message, ModelMessage::Assistant { .. }) {
            continue;
        }
        let text = extract_message_text(message);
        if !text.trim().is_empty() {
            return Some(text);
        }
    }
    match fallback {
        Some(text) if !text.trim().is_empty() => Some(text.to_string()),
        _ => None,
    }
}

/// The concatenated text parts of any message (`extractMessageText`).
pub fn extract_message_text(message: &ModelMessage) -> String {
    match message {
        ModelMessage::System { content, .. } => content.clone(),
        ModelMessage::User { content, .. } => match content {
            UserMessageContent::Text(text) => text.clone(),
            UserMessageContent::Parts(parts) => parts
                .iter()
                .filter_map(|part| match part {
                    UserContentPart::Text { text, .. } => Some(text.as_str()),
                    _ => None,
                })
                .collect(),
        },
        ModelMessage::Assistant { content, .. } => match content {
            AssistantMessageContent::Text(text) => text.clone(),
            AssistantMessageContent::Parts(parts) => parts
                .iter()
                .filter_map(|part| match part {
                    AssistantContentPart::Text { text, .. } => Some(text.as_str()),
                    _ => None,
                })
                .collect(),
        },
        ModelMessage::Tool { .. } => String::new(),
    }
}

fn coalesce_input_responses(
    a: Option<&[InputResponse]>,
    b: Option<&[InputResponse]>,
) -> Option<Vec<InputResponse>> {
    let a = a.unwrap_or(&[]);
    let b = b.unwrap_or(&[]);
    if a.is_empty() && b.is_empty() {
        return None;
    }
    Some(a.iter().chain(b.iter()).cloned().collect())
}

fn coalesce_context(a: Option<&[String]>, b: Option<&[String]>) -> Option<Vec<String>> {
    let a = a.unwrap_or(&[]);
    let b = b.unwrap_or(&[]);
    if a.is_empty() && b.is_empty() {
        return None;
    }
    Some(a.iter().chain(b.iter()).cloned().collect())
}

fn coalesce_framework_message_kind(a: &StepInput, b: &StepInput) -> Option<UserMessageKind> {
    let kind_a = framework_message_kind_for_step_input(Some(a));
    let kind_b = framework_message_kind_for_step_input(Some(b));
    if a.message.is_none() {
        return kind_b;
    }
    if b.message.is_none() {
        return kind_a;
    }
    if kind_a == kind_b { kind_a } else { None }
}

/// Merges two optional turn messages into one after removing blank content.
fn coalesce_message(a: Option<&UserContent>, b: Option<&UserContent>) -> Option<UserContent> {
    let a = normalize_user_content(a);
    let b = normalize_user_content(b);
    match (a, b) {
        (None, b) => b,
        (a, None) => a,
        (Some(a), Some(b)) => Some(append_user_content(&a, &b)),
    }
}

/// Appends user content while preserving structured attachment parts.
pub fn append_user_content(existing: &UserContent, appended: &UserContent) -> UserContent {
    if let (UserContent::Text(existing), UserContent::Text(appended)) = (existing, appended) {
        return UserContent::Text(format!("{existing}\n\n{appended}"));
    }
    let mut merged = to_user_content_array(existing);
    merged.extend(to_user_content_array(appended));
    UserContent::Parts(merged)
}

fn to_user_content_array(value: &UserContent) -> Vec<UserContentPart> {
    match value {
        UserContent::Text(text) => {
            if text.is_empty() {
                vec![]
            } else {
                vec![UserContentPart::Text {
                    text: text.clone(),
                    provider_options: None,
                }]
            }
        }
        UserContent::Parts(parts) => parts.clone(),
    }
}

/// Coalesces deliver payloads into a single item, keeping the most recent auth value
/// (`coalesceDeliveries`).
pub fn coalesce_deliveries(items: &[DeliverHookPayload]) -> HarnessResult<DeliverHookPayload> {
    let Some(first) = items.first() else {
        return Err(HarnessError::message(
            "Cannot coalesce an empty delivery batch.",
        ));
    };
    let mut auth = first.auth.clone();
    let mut caller = first.caller.clone();
    let mut payloads = first.payloads.clone();
    let mut delivery_metadata: Vec<ChannelDeliveryMetadataEntry> =
        first.delivery_metadata.clone().unwrap_or_default();
    for item in &items[1..] {
        let payload_offset = payloads.len() as u64;
        if item.auth.is_some() {
            auth = item.auth.clone();
        }
        if let Some(item_caller) = &item.caller {
            if caller.is_some() {
                return Err(HarnessError::message(
                    "Cannot coalesce deliveries from different turns.",
                ));
            }
            caller = Some(item_caller.clone());
        }
        payloads.extend(item.payloads.iter().cloned());
        delivery_metadata.extend(item.delivery_metadata.iter().flatten().map(|entry| {
            ChannelDeliveryMetadataEntry {
                metadata: entry.metadata.clone(),
                payload_index: entry.payload_index + payload_offset,
            }
        }));
    }
    Ok(DeliverHookPayload {
        auth,
        caller,
        delivery_metadata: if delivery_metadata.is_empty() {
            None
        } else {
            Some(delivery_metadata)
        },
        payloads,
        ..first.clone()
    })
}
