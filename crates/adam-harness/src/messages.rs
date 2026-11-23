//! Framework message helpers (`harness/messages.ts`).

use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, ChannelDeliveryMetadataEntry,
    DeliverHookPayload, InputResponse, JsonObject, ModelMessage, UserContent, UserContentPart,
    UserMessageContent, UserMessageKind,
};

use crate::error::{HarnessError, HarnessResult};
use crate::types::StepInput;

/// Separates a fresh human turn from preceding tool results on providers that merge user roles.
pub(crate) const TOOL_RESULT_BOUNDARY: &str = "…";

/// Framework user notes do not end a tool-result turn; any other intervening role does.
pub(crate) fn follows_tool_results(messages: &[ModelMessage]) -> bool {
    matches!(
        messages
            .iter()
            .rev()
            .find(|message| !matches!(message, ModelMessage::User { .. })),
        Some(ModelMessage::Tool { .. })
    )
}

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

pub const PENDING_HISTORY_STATE_KEY: &str = "eve.session.pendingHistory";

/// Prewarmed history joins the first real message inside the durable harness step.
pub fn take_pending_imported_history(
    session: crate::types::HarnessSession,
    input: Option<StepInput>,
) -> HarnessResult<(crate::types::HarnessSession, Option<StepInput>)> {
    let Some(incoming) = input
        .as_ref()
        .filter(|i| i.message.is_some() || i.history.as_ref().is_some_and(|h| !h.is_empty()))
    else {
        return Ok((session, input));
    };
    let Some(pending) = session.state_value(PENDING_HISTORY_STATE_KEY) else {
        return Ok((session, input));
    };
    let history: Vec<adam_protocol::SessionHistoryMessage> =
        serde_json::from_value(pending.clone())
            .map_err(|error| HarnessError::type_error(error.to_string()))?;
    adam_protocol::validate_session_history(&history)
        .map_err(|error| HarnessError::type_error(error.to_string()))?;
    let seeded = coalesce_turn_inputs(
        &StepInput {
            history: Some(history),
            ..Default::default()
        },
        incoming,
    );
    Ok((
        session.without_state_entry(PENDING_HISTORY_STATE_KEY),
        Some(seeded),
    ))
}

/// Converts app-owned text to ordinary model history, without tool or execution metadata.
pub fn create_imported_history_messages(
    history: &[adam_protocol::SessionHistoryMessage],
) -> Vec<ModelMessage> {
    history
        .iter()
        .map(|entry| match entry.role {
            adam_protocol::SessionHistoryRole::User => create_user_message(
                UserMessageKind::User,
                entry.text.clone(),
                Some(JsonObject::from_iter([(
                    "eve.imported".into(),
                    true.into(),
                )])),
            ),
            adam_protocol::SessionHistoryRole::Assistant => {
                ModelMessage::assistant_text(entry.text.clone())
            }
        })
        .collect()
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
    let text_source = match (
        normalize_user_content(a.message.as_ref()),
        normalize_user_content(b.message.as_ref()),
    ) {
        (None, Some(_)) => Some(b),
        (Some(_), None) => Some(a),
        _ => None,
    };

    let session_delivery_carriers =
        if a.session_delivery_carriers.is_some() || b.session_delivery_carriers.is_some() {
            let plain = |input: &StepInput| {
                input
                    .input_responses
                    .iter()
                    .flatten()
                    .enumerate()
                    .map(|(index, _)| {
                        input
                            .session_delivery_carriers
                            .as_ref()
                            .and_then(|map| map.plain_responses.get(index))
                            .cloned()
                            .flatten()
                    })
                    .collect::<Vec<_>>()
            };
            let attributed = |input: &StepInput| {
                input
                    .attributed_input_responses
                    .iter()
                    .flatten()
                    .enumerate()
                    .map(|(index, _)| {
                        input
                            .session_delivery_carriers
                            .as_ref()
                            .and_then(|map| map.attributed_responses.get(index))
                            .cloned()
                            .flatten()
                    })
                    .collect::<Vec<_>>()
            };
            Some(Box::new(adam_protocol::SessionDeliveryCarriers {
                plain_responses: plain(a).into_iter().chain(plain(b)).collect(),
                attributed_responses: attributed(a).into_iter().chain(attributed(b)).collect(),
                message: text_source
                    .and_then(|source| source.session_delivery_carriers.as_ref())
                    .and_then(|map| map.message.clone()),
            }))
        } else {
            None
        };

    StepInput {
        session_delivery_carriers,
        native_approval_receipts: a
            .native_approval_receipts
            .iter()
            .chain(&b.native_approval_receipts)
            .cloned()
            .collect(),
        text_responses_disabled: a.text_responses_disabled || b.text_responses_disabled,
        attributed_input_responses: match (
            &a.attributed_input_responses,
            &b.attributed_input_responses,
        ) {
            (None, None) => None,
            (left, right) => Some(left.iter().chain(right.iter()).flatten().cloned().collect()),
        },
        input_responses,
        message,
        input_text: text_source.and_then(|source| source.input_text.clone()),
        message_source_delivery_id: text_source
            .and_then(|source| source.message_source_delivery_id.clone()),
        message_auth: if let Some(source) = text_source {
            source.message_auth.clone()
        } else if b.message.is_some() {
            b.message_auth.clone()
        } else {
            a.message_auth.clone()
        },
        context,
        history: match (&a.history, &b.history) {
            (None, None) => None,
            (left, right) => Some(left.iter().chain(right).flatten().cloned().collect()),
        },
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
    let mut messages = create_imported_history_messages(
        input.and_then(|i| i.history.as_deref()).unwrap_or_default(),
    );
    let context_messages: Vec<ModelMessage> = input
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
    messages.extend(context_messages);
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

/// Coalesces deliver payloads into a single item, keeping the most recent auth value and the
/// last explicit task-delivery policy (`coalesceDeliveries`).
pub fn coalesce_deliveries(items: &[DeliverHookPayload]) -> HarnessResult<DeliverHookPayload> {
    let Some(first) = items.first() else {
        return Err(HarnessError::message(
            "Cannot coalesce an empty delivery batch.",
        ));
    };
    for item in items {
        item.validate_original_delivery_auth()
            .map_err(HarnessError::message)?;
    }
    let original_delivery_auth =
        (items.len() > 1 || first.original_delivery_auth.is_some()).then(|| {
            let mut entries = Vec::new();
            for item in items {
                for index in 0..item.payloads.len() {
                    let original = item
                        .original_delivery_auth
                        .as_ref()
                        .map(|entries| entries[index].clone())
                        .unwrap_or_else(|| adam_protocol::OriginalDeliveryAuth {
                            payload_index: index as u64,
                            auth: item.auth.clone(),
                            source_delivery_id: item
                                .delivery_metadata
                                .iter()
                                .flatten()
                                .find(|entry| entry.payload_index == index as u64)
                                .map(|entry| format!("channel:{}", entry.metadata.delivery_id))
                                .or_else(|| {
                                    item.delivery_id.as_ref().map(|id| format!("delivery:{id}"))
                                }),
                        });
                    entries.push(adam_protocol::OriginalDeliveryAuth {
                        payload_index: entries.len() as u64,
                        ..original
                    });
                }
            }
            entries
        });
    if items
        .iter()
        .any(|item| item.workflow_responder != first.workflow_responder)
    {
        return Err(HarnessError::message(
            "Cannot coalesce answers from different workflow responders.",
        ));
    }
    let mut auth = first.auth.clone();
    let mut task_delivery_policy = first.task_delivery_policy;
    let mut caller = first.caller.clone();
    let group_payloads = |item: &DeliverHookPayload, index: usize| {
        item.payloads
            .iter()
            .cloned()
            .map(move |mut payload| {
                if items.len() > 1 {
                    payload.approval_response_source_id =
                        Some(payload.approval_response_source_id.as_ref().map_or_else(
                            || index.to_string(),
                            |source| format!("{index}:{source}"),
                        ));
                }
                payload
            })
            .collect::<Vec<_>>()
    };
    let mut payloads = group_payloads(first, 0);
    let mut delivery_metadata: Vec<ChannelDeliveryMetadataEntry> =
        first.delivery_metadata.clone().unwrap_or_default();
    for (index, item) in items.iter().enumerate().skip(1) {
        let payload_offset = payloads.len() as u64;
        task_delivery_policy = item.task_delivery_policy.or(task_delivery_policy);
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
        payloads.extend(group_payloads(item, index));
        delivery_metadata.extend(item.delivery_metadata.iter().flatten().map(|entry| {
            ChannelDeliveryMetadataEntry {
                metadata: entry.metadata.clone(),
                payload_index: entry.payload_index + payload_offset,
            }
        }));
    }
    Ok(DeliverHookPayload {
        original_delivery_auth,
        task_delivery_policy,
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

#[cfg(test)]
mod tests {
    #[test]
    fn fresh_input_boundary_follows_the_last_non_user_role_without_skipping_other_roles() {
        use super::*;
        let tool = ModelMessage::Tool {
            content: vec![],
            provider_options: None,
        };
        let framework = create_framework_user_message(UserMessageKind::ContextState, "state");
        let human = ModelMessage::user_text("new question");
        assert!(follows_tool_results(std::slice::from_ref(&tool)));
        assert!(follows_tool_results(&[
            tool.clone(),
            framework.clone(),
            human.clone()
        ]));
        assert!(!follows_tool_results(&[
            tool.clone(),
            ModelMessage::assistant_text(TOOL_RESULT_BOUNDARY),
            framework.clone()
        ]));
        assert!(!follows_tool_results(&[
            tool.clone(),
            ModelMessage::assistant_text("real reply"),
            human.clone()
        ]));
        assert!(!follows_tool_results(&[
            tool,
            ModelMessage::system("system boundary"),
            framework
        ]));
        assert!(!follows_tool_results(&[human]));
        assert!(!follows_tool_results(&[]));
        assert_eq!(TOOL_RESULT_BOUNDARY, "…");
    }

    #[test]
    fn typed_raw_carrier_follows_one_normalized_message_and_drops_on_ambiguity() {
        use super::*;
        let a = StepInput {
            message: Some("Alice: yes".into()),
            input_text: Some("yes".into()),
            message_auth: Some(None),
            message_source_delivery_id: Some("actual".into()),
            ..Default::default()
        };
        let blank = StepInput {
            message: Some(" ".into()),
            message_source_delivery_id: Some("other".into()),
            ..Default::default()
        };
        let single = coalesce_turn_inputs(&a, &blank);
        assert_eq!(single.input_text, a.input_text);
        assert_eq!(single.message_auth, a.message_auth);
        assert_eq!(
            single.message_source_delivery_id,
            a.message_source_delivery_id
        );
        let controls = StepInput {
            input_responses: Some(vec![adam_protocol::InputResponse {
                request_id: "other".into(),
                option_id: Some("approve".into()),
                text: None,
            }]),
            ..Default::default()
        };
        assert_eq!(coalesce_turn_inputs(&a, &controls).input_text, a.input_text);
        let combined = coalesce_turn_inputs(&a, &a);
        assert!(combined.input_text.is_none());
        assert!(combined.message_source_delivery_id.is_none());
        assert!(
            !serde_json::to_string(&create_turn_input_messages(Some(&a)))
                .unwrap()
                .contains(adam_protocol::INPUT_TEXT_KEY)
        );
    }
    use super::*;

    #[test]
    fn original_approval_deliveries_remain_distinct_through_nested_coalescing_and_serialization() {
        let delivery = |count| DeliverHookPayload {
            payloads: vec![adam_protocol::DeliverPayload::default(); count],
            ..Default::default()
        };
        let first = delivery(2);
        assert_eq!(
            coalesce_deliveries(std::slice::from_ref(&first)).unwrap(),
            first
        );
        let combined = coalesce_deliveries(&[first, delivery(1)]).unwrap();
        let restored: DeliverHookPayload =
            serde_json::from_value(serde_json::to_value(combined).unwrap()).unwrap();
        let nested = coalesce_deliveries(&[restored, delivery(1)]).unwrap();
        let sources: Vec<_> = nested
            .payloads
            .iter()
            .map(|payload| payload.approval_response_source_id.as_deref())
            .collect();
        assert_eq!(
            sources,
            vec![Some("0:0"), Some("0:0"), Some("0:1"), Some("1")]
        );
    }

    #[test]
    fn coalescing_preserves_each_responder_and_the_message_identity() {
        let input = |id: &str| StepInput {
            attributed_input_responses: Some(vec![adam_protocol::AttributedInputResponse {
                auth: None,
                source_delivery_id: None,
                response: InputResponse {
                    request_id: id.into(),
                    option_id: None,
                    text: Some(id.into()),
                },
            }]),
            message: Some(UserContent::text(id)),
            message_auth: Some(None),
            ..Default::default()
        };
        let combined = coalesce_turn_inputs(&input("a"), &input("b"));
        assert_eq!(
            combined
                .attributed_input_responses
                .unwrap()
                .iter()
                .map(|entry| entry.response.request_id.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        assert_eq!(combined.message_auth, Some(None));
    }

    /// eve `harness/messages.test.ts`: "keeps the last explicit task policy when batching
    /// authored sends".
    #[test]
    fn keeps_the_last_explicit_task_policy_when_batching_authored_sends() {
        use adam_protocol::TaskDeliveryPolicy;
        let delivery = |message: &str, policy: Option<TaskDeliveryPolicy>| DeliverHookPayload {
            payloads: vec![adam_protocol::DeliverPayload {
                message: Some(UserContent::text(message)),
                ..Default::default()
            }],
            task_delivery_policy: policy,
            ..Default::default()
        };
        let result = coalesce_deliveries(&[
            delivery("First", Some(TaskDeliveryPolicy::Cohort)),
            delivery("Second", Some(TaskDeliveryPolicy::Auto)),
            delivery("Third", None),
        ])
        .unwrap();
        assert_eq!(result.task_delivery_policy, Some(TaskDeliveryPolicy::Auto));
    }
    use adam_protocol::{
        ChannelDeliveryMetadata, DeliverPayload, FileData, TurnCaller, TurnReplyTo,
    };

    fn text_file_part(filename: &str, payload: &str) -> UserContentPart {
        UserContentPart::File {
            data: FileData::Bytes(payload.as_bytes().to_vec()),
            filename: Some(filename.into()),
            media_type: "text/plain".into(),
            provider_options: None,
        }
    }

    fn text_part(text: &str) -> UserContentPart {
        UserContentPart::Text {
            text: text.into(),
            provider_options: None,
        }
    }

    fn message_input(message: &str) -> StepInput {
        StepInput {
            message: Some(UserContent::text(message)),
            ..Default::default()
        }
    }

    fn parts_input(parts: Vec<UserContentPart>) -> StepInput {
        StepInput {
            message: Some(UserContent::Parts(parts)),
            ..Default::default()
        }
    }

    fn input_response(
        request_id: &str,
        option_id: Option<&str>,
        text: Option<&str>,
    ) -> InputResponse {
        InputResponse {
            option_id: option_id.map(str::to_string),
            request_id: request_id.into(),
            text: text.map(str::to_string),
        }
    }

    mod coalesce_deliveries {
        use super::*;

        #[test]
        fn preserves_public_workflow_answer_provenance_without_mixing_responders() {
            let make = |id: &str| DeliverHookPayload {
                workflow_responder: Some(adam_protocol::ResponderIdentity {
                    authenticator: "verified".into(),
                    issuer: None,
                    principal_id: id.into(),
                    principal_type: "user".into(),
                }),
                ..Default::default()
            };
            let alice = make("alice");
            let combined = coalesce_deliveries(&[alice.clone(), alice.clone()]).unwrap();
            assert_eq!(combined.workflow_responder, alice.workflow_responder);
            assert!(coalesce_deliveries(&[alice.clone(), make("bob")]).is_err());
            assert!(coalesce_deliveries(&[alice, DeliverHookPayload::default()]).is_err());
        }

        fn caller(call_id: &str) -> TurnCaller {
            TurnCaller {
                activity_observer: None,
                call_id: call_id.into(),
                subagent_name: "research".into(),
                task_id: None,
                reply_to: TurnReplyTo::Hook {
                    token: "turn-caller".into(),
                },
            }
        }

        fn delivery(
            caller: Option<TurnCaller>,
            payloads: Vec<DeliverPayload>,
            delivery_metadata: Option<Vec<ChannelDeliveryMetadataEntry>>,
        ) -> DeliverHookPayload {
            DeliverHookPayload {
                caller,
                delivery_metadata,
                payloads,
                ..Default::default()
            }
        }

        fn metadata(delivery_id: &str, payload_index: u64) -> ChannelDeliveryMetadataEntry {
            ChannelDeliveryMetadataEntry {
                metadata: ChannelDeliveryMetadata {
                    accepted_deployment_id: None,
                    channel_kind: "channel:slack".into(),
                    channel_name: "slack".into(),
                    delivery_id: delivery_id.into(),
                    request_id: None,
                    request_trace_context: None,
                },
                payload_index,
            }
        }

        #[test]
        fn preserves_the_only_caller_in_a_delivery_batch() {
            let context_payload = DeliverPayload {
                context: Some(vec!["background".into()]),
                ..Default::default()
            };
            let message_payload = DeliverPayload {
                message: Some(UserContent::text("question")),
                ..Default::default()
            };

            let result = coalesce_deliveries(&[
                delivery(None, vec![context_payload.clone()], None),
                delivery(Some(caller("call-1")), vec![message_payload.clone()], None),
            ])
            .expect("a coalesced delivery");

            assert_eq!(
                result,
                DeliverHookPayload {
                    original_delivery_auth: Some(vec![
                        adam_protocol::OriginalDeliveryAuth {
                            payload_index: 0,
                            auth: None,
                            source_delivery_id: None
                        },
                        adam_protocol::OriginalDeliveryAuth {
                            payload_index: 1,
                            auth: None,
                            source_delivery_id: None
                        },
                    ]),
                    ..delivery(
                        Some(caller("call-1")),
                        vec![
                            DeliverPayload {
                                approval_response_source_id: Some("0".into()),
                                ..context_payload
                            },
                            DeliverPayload {
                                approval_response_source_id: Some("1".into()),
                                ..message_payload
                            },
                        ],
                        None
                    )
                }
            );
        }

        #[test]
        fn rejects_a_batch_with_more_than_one_turn_caller() {
            let error = coalesce_deliveries(&[
                delivery(
                    Some(caller("call-1")),
                    vec![DeliverPayload {
                        message: Some(UserContent::text("first")),
                        ..Default::default()
                    }],
                    None,
                ),
                delivery(
                    Some(caller("call-2")),
                    vec![DeliverPayload {
                        message: Some(UserContent::text("second")),
                        ..Default::default()
                    }],
                    None,
                ),
            ])
            .expect_err("a rejection");

            assert_eq!(
                error.error_message(),
                "Cannot coalesce deliveries from different turns."
            );
        }

        #[test]
        fn reindexes_all_delivery_metadata_while_coalescing() {
            let result = coalesce_deliveries(&[
                delivery(
                    None,
                    vec![DeliverPayload {
                        message: Some(UserContent::text("first")),
                        ..Default::default()
                    }],
                    Some(vec![metadata("delivery-1", 0)]),
                ),
                delivery(
                    None,
                    vec![DeliverPayload {
                        message: Some(UserContent::text("second")),
                        ..Default::default()
                    }],
                    Some(vec![metadata("delivery-2", 0)]),
                ),
            ])
            .expect("a coalesced delivery");

            assert_eq!(
                result.delivery_metadata,
                Some(vec![metadata("delivery-1", 0), metadata("delivery-2", 1)])
            );
        }
    }

    mod coalesce_turn_inputs {
        use super::*;

        #[test]
        fn joins_two_messages_with_a_double_newline() {
            let result = coalesce_turn_inputs(&message_input("hello"), &message_input("world"));
            assert_eq!(result, message_input("hello\n\nworld"));
        }

        #[test]
        fn reduces_three_messages_sequentially() {
            let messages = [message_input("a"), message_input("b"), message_input("c")];
            let result = messages
                .iter()
                .skip(1)
                .fold(messages[0].clone(), |a, b| coalesce_turn_inputs(&a, b));
            assert_eq!(result, message_input("a\n\nb\n\nc"));
        }

        #[test]
        fn preserves_a_framework_kind_only_when_all_merged_message_content_shares_it() {
            assert_eq!(
                coalesce_turn_inputs(
                    &mark_framework_step_input(
                        message_input("first"),
                        UserMessageKind::ExecutionBackgroundTask
                    ),
                    &mark_framework_step_input(
                        message_input("second"),
                        UserMessageKind::ExecutionBackgroundTask
                    ),
                ),
                mark_framework_step_input(
                    message_input("first\n\nsecond"),
                    UserMessageKind::ExecutionBackgroundTask
                )
            );
            assert_eq!(
                coalesce_turn_inputs(
                    &mark_framework_step_input(
                        message_input("first"),
                        UserMessageKind::ExecutionBackgroundTask
                    ),
                    &message_input("second"),
                ),
                message_input("first\n\nsecond")
            );
            assert_eq!(
                coalesce_turn_inputs(
                    &mark_framework_step_input(
                        message_input("first"),
                        UserMessageKind::ContextInstruction
                    ),
                    &mark_framework_step_input(
                        message_input("second"),
                        UserMessageKind::ExecutionBackgroundTask
                    ),
                ),
                message_input("first\n\nsecond")
            );
        }

        #[test]
        fn merges_input_responses_from_both_payloads() {
            let result = coalesce_turn_inputs(
                &StepInput {
                    input_responses: Some(vec![input_response("r1", Some("approve"), None)]),
                    ..Default::default()
                },
                &StepInput {
                    input_responses: Some(vec![input_response("r2", None, Some("yes"))]),
                    ..Default::default()
                },
            );

            assert_eq!(
                result,
                StepInput {
                    input_responses: Some(vec![
                        input_response("r1", Some("approve"), None),
                        input_response("r2", None, Some("yes")),
                    ]),
                    ..Default::default()
                }
            );
        }

        #[test]
        fn coalesces_ephemeral_context_without_making_it_durable_context() {
            let result = coalesce_turn_inputs(
                &StepInput::default().with_client_context(Some(vec!["first".into()])),
                &StepInput::default().with_client_context(Some(vec!["second".into()])),
            );

            assert_eq!(
                result.client_context,
                Some(vec!["first".to_string(), "second".to_string()])
            );
            assert_eq!(result.context, None);
        }

        #[test]
        fn combines_messages_and_input_responses() {
            let result = coalesce_turn_inputs(
                &StepInput {
                    message: Some(UserContent::text("hello")),
                    input_responses: Some(vec![input_response("r1", Some("approve"), None)]),
                    ..Default::default()
                },
                &message_input("world"),
            );

            assert_eq!(
                result,
                StepInput {
                    input_responses: Some(vec![input_response("r1", Some("approve"), None)]),
                    message: Some(UserContent::text("hello\n\nworld")),
                    ..Default::default()
                }
            );
        }

        #[test]
        fn preserves_context_from_both_payloads_in_order() {
            let result = coalesce_turn_inputs(
                &StepInput {
                    message: Some(UserContent::text("hello")),
                    context: Some(vec!["from-channel".into()]),
                    ..Default::default()
                },
                &StepInput {
                    input_responses: Some(vec![input_response("r1", None, Some("yes"))]),
                    context: Some(vec!["from-hook".into()]),
                    ..Default::default()
                },
            );

            assert_eq!(
                result,
                StepInput {
                    input_responses: Some(vec![input_response("r1", None, Some("yes"))]),
                    message: Some(UserContent::text("hello")),
                    context: Some(vec!["from-channel".into(), "from-hook".into()]),
                    ..Default::default()
                }
            );
        }

        /// eve `harness/messages.test.ts`: "returns b when a.message is undefined (UserContent
        /// array preserved)".
        #[test]
        fn returns_b_when_a_message_is_absent() {
            let attachment = text_file_part("notes.txt", "hi");
            let b = parts_input(vec![text_part("summary"), attachment]);
            let result = coalesce_turn_inputs(&StepInput::default(), &b);
            assert_eq!(result.message, b.message);
        }

        #[test]
        fn promotes_a_string_when_the_other_side_is_a_user_content_array() {
            let attachment = text_file_part("notes.txt", "hi");
            let result = coalesce_turn_inputs(
                &message_input("preface"),
                &parts_input(vec![text_part("payload"), attachment.clone()]),
            );

            assert_eq!(
                result.message,
                Some(UserContent::Parts(vec![
                    text_part("preface"),
                    text_part("payload"),
                    attachment,
                ]))
            );
        }

        #[test]
        fn concatenates_two_user_content_arrays_part_by_part() {
            let first = text_file_part("a.txt", "a");
            let second = text_file_part("b.txt", "b");
            let result = coalesce_turn_inputs(
                &parts_input(vec![text_part("first"), first.clone()]),
                &parts_input(vec![text_part("second"), second.clone()]),
            );

            assert_eq!(
                result.message,
                Some(UserContent::Parts(vec![
                    text_part("first"),
                    first,
                    text_part("second"),
                    second,
                ]))
            );
        }

        #[test]
        fn drops_blank_text_when_coalescing_structured_content() {
            let attachment = text_file_part("notes.txt", "hi");
            let result = coalesce_turn_inputs(
                &parts_input(vec![text_part(" \n\t"), attachment.clone()]),
                &message_input(" "),
            );

            assert_eq!(result.message, Some(UserContent::Parts(vec![attachment])));
        }
    }

    mod normalize_user_content {
        use super::*;

        #[test]
        fn returns_none_for_blank_content() {
            let cases: Vec<(&str, UserContent)> = vec![
                ("empty string", UserContent::text("")),
                ("whitespace-only string", UserContent::text("   \n\t ")),
                ("empty content array", UserContent::Parts(vec![])),
                (
                    "structured empty text",
                    UserContent::Parts(vec![text_part("")]),
                ),
                (
                    "structured whitespace-only text",
                    UserContent::Parts(vec![text_part(" \n\t")]),
                ),
            ];
            for (name, content) in cases {
                assert_eq!(
                    super::super::normalize_user_content(Some(&content)),
                    None,
                    "{name}"
                );
            }
        }

        #[test]
        fn preserves_visible_text() {
            assert_eq!(
                super::super::normalize_user_content(Some(&UserContent::text("hello"))),
                Some(UserContent::text("hello"))
            );
        }

        #[test]
        fn keeps_file_parts_while_removing_blank_text_parts() {
            let attachment = text_file_part("notes.txt", "contents");
            assert_eq!(
                super::super::normalize_user_content(Some(&UserContent::Parts(vec![
                    text_part(""),
                    attachment.clone(),
                    text_part("  "),
                ]))),
                Some(UserContent::Parts(vec![attachment]))
            );
        }

        #[test]
        fn removes_a_blank_string_coalesced_with_structured_content() {
            let attachment = text_file_part("notes.txt", "contents");
            let result =
                coalesce_turn_inputs(&parts_input(vec![attachment.clone()]), &message_input(" "));
            assert_eq!(result.message, Some(UserContent::Parts(vec![attachment])));
        }
    }

    mod normalize_model_messages {
        use super::*;
        use adam_protocol::AssistantContentPart;
        use serde_json::json;

        #[test]
        fn drops_blank_text_without_removing_meaningful_structured_content() {
            let tool_call = AssistantContentPart::ToolCall {
                tool_call_id: "call-1".into(),
                tool_name: "probe".into(),
                input: json!({}),
                provider_executed: None,
                provider_options: None,
            };
            let visible = create_user_message(UserMessageKind::User, "Keep me", None);

            let result = super::super::normalize_model_messages(&[
                ModelMessage::assistant_text(" "),
                ModelMessage::Assistant {
                    content: AssistantMessageContent::Parts(vec![
                        AssistantContentPart::Text {
                            text: String::new(),
                            provider_options: None,
                        },
                        tool_call.clone(),
                    ]),
                    provider_options: None,
                },
                visible.clone(),
            ]);

            assert_eq!(
                result,
                vec![
                    ModelMessage::Assistant {
                        content: AssistantMessageContent::Parts(vec![tool_call]),
                        provider_options: None,
                    },
                    visible,
                ]
            );
        }
    }

    mod create_framework_user_message {
        use super::*;

        #[test]
        fn recognizes_every_framework_message_kind() {
            for kind in [
                UserMessageKind::ContextInstruction,
                UserMessageKind::ContextState,
                UserMessageKind::ContextCompaction,
                UserMessageKind::MemoryLoad,
                UserMessageKind::ExecutionBackgroundTask,
                UserMessageKind::ExecutionContinuation,
                UserMessageKind::ExecutionRetry,
            ] {
                assert!(kind.is_framework(), "{kind:?}");
            }
        }

        #[test]
        fn brands_framework_authored_user_role_messages() {
            let message = super::super::create_framework_user_message(
                UserMessageKind::ExecutionBackgroundTask,
                "Background task task_1 completed.",
            );

            assert_eq!(
                message,
                ModelMessage::User {
                    content: UserMessageContent::Text("Background task task_1 completed.".into()),
                    kind: Some(UserMessageKind::ExecutionBackgroundTask),
                    metadata: None,
                    provider_options: None,
                }
            );
            assert!(is_framework_user_message(&message));
            assert!(!is_framework_user_message(&create_user_message(
                UserMessageKind::User,
                "A user message",
                None
            )));
            assert!(!UserMessageKind::User.is_framework());
        }

        #[test]
        fn brands_real_user_messages_with_the_user_kind() {
            let message = create_user_message(UserMessageKind::User, "A user message", None);

            assert_eq!(
                message,
                ModelMessage::User {
                    content: UserMessageContent::Text("A user message".into()),
                    kind: Some(UserMessageKind::User),
                    metadata: None,
                    provider_options: None,
                }
            );
            assert!(is_user_model_message(&message));
            assert!(!is_framework_user_message(&message));
        }

        #[test]
        fn rejects_unclassified_user_messages_before_history_retention() {
            let error = validate_harness_model_messages(vec![ModelMessage::User {
                content: UserMessageContent::Text("A user message".into()),
                kind: None,
                metadata: None,
                provider_options: None,
            }])
            .expect_err("a rejection");

            assert_eq!(
                error.error_message(),
                "Expected every user-role model message to have a kind."
            );
        }
    }

    mod resolve_assistant_step_text {
        use super::*;
        use adam_protocol::AssistantContentPart;
        use serde_json::json;

        fn tool_call() -> AssistantContentPart {
            AssistantContentPart::ToolCall {
                tool_call_id: "call-1".into(),
                tool_name: "tool".into(),
                input: json!({}),
                provider_executed: None,
                provider_options: None,
            }
        }

        #[test]
        fn extracts_text_from_a_string_content_assistant_message() {
            let messages = vec![ModelMessage::assistant_text("Hello!")];
            assert_eq!(
                super::super::resolve_assistant_step_text(&messages, None),
                Some("Hello!".to_string())
            );
        }

        #[test]
        fn extracts_text_from_content_part_array_messages() {
            let messages = vec![ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(vec![
                    AssistantContentPart::Text {
                        text: "Part one.".into(),
                        provider_options: None,
                    },
                    tool_call(),
                    AssistantContentPart::Text {
                        text: " Part two.".into(),
                        provider_options: None,
                    },
                ]),
                provider_options: None,
            }];
            assert_eq!(
                super::super::resolve_assistant_step_text(&messages, None),
                Some("Part one. Part two.".to_string())
            );
        }

        #[test]
        fn returns_text_from_the_last_assistant_message_when_a_step_has_multiple_replies() {
            let messages = vec![
                ModelMessage::assistant_text("First."),
                ModelMessage::assistant_text("Second."),
            ];
            assert_eq!(
                super::super::resolve_assistant_step_text(&messages, None),
                Some("Second.".to_string())
            );
        }

        #[test]
        fn skips_non_assistant_messages() {
            let messages = vec![
                ModelMessage::user_text("user message"),
                ModelMessage::assistant_text("Reply."),
            ];
            assert_eq!(
                super::super::resolve_assistant_step_text(&messages, None),
                Some("Reply.".to_string())
            );
        }

        #[test]
        fn falls_back_to_the_provided_fallback_when_no_assistant_text_exists() {
            let messages = vec![ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(vec![tool_call()]),
                provider_options: None,
            }];
            assert_eq!(
                super::super::resolve_assistant_step_text(&messages, Some("fallback text")),
                Some("fallback text".to_string())
            );
        }

        #[test]
        fn returns_none_when_there_is_no_text_and_no_fallback() {
            assert_eq!(super::super::resolve_assistant_step_text(&[], None), None);
        }

        #[test]
        fn returns_none_when_the_fallback_is_empty() {
            assert_eq!(
                super::super::resolve_assistant_step_text(&[], Some("")),
                None
            );
        }

        #[test]
        fn returns_none_when_assistant_text_is_only_whitespace() {
            let messages = vec![ModelMessage::assistant_text(" \n\t")];
            assert_eq!(
                super::super::resolve_assistant_step_text(&messages, None),
                None
            );
        }

        #[test]
        fn returns_none_when_the_fallback_is_only_whitespace() {
            assert_eq!(
                super::super::resolve_assistant_step_text(&[], Some(" \n\t")),
                None
            );
        }
    }
}
