//! Renders one [`EveMessage`]'s parts: streaming text/reasoning, file attachments, authorization
//! prompts, and tool/dynamic-tool blocks with partial output — `agent-message.tsx`'s
//! `AgentMessage`/`AgentMessagePart` ported to a Leptos `view!`.

use adam_client::message_reducer_types::{
    AuthorizationPartState, EveMessage, EveMessagePart, MessageRole, ToolPartState,
};
use adam_protocol::input::InputResponse;
use leptos::prelude::*;

use super::input_request::InputRequestCard;

#[component]
pub fn MessageList(
    messages: Signal<Vec<EveMessage>>,
    can_respond: Signal<bool>,
    on_respond: Callback<Vec<InputResponse>>,
) -> impl IntoView {
    view! {
        <div class="message-list">
            <For each=move || messages.get() key=|message| message.id.clone() let(message)>
                <MessageItem message=message can_respond=can_respond on_respond=on_respond />
            </For>
        </div>
    }
}

#[component]
fn MessageItem(
    message: EveMessage,
    can_respond: Signal<bool>,
    on_respond: Callback<Vec<InputResponse>>,
) -> impl IntoView {
    let role_class = match message.role {
        MessageRole::User => "message message-user",
        MessageRole::Assistant => "message message-assistant",
    };
    let optimistic = message.metadata.optimistic;
    let parts = message
        .parts
        .into_iter()
        .enumerate()
        .map(|(index, part)| {
            view! { <MessagePart part=part index=index can_respond=can_respond on_respond=on_respond /> }
        })
        .collect_view();
    view! {
        <div class=role_class class:optimistic=optimistic>
            {parts}
        </div>
    }
}

#[component]
fn MessagePart(
    part: EveMessagePart,
    index: usize,
    can_respond: Signal<bool>,
    on_respond: Callback<Vec<InputResponse>>,
) -> impl IntoView {
    let _ = index;
    match part {
        EveMessagePart::StepStart => ().into_any(),
        EveMessagePart::Text { text, .. } => view! { <p class="part-text">{text}</p> }.into_any(),
        EveMessagePart::Reasoning { text, state, .. } => {
            let streaming = matches!(
                state,
                Some(adam_client::message_reducer_types::RunState::Streaming)
            );
            view! {
                <details class="part-reasoning" open=streaming>
                    <summary>"Reasoning"</summary>
                    <p>{text}</p>
                </details>
            }
            .into_any()
        }
        EveMessagePart::File {
            filename,
            media_type,
            url,
            ..
        } => {
            let label = filename.unwrap_or_else(|| "Attachment".to_string());
            let is_image = media_type.starts_with("image/") && url.is_some();
            view! {
                <div class="part-file">
                    {is_image
                        .then(|| url.clone().map(|url| view! { <img src=url alt=label.clone() /> }))}
                    <span>{label}" — "{media_type}</span>
                    {url.map(|url| {
                        view! {
                            <a href=url target="_blank" rel="noreferrer">
                                "Open"
                            </a>
                        }
                    })}
                </div>
            }
            .into_any()
        }
        EveMessagePart::Authorization(part) => {
            let (title, description, is_authorized, is_completed) = match &part.state {
                AuthorizationPartState::Required => (
                    format!("Connect {}", part.display_name),
                    part.description.clone(),
                    false,
                    false,
                ),
                AuthorizationPartState::Completed { outcome, reason } => {
                    let authorized = matches!(
                        outcome,
                        adam_client::message_reducer_types::EveAuthorizationOutcome::Authorized
                    );
                    let label = if authorized {
                        format!("{} connected", part.display_name)
                    } else {
                        format!(
                            "{} authorization {}{}",
                            part.display_name,
                            outcome_label(*outcome),
                            reason
                                .as_ref()
                                .map(|reason| format!(" ({reason})"))
                                .unwrap_or_default()
                        )
                    };
                    (label, String::new(), authorized, true)
                }
            };
            view! {
                <div class="part-authorization" class:authorized=is_authorized class:completed=is_completed>
                    <p class="authorization-title">{title}</p>
                    {(!description.is_empty()).then(|| view! { <p>{description}</p> })}
                    {matches!(part.state, AuthorizationPartState::Required)
                        .then(|| {
                            part.authorization
                                .clone()
                                .and_then(|challenge| challenge.url)
                                .map(|url| {
                                    view! {
                                        <a class="authorization-link" href=url target="_blank" rel="noreferrer">
                                            "Sign in with " {part.display_name.clone()}
                                        </a>
                                    }
                                })
                        })}
                </div>
            }
            .into_any()
        }
        EveMessagePart::DynamicTool(tool) => {
            if let Some(input_request) = tool
                .tool_metadata
                .as_ref()
                .and_then(|metadata| metadata.eve.as_ref())
                .and_then(|eve| eve.input_request.clone())
            {
                let response = tool
                    .tool_metadata
                    .as_ref()
                    .and_then(|metadata| metadata.eve.as_ref())
                    .and_then(|eve| eve.input_response.clone());
                return view! {
                    <InputRequestCard
                        request=input_request
                        response=response
                        can_respond=can_respond.get()
                        on_respond=on_respond
                    />
                }
                .into_any();
            }

            let (state_label, input_json, output_json, error_text, partial) =
                describe_tool_state(&tool.state);
            view! {
                <details class="part-tool" open=matches!(tool.state, ToolPartState::ApprovalRequested { .. })>
                    <summary>
                        {tool.tool_name.clone()} " — " {state_label}
                        {partial.then(|| view! { <span class="tool-partial">" (streaming)"</span> })}
                    </summary>
                    {input_json.map(|json| view! { <pre class="tool-input">{json}</pre> })}
                    {output_json.map(|json| view! { <pre class="tool-output">{json}</pre> })}
                    {error_text.map(|text| view! { <pre class="tool-error">{text}</pre> })}
                </details>
            }
            .into_any()
        }
    }
}

fn outcome_label(
    outcome: adam_client::message_reducer_types::EveAuthorizationOutcome,
) -> &'static str {
    use adam_client::message_reducer_types::EveAuthorizationOutcome as Outcome;
    match outcome {
        Outcome::Authorized => "authorized",
        Outcome::Declined => "declined",
        Outcome::Failed => "failed",
        Outcome::TimedOut => "timed out",
    }
}

/// `(state label, input JSON, output/error JSON, error text, partial)`.
fn describe_tool_state(
    state: &ToolPartState,
) -> (
    &'static str,
    Option<String>,
    Option<String>,
    Option<String>,
    bool,
) {
    let pretty =
        |value: &serde_json::Value| serde_json::to_string_pretty(value).unwrap_or_default();
    match state {
        ToolPartState::InputStreaming { input_text } => (
            "streaming input",
            Some(input_text.clone()),
            None,
            None,
            true,
        ),
        ToolPartState::InputAvailable { input } => {
            ("ready", Some(pretty(input)), None, None, false)
        }
        ToolPartState::ApprovalRequested { input, .. } => {
            ("needs approval", Some(pretty(input)), None, None, false)
        }
        ToolPartState::ApprovalResponded { input, approval } => (
            if approval.approved == Some(true) {
                "approved"
            } else {
                "denied"
            },
            Some(pretty(input)),
            None,
            None,
            false,
        ),
        ToolPartState::OutputAvailable {
            input,
            output,
            partial,
            ..
        } => (
            if *partial { "running" } else { "done" },
            input.as_ref().map(pretty),
            Some(pretty(output)),
            None,
            *partial,
        ),
        ToolPartState::OutputError {
            input, error_text, ..
        } => (
            "error",
            input.as_ref().map(pretty),
            None,
            Some(error_text.clone()),
            false,
        ),
        ToolPartState::OutputDenied { input, .. } => {
            ("denied", Some(pretty(input)), None, None, false)
        }
    }
}
