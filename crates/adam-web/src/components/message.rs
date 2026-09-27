//! Reactive message parts preserve row and form identity while the stream updates.

use super::input_request::InputRequestCard;
use adam_client::message_reducer_types::{
    AuthorizationPartState, EveMessage, EveMessagePart, MessageRole, ToolPartState,
};
use adam_protocol::input::InputResponse;
use leptos::prelude::*;
use std::collections::HashMap;

#[component]
pub fn MessageList(
    messages: Signal<Vec<EveMessage>>,
    can_respond: Signal<bool>,
    on_respond: Callback<Vec<InputResponse>>,
) -> impl IntoView {
    view! {
        <div class="message-list">
            <For each={move || messages.with(|messages| messages.iter().map(|message| message.id.clone()).collect::<Vec<_>>())} key=|id| id.clone() let(id)>
                {let message = Memo::new(move |_| messages.with(|messages| messages.iter().find(|message| message.id == id).cloned()));
                 view! { <MessageItem message=message can_respond=can_respond on_respond=on_respond /> }}
            </For>
        </div>
    }
}

// Text runs have no wire ID: their kind, step, and ordinal within that step identify them.
// Tools and authorization challenges already carry stable IDs. Never key a part by its content.
fn keyed_parts(message: Option<EveMessage>) -> Vec<(String, EveMessagePart)> {
    let mut occurrences = HashMap::<String, usize>::new();
    message
        .into_iter()
        .flat_map(|message| message.parts)
        .map(|part| {
            let base = match &part {
                EveMessagePart::Text { step_index, .. } => format!("text:{step_index:?}"),
                EveMessagePart::Reasoning { step_index, .. } => format!("reasoning:{step_index:?}"),
                EveMessagePart::File { step_index, .. } => format!("file:{step_index:?}"),
                EveMessagePart::StepStart => "step".to_string(),
                EveMessagePart::Authorization(auth) => {
                    format!("auth:{}:{}:{}", auth.turn_id, auth.step_index, auth.name)
                }
                EveMessagePart::DynamicTool(tool) => format!("tool:{}", tool.tool_call_id),
            };
            let ordinal = occurrences.entry(base.clone()).or_default();
            let key = format!("{base}:{}", *ordinal);
            *ordinal += 1;
            (key, part)
        })
        .collect()
}

#[component]
fn MessageItem(
    message: Memo<Option<EveMessage>>,
    can_respond: Signal<bool>,
    on_respond: Callback<Vec<InputResponse>>,
) -> impl IntoView {
    let parts = Memo::new(move |_| keyed_parts(message.get()));
    view! {
        <div class=move || match message.get().map(|message| message.role) {
            Some(MessageRole::User) => "message message-user",
            _ => "message message-assistant",
        } class:optimistic=move || message.get().is_some_and(|message| message.metadata.optimistic)>
            <For each=move || parts.get() key=|(key, _)| key.clone() let(entry)>
                {let key = entry.0;
                 let part = Memo::new(move |_| parts.with(|parts| parts.iter().find(|(candidate, _)| candidate == &key).map(|(_, part)| part.clone())));
                 view! { <MessagePart part=part can_respond=can_respond on_respond=on_respond /> }}
            </For>
        </div>
    }
}

#[component]
fn MessagePart(
    part: Memo<Option<EveMessagePart>>,
    can_respond: Signal<bool>,
    on_respond: Callback<Vec<InputResponse>>,
) -> impl IntoView {
    match part.get_untracked() {
        Some(EveMessagePart::Text { .. }) => view! {
            <p class="part-text">{move || match part.get() { Some(EveMessagePart::Text { text, .. }) => text, _ => String::new() }}</p>
        }.into_any(),
        Some(EveMessagePart::Reasoning { .. }) => view! {
            <details class="part-reasoning" open=move || matches!(part.get(), Some(EveMessagePart::Reasoning { state: Some(adam_client::message_reducer_types::RunState::Streaming), .. }))>
                <summary>"Reasoning"</summary>
                <p>{move || match part.get() { Some(EveMessagePart::Reasoning { text, .. }) => text, _ => String::new() }}</p>
            </details>
        }.into_any(),
        Some(EveMessagePart::File { .. }) => view! { {move || render_file(part.get())} }.into_any(),
        Some(EveMessagePart::Authorization(_)) => view! { <AuthorizationPart part=part /> }.into_any(),
        Some(EveMessagePart::DynamicTool(_)) => view! { <ToolPart part=part can_respond=can_respond on_respond=on_respond /> }.into_any(),
        _ => ().into_any(),
    }
}

fn render_file(part: Option<EveMessagePart>) -> AnyView {
    let Some(EveMessagePart::File {
        filename,
        media_type,
        url,
        ..
    }) = part
    else {
        return ().into_any();
    };
    let label = filename.unwrap_or_else(|| "Attachment".to_string());
    let is_image = media_type.starts_with("image/") && url.is_some();
    view! {
        <div class="part-file">
            {is_image.then(|| url.clone().map(|url| view! { <img src=url alt=label.clone() /> }))}
            <span>{label}" — "{media_type}</span>
            {url.map(|url| view! { <a href=url target="_blank" rel="noreferrer">"Open"</a> })}
        </div>
    }
    .into_any()
}

#[component]
fn AuthorizationPart(part: Memo<Option<EveMessagePart>>) -> impl IntoView {
    let auth = Memo::new(move |_| match part.get() {
        Some(EveMessagePart::Authorization(auth)) => Some(auth),
        _ => None,
    });
    let completed = move || {
        auth.get()
            .is_some_and(|auth| matches!(auth.state, AuthorizationPartState::Completed { .. }))
    };
    let authorized = move || {
        auth.get().is_some_and(|auth| {
            matches!(
                auth.state,
                AuthorizationPartState::Completed {
                    outcome:
                        adam_client::message_reducer_types::EveAuthorizationOutcome::Authorized,
                    ..
                }
            )
        })
    };
    let title = move || {
        auth.get()
            .map(|auth| match auth.state {
                AuthorizationPartState::Required => format!("Connect {}", auth.display_name),
                AuthorizationPartState::Completed { outcome, reason } => {
                    if matches!(
                        outcome,
                        adam_client::message_reducer_types::EveAuthorizationOutcome::Authorized
                    ) {
                        format!("{} connected", auth.display_name)
                    } else {
                        format!(
                            "{} authorization {}{}",
                            auth.display_name,
                            outcome_label(outcome),
                            reason
                                .map(|reason| format!(" ({reason})"))
                                .unwrap_or_default()
                        )
                    }
                }
            })
            .unwrap_or_default()
    };
    view! {
        <div class="part-authorization" class:authorized=authorized class:completed=completed>
            <p class="authorization-title">{title}</p>
            {move || auth.get().filter(|auth| matches!(auth.state, AuthorizationPartState::Required) && !auth.description.is_empty()).map(|auth| view! { <p>{auth.description}</p> })}
            {move || auth.get().filter(|auth| matches!(auth.state, AuthorizationPartState::Required)).and_then(|auth| auth.authorization.and_then(|challenge| challenge.url).map(|url| view! {
                <a class="authorization-link" href=url target="_blank" rel="noreferrer">"Sign in with "{auth.display_name}</a>
            }))}
        </div>
    }
}

#[component]
fn ToolPart(
    part: Memo<Option<EveMessagePart>>,
    can_respond: Signal<bool>,
    on_respond: Callback<Vec<InputResponse>>,
) -> impl IntoView {
    let tool = Memo::new(move |_| match part.get() {
        Some(EveMessagePart::DynamicTool(tool)) => Some(tool),
        _ => None,
    });
    let requests = Memo::new(move |_| {
        tool.get()
            .and_then(|tool| {
                tool.tool_metadata
                    .and_then(|metadata| metadata.eve.and_then(|eve| eve.input_request))
            })
            .into_iter()
            .collect::<Vec<_>>()
    });
    let response = Memo::new(move |_| {
        tool.get().and_then(|tool| {
            tool.tool_metadata
                .and_then(|metadata| metadata.eve.and_then(|eve| eve.input_response))
        })
    });
    let state = Memo::new(move |_| {
        tool.get()
            .map(|tool| describe_tool_state(&tool.state))
            .unwrap_or(("", None, None, None, false))
    });
    view! {
        <For each=move || requests.get() key=|request| request.request_id.clone() let(initial)>
            {let request_id = initial.request_id.clone();
             let request = Memo::new(move |_| requests.get().into_iter().find(|request| request.request_id == request_id).unwrap_or_else(|| initial.clone()));
             view! { <InputRequestCard request=request.into() response=response.into() can_respond=can_respond on_respond=on_respond /> }}
        </For>
        <Show when=move || requests.get().is_empty()>
            <details class="part-tool" open=move || tool.get().is_some_and(|tool| matches!(tool.state, ToolPartState::ApprovalRequested { .. }))>
                <summary>
                    {move || tool.get().map(|tool| tool.tool_name).unwrap_or_default()}" — "{move || state.get().0}
                    {move || state.get().4.then(|| view! { <span class="tool-partial">" (streaming)"</span> })}
                </summary>
                {move || state.get().1.map(|json| view! { <pre class="tool-input">{json}</pre> })}
                {move || state.get().2.map(|json| view! { <pre class="tool-output">{json}</pre> })}
                {move || state.get().3.map(|text| view! { <pre class="tool-error">{text}</pre> })}
            </details>
        </Show>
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
