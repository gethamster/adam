//! Top-level chat page — `agent-chat.tsx`'s `AgentChat`: header/session controls, the message
//! list, the pending-thinking shimmer, turn-failure/error surfacing, and the composer, all wired
//! to one [`crate::use_agent::use_agent`] call.

use adam_client::eve_agent_store::EveAgentStoreStatus;
use adam_protocol::message::StreamEventBody;
use leptos::prelude::*;

use super::composer::Composer;
use super::message::MessageList;
use crate::use_agent::{UseAgentOptions, use_agent};

const AGENT_NAME: &str = "adam-agent";

#[component]
pub fn AgentChat(
    #[prop(default = UseAgentOptions::default())] options: UseAgentOptions,
    #[prop(optional)] delivery: Option<crate::delivery_ui::DeliveryContext>,
    #[prop(optional)] on_session: Option<Callback<String>>,
) -> impl IntoView {
    let initial_session_id = initial_session_id_from_location();
    let accepted = RwSignal::new(None::<String>);
    let has_delivery = delivery.is_some();
    let options = UseAgentOptions {
        initial_session: options.initial_session.clone().or_else(|| {
            initial_session_id
                .clone()
                .map(|session_id| adam_client::types::ClientSessionState {
                    session_id,
                    stream_index: 0,
                })
        }),
        command_accepted: has_delivery.then(|| {
            std::sync::Arc::new(move |key| {
                if !accepted.is_disposed() {
                    accepted.set(Some(key));
                }
            }) as crate::browser_auth::CommandObserver
        }),
        ..options
    };

    let helpers = match use_agent(options) {
        Ok(helpers) => helpers,
        Err(error) => {
            return view! { <main class="chat-fatal-error">{error.to_string()}</main> }.into_any();
        }
    };

    let (cancel_error, set_cancel_error) = signal(Option::<String>::None);
    let delivery = StoredValue::new(delivery);
    let chat_title = if delivery.get_value().is_some() {
        "Conversation"
    } else {
        AGENT_NAME
    };
    let empty_title = if delivery.get_value().is_some() {
        "Describe the change you want"
    } else {
        AGENT_NAME
    };
    let pending_send = RwSignal::new(None::<crate::delivery::PendingMutation>);
    let draft_key = move || {
        delivery.get_value().map(|context| {
            format!(
                "adam.chat.{}.{}.{}",
                context.subject, context.project.tenant_id, context.project.project_id
            )
        })
    };
    if let Some(key) = draft_key() {
        let restored = crate::delivery_ui::storage_get(&key)
            .and_then(|s| serde_json::from_str::<crate::delivery::PendingMutation>(&s).ok());
        pending_send.set(restored.filter(|op| {
            (op.body["session_id"].is_null() && initial_session_id.is_none())
                || op.body["session_id"].as_str() == initial_session_id.as_deref()
        }));
    }
    Effect::new(move |_| {
        if pending_send.is_disposed() {
            return;
        }
        if let Some(key) = accepted.get()
            && pending_send.get_untracked().is_some_and(|op| op.key == key)
        {
            pending_send.set(None);
            if let Some(key) = draft_key() {
                crate::delivery_ui::storage_remove(&key);
            }
        }
    });

    let status = Memo::new(move |_| helpers.status());
    let is_busy = Signal::derive(move || {
        matches!(
            status.get(),
            EveAgentStoreStatus::Submitted | EveAgentStoreStatus::Streaming
        )
    });
    let messages = Signal::derive(move || helpers.data().messages);
    let is_empty = Signal::derive(move || messages.get().is_empty());
    let draft = RwSignal::new(String::new());
    let textarea_ref = NodeRef::<leptos::html::Textarea>::new();
    let suggest = Callback::new(move |text: &'static str| {
        draft.set(text.into());
        if let Some(textarea) = textarea_ref.get() {
            let _ = textarea.focus();
        }
    });
    let session_id = Signal::derive(move || helpers.session().map(|s| s.session_id));
    let can_respond = Signal::derive(move || !is_busy.get());

    // eve's template patches `window.history` once a session is first created, so navigating to
    // `/s/<id>` never detaches the live stream the way a real client-side route change would
    // (`agent-chat.tsx`'s `onSessionChange`). This does the same with the raw History API.
    let had_initial_session = initial_session_id.is_some();
    Effect::new(move |_| {
        if had_initial_session {
            return;
        }
        if let Some(id) = session_id.get() {
            if let Some(on_session) = on_session {
                on_session.run(id.clone());
            }
            let history = window().history();
            if let Ok(history) = history {
                let _ = history.replace_state_with_url(
                    &wasm_bindgen::JsValue::NULL,
                    "",
                    Some(&format!("/s/{id}")),
                );
            }
        }
    });

    let turn_failure = Signal::derive(move || latest_turn_failure(&helpers.events()));
    let error_message = Signal::derive(move || {
        cancel_error
            .get()
            .or_else(|| helpers.error())
            .or_else(|| turn_failure.get())
    });

    let on_send = Callback::new(move |text: String| {
        if pending_send.get_untracked().is_some() {
            return false;
        }
        set_cancel_error.set(None);
        let turn_policy = is_busy
            .get()
            .then_some(adam_client::types::TurnPolicy::Steer);
        let operation = if let Some(key) = draft_key() {
            let id = match crate::delivery_ui::operation_key() {
                Ok(id) => id,
                Err(e) => {
                    set_cancel_error.set(Some(e));
                    return false;
                }
            };
            let op = crate::delivery::PendingMutation::chat(
                &id,
                &text,
                helpers.session().as_ref().map(|s| s.session_id.as_str()),
                turn_policy.is_some(),
            );
            let serialized = serde_json::to_string(&op).expect("draft serializes");
            if let Err(e) = crate::delivery_ui::storage_set(&key, &serialized) {
                set_cancel_error.set(Some(e));
                return false;
            }
            pending_send.set(Some(op.clone()));
            Some(op)
        } else {
            None
        };
        leptos::task::spawn_local(async move {
            let result = helpers
                .send(
                    adam_protocol::user_content::UserContent::Text(text),
                    adam_client::types::SendTurnOptions {
                        turn_policy,
                        headers: operation.as_ref().map(|op| op.chat_headers()),
                        ..Default::default()
                    },
                )
                .await;
            if pending_send.is_disposed() {
                return;
            }
            let command = helpers.command_snapshot().await;
            if pending_send.is_disposed() {
                return;
            }
            if result.is_ok()
                && command.error.is_none()
                && operation.as_ref().is_none_or(|op| {
                    pending_send
                        .get_untracked()
                        .is_some_and(|pending| pending.key == op.key)
                })
            {
                pending_send.set(None);
                if let Some(key) = draft_key() {
                    crate::delivery_ui::storage_remove(&key);
                }
            }
        });
        true
    });
    let retry_send = Callback::new(move |()| {
        let Some(op) = pending_send.get_untracked() else {
            return;
        };
        set_cancel_error.set(None);
        leptos::task::spawn_local(async move {
            let options = adam_client::types::SendTurnOptions {
                headers: Some(op.chat_headers()),
                turn_policy: if op.body["turn_policy"] == "steer" {
                    Some(adam_client::types::TurnPolicy::Steer)
                } else {
                    None
                },
                ..Default::default()
            };
            let result = if op.kind == "respond" {
                match serde_json::from_value(op.body["input_responses"].clone()) {
                    Ok(responses) => helpers.respond(responses, options).await,
                    Err(_) => {
                        set_cancel_error.set(Some("The saved response could not be read.".into()));
                        return;
                    }
                }
            } else {
                helpers
                    .send(
                        adam_protocol::user_content::UserContent::Text(
                            op.body["message"].as_str().unwrap_or_default().into(),
                        ),
                        options,
                    )
                    .await
            };
            if pending_send.is_disposed() {
                return;
            }
            let command = helpers.command_snapshot().await;
            if pending_send.is_disposed() {
                return;
            }
            if result.is_ok()
                && command.error.is_none()
                && pending_send
                    .get_untracked()
                    .is_some_and(|pending| pending.key == op.key)
            {
                pending_send.set(None);
                if let Some(key) = draft_key() {
                    crate::delivery_ui::storage_remove(&key);
                }
            }
        });
    });

    let on_cancel = Callback::new(move |()| {
        set_cancel_error.set(None);
        leptos::task::spawn_local(async move {
            if let Err(error) = helpers.cancel().await {
                set_cancel_error.set(Some(error.to_string()));
            }
        });
    });

    let on_respond = Callback::new(move |responses| {
        if pending_send.get_untracked().is_some() {
            return;
        }
        set_cancel_error.set(None);
        let operation = if let Some(key) = draft_key() {
            let id = match crate::delivery_ui::operation_key() {
                Ok(id) => id,
                Err(e) => {
                    set_cancel_error.set(Some(e));
                    return;
                }
            };
            let op = crate::delivery::PendingMutation {
                key: id,
                kind: "respond".into(),
                body: serde_json::json!({"input_responses":responses,"session_id":helpers.session().map(|s|s.session_id)}),
            };
            let serialized = serde_json::to_string(&op).expect("response serializes");
            if let Err(e) = crate::delivery_ui::storage_set(&key, &serialized) {
                set_cancel_error.set(Some(e));
                return;
            }
            pending_send.set(Some(op.clone()));
            Some(op)
        } else {
            None
        };
        leptos::task::spawn_local(async move {
            let result = helpers
                .respond(
                    responses,
                    adam_client::types::RespondTurnOptions {
                        headers: operation.as_ref().map(|op| op.chat_headers()),
                        ..Default::default()
                    },
                )
                .await;
            if pending_send.is_disposed() {
                return;
            }
            let command = helpers.command_snapshot().await;
            if pending_send.is_disposed() {
                return;
            }
            if result.is_ok()
                && command.error.is_none()
                && operation.as_ref().is_none_or(|op| {
                    pending_send
                        .get_untracked()
                        .is_some_and(|pending| pending.key == op.key)
                })
            {
                pending_send.set(None);
                if let Some(key) = draft_key() {
                    crate::delivery_ui::storage_remove(&key);
                }
            }
        });
    });

    let on_new_chat = move |_| {
        let _ = window().location().assign("/s");
    };

    view! {
        <div class="chat-workspace" class:has-review=has_delivery><main class="agent-chat">
            <header class="agent-chat-header">
                <span class="agent-chat-title">{chat_title}</span>
                {move || {
                    session_id
                        .get()
                        .map(|_| {
                            view! {
                                <button type="button" class="new-chat-button" on:click=on_new_chat>
                                    "New chat"
                                </button>
                            }
                        })
                }}
            </header>

            <div class="agent-chat-body">
                {move || (has_delivery && is_empty.get()).then(|| view! {
                    <section class="chat-welcome"><p class="welcome-kicker">"Start a conversation"</p><h2>"What would you like to change?"</h2><p>"Describe a change to your project. You'll review a preview before releasing it."</p>
                    <div class="welcome-examples"><button type="button" on:click=move |_|suggest.run("Add a new feature: ")>"Add a feature"</button><button type="button" on:click=move |_|suggest.run("Fix a problem: ")>"Fix a problem"</button></div></section>
                })}
                <MessageList messages=messages can_respond=can_respond on_respond=on_respond />
                {move || {
                    is_busy
                        .get()
                        .then(|| {
                            view! { <p class="pending-thinking" aria-live="polite">"Thinking…"</p> }
                        })
                }}
                {move || {
                    error_message
                        .get()
                        .map(|message| {
                            view! {
                                <div class="chat-error" role="alert">
                                    <p class="chat-error-title">"Request failed"</p>
                                    <p>{message}</p>
                                </div>
                            }
                        })
                }}
            </div>

            {move || {
                (!has_delivery && is_empty.get())
                    .then(|| view! { <h1 class="chat-empty-title">{empty_title}</h1> })
            }}
            {move||pending_send.try_get().flatten().map(|_|view!{<p role="status">"Your message is awaiting confirmation."</p><button type="button" disabled=move||is_busy.try_get().unwrap_or(true) on:click=move|_|retry_send.run(())>"Retry message"</button>})}
            <Composer is_busy=is_busy disabled=Signal::derive(move||pending_send.try_get().is_none_or(|pending|pending.is_some()) || delivery.try_get_value().flatten().is_some_and(|ctx|ctx.project.permissions["submit"]!=true)) on_send=on_send on_cancel=on_cancel draft=draft textarea_ref=textarea_ref />
        </main>
        {move||delivery.get_value().map(|context|view!{<crate::delivery_ui::RunPanel helpers=helpers context=context/>})}</div>
    }
    .into_any()
}

fn initial_session_id_from_location() -> Option<String> {
    let path = window().location().pathname().ok()?;
    let id = path.strip_prefix("/s/")?;
    (!id.is_empty()).then(|| id.to_string())
}

/// Mirrors `agent-chat.tsx`'s `getLatestTurnFailure`: scans backward from the most recent event
/// for a `turn.failed`, stopping (with no failure) at the first `turn.completed`/
/// `turn.cancelled`/`message.received` boundary.
fn latest_turn_failure(events: &[adam_protocol::message::StreamEvent]) -> Option<String> {
    for event in events.iter().rev() {
        match &event.body {
            StreamEventBody::TurnFailed(data) => {
                return Some(if data.code == "MODEL_CALL_FAILED" {
                    "The model is temporarily unavailable. Please try again.".to_string()
                } else {
                    data.message.clone()
                });
            }
            StreamEventBody::TurnCompleted(_)
            | StreamEventBody::TurnCancelled(_)
            | StreamEventBody::MessageReceived(_) => return None,
            _ => {}
        }
    }
    None
}
