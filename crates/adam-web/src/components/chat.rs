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
) -> impl IntoView {
    let initial_session_id = initial_session_id_from_location();
    let options = UseAgentOptions {
        initial_session: initial_session_id.clone().map(|session_id| {
            adam_client::types::ClientSessionState {
                session_id,
                stream_index: 0,
            }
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

    let status = Memo::new(move |_| helpers.status());
    let is_busy = Signal::derive(move || {
        matches!(
            status.get(),
            EveAgentStoreStatus::Submitted | EveAgentStoreStatus::Streaming
        )
    });
    let messages = Signal::derive(move || helpers.data().messages);
    let is_empty = Signal::derive(move || messages.get().is_empty());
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
        set_cancel_error.set(None);
        let turn_policy = is_busy
            .get()
            .then_some(adam_client::types::TurnPolicy::Steer);
        leptos::task::spawn_local(async move {
            let _ = helpers
                .send(
                    adam_protocol::user_content::UserContent::Text(text),
                    adam_client::types::SendTurnOptions {
                        turn_policy,
                        ..Default::default()
                    },
                )
                .await;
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
        set_cancel_error.set(None);
        leptos::task::spawn_local(async move {
            let _ = helpers
                .respond(responses, adam_client::types::RespondTurnOptions::default())
                .await;
        });
    });

    let on_new_chat = move |_| {
        let _ = window().location().assign("/s");
    };

    view! {
        <main class="agent-chat">
            <header class="agent-chat-header">
                <span class="agent-chat-title">{AGENT_NAME}</span>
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
                is_empty
                    .get()
                    .then(|| view! { <h1 class="chat-empty-title">{AGENT_NAME}</h1> })
            }}
            <Composer is_busy=is_busy disabled=Signal::derive(|| false) on_send=on_send on_cancel=on_cancel />
        </main>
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
