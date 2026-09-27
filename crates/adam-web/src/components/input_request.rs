//! One pending (or already-answered) HITL input-request card: approval, select, text, or
//! freeform, per `shared/input.ts`'s `InputRequestKind`/`InputDisplay` (`ai-elements/question.tsx`
//! and `agent-message.tsx`'s `InputRequestActions`, consolidated into one component here — eve
//! renders the "question" kind and the inline tool-approval kind with two different layouts;
//! this crate uses one card for both, since both are the same `{prompt, options?, allowFreeform?}`
//! shape answered the same way).

use adam_client::message_reducer_types::EveMessageInputRequest;
use adam_protocol::input::InputResponse;
use leptos::ev::SubmitEvent;
use leptos::prelude::*;

#[component]
pub fn InputRequestCard(
    request: EveMessageInputRequest,
    /// The already-submitted response, if this request has been answered.
    response: Option<InputResponse>,
    can_respond: bool,
    on_respond: Callback<Vec<InputResponse>>,
) -> impl IntoView {
    let has_options = request
        .options
        .as_ref()
        .is_some_and(|options| !options.is_empty());
    let accepts_freeform = request.allow_freeform == Some(true) || !has_options;
    let already_answered = response.is_some();
    let request_id = request.request_id.clone();
    let (text, set_text) = signal(
        response
            .as_ref()
            .and_then(|r| r.text.clone())
            .unwrap_or_default(),
    );

    let answered_label = response.as_ref().map(|response| {
        request
            .options
            .as_ref()
            .and_then(|options| {
                options
                    .iter()
                    .find(|o| Some(&o.id) == response.option_id.as_ref())
            })
            .map(|option| option.label.clone())
            .or_else(|| response.text.clone())
            .or_else(|| response.option_id.clone())
            .unwrap_or_default()
    });

    let options = request.options.clone().unwrap_or_default();
    let submit_request_id = request_id.clone();
    let submit_freeform = move |ev: SubmitEvent| {
        ev.prevent_default();
        let text = text.get();
        if text.trim().is_empty() {
            return;
        }
        on_respond.run(vec![InputResponse {
            option_id: None,
            request_id: submit_request_id.clone(),
            text: Some(text),
        }]);
    };

    view! {
        <div class="input-request-card" class:answered=already_answered>
            <p class="input-request-prompt">{request.prompt.clone()}</p>
            {answered_label
                .map(|label| view! { <p class="input-request-answered">"Responded: " {label}</p> }.into_any())}
            {(!already_answered)
                .then(|| {
                    let option_buttons = options
                        .into_iter()
                        .map(|option| {
                            let option_id = option.id.clone();
                            let request_id = request_id.clone();
                            let danger = option.style.as_deref() == Some("danger");
                            view! {
                                <button
                                    type="button"
                                    class="input-request-option"
                                    class:danger=danger
                                    disabled=!can_respond
                                    on:click=move |_| {
                                        on_respond
                                            .run(
                                                vec![InputResponse {
                                                    option_id: Some(option_id.clone()),
                                                    request_id: request_id.clone(),
                                                    text: None,
                                                }],
                                            )
                                    }
                                >
                                    {option.label.clone()}
                                </button>
                            }
                        })
                        .collect_view();
                    view! {
                        <div class="input-request-body">
                            <div class="input-request-options">{option_buttons}</div>
                            {accepts_freeform
                                .then(|| {
                                    view! {
                                        <form class="input-request-freeform" on:submit=submit_freeform>
                                            <input
                                                type="text"
                                                placeholder="Type your answer…"
                                                disabled=!can_respond
                                                prop:value=move || text.get()
                                                on:input=move |ev| set_text.set(event_target_value(&ev))
                                            />
                                            <button type="submit" disabled=!can_respond>
                                                "Send"
                                            </button>
                                        </form>
                                    }
                                })}
                        </div>
                    }
                        .into_any()
                })}
        </div>
    }
}
