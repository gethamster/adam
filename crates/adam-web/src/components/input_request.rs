//! A reactive input request keeps its local draft while the surrounding stream changes.

use adam_client::message_reducer_types::EveMessageInputRequest;
use adam_protocol::input::InputResponse;
use leptos::ev::SubmitEvent;
use leptos::prelude::*;

#[component]
pub fn InputRequestCard(
    request: Signal<EveMessageInputRequest>,
    response: Signal<Option<InputResponse>>,
    can_respond: Signal<bool>,
    on_respond: Callback<Vec<InputResponse>>,
) -> impl IntoView {
    let accepts_freeform = Memo::new(move |_| {
        let request = request.get();
        request.allow_freeform == Some(true) || request.options.as_ref().is_none_or(Vec::is_empty)
    });
    let (text, set_text) = signal(
        response
            .get_untracked()
            .and_then(|response| response.text)
            .unwrap_or_default(),
    );
    let answered_label = Memo::new(move |_| {
        response.get().map(|response| {
            request
                .get()
                .options
                .as_ref()
                .and_then(|options| {
                    options
                        .iter()
                        .find(|option| Some(&option.id) == response.option_id.as_ref())
                })
                .map(|option| option.label.clone())
                .or(response.text)
                .or(response.option_id)
                .unwrap_or_default()
        })
    });
    let submit_freeform = move |event: SubmitEvent| {
        event.prevent_default();
        let text = text.get();
        if !can_respond.get() || response.get().is_some() || text.trim().is_empty() {
            return;
        }
        on_respond.run(vec![InputResponse {
            option_id: None,
            request_id: request.get().request_id,
            text: Some(text),
        }]);
    };
    view! {
        <div class="input-request-card" class:answered=move || response.get().is_some()>
            <p class="input-request-prompt">{move || request.get().prompt}</p>
            {move || answered_label.get().map(|label| view! { <p class="input-request-answered">"Responded: "{label}</p> })}
            <Show when=move || response.get().is_none()>
                <div class="input-request-body">
                    <div class="input-request-options">
                        <For each=move || request.get().options.unwrap_or_default() key=|option| (option.id.clone(), option.label.clone(), option.style.clone()) let(option)>
                            {let option_id = option.id.clone();
                             view! {
                                <button type="button" class="input-request-option" class:danger=option.style.as_deref() == Some("danger")
                                    disabled=move || !can_respond.get()
                                    on:click=move |_| {
                                        if can_respond.get() && response.get().is_none() {
                                            on_respond.run(vec![InputResponse { option_id: Some(option_id.clone()), request_id: request.get().request_id, text: None }]);
                                        }
                                    }>
                                    {option.label}
                                </button>
                             }}
                        </For>
                    </div>
                    <Show when=move || accepts_freeform.get()>
                        <form class="input-request-freeform" on:submit=submit_freeform>
                            <input type="text" placeholder="Type your answer…"
                                disabled=move || !can_respond.get()
                                prop:value=move || text.get()
                                on:input=move |event| set_text.set(event_target_value(&event)) />
                            <button type="submit" disabled=move || !can_respond.get()>"Send"</button>
                        </form>
                    </Show>
                </div>
            </Show>
        </div>
    }
}
