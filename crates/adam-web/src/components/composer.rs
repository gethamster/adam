//! Message input + send/stop control (`ai-elements/prompt-input.tsx` + `agent-chat.tsx`'s
//! `ComposerAction`). File attachments are not ported — see the crate-level scope note in
//! `crate::components`.

use leptos::ev::{KeyboardEvent, SubmitEvent};
use leptos::prelude::*;

#[component]
pub fn Composer(
    is_busy: Signal<bool>,
    disabled: Signal<bool>,
    on_send: Callback<String, bool>,
    on_cancel: Callback<()>,
    #[prop(optional)] draft: Option<RwSignal<String>>,
    #[prop(optional)] textarea_ref: NodeRef<leptos::html::Textarea>,
) -> impl IntoView {
    let text = draft.unwrap_or_else(|| RwSignal::new(String::new()));
    let has_text = move || !text.get().trim().is_empty();

    let send_current = move || {
        let value = text.get();
        if value.trim().is_empty() {
            return;
        }
        if on_send.run(value) {
            text.set(String::new());
        }
    };

    let submit = move |ev: SubmitEvent| {
        ev.prevent_default();
        send_current();
    };
    let keydown = move |ev: KeyboardEvent| {
        if ev.key() == "Enter" && !ev.shift_key() {
            ev.prevent_default();
            send_current();
        }
    };

    view! {
        <form class="composer" on:submit=submit>
            <div class="composer-input"><textarea
                node_ref=textarea_ref
                aria-label="Message"
                placeholder="Send a message…"
                disabled=move || disabled.try_get().unwrap_or(true)
                prop:value=move || text.get()
                on:input=move |ev| text.set(event_target_value(&ev))
                on:keydown=keydown
            ></textarea><p class="composer-hint">"Enter to send · Shift+Enter for a new line"</p></div>
            {move || {
                if is_busy.get() && !has_text() {
                    view! {
                        <button
                            type="button"
                            class="composer-cancel"
                            on:click=move |_| on_cancel.run(())
                        >
                            "Stop"
                        </button>
                    }
                        .into_any()
                } else {
                    view! {
                        <button
                            type="submit"
                            class="composer-submit"
                            disabled=move || disabled.try_get().unwrap_or(true) || !has_text()
                        >
                            "Send"
                        </button>
                    }
                        .into_any()
                }
            }}
        </form>
    }
}
