//! Authentication shell for hosts that explicitly opt in through their HTML bundle.
use crate::browser_auth::{AuthState, BrowserTransport, LoginMethod, load_session};
use adam_client::transport::{GlooTransport, HttpTransport, TransportRequest};
use leptos::prelude::*;
use std::sync::Arc;
use wasm_bindgen::{JsCast, closure::Closure};

fn update(state: RwSignal<AuthState>, next: AuthState) {
    if !state.is_disposed() && state.get_untracked() != next {
        state.set(next);
    }
}
fn check(state: RwSignal<AuthState>, generation: RwSignal<u64>, logging_out: RwSignal<bool>) {
    if logging_out.get_untracked() {
        return;
    }
    let current = generation.get_untracked().wrapping_add(1);
    generation.set(current);
    leptos::task::spawn_local(async move {
        let next = load_session(&GlooTransport).await;
        if !generation.is_disposed() && generation.get_untracked() == current {
            update(state, next)
        }
    });
}

#[component]
pub fn AuthenticatedChat() -> impl IntoView {
    let method = document()
        .get_element_by_id("adam-browser-auth")
        .and_then(|marker| marker.get_attribute("data-login-method"));
    let login_label = LoginMethod::from_marker(method.as_deref()).label();
    let state = RwSignal::new(AuthState::Loading);
    let generation = RwSignal::new(0_u64);
    let logging_out = RwSignal::new(false);
    check(state, generation, logging_out);
    let timer =
        gloo_timers::callback::Interval::new(30_000, move || check(state, generation, logging_out));
    let focus =
        Closure::<dyn FnMut(web_sys::Event)>::new(move |_| check(state, generation, logging_out));
    let _ = window().add_event_listener_with_callback("focus", focus.as_ref().unchecked_ref());
    let handles = StoredValue::new_local((timer, focus));
    on_cleanup(move || {
        handles.with_value(|(_, focus)| {
            let _ = window()
                .remove_event_listener_with_callback("focus", focus.as_ref().unchecked_ref());
        });
    });
    let logout = Callback::new(move |()| {
        // Unmount immediately, cancelling the local stream before awaiting the server.
        let previous = state.get_untracked();
        let AuthState::SignedIn {
            subject: logout_subject,
            ..
        } = previous.clone()
        else {
            return;
        };
        logging_out.set(true);
        generation.update(|value| *value = value.wrapping_add(1));
        state.set(AuthState::Loading);
        leptos::task::spawn_local(async move {
            let transport =
                BrowserTransport::new(Arc::new(GlooTransport), Arc::new(|_| {}), logout_subject);
            match transport.send(TransportRequest::post("/auth/logout")).await {
                Ok(response) if response.status == 200 => update(state, AuthState::SignedOut),
                _ => {
                    // Recheck after an uncertain response; never claim logout succeeded.
                    let next = load_session(&GlooTransport).await;
                    if next == previous {
                        update(state, AuthState::Unavailable)
                    } else {
                        update(state, next)
                    }
                }
            }
            logging_out.set(false);
        });
    });
    view! { <div class="authenticated-app">
        {move || match state.get() {
            AuthState::Loading=>view!{<main role="status">"Checking your session…"</main>}.into_any(),
            AuthState::SignedOut=>view!{<main class="auth-page"><h1>"Adam"</h1><p>"Sign in to continue your work."</p><a href="/auth/login">{login_label}</a></main>}.into_any(),
            AuthState::Unavailable=>view!{<main class="auth-page"><p role="alert">"Adam cannot check your session right now."</p><button on:click=move |_| check(state,generation,logging_out)>"Try again"</button></main>}.into_any(),
            AuthState::SignedIn{subject,..}=>{
                let bound_subject=subject.clone();
                let observer=Arc::new(move |next| {
                    if state.is_disposed() || logging_out.get_untracked() {return}
                    let current=state.get_untracked();
                    if matches!(&current,AuthState::SignedIn{subject,..} if subject==&bound_subject) {
                        let changed_person=matches!(&next,AuthState::SignedIn{subject,..} if subject!=&bound_subject);
                        if changed_person || !matches!(next,AuthState::SignedIn{..}) {update(state,next)}
                    }
                });
                view!{<crate::delivery_ui::DeliveryWorkspace subject=subject observer=observer on_sign_out=logout />}.into_any()
            }
        }}
    </div> }
}
