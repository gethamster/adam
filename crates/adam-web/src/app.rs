//! Mount entry point. `#[wasm_bindgen(start)]` is invoked automatically by the wasm-bindgen glue
//! `trunk` generates from `index.html`'s one `<script type="module">` (decision 12) — nothing
//! else in this crate is JavaScript.

use leptos::prelude::*;
use wasm_bindgen::prelude::wasm_bindgen;

use crate::components::AgentChat;

#[component]
pub fn App() -> impl IntoView {
    if document().get_element_by_id("adam-browser-auth").is_some() {
        view! { <crate::auth_shell::AuthenticatedChat /> }.into_any()
    } else {
        view! { <AgentChat /> }.into_any()
    }
}

#[wasm_bindgen(start)]
pub fn main() {
    console_error_panic_hook::set_once();
    let _ = console_log::init_with_level(log::Level::Warn);
    // Removes `index.html`'s static "Loading…" shell (see `tests/snapshot.rs`) before mounting
    // the reactive app in its place.
    if let Some(loading) = document().get_element_by_id("loading") {
        loading.remove();
    }
    mount_to_body(App);
}
