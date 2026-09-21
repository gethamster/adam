//! The chat UI (`apps/docs/registry/channel/web`'s `AgentChat`/`AgentMessage` + the `ai-elements`
//! primitives they build on), ported to Leptos view! templates over [`crate::use_agent`].
//!
//! Visual fidelity note: the eve template is styled with Tailwind + shadcn/ui (`components/ui/*`,
//! `components/ai-elements/*`) — a JS-ecosystem design system with no Rust port in scope here.
//! These components reproduce its *behavior* and *data flow* (which parts render for which
//! stream state, what each control calls on `use_agent`'s helpers, session-URL handling) with
//! plain semantic HTML and the minimal stylesheet in `index.html`, not its pixel-for-pixel look.

mod chat;
mod composer;
mod input_request;
mod message;

pub use chat::AgentChat;
