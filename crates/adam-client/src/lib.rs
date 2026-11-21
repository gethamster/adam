//! `adam-client`: the Rust client SDK for eve's `/eve/v1` HTTP surface (`packages/eve/src/client/*`).
//!
//! Mirrors eve's client module-by-module: NDJSON parsing ([`ndjson`]), the reconnect/lease/resume
//! policy ([`open_stream`]), session create/send/cancel/compact/clear/reset/stream calls
//! ([`session`], `sessions`, [`session_controls`]), the message reducer that folds stream events
//! into a UI message tree ([`message_reducer`] and friends), the framework-agnostic
//! [`eve_agent_store::AgentStore`], the subagent stream client, dev routes, and auth/header
//! plumbing ([`client`]). Wire types (the event union, input requests, action types, routes) are
//! not redefined here — every module builds on `adam-protocol`.

// Wire-shaped enums mirror eve's TypeScript unions verbatim (same rationale as
// `adam-protocol`); boxing every large variant would only obscure them. Callback types used
// throughout the auth/header/reconnect-policy plumbing are inherently `Arc<dyn Fn(...) -> ...>`
// shapes; factoring each into its own one-off type alias would not make them clearer.
#![allow(clippy::large_enum_variant, clippy::type_complexity)]

pub mod agent_host;
pub mod agent_info;
pub mod authorization_message_parts;
pub mod cancel;
pub mod client;
pub mod client_error;
pub mod clock;
pub mod delivery;
pub mod delivery_session;
pub mod delivery_store;
pub mod delivery_stream;
pub mod dev_client;
pub mod dev_client_options;
pub mod dev_credential_gate;
pub mod dev_request_headers;
pub mod dev_routes;
pub mod eve_agent_projection;
pub mod eve_agent_store;
pub mod eve_agent_store_helpers;
pub mod file_parts;
pub mod health;
pub mod message_action_parts;
pub mod message_reducer;
pub mod message_reducer_primitives;
pub mod message_reducer_types;
pub mod message_response;
pub mod message_run_parts;
pub mod ndjson;
pub mod open_stream;
pub mod optimistic_message_submissions;
pub mod output_schema;
pub mod reducer;
pub mod session;
pub mod session_controls;
pub mod session_event_stream;
pub mod session_utils;
pub mod sessions;
pub mod spawn_compat;
pub mod subagent_stream;
pub mod transport;
pub mod types;
pub mod url;

pub use client::{Client, SessionContext};
pub use delivery::Delivery;
pub use delivery_session::{
    DeliveryAnswer, DeliveryCancelTarget, DeliveryCommandOptions, DeliveryDispatchError,
    DeliveryRespondOptions, DeliverySendOptions, DeliverySession, DeliverySessionSnapshot,
    DeliverySessions,
};
pub use delivery_store::{
    DeliverySavedLine, DeliveryStore, DeliveryStoreInit, DeliveryStoreSnapshot,
};
pub use delivery_stream::{DeliveryObservationError, DeliveryReadOptions, DeliveryStreamOptions};
pub use message_reducer::default_message_reducer;
pub use message_reducer_types::{EveMessage, EveMessageData, EveMessagePart};
pub use message_response::MessageResponse;
pub use reducer::{EveAgentReducer, EveAgentReducerEvent};
pub use session::ClientSession;
pub use sessions::{ClientSessions, CreatedClientSession};

// Re-export adam-protocol's normalized wire event type under the name eve's client uses, so
// downstream code can write `adam_client::MessageStreamEvent` without a separate import.
pub use adam_protocol::message::StreamEvent as MessageStreamEvent;
/// eve keeps `HandleMessageStreamEvent` as an alias for `MessageStreamEvent`.
pub use adam_protocol::message::StreamEvent as HandleMessageStreamEvent;

#[cfg(test)]
mod client_test_eve_ports;
