//! `adam-protocol`: the exact wire vocabulary of eve's `/eve/v1` surface.
//!
//! This crate is a verbatim port of `packages/eve/src/protocol/*` plus the wire half of
//! `channel/types.ts`, `shared/{action-types,input,token-usage,...}.ts`, `tasks/types.ts` and the
//! attachment reference codecs. It has no I/O and no async: every other adam crate builds on it.
//!
//! Naming deliberately keeps eve's `eve.*` / `x-eve-*` / `/eve/v1` identifiers so existing eve
//! clients, fixtures and goldens keep working unchanged.

// Wire enums mirror eve's TypeScript unions verbatim; boxing large variants would only obscure them.
#![allow(clippy::large_enum_variant)]

pub mod action_types;
pub mod activity;
pub mod agent_handle_error;
pub mod agent_turn_outcome;
pub mod attachments;
pub mod baggage;
pub mod channel_audience;
pub mod command_results;
pub mod connection;
pub mod continuation_token;
pub mod conversation;
pub mod current_history;
pub mod delivery;
pub mod delivery_projection;
pub mod delivery_receipt;
pub mod descendant_observation;
pub mod dev_client_address;
pub mod errors;
pub mod event_dedupe;
pub mod event_id;
pub mod failure;
pub mod inbox;
pub mod input;
pub mod instrumentation;
pub mod json;
pub mod json_parse;
pub mod message;
pub mod message_version;
pub mod model_message;
pub mod ndjson;
pub mod network_address;
pub mod routes;
pub mod run_mode;
pub mod serialized_observability_state;
pub mod session;
pub mod session_history;
pub mod session_lines;
pub mod stable_workflow_names;
pub mod step_input;
pub mod stream_version;
pub mod task;
pub mod token_usage;
pub mod traceparent;
pub mod ulid;
pub mod user_content;
pub mod workflow_admission;
pub mod workflow_tool;

pub use action_types::*;
pub use agent_turn_outcome::*;
pub use channel_audience::*;
pub use command_results::*;
pub use connection::*;
pub use conversation::*;
pub use delivery::*;
pub use delivery_projection::*;
pub use delivery_receipt::*;
pub use event_dedupe::*;
pub use event_id::*;
pub use failure::*;
pub use input::*;
pub use json::*;
pub use json_parse::*;
pub use message::*;
pub use message_version::*;
pub use model_message::*;
pub use run_mode::*;
pub use session::*;
pub use session_history::*;
pub use session_lines::*;
pub use stable_workflow_names::*;
pub use step_input::*;
pub use stream_version::*;
pub use task::*;
pub use token_usage::*;
pub use user_content::*;
pub use workflow_tool::*;

/// Generates a unit struct that (de)serializes as one fixed string literal.
///
/// Used for discriminator fields on standalone structs (`kind: "tool-call"`) so a struct can be
/// serialized on its own and still carry its tag, while enums over the same shapes stay
/// internally tagged.
#[macro_export]
macro_rules! literal_marker {
    ($(#[$meta:meta])* $name:ident = $lit:literal) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
        pub struct $name;
        impl $name {
            pub const VALUE: &'static str = $lit;
        }
        impl ::serde::Serialize for $name {
            fn serialize<S: ::serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str($lit)
            }
        }
        impl<'de> ::serde::Deserialize<'de> for $name {
            fn deserialize<D: ::serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                let value = <::std::borrow::Cow<'de, str> as ::serde::Deserialize>::deserialize(d)?;
                if value == $lit {
                    Ok($name)
                } else {
                    Err(::serde::de::Error::invalid_value(
                        ::serde::de::Unexpected::Str(&value),
                        &concat!("the literal \"", $lit, "\""),
                    ))
                }
            }
        }
    };
}

/// A boolean field pinned to `true` on the wire (`ok: true`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct True;
impl serde::Serialize for True {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bool(true)
    }
}
impl<'de> serde::Deserialize<'de> for True {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        if bool::deserialize(d)? {
            Ok(True)
        } else {
            Err(serde::de::Error::custom("expected the literal `true`"))
        }
    }
}

/// A boolean field pinned to `false` on the wire (`ok: false`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct False;
impl serde::Serialize for False {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bool(false)
    }
}
impl<'de> serde::Deserialize<'de> for False {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        if bool::deserialize(d)? {
            Err(serde::de::Error::custom("expected the literal `false`"))
        } else {
            Ok(False)
        }
    }
}
