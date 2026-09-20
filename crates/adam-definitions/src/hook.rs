//! Observe-only stream event hooks (`public/definitions/hook.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_protocol::{STREAM_EVENT_TYPES, StreamEvent};

use crate::context::SessionContext;
use crate::{BoxError, BoxFuture};

/// Authored hook event key: one of the 34 protocol event types, or the wildcard.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum HookEventKey {
    Event(&'static str),
    Wildcard,
}

impl HookEventKey {
    /// Parses an authored key, validating it against the protocol vocabulary.
    pub fn parse(value: &str) -> Option<Self> {
        if value == "*" {
            return Some(HookEventKey::Wildcard);
        }
        STREAM_EVENT_TYPES
            .iter()
            .find(|t| **t == value)
            .map(|t| HookEventKey::Event(t))
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            HookEventKey::Event(e) => e,
            HookEventKey::Wildcard => "*",
        }
    }
}

/// Agent and channel metadata every hook handler receives alongside the session context.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HookAgentInfo {
    pub name: String,
    pub node_id: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HookChannelInfo {
    pub kind: Option<String>,
    pub continuation_token: Option<String>,
}

/// Context passed to every hook handler.
pub struct HookContext {
    pub session: Arc<dyn SessionContext>,
    pub agent: HookAgentInfo,
    pub channel: HookChannelInfo,
}

/// Side-effect-only handler for one accepted runtime stream event.
pub type HookHandler =
    Arc<dyn Fn(StreamEvent, HookContext) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

/// Public hook definition authored in `agent/hooks/*.rs`. Handlers fire after the event is durably
/// recorded and cannot inject model context.
#[derive(Clone, Default)]
pub struct HookDefinition {
    pub events: BTreeMap<HookEventKey, HookHandler>,
}

impl HookDefinition {
    pub fn event_names(&self) -> Vec<&'static str> {
        self.events.keys().map(HookEventKey::as_str).collect()
    }
}

impl std::fmt::Debug for HookDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HookDefinition")
            .field("events", &self.event_names())
            .finish()
    }
}
