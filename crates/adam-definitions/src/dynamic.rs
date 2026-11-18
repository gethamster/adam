//! Dynamic (runtime-resolved) definitions (`dynamic/definition.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_protocol::{ConversationContext, JsonValue, ModelMessage};
use serde::{Deserialize, Serialize};

use crate::context::{CancelToken, SessionAuth};
use crate::{BoxError, BoxFuture};

/// Stream event types dynamic resolvers may key on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum DynamicEvent {
    #[serde(rename = "session.started")]
    SessionStarted,
    #[serde(rename = "turn.started")]
    TurnStarted,
    #[serde(rename = "step.started")]
    StepStarted,
}

impl DynamicEvent {
    pub fn as_str(self) -> &'static str {
        match self {
            DynamicEvent::SessionStarted => "session.started",
            DynamicEvent::TurnStarted => "turn.started",
            DynamicEvent::StepStarted => "step.started",
        }
    }
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "session.started" => Some(Self::SessionStarted),
            "turn.started" => Some(Self::TurnStarted),
            "step.started" => Some(Self::StepStarted),
            _ => None,
        }
    }
}

pub const ALLOWED_DYNAMIC_TOOL_EVENTS: [DynamicEvent; 3] = [
    DynamicEvent::SessionStarted,
    DynamicEvent::TurnStarted,
    DynamicEvent::StepStarted,
];
/// Instructions and skills are restricted to session/turn boundaries.
pub const ALLOWED_DYNAMIC_INSTRUCTION_EVENTS: [DynamicEvent; 2] =
    [DynamicEvent::SessionStarted, DynamicEvent::TurnStarted];
pub const ALLOWED_DYNAMIC_SKILL_EVENTS: [DynamicEvent; 2] =
    [DynamicEvent::SessionStarted, DynamicEvent::TurnStarted];
pub const ALLOWED_DYNAMIC_CONNECTION_EVENTS: [DynamicEvent; 2] =
    [DynamicEvent::SessionStarted, DynamicEvent::TurnStarted];
pub const ALLOWED_DYNAMIC_SUBAGENT_EVENTS: [DynamicEvent; 2] =
    [DynamicEvent::SessionStarted, DynamicEvent::TurnStarted];

/// Marker discriminator for a dynamic export (`eve:dynamic`).
pub const DYNAMIC_SENTINEL_KIND: &str = "eve:dynamic";

/// Effective model for a resolver, or `None` before dynamic model selection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolveModelRef {
    pub id: String,
}

/// Channel metadata for the request that triggered a resolve.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResolveChannelInfo {
    pub kind: Option<String>,
    pub continuation_token: Option<String>,
    pub metadata: Option<serde_json::Map<String, JsonValue>>,
}

/// Read-only session identity for a resolver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolveSessionInfo {
    pub id: String,
    pub auth: SessionAuth,
}

/// Context passed to a dynamic resolver's event handler.
#[derive(Clone, Debug)]
pub struct DynamicResolveContext {
    pub abort: Option<CancelToken>,
    pub model: Option<ResolveModelRef>,
    pub session: ResolveSessionInfo,
    pub channel: ResolveChannelInfo,
    pub conversation: Option<ConversationContext>,
    /// Conversation history visible at this resolve point, oldest first.
    pub messages: Vec<ModelMessage>,
}

/// One resolver: receives the triggering stream event (as JSON) and the resolve context.
pub type DynamicResolver<R> = Arc<
    dyn Fn(JsonValue, DynamicResolveContext) -> BoxFuture<'static, Result<R, BoxError>>
        + Send
        + Sync,
>;

/// A `defineDynamic({ events })` export. The slot directory decides what `R` is.
#[derive(Clone)]
pub struct DynamicDefinition<R> {
    pub events: BTreeMap<DynamicEvent, DynamicResolver<R>>,
    pub definition_key: crate::DefinitionKey,
    /// Marker set by framework-derived resolvers whose callback restoration must succeed
    /// (`markDynamicCallbackRebind`).
    pub rebind_missing_callbacks: bool,
}

impl<R> DynamicDefinition<R> {
    pub fn new(events: BTreeMap<DynamicEvent, DynamicResolver<R>>) -> Self {
        let names: Vec<&str> = events.keys().map(|e| e.as_str()).collect();
        let definition_key = crate::DefinitionKey::dynamic("dynamic", &names);
        Self {
            events,
            definition_key,
            rebind_missing_callbacks: false,
        }
    }

    /// Requires successful callback restoration for a framework-derived resolver.
    pub fn with_callback_rebind(mut self) -> Self {
        self.rebind_missing_callbacks = true;
        self
    }

    pub fn with_key_prefix(mut self, prefix: &str) -> Self {
        let names: Vec<&str> = self.events.keys().map(|e| e.as_str()).collect();
        self.definition_key = crate::DefinitionKey::dynamic(prefix, &names);
        self
    }

    /// Event names in stable (declaration) order, as the compiled manifest records them.
    pub fn event_names(&self) -> Vec<&'static str> {
        self.events.keys().map(|e| e.as_str()).collect()
    }

    pub fn handler(&self, event: DynamicEvent) -> Option<&DynamicResolver<R>> {
        self.events.get(&event)
    }

    /// Ensures every declared event is allowed for the slot this definition was authored in.
    pub fn validate_events(&self, allowed: &[DynamicEvent], slot: &str) -> Result<(), String> {
        for event in self.events.keys() {
            if !allowed.contains(event) {
                return Err(format!(
                    "dynamic {slot} resolvers do not support the \"{}\" event",
                    event.as_str()
                ));
            }
        }
        Ok(())
    }
}

impl<R> std::fmt::Debug for DynamicDefinition<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicDefinition")
            .field("events", &self.event_names())
            .finish()
    }
}
