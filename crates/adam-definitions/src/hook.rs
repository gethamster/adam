//! Authored stream event hooks (`public/definitions/hook.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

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
    cancellation: Arc<AtomicU8>,
}

const INELIGIBLE: u8 = 0;
const OPEN: u8 = 1;
const REQUESTED: u8 = 2;
const CLOSED: u8 = 3;

/// A cancellation request outside its eligible handler lifetime.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum HookCancelError {
    /// This publication does not own a cancellable active turn.
    #[error("this hook publication cannot cancel an active turn")]
    Ineligible,
    /// The handler has already returned or been abandoned.
    #[error("this hook handler has already settled")]
    Closed,
}

impl HookContext {
    /// Creates an explicitly noncancellable context for a standalone handler invocation.
    pub fn new(
        session: Arc<dyn SessionContext>,
        agent: HookAgentInfo,
        channel: HookChannelInfo,
    ) -> Self {
        Self {
            session,
            agent,
            channel,
            cancellation: Arc::new(AtomicU8::new(INELIGIBLE)),
        }
    }

    /// Creates one runtime handler context and its separate completion authority.
    #[doc(hidden)]
    pub fn for_handler(
        session: Arc<dyn SessionContext>,
        agent: HookAgentInfo,
        channel: HookChannelInfo,
        can_cancel_turn: bool,
    ) -> (Self, HookCancellation) {
        let cancellation = Arc::new(AtomicU8::new(if can_cancel_turn {
            OPEN
        } else {
            INELIGIBLE
        }));
        let completion = HookCancellation {
            state: Arc::clone(&cancellation),
        };
        (
            Self {
                session,
                agent,
                channel,
                cancellation,
            },
            completion,
        )
    }

    /// Requests controlled cancellation after this handler succeeds and subscribers finish.
    ///
    /// Repeated requests during the same handler are idempotent. A request does not directly
    /// interrupt the turn or undo earlier hook effects.
    ///
    /// # Errors
    /// Returns an error for an ineligible publication or a handler that has already settled.
    pub fn cancel(&self) -> Result<(), HookCancelError> {
        match self.cancellation.compare_exchange(
            OPEN,
            REQUESTED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) | Err(REQUESTED) => Ok(()),
            Err(INELIGIBLE) => Err(HookCancelError::Ineligible),
            Err(_) => Err(HookCancelError::Closed),
        }
    }
}

/// Runtime completion authority for one handler's cancellation request.
///
/// Dropping this authority closes the request lifetime without applying a request.
#[doc(hidden)]
pub struct HookCancellation {
    state: Arc<AtomicU8>,
}

impl HookCancellation {
    /// Closes the handler lifetime and returns its request only after successful completion.
    pub fn finish(self, successful: bool) -> bool {
        self.state.swap(CLOSED, Ordering::AcqRel) == REQUESTED && successful
    }
}

impl Drop for HookCancellation {
    fn drop(&mut self) {
        self.state.store(CLOSED, Ordering::Release);
    }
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
