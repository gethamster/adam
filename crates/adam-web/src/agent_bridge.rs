//! Target-agnostic glue between [`adam_client::eve_agent_store::AgentStore`] and a plain,
//! change-notified snapshot — the part of the `use_agent` hook that has nothing to do with
//! Leptos signals or the DOM, and so is the part `cargo test -p adam-web` actually exercises
//! (`tests/agent_bridge.rs`). The wasm32-only `crate::use_agent` is a thin `RwSignal` wrapper
//! around this.
//!
//! Mirrors eve's `useEveAgent` (`react/use-eve-agent.ts`, `vue/use-eve-agent.ts`,
//! `svelte/use-eve-agent.ts`) one level down: those hooks each wrap the same framework-agnostic
//! `EveAgentStore` this bridges to `AgentStore`, adding only their own framework's reactivity
//! primitive on top (`useSyncExternalStore`, a Vue `shallowRef`, a Svelte store). This module is
//! adam's version of that shared, non-framework-specific layer.
//!
//! `initial_session` is passed through as the store-owned `initialSession` (eve's
//! `useEveAgent({ initialSession })`), not as an external session, so `reset()` starts a fresh
//! conversation exactly as eve's hooks do.

use std::sync::Arc;

use adam_client::client::Client;
use adam_client::eve_agent_store::{
    AgentStore, EveAgentStoreInit, EveAgentStoreSnapshot, StoreError,
};
use adam_client::message_reducer::default_message_reducer;
use adam_client::message_reducer_types::EveMessageData;
use adam_client::session::SessionError;
use adam_client::types::{ClientSessionState, RespondTurnOptions, SendTurnOptions};
use adam_protocol::command_results::{
    CancelTurnResult, ResetSessionResult, SessionMaintenanceResult,
};
use adam_protocol::input::InputResponse;
use adam_protocol::message::StreamEvent;
use adam_protocol::user_content::UserContent;

/// [`AgentBridge`]'s projected state: identical in shape to
/// [`adam_client::eve_agent_store::EveAgentStoreSnapshot`], fixed to the default
/// [`EveMessageData`] projection — `use_agent` does not (yet) expose a custom-reducer overload,
/// matching the react hook's un-parameterized `useEveAgent()` call form.
pub type BridgeSnapshot = EveAgentStoreSnapshot<EveMessageData>;
pub use adam_client::eve_agent_store::EveAgentStoreStatus as BridgeStatus;

/// Configuration for [`AgentBridge::new`] — the `use_agent` hook's session-shaping options
/// (`host`/`auth`/`headers` are already folded into the [`adam_client::SessionContext`] the caller passes in;
/// see [`Client::sessions`]'s `context()` accessor).
#[derive(Default)]
pub struct AgentBridgeOptions {
    /// Attaches to a known session ID instead of creating one on the first `send()`.
    pub initial_session: Option<ClientSessionState>,
    /// Ordered prefix of the session stream used to rehydrate projected state.
    pub initial_events: Vec<StreamEvent>,
    /// Project submitted user messages before the server confirms them. Defaults to `true`,
    /// matching eve's `optimistic` option default.
    pub optimistic: bool,
}

impl AgentBridgeOptions {
    pub fn new() -> Self {
        Self {
            optimistic: true,
            ..Self::default()
        }
    }
}

/// Error constructing the initial attached session for [`AgentBridge::new`].
#[derive(Debug, thiserror::Error)]
pub enum AgentBridgeError {
    #[error(transparent)]
    Session(#[from] SessionError),
}

/// Framework-agnostic eve agent session handle. Wraps one
/// [`adam_client::eve_agent_store::AgentStore<EveMessageData>`] with the same subscribe/snapshot
/// pair `use_agent` (and eve's own framework hooks) build their reactivity on top of.
pub struct AgentBridge {
    store: Arc<AgentStore<EveMessageData>>,
}

impl AgentBridge {
    /// Builds a bridge bound to `client` (its resolved host/auth/header/transport
    /// configuration — see [`Client::sessions`]).
    pub fn new(client: &Client, options: AgentBridgeOptions) -> Result<Self, AgentBridgeError> {
        if let Some(state) = &options.initial_session {
            // Validates the cursor exactly as eve's synchronous `client.sessions.attach(...)`
            // does (a non-empty session id), without performing I/O.
            client
                .sessions
                .attach(state.session_id.clone(), Some(state.stream_index))?;
        }
        let store = AgentStore::new(
            client.sessions.context(),
            default_message_reducer(),
            EveAgentStoreInit {
                initial_session: options.initial_session,
                initial_events: options.initial_events,
                optimistic: options.optimistic,
                ..EveAgentStoreInit::default()
            },
        );
        Ok(Self { store })
    }

    /// Registers a notification callback, called after every state change. Returns a
    /// subscription id for [`AgentBridge::unsubscribe`].
    pub async fn subscribe(&self, callback: impl Fn() + Send + Sync + 'static) -> u64 {
        self.store.subscribe(callback)
    }

    pub async fn unsubscribe(&self, id: u64) {
        self.store.unsubscribe(id);
    }

    /// Pulls the current, immutable projected state.
    pub async fn snapshot(&self) -> BridgeSnapshot {
        self.store.snapshot()
    }

    /// Sends a message, creating a session first if this bridge has none attached yet. While a
    /// turn is active, pass `options.turn_policy = Some(TurnPolicy::Steer)` to guide it instead
    /// of rejecting.
    pub async fn send(
        &self,
        message: UserContent,
        options: SendTurnOptions,
    ) -> Result<(), StoreError> {
        self.store.send(message, options).await
    }

    /// Answers pending HITL input requests. Rejects with [`StoreError::TurnInProgress`] if a
    /// turn is already in flight (matching eve: only a message can steer one).
    pub async fn respond(
        &self,
        responses: Vec<InputResponse>,
        options: RespondTurnOptions,
    ) -> Result<(), StoreError> {
        self.store.respond(responses, options).await
    }

    /// Requests durable cancellation of the active turn while continuing to receive its events.
    pub async fn cancel(&self) -> Result<CancelTurnResult, StoreError> {
        self.store.cancel().await
    }

    /// Queues a context clear on the session this bridge is creating or already owns.
    pub async fn clear(&self) -> Result<SessionMaintenanceResult, StoreError> {
        self.store.clear().await
    }

    /// Queues compaction without sending model input.
    pub async fn compact(&self) -> Result<SessionMaintenanceResult, StoreError> {
        self.store.compact().await
    }

    /// Ends the exact remote session while retaining its terminal stream output.
    pub async fn end(&self) -> Result<ResetSessionResult, StoreError> {
        self.store.end().await
    }

    /// Resets the session: detaches any local stream and clears events and projected data. The
    /// same [`AgentBridge`]/subscription stays valid — subscribers are notified once with the
    /// cleared snapshot, matching eve's `reset()` mutating its store in place.
    pub async fn reset(&self) {
        self.store.reset();
    }

    /// Creates the session before the first message (eve's `prewarm()`).
    pub async fn prewarm(&self) -> Result<(), StoreError> {
        self.store.prewarm().await
    }

    /// Replays the attached `initial_session` and follows a turn still in flight (eve's
    /// `resume()`).
    pub async fn resume(&self) -> Result<(), StoreError> {
        self.store.resume().await
    }
}
