//! `use_agent`: the Leptos hook, matching the react/vue/svelte `useEveAgent` binding surface
//! one-to-one (`react/use-eve-agent.ts`, `vue/use-eve-agent.ts`, `svelte/use-eve-agent.ts`).
//!
//! It is a thin `RwSignal` wrapper around [`crate::agent_bridge::AgentBridge`]: the bridge's
//! `subscribe`/`snapshot` pair is exactly what `useSyncExternalStore` (react), a Vue
//! `shallowRef` + `onMounted`/`onUnmounted` subscribe, and a Svelte custom store each wrap
//! around the same framework-agnostic `EveAgentStore` — here that role is played by a Leptos
//! `RwSignal<BridgeSnapshot>`, kept in sync by a subscriber that re-reads the snapshot on every
//! store notification. `send`/`respond` are async (mirroring the hooks' Promise-returning
//! commands); `cancel`/`clear`/`compact`/`end`/`reset` are also exposed async so a caller can `.await` and react to
//! failure the way eve's own chat template does for `agent.cancel()`.
//!
//! Scope note (inherited from [`crate::agent_bridge`]): `prewarm`/`resume` are not implemented.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use adam_client::Client;
use adam_client::agent_host::resolve_eve_agent_host;
use adam_client::eve_agent_store::{EveAgentStoreSnapshot, EveAgentStoreStatus, StoreError};
use adam_client::message_reducer_types::EveMessageData;
use adam_client::types::{
    ClientOptions, ClientSessionState, HeadersValue, RespondTurnOptions, SendTurnOptions,
};
use adam_protocol::command_results::{
    CancelTurnResult, ResetSessionResult, SessionMaintenanceResult,
};
use adam_protocol::input::InputResponse;
use adam_protocol::message::StreamEvent;
use adam_protocol::user_content::UserContent;
use leptos::prelude::*;

use crate::agent_bridge::{AgentBridge, AgentBridgeError, AgentBridgeOptions};

/// Configuration for [`use_agent`] — the hook's session-shaping options, read once when the
/// store is created (remount/re-navigate to change them, matching every framework binding's own
/// documented behavior).
#[derive(Clone)]
pub struct UseAgentOptions {
    /// Named agent mounted by a framework integration (`/eve/<name>/v1/...`). Do not combine
    /// with `host`.
    pub agent: Option<String>,
    /// Base URL for eve client requests. Defaults to same-origin `/eve/v1/...` routes. Do not
    /// combine with `agent`.
    pub host: Option<String>,
    /// Optional custom request headers for anonymous integrations.
    pub headers: Option<HeadersValue>,
    /// Enables same-origin browser session checks and CSRF for this instance.
    pub browser_auth: Option<(String, crate::browser_auth::AuthObserver)>,
    /// Receives a request identity only after its server acceptance receipt was verified.
    pub command_accepted: Option<crate::browser_auth::CommandObserver>,
    pub initial_session: Option<ClientSessionState>,
    pub initial_events: Vec<StreamEvent>,
    /// Project submitted user messages before eve confirms them. Defaults to `true`.
    pub optimistic: bool,
}

impl Default for UseAgentOptions {
    fn default() -> Self {
        Self {
            agent: None,
            host: None,
            headers: None,
            browser_auth: None,
            command_accepted: None,
            initial_session: None,
            initial_events: Vec::new(),
            optimistic: true,
        }
    }
}

/// Snapshot plus commands, mirroring `UseEveAgentHelpers<TData>`.
#[derive(Clone, Copy)]
pub struct UseAgentHelpers {
    snapshot: RwSignal<EveAgentStoreSnapshot<EveMessageData>>,
    bridge: StoredValue<Arc<AgentBridge>>,
}

fn placeholder_snapshot(
    session: Option<ClientSessionState>,
) -> EveAgentStoreSnapshot<EveMessageData> {
    EveAgentStoreSnapshot {
        work: adam_client::session_utils::CurrentWork::default(),
        data: EveMessageData::default(),
        error: None,
        events: Vec::new(),
        session,
        status: EveAgentStoreStatus::Ready,
    }
}

/// Creates (or attaches) an eve session and drives it from a Leptos component tree. Returns the
/// current snapshot (readable through [`UseAgentHelpers`]'s accessors, which are ordinary
/// reactive reads and so work directly inside a `view!` block) plus the `send`/`respond`/
/// `cancel`/`clear`/`compact`/`end`/`reset` commands.
///
/// Like `useEveAgent`, call this once per component instance (typically at the top of the
/// component function); the returned handle is `Copy` and can be passed into child components
/// or event-handler closures freely.
pub fn use_agent(options: UseAgentOptions) -> Result<UseAgentHelpers, AgentBridgeError> {
    let host = resolve_eve_agent_host(options.agent.as_deref(), options.host.as_deref())
        .unwrap_or_default();
    let mut client_options = ClientOptions::new(host);
    client_options.headers = options.headers;
    let client = if let Some((subject, observer)) = options.browser_auth {
        // Authenticated browser traffic always uses the current origin, even if a host was supplied.
        client_options.host.clear();
        Client::with_transport(
            client_options,
            Arc::new(
                crate::browser_auth::BrowserTransport::new(
                    Arc::new(adam_client::transport::GlooTransport),
                    observer,
                    subject,
                )
                .with_command_observer(options.command_accepted),
            ),
            Arc::new(adam_client::clock::GlooSleeper),
        )
    } else {
        Client::new_wasm(client_options)
    };
    let bridge = Arc::new(AgentBridge::new(
        &client,
        AgentBridgeOptions {
            initial_session: options.initial_session.clone(),
            initial_events: options.initial_events,
            optimistic: options.optimistic,
        },
    )?);

    let snapshot = RwSignal::new(placeholder_snapshot(options.initial_session.clone()));
    let stored_bridge = StoredValue::new(bridge.clone());
    let subscription = Arc::new(AtomicU64::new(0));
    let cleanup_subscription = subscription.clone();
    let cleanup_bridge = bridge.clone();
    on_cleanup(move || {
        wasm_bindgen_futures::spawn_local(async move {
            cleanup_bridge
                .unsubscribe(cleanup_subscription.load(Ordering::Relaxed))
                .await;
            cleanup_bridge.reset().await;
        });
    });

    // The bridge's own initial snapshot (folding `initial_events`, if any) is only available
    // through `AgentBridge`'s async surface; until this first microtask
    // runs, `snapshot` holds the cheap synchronous placeholder above. On wasm32's single-threaded
    // executor this settles before the first paint in practice.
    let resume_initial = options.initial_session.is_some();
    wasm_bindgen_futures::spawn_local({
        let bridge = bridge.clone();
        async move {
            if snapshot.is_disposed() {
                return;
            }
            snapshot.set(bridge.snapshot().await);
            let notify_bridge = bridge.clone();
            let id = bridge
                .subscribe(move || {
                    let notify_bridge = notify_bridge.clone();
                    wasm_bindgen_futures::spawn_local(async move {
                        let next = notify_bridge.snapshot().await;
                        if !snapshot.is_disposed() {
                            snapshot.set(next);
                        }
                    });
                })
                .await;
            subscription.store(id, Ordering::Relaxed);
            if snapshot.is_disposed() {
                bridge.unsubscribe(id).await;
                bridge.reset().await;
            } else if resume_initial {
                let _ = bridge.resume().await;
            }
        }
    });

    Ok(UseAgentHelpers {
        snapshot,
        bridge: stored_bridge,
    })
}

impl UseAgentHelpers {
    /// Reads command outcome directly; the reactive snapshot may settle on a later microtask.
    pub async fn command_snapshot(&self) -> crate::agent_bridge::BridgeSnapshot {
        self.bridge.get_value().snapshot().await
    }
    /// The reducer-projected UI message tree (`snapshot.data` in every framework binding).
    pub fn data(&self) -> EveMessageData {
        self.snapshot.get().data
    }

    /// Current typed server work, independent of transport readiness or optimistic messages.
    pub fn work(&self) -> adam_client::session_utils::CurrentWork {
        self.snapshot.get().work
    }

    pub fn status(&self) -> EveAgentStoreStatus {
        self.snapshot.get().status
    }

    pub fn error(&self) -> Option<String> {
        self.snapshot.get().error
    }

    /// The authoritative eve stream (unlike `data`, this never includes optimistic events).
    pub fn events(&self) -> Vec<StreamEvent> {
        self.snapshot.get().events
    }

    pub fn session(&self) -> Option<ClientSessionState> {
        self.snapshot.get().session
    }

    /// Reactive read of the whole snapshot, for callers that want to derive their own signal
    /// from more than one field at once (e.g. `Memo::new(move || helpers.snapshot().status)`).
    pub fn snapshot(&self) -> EveAgentStoreSnapshot<EveMessageData> {
        self.snapshot.get()
    }

    /// Sends a message, creating a session first if none is attached yet. While a turn is
    /// active, pass `options.turn_policy = Some(TurnPolicy::Steer)` to guide it instead of
    /// rejecting (`StoreError::TurnInProgress`).
    pub async fn send(
        &self,
        message: UserContent,
        options: SendTurnOptions,
    ) -> Result<(), StoreError> {
        self.bridge.get_value().send(message, options).await
    }

    /// Answers pending HITL input requests. Rejects with `StoreError::TurnInProgress` while a
    /// turn is already active (only a message can steer one).
    pub async fn respond(
        &self,
        responses: Vec<InputResponse>,
        options: RespondTurnOptions,
    ) -> Result<(), StoreError> {
        self.bridge.get_value().respond(responses, options).await
    }

    /// Requests durable cancellation of the active turn while continuing to receive its events.
    pub async fn cancel(&self) -> Result<CancelTurnResult, StoreError> {
        self.bridge.get_value().cancel().await
    }

    /// Queues a context clear on the current or in-flight created session.
    pub async fn clear(&self) -> Result<SessionMaintenanceResult, StoreError> {
        self.bridge.get_value().clear().await
    }

    /// Queues context compaction without sending model input.
    pub async fn compact(&self) -> Result<SessionMaintenanceResult, StoreError> {
        self.bridge.get_value().compact().await
    }

    /// Ends the exact remote session while retaining its terminal stream output.
    pub async fn end(&self) -> Result<ResetSessionResult, StoreError> {
        self.bridge.get_value().end().await
    }

    /// Resets the session: detaches any local stream and clears events and projected data.
    pub async fn reset(&self) {
        self.bridge.get_value().reset().await;
    }
}
