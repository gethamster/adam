//! The runner-owned state eve's `EveTUIRunner` keeps beside its session: the subagent pump
//! (`#subagentPump`), the connection-authorization lifecycle (`#connectionAuthRuns`,
//! `#pendingConnectionAuths`, `#handleConnectionAuthRequired`,
//! `#enterPendingConnectionAuthorization`, `#handleConnectionAuthCompleted`,
//! `#emitConnectionAuthUpdate`), and the registry-setup queue (`#pendingRegistrySetups`,
//! `#activeRegistrySetup`, `#queueRegistrySetup`).
//!
//! [`SessionHooks`] is the [`StreamObserver`] the runner installs on its [`TurnSource`]: every
//! turn's translator (a prompted turn, a resumed one, a followed callback turn, or an idle wake
//! turn) reports `subagent.*`, `authorization.*` and registry handoffs here, and the runner loop
//! reads back what it needs to decide the next step — whether a turn parked on a framework-owned
//! OAuth callback, and whether a tool result queued a registry setup.
//!
//! [`TurnSource`]: crate::runner::TurnSource

use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Weak};

use adam_protocol::message::{AuthorizationCompletedData, AuthorizationRequiredData};
use parking_lot::Mutex;

use crate::client_turns::{StreamObserver, format_action_result_error, registry_handoff_address};
use crate::env::Sleeper;
use crate::runner::{
    AgentTUIRenderer, ConnectionAuthChallenge, ConnectionAuthState, ConnectionAuthUpdate,
    TurnBoundaryEvent,
};
use crate::subagent_pump::{ChildStreamSource, SubagentPump, SubagentPumpOptions};

/// eve's `ConnectionAuthRun`: enough context to re-render a connection's section idempotently
/// from any single event.
#[derive(Clone, Debug)]
struct ConnectionAuthRun {
    name: String,
    description: String,
    state: ConnectionAuthState,
    challenge: Option<ConnectionAuthChallenge>,
    webhook_url: Option<String>,
    reason: Option<String>,
}

#[derive(Default)]
struct HooksState {
    /// name → run, in first-seen order (eve's insertion-ordered `Map`). Persists across turns:
    /// a turn that suspends on a webhook callback resumes in a later turn, so `required` fires
    /// in turn N and `completed` may not arrive until turn N+1.
    connection_auth_runs: Vec<ConnectionAuthRun>,
    /// Connections parked on the framework-owned OAuth callback; drives the renderer's
    /// bottom-bar hint.
    pending_connection_auths: BTreeSet<String>,
    /// Registry setups queued by tool results on root or child streams.
    pending_registry_setups: VecDeque<String>,
    active_registry_setup: Option<String>,
    /// True only while the idle prompt owns terminal input.
    reading_prompt: bool,
}

/// The runner-side session state (see the module docs).
pub struct SessionHooks {
    renderer: Arc<dyn AgentTUIRenderer>,
    pump: Arc<SubagentPump>,
    /// Registry handoffs open `/add` only in local sessions (eve gates them on `appRoot`).
    registry_enabled: bool,
    state: Mutex<HooksState>,
}

impl std::fmt::Debug for SessionHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionHooks")
            .field("registry_enabled", &self.registry_enabled)
            .finish_non_exhaustive()
    }
}

impl SessionHooks {
    /// Hooks painting through `renderer`. `child_streams` lets the pump follow child sessions
    /// (eve's optional `client`); `registry_enabled` turns tool-result registry handoffs into
    /// queued `/add` flows.
    #[must_use]
    pub fn new(
        renderer: Arc<dyn AgentTUIRenderer>,
        child_streams: Option<Arc<dyn ChildStreamSource>>,
        sleeper: Arc<dyn Sleeper>,
        registry_enabled: bool,
    ) -> Arc<Self> {
        Arc::new_cyclic(|hooks: &Weak<Self>| {
            let on_tool_completed = registry_enabled.then(|| {
                let hooks = hooks.clone();
                Arc::new(
                    move |subagent_name: String, tool_name: String, output: serde_json::Value| {
                        if let Some(address) = registry_handoff_address(
                            Some(&subagent_name),
                            Some(&tool_name),
                            &output,
                        ) && let Some(hooks) = hooks.upgrade()
                        {
                            hooks.queue_registry_setup(&address);
                        }
                        Box::pin(async {}) as crate::subagent_pump::BoxFuture<'static, ()>
                    },
                )
                    as Arc<
                        dyn Fn(
                                String,
                                String,
                                serde_json::Value,
                            )
                                -> crate::subagent_pump::BoxFuture<'static, ()>
                            + Send
                            + Sync,
                    >
            });
            let pump = SubagentPump::new(SubagentPumpOptions {
                source: child_streams,
                view: renderer.subagent_view(),
                format_action_result_error: Arc::new(format_action_result_error),
                on_tool_completed,
                sleeper,
            });
            Self {
                renderer,
                pump,
                registry_enabled,
                state: Mutex::new(HooksState::default()),
            }
        })
    }

    /// The subagent pump (eve's `#subagentPump`).
    #[must_use]
    pub fn pump(&self) -> &Arc<SubagentPump> {
        &self.pump
    }

    /// eve's `#queueRegistrySetup`: queues each distinct address once, and suspends an idle
    /// prompt so the runner loop can open the setup flow.
    pub fn queue_registry_setup(&self, address: &str) {
        let suspend = {
            let mut state = self.state.lock();
            if state.active_registry_setup.as_deref() == Some(address)
                || state
                    .pending_registry_setups
                    .iter()
                    .any(|queued| queued == address)
            {
                return;
            }
            state.pending_registry_setups.push_back(address.to_string());
            state.reading_prompt
        };
        if suspend {
            self.renderer.suspend_prompt_for_input();
        }
    }

    /// Takes the next queued registry setup, marking it active until
    /// [`SessionHooks::finish_registry_setup`].
    pub fn take_registry_setup(&self) -> Option<String> {
        let mut state = self.state.lock();
        let address = state.pending_registry_setups.pop_front()?;
        state.active_registry_setup = Some(address.clone());
        Some(address)
    }

    /// Clears the active registry setup.
    pub fn finish_registry_setup(&self) {
        self.state.lock().active_registry_setup = None;
    }

    /// Whether a registry setup is waiting to open.
    #[must_use]
    pub fn has_pending_registry_setups(&self) -> bool {
        !self.state.lock().pending_registry_setups.is_empty()
    }

    /// Records whether the idle prompt currently owns input (eve's `#readingPrompt`).
    pub fn set_reading_prompt(&self, reading: bool) {
        self.state.lock().reading_prompt = reading;
    }

    /// eve's `#enterPendingConnectionAuthorization`: once the turn has reached its
    /// `session.waiting` boundary, every `required` challenge with a `webhookUrl` (the
    /// runtime's proof that a later callback turn can complete it) is parked as `pending`.
    /// Returns whether any connection is parked, i.e. whether the runner should keep following
    /// the session for the callback turn.
    pub fn enter_pending_connection_authorization(
        &self,
        boundary: Option<TurnBoundaryEvent>,
    ) -> bool {
        if boundary != Some(TurnBoundaryEvent::SessionWaiting) {
            return false;
        }
        let (updates, count, parked) = {
            let mut state = self.state.lock();
            let mut updates = Vec::new();
            let mut newly_parked = Vec::new();
            for run in &mut state.connection_auth_runs {
                if run.state != ConnectionAuthState::Required || run.webhook_url.is_none() {
                    continue;
                }
                run.state = ConnectionAuthState::Pending;
                newly_parked.push(run.name.clone());
                updates.push(update_of(run));
            }
            let added = !newly_parked.is_empty();
            state.pending_connection_auths.extend(newly_parked);
            let count = state.pending_connection_auths.len();
            (updates, added.then_some(count), count > 0)
        };
        for update in updates {
            self.renderer.upsert_connection_auth(update);
        }
        if let Some(count) = count {
            self.renderer.set_connection_auth_pending_count(count);
        }
        parked
    }

    /// eve's `#startNewSession` (the runner-state half): in-flight child streams are aborted
    /// and the authorization lifecycle forgotten.
    pub fn start_new_session(&self) {
        self.pump.abort_all();
        {
            let mut state = self.state.lock();
            state.connection_auth_runs.clear();
            state.pending_connection_auths.clear();
        }
        self.renderer.set_connection_auth_pending_count(0);
    }

    /// Stops every child-stream pump (the runner's shutdown).
    pub fn shutdown(&self) {
        self.pump.abort_all();
    }
}

fn update_of(run: &ConnectionAuthRun) -> ConnectionAuthUpdate {
    ConnectionAuthUpdate {
        name: run.name.clone(),
        description: run.description.clone(),
        state: run.state,
        challenge: run.challenge.clone(),
        reason: run.reason.clone(),
    }
}

fn challenge_of(
    challenge: &adam_protocol::connection::ConnectionAuthorizationChallenge,
) -> ConnectionAuthChallenge {
    ConnectionAuthChallenge {
        url: challenge.url.clone(),
        user_code: challenge.user_code.clone(),
        expires_at: challenge.expires_at.clone(),
        instructions: challenge.instructions.clone(),
    }
}

impl StreamObserver for SessionHooks {
    fn task_result(&self, result: &adam_protocol::ActionResultData) {
        self.pump.task_result(result);
    }

    fn subagent_called(&self, called: &adam_protocol::message::SubagentCalledData) {
        self.pump.begin(called);
    }

    fn subagent_backgrounded(&self, call_id: &str) {
        self.pump.background(call_id);
    }

    fn subagent_completed(&self, call_id: &str) {
        self.pump.settle(call_id);
    }

    fn turn_cancelled(&self, turn_id: &str) {
        self.pump.settle_cancelled_turn(turn_id);
    }

    /// eve's `#handleConnectionAuthRequired`.
    fn connection_auth_required(&self, data: &AuthorizationRequiredData) {
        let run = ConnectionAuthRun {
            name: data.name.clone(),
            description: data.description.clone(),
            state: ConnectionAuthState::Required,
            challenge: data.authorization.as_ref().map(challenge_of),
            webhook_url: data.webhook_url.clone(),
            reason: None,
        };
        let update = update_of(&run);
        {
            let mut state = self.state.lock();
            match state
                .connection_auth_runs
                .iter_mut()
                .find(|existing| existing.name == run.name)
            {
                Some(existing) => *existing = run,
                None => state.connection_auth_runs.push(run),
            }
        }
        self.renderer.upsert_connection_auth(update);
    }

    /// eve's `#handleConnectionAuthCompleted`.
    fn connection_auth_completed(&self, data: &AuthorizationCompletedData) {
        let (update, count) = {
            let mut state = self.state.lock();
            let index = match state
                .connection_auth_runs
                .iter()
                .position(|existing| existing.name == data.name)
            {
                Some(index) => index,
                None => {
                    state.connection_auth_runs.push(ConnectionAuthRun {
                        name: data.name.clone(),
                        description: String::new(),
                        state: ConnectionAuthState::Settled(data.outcome),
                        challenge: None,
                        webhook_url: None,
                        reason: None,
                    });
                    state.connection_auth_runs.len() - 1
                }
            };
            let run = &mut state.connection_auth_runs[index];
            run.state = ConnectionAuthState::Settled(data.outcome);
            if let Some(reason) = &data.reason {
                run.reason = Some(reason.clone());
            }
            let update = update_of(run);
            state.pending_connection_auths.remove(&data.name);
            (update, state.pending_connection_auths.len())
        };
        self.renderer.upsert_connection_auth(update);
        self.renderer.set_connection_auth_pending_count(count);
    }

    fn registry_handoff(&self, address: &str) {
        if self.registry_enabled {
            self.queue_registry_setup(address);
        }
    }
}
