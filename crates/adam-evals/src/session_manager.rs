//! Owns every session one eval creates (`evals/session-manager.ts`).

use std::sync::{Arc, Mutex, Weak};

use adam_client::Client;
use adam_client::session::ClientSession;
use adam_client::types::{CreateSessionOptions, SendTurnOptions};
use adam_protocol::user_content::UserContent;

use crate::abort::EvalSignal;
use crate::assertions::collector::AssertionCollector;
use crate::session::{
    EvalLiveTurn, EvalSession, EvalSessionInput, EvalSessionStartedEvent, EvalTurn,
};
use crate::session_cleanup::cleanup_eval_sessions;
use crate::types::{EvalAbort, EvalSessionResult};

type OnSessionStart = Arc<dyn Fn(EvalSessionStartedEvent) + Send + Sync>;

#[derive(Default)]
struct ManagerState {
    sessions: Vec<EvalSession>,
    last_turn_session: Option<usize>,
}

/// Creates, registers and tracks the sessions one eval drives.
#[derive(Clone)]
pub struct EvalSessionManager {
    inner: Arc<ManagerInner>,
}

struct ManagerInner {
    client: Arc<Client>,
    signal: EvalSignal,
    collector: Arc<AssertionCollector>,
    on_session_start: Option<OnSessionStart>,
    state: Mutex<ManagerState>,
}

/// Construction input for [`EvalSessionManager`].
pub struct EvalSessionManagerInput {
    pub client: Arc<Client>,
    pub collector: Option<Arc<AssertionCollector>>,
    pub on_session_start: Option<OnSessionStart>,
    pub signal: EvalSignal,
}

impl EvalSessionManager {
    pub fn new(input: EvalSessionManagerInput) -> Self {
        Self {
            inner: Arc::new(ManagerInner {
                client: input.client,
                signal: input.signal,
                collector: input.collector.unwrap_or_default(),
                on_session_start: input.on_session_start,
                state: Mutex::new(ManagerState::default()),
            }),
        }
    }

    pub fn collector(&self) -> &Arc<AssertionCollector> {
        &self.inner.collector
    }

    fn state(&self) -> std::sync::MutexGuard<'_, ManagerState> {
        self.inner.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Creates a new session without starting a turn or reading events.
    pub async fn session(&self, options: CreateSessionOptions) -> Result<EvalSession, EvalAbort> {
        let mut options = options;
        if options.signal.is_none() {
            options.signal = self.inner.signal.cancel_signal();
        }
        let session = self.inner.client.sessions.prewarm(options).await?;
        Ok(self.register(session))
    }

    /// Creates a new session with its first message and waits for the turn to settle.
    pub async fn send(
        &self,
        message: UserContent,
        options: SendTurnOptions,
    ) -> Result<EvalTurn, EvalAbort> {
        let mut options = options;
        if options.turn_policy.is_none() {
            options.turn_policy = Some(adam_client::types::TurnPolicy::Queue);
        }
        if options.signal.is_none() {
            options.signal = self.inner.signal.cancel_signal();
        }
        let created = self
            .inner
            .client
            .sessions
            .create(message.clone(), options)
            .await?;
        let driver = self.register(created.session);
        driver
            .consume(created.response.events(), Some(message))
            .result()
            .await
    }

    /// Attaches to a pre-existing session and consumes one turn boundary.
    pub async fn attach_session(
        &self,
        session_id: &str,
        start_index: Option<i64>,
    ) -> Result<EvalSession, EvalAbort> {
        let session = self.create_attached_session(session_id, start_index)?;
        session.read_turn(start_index).await?;
        Ok(session)
    }

    /// Observes one in-progress turn from a session created outside the eval.
    pub fn watch_turn(
        &self,
        session_id: &str,
        start_index: Option<i64>,
    ) -> Result<EvalLiveTurn, EvalAbort> {
        self.create_attached_session(session_id, start_index)?
            .watch_turn(start_index)
    }

    /// Every registered session's captured events and facts.
    pub fn snapshots(&self) -> Vec<EvalSessionResult> {
        self.state()
            .sessions
            .iter()
            .map(EvalSession::snapshot)
            .collect()
    }

    /// The session that recorded the most recent turn.
    pub fn last_turn_session(&self) -> Option<EvalSession> {
        let state = self.state();
        state
            .last_turn_session
            .and_then(|index| state.sessions.get(index).cloned())
    }

    /// Whether the eval has created any session yet.
    pub fn has_activity(&self) -> bool {
        !self.state().sessions.is_empty()
    }

    /// Settles each distinct eval-owned session once. Used by the timeout path.
    pub async fn cleanup(&self, signal: &EvalSignal) -> Vec<Result<(), String>> {
        let sessions = self.state().sessions.clone();
        cleanup_eval_sessions(&sessions, signal).await
    }

    fn register(&self, session: ClientSession) -> EvalSession {
        let mut state = self.state();
        let index = state.sessions.len();
        let primary = index == 0;
        // The callback records an index and holds the manager weakly. Both matter: an owned
        // session would make the manager's own `sessions` list cyclic, and an owned manager
        // would keep every `Arc` the run threads through it — including the reporter queue's
        // sender — alive after the eval finished, so the run would never settle. eve gets both
        // for free from the JS collector.
        let inner: Weak<ManagerInner> = Arc::downgrade(&self.inner);
        let driver = EvalSession::new(EvalSessionInput {
            collector: Arc::clone(&self.inner.collector),
            on_session_start: self.inner.on_session_start.clone(),
            primary,
            session,
            on_turn: Arc::new(move || {
                if let Some(inner) = inner.upgrade() {
                    inner
                        .state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .last_turn_session = Some(index);
                }
            }),
            signal: self.inner.signal.clone(),
        });
        state.sessions.push(driver.clone());
        driver
    }

    fn create_attached_session(
        &self,
        session_id: &str,
        start_index: Option<i64>,
    ) -> Result<EvalSession, EvalAbort> {
        let session = self
            .inner
            .client
            .sessions
            .attach(session_id, Some(start_index.unwrap_or(0)))?;
        Ok(self.register(session))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conformance::testing::*;
    use crate::testing::{scripted_client, scripted_turn_transport};
    use adam_client::transport::ScriptedTransport;

    fn manager(client: Client) -> EvalSessionManager {
        EvalSessionManager::new(EvalSessionManagerInput {
            client: Arc::new(client),
            collector: None,
            on_session_start: None,
            signal: EvalSignal::never(),
        })
    }

    #[tokio::test]
    async fn the_first_registered_session_is_primary() {
        let manager = manager(scripted_client(Arc::new(ScriptedTransport::empty())));
        let first = manager.create_attached_session("a", None).unwrap();
        let second = manager.create_attached_session("b", None).unwrap();
        assert!(first.primary());
        assert!(!second.primary());
        assert!(manager.has_activity());
    }

    #[tokio::test]
    async fn send_creates_a_session_and_settles_its_turn() {
        let transport = scripted_turn_transport(
            "session-1",
            vec![
                session_started(),
                turn_started(0),
                message_received("hi"),
                message_completed("hello"),
                turn_completed(0),
                session_waiting(),
            ],
        );
        let manager = manager(scripted_client(transport));
        let turn = manager
            .send(
                UserContent::Text("hi".into()),
                adam_client::types::SendTurnOptions::default(),
            )
            .await
            .expect("turn settles");
        assert_eq!(turn.message.as_deref(), Some("hello"));
        // A turn that completed and left the session idle is completed, not waiting on input.
        assert_eq!(turn.status, crate::types::EvalOutcome::Completed);
        assert_eq!(manager.snapshots().len(), 1);
        assert!(manager.snapshots()[0].primary);
        assert_eq!(
            manager.last_turn_session().map(|s| s.session_id()),
            Some("session-1".to_string())
        );
    }

    #[tokio::test]
    async fn snapshots_derive_each_session_s_facts() {
        let transport = scripted_turn_transport(
            "session-1",
            vec![
                turn_started(0),
                actions_requested_tool("c1", "get_weather", serde_json::json!({})),
                action_result_tool("c1", "get_weather", serde_json::json!({ "c": 1 })),
                turn_completed(0),
                session_waiting(),
            ],
        );
        let manager = manager(scripted_client(transport));
        manager
            .send(
                UserContent::Text("hi".into()),
                adam_client::types::SendTurnOptions::default(),
            )
            .await
            .expect("turn settles");
        let snapshots = manager.snapshots();
        assert_eq!(snapshots[0].derived.tool_call_count, 1);
        assert_eq!(snapshots[0].session_id.as_deref(), Some("session-1"));
    }

    #[tokio::test]
    async fn no_sessions_means_no_activity_and_no_last_turn() {
        let manager = manager(scripted_client(Arc::new(ScriptedTransport::empty())));
        assert!(!manager.has_activity());
        assert!(manager.last_turn_session().is_none());
        assert!(manager.snapshots().is_empty());
    }
}
