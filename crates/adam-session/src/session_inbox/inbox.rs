//! One FIFO queue for the session lifetime, fed by a reader per claimed hook
//! (`execution/session-inbox/inbox.ts`).
//!
//! Every claimed address delivers into the same ordered queue. The pump never waits on queue
//! depth: interrupts share each hook's ordered stream, so backpressure on ordinary payloads
//! would also hold back the cancel behind them. Accepted payloads are already durable on the
//! hook, so the queue is a mirror rather than the source of truth.
//!
//! [`SessionInbox::with_pump`] is the Rust shape of eve's background pump: it races the work the
//! owner is doing against the inbox readers, so an interrupt or a steering delivery is observed
//! by its handlers the moment the engine journals it — while the payload itself stays queued for
//! the next committed boundary.

use std::collections::VecDeque;
use std::sync::Arc;

use adam_protocol::JsonValue;
use adam_workflow::{HookHandle, HookOptions, WorkflowCtx};
use futures::FutureExt;
use futures::future::select_all;
use parking_lot::Mutex;

use crate::error::{SessionError, SessionResult};
use crate::session_inbox::address::{MAX_SESSION_ADDRESSES, session_inbox_hook_token};

/// A raw inbox payload, kept as JSON: the union spans channel commands, framework hook payloads
/// and workflow-tool-run messages, and undecodable values must reach the reporting path rather
/// than fail the hook read.
pub type SessionInboxPayload = JsonValue;

/// Synchronous, idempotent observer called the moment a payload is accepted.
pub type InboxObserver = Arc<dyn Fn(&SessionInboxPayload) + Send + Sync>;

/// Reads the `kind` discriminator of a raw payload.
pub fn payload_kind(payload: &SessionInboxPayload) -> &str {
    payload
        .get("kind")
        .and_then(JsonValue::as_str)
        .unwrap_or("")
}

/// Payloads that interrupt the active turn the instant they are accepted.
pub fn is_interrupt(payload: &SessionInboxPayload) -> bool {
    matches!(
        payload_kind(payload),
        "cancel" | "reset" | "session-timeout"
    )
}

/// Payloads that carry model-visible input.
pub fn is_delivery(payload: &SessionInboxPayload) -> bool {
    matches!(payload_kind(payload), "send" | "deliver")
}

/// Workflow-tool-run messages addressed to the owning session.
pub fn is_workflow_message(payload: &SessionInboxPayload) -> bool {
    matches!(payload_kind(payload), "report" | "request" | "outcome")
}

struct Source {
    token: String,
    hook: HookHandle,
}

#[derive(Default)]
struct InboxState {
    queue: VecDeque<SessionInboxPayload>,
    interrupt_handlers: Vec<(u64, InboxObserver)>,
    delivery_handlers: Vec<(u64, InboxObserver)>,
    next_handler_id: u64,
    released: bool,
}

/// Handle to the claimed addresses of one session.
#[derive(Clone)]
pub struct SessionInbox {
    ctx: WorkflowCtx,
    session_id: String,
    sources: Arc<Mutex<Vec<Source>>>,
    state: Arc<Mutex<InboxState>>,
}

/// Cancels an observer registration.
pub struct InboxSubscription {
    state: Arc<Mutex<InboxState>>,
    id: u64,
    interrupt: bool,
}

impl Drop for InboxSubscription {
    fn drop(&mut self) {
        let mut state = self.state.lock();
        let handlers = if self.interrupt {
            &mut state.interrupt_handlers
        } else {
            &mut state.delivery_handlers
        };
        handlers.retain(|(id, _)| *id != self.id);
    }
}

impl SessionInbox {
    /// Creates an inbox for one session; no address is claimed yet.
    pub fn new(ctx: WorkflowCtx, session_id: impl Into<String>) -> Self {
        SessionInbox {
            ctx,
            session_id: session_id.into(),
            sources: Arc::new(Mutex::new(Vec::new())),
            state: Arc::new(Mutex::new(InboxState::default())),
        }
    }

    /// The workflow context this inbox's hooks are registered on.
    pub fn workflow_ctx(&self) -> &WorkflowCtx {
        &self.ctx
    }

    /// Logical tokens currently claimed, in claim order.
    pub fn claimed_tokens(&self) -> Vec<String> {
        self.sources
            .lock()
            .iter()
            .map(|source| source.token.clone())
            .collect()
    }

    /// Claims one logical address. Claiming an address twice is a no-op.
    pub async fn claim_session_hook(&self, token: &str) -> SessionResult<()> {
        if token.is_empty() {
            return Err(SessionError::message(
                "A session alias requires a nonempty continuation token.",
            ));
        }
        if self
            .sources
            .lock()
            .iter()
            .any(|source| source.token == token)
        {
            return Ok(());
        }
        if self.sources.lock().len() >= MAX_SESSION_ADDRESSES {
            return Err(SessionError::message(
                "A session may claim at most 256 addresses.",
            ));
        }
        let mut metadata = adam_protocol::JsonObject::new();
        metadata.insert(
            crate::session_inbox::address::SESSION_INBOX_SESSION_ID_METADATA_KEY.into(),
            JsonValue::String(self.session_id.clone()),
        );
        let hook = self.ctx.create_hook(HookOptions {
            token: Some(session_inbox_hook_token(token)),
            metadata: Some(JsonValue::Object(metadata)),
            is_system: true,
            ..Default::default()
        });
        // Reserve the slot before awaiting registration: parallel claims retain deterministic
        // order and a duplicate call cannot create another hook.
        self.sources.lock().push(Source {
            token: token.to_string(),
            hook: hook.clone(),
        });
        match hook.get_conflict().await {
            Ok(None) => Ok(()),
            Ok(Some(conflicting_run_id)) => {
                self.remove_source(token);
                hook.dispose();
                Err(SessionError::HookConflict {
                    token: session_inbox_hook_token(token),
                    conflicting_run_id,
                })
            }
            Err(error) => {
                self.remove_source(token);
                hook.dispose();
                Err(error.into())
            }
        }
    }

    /// Registers every token as one batch; all claims settle before the first failure propagates.
    pub async fn claim_session_hooks(&self, tokens: &[String]) -> SessionResult<()> {
        let mut failure = None;
        for token in tokens {
            if let Err(error) = self.claim_session_hook(token).await
                && failure.is_none()
            {
                failure = Some(error);
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Waits for and removes the next accepted payload in arrival order, or `None` once every
    /// hook is released.
    pub async fn next(&self) -> SessionResult<Option<SessionInboxPayload>> {
        loop {
            if let Some(payload) = self.state.lock().queue.pop_front() {
                return Ok(Some(payload));
            }
            if self.sources.lock().is_empty() || self.state.lock().released {
                return Ok(None);
            }
            self.pump_once().await?;
        }
    }

    /// Removes every payload accepted so far, in arrival order.
    pub fn drain(&self) -> Vec<SessionInboxPayload> {
        self.state.lock().queue.drain(..).collect()
    }

    pub fn has_pending(&self) -> bool {
        !self.state.lock().queue.is_empty()
    }

    /// Observes interrupts the moment they are accepted, ahead of any consumer read. The payload
    /// stays in the queue so the consumer still processes it in order.
    pub fn on_interrupt(&self, handler: InboxObserver) -> InboxSubscription {
        self.subscribe(handler, true)
    }

    /// Observes deliveries without consuming them; replays unread deliveries on subscription.
    pub fn on_delivery(&self, handler: InboxObserver) -> InboxSubscription {
        let replay: Vec<SessionInboxPayload> = self
            .state
            .lock()
            .queue
            .iter()
            .filter(|payload| is_delivery(payload))
            .cloned()
            .collect();
        for payload in &replay {
            handler(payload);
        }
        self.subscribe(handler, false)
    }

    /// Restores payloads a predecessor accepted but never read; they precede the current queue.
    pub fn restore(&self, payloads: Vec<SessionInboxPayload>) -> SessionResult<()> {
        if self.sources.lock().is_empty() {
            return Err(SessionError::message(
                "Cannot restore session commands before reclaiming the session hooks.",
            ));
        }
        let mut state = self.state.lock();
        for payload in payloads.into_iter().rev() {
            state.queue.push_front(payload);
        }
        Ok(())
    }

    /// Runs `future` while the inbox keeps accepting payloads, so interrupt and delivery
    /// observers fire during a step instead of only at the next boundary.
    pub async fn with_pump<T>(&self, future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future.fuse());
        loop {
            let pump = self.pump_once().fuse();
            let mut pump = std::pin::pin!(pump);
            futures::select_biased! {
                value = future => return value,
                outcome = pump => {
                    if outcome.is_err() {
                        // A hook read failure is surfaced by the next `next()`; the work in
                        // flight keeps running so its result is still committed.
                        return future.await;
                    }
                }
            }
        }
    }

    /// Disposes every hook. Accepted-but-unread payloads are dropped: disposal ends the session.
    pub fn dispose(&self) {
        for source in self.sources.lock().drain(..) {
            source.hook.dispose();
        }
        let mut state = self.state.lock();
        state.released = true;
        state.queue.clear();
    }

    /// Disposes every hook and returns each payload the hooks accepted but the owner never read.
    pub fn release(&self) -> Vec<SessionInboxPayload> {
        for source in self.sources.lock().drain(..) {
            source.hook.dispose();
        }
        let mut state = self.state.lock();
        state.released = true;
        state.queue.drain(..).collect()
    }

    fn subscribe(&self, handler: InboxObserver, interrupt: bool) -> InboxSubscription {
        let mut state = self.state.lock();
        state.next_handler_id += 1;
        let id = state.next_handler_id;
        if interrupt {
            state.interrupt_handlers.push((id, handler));
        } else {
            state.delivery_handlers.push((id, handler));
        }
        InboxSubscription {
            state: self.state.clone(),
            id,
            interrupt,
        }
    }

    fn remove_source(&self, token: &str) {
        self.sources.lock().retain(|source| source.token != token);
    }

    /// Reads one payload from whichever claimed hook produces it first and enqueues it.
    async fn pump_once(&self) -> SessionResult<()> {
        let hooks: Vec<HookHandle> = self
            .sources
            .lock()
            .iter()
            .map(|source| source.hook.clone())
            .collect();
        if hooks.is_empty() {
            return Ok(());
        }
        let reads = hooks
            .iter()
            .map(|hook| hook.next().boxed())
            .collect::<Vec<_>>();
        let (outcome, _, _) = select_all(reads).await;
        let payload = outcome?;
        self.accept(payload);
        Ok(())
    }

    fn accept(&self, payload: SessionInboxPayload) {
        let (interrupt_handlers, delivery_handlers) = {
            let mut state = self.state.lock();
            state.queue.push_back(payload.clone());
            (
                state.interrupt_handlers.clone(),
                state.delivery_handlers.clone(),
            )
        };
        if is_delivery(&payload) {
            for (_, handler) in &delivery_handlers {
                handler(&payload);
            }
        }
        if is_interrupt(&payload) {
            for (_, handler) in &interrupt_handlers {
                handler(&payload);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn classifies_payload_kinds() {
        assert!(is_interrupt(&json!({ "kind": "cancel" })));
        assert!(is_interrupt(&json!({ "kind": "reset" })));
        assert!(is_interrupt(&json!({ "kind": "session-timeout" })));
        assert!(!is_interrupt(&json!({ "kind": "deliver" })));
        assert!(is_delivery(&json!({ "kind": "send" })));
        assert!(is_delivery(&json!({ "kind": "deliver" })));
        assert!(is_workflow_message(&json!({ "kind": "report" })));
        assert!(is_workflow_message(&json!({ "kind": "request" })));
        assert!(is_workflow_message(&json!({ "kind": "outcome" })));
        assert!(!is_workflow_message(&json!({ "kind": "deliver" })));
        assert_eq!(payload_kind(&json!({})), "");
    }
}
