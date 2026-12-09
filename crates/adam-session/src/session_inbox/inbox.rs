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
//! the next committed boundary. The session program runs its whole loop under `with_pump`, so,
//! like eve's per-hook readers, the pump runs for the lifetime of every registered claim: the
//! executor delivers one journal event at a time and polls the body to quiescence in between,
//! so payloads land in the queue in journal order across every claimed address. A reader
//! failure is latched and surfaced by every later read, as eve's `failure` is.

use std::collections::VecDeque;
use std::sync::Arc;

use adam_protocol::JsonValue;
use adam_workflow::{HookHandle, HookOptions, HookPurpose, WorkflowCtx};
use futures::FutureExt;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

#[path = "pump_guards.rs"]
mod pump_guards;

use crate::error::{SessionError, SessionResult};
use crate::session::held_request_admission::InboxPosition;
use crate::session_inbox::address::{MAX_SESSION_ADDRESSES, session_inbox_hook_token};

/// A raw inbox payload, kept as JSON: the union spans channel commands, framework hook payloads
/// and workflow-tool-run messages, and undecodable values must reach the reporting path rather
/// than fail the hook read.
pub type SessionInboxPayload = JsonValue;

/// Native-only receipt sidecar. Caller JSON cannot construct or replace this evidence.
#[derive(Clone, Debug)]
pub struct ReceivedSessionInboxPayload {
    payload: SessionInboxPayload,
    receipt: Option<adam_protocol::AcceptedDeliveryReceipt>,
    position: Option<InboxPosition>,
    alias_payloads: Vec<usize>,
}

impl ReceivedSessionInboxPayload {
    pub fn payload(&self) -> &SessionInboxPayload {
        &self.payload
    }
    pub fn receipt(&self) -> Option<&adam_protocol::AcceptedDeliveryReceipt> {
        self.receipt.as_ref()
    }
    pub(crate) fn aliases(&self) -> &[usize] {
        &self.alias_payloads
    }
    pub(crate) fn position(&self) -> Option<&InboxPosition> {
        self.position.as_ref()
    }
    pub fn into_parts(
        self,
    ) -> (
        SessionInboxPayload,
        Option<adam_protocol::AcceptedDeliveryReceipt>,
    ) {
        (self.payload, self.receipt)
    }
}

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
    if payload_kind(payload) == "cancel" && payload.get("turnId").is_some_and(JsonValue::is_null) {
        return false;
    }
    matches!(
        payload_kind(payload),
        "cancel" | "reset" | "clear" | "session-timeout"
    ) && adam_protocol::decode_session_inbox_payload(payload).is_ok()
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
    /// Readers start only once registration is confirmed (eve: `void pump(source)` after
    /// `await source.registered`), so a losing claim never fails the pump.
    registered: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedInboxPayload {
    payload: SessionInboxPayload,
    receipt: Option<adam_protocol::AcceptedDeliveryReceipt>,
    position: Option<InboxPosition>,
    alias_payloads: Vec<usize>,
}

/// A private, verified continuation owns the accepted-but-unconsumed inbox entries. Public
/// payload decoding cannot construct `ReceivedSessionInboxPayload` from this representation.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InboxCheckpoint {
    publication_profile: bool,
    tokens: Vec<String>,
    queue: Vec<SavedInboxPayload>,
}

#[derive(Default)]
struct InboxState {
    publication_profile: bool,
    classifying: bool,
    queue: VecDeque<ReceivedSessionInboxPayload>,
    interrupt_handlers: Vec<(u64, InboxObserver)>,
    delivery_handlers: Vec<(u64, InboxObserver)>,
    next_handler_id: u64,
    released: bool,
    releasing: bool,
    /// The first reader failure; every later read surfaces it.
    failure: Option<String>,
}

/// Handle to the claimed addresses of one session.
#[derive(Clone)]
pub struct SessionInbox {
    ctx: WorkflowCtx,
    session_id: String,
    sources: Arc<Mutex<Vec<Source>>>,
    state: Arc<Mutex<InboxState>>,
    driver: Arc<tokio::sync::Mutex<()>>,
    wake: Arc<tokio::sync::Notify>,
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
    pub(crate) fn checkpoint(&self) -> SessionResult<InboxCheckpoint> {
        let sources = self.sources.lock();
        let state = self.state.lock();
        if sources.iter().any(|source| !source.registered)
            || state.classifying
            || state.released
            || state.releasing
            || state.failure.is_some()
        {
            return Err(SessionError::message(
                "The conversation inbox has not reached a saved boundary.",
            ));
        }
        Ok(InboxCheckpoint {
            publication_profile: state.publication_profile,
            tokens: sources.iter().map(|source| source.token.clone()).collect(),
            queue: state
                .queue
                .iter()
                .map(|value| SavedInboxPayload {
                    payload: value.payload.clone(),
                    receipt: value.receipt.clone(),
                    position: value.position.clone(),
                    alias_payloads: value.alias_payloads.clone(),
                })
                .collect(),
        })
    }

    pub(crate) fn from_checkpoint(
        ctx: WorkflowCtx,
        session_id: &str,
        value: InboxCheckpoint,
    ) -> SessionResult<Self> {
        if value.tokens.len() > MAX_SESSION_ADDRESSES {
            return Err(SessionError::message(
                "The saved conversation has too many inbox addresses.",
            ));
        }
        let inbox = Self::new(ctx.clone(), session_id);
        for token in value.tokens {
            if inbox
                .sources
                .lock()
                .iter()
                .any(|source| source.token == token)
            {
                return Err(SessionError::message(
                    "The saved conversation has duplicate inbox addresses.",
                ));
            }
            let hook = ctx.resume_session_hook(
                &session_inbox_hook_token(&token),
                HookPurpose::SessionInbox,
            )?;
            inbox.sources.lock().push(Source {
                token,
                hook,
                registered: true,
            });
        }
        {
            let mut state = inbox.state.lock();
            state.publication_profile = value.publication_profile;
            state.queue = value
                .queue
                .into_iter()
                .map(|value| ReceivedSessionInboxPayload {
                    payload: value.payload,
                    receipt: value.receipt,
                    position: value.position,
                    alias_payloads: value.alias_payloads,
                })
                .collect();
        }
        Ok(inbox)
    }

    /// Creates an inbox for one session; no address is claimed yet.
    pub fn new(ctx: WorkflowCtx, session_id: impl Into<String>) -> Self {
        SessionInbox {
            ctx,
            session_id: session_id.into(),
            sources: Arc::new(Mutex::new(Vec::new())),
            state: Arc::new(Mutex::new(InboxState::default())),
            driver: Arc::new(tokio::sync::Mutex::new(())),
            wake: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub(crate) fn enable_publication_source_validation(&self) {
        self.state.lock().publication_profile = true;
    }

    /// The workflow run this inbox belongs to.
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
        self.claim_hook(token, false).await
    }

    /// Opens the address that admission already committed for this session.
    pub async fn adopt_start_hook(&self, token: &str) -> SessionResult<()> {
        self.claim_hook(token, true).await
    }

    async fn claim_hook(&self, token: &str, claimed_at_start: bool) -> SessionResult<()> {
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
        let hook = if claimed_at_start {
            self.ctx
                .adopt_start_hook(&session_inbox_hook_token(token), HookPurpose::SessionInbox)?
        } else {
            self.ctx.create_hook(HookOptions {
                token: Some(session_inbox_hook_token(token)),
                metadata: Some(JsonValue::Object(metadata)),
                purpose: Some(HookPurpose::SessionInbox),
                is_system: true,
                ..Default::default()
            })
        };
        // Reserve the slot before awaiting registration: parallel claims retain deterministic
        // order and a duplicate call cannot create another hook.
        self.sources.lock().push(Source {
            token: token.to_string(),
            hook: hook.clone(),
            registered: false,
        });
        match hook.get_conflict().await {
            Ok(None) => {
                if let Some(source) = self
                    .sources
                    .lock()
                    .iter_mut()
                    .find(|source| source.token == token)
                {
                    source.registered = true;
                }
                self.state.lock().released = false;
                self.wake.notify_waiters();
                Ok(())
            }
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
        Ok(self.next_received().await?.map(|received| received.payload))
    }

    /// Reads the same FIFO delivery with evidence derived from its actual committed hook.
    pub async fn next_received(&self) -> SessionResult<Option<ReceivedSessionInboxPayload>> {
        self.with_pump(async {
            loop {
                let changed = self.wake.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                self.check_failure()?;
                if let Some(payload) = self.state.lock().queue.pop_front() {
                    return Ok(Some(payload));
                }
                if self.sources.lock().is_empty() || self.state.lock().released {
                    return Ok(None);
                }
                changed.await;
            }
        })
        .await
    }

    /// Removes every payload accepted so far, in arrival order.
    pub fn drain(&self) -> SessionResult<Vec<SessionInboxPayload>> {
        Ok(self
            .drain_received()?
            .into_iter()
            .map(|received| received.payload)
            .collect())
    }

    pub fn drain_received(&self) -> SessionResult<Vec<ReceivedSessionInboxPayload>> {
        self.check_failure()?;
        Ok(self.state.lock().queue.drain(..).collect())
    }

    /// Whether a consumed hook is still being classified. A read dropped now loses that payload
    /// and latches the inbox as interrupted, so a caller racing a read must finish it.
    pub fn is_classifying(&self) -> bool {
        self.state.lock().classifying
    }

    /// Whether an accepted payload is waiting; a latched reader failure surfaces here too.
    pub fn has_pending(&self) -> SessionResult<bool> {
        self.check_failure()?;
        Ok(!self.state.lock().queue.is_empty())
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
            .filter(|received| is_delivery(&received.payload))
            .map(|received| received.payload.clone())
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
            // Restored bare JSON has no native acknowledgement witness. Never accept a
            // receipt-shaped field from it as evidence of a deciding answer.
            state.queue.push_front(ReceivedSessionInboxPayload {
                payload,
                receipt: None,
                position: None,
                alias_payloads: Vec::new(),
            });
        }
        drop(state);
        self.wake.notify_waiters();
        Ok(())
    }

    /// Runs `future` while the inbox keeps accepting payloads, so interrupt and delivery
    /// observers fire during a step instead of only at the next boundary.
    pub async fn with_pump<T>(&self, future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future.fuse());
        // Establish the sole reader before polling work that may itself wait on this inbox.
        let permit = match self.driver.try_lock() {
            Ok(permit) => permit,
            Err(_) => {
                let acquire = self.driver.lock().fuse();
                futures::pin_mut!(acquire);
                futures::select_biased! {
                    value = future => return value,
                    permit = acquire => permit,
                }
            }
        };
        let _driver = pump_guards::Driver::new(permit, self.state.clone(), self.wake.clone());
        loop {
            let pump = self.pump_once().fuse();
            let mut pump = std::pin::pin!(pump);
            futures::select_biased! {
                value = future => {
                    // Once a native hook was consumed, finish its source classification before
                    // dropping this pump. Otherwise the accepted carrier or its durable step
                    // could be stranded when the in-flight handler finishes concurrently.
                    let classifying = self.state.lock().classifying;
                    if classifying && let Err(error)=pump.await {self.latch_failure(&error);}
                    return value;
                },
                outcome = pump => {
                    if let Err(error) = outcome {
                        // A reader failure is latched and surfaced by the next read; the work
                        // in flight keeps running so its result is still committed.
                        self.latch_failure(&error);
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
        drop(state);
        self.wake.notify_waiters();
    }

    /// Disposes every hook and returns each payload the hooks accepted but the owner never read.
    ///
    /// Disposal is committed durably first (`releaseSessionHooksStep`): the engine delivers every
    /// hook event journaled before that commit to its hook ahead of the step result, so sweeping
    /// the readers afterwards accounts for each accepted payload, including those no pump had
    /// moved into the queue yet.
    pub async fn release(&self) -> SessionResult<Vec<SessionInboxPayload>> {
        Ok(self
            .release_received()
            .await?
            .into_iter()
            .map(|received| received.payload)
            .collect())
    }

    pub async fn release_received(&self) -> SessionResult<Vec<ReceivedSessionInboxPayload>> {
        loop {
            let changed = self.wake.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            self.check_failure()?;
            let begin = {
                let mut state = self.state.lock();
                if state.released {
                    return Ok(state.queue.drain(..).collect());
                }
                if state.releasing {
                    false
                } else {
                    state.releasing = true;
                    true
                }
            };
            if begin {
                break;
            }
            changed.await;
        }
        let _release = pump_guards::Release::new(self.state.clone(), self.wake.clone());
        // The driver finishes any consumed source, then remains idle during the exclusive sweep.
        loop {
            let changed = self.wake.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            self.check_failure()?;
            if !self.state.lock().classifying {
                break;
            }
            changed.await;
        }
        let tokens: Vec<String> = self
            .sources
            .lock()
            .iter()
            .map(|source| source.hook.token().to_string())
            .collect();
        if !tokens.is_empty() {
            let owner_run_id = self.ctx.run_id().to_string();
            self.ctx
                .step(
                    "releaseSessionHooksStep",
                    serde_json::json!({ "ownerRunId": owner_run_id, "tokens": tokens }),
                    |step, input| async move {
                        let owner_run_id = input["ownerRunId"].as_str().unwrap_or_default();
                        let tokens: Vec<String> = serde_json::from_value(input["tokens"].clone())
                            .map_err(|error| {
                            adam_workflow::StepError::fatal(error.to_string())
                        })?;
                        crate::session_inbox::release_step::release_session_hooks(
                            step.engine(),
                            owner_run_id,
                            &tokens,
                        )
                        .await
                        .map_err(|error| adam_workflow::StepError::failed(error.to_string()))?;
                        Ok(JsonValue::Null)
                    },
                )
                .await?;
        }
        let sources: Vec<Source> = self.sources.lock().drain(..).collect();
        let mut swept = Vec::new();
        for source in &sources {
            while let Some(Ok(received)) = source.hook.next_received().now_or_never() {
                swept.push(received);
            }
            source.hook.dispose();
        }
        // These IDs come from native hook delivery, never payload JSON. Preserve journal
        // order across claimed addresses while the live driver is paused for this sweep.
        if swept
            .iter()
            .all(|received| adam_workflow::event_id_to_slot(received.event_id()).is_some())
        {
            swept.sort_by_key(|received| adam_workflow::event_id_to_slot(received.event_id()));
        }
        for received in swept {
            self.classify_and_accept(self.received_payload(received), false)
                .await?;
        }
        let mut state = self.state.lock();
        state.released = true;
        let unread = state.queue.drain(..).collect();
        drop(state);
        self.wake.notify_waiters();
        Ok(unread)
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

    fn check_failure(&self) -> SessionResult<()> {
        match &self.state.lock().failure {
            Some(message) => Err(SessionError::message(message.clone())),
            None => Ok(()),
        }
    }

    fn latch_failure(&self, error: &SessionError) {
        self.state
            .lock()
            .failure
            .get_or_insert_with(|| error.to_string());
        self.wake.notify_waiters();
    }

    fn remove_source(&self, token: &str) {
        self.sources.lock().retain(|source| source.token != token);
        self.wake.notify_waiters();
    }

    /// Reads one payload from whichever registered hook has one and enqueues it.
    ///
    /// The claimed set is re-read on every poll, so an address claimed while the pump waits is
    /// read from the moment its registration is confirmed. After a latched failure the pump
    /// stops, as eve's failed reader does.
    async fn pump_once(&self) -> SessionResult<()> {
        let payload = loop {
            // Wake a paused hook read when release is canceled or sources change. The
            // classification below is outside this select, so it is never discarded here.
            let changed = self.wake.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let changed = changed.fuse();
            let read = futures::future::poll_fn(|cx| {
                let paused = {
                    let state = self.state.lock();
                    state.failure.is_some() || state.releasing || state.released
                };
                if paused {
                    return std::task::Poll::Pending;
                }
                let hooks: Vec<HookHandle> = self
                    .sources
                    .lock()
                    .iter()
                    .filter(|source| source.registered)
                    .map(|source| source.hook.clone())
                    .collect();
                for hook in hooks {
                    if let std::task::Poll::Ready(outcome) = hook.next_received().poll_unpin(cx) {
                        return std::task::Poll::Ready(outcome);
                    }
                }
                std::task::Poll::Pending
            })
            .fuse();
            futures::pin_mut!(changed, read);
            futures::select_biased! {
                outcome = read => break outcome?,
                _ = changed => {},
            }
        };
        self.classify_and_accept(self.received_payload(payload), true)
            .await
    }

    async fn classify_and_accept(
        &self,
        mut received: ReceivedSessionInboxPayload,
        observe: bool,
    ) -> SessionResult<()> {
        let mut classification = None;
        if self.state.lock().publication_profile {
            let event = received
                .receipt
                .as_ref()
                .ok_or_else(|| {
                    SessionError::message("Native Session source receipt is unavailable.")
                })?
                .receipt_id
                .clone();
            self.state.lock().classifying = true;
            classification = Some(pump_guards::Classification::new(
                self.state.clone(),
                self.wake.clone(),
            ));
            received.alias_payloads =
                crate::session::delivery_state::ingress_aliases(&self.ctx, &event)
                    .await
                    .inspect_err(|error| {
                        self.latch_failure(error);
                    })?;
        }
        if observe {
            self.accept(received);
        } else {
            self.state.lock().queue.push_back(received);
            self.wake.notify_waiters();
        }
        if let Some(guard) = &mut classification {
            guard.finish();
        }
        Ok(())
    }

    fn received_payload(
        &self,
        received: adam_workflow::ReceivedHookPayload,
    ) -> ReceivedSessionInboxPayload {
        let receipt = crate::session_inbox::resume::require_session_id(received.hook_metadata())
            .ok()
            .filter(|actual| actual == &self.session_id)
            .and_then(|actual| {
                adam_protocol::AcceptedDeliveryReceipt::new(actual, received.event_id().to_string())
            });
        let position = receipt.as_ref().and_then(|_| {
            InboxPosition::from_received(
                self.session_id.clone(),
                self.ctx.run_id(),
                received.event_id(),
            )
        });
        ReceivedSessionInboxPayload {
            payload: received.into_payload(),
            receipt,
            position,
            alias_payloads: Vec::new(),
        }
    }

    fn accept(&self, received: ReceivedSessionInboxPayload) {
        let observed = crate::session::admission::fresh_inbox_payload(
            &received.payload,
            &received.alias_payloads,
        );
        let payload = observed.as_ref().unwrap_or(&received.payload);
        let aliased = observed.is_none();
        let (interrupt_handlers, delivery_handlers) = {
            let mut state = self.state.lock();
            if state.released {
                return;
            }
            state.queue.push_back(received.clone());
            (
                state.interrupt_handlers.clone(),
                state.delivery_handlers.clone(),
            )
        };
        if !aliased && is_delivery(payload) {
            for (_, handler) in &delivery_handlers {
                handler(payload);
            }
        }
        if !aliased && is_interrupt(payload) {
            for (_, handler) in &interrupt_handlers {
                handler(payload);
            }
        }
        self.wake.notify_waiters();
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
        assert!(is_interrupt(
            &json!({ "kind": "session-timeout", "ownerRunId": "owner" })
        ));
        assert!(!is_interrupt(&json!({ "kind": "session-timeout" })));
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

#[cfg(test)]
mod malformed_control_tests {
    use super::is_interrupt;
    use serde_json::json;
    #[test]
    fn malformed_named_controls_do_not_interrupt_before_admission() {
        for kind in ["cancel", "clear", "reset"] {
            assert!(is_interrupt(&json!({"kind":kind})));
            assert!(!is_interrupt(
                &json!({"kind":kind,"deliveryId":"recognized","taskDeliveryPolicy":"unsupported"})
            ));
        }
        assert!(!is_interrupt(
            &json!({"kind":"cancel","turnId":42,"deliveryId":"recognized"})
        ));
        assert!(!is_interrupt(&json!({"kind":"cancel","turnId":null})));
        assert!(!is_interrupt(
            &json!({"kind":"from-the-future","deliveryId":"recognized"})
        ));
    }
}
