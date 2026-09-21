//! Port of eve's `agent/lib/lifecycle-control.ts`: a per-eval control stream a coordinator turn
//! ("Alice") and an independently-released piece of background work ("Bob") rendezvous on.
//!
//! eve's version is a **durable** primitive: `publishLifecycleControl` is a `"use step"` write
//! onto the parent workflow run's own readable/writable stream (`getRun(id).getWritable(...)`),
//! and `lifecycleGate` suspends on a `createHook<void>()` that survives process restarts and
//! replays exactly once resumed via `resumeHook(token, ...)`. The custom HTTP channel
//! (`agent/channels/lifecycle.rs`) reads that stream and resumes those hooks from outside the
//! session by a fixture-only per-eval `key`.
//!
//! adam's authored `WorkflowToolContext` (`crates/adam-definitions/src/tool.rs`) exposes only
//! `agent`/`agents`/`ask`/`sleep` to a workflow tool body — there is no `create_hook`/
//! `resume_hook`/durable-run-stream primitive an authored tool or channel route can reach yet
//! (the same gap already documented on `e2e/fixtures/agent-workflow-tools/agent/tools/
//! {fanout_deploy,webhook_deploy}.rs`: `adam_workflow::WorkflowCtx` has these, but only the
//! *runtime*'s own `WorkflowBodyContext` holds one, not the trait object handed to authors).
//!
//! This substitutes the closest available primitive that keeps the fixture's observable shape:
//! an in-process, per-`key` event log and gate registry (below), shared by every tool/channel
//! call in this one server process. It reproduces "publish an event, then block until released"
//! and "read the event log by index" faithfully for a single running process, which is all these
//! evals need — but, unlike eve's version, it is **not durable**: a process restart loses every
//! pending gate and the whole event log, and a wake produced this way is not implemented as a
//! replayed workflow step. `notificationCount` (eve counts real `notifyTaskParent` durable steps
//! recorded against the run) is approximated here as "how many times a gate for this key,
//! marker was released", which is not the same accounting eve performs.

// This module is a fixture-only, non-durable approximation of eve's real durable-run-stream
// primitive (see the module doc above); its token generator reads the wall clock for uniqueness,
// which the workspace lint otherwise reserves for injected seams inside real workflow bodies.
#![allow(clippy::disallowed_methods)]

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

pub const AUTH_SNAPSHOT_MARKER: &str = "auth-snapshot";

/// `LifecycleMarker` (`agent/lib/lifecycle-control.ts`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LifecycleMarker {
    A,
    B,
    Parent,
    #[serde(rename = "auth-snapshot")]
    AuthSnapshot,
}

impl LifecycleMarker {
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "A" => Some(Self::A),
            "B" => Some(Self::B),
            "parent" => Some(Self::Parent),
            AUTH_SNAPSHOT_MARKER => Some(Self::AuthSnapshot),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::A => "A",
            Self::B => "B",
            Self::Parent => "parent",
            Self::AuthSnapshot => AUTH_SNAPSHOT_MARKER,
        }
    }
}

/// `LifecycleControlEvent` (`agent/lib/lifecycle-control.ts`).
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LifecycleControlEvent {
    pub kind: LifecycleEventKind,
    pub marker: LifecycleMarker,
    pub run_id: String,
    pub session_id: String,
    pub turn_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum LifecycleEventKind {
    Gate,
    Owner,
    GateCancelled,
}

#[derive(Default)]
struct KeyState {
    events: Vec<LifecycleControlEvent>,
    /// Pending gate tokens, resolved by `release`.
    gates: HashMap<String, Arc<Notify>>,
    released: std::collections::HashSet<String>,
    /// How many times a gate for (marker) has been released; the closest in-process analogue to
    /// eve's `notifyTaskParent` step count (see the module doc for why it is not equivalent).
    notifications: HashMap<LifecycleMarker, usize>,
    new_event: Arc<Notify>,
}

static REGISTRY: Mutex<Option<HashMap<String, Arc<Mutex<KeyState>>>>> = Mutex::new(None);

fn state_for(key: &str) -> Arc<Mutex<KeyState>> {
    let mut registry = REGISTRY.lock();
    let map = registry.get_or_insert_with(HashMap::new);
    map.entry(key.to_string())
        .or_insert_with(|| Arc::new(Mutex::new(KeyState::default())))
        .clone()
}

/// `publishLifecycleControl` (`agent/lib/lifecycle-control.ts`).
pub fn publish_lifecycle_control(key: &str, event: LifecycleControlEvent) {
    let state = state_for(key);
    let notify = {
        let mut guard = state.lock();
        guard.events.push(event);
        guard.new_event.clone()
    };
    notify.notify_waiters();
}

/// `read(index)` in `agent/channels/lifecycle.ts`: waits for the event at `index` to exist.
pub async fn read_event(key: &str, index: usize) -> LifecycleControlEvent {
    let state = state_for(key);
    loop {
        let notify = {
            let guard = state.lock();
            if let Some(event) = guard.events.get(index) {
                return event.clone();
            }
            guard.new_event.clone()
        };
        notify.notified().await;
    }
}

/// Publishes a `gate` event carrying a fresh token and returns it, without waiting.
/// `lifecycleGate` (`agent/lib/lifecycle-control.ts`) is `begin_gate` immediately followed by
/// [`await_release`]; split apart so a caller can race the wait against cancellation and still
/// publish `gate-cancelled` for the exact token it registered (see [`cancel_gate`]).
pub fn begin_gate(
    key: &str,
    marker: LifecycleMarker,
    run_id: &str,
    session_id: &str,
    turn_id: &str,
) -> String {
    let state = state_for(key);
    let token = format!(
        "lifecycle-gate-{}-{}-{:x}",
        marker.as_str(),
        session_id,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default()
    );
    let notify = {
        let mut guard = state.lock();
        let notify = Arc::new(Notify::new());
        guard.gates.insert(token.clone(), notify.clone());
        notify
    };
    publish_lifecycle_control(
        key,
        LifecycleControlEvent {
            kind: LifecycleEventKind::Gate,
            marker,
            run_id: run_id.to_string(),
            session_id: session_id.to_string(),
            turn_id: turn_id.to_string(),
            token: Some(token.clone()),
        },
    );
    drop(notify);
    token
}

/// Waits until `token` (from [`begin_gate`]) is released.
pub async fn await_release(key: &str, token: &str) {
    let state = state_for(key);
    loop {
        let notify = {
            let guard = state.lock();
            match guard.gates.get(token) {
                Some(notify) => notify.clone(),
                None => return,
            }
        };
        notify.notified().await;
    }
}

/// `lifecycleGate` (`agent/lib/lifecycle-control.ts`): publishes a `gate` event carrying a fresh
/// token, then waits until that token is `release`d.
pub async fn lifecycle_gate(
    key: &str,
    marker: LifecycleMarker,
    run_id: &str,
    session_id: &str,
    turn_id: &str,
) -> String {
    let token = begin_gate(key, marker, run_id, session_id, turn_id);
    await_release(key, &token).await;
    token
}

/// Publishes `gate-cancelled` for `token` and drops its pending entry, mirroring eve's
/// cancellation-teardown branch in `lifecycleGate`.
pub fn cancel_gate(
    key: &str,
    token: &str,
    marker: LifecycleMarker,
    run_id: &str,
    session_id: &str,
    turn_id: &str,
) {
    let state = state_for(key);
    {
        let mut guard = state.lock();
        guard.gates.remove(token);
    }
    publish_lifecycle_control(
        key,
        LifecycleControlEvent {
            kind: LifecycleEventKind::GateCancelled,
            marker,
            run_id: run_id.to_string(),
            session_id: session_id.to_string(),
            turn_id: turn_id.to_string(),
            token: Some(token.to_string()),
        },
    );
}

/// `resumeHook(token, undefined)` reached through the `release`/`active` lifecycle-channel
/// routes. Returns `true` when a pending gate existed for `token`.
pub fn release_gate(key: &str, token: &str) -> bool {
    let state = state_for(key);
    let mut guard = state.lock();
    if let Some(notify) = guard.gates.remove(token) {
        guard.released.insert(token.to_string());
        notify.notify_waiters();
        true
    } else {
        false
    }
}

/// Whether `token` still names a pending (unreleased) gate.
pub fn gate_active(key: &str, token: &str) -> bool {
    let state = state_for(key);
    let guard = state.lock();
    guard.gates.contains_key(token)
}

/// Records one notification-equivalent event for `marker`, and returns the running count. Called
/// once a gate for `marker` settles (see the module doc for the accounting gap vs. eve).
pub fn record_settlement(key: &str, marker: LifecycleMarker) -> usize {
    let state = state_for(key);
    let notify = {
        let mut guard = state.lock();
        let count = guard.notifications.entry(marker).or_insert(0);
        *count += 1;
        guard.new_event.clone()
    };
    notify.notify_waiters();
    settlement_count(key, marker)
}

/// Current settlement count for `marker`, without recording a new one.
pub fn settlement_count(key: &str, marker: LifecycleMarker) -> usize {
    let state = state_for(key);
    let guard = state.lock();
    guard.notifications.get(&marker).copied().unwrap_or(0)
}

/// Waits until `marker` has settled at least once (`settled` in `agent/channels/lifecycle.ts`),
/// then returns the running settlement count.
pub async fn await_settlement(key: &str, marker: LifecycleMarker) -> usize {
    let state = state_for(key);
    loop {
        let (count, notify) = {
            let guard = state.lock();
            (
                guard.notifications.get(&marker).copied().unwrap_or(0),
                guard.new_event.clone(),
            )
        };
        if count > 0 {
            return count;
        }
        notify.notified().await;
    }
}
