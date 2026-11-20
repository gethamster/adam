//! The bounded, failure-isolated, per-provider-ordered dispatcher (`instrumentation/dispatch.ts`).
//!
//! [`create_instrumentation_dispatcher`] turns a flat list or explicit ordering groups of
//! [`InstrumentationProviderDefinition`]s into [`InstrumentationHooks`]: one `publish` entry point
//! bound once per trace via [`InstrumentationHooks::for_trace`], after which every event is
//! snapshotted, projected per-provider by that provider's resolved trace policy, and dispatched
//! `serialBefore` in order, `parallel` concurrently and failure-isolated, then `serialAfter` in
//! order. A provider that times out or throws never blocks or fails another provider or the
//! caller; eve only logs it.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use adam_definitions::BoxFuture;
use adam_protocol::instrumentation::{
    TraceContentCeiling, intersect_instrumentation_decisions, trace_content_ceiling_to_decision,
};
use parking_lot::Mutex;

use crate::content::{
    RecordDecision, with_instrumentation_decision, without_instrumentation_content,
};
use crate::lifecycle::{
    InstrumentationActionFailedEvent, InstrumentationActionOutcome, InstrumentationDispatchGroups,
    InstrumentationEvent, InstrumentationEventKind, InstrumentationHandlerContext,
    InstrumentationHooksInput, InstrumentationProviderDefinition,
};
use crate::state::{
    InstrumentationStateOwner, abandon_instrumentation_state, instrumentation_state_slot,
    is_instrumentation_state_abandoned, release_all_instrumentation_attempt_state,
    release_all_instrumentation_state, release_all_instrumentation_turn_state,
};
use crate::trace_policy::{TraceCaptureContext, resolve_trace_policy};

const DEFAULT_HANDLER_TIMEOUT_MS: u64 = 5_000;

#[derive(Clone, Copy, Debug, Default)]
pub struct CreateInstrumentationHooksOptions {
    pub handler_timeout_ms: Option<u64>,
}

/// An upstream bound on content, applied independently to every provider's own policy.
/// This is native binding input, not serialized trace metadata or permission to capture.
#[derive(Clone, Copy, Debug, Default)]
pub struct InstrumentationTraceBindingOptions {
    pub ceiling: Option<TraceContentCeiling>,
}

/// What every provider-bound publisher exposes (`InstrumentationHooks`).
#[derive(Clone)]
pub struct InstrumentationHooks {
    /// Whether any provider admitted by this bound trace requests content. `false` means nothing
    /// downstream can read what was said, so the publisher should not serialize it in the first
    /// place.
    pub captures_content: bool,
    pub captures_inputs: Option<bool>,
    pub captures_outputs: Option<bool>,
    publish_fn: Arc<dyn Fn(InstrumentationEvent) -> BoxFuture<'static, ()> + Send + Sync>,
    for_trace_fn: Option<
        Arc<
            dyn Fn(TraceCaptureContext, InstrumentationTraceBindingOptions) -> InstrumentationHooks
                + Send
                + Sync,
        >,
    >,
}

impl InstrumentationHooks {
    pub fn publish(&self, event: InstrumentationEvent) -> BoxFuture<'static, ()> {
        (self.publish_fn)(event)
    }

    /// Root hooks resolve every provider policy once for this trace. Already-bound hooks can
    /// only narrow their existing capture directions, without re-evaluating any policy.
    /// An already-bound bus with no new ceiling returns `None`, preserving its old binding.
    pub fn for_trace(
        &self,
        trace: TraceCaptureContext,
        options: InstrumentationTraceBindingOptions,
    ) -> Option<InstrumentationHooks> {
        if let Some(bind) = &self.for_trace_fn {
            return Some(bind(trace, options));
        }
        let ceiling = options.ceiling?;
        let previous = RecordDecision {
            record_inputs: self.captures_inputs.unwrap_or(self.captures_content),
            record_outputs: self.captures_outputs.unwrap_or(self.captures_content),
        };
        let narrowed = RecordDecision {
            record_inputs: previous.record_inputs && ceiling.record_inputs,
            record_outputs: previous.record_outputs && ceiling.record_outputs,
        };
        if narrowed == previous {
            return Some(self.clone());
        }
        let publish = self.publish_fn.clone();
        Some(InstrumentationHooks {
            captures_content: narrowed.record_inputs || narrowed.record_outputs,
            captures_inputs: Some(narrowed.record_inputs),
            captures_outputs: Some(narrowed.record_outputs),
            // Project before calling the retained publisher: its captured full-content decision
            // cannot restore fields already removed here. Metadata and local Drop stay intact.
            publish_fn: Arc::new(move |event| {
                publish(with_instrumentation_decision(event, narrowed))
            }),
            for_trace_fn: None,
        })
    }
}

/// Creates failure-isolated hooks backed by normalized dispatch groups.
pub fn create_instrumentation_hooks(
    input: InstrumentationHooksInput,
    options: CreateInstrumentationHooksOptions,
) -> InstrumentationHooks {
    create_instrumentation_dispatcher(input, options)
}

pub fn create_instrumentation_dispatcher(
    input: InstrumentationHooksInput,
    options: CreateInstrumentationHooksOptions,
) -> InstrumentationHooks {
    let handler_timeout_ms = options
        .handler_timeout_ms
        .unwrap_or(DEFAULT_HANDLER_TIMEOUT_MS);
    let groups = normalize_dispatch_groups(input);
    let groups = Arc::new(groups);
    let warned_policy_failures: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));

    let groups_for_trace = groups.clone();
    let warned = warned_policy_failures.clone();
    let for_trace_fn = Arc::new(
        move |trace: TraceCaptureContext,
              options: InstrumentationTraceBindingOptions|
              -> InstrumentationHooks {
            bind_trace(
                groups_for_trace.clone(),
                warned.clone(),
                trace,
                options,
                handler_timeout_ms,
            )
        },
    );

    InstrumentationHooks {
        captures_content: false,
        captures_inputs: None,
        captures_outputs: None,
        publish_fn: Arc::new(|_event| {
            Box::pin(async move {
                tracing::debug!("instrumentation event published without trace binding");
            })
        }),
        for_trace_fn: Some(for_trace_fn),
    }
}

fn bind_trace(
    groups: Arc<InstrumentationDispatchGroups>,
    warned_policy_failures: Arc<Mutex<HashSet<String>>>,
    trace: TraceCaptureContext,
    options: InstrumentationTraceBindingOptions,
    handler_timeout_ms: u64,
) -> InstrumentationHooks {
    let ceiling = options.ceiling.map(trace_content_ceiling_to_decision);
    let all_providers: Vec<&InstrumentationProviderDefinition> = groups
        .serial_before
        .iter()
        .chain(groups.parallel.iter())
        .chain(groups.serial_after.iter())
        .collect();

    let decisions: Arc<
        std::collections::HashMap<String, adam_protocol::instrumentation::InstrumentationDecision>,
    > = {
        let mut map = std::collections::HashMap::new();
        for provider in &all_providers {
            let warned = warned_policy_failures.clone();
            let name = provider.name.clone();
            let decision = resolve_trace_policy(
                provider.trace_policy.as_ref(),
                &trace,
                move |error| {
                    let mut guard = warned.lock();
                    if guard.insert(name.clone()) {
                        tracing::warn!(provider = %name, %error, "instrumentation provider trace policy failed");
                    }
                },
            );
            let decision = ceiling.map_or(decision, |ceiling| {
                intersect_instrumentation_decisions(decision, ceiling)
            });
            map.insert(provider.name.clone(), decision);
        }
        Arc::new(map)
    };

    let captures_inputs = decisions.values().any(|d| {
        matches!(
            d,
            adam_protocol::instrumentation::InstrumentationDecision::Record {
                record_inputs: true,
                ..
            }
        )
    });
    let captures_outputs = decisions.values().any(|d| {
        matches!(
            d,
            adam_protocol::instrumentation::InstrumentationDecision::Record {
                record_outputs: true,
                ..
            }
        )
    });
    let captures_content = captures_inputs || captures_outputs;

    let groups_for_publish = groups.clone();
    let decisions_for_publish = decisions;
    let publish_fn = Arc::new(
        move |event: InstrumentationEvent| -> BoxFuture<'static, ()> {
            let groups = groups_for_publish.clone();
            let decisions = decisions_for_publish.clone();
            Box::pin(async move {
                publish_event(
                    groups,
                    decisions,
                    captures_inputs,
                    captures_outputs,
                    event,
                    handler_timeout_ms,
                )
                .await;
            })
        },
    );

    InstrumentationHooks {
        captures_content,
        captures_inputs: Some(captures_inputs),
        captures_outputs: Some(captures_outputs),
        publish_fn,
        for_trace_fn: None,
    }
}

async fn publish_event(
    groups: Arc<InstrumentationDispatchGroups>,
    decisions: Arc<
        std::collections::HashMap<String, adam_protocol::instrumentation::InstrumentationDecision>,
    >,
    captures_inputs: bool,
    captures_outputs: bool,
    event: InstrumentationEvent,
    handler_timeout_ms: u64,
) {
    let snapshot = with_instrumentation_decision(
        event,
        RecordDecision {
            record_inputs: captures_inputs,
            record_outputs: captures_outputs,
        },
    );

    // A session or turn that settles releases every action it never saw a terminal for, so a
    // provider's durable state (and any external row it keyed by idempotency key) is never left
    // open.
    let cleanup_session = matches!(
        snapshot,
        InstrumentationEvent::SessionCompleted(_) | InstrumentationEvent::SessionFailed(_)
    );
    let cleanup_turn = matches!(
        snapshot,
        InstrumentationEvent::TurnCancelled(_) | InstrumentationEvent::TurnFailed(_)
    );
    if cleanup_session || cleanup_turn {
        let (session_id, turn_id) = session_and_turn_for_cleanup(&snapshot, cleanup_turn);
        let pending =
            crate::state::take_instrumentation_action_scopes(&session_id, turn_id.as_deref());
        let failure = terminal_action_failure(&snapshot);
        for action in pending {
            Box::pin(publish_event(
                groups.clone(),
                decisions.clone(),
                captures_inputs,
                captures_outputs,
                InstrumentationEvent::ActionFailed(InstrumentationActionFailedEvent {
                    accepted_at_ms: None,
                    error: failure.error.clone(),
                    error_code: failure.error_code.clone(),
                    idempotency_key: action.idempotency_key,
                    outcome: failure.outcome,
                    scope: action.scope,
                }),
                handler_timeout_ms,
            ))
            .await;
        }
    }

    let visible_event = |provider: &InstrumentationProviderDefinition| -> InstrumentationEvent {
        match decisions.get(&provider.name) {
            None => without_instrumentation_content(snapshot.clone()),
            Some(adam_protocol::instrumentation::InstrumentationDecision::Drop) => {
                without_instrumentation_content(snapshot.clone())
            }
            Some(
                record @ adam_protocol::instrumentation::InstrumentationDecision::Record { .. },
            ) => {
                let record = RecordDecision::try_from(*record).expect("checked Record above");
                if record.record_inputs && record.record_outputs {
                    snapshot.clone()
                } else {
                    with_instrumentation_decision(snapshot.clone(), record)
                }
            }
        }
    };
    let admitted = |provider: &InstrumentationProviderDefinition| -> bool {
        matches!(
            decisions.get(&provider.name),
            Some(adam_protocol::instrumentation::InstrumentationDecision::Record { .. })
        )
    };

    for provider in &groups.serial_before {
        if !admitted(provider) {
            continue;
        }
        dispatch_to_provider(
            provider,
            &snapshot,
            handler_timeout_ms,
            visible_event(provider),
        )
        .await;
    }

    let parallel: Vec<&InstrumentationProviderDefinition> =
        groups.parallel.iter().filter(|p| admitted(p)).collect();
    let futures = parallel.iter().map(|provider| {
        dispatch_to_provider(
            provider,
            &snapshot,
            handler_timeout_ms,
            visible_event(provider),
        )
    });
    futures::future::join_all(futures).await;

    for provider in &groups.serial_after {
        if !admitted(provider) {
            continue;
        }
        dispatch_to_provider(
            provider,
            &snapshot,
            handler_timeout_ms,
            visible_event(provider),
        )
        .await;
    }

    release_terminal_state(&snapshot);
}

fn session_and_turn_for_cleanup(
    event: &InstrumentationEvent,
    cleanup_turn: bool,
) -> (String, Option<String>) {
    match event {
        InstrumentationEvent::SessionCompleted(e) => (e.session_id.clone(), None),
        InstrumentationEvent::SessionFailed(e) => (e.session_id.clone(), None),
        InstrumentationEvent::TurnCancelled(e) if cleanup_turn => {
            (e.session_id.clone(), Some(e.turn_id.clone()))
        }
        InstrumentationEvent::TurnFailed(e) if cleanup_turn => {
            (e.session_id.clone(), Some(e.turn_id.clone()))
        }
        _ => unreachable!("session/turn cleanup only runs for the four settling event kinds"),
    }
}

struct TerminalActionFailure {
    error: Option<serde_json::Value>,
    error_code: Option<String>,
    outcome: InstrumentationActionOutcome,
}

fn terminal_action_failure(event: &InstrumentationEvent) -> TerminalActionFailure {
    match event {
        InstrumentationEvent::SessionFailed(e) => TerminalActionFailure {
            error: e.error.clone(),
            error_code: None,
            outcome: InstrumentationActionOutcome::Failed,
        },
        InstrumentationEvent::TurnFailed(e) => TerminalActionFailure {
            error: e.error.clone(),
            error_code: None,
            outcome: InstrumentationActionOutcome::Failed,
        },
        InstrumentationEvent::TurnCancelled(_) => TerminalActionFailure {
            error: Some(serde_json::json!({"message": "The action was cancelled with its turn."})),
            error_code: Some("ACTION_CANCELLED".to_string()),
            outcome: InstrumentationActionOutcome::Cancelled,
        },
        InstrumentationEvent::SessionCompleted(_) => TerminalActionFailure {
            error: Some(
                serde_json::json!({"message": "The session completed before the action settled."}),
            ),
            error_code: Some("ACTION_ABANDONED".to_string()),
            outcome: InstrumentationActionOutcome::Abandoned,
        },
        _ => unreachable!("terminal_action_failure only runs for the four settling event kinds"),
    }
}

/// Model and SDK tool children are scoped to an attempt; durable pairs are not.
fn state_owner(event: &InstrumentationEvent) -> InstrumentationStateOwner {
    use InstrumentationEvent::*;
    match event {
        ChannelDeliveryStarted(e) => InstrumentationStateOwner {
            session_id: Some(e.session_id.clone()),
            turn_id: e.turn_id.clone(),
            ..Default::default()
        },
        ChannelDeliveryCancelled(e) | ChannelDeliveryCompleted(e) | ChannelDeliveryFailed(e) => {
            InstrumentationStateOwner {
                session_id: Some(e.session_id.clone()),
                turn_id: e.turn_id.clone(),
                ..Default::default()
            }
        }
        MemoryOperationStarted(e) => InstrumentationStateOwner {
            session_id: Some(e.session_id.clone()),
            turn_id: e.turn_id.clone(),
            ..Default::default()
        },
        MemoryOperationCompleted(e) => InstrumentationStateOwner {
            session_id: Some(e.session_id.clone()),
            turn_id: e.turn_id.clone(),
            ..Default::default()
        },
        MemoryOperationFailed(e) => InstrumentationStateOwner {
            session_id: Some(e.session_id.clone()),
            turn_id: e.turn_id.clone(),
            ..Default::default()
        },
        ActionStarted(e) => InstrumentationStateOwner {
            session_id: Some(e.scope.session_id.clone()),
            turn_id: Some(e.scope.turn_id.clone()),
            ..Default::default()
        },
        ActionCompleted(e) => InstrumentationStateOwner {
            session_id: Some(e.scope.session_id.clone()),
            turn_id: Some(e.scope.turn_id.clone()),
            ..Default::default()
        },
        ActionFailed(e) => InstrumentationStateOwner {
            session_id: Some(e.scope.session_id.clone()),
            turn_id: Some(e.scope.turn_id.clone()),
            ..Default::default()
        },
        InputRequested(e) => InstrumentationStateOwner {
            session_id: Some(e.scope.session_id.clone()),
            turn_id: Some(e.scope.turn_id.clone()),
            ..Default::default()
        },
        InputResolved(e) => InstrumentationStateOwner {
            session_id: Some(e.scope.session_id.clone()),
            turn_id: Some(e.scope.turn_id.clone()),
            ..Default::default()
        },
        ModelCallStarted(e) => InstrumentationStateOwner {
            attempt_id: Some(e.scope.attempt_id.clone()),
            ..Default::default()
        },
        ModelCallCompleted(e) => InstrumentationStateOwner {
            attempt_id: Some(e.scope.attempt_id.clone()),
            ..Default::default()
        },
        ModelCallFailed(e) => InstrumentationStateOwner {
            attempt_id: Some(e.scope.attempt_id.clone()),
            ..Default::default()
        },
        ModelCallAbandoned(e) => InstrumentationStateOwner {
            attempt_id: Some(e.scope.attempt_id.clone()),
            ..Default::default()
        },
        ToolCallStarted(e) => InstrumentationStateOwner {
            attempt_id: Some(e.scope.attempt_id.clone()),
            ..Default::default()
        },
        ToolCallCompleted(e) => InstrumentationStateOwner {
            attempt_id: Some(e.scope.attempt_id.clone()),
            ..Default::default()
        },
        ToolCallFailed(e) => InstrumentationStateOwner {
            attempt_id: Some(e.scope.attempt_id.clone()),
            ..Default::default()
        },
        StepAttemptStarted(e) => InstrumentationStateOwner {
            attempt_id: Some(e.scope.attempt_id.clone()),
            ..Default::default()
        },
        StepAttemptCompleted(e) => InstrumentationStateOwner {
            attempt_id: Some(e.scope.attempt_id.clone()),
            ..Default::default()
        },
        StepAttemptFailed(e) => InstrumentationStateOwner {
            attempt_id: Some(e.scope.attempt_id.clone()),
            ..Default::default()
        },
        StepAttemptMetadata(e) => InstrumentationStateOwner {
            attempt_id: Some(e.scope.attempt_id.clone()),
            ..Default::default()
        },
        SessionStarted(_) | SessionCompleted(_) | SessionWaiting(_) | SessionFailed(_)
        | TurnStarted(_) | TurnCompleted(_) | TurnCancelled(_) | TurnFailed(_) => {
            InstrumentationStateOwner::default()
        }
    }
}

async fn dispatch_to_provider(
    provider: &InstrumentationProviderDefinition,
    event: &InstrumentationEvent,
    handler_timeout_ms: u64,
    visible_event: InstrumentationEvent,
) {
    let kind = event.kind();
    let started_boundary =
        kind.as_str().ends_with(".started") || kind == InstrumentationEventKind::InputRequested;
    let owner = state_owner(event);
    let provider_name = provider.name.clone();
    let state_namespace = provider
        .state_namespace
        .clone()
        .unwrap_or_else(|| provider_name.clone());
    if is_instrumentation_state_abandoned(&state_namespace, event.idempotency_key()) {
        return;
    }
    let Some(handler) = provider.events.get(&kind).cloned() else {
        return;
    };
    let state =
        instrumentation_state_slot(&state_namespace, event.idempotency_key(), owner.clone());
    let ctx = InstrumentationHandlerContext { state };
    let project_event = provider.project_event.clone();
    // A panicking handler (or projection) is eve's throwing handler: it is logged and isolated,
    // never unwound into the caller or the providers dispatched alongside it. The projection runs
    // inside the timed boundary, as eve awaits `provider.projectEvent` inside `withTimeout`.
    let run = async move {
        let event = match project_event {
            Some(project) => project(visible_event).await,
            None => visible_event,
        };
        handler(event, ctx).await;
    };
    let run = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(run));
    let settled = tokio::time::timeout(Duration::from_millis(handler_timeout_ms), run).await;
    match settled {
        Ok(Ok(())) => {}
        Ok(Err(_)) => {
            tracing::warn!(boundary = kind.as_str(), provider = %provider_name, "instrumentation provider failed");
        }
        Err(_elapsed) => {
            if started_boundary {
                abandon_instrumentation_state(&state_namespace, event.idempotency_key(), owner);
            }
            tracing::warn!(
                boundary = kind.as_str(),
                provider = %provider_name,
                timeout_ms = handler_timeout_ms,
                "instrumentation provider timed out"
            );
        }
    }
    // Providers never observe a state slot beyond one handler invocation; eve revokes it in a
    // `finally` regardless of outcome.
    let _ = instrumentation_state_slot(
        &state_namespace,
        event.idempotency_key(),
        InstrumentationStateOwner::default(),
    );
}

fn release_terminal_state(event: &InstrumentationEvent) {
    use InstrumentationEvent::*;
    if event.is_terminal() {
        release_all_instrumentation_state(event.idempotency_key());
    }
    match event {
        StepAttemptCompleted(e) => release_all_instrumentation_attempt_state(&e.scope.attempt_id),
        StepAttemptFailed(e) => release_all_instrumentation_attempt_state(&e.scope.attempt_id),
        SessionCompleted(e) => release_all_instrumentation_turn_state(&e.session_id, None),
        SessionFailed(e) => release_all_instrumentation_turn_state(&e.session_id, None),
        TurnCancelled(e) => release_all_instrumentation_turn_state(&e.session_id, Some(&e.turn_id)),
        TurnFailed(e) => release_all_instrumentation_turn_state(&e.session_id, Some(&e.turn_id)),
        _ => {}
    }
}

fn normalize_dispatch_groups(input: InstrumentationHooksInput) -> InstrumentationDispatchGroups {
    match input {
        InstrumentationHooksInput::Groups(groups) => groups,
        InstrumentationHooksInput::Flat(providers) => InstrumentationDispatchGroups {
            serial_before: providers
                .into_iter()
                .enumerate()
                .map(|(index, mut provider)| {
                    if provider.name.is_empty() {
                        provider.name = format!("provider-{index}");
                    }
                    provider
                })
                .collect(),
            parallel: Vec::new(),
            serial_after: Vec::new(),
        },
    }
}

#[cfg(test)]
#[path = "tool_error_content_tests.rs"]
mod tool_error_content_tests;

#[cfg(test)]
#[path = "model_abandoned_dispatch_tests.rs"]
mod model_abandoned_tests;
