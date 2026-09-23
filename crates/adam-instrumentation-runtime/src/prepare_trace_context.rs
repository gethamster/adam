//! Native session/turn tracing prepared before the durable stream events
//! (`instrumentation/prepare-trace-context.ts`).

use adam_context::keys::{SESSION_TRACE_SEED_KEY, SessionTraceSeed};
use adam_context::{ContextContainer, current_context};
use adam_instrumentation::lifecycle::{
    InstrumentationParentLineage, InstrumentationPrincipalSummary,
    InstrumentationSessionStartedEvent, InstrumentationTraceContext, InstrumentationTraceSeed,
    InstrumentationTurnStartedEvent, session_idempotency_key, turn_idempotency_key,
};
use adam_protocol::ChannelAudience;
use adam_protocol::instrumentation::ForwardedTraceSeedState;
use adam_protocol::message::RuntimeTraceContext;
use adam_protocol::session::SessionTraceContext;

/// Projects a [`SessionTraceContext`] onto the untrusted-seed shape the shared forwarded-trace
/// helpers read (`ForwardedTraceSeedState`).
pub fn forwarded_seed_state(seed: &SessionTraceContext) -> ForwardedTraceSeedState {
    ForwardedTraceSeedState {
        decision: seed
            .decision
            .map(|decision| serde_json::to_value(decision).expect("decision serializes")),
        forwarded_trace_policy: seed
            .forwarded_trace_policy
            .map(|policy| serde_json::to_value(policy).expect("assertion serializes")),
        trace_flags: seed.trace_flags,
    }
}

/// The session identity half of [`PrepareTurnTraceContextInput`]
/// (`Omit<InstrumentationSessionStartedEvent, "idempotencyKey" | "type">`).
#[derive(Clone, Debug, Default)]
pub struct PrepareTraceSession {
    pub agent_name: Option<String>,
    pub channel_audience: Option<ChannelAudience>,
    pub channel_kind: Option<String>,
    pub channel_type: Option<String>,
    pub parent_lineage: Option<InstrumentationParentLineage>,
    pub parent_trace_context: Option<InstrumentationTraceContext>,
    pub root_session_id: String,
    pub schedule_id: Option<String>,
    pub session_id: String,
    pub title: Option<String>,
    pub trace_seed: Option<InstrumentationTraceSeed>,
}

/// The two principal summaries a `turn.started` carries.
#[derive(Clone, Debug, Default)]
pub struct PrepareTracePrincipals {
    pub current_principal: Option<InstrumentationPrincipalSummary>,
    pub initiator_principal: Option<InstrumentationPrincipalSummary>,
}

/// `PrepareTurnTraceContextInput`, minus the `instrumentation` field: the runtime is passed
/// separately because Rust cannot spread one struct into another.
pub struct PrepareTurnTraceContextInput {
    pub session: PrepareTraceSession,
    pub principals: PrepareTracePrincipals,
    pub sequence: u64,
    pub session_started: bool,
    pub trace_context: Option<RuntimeTraceContext>,
    /// Omit when preparing the session boundary before the first turn exists.
    pub turn_id: Option<String>,
}

/// What `prepare_turn_trace_context` needs off the process runtime: the two trace preparers.
pub trait TracePreparer: Send + Sync {
    fn prepare_session_trace<'a>(
        &'a self,
        event: InstrumentationSessionStartedEvent,
    ) -> Option<adam_definitions::BoxFuture<'a, InstrumentationTraceSeed>>;
    fn prepare_turn_trace<'a>(
        &'a self,
        event: InstrumentationTurnStartedEvent,
    ) -> Option<adam_definitions::BoxFuture<'a, InstrumentationTraceSeed>>;
}

pub async fn prepare_turn_trace_context(
    instrumentation: Option<&dyn TracePreparer>,
    input: PrepareTurnTraceContextInput,
) -> Option<RuntimeTraceContext> {
    let mut prepared: Option<InstrumentationTraceSeed> = None;
    let session = &input.session;

    if !input.session_started
        && let Some(instrumentation) = instrumentation
        && let Some(future) =
            instrumentation.prepare_session_trace(InstrumentationSessionStartedEvent {
                agent_name: session.agent_name.clone(),
                channel_audience: session.channel_audience,
                channel_kind: session.channel_kind.clone(),
                channel_type: session.channel_type.clone(),
                idempotency_key: session_idempotency_key(&session.session_id),
                parent_lineage: session.parent_lineage.clone(),
                parent_trace_context: session.parent_trace_context.clone(),
                root_session_id: session.root_session_id.clone(),
                schedule_id: session.schedule_id.clone(),
                session_id: session.session_id.clone(),
                title: session.title.clone(),
                trace_seed: session.trace_seed.clone(),
            })
    {
        prepared = Some(future.await);
    }

    if let Some(turn_id) = &input.turn_id
        && let Some(instrumentation) = instrumentation
        && let Some(future) = instrumentation.prepare_turn_trace(InstrumentationTurnStartedEvent {
            agent_name: session.agent_name.clone(),
            current_principal: input.principals.current_principal.clone(),
            idempotency_key: turn_idempotency_key(&session.session_id, turn_id),
            initiator_principal: input.principals.initiator_principal.clone(),
            parent_lineage: session.parent_lineage.clone(),
            parent_trace_context: session.parent_trace_context.clone(),
            root_session_id: session.root_session_id.clone(),
            sequence: input.sequence,
            session_id: session.session_id.clone(),
            turn_id: turn_id.clone(),
        })
    {
        prepared = Some(future.await);
    }

    if session.trace_seed.is_none()
        && let Some(prepared) = &prepared
        && prepared.decision.is_some()
        && let Some(ctx) = current_context()
    {
        ctx.lock()
            .set(&SESSION_TRACE_SEED_KEY, trace_seed_to_context(prepared));
    }

    input
        .trace_context
        .or_else(|| prepared.map(|seed| seed_to_runtime_trace_context(&seed)))
}

/// Writes one prepared seed onto a context container directly, for callers that hold the
/// container rather than running inside its ambient scope.
pub fn store_trace_seed(context: &mut ContextContainer, seed: &InstrumentationTraceSeed) {
    context.set(&SESSION_TRACE_SEED_KEY, trace_seed_to_context(seed));
}

fn trace_seed_to_context(seed: &InstrumentationTraceSeed) -> SessionTraceSeed {
    SessionTraceContext {
        decision: seed.decision,
        forwarded_trace_policy: None,
        span_id: seed.span_id.clone(),
        trace_flags: seed.trace_flags,
        trace_id: seed.trace_id.clone(),
    }
}

fn seed_to_runtime_trace_context(seed: &InstrumentationTraceSeed) -> RuntimeTraceContext {
    RuntimeTraceContext {
        is_remote: None,
        span_id: seed.span_id.clone(),
        trace_flags: seed.trace_flags,
        trace_id: seed.trace_id.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct NoPreparer;

    impl TracePreparer for NoPreparer {
        fn prepare_session_trace<'a>(
            &'a self,
            _event: InstrumentationSessionStartedEvent,
        ) -> Option<adam_definitions::BoxFuture<'a, InstrumentationTraceSeed>> {
            None
        }
        fn prepare_turn_trace<'a>(
            &'a self,
            _event: InstrumentationTurnStartedEvent,
        ) -> Option<adam_definitions::BoxFuture<'a, InstrumentationTraceSeed>> {
            None
        }
    }

    #[tokio::test]
    async fn a_runtime_without_preparers_passes_the_caller_trace_context_through() {
        let existing = RuntimeTraceContext {
            is_remote: None,
            span_id: "0000000000000001".into(),
            trace_flags: 1,
            trace_id: "00000000000000000000000000000001".into(),
        };
        let resolved = prepare_turn_trace_context(
            Some(&NoPreparer),
            PrepareTurnTraceContextInput {
                session: PrepareTraceSession {
                    root_session_id: "s".into(),
                    session_id: "s".into(),
                    ..Default::default()
                },
                principals: PrepareTracePrincipals::default(),
                sequence: 1,
                session_started: false,
                trace_context: Some(existing.clone()),
                turn_id: Some("t".into()),
            },
        )
        .await;
        assert_eq!(resolved, Some(existing));
    }

    // -- 1:1 ports of eve's `instrumentation/prepare-trace-context.test.ts` ---------------

    use adam_context::ContextReaderExt;
    use adam_protocol::instrumentation::InstrumentationDecision;
    use std::sync::Mutex as StdMutex;

    /// Records every prepared event as JSON and answers each with `seed`.
    struct Recording {
        seed: InstrumentationTraceSeed,
        sessions: StdMutex<Vec<serde_json::Value>>,
        turns: StdMutex<Vec<serde_json::Value>>,
        prepares_turns: bool,
    }

    impl Recording {
        fn new(seed: InstrumentationTraceSeed, prepares_turns: bool) -> Self {
            Self {
                seed,
                sessions: StdMutex::default(),
                turns: StdMutex::default(),
                prepares_turns,
            }
        }
    }

    impl TracePreparer for Recording {
        fn prepare_session_trace<'a>(
            &'a self,
            event: InstrumentationSessionStartedEvent,
        ) -> Option<adam_definitions::BoxFuture<'a, InstrumentationTraceSeed>> {
            self.sessions
                .lock()
                .unwrap()
                .push(serde_json::to_value(&event).unwrap());
            Some(Box::pin(async move { self.seed.clone() }))
        }
        fn prepare_turn_trace<'a>(
            &'a self,
            event: InstrumentationTurnStartedEvent,
        ) -> Option<adam_definitions::BoxFuture<'a, InstrumentationTraceSeed>> {
            if !self.prepares_turns {
                return None;
            }
            self.turns
                .lock()
                .unwrap()
                .push(serde_json::to_value(&event).unwrap());
            Some(Box::pin(async move { self.seed.clone() }))
        }
    }

    fn seed(decision: Option<InstrumentationDecision>) -> InstrumentationTraceSeed {
        InstrumentationTraceSeed {
            trace_id: "1".repeat(32),
            span_id: "2".repeat(16),
            trace_flags: 1,
            decision,
        }
    }

    fn trace_context() -> RuntimeTraceContext {
        RuntimeTraceContext {
            is_remote: None,
            span_id: "2".repeat(16),
            trace_flags: 1,
            trace_id: "1".repeat(32),
        }
    }

    fn input(session: PrepareTraceSession, turn_id: Option<&str>) -> PrepareTurnTraceContextInput {
        PrepareTurnTraceContextInput {
            session,
            principals: PrepareTracePrincipals::default(),
            sequence: 0,
            session_started: false,
            trace_context: None,
            turn_id: turn_id.map(str::to_string),
        }
    }

    fn session_1() -> PrepareTraceSession {
        PrepareTraceSession {
            root_session_id: "session-1".into(),
            session_id: "session-1".into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn prepares_only_the_session_trace_when_turn_zero_does_not_exist_yet() {
        let preparer = Recording::new(seed(None), true);
        let trace = prepare_turn_trace_context(Some(&preparer), input(session_1(), None)).await;
        assert_eq!(trace, Some(trace_context()));
        assert_eq!(preparer.sessions.lock().unwrap().len(), 1);
        assert!(preparer.turns.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn reuses_session_parent_metadata_without_copying_the_seed_onto_a_turn_event() {
        let preparer = Recording::new(seed(None), true);
        let parent_lineage = InstrumentationParentLineage {
            call_id: "call-1".into(),
            session_id: "parent-session".into(),
            subagent_name: None,
            turn_id: "parent-turn".into(),
        };
        prepare_turn_trace_context(
            Some(&preparer),
            input(
                PrepareTraceSession {
                    agent_name: Some("child".into()),
                    channel_audience: Some(ChannelAudience::Private),
                    parent_lineage: Some(parent_lineage),
                    parent_trace_context: Some(trace_context()),
                    root_session_id: "root-session".into(),
                    session_id: "child-session".into(),
                    trace_seed: Some(seed(None)),
                    ..Default::default()
                },
                Some("turn-1"),
            ),
        )
        .await;

        let identity = serde_json::json!({
            "agentName": "child",
            "parentLineage": { "callId": "call-1", "sessionId": "parent-session", "turnId": "parent-turn" },
            "parentTraceContext": { "spanId": "2".repeat(16), "traceFlags": 1, "traceId": "1".repeat(32) },
            "rootSessionId": "root-session",
            "sessionId": "child-session",
        });
        let session = preparer.sessions.lock().unwrap()[0].clone();
        let turn = preparer.turns.lock().unwrap()[0].clone();
        for (key, value) in identity.as_object().unwrap() {
            assert_eq!(&session[key], value, "session {key}");
            assert_eq!(&turn[key], value, "turn {key}");
        }
        assert_eq!(
            session["traceSeed"],
            serde_json::json!({ "spanId": "2".repeat(16), "traceFlags": 1, "traceId": "1".repeat(32) })
        );
        assert_eq!(turn["turnId"], "turn-1");
        assert!(turn.get("traceSeed").is_none());
        assert!(turn.get("channelAudience").is_none());
    }

    #[tokio::test]
    async fn backfills_a_persisted_trace_decision_for_pre_seed_workflow_contexts() {
        let decision = InstrumentationDecision::Record {
            record_inputs: false,
            record_outputs: true,
        };
        let preparer = Recording::new(seed(Some(decision)), false);
        let context = adam_context::share(ContextContainer::new());
        adam_context::scoped(
            std::sync::Arc::clone(&context),
            prepare_turn_trace_context(Some(&preparer), input(session_1(), Some("turn-1"))),
        )
        .await;

        assert_eq!(
            context.lock().get(&SESSION_TRACE_SEED_KEY).cloned(),
            Some(SessionTraceContext {
                decision: Some(decision),
                forwarded_trace_policy: None,
                span_id: "2".repeat(16),
                trace_flags: 1,
                trace_id: "1".repeat(32),
            })
        );
    }

    #[tokio::test]
    async fn no_instrumentation_and_no_context_resolves_nothing() {
        let resolved = prepare_turn_trace_context(
            None,
            PrepareTurnTraceContextInput {
                session: PrepareTraceSession {
                    root_session_id: "s".into(),
                    session_id: "s".into(),
                    ..Default::default()
                },
                principals: PrepareTracePrincipals::default(),
                sequence: 1,
                session_started: false,
                trace_context: None,
                turn_id: None,
            },
        )
        .await;
        assert!(resolved.is_none());
    }
}
