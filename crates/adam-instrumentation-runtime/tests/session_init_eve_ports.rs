//! 1:1 port of eve's `instrumentation/session-init.test.ts`.
//!
//! eve's case stubs `EVE_DEV` with `vi.stubEnv`. A process-env write is only safe when nothing
//! else in the process reads the environment concurrently, so this case lives in its own test
//! binary and is its only test.

use std::sync::Arc;

use adam_context::ContextContainer;
use adam_context::ContextReaderExt;
use adam_context::keys::{
    AUTH_KEY, CHANNEL_INSTRUMENTATION_KEY, ChannelInstrumentationProjection, MODE_KEY,
    SESSION_TRACE_SEED_KEY,
};
use adam_instrumentation::dispatch::{
    CreateInstrumentationHooksOptions, create_instrumentation_hooks,
};
use adam_instrumentation::lifecycle::InstrumentationTraceSeed;
use adam_instrumentation::trace_policy::{TraceCapturePolicy, TracePolicyDecision};
use adam_instrumentation_runtime::{
    InstrumentationRuntime, NoInstrumentationContextRunner, initialize_session_instrumentation,
    register_instrumentation_runtime, reset_instrumentation_runtime,
};
use adam_protocol::RunMode;
use adam_protocol::conversation::ConversationEnvironment;
use adam_protocol::instrumentation::InstrumentationDecision;
use adam_protocol::session::SessionAuthContext;
use adam_tracing::agent_span_id_generator::AgentSpanIdGenerator;
use adam_tracing::otel_declaration::OtelHarnessSettings;

fn create_runtime(trace_policy: TraceCapturePolicy) -> InstrumentationRuntime {
    InstrumentationRuntime::new(
        None,
        Arc::new(|| Box::pin(async {})),
        create_instrumentation_hooks(
            Vec::new().into(),
            CreateInstrumentationHooksOptions::default(),
        ),
        Some(Arc::new(AgentSpanIdGenerator::new())),
        false,
        false,
        Some(Arc::new(|_event| {
            Box::pin(async {
                InstrumentationTraceSeed {
                    span_id: String::new(),
                    trace_flags: 0,
                    trace_id: String::new(),
                    decision: None,
                }
            })
        })),
        None,
        Some(OtelHarnessSettings {
            function_id: None,
            trace_channel_requests: false,
            trace_policy: Some(trace_policy),
            record_inputs: true,
            record_outputs: true,
        }),
        Vec::new(),
        Arc::new(NoInstrumentationContextRunner),
        None,
        Arc::new(|| Box::pin(async {})),
    )
}

#[test]
#[allow(clippy::disallowed_methods)]
fn reconstructs_a_legacy_conversation_from_session_context() {
    // SAFETY: this binary holds exactly one test, so no other thread reads the environment.
    unsafe { std::env::set_var("EVE_DEV", "1") };
    reset_instrumentation_runtime();
    let policy: TraceCapturePolicy = Arc::new(|trace| {
        Ok(
            if trace.environment == ConversationEnvironment::Development
                && trace.principal_type == "service"
            {
                TracePolicyDecision::AudienceAware
            } else {
                TracePolicyDecision::Drop
            },
        )
    });
    register_instrumentation_runtime(Arc::new(create_runtime(policy)));
    let mut ctx = ContextContainer::new();
    ctx.set(
        &CHANNEL_INSTRUMENTATION_KEY,
        ChannelInstrumentationProjection {
            channel_type: None,
            kind: "channel:test".into(),
            metadata: Default::default(),
        },
    );
    ctx.set(
        &AUTH_KEY,
        Some(SessionAuthContext {
            attributes: Default::default(),
            authenticator: "test".into(),
            issuer: None,
            principal_id: "service-1".into(),
            principal_type: "service".into(),
            subject: None,
        }),
    );
    ctx.set(&MODE_KEY, RunMode::Task);

    initialize_session_instrumentation("test-agent", &mut ctx);

    let decision = ctx
        .get(&SESSION_TRACE_SEED_KEY)
        .and_then(|seed| seed.decision);
    assert!(
        matches!(decision, Some(InstrumentationDecision::Record { .. })),
        "{decision:?}"
    );
    reset_instrumentation_runtime();
    // SAFETY: as above.
    unsafe { std::env::remove_var("EVE_DEV") };
}
