//! Boot-time installation: what `crates/adam/src/serve.rs` calls.
//!
//! [`boot_instrumentation`] is the composition of the compiled `instrumentation/<n>.*` slots into
//! a process runtime, and [`install_runtime_session_instrumentation`] is what makes every durable
//! turn step bind itself to it.
//!
//! eve registers providers at run time into a `globalThis` slot registry with async `setup`
//! contexts, Vercel/Agent Runs seeding and later-file disables (`instrumentation/providers.ts`,
//! tested by `instrumentation/providers.test.ts`); adam links `instrumentation/<n>.rs` exports at
//! compile time and [`boot_instrumentation`] composes them once, so the registry cases have no
//! counterpart. This also covers `instrumentation/providers-production.scenario.test.ts`'s "keeps
//! authored local traces inert beside Agent Runs" (Vercel `agent-runs()` seeding on `VERCEL_ENV`)
//! and `instrumentation/providers.integration.test.ts`'s "awaits setup in slot order while event
//! handlers overlap" (the registry's async-setup-ordering/event-overlap semantics): both are the
//! same run-time registry architecture with nothing to port against.
//!
//! `instrumentation/providers-local.scenario.test.ts`'s single case ("registers default local
//! traces and an authored destination in one pipeline") is *not* part of that architectural
//! carve-out: eve's `seedInstrumentationProviders` unconditionally seeds a `"local"` registry slot
//! whenever the dev worker app root env var is set, before any authored slot registers, so the
//! zero-config local trace store and an author's own OTel destination end up merged into the same
//! pipeline. [`boot_instrumentation`] ports this by folding a local-traces destination into
//! `exports` up front whenever `development` is set and nothing already declares one, so the rest
//! of the function (providers/`collect_otel_pipeline`/`install_instrumentation_runtime`) treats it
//! like any other declared destination. See `combines_local_traces_with_an_authored_destination_in_development`
//! in `tests/span_tree.rs`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use adam_definitions::{BoxFuture, Export};
use adam_instrumentation::provider::{as_instrumentation_provider, is_instrumentation_disabled};
use adam_session::session::instrumentation::{
    BindSessionInstrumentationInput, BindTerminalSessionEventInput, BoundSessionInstrumentation,
    BoundTerminalSessionEvent, PublishBackgroundTaskSettlementsInput,
    SessionInstrumentationInstaller, install_session_instrumentation,
};
use adam_tracing::local_traces::{
    RealLocalTracesProcessor, create_local_traces_processor, resolve_local_traces_export_policy,
};
use adam_tracing::otel_declaration::{
    OtelIntegrationOptions, OtelOptions, as_otel_declaration, as_otel_integration,
    collect_otel_pipeline, otel, otel_integration,
};

use crate::harness_instrumentation::HarnessStepInstrumentation;
use crate::install_instrumentation_runtime::{
    InstallInstrumentationRuntimeInput, install_instrumentation_runtime,
};
use crate::local_instrumentation_runtime::local_trace_policy;
use crate::runtime::{
    InstrumentationRuntime, StepInstrumentationInput, bind_session_instrumentation,
};
use crate::session_sink::SessionInstrumentationSink;

/// `boot_instrumentation`'s input.
pub struct BootInstrumentationInput {
    /// Every value the compiled `instrumentation/<n>.*` slots exported, in slot order.
    pub exports: Vec<Export>,
    pub framework_version: String,
    pub service_name: String,
    /// Where the local `.adam/traces` store lives.
    pub app_root: PathBuf,
    /// `--dev`: the local trace store is folded in as a zero-config destination alongside
    /// whatever else is declared (or on its own, with nothing declared).
    pub development: bool,
    pub env: HashMap<String, String>,
}

/// Installs the process instrumentation runtime from the compiled instrumentation slots.
///
/// Returns `None` when the agent explicitly disabled instrumentation and nothing else declared
/// anything: no bus, no spans, no cost.
pub fn boot_instrumentation(
    input: BootInstrumentationInput,
) -> Option<Arc<InstrumentationRuntime>> {
    let disabled = input.exports.iter().any(is_instrumentation_disabled);
    let mut exports = input.exports;
    // eve's `seedInstrumentationProviders` unconditionally seeds a `"local"` registry slot
    // whenever the dev worker app root env var is set, before any authored slot registers; an
    // author's own destination named `"local"` (or their own `otel()` singleton) still wins.
    let local_spool = if input.development && !disabled {
        let already_declared = exports
            .iter()
            .filter_map(as_otel_integration)
            .any(|integration| integration.name == "local");
        if already_declared {
            None
        } else {
            let spool = Arc::new(create_local_traces_processor(
                Some(input.app_root.clone()),
                &input.env,
            ));
            if !exports
                .iter()
                .any(|export| as_otel_declaration(export).is_some())
            {
                exports.push(otel(OtelOptions {
                    trace_policy: Some(local_trace_policy()),
                    ..Default::default()
                }));
            }
            exports.push(otel_integration(
                "local",
                OtelIntegrationOptions {
                    export_policy: resolve_local_traces_export_policy(Vec::new(), &input.env),
                    span_processors: vec![
                        spool.clone() as Arc<dyn opentelemetry_sdk::trace::SpanProcessor>
                    ],
                    ..Default::default()
                },
            ));
            Some(spool)
        }
    } else {
        None
    };

    let providers: Vec<_> = exports
        .iter()
        .filter_map(as_instrumentation_provider)
        .cloned()
        .collect();
    let collected = match collect_otel_pipeline(&exports) {
        Ok(collected) => collected,
        Err(error) => {
            tracing::error!(%error, "instrumentation declared an invalid OpenTelemetry pipeline");
            return None;
        }
    };

    if !collected.declared && providers.is_empty() {
        return None;
    }

    let runtime_context_resolvers = collected.runtime_context_resolvers.clone();
    let runtime = install_instrumentation_runtime(InstallInstrumentationRuntimeInput {
        collected,
        framework_version: input.framework_version,
        providers,
        runtime_context_resolvers,
        service_name: input.service_name,
        conversation_release: local_spool
            .map(|spool: Arc<RealLocalTracesProcessor>| vec![spool])
            .unwrap_or_default(),
    });
    install_runtime_session_instrumentation();
    Some(runtime)
}

/// Makes every durable turn step bind itself to the installed process runtime.
pub fn install_runtime_session_instrumentation() {
    install_session_instrumentation(Arc::new(RuntimeSessionInstrumentationInstaller));
}

/// Binds the process runtime to one durable turn step.
pub struct RuntimeSessionInstrumentationInstaller;

impl SessionInstrumentationInstaller for RuntimeSessionInstrumentationInstaller {
    fn bind_standalone_tool(
        &self,
        input: adam_session::session::instrumentation::BindStandaloneToolInput<'_>,
    ) -> Option<Arc<dyn adam_session::session::instrumentation::StandaloneToolInstrumentation>>
    {
        crate::standalone_tool::bind(input)
    }

    fn initialize_session(
        &self,
        agent_name: &str,
        ctx: &mut adam_context::ContextContainer,
    ) -> adam_protocol::instrumentation::InstrumentationDecision {
        crate::session_init::initialize_session_instrumentation(agent_name, ctx)
    }

    fn bind<'a>(
        &'a self,
        input: BindSessionInstrumentationInput<'a>,
    ) -> BoxFuture<'a, BoundSessionInstrumentation> {
        Box::pin(async move {
            let Some(execution) = bind_session_instrumentation(
                input.ctx,
                input.agent_name,
                input.root_session_id,
                input.session_id,
            ) else {
                return BoundSessionInstrumentation::default();
            };
            let session = execution.prepare_execution();
            let scope = session
                .begin_step(StepInstrumentationInput {
                    environment: input.environment.to_string(),
                    adam_version: input.adam_version.to_string(),
                    has_input: input.has_input,
                    session_id: input.session_id.to_string(),
                    session_state: input.session_state.cloned(),
                })
                .await;
            let sink = SessionInstrumentationSink::new();
            sink.install(scope.event_publisher());
            let session_state_patch = scope.session_state_patch();
            let finish_scope = scope.clone();
            let finish_sink = sink.clone();
            BoundSessionInstrumentation {
                harness: Some(Arc::new(HarnessStepInstrumentation::new(scope))),
                extensions: Some(sink),
                session_state_patch,
                finish: Some(Arc::new(move || {
                    finish_sink.clear();
                    finish_scope.finish();
                })),
            }
        })
    }

    /// `settleBackgroundTaskActions`: bind, publish the settlements, flush.
    fn publish_background_task_settlements<'a>(
        &'a self,
        input: PublishBackgroundTaskSettlementsInput<'a>,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let Some(execution) = bind_session_instrumentation(
                input.ctx,
                input.agent_name,
                input.root_session_id,
                input.session_id,
            ) else {
                return false;
            };
            // The action correlation lives in the session's ambient context
            // (`contextStorage.run(ctx, ...)`).
            adam_context::container::scoped(
                input.ctx.clone(),
                execution.publish_background_task_settlements(input.accepted_at_ms, input.views),
            )
            .await;
            execution.flush().await;
            true
        })
    }

    /// `emitTerminalSessionEvent`'s binding: `bindSessionInstrumentation(...)` then
    /// `createHandleEvent({ handleEvent, turnId })`, flushed after the event.
    fn bind_terminal_session_event(
        &self,
        input: BindTerminalSessionEventInput<'_>,
    ) -> Option<BoundTerminalSessionEvent> {
        let execution = bind_session_instrumentation(
            input.ctx,
            input.agent_name,
            input.root_session_id,
            input.session_id,
        )?;
        let handle_event = execution
            .create_handle_event(
                Some(input.handle_event.clone()),
                input.turn_id.map(str::to_string),
            )
            .unwrap_or(input.handle_event);
        let execution = Arc::new(execution);
        Some(BoundTerminalSessionEvent {
            handle_event,
            flush: Arc::new(move || {
                let execution = Arc::clone(&execution);
                Box::pin(async move { execution.flush().await })
            }),
        })
    }
}
