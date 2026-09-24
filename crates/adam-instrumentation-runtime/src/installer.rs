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
use adam_tracing::otel_declaration::collect_otel_pipeline;

use crate::harness_instrumentation::HarnessStepInstrumentation;
use crate::install_instrumentation_runtime::{
    InstallInstrumentationRuntimeInput, install_instrumentation_runtime,
};
use crate::local_instrumentation_runtime::{
    InstallLocalInstrumentationRuntimeInput, install_local_instrumentation_runtime,
};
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
    /// `--dev`: with nothing declared, the local trace store is the zero-config default.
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
    let providers: Vec<_> = input
        .exports
        .iter()
        .filter_map(as_instrumentation_provider)
        .cloned()
        .collect();
    let collected = match collect_otel_pipeline(&input.exports) {
        Ok(collected) => collected,
        Err(error) => {
            tracing::error!(%error, "instrumentation declared an invalid OpenTelemetry pipeline");
            return None;
        }
    };

    let runtime = if !collected.declared && providers.is_empty() {
        if disabled || !input.development {
            return None;
        }
        // `adam dev`'s zero-config default: spool spans into `.adam/traces`.
        install_local_instrumentation_runtime(InstallLocalInstrumentationRuntimeInput {
            app_root: input.app_root,
            framework_version: input.framework_version,
            service_name: input.service_name,
            env: input.env,
        })
    } else {
        let runtime_context_resolvers = collected.runtime_context_resolvers.clone();
        install_instrumentation_runtime(InstallInstrumentationRuntimeInput {
            collected,
            framework_version: input.framework_version,
            providers,
            runtime_context_resolvers,
            service_name: input.service_name,
            conversation_release: Vec::new(),
        })
    };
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
    fn initialize_session(&self, agent_name: &str, ctx: &mut adam_context::ContextContainer) {
        crate::session_init::initialize_session_instrumentation(agent_name, ctx);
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
