//! Installing the process instrumentation runtime around a collected pipeline
//! (`tracing/install-instrumentation-runtime.ts`).
//!
//! `adam dev`'s zero-config default and an authored `agent/instrumentation/` directory differ
//! only in where the declared values came from. A directory that declared no OpenTelemetry still
//! gets a bus: its providers see every event, they just have no spans to hang them on.

use std::sync::Arc;

use adam_context::keys::CONVERSATION_ID_KEY;
use adam_context::{ContextReaderExt, current_context};
use adam_instrumentation::dispatch::{
    CreateInstrumentationHooksOptions, create_instrumentation_hooks,
};
use adam_instrumentation::lifecycle::{
    InstrumentationDispatchGroups, InstrumentationEventKind, InstrumentationHooksInput,
    InstrumentationProviderDefinition,
};
use adam_tracing::agent_span_id_generator::AgentSpanIdGenerator;
use adam_tracing::conversation_context::read_conversation_id;
use adam_tracing::local_traces::{LocalTracesProcessor, RealLocalTracesProcessor};
use adam_tracing::otel_declaration::{CollectedOtel, RuntimeContextResolver};
use adam_tracing::otel_registration::{RegisteredOtelPipeline, register_otel_pipeline};

use crate::agent_otel_provider::{
    AgentOtelInstrumentationInput, create_agent_otel_instrumentation,
};
use crate::agent_trace_context_store::ContextAgentTraceStateStore;
use crate::dev_environment::resolve_instrumentation_environment;
use crate::runtime::{FlushFn, InstrumentationRuntime, NoInstrumentationContextRunner};
use crate::runtime_global::register_instrumentation_runtime;

/// `installInstrumentationRuntime`'s input.
pub struct InstallInstrumentationRuntimeInput {
    pub collected: CollectedOtel,
    pub framework_version: String,
    pub providers: Vec<InstrumentationProviderDefinition>,
    pub runtime_context_resolvers: Vec<RuntimeContextResolver>,
    pub service_name: String,
    /// Processors that track which conversation owns which trace and must be told when that
    /// conversation is done.
    ///
    /// eve discovers these by duck-typing every processor on the collected pipeline
    /// (`hasConversationRelease`). adam's `otel_integration()` wraps each declared processor in a
    /// private content-filtering processor before the pipeline ever sees it, so the wrapped
    /// instance is unreachable from outside `adam-tracing`; the caller that *built* the spool
    /// passes it here instead. [`crate::local_instrumentation_runtime`] is the only such caller.
    pub conversation_release: Vec<Arc<RealLocalTracesProcessor>>,
}

/// Installs the process instrumentation runtime around a collected pipeline.
pub fn install_instrumentation_runtime(
    input: InstallInstrumentationRuntimeInput,
) -> Arc<InstrumentationRuntime> {
    let mut serial_before: Vec<InstrumentationProviderDefinition> = Vec::new();
    let mut serial_after: Vec<InstrumentationProviderDefinition> = Vec::new();
    let mut otel_runtime: Option<Arc<RegisteredOtelPipeline>> = None;
    let mut flush_settled_invocations: Option<FlushFn> = None;
    let mut prepare_session_trace = None;
    let mut prepare_turn_trace = None;
    let mut run_in_context: Arc<dyn crate::runtime::InstrumentationContextRunner> =
        Arc::new(NoInstrumentationContextRunner);
    let mut id_generator: Option<Arc<AgentSpanIdGenerator>> = None;

    if input.collected.declared {
        let registered = Arc::new(register_otel_pipeline(
            &input.collected.pipeline,
            &input.service_name,
        ));
        id_generator = Some(registered.id_generator.clone());
        let samples = registered.clone();
        let agent_otel = create_agent_otel_instrumentation(AgentOtelInstrumentationInput {
            environment: resolve_instrumentation_environment(),
            framework_version: input.framework_version.clone(),
            id_generator: registered.id_generator.clone(),
            record_inputs: input.collected.settings.record_inputs,
            record_outputs: input.collected.settings.record_outputs,
            samples_trace: Some(Arc::new(move |trace_id, operation| {
                samples.samples_trace(trace_id, operation)
            })),
            state_store: Arc::new(ContextAgentTraceStateStore::new()),
            tracer: registered.tracer("eve.agent", &input.framework_version),
            trace_policy: input.collected.settings.trace_policy.clone(),
        });
        // The span must exist before authored providers observe the lifecycle event.
        let mut hook = agent_otel.hook;
        hook.state_namespace = Some("internal:otel".to_string());
        flush_settled_invocations = Some(agent_otel.flush_settled_invocations.clone());
        prepare_session_trace = Some(agent_otel.prepare_session_trace);
        prepare_turn_trace = Some(agent_otel.prepare_turn_trace);
        run_in_context = agent_otel.run_in_context;
        serial_before.push(hook);
        otel_runtime = Some(registered);

        if !input.conversation_release.is_empty() {
            serial_after.push(session_release_provider(
                input
                    .conversation_release
                    .iter()
                    .map(|processor| processor.clone() as Arc<dyn LocalTracesProcessor>)
                    .collect(),
            ));
        }
    }

    let memory_operations =
        otel_runtime.is_some() || input.providers.iter().any(has_memory_operation_handler);
    let all_providers: Vec<InstrumentationProviderDefinition> = serial_before
        .iter()
        .chain(input.providers.iter())
        .chain(serial_after.iter())
        .cloned()
        .collect();

    let hooks = create_instrumentation_hooks(
        InstrumentationHooksInput::Groups(InstrumentationDispatchGroups {
            serial_before: serial_before.clone(),
            parallel: input.providers.clone(),
            serial_after: serial_after.clone(),
        }),
        CreateInstrumentationHooksOptions::default(),
    );

    let flush_providers = all_providers.clone();
    let flush_otel = otel_runtime.clone();
    let force_flush: FlushFn = Arc::new(move || {
        let providers = flush_providers.clone();
        let otel = flush_otel.clone();
        Box::pin(async move {
            settle_all(&providers, Drain::Flush).await;
            if let Some(otel) = otel
                && let Err(error) = otel.force_flush().await
            {
                tracing::warn!(%error, "instrumentation drain failed");
            }
        })
    });

    let shutdown_providers = all_providers;
    let shutdown_otel = otel_runtime.clone();
    let shutdown_once: Arc<tokio::sync::OnceCell<()>> = Arc::new(tokio::sync::OnceCell::new());
    let shutdown: FlushFn = Arc::new(move || {
        let providers = shutdown_providers.clone();
        let otel = shutdown_otel.clone();
        let once = shutdown_once.clone();
        Box::pin(async move {
            once.get_or_init(|| async move {
                settle_all(&providers, Drain::Shutdown).await;
                if let Some(otel) = otel
                    && let Err(error) = otel.shutdown().await
                {
                    tracing::warn!(%error, "instrumentation drain failed");
                }
            })
            .await;
        })
    });

    let samples_trace: Option<adam_tracing::agent_span_contract::SamplesTraceFn> =
        otel_runtime.clone().map(|otel| {
            Arc::new(
                move |trace_id: &str,
                      operation: Option<
                    &adam_tracing::agent_span_contract::AgentSamplingOperation,
                >| { otel.samples_trace(trace_id, operation) },
            ) as adam_tracing::agent_span_contract::SamplesTraceFn
        });

    register_instrumentation_runtime(Arc::new(InstrumentationRuntime::new(
        flush_settled_invocations,
        force_flush,
        hooks,
        Some(id_generator.unwrap_or_else(|| Arc::new(AgentSpanIdGenerator::new()))),
        memory_operations,
        otel_runtime.is_some(),
        prepare_session_trace,
        prepare_turn_trace,
        input
            .collected
            .declared
            .then(|| input.collected.settings.clone()),
        input.runtime_context_resolvers,
        run_in_context,
        samples_trace,
        shutdown,
    )))
}

fn has_memory_operation_handler(provider: &InstrumentationProviderDefinition) -> bool {
    provider
        .events
        .contains_key(&InstrumentationEventKind::MemoryOperationStarted)
        || provider
            .events
            .contains_key(&InstrumentationEventKind::MemoryOperationCompleted)
        || provider
            .events
            .contains_key(&InstrumentationEventKind::MemoryOperationFailed)
}

/// Releases a local trace store's hold on a conversation once its root session settles
/// (`sessionReleaseProvider`).
fn session_release_provider(
    processors: Vec<Arc<dyn LocalTracesProcessor>>,
) -> InstrumentationProviderDefinition {
    let mut events = std::collections::HashMap::new();
    for kind in [
        InstrumentationEventKind::SessionCompleted,
        InstrumentationEventKind::SessionFailed,
    ] {
        let processors = processors.clone();
        let handler: adam_instrumentation::lifecycle::InstrumentationEventHandler =
            Arc::new(move |event, _ctx| {
                let processors = processors.clone();
                Box::pin(async move {
                    let session_id = match &event {
                        adam_instrumentation::lifecycle::InstrumentationEvent::SessionCompleted(
                            e,
                        ) => e.session_id.clone(),
                        adam_instrumentation::lifecycle::InstrumentationEvent::SessionFailed(e) => {
                            e.session_id.clone()
                        }
                        _ => return,
                    };
                    let conversation_id = current_context()
                        .and_then(|ctx| {
                            let guard = ctx.lock();
                            guard.get(&CONVERSATION_ID_KEY).cloned()
                        })
                        .as_deref()
                        .and_then(|value| read_conversation_id(Some(value)))
                        .unwrap_or_else(|| session_id.clone());
                    if conversation_id != session_id {
                        return;
                    }
                    for processor in &processors {
                        processor.release_conversation(&conversation_id);
                    }
                })
            });
        events.insert(kind, handler);
    }
    InstrumentationProviderDefinition {
        name: "eve.conversation-release".to_string(),
        state_namespace: Some("internal:conversation-release".to_string()),
        project_event: None,
        trace_policy: None,
        events,
        flush: None,
        shutdown: None,
    }
}

#[derive(Clone, Copy)]
enum Drain {
    Flush,
    Shutdown,
}

/// One failing drain must not take the others or the step awaiting them with it (`settleAll`).
async fn settle_all(providers: &[InstrumentationProviderDefinition], drain: Drain) {
    let futures = providers.iter().filter_map(|provider| {
        let operation = match drain {
            Drain::Flush => provider.flush.clone(),
            Drain::Shutdown => provider.shutdown.clone(),
        }?;
        Some(async move { operation().await })
    });
    futures::future::join_all(futures).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_provider_without_memory_handlers_does_not_enable_memory_operations() {
        let provider = InstrumentationProviderDefinition {
            name: "p".into(),
            ..Default::default()
        };
        assert!(!has_memory_operation_handler(&provider));
    }

    #[test]
    fn a_memory_handler_enables_memory_operations() {
        let mut provider = InstrumentationProviderDefinition {
            name: "p".into(),
            ..Default::default()
        };
        provider.events.insert(
            InstrumentationEventKind::MemoryOperationStarted,
            Arc::new(|_event, _ctx| Box::pin(async {})),
        );
        assert!(has_memory_operation_handler(&provider));
    }
}
