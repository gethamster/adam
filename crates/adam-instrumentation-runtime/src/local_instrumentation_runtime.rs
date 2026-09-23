//! The zero-config local OTel runtime an `adam dev` worker installs
//! (`tracing/local-instrumentation-runtime.ts`).

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use adam_instrumentation::trace_policy::{TraceCapturePolicy, TracePolicyDecision};
use adam_tracing::local_traces::{
    RealLocalTracesProcessor, create_local_traces_processor, resolve_local_traces_export_policy,
};
use adam_tracing::otel_declaration::{
    OtelIntegrationOptions, OtelOptions, collect_otel_pipeline, otel, otel_integration,
};

use crate::install_instrumentation_runtime::{
    InstallInstrumentationRuntimeInput, install_instrumentation_runtime,
};
use crate::runtime::InstrumentationRuntime;
use crate::runtime_global::get_instrumentation_runtime;

/// Zero-config local tracing admits every session in the development worker.
pub fn local_trace_policy() -> TraceCapturePolicy {
    Arc::new(|_trace| Ok(TracePolicyDecision::from(true)))
}

/// `installLocalInstrumentationRuntime`'s input.
pub struct InstallLocalInstrumentationRuntimeInput {
    pub app_root: PathBuf,
    pub framework_version: String,
    pub service_name: String,
    /// The process environment the local store reads its retention/content overrides from
    /// (`EVE_TRACES`, `EVE_TRACES_CONTENT`, ...). adam threads it explicitly so a test can drive
    /// the same code path without mutating the process environment.
    pub env: HashMap<String, String>,
}

/// Installs the zero-config local OTel runtime once in an `adam dev` worker.
pub fn install_local_instrumentation_runtime(
    input: InstallLocalInstrumentationRuntimeInput,
) -> Arc<InstrumentationRuntime> {
    if let Some(existing) = get_instrumentation_runtime() {
        return existing;
    }
    let spool = Arc::new(create_local_traces_processor(
        Some(input.app_root.clone()),
        &input.env,
    ));
    let collected = collect_otel_pipeline(&[
        otel(OtelOptions {
            trace_policy: Some(local_trace_policy()),
            ..Default::default()
        }),
        otel_integration(
            "local",
            OtelIntegrationOptions {
                export_policy: resolve_local_traces_export_policy(Vec::new(), &input.env),
                span_processors: vec![
                    spool.clone() as Arc<dyn opentelemetry_sdk::trace::SpanProcessor>
                ],
                ..Default::default()
            },
        ),
    ])
    .expect("the local pipeline declares `otel()` exactly once");
    install_instrumentation_runtime(InstallInstrumentationRuntimeInput {
        collected,
        framework_version: input.framework_version,
        providers: Vec::new(),
        runtime_context_resolvers: Vec::new(),
        service_name: input.service_name,
        conversation_release: vec![spool as Arc<RealLocalTracesProcessor>],
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_instrumentation::trace_policy::TraceCaptureContext;
    use adam_protocol::ChannelAudience;
    use adam_protocol::conversation::ConversationEnvironment;

    #[test]
    fn the_local_policy_admits_every_trace() {
        let policy = local_trace_policy();
        let decision = policy(&TraceCaptureContext {
            agent_name: "agent".into(),
            audience: ChannelAudience::Private,
            environment: ConversationEnvironment::Production,
            ..Default::default()
        });
        assert_eq!(decision, Ok(TracePolicyDecision::AudienceAware));
    }
}
