//! Built-in destinations authored code declares under `agent/instrumentation/`
//! (`public/instrumentation/otel.ts`).
//!
//! eve's `agentRuns()` wraps Vercel's managed "Agent Runs" tracing backend, enabled by default in
//! preview/production deployments on Vercel. adam's deploy target is a self-hosted binary (see the
//! plan), so there is no managed backend to wrap; [`crate::exporters::otlp_integration`] is the closest
//! equivalent authored surface (any OTLP-compatible collector, including a self-hosted one) and is
//! this crate's replacement for `agentRuns()`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use adam_definitions::Export;

use crate::local_traces::{create_local_traces_processor, resolve_local_traces_export_policy};
use crate::otel_declaration::{ManagedTraceOptions, OtelIntegrationOptions, otel_integration};

/// The local trace spool `adam dev` reads, as a destination (`localTraces`).
///
/// Export it from `agent/instrumentation/local.rs` to keep it alongside a hosted backend, or
/// export `disable_instrumentation()` from that file to turn it off. Omitting the file leaves
/// adam's default in place.
pub fn local_traces(
    app_root: Option<PathBuf>,
    env: &HashMap<String, String>,
    options: ManagedTraceOptions,
) -> Export {
    let processor = create_local_traces_processor(app_root, env);
    otel_integration(
        "local",
        OtelIntegrationOptions {
            export_policy: resolve_local_traces_export_policy(options.export_policy, env),
            span_processors: vec![Arc::new(processor)],
            ..Default::default()
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::otel_declaration::as_otel_integration;

    #[test]
    fn local_traces_declares_the_local_destination() {
        let export = local_traces(None, &HashMap::new(), ManagedTraceOptions::default());
        let integration = as_otel_integration(&export).expect("downcasts");
        assert_eq!(integration.name, "local");
        assert_eq!(integration.options.span_processors.len(), 1);
    }
}
