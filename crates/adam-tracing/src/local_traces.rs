//! The local spool, as a span processor (`tracing/local-traces.ts`).
//!
//! Session liveness and retention live in here rather than in the runtime that installs it, so
//! nothing an author puts in the same processor list can see them -- and eve's accept filter
//! never reaches an author's exporters.

use std::any::Any;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use opentelemetry::Context;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{Span, SpanData, SpanProcessor};

use crate::agent_trace_span_processor::AgentTraceSpanProcessor;
use crate::local_trace_retention::{
    LocalTraceRetentionSettings, PruneLocalTraceStoreInput, prune_local_trace_store,
    resolve_local_trace_retention_settings,
};
use crate::local_trace_span_processor::LocalTraceSpanProcessor;

/// A [`SpanProcessor`] that additionally settles pending writes and releases one conversation's
/// active traces (`LocalTracesProcessor`).
///
/// `hasConversationRelease`'s duck-typed check becomes [`as_local_traces_processor`], since Rust
/// trait objects need an explicit downcast rather than a runtime method probe.
pub trait LocalTracesProcessor: SpanProcessor {
    fn release_conversation(&self, conversation_id: &str) -> bool;
    fn as_any(&self) -> &dyn Any;
}

/// Reports whether a processor tracks which conversation owns which trace, so eve can tell it
/// when that conversation is done (`hasConversationRelease`).
pub fn as_local_traces_processor(processor: &dyn Any) -> Option<&dyn LocalTracesProcessor> {
    processor
        .downcast_ref::<RealLocalTracesProcessor>()
        .map(|p| p as &dyn LocalTracesProcessor)
}

/// Writes JSON segments under `.adam/traces/v1`.
///
/// A processor with `app_root: None` keeps observing spans (so eve can still track which session
/// owns which trace) but writes nothing, matching eve's `EVE_TRACES=off`/production-with-no-
/// local-dir behavior (eve's `inertLocalTracesProcessor`).
pub struct RealLocalTracesProcessor {
    inner: AgentTraceSpanProcessor,
    app_root: Option<PathBuf>,
    retention: LocalTraceRetentionSettings,
}

impl std::fmt::Debug for RealLocalTracesProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RealLocalTracesProcessor")
            .finish_non_exhaustive()
    }
}

/// Creates the local spool (`createLocalTracesProcessor`). `app_root` is `None` for a
/// production-authored `otel()` with no local development directory to spool into.
pub fn create_local_traces_processor(
    app_root: Option<PathBuf>,
    env: &HashMap<String, String>,
) -> RealLocalTracesProcessor {
    let retention = resolve_local_trace_retention_settings(env);
    let children: Vec<Arc<dyn SpanProcessor>> = match (&app_root, retention.enabled) {
        (Some(root), true) => vec![Arc::new(LocalTraceSpanProcessor::new(root.clone()))],
        _ => Vec::new(),
    };
    let processor = RealLocalTracesProcessor {
        inner: AgentTraceSpanProcessor::new(children),
        app_root,
        retention,
    };
    // Startup sweep: a store left oversized by a killed prior process is bounded before this
    // process adds to it.
    processor.request_prune();
    processor
}

impl RealLocalTracesProcessor {
    fn request_prune(&self) {
        let (Some(app_root), true) = (&self.app_root, self.retention.enabled) else {
            return;
        };
        let app_root = app_root.clone();
        let active_trace_ids = self.inner.active_trace_ids();
        let retention = self.retention;
        tokio::spawn(async move {
            prune_local_trace_store(PruneLocalTraceStoreInput {
                app_root: &app_root,
                active_trace_ids: &active_trace_ids,
                max_age: retention.max_age,
                max_total_bytes: retention.max_total_bytes,
                retain_count: retention.retain_count,
                now: std::time::SystemTime::now(),
            })
            .await;
        });
    }
}

impl SpanProcessor for RealLocalTracesProcessor {
    fn on_start(&self, span: &mut Span, parent_context: &Context) {
        self.inner.on_start(span, parent_context);
    }

    fn on_end(&self, span: SpanData) {
        self.inner.on_end(span);
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()?;
        if self.inner.release_completed_traces() {
            self.request_prune();
        }
        Ok(())
    }

    fn shutdown_with_timeout(&self, timeout: std::time::Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn set_resource(&mut self, _resource: &Resource) {}
}

impl LocalTracesProcessor for RealLocalTracesProcessor {
    fn release_conversation(&self, conversation_id: &str) -> bool {
        // Settle pending segment writes before dropping liveness: a sweep already running reads
        // the same live set, so releasing first would expose the trace to eviction while it is
        // still being written.
        let _ = self.force_flush();
        let released = self.inner.release_conversation(conversation_id);
        if released {
            self.request_prune();
        }
        released
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Applies the local content environment override before authored policies
/// (`resolveLocalTracesExportPolicy`). `env["EVE_TRACES_CONTENT"] == "off"` redacts everything the
/// local store would otherwise spool, ahead of whatever an author's own policy adds.
pub fn resolve_local_traces_export_policy(
    export_policy: Vec<crate::span_export_policy::SpanExportPolicy>,
    env: &HashMap<String, String>,
) -> Vec<crate::span_export_policy::SpanExportPolicy> {
    if env.get("EVE_TRACES_CONTENT").map(String::as_str) != Some("off") {
        return export_policy;
    }
    let mut policies = vec![crate::span_export_policy::SpanExportPolicy {
        span: Some(Arc::new(|_span| {
            crate::span_export_policy::SpanExportDecision::Redact {
                inputs: true,
                outputs: true,
            }
        })),
        attribute: None,
    }];
    policies.extend(export_policy);
    policies
}

#[cfg(test)]
#[path = "local_traces_eve_ports.rs"]
mod eve_ports;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_processor_with_no_app_root_still_gets_constructed() {
        let processor = create_local_traces_processor(None, &HashMap::new());
        assert!(processor.app_root.is_none());
    }

    #[test]
    fn content_off_prepends_a_redact_everything_policy() {
        let mut env = HashMap::new();
        env.insert("EVE_TRACES_CONTENT".to_string(), "off".to_string());
        let policies = resolve_local_traces_export_policy(Vec::new(), &env);
        assert_eq!(policies.len(), 1);
    }

    #[test]
    fn content_not_off_leaves_the_authored_policy_untouched() {
        let policies = resolve_local_traces_export_policy(Vec::new(), &HashMap::new());
        assert!(policies.is_empty());
    }
}
