//! The `/traces` store `adam dev` hands the TUI: `adam-tracing`'s local `.adam/traces/v1` spool
//! (eve's `cli/dev/tui/traces/trace-store.ts` over `tracing/local-trace-reader.ts`), projected
//! onto `adam-tui`'s [`adam_tui::trace_store`] shapes (the TUI may not depend on
//! `adam-tracing` directly).

use std::collections::BTreeMap;
use std::path::PathBuf;

use adam_tracing::local_trace_reader as reader;
use adam_tui::trace_store::{
    LocalTrace, LocalTraceSpan, LocalTraceSpanEvent, TraceFuture, TraceStore, TraceStoreEntry,
};

/// Reads the local trace spool under one application root.
#[derive(Clone, Debug)]
pub struct LocalSpoolTraceStore {
    app_root: PathBuf,
}

impl LocalSpoolTraceStore {
    /// A store over `<app_root>/.adam/traces`.
    #[must_use]
    pub fn new(app_root: impl Into<PathBuf>) -> Self {
        Self {
            app_root: app_root.into(),
        }
    }
}

fn attributes(map: &serde_json::Map<String, serde_json::Value>) -> BTreeMap<String, String> {
    map.iter()
        .map(|(key, value)| {
            let text = match value {
                serde_json::Value::String(text) => text.clone(),
                other => other.to_string(),
            };
            (key.clone(), text)
        })
        .collect()
}

fn nanos(value: u128) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

/// OpenTelemetry JS `SpanKind` numbering, which the TUI's span shape keeps.
fn span_kind(kind: Option<&str>) -> Option<u8> {
    let kind = kind?;
    if let Ok(number) = kind.parse::<u8>() {
        return Some(number);
    }
    match kind.to_ascii_lowercase().as_str() {
        "internal" => Some(0),
        "server" => Some(1),
        "client" => Some(2),
        "producer" => Some(3),
        "consumer" => Some(4),
        _ => None,
    }
}

/// OpenTelemetry JS `SpanStatusCode`: unset 0, ok 1, error 2.
fn status_code(code: &str) -> u8 {
    if let Ok(number) = code.parse::<u8>() {
        return number;
    }
    match code.to_ascii_lowercase().as_str() {
        "ok" => 1,
        "error" => 2,
        _ => 0,
    }
}

fn project_span(span: reader::LocalTraceSpan) -> LocalTraceSpan {
    LocalTraceSpan {
        attributes: attributes(&span.attributes),
        end_time_ns: nanos(span.end_time_ns),
        events: span
            .events
            .iter()
            .map(|event| LocalTraceSpanEvent {
                attributes: attributes(&event.attributes),
                name: event.name.clone(),
                time_ns: nanos(event.time_ns),
            })
            .collect(),
        kind: span_kind(span.kind.as_deref()),
        name: span.name,
        parent_span_id: span.parent_span_id,
        scope: span.scope,
        span_id: span.span_id,
        start_time_ns: nanos(span.start_time_ns),
        status_code: status_code(&span.status_code),
        status_message: span.status_message,
        trace_id: span.trace_id,
    }
}

/// Projects one `adam-tracing` trace onto the TUI's shape.
#[must_use]
pub fn project_trace(trace: reader::LocalTrace) -> LocalTrace {
    LocalTrace {
        agent_name: trace.agent_name,
        end_time_ns: nanos(trace.end_time_ns),
        conversation_id: trace.conversation_id,
        conversation_ids: trace.conversation_ids,
        spans: trace.spans.into_iter().map(project_span).collect(),
        start_time_ns: nanos(trace.start_time_ns),
        trace_id: trace.trace_id,
    }
}

impl TraceStore for LocalSpoolTraceStore {
    fn list(&self) -> TraceFuture<'_, Vec<TraceStoreEntry>> {
        Box::pin(async move {
            let ids = reader::list_local_trace_ids(&self.app_root)
                .await
                .unwrap_or_default();
            let mut entries = Vec::new();
            for trace_id in ids {
                let Ok(Some(modified)) =
                    reader::read_local_trace_activity(&self.app_root, &trace_id).await
                else {
                    continue;
                };
                let last_activity_ms = modified
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
                    .unwrap_or(0);
                entries.push(TraceStoreEntry {
                    trace_id,
                    last_activity_ms,
                });
            }
            entries.sort_by(|left, right| {
                right
                    .last_activity_ms
                    .cmp(&left.last_activity_ms)
                    .then_with(|| left.trace_id.cmp(&right.trace_id))
            });
            entries
        })
    }

    fn read<'a>(&'a self, trace_id: &'a str) -> TraceFuture<'a, Option<LocalTrace>> {
        Box::pin(async move {
            reader::read_local_trace(&self.app_root, trace_id)
                .await
                .ok()
                .flatten()
                .map(project_trace)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn span_kinds_and_status_codes_follow_the_opentelemetry_js_numbering() {
        assert_eq!(span_kind(Some("Internal")), Some(0));
        assert_eq!(span_kind(Some("CLIENT")), Some(2));
        assert_eq!(span_kind(Some("3")), Some(3));
        assert_eq!(span_kind(None), None);
        assert_eq!(status_code("unset"), 0);
        assert_eq!(status_code("ok"), 1);
        assert_eq!(status_code("error"), 2);
    }

    #[tokio::test]
    async fn an_empty_spool_lists_nothing() {
        let root = tempfile::tempdir().expect("tempdir");
        let store = LocalSpoolTraceStore::new(root.path());
        assert!(store.list().await.is_empty());
        assert!(
            store
                .read("0123456789abcdef0123456789abcdef")
                .await
                .is_none()
        );
    }
}
