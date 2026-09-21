//! The trace-store seam behind `/traces` (eve's `cli/dev/tui/traces/trace-store.ts`, plus the
//! `LocalTrace` shape it reads from `tracing/local-trace-reader.ts`).
//!
//! eve's viewer reads the local trace spool directly. adam's `adam-tracing` sits in the
//! integrations slice and the workspace dependency check forbids the TUI from reaching it, so
//! the viewer programs against this trait instead: `adam-cli` supplies an implementation backed
//! by `adam-tracing`'s local spool, and the scenario tests supply [`InMemoryTraceStore`].
//!
//! The spool's segments are immutable — one file per span, written atomically, never rewritten —
//! so an implementation is expected to cache parsed spans by span id and only parse files that
//! appeared since the last poll.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// A boxed future returned by a trace-store call.
pub type TraceFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// One timestamped event recorded on a span (eve's `LocalTraceSpanEvent`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LocalTraceSpanEvent {
    /// The event's attributes, in a stable order so snapshots do not flap.
    pub attributes: BTreeMap<String, String>,
    /// The event name.
    pub name: String,
    /// Nanoseconds since the Unix epoch.
    pub time_ns: u64,
}

/// One span in the local spool (eve's `LocalTraceSpan`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LocalTraceSpan {
    /// The span's attributes, in a stable order.
    pub attributes: BTreeMap<String, String>,
    /// Nanoseconds since the Unix epoch at which the span ended.
    pub end_time_ns: u64,
    /// Events recorded on the span.
    pub events: Vec<LocalTraceSpanEvent>,
    /// OTLP span kind (1 internal … 5 consumer); `None` when absent.
    pub kind: Option<u8>,
    /// The span name.
    pub name: String,
    /// The parent span id, absent for a root.
    pub parent_span_id: Option<String>,
    /// The instrumentation scope that emitted the span.
    pub scope: Option<String>,
    /// The span id (16 lowercase hex characters).
    pub span_id: String,
    /// Nanoseconds since the Unix epoch at which the span started.
    pub start_time_ns: u64,
    /// The OTLP status code (0 unset, 1 ok, 2 error).
    pub status_code: u8,
    /// Message carried by an `ERROR` status, when the span recorded one.
    pub status_message: Option<String>,
    /// The trace id (32 lowercase hex characters).
    pub trace_id: String,
}

impl LocalTraceSpan {
    /// Whether the span failed.
    #[must_use]
    pub fn is_error(&self) -> bool {
        self.status_code == 2
    }

    /// The span's wall time in nanoseconds, when it has ended.
    #[must_use]
    pub fn duration_ns(&self) -> Option<u64> {
        self.end_time_ns.checked_sub(self.start_time_ns)
    }
}

/// One assembled trace (eve's `LocalTrace`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LocalTrace {
    /// The agent the trace belongs to, when a span named one.
    pub agent_name: Option<String>,
    /// Nanoseconds since the Unix epoch at which the last span ended.
    pub end_time_ns: u64,
    /// Conversation that owns the trace, which is the one the list shows.
    pub conversation_id: Option<String>,
    /// Every conversation identifier recorded in the trace.
    ///
    /// A logical conversation can contain separate root traces for the parent and child
    /// activations. Any matching conversation id resolves to them.
    pub conversation_ids: Vec<String>,
    /// Every span, in the order the assembler produced.
    pub spans: Vec<LocalTraceSpan>,
    /// Nanoseconds since the Unix epoch at which the first span started.
    pub start_time_ns: u64,
    /// The trace id.
    pub trace_id: String,
}

impl LocalTrace {
    /// The trace's root span, if it has one.
    #[must_use]
    pub fn root(&self) -> Option<&LocalTraceSpan> {
        self.spans
            .iter()
            .find(|span| span.parent_span_id.is_none())
            .or_else(|| self.spans.first())
    }

    /// Whether any span failed.
    #[must_use]
    pub fn has_error(&self) -> bool {
        self.spans.iter().any(LocalTraceSpan::is_error)
    }

    /// The trace's wall time in nanoseconds.
    #[must_use]
    pub fn duration_ns(&self) -> u64 {
        self.end_time_ns.saturating_sub(self.start_time_ns)
    }
}

/// One row of the trace list (eve's `TraceStoreEntry`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceStoreEntry {
    /// The trace id.
    pub trace_id: String,
    /// Mtime of the trace's segments directory — the instant it last received a span.
    pub last_activity_ms: i64,
}

/// Read access to the local trace spool, as `/traces` needs it (eve's `TraceStore`).
pub trait TraceStore: Send + Sync + 'static {
    /// Lists stored traces, most recent activity first.
    fn list(&self) -> TraceFuture<'_, Vec<TraceStoreEntry>>;

    /// Reads one trace, parsing only segments not seen by earlier reads.
    ///
    /// Returns `None` when the trace is missing or has no valid spans (e.g. retention pruned it
    /// between the list and the read).
    fn read<'a>(&'a self, trace_id: &'a str) -> TraceFuture<'a, Option<LocalTrace>>;
}

/// A store with nothing in it. Used when tracing is off or the target is remote.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnavailableTraceStore;

impl TraceStore for UnavailableTraceStore {
    fn list(&self) -> TraceFuture<'_, Vec<TraceStoreEntry>> {
        Box::pin(std::future::ready(Vec::new()))
    }

    fn read<'a>(&'a self, _trace_id: &'a str) -> TraceFuture<'a, Option<LocalTrace>> {
        Box::pin(std::future::ready(None))
    }
}

/// The line the viewer shows when [`TraceStore::list`] comes back empty.
pub const NO_TRACES_MESSAGE: &str = "No local traces found. Enable tracing to record them.";

/// An in-memory store, for the scripted `/traces` scenario.
#[derive(Debug, Clone, Default)]
pub struct InMemoryTraceStore {
    traces: Vec<(LocalTrace, i64)>,
}

impl InMemoryTraceStore {
    /// A store holding `traces`, each paired with its last-activity timestamp.
    #[must_use]
    pub fn new(traces: Vec<(LocalTrace, i64)>) -> Self {
        Self { traces }
    }
}

impl TraceStore for InMemoryTraceStore {
    fn list(&self) -> TraceFuture<'_, Vec<TraceStoreEntry>> {
        let mut entries: Vec<TraceStoreEntry> = self
            .traces
            .iter()
            .map(|(trace, last_activity_ms)| TraceStoreEntry {
                trace_id: trace.trace_id.clone(),
                last_activity_ms: *last_activity_ms,
            })
            .collect();
        entries.sort_by(|left, right| {
            right
                .last_activity_ms
                .cmp(&left.last_activity_ms)
                .then_with(|| left.trace_id.cmp(&right.trace_id))
        });
        Box::pin(std::future::ready(entries))
    }

    fn read<'a>(&'a self, trace_id: &'a str) -> TraceFuture<'a, Option<LocalTrace>> {
        let found = self
            .traces
            .iter()
            .find(|(trace, _)| trace.trace_id == trace_id)
            .filter(|(trace, _)| !trace.spans.is_empty())
            .map(|(trace, _)| trace.clone());
        Box::pin(std::future::ready(found))
    }
}

/// A shared handle to the active trace store.
pub type SharedTraceStore = Arc<dyn TraceStore>;

/// The default store: [`UnavailableTraceStore`].
#[must_use]
pub fn unavailable_trace_store() -> SharedTraceStore {
    Arc::new(UnavailableTraceStore)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trace(id: &str) -> LocalTrace {
        LocalTrace {
            trace_id: id.to_string(),
            start_time_ns: 1_000,
            end_time_ns: 3_000,
            spans: vec![LocalTraceSpan {
                span_id: "aaaaaaaaaaaaaaaa".into(),
                trace_id: id.to_string(),
                name: "turn".into(),
                start_time_ns: 1_000,
                end_time_ns: 3_000,
                ..LocalTraceSpan::default()
            }],
            ..LocalTrace::default()
        }
    }

    #[test]
    fn list_is_most_recent_activity_first_then_by_id() {
        let store = InMemoryTraceStore::new(vec![
            (trace("aaaa"), 1),
            (trace("bbbb"), 3),
            (trace("cccc"), 3),
        ]);
        let entries = futures::executor::block_on(store.list());
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.trace_id.as_str())
                .collect::<Vec<_>>(),
            vec!["bbbb", "cccc", "aaaa"]
        );
    }

    #[test]
    fn read_returns_none_for_a_missing_or_span_less_trace() {
        let empty = LocalTrace {
            trace_id: "dddd".into(),
            ..LocalTrace::default()
        };
        let store = InMemoryTraceStore::new(vec![(trace("aaaa"), 1), (empty, 2)]);
        assert!(futures::executor::block_on(store.read("aaaa")).is_some());
        assert!(futures::executor::block_on(store.read("dddd")).is_none());
        assert!(futures::executor::block_on(store.read("nope")).is_none());
    }

    #[test]
    fn trace_projections_find_the_root_and_errors() {
        let mut one = trace("aaaa");
        assert_eq!(one.duration_ns(), 2_000);
        assert!(!one.has_error());
        assert_eq!(one.root().map(|span| span.name.as_str()), Some("turn"));
        one.spans.push(LocalTraceSpan {
            span_id: "bbbbbbbbbbbbbbbb".into(),
            parent_span_id: Some("aaaaaaaaaaaaaaaa".into()),
            status_code: 2,
            ..LocalTraceSpan::default()
        });
        assert!(one.has_error());
        assert_eq!(
            one.root().map(|span| span.span_id.as_str()),
            Some("aaaaaaaaaaaaaaaa")
        );
    }

    #[test]
    fn an_unavailable_store_lists_nothing() {
        let store = UnavailableTraceStore;
        assert!(futures::executor::block_on(store.list()).is_empty());
        assert!(futures::executor::block_on(store.read("aaaa")).is_none());
    }
}
