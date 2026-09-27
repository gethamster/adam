//! Ports eve's `cli/dev/tui/traces/trace-store.integration.test.ts`: `LocalSpoolTraceStore`
//! (`adam-cli`'s [`TraceStore`] over `adam-tracing`'s real on-disk `.adam/traces` spool) against a
//! real temporary directory, mirroring eve's disk-backed `createTraceStore`.
//!
//! Segment-directory mtimes are set explicitly with `filetime::set_file_times` (as in
//! `adam-tracing/tests/local_trace_retention_integration.rs`) rather than relying on wall-clock
//! ordering, so "newest activity first" is deterministic.

use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use adam_cli::tui_trace_store::LocalSpoolTraceStore;
use adam_tracing::{LocalSpanSegment, resolve_local_trace_segments_directory};
use adam_tui::trace_store::TraceStore;

const TRACE_ONE: &str = "11111111111111111111111111111111";
const TRACE_TWO: &str = "22222222222222222222222222222222";

fn set_mtime(path: &Path, at: SystemTime) {
    let time = filetime::FileTime::from_system_time(at);
    filetime::set_file_times(path, time, time).unwrap();
}

/// Writes one span segment, matching `adam-tracing`'s own `.otlp.json`-free naming
/// (`local_trace_reader::is_span_file_name`).
fn write_segment(
    app_root: &Path,
    trace_id: &str,
    span_id: &str,
    name: &str,
    start_ns: u128,
    end_ns: u128,
    parent_span_id: Option<&str>,
) {
    let segments = resolve_local_trace_segments_directory(app_root, trace_id);
    std::fs::create_dir_all(&segments).unwrap();
    let segment = LocalSpanSegment {
        trace_id: trace_id.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: parent_span_id.map(str::to_string),
        name: name.to_string(),
        kind: "Internal".to_string(),
        start_time_unix_nano: start_ns,
        end_time_unix_nano: end_ns,
        attributes: serde_json::Map::new(),
        status_code: "unset".to_string(),
        status_message: None,
        events: Vec::new(),
        instrumentation_scope: "eve.agent".to_string(),
    };
    std::fs::write(
        segments.join(format!("{span_id}.json")),
        serde_json::to_vec(&segment).unwrap(),
    )
    .unwrap();
}

/// "lists no traces when the spool does not exist"
#[tokio::test]
async fn lists_no_traces_when_the_spool_does_not_exist() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalSpoolTraceStore::new(root.path());
    assert!(store.list().await.is_empty());
}

/// "lists traces newest-activity first and reads spans"
#[tokio::test]
async fn lists_traces_newest_activity_first_and_reads_spans() {
    let root = tempfile::tempdir().unwrap();
    let base = UNIX_EPOCH + Duration::from_secs(1_700_000_000);

    write_segment(
        root.path(),
        TRACE_ONE,
        &"a".repeat(16),
        "agent.turn",
        100,
        200,
        None,
    );
    set_mtime(
        &resolve_local_trace_segments_directory(root.path(), TRACE_ONE),
        base,
    );

    write_segment(
        root.path(),
        TRACE_TWO,
        &"b".repeat(16),
        "agent.turn",
        300,
        400,
        None,
    );
    set_mtime(
        &resolve_local_trace_segments_directory(root.path(), TRACE_TWO),
        base + Duration::from_secs(60),
    );

    let store = LocalSpoolTraceStore::new(root.path());
    let entries = store.list().await;
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry.trace_id.as_str())
            .collect::<Vec<_>>(),
        vec![TRACE_TWO, TRACE_ONE]
    );

    let trace = store.read(TRACE_ONE).await.unwrap();
    assert_eq!(trace.spans.len(), 1);
    assert_eq!(trace.spans[0].name, "agent.turn");
}

/// "picks up spans appended between reads without re-parsing"
#[tokio::test]
async fn picks_up_spans_appended_between_reads_without_re_parsing() {
    let root = tempfile::tempdir().unwrap();
    write_segment(
        root.path(),
        TRACE_ONE,
        &"a".repeat(16),
        "agent.turn",
        100,
        200,
        None,
    );
    let store = LocalSpoolTraceStore::new(root.path());
    assert_eq!(store.read(TRACE_ONE).await.unwrap().spans.len(), 1);

    write_segment(
        root.path(),
        TRACE_ONE,
        &"b".repeat(16),
        "agent.step",
        110,
        150,
        Some(&"a".repeat(16)),
    );
    let grown = store.read(TRACE_ONE).await.unwrap();
    assert_eq!(grown.spans.len(), 2);
    assert_eq!(
        grown
            .spans
            .iter()
            .map(|span| span.name.as_str())
            .collect::<Vec<_>>(),
        vec!["agent.turn", "agent.step"]
    );
}

/// "skips malformed segments without failing the trace"
#[tokio::test]
async fn skips_malformed_segments_without_failing_the_trace() {
    let root = tempfile::tempdir().unwrap();
    write_segment(
        root.path(),
        TRACE_ONE,
        &"a".repeat(16),
        "agent.turn",
        100,
        200,
        None,
    );
    let segments = resolve_local_trace_segments_directory(root.path(), TRACE_ONE);
    std::fs::write(
        segments.join(format!("{}.json", "c".repeat(16))),
        "not json{",
    )
    .unwrap();

    let store = LocalSpoolTraceStore::new(root.path());
    assert_eq!(store.read(TRACE_ONE).await.unwrap().spans.len(), 1);
}

/// "forgets a trace when retention prunes it between reads"
#[tokio::test]
async fn forgets_a_trace_when_retention_prunes_it_between_reads() {
    let root = tempfile::tempdir().unwrap();
    write_segment(
        root.path(),
        TRACE_ONE,
        &"a".repeat(16),
        "agent.turn",
        100,
        200,
        None,
    );
    let store = LocalSpoolTraceStore::new(root.path());
    assert!(store.read(TRACE_ONE).await.is_some());

    std::fs::remove_dir_all(
        resolve_local_trace_segments_directory(root.path(), TRACE_ONE)
            .parent()
            .unwrap(),
    )
    .unwrap();
    assert!(store.read(TRACE_ONE).await.is_none());
}
