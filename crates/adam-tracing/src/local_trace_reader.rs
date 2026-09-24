//! Reads the local trace spool written by [`crate::local_trace_span_processor`]
//! (`tracing/local-trace-reader.ts`).
//!
//! The spool is the contract between the writer and every viewer (`adam traces`, a future TUI
//! trace viewer): one directory per trace under `.adam/traces/v1/<traceId>/segments/`, one
//! immutable JSON file per span (this crate's own schema; see
//! [`crate::local_trace_span_processor::LocalSpanSegment`] for why it is not eve's OTLP/JSON).
//! Parsing is defensive end to end -- malformed or oversized segments are skipped so a partial
//! write never breaks a view.

use std::path::Path;

use crate::agent_span_contract::{AgentSpanRecord, is_agent_activation_span};
use crate::local_trace_span_processor::{
    LocalSpanSegment, resolve_local_trace_schema_directory, resolve_local_trace_segments_directory,
};

const MAX_SEGMENT_BYTES: u64 = 8 * 1024 * 1024;

fn is_trace_id(value: &str) -> bool {
    value.len() == 32 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_span_file_name(value: &str) -> bool {
    value.len() == "0123456789abcdef.json".len()
        && value.ends_with(".json")
        && value[..16].bytes().all(|b| b.is_ascii_hexdigit())
}

#[derive(Clone, Debug)]
pub struct LocalTraceSpanEvent {
    pub attributes: serde_json::Map<String, serde_json::Value>,
    pub name: String,
    pub time_ns: u128,
}

#[derive(Clone, Debug)]
pub struct LocalTraceSpan {
    pub attributes: serde_json::Map<String, serde_json::Value>,
    pub end_time_ns: u128,
    pub events: Vec<LocalTraceSpanEvent>,
    pub kind: Option<String>,
    pub name: String,
    pub parent_span_id: Option<String>,
    pub scope: Option<String>,
    pub span_id: String,
    pub start_time_ns: u128,
    pub status_code: String,
    pub status_message: Option<String>,
    pub trace_id: String,
}

#[derive(Clone, Debug)]
pub struct LocalTrace {
    pub agent_name: Option<String>,
    pub end_time_ns: u128,
    /// Conversation that owns the trace, which is the one a list shows.
    pub conversation_id: Option<String>,
    /// Every conversation identifier recorded in the trace. A logical conversation can contain
    /// separate root traces for the parent and child activations; any matching conversation id
    /// resolves to them.
    pub conversation_ids: Vec<String>,
    pub spans: Vec<LocalTraceSpan>,
    pub start_time_ns: u128,
    pub trace_id: String,
}

fn is_missing(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

/// Trace ids held by the spool, unordered. Empty when nothing has been written yet.
pub async fn list_local_trace_ids(app_root: &Path) -> std::io::Result<Vec<String>> {
    let directory = resolve_local_trace_schema_directory(app_root);
    let mut read_dir = match tokio::fs::read_dir(&directory).await {
        Ok(read_dir) => read_dir,
        Err(error) if is_missing(&error) => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut ids = Vec::new();
    while let Some(entry) = read_dir.next_entry().await? {
        let name = entry.file_name().to_string_lossy().to_string();
        if is_trace_id(&name) && entry.file_type().await.map(|t| t.is_dir()).unwrap_or(false) {
            ids.push(name);
        }
    }
    Ok(ids)
}

/// Instant one trace last received a span, or `None` once retention has pruned it.
pub async fn read_local_trace_activity(
    app_root: &Path,
    trace_id: &str,
) -> std::io::Result<Option<std::time::SystemTime>> {
    match tokio::fs::metadata(resolve_local_trace_segments_directory(app_root, trace_id)).await {
        Ok(metadata) => Ok(metadata.modified().ok()),
        Err(error) if is_missing(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Segment file names of one trace in read order, or `None` when the trace is gone. Segments are
/// immutable and named for their span, so the order is stable across reads.
pub async fn list_local_trace_segments(
    app_root: &Path,
    trace_id: &str,
) -> std::io::Result<Option<Vec<String>>> {
    let directory = resolve_local_trace_segments_directory(app_root, trace_id);
    let mut read_dir = match tokio::fs::read_dir(&directory).await {
        Ok(read_dir) => read_dir,
        Err(error) if is_missing(&error) => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut names = Vec::new();
    while let Some(entry) = read_dir.next_entry().await? {
        let name = entry.file_name().to_string_lossy().to_string();
        if is_span_file_name(&name)
            && entry
                .file_type()
                .await
                .map(|t| t.is_file())
                .unwrap_or(false)
        {
            names.push(name);
        }
    }
    names.sort();
    Ok(Some(names))
}

/// Spans held by one segment file. An oversized, unreadable, or malformed segment yields none, so
/// a partial write never breaks a view.
pub async fn read_local_trace_segment(
    app_root: &Path,
    trace_id: &str,
    file_name: &str,
) -> Vec<LocalTraceSpan> {
    let path = resolve_local_trace_segments_directory(app_root, trace_id).join(file_name);
    let Ok(metadata) = tokio::fs::metadata(&path).await else {
        return Vec::new();
    };
    if metadata.len() > MAX_SEGMENT_BYTES {
        return Vec::new();
    }
    let Ok(content) = tokio::fs::read_to_string(&path).await else {
        return Vec::new();
    };
    parse_local_trace_segment(&content, trace_id)
}

/// Parses one segment file's contents into spans belonging to `expected_trace_id`.
pub fn parse_local_trace_segment(content: &str, expected_trace_id: &str) -> Vec<LocalTraceSpan> {
    let Ok(segment) = serde_json::from_str::<LocalSpanSegment>(content) else {
        return Vec::new();
    };
    if segment.trace_id != expected_trace_id
        || !is_span_file_name(&format!("{}.json", segment.span_id))
        || segment.end_time_unix_nano < segment.start_time_unix_nano
    {
        return Vec::new();
    }
    vec![LocalTraceSpan {
        attributes: segment.attributes,
        end_time_ns: segment.end_time_unix_nano,
        events: segment
            .events
            .into_iter()
            .map(|e| LocalTraceSpanEvent {
                attributes: e.attributes,
                name: e.name,
                time_ns: e.time_unix_nano,
            })
            .collect(),
        kind: Some(segment.kind),
        name: segment.name,
        parent_span_id: segment.parent_span_id,
        scope: Some(segment.instrumentation_scope),
        span_id: segment.span_id,
        start_time_ns: segment.start_time_unix_nano,
        status_code: segment.status_code,
        status_message: segment.status_message,
        trace_id: segment.trace_id,
    }]
}

/// Sorts spans into timeline order: start, then end, then a stable tiebreak.
pub fn compare_local_trace_spans(
    left: &LocalTraceSpan,
    right: &LocalTraceSpan,
) -> std::cmp::Ordering {
    left.start_time_ns
        .cmp(&right.start_time_ns)
        .then(left.end_time_ns.cmp(&right.end_time_ns))
        .then(left.name.cmp(&right.name))
        .then(left.span_id.cmp(&right.span_id))
}

/// Builds a trace from already-parsed spans, deriving summary fields.
pub fn assemble_local_trace(trace_id: &str, mut spans: Vec<LocalTraceSpan>) -> LocalTrace {
    spans.sort_by(compare_local_trace_spans);
    let conversation_ids = distinct_string_attribute(&spans, "gen_ai.conversation.id");
    let agent_name = spans
        .iter()
        .find_map(|s| s.attributes.get("agent.name").and_then(|v| v.as_str()))
        .map(str::to_string);
    let end_time_ns = spans.iter().map(|s| s.end_time_ns).max().unwrap_or(0);
    let start_time_ns = spans.iter().map(|s| s.start_time_ns).min().unwrap_or(0);
    LocalTrace {
        agent_name,
        end_time_ns,
        conversation_id: conversation_ids.first().cloned(),
        conversation_ids,
        spans,
        start_time_ns,
        trace_id: trace_id.to_string(),
    }
}

fn distinct_string_attribute(spans: &[LocalTraceSpan], key: &str) -> Vec<String> {
    let mut seen = std::collections::BTreeSet::new();
    let mut ordered = Vec::new();
    for span in spans {
        if let Some(value) = span.attributes.get(key).and_then(|v| v.as_str())
            && seen.insert(value.to_string())
        {
            ordered.push(value.to_string());
        }
    }
    ordered
}

/// Reads one whole trace, or `None` when it holds no valid spans. Spans come back ordered by
/// start time.
pub async fn read_local_trace(
    app_root: &Path,
    trace_id: &str,
) -> std::io::Result<Option<LocalTrace>> {
    let Some(file_names) = list_local_trace_segments(app_root, trace_id).await? else {
        return Ok(None);
    };
    let mut spans: std::collections::HashMap<String, LocalTraceSpan> =
        std::collections::HashMap::new();
    for file_name in file_names {
        for span in read_local_trace_segment(app_root, trace_id, &file_name).await {
            spans.entry(span.span_id.clone()).or_insert(span);
        }
    }
    if spans.is_empty() {
        return Ok(None);
    }
    Ok(Some(assemble_local_trace(
        trace_id,
        spans.into_values().collect(),
    )))
}

/// Reads valid local traces, newest first, while ignoring malformed segments.
pub async fn list_local_traces(app_root: &Path) -> std::io::Result<Vec<LocalTrace>> {
    let mut traces = Vec::new();
    for trace_id in list_local_trace_ids(app_root).await? {
        if let Ok(Some(trace)) = read_local_trace(app_root, &trace_id).await {
            traces.push(trace);
        }
    }
    traces.sort_by(|left, right| {
        right
            .start_time_ns
            .cmp(&left.start_time_ns)
            .then(left.trace_id.cmp(&right.trace_id))
    });
    Ok(traces)
}

pub fn is_agent_turn_span(span: &LocalTraceSpan) -> bool {
    is_agent_activation_span(&AgentSpanRecord {
        name: span.name.clone(),
        gen_ai_operation_name: span
            .attributes
            .get("gen_ai.operation.name")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        agent_invocation_role: span
            .attributes
            .get("agent.invocation.role")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        agent_turn_id: span
            .attributes
            .get("agent.turn.id")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        gen_ai_conversation_id: span
            .attributes
            .get("gen_ai.conversation.id")
            .and_then(|v| v.as_str())
            .map(str::to_string),
    })
}

fn string_span_attribute<'a>(span: &'a LocalTraceSpan, key: &str) -> Option<&'a str> {
    span.attributes.get(key).and_then(|v| v.as_str())
}

/// A string or number attribute rendered the way `String(value)` would in eve.
fn value_span_attribute_display(span: &LocalTraceSpan, key: &str) -> Option<String> {
    match span.attributes.get(key)? {
        serde_json::Value::String(text) => Some(text.clone()),
        serde_json::Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

/// Extracts short human-facing details from a span's structural attributes (turn id, step
/// index/attempt, action kind/name, model id) for one-line span labels. Raw values -- callers
/// sanitize for their output surface.
pub fn describe_local_trace_span(span: &LocalTraceSpan) -> Vec<String> {
    let mut details = Vec::new();
    let turn_id = string_span_attribute(span, "agent.turn.id");
    let step_index = value_span_attribute_display(span, "agent.step.index");
    let attempt = value_span_attribute_display(span, "agent.step.attempt");
    let action_kind = string_span_attribute(span, "agent.action.kind");
    let action_name = string_span_attribute(span, "agent.action.name");
    let model = string_span_attribute(span, "agent.model.id")
        .or_else(|| string_span_attribute(span, "gen_ai.request.model"));
    if is_agent_turn_span(span)
        && let Some(turn_id) = turn_id
    {
        details.push(turn_id.to_string());
    }
    if span.name == "agent.step"
        && let Some(step_index) = &step_index
    {
        details.push(match &attempt {
            Some(attempt) => format!("step {step_index}, attempt {attempt}"),
            None => format!("step {step_index}"),
        });
    }
    if span.name == "agent.action"
        && let Some(action_name) = action_name
    {
        details.push(format!(
            "{}: {action_name}",
            action_kind.unwrap_or("action")
        ));
    }
    if let Some(model) = model
        && span.name.contains("do")
    {
        details.push(format!("model {model}"));
    }
    details
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_segment(
        dir: &Path,
        span_id: &str,
        trace_id: &str,
        name: &str,
        start_ns: u128,
        end_ns: u128,
    ) {
        std::fs::create_dir_all(dir).unwrap();
        let segment = LocalSpanSegment {
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            name: name.to_string(),
            kind: "Internal".to_string(),
            start_time_unix_nano: start_ns,
            end_time_unix_nano: end_ns,
            attributes: serde_json::Map::new(),
            status_code: "unset".to_string(),
            status_message: None,
            events: Vec::new(),
            instrumentation_scope: "adam".to_string(),
        };
        std::fs::write(
            dir.join(format!("{span_id}.json")),
            serde_json::to_vec(&segment).unwrap(),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn reads_a_trace_written_by_the_processor() {
        let root = std::env::temp_dir().join(format!("adam-trace-reader-{}", std::process::id()));
        let trace_id = "0".repeat(32);
        let segments = resolve_local_trace_segments_directory(&root, &trace_id);
        write_segment(
            &segments,
            &"a".repeat(16),
            &trace_id,
            "agent.step",
            100,
            200,
        );
        write_segment(
            &segments,
            &"b".repeat(16),
            &trace_id,
            "agent.action",
            50,
            90,
        );

        let ids = list_local_trace_ids(&root).await.unwrap();
        assert_eq!(ids, vec![trace_id.clone()]);

        let trace = read_local_trace(&root, &trace_id).await.unwrap().unwrap();
        assert_eq!(trace.spans.len(), 2);
        // Ordered by start time.
        assert_eq!(trace.spans[0].name, "agent.action");
        assert_eq!(trace.spans[1].name, "agent.step");
        assert_eq!(trace.start_time_ns, 50);
        assert_eq!(trace.end_time_ns, 200);

        std::fs::remove_dir_all(&root).ok();
    }

    #[tokio::test]
    async fn missing_trace_reads_as_none() {
        let root =
            std::env::temp_dir().join(format!("adam-trace-reader-missing-{}", std::process::id()));
        assert!(
            read_local_trace(&root, &"0".repeat(32))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn malformed_segment_content_is_skipped_not_errored() {
        assert!(parse_local_trace_segment("not json", &"0".repeat(32)).is_empty());
    }
}
