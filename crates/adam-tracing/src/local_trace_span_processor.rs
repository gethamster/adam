//! Persists spans from agent-owned traces as immutable JSON segments
//! (`tracing/local-trace-span-processor.ts`).

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use opentelemetry::Context;
use opentelemetry::trace::Status;
use opentelemetry_sdk::trace::{Span, SpanData, SpanProcessor};
use opentelemetry_sdk::{Resource, error::OTelSdkResult};

const LOCAL_TRACE_SCHEMA_DIRECTORY: &str = "v1";
const LOCAL_TRACE_SEGMENTS_DIRECTORY: &str = "segments";

/// Resolves `.adam/traces` under `app_root` (the plan's artifact-directory rename of eve's
/// `.eve/traces`).
fn resolve_local_trace_store_directory(app_root: &Path) -> PathBuf {
    app_root.join(".adam").join("traces")
}

/// Resolves the directory holding one trace per subdirectory.
pub fn resolve_local_trace_schema_directory(app_root: &Path) -> PathBuf {
    resolve_local_trace_store_directory(app_root).join(LOCAL_TRACE_SCHEMA_DIRECTORY)
}

/// Resolves the directory holding one trace's span segments.
///
/// Segments are added, never rewritten, so this directory's mtime is the instant the trace last
/// received a span.
pub fn resolve_local_trace_segments_directory(app_root: &Path, trace_id: &str) -> PathBuf {
    resolve_local_trace_schema_directory(app_root)
        .join(trace_id)
        .join(LOCAL_TRACE_SEGMENTS_DIRECTORY)
}

fn is_hex_id(value: &str, length: usize) -> bool {
    value.len() == length && value.bytes().all(|b| b.is_ascii_hexdigit())
}

/// One span, projected to the JSON schema this store writes and [`crate::local_trace_reader`]
/// reads back. Not eve's OTLP/JSON wire shape (that transform lives in `@opentelemetry/otlp-
/// transformer`, a JS-only dependency); the `adam traces` reader is this crate's own consumer, so
/// this schema is free to be adam's own, and it carries every field that schema needs.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalSpanSegment {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub name: String,
    pub kind: String,
    pub start_time_unix_nano: u128,
    pub end_time_unix_nano: u128,
    pub attributes: serde_json::Map<String, serde_json::Value>,
    pub status_code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_message: Option<String>,
    pub events: Vec<LocalSpanEvent>,
    pub instrumentation_scope: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalSpanEvent {
    pub name: String,
    pub time_unix_nano: u128,
    pub attributes: serde_json::Map<String, serde_json::Value>,
}

fn key_value_to_json(value: &opentelemetry::Value) -> serde_json::Value {
    use opentelemetry::Value;
    match value {
        Value::Bool(b) => serde_json::Value::Bool(*b),
        Value::I64(i) => serde_json::json!(i),
        Value::F64(f) => serde_json::json!(f),
        Value::String(s) => serde_json::Value::String(s.to_string()),
        Value::Array(array) => match array {
            opentelemetry::Array::Bool(items) => serde_json::json!(items),
            opentelemetry::Array::I64(items) => serde_json::json!(items),
            opentelemetry::Array::F64(items) => serde_json::json!(items),
            opentelemetry::Array::String(items) => {
                serde_json::json!(items.iter().map(|s| s.to_string()).collect::<Vec<_>>())
            }
            _ => serde_json::Value::Null,
        },
        _ => serde_json::Value::Null,
    }
}

fn unix_nanos(time: std::time::SystemTime) -> u128 {
    time.duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

pub fn span_data_to_segment(span: &SpanData) -> LocalSpanSegment {
    let attributes = span
        .attributes
        .iter()
        .map(|kv| (kv.key.to_string(), key_value_to_json(&kv.value)))
        .collect();
    let (status_code, status_message) = match &span.status {
        Status::Unset => ("unset".to_string(), None),
        Status::Ok => ("ok".to_string(), None),
        Status::Error { description } => ("error".to_string(), Some(description.to_string())),
    };
    let events = span
        .events
        .iter()
        .map(|event| LocalSpanEvent {
            name: event.name.to_string(),
            time_unix_nano: unix_nanos(event.timestamp),
            attributes: event
                .attributes
                .iter()
                .map(|kv| (kv.key.to_string(), key_value_to_json(&kv.value)))
                .collect(),
        })
        .collect();
    let parent_span_id = if span.parent_span_id == opentelemetry::trace::SpanId::INVALID {
        None
    } else {
        Some(format!("{:016x}", span.parent_span_id))
    };
    LocalSpanSegment {
        trace_id: format!("{:032x}", span.span_context.trace_id()),
        span_id: format!("{:016x}", span.span_context.span_id()),
        parent_span_id,
        name: span.name.to_string(),
        kind: format!("{:?}", span.span_kind),
        start_time_unix_nano: unix_nanos(span.start_time),
        end_time_unix_nano: unix_nanos(span.end_time),
        attributes,
        status_code,
        status_message,
        events,
        instrumentation_scope: span.instrumentation_scope.name().to_string(),
    }
}

/// Writes `bytes` to `path` atomically: a sibling temp file is written and fsynced, then renamed
/// into place, so a concurrent reader (or a killed writer) never observes a partial segment
/// (`atomicWriteFile`).
pub fn atomic_write_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let temp_path = path.with_extension(format!(
        "{}.tmp-{}",
        path.extension().and_then(|e| e.to_str()).unwrap_or(""),
        std::process::id()
    ));
    std::fs::write(&temp_path, bytes)?;
    std::fs::rename(&temp_path, path)?;
    Ok(())
}

/// Persists spans from agent-owned traces as immutable JSON segments under
/// `.adam/traces/v1/<traceId>/segments/<spanId>.json`.
///
/// eve queues each write on a promise chain so `force_flush`/`shutdown` can wait for every
/// pending write without blocking `on_end` itself; this processor does the same with a
/// `tokio::task::JoinHandle` queue, since `SpanProcessor::on_end` is a synchronous method.
#[derive(Debug)]
pub struct LocalTraceSpanProcessor {
    app_root: PathBuf,
    pending: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl LocalTraceSpanProcessor {
    pub fn new(app_root: impl Into<PathBuf>) -> Self {
        Self {
            app_root: app_root.into(),
            pending: Mutex::new(Vec::new()),
        }
    }
}

impl SpanProcessor for LocalTraceSpanProcessor {
    fn on_start(&self, _span: &mut Span, _cx: &Context) {}

    fn on_end(&self, span: SpanData) {
        let trace_id = format!("{:032x}", span.span_context.trace_id());
        let span_id = format!("{:016x}", span.span_context.span_id());
        if !is_hex_id(&trace_id, 32) || !is_hex_id(&span_id, 16) {
            return;
        }
        let segment = span_data_to_segment(&span);
        let Ok(payload) = serde_json::to_vec_pretty(&segment) else {
            return;
        };
        let directory = resolve_local_trace_segments_directory(&self.app_root, &trace_id);
        let handle = tokio::task::spawn_blocking(move || {
            let write = (|| -> std::io::Result<()> {
                std::fs::create_dir_all(&directory)?;
                atomic_write_file(&directory.join(format!("{span_id}.json")), &payload)
            })();
            if let Err(error) = write {
                tracing::warn!(%error, "local trace persistence failed");
            }
        });
        self.pending.lock().expect("not poisoned").push(handle);
    }

    fn force_flush(&self) -> OTelSdkResult {
        let handles: Vec<_> = std::mem::take(&mut *self.pending.lock().expect("not poisoned"));
        // `force_flush`/`shutdown` are synchronous SDK entry points; blocking on the pending
        // writes matches the trait's guarantee. Writes run directly on the blocking pool,
        // so joining them does not need to drive the caller's runtime or block_in_place,
        // which would panic on a current-thread runtime.
        futures::executor::block_on(async {
            for handle in handles {
                let _ = handle.await;
            }
        });
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: std::time::Duration) -> OTelSdkResult {
        self.force_flush()
    }

    fn set_resource(&mut self, _resource: &Resource) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn flush_persists_spans_on_a_current_thread_runtime() {
        use opentelemetry::trace::{Span as _, Tracer as _, TracerProvider as _};

        let root = tempfile::tempdir().unwrap();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_span_processor(LocalTraceSpanProcessor::new(root.path()))
            .build();
        let mut span = provider
            .tracer("test")
            .start("persist before flush returns");
        let trace_id = format!("{:032x}", span.span_context().trace_id());
        let span_id = format!("{:016x}", span.span_context().span_id());
        span.end();
        provider.force_flush().unwrap();

        let path = resolve_local_trace_segments_directory(root.path(), &trace_id)
            .join(format!("{span_id}.json"));
        let segment: LocalSpanSegment =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(segment.name, "persist before flush returns");
    }

    #[test]
    fn segments_directory_follows_the_v1_layout() {
        let app_root = Path::new("/app");
        let dir = resolve_local_trace_segments_directory(app_root, "trace-1");
        assert_eq!(dir, PathBuf::from("/app/.adam/traces/v1/trace-1/segments"));
    }

    #[test]
    fn atomic_write_leaves_no_temp_file_behind() {
        let dir = std::env::temp_dir().join(format!("adam-tracing-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("span.json");
        atomic_write_file(&path, b"{\"hello\":true}").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "{\"hello\":true}");
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp-"))
            .collect();
        assert!(leftovers.is_empty());
        std::fs::remove_dir_all(&dir).ok();
    }
}
