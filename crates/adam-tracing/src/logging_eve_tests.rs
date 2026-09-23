//! Port of eve's `internal/logging.test.ts`.
//!
//! eve spies on `console.log`/`warn`/`error`; here a capturing [`ConsoleSink`] records each
//! line (`console.log` is the `debug`/`info` sink). eve's mock span becomes a real SDK span with an
//! in-memory exporter: `setStatus`/`recordException`/`addEvent` calls are read back as the
//! exported status and `exception`/log events. The console, subscriber and `EVE_LOG_LEVEL` are
//! process-global, so every case holds [`GLOBALS`].

use std::sync::Arc;

use opentelemetry::Context;
use opentelemetry::trace::{Status, TraceContextExt, Tracer, TracerProvider as _};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use parking_lot::Mutex;
use serde_json::{Map, Value as JsonValue, json};

use super::*;
use crate::error_content_context::with_error_content;

static GLOBALS: Mutex<()> = Mutex::new(());

type Line = (LogLevel, String, Option<Map<String, JsonValue>>);

/// Installs a capturing console for the duration of one case.
struct Console {
    lines: Arc<Mutex<Vec<Line>>>,
}

impl Console {
    fn capture() -> Self {
        let lines: Arc<Mutex<Vec<Line>>> = Arc::default();
        let sink = lines.clone();
        set_console_sink(Some(Arc::new(move |level, line, fields| {
            sink.lock().push((level, line.to_string(), fields.cloned()));
        })));
        Console { lines }
    }

    fn at(&self, levels: &[LogLevel]) -> Vec<Line> {
        self.lines
            .lock()
            .iter()
            .filter(|(level, _, _)| levels.contains(level))
            .cloned()
            .collect()
    }

    /// `console.log` calls.
    fn log(&self) -> Vec<Line> {
        self.at(&[LogLevel::Debug, LogLevel::Info])
    }
    fn warn(&self) -> Vec<Line> {
        self.at(&[LogLevel::Warn])
    }
    fn error(&self) -> Vec<Line> {
        self.at(&[LogLevel::Error])
    }
}

impl Drop for Console {
    fn drop(&mut self) {
        set_console_sink(None);
        set_log_record_subscriber(None::<fn(&LogRecord) -> Result<(), String>>);
        set_level(None);
    }
}

fn set_level(value: Option<&str>) {
    // SAFETY: every case that touches the environment holds `GLOBALS`.
    unsafe {
        match value {
            Some(value) => std::env::set_var("EVE_LOG_LEVEL", value),
            None => std::env::remove_var("EVE_LOG_LEVEL"),
        }
    }
}

#[derive(Debug)]
struct Plain(String, Option<Box<Plain>>);

impl std::fmt::Display for Plain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Plain {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.1.as_deref().map(|cause| cause as _)
    }
}

fn error(message: &str) -> Plain {
    Plain(message.into(), None)
}

fn wrapped(message: &str, cause: Plain) -> Plain {
    Plain(message.into(), Some(Box::new(cause)))
}

fn fields(entries: Vec<(&str, LogValue)>) -> Option<LogFields> {
    Some(
        entries
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect(),
    )
}

/// Runs `body` inside one recording span under the given error-content policy, and returns the
/// exported span.
fn in_span(allowed: Option<bool>, body: impl FnOnce()) -> SpanData {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let span = provider.tracer("test").start("active");
    let mut cx = Context::current_with_span(span);
    if let Some(allowed) = allowed {
        cx = with_error_content(cx, allowed);
    }
    {
        let _guard = cx.clone().attach();
        body();
    }
    cx.span().end();
    provider.force_flush().unwrap();
    exporter.get_finished_spans().unwrap().remove(0)
}

fn exceptions(span: &SpanData) -> usize {
    span.events
        .iter()
        .filter(|event| event.name == "exception")
        .count()
}

// ---------------------------------------------------------------------------------------------
// createErrorId
// ---------------------------------------------------------------------------------------------

/// "returns a unique opaque string each call"
#[test]
fn returns_a_unique_opaque_string_each_call() {
    let a = create_error_id();
    let b = create_error_id();
    assert_ne!(a, b);
    assert!(!a.is_empty());
}

// ---------------------------------------------------------------------------------------------
// span error content policy
// ---------------------------------------------------------------------------------------------

/// "records error content with policy %s"
#[test]
fn records_error_content_with_policy() {
    let _globals = GLOBALS.lock();
    for allowed in [None, Some(true), Some(false)] {
        let _console = Console::capture();
        let span = in_span(allowed, || {
            let failure = Throwable::from_error(&error("error content"));
            record_error_on_span(&Context::current(), &failure);
            create_logger("test").error(
                "failed",
                fields(vec![("error", LogValue::Error(failure.clone()))]),
            );
            log_error(&create_logger("test"), "failed", failure, None);
        });
        if allowed == Some(false) {
            assert_eq!(exceptions(&span), 0, "{allowed:?}");
            assert_eq!(span.status, Status::error(""), "{allowed:?}");
        } else {
            assert_eq!(exceptions(&span), 3, "{allowed:?}");
            assert_eq!(span.status, Status::error("error content"), "{allowed:?}");
        }
    }
}

/// "does not mark a log-only event as a failure (%s)"
#[test]
fn does_not_mark_a_log_only_event_as_a_failure() {
    let _globals = GLOBALS.lock();
    for allowed in [None, Some(false)] {
        let _console = Console::capture();
        let span = in_span(allowed, || {
            create_logger("test").error("log content", fields(vec![("reason", "detail".into())]));
        });
        assert_eq!(span.status, Status::Unset, "{allowed:?}");
        assert_eq!(exceptions(&span), 0, "{allowed:?}");
        let logged = span
            .events
            .iter()
            .filter(|event| event.name == "log content")
            .count();
        assert_eq!(logged, if allowed == Some(false) { 0 } else { 1 });
    }
}

// ---------------------------------------------------------------------------------------------
// formatError
// ---------------------------------------------------------------------------------------------

/// "pins name and message fields and reuses the provided errorId"
#[test]
fn pins_name_and_message_fields_and_reuses_the_provided_errorid() {
    let out = format_error(
        &Throwable::named("TypeError", &error("bad input")),
        Some("fixed-id"),
    );
    assert_eq!(out["errorId"], "fixed-id");
    assert_eq!(out["name"], "TypeError");
    assert!(out["message"].as_str().unwrap().contains("bad input"));
    assert!(out["detail"].is_string());
}

/// "walks cause chain so upstream responseBody surfaces in detail"
#[test]
fn walks_cause_chain_so_upstream_responsebody_surfaces_in_detail() {
    let inner = error("upstream 400 responseBody: {\"message\":\"invalid input\"}");
    let outer = wrapped("gateway wrap", inner);
    let out = format_error(&Throwable::from_error(&outer), None);
    let detail = out["detail"].as_str().unwrap();
    assert!(detail.contains("gateway wrap"), "{detail}");
    assert!(detail.contains("upstream 400"), "{detail}");
    assert!(detail.contains("responseBody"), "{detail}");
    assert!(detail.contains("invalid input"), "{detail}");
}

/// "does not include name when the throwable is not an Error"
#[test]
fn does_not_include_name_when_the_throwable_is_not_an_error() {
    let out = format_error(&Throwable::from("raw string"), None);
    assert!(out.get("name").is_none());
    assert_eq!(out["message"], "raw string");
}

/// "extracts name and message off plain-object throwables (post structured-clone)"
#[test]
fn extracts_name_and_message_off_plain_object_throwables_post_structured_clone() {
    let out = format_error(
        &Throwable::from(json!({
            "name": "EveAttachmentError",
            "message": "image exceeds 5 megabytes",
            "kind": "resolver-threw",
        })),
        None,
    );
    assert_eq!(out["name"], "EveAttachmentError");
    assert_eq!(out["message"], "image exceeds 5 megabytes");
}

// ---------------------------------------------------------------------------------------------
// createLogger
// ---------------------------------------------------------------------------------------------

/// "prefixes every line with the namespace"
#[test]
fn prefixes_every_line_with_the_namespace() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    create_logger("slack.route").info("hello", None);
    assert_eq!(console.log()[0].1, "[eve:slack.route] hello");
}

/// "routes warn to console.warn and error to console.error"
#[test]
fn routes_warn_to_console_warn_and_error_to_console_error() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    let logger = create_logger("harness");
    logger.warn("a warning", None);
    logger.error("an error", None);
    assert_eq!(console.warn().len(), 1);
    assert_eq!(console.error().len(), 1);
}

/// "delivers structured records to the registered subscriber instead of the console"
#[test]
fn delivers_structured_records_to_the_registered_subscriber_instead_of_the_console() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    let records: Arc<Mutex<Vec<LogRecord>>> = Arc::default();
    let sink = records.clone();
    set_log_record_subscriber(Some(move |record: &LogRecord| {
        sink.lock().push(record.clone());
        Ok(())
    }));
    let logger = create_logger("harness.tool-loop");
    logger.error(
        "tool execution failed",
        fields(vec![
            ("toolName", "always_fail".into()),
            (
                "error",
                LogValue::Error(Throwable::from_error(&error("upstream"))),
            ),
        ]),
    );

    let recorded = records.lock().clone();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].level, LogLevel::Error);
    assert_eq!(recorded[0].namespace, "harness.tool-loop");
    assert_eq!(recorded[0].message, "tool execution failed");
    let recorded_fields = recorded[0].fields.as_ref().unwrap();
    assert_eq!(recorded_fields["toolName"], "always_fail");
    assert!(
        recorded_fields["error"]["message"]
            .as_str()
            .unwrap()
            .contains("upstream")
    );
    assert!(console.error().is_empty());

    set_log_record_subscriber(None::<fn(&LogRecord) -> Result<(), String>>);
    logger.error("after unsubscribe", None);
    assert_eq!(
        console.error()[0].1,
        "[eve:harness.tool-loop] after unsubscribe"
    );
}

/// "falls back to the console when the subscriber throws"
#[test]
fn falls_back_to_the_console_when_the_subscriber_throws() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    set_log_record_subscriber(Some(|_: &LogRecord| Err("subscriber broke".to_string())));
    create_logger("cli").error("still visible", None);
    assert_eq!(console.error()[0].1, "[eve:cli] still visible");
}

/// "renders Error fields through formatError so cause chain flows through"
#[test]
fn renders_error_fields_through_formaterror_so_cause_chain_flows_through() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    let failure = Throwable::named("TypeError", &wrapped("wrap", error("upstream")));
    create_logger("slack.route").error(
        "delivery failed",
        fields(vec![("error", LogValue::Error(failure))]),
    );

    let lines = console.error();
    assert_eq!(lines.len(), 1);
    let (_, line, payload) = &lines[0];
    assert_eq!(line, "[eve:slack.route] delivery failed");
    let error = &payload.as_ref().unwrap()["error"];
    assert!(error["message"].as_str().unwrap().contains("wrap"));
    assert_eq!(error["name"], "TypeError");
    assert!(error["errorId"].is_string());
    assert!(error["detail"].as_str().unwrap().contains("upstream"));
}

/// "omits the payload argument when no fields are provided"
#[test]
fn omits_the_payload_argument_when_no_fields_are_provided() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    create_logger("ns").info("plain line", None);
    assert_eq!(
        console.log(),
        vec![(LogLevel::Info, "[eve:ns] plain line".to_string(), None)]
    );
}

/// "drops undefined field values so optional context does not bloat logs"
#[test]
fn drops_undefined_field_values_so_optional_context_does_not_bloat_logs() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    create_logger("ns").warn(
        "partial",
        fields(vec![
            ("reason", "network".into()),
            ("attempt", LogValue::Undefined),
        ]),
    );
    assert_eq!(
        console.warn()[0].2.clone().map(JsonValue::Object),
        Some(json!({ "reason": "network" }))
    );
}

// ---------------------------------------------------------------------------------------------
// EVE_LOG_LEVEL filtering
// ---------------------------------------------------------------------------------------------

/// "suppresses below-threshold levels when EVE_LOG_LEVEL is set"
#[test]
fn suppresses_below_threshold_levels_when_eve_log_level_is_set() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    set_level(Some("warn"));
    let logger = create_logger("ns");
    logger.debug("d", None);
    logger.info("i", None);
    logger.warn("w", None);
    logger.error("e", None);
    assert!(console.log().is_empty());
    assert_eq!(console.warn().len(), 1);
    assert_eq!(console.error().len(), 1);
}

/// "is read per call so the threshold can change at runtime"
#[test]
fn is_read_per_call_so_the_threshold_can_change_at_runtime() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    set_level(Some("error"));
    let logger = create_logger("ns");
    logger.warn("first", None);
    assert!(console.warn().is_empty());
    set_level(Some("debug"));
    logger.warn("second", None);
    assert_eq!(console.warn().len(), 1);
}

/// "defaults to info (debug opt-in) when EVE_LOG_LEVEL is unset"
#[test]
fn defaults_to_info_debug_opt_in_when_eve_log_level_is_unset() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    set_level(Some(""));
    let logger = create_logger("ns");
    logger.debug("d", None);
    logger.info("i", None);
    let lines = console.log();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].1, "[eve:ns] i");
}

/// "keeps the info default regardless of NODE_ENV"
#[test]
fn keeps_the_info_default_regardless_of_node_env() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    set_level(Some(""));
    // SAFETY: `GLOBALS` is held.
    unsafe { std::env::set_var("NODE_ENV", "production") };
    let logger = create_logger("ns");
    logger.debug("d", None);
    logger.info("i", None);
    unsafe { std::env::remove_var("NODE_ENV") };
    let lines = console.log();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].1, "[eve:ns] i");
}

// ---------------------------------------------------------------------------------------------
// logError
// ---------------------------------------------------------------------------------------------

/// "normalizes a non-Error throwable through formatError and returns its id"
#[test]
fn normalizes_a_non_error_throwable_through_formaterror_and_returns_its_id() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    let id = log_error(
        &create_logger("ns"),
        "boom",
        json!({ "name": "WeirdError", "message": "post-clone" }),
        None,
    );
    assert!(!id.is_empty());
    let (_, line, payload) = console.error()[0].clone();
    assert_eq!(line, "[eve:ns] boom");
    let error = &payload.unwrap()["error"];
    assert_eq!(error["name"], "WeirdError");
    assert_eq!(error["message"], "post-clone");
    assert_eq!(error["errorId"], JsonValue::String(id));
}

/// "captures the full detail/stack of an Error throwable"
#[test]
fn captures_the_full_detail_stack_of_an_error_throwable() {
    let _globals = GLOBALS.lock();
    let console = Console::capture();
    log_error(
        &create_logger("ns"),
        "tool failed",
        Throwable::from_error(&wrapped("wrap", error("upstream"))),
        fields(vec![("toolName", "search".into())]),
    );
    let (_, _, payload) = console.error()[0].clone();
    let payload = payload.unwrap();
    assert_eq!(payload["toolName"], "search");
    assert!(
        payload["error"]["message"]
            .as_str()
            .unwrap()
            .contains("wrap")
    );
    assert!(
        payload["error"]["detail"]
            .as_str()
            .unwrap()
            .contains("upstream")
    );
}
