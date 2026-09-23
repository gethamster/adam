//! eve's namespaced framework logger (`internal/logging.ts`): `create_logger`, `log_error`,
//! `format_error`, `record_error_on_span`, the `EVE_LOG_LEVEL` threshold and the structured
//! log-record subscriber.
//!
//! eve writes `[eve:<namespace>] <message>` lines to `console.log`/`warn`/`error`. adam's console
//! is its `tracing` subscriber, so the default [`ConsoleSink`] emits the same prefixed line (and
//! rendered fields) as a `tracing` event at the matching level; [`set_console_sink`] swaps it,
//! which is what eve's tests do with `vi.spyOn(console, …)`.
//!
//! `error`-level lines also mark the active OTel span, honouring the active context's error
//! content policy ([`crate::captures_error_content`]): with content disallowed only an `ERROR`
//! status is set, never a description or an `exception` event.

use std::sync::Arc;

use adam_instrumentation::telemetry_budget::truncate_telemetry_text;
use opentelemetry::trace::{Status, TraceContextExt};
use opentelemetry::{Context, KeyValue};
use parking_lot::RwLock;
use serde_json::{Map, Value as JsonValue};

use crate::error_content_context::captures_error_content;

const MAX_DETAIL_BYTES: usize = 16 * 1024;

/// `LogLevel`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}

impl LogLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            LogLevel::Debug => "debug",
            LogLevel::Info => "info",
            LogLevel::Warn => "warn",
            LogLevel::Error => "error",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "debug" => Some(LogLevel::Debug),
            "info" => Some(LogLevel::Info),
            "warn" => Some(LogLevel::Warn),
            "error" => Some(LogLevel::Error),
            _ => None,
        }
    }
}

/// Anything eve's logger accepts as a thrown value: a Rust error (optionally carrying a JS-style
/// class `name`), or a plain JSON value (what a workflow step boundary leaves of an `Error`).
#[derive(Clone, Debug)]
pub enum Throwable {
    Error {
        name: Option<String>,
        message: String,
        detail: String,
    },
    Value(JsonValue),
}

impl Throwable {
    /// A Rust error: its message and a detail dump that walks the `source()` chain.
    pub fn from_error(error: &(dyn std::error::Error + 'static)) -> Self {
        Self::named_error(None, error)
    }

    /// A Rust error standing in for a named JS error class (`TypeError`, …).
    pub fn named(name: impl Into<String>, error: &(dyn std::error::Error + 'static)) -> Self {
        Self::named_error(Some(name.into()), error)
    }

    fn named_error(name: Option<String>, error: &(dyn std::error::Error + 'static)) -> Self {
        let mut detail = format!("{error:?}");
        let mut source = error.source();
        while let Some(cause) = source {
            detail.push_str(&format!("\n[cause]: {cause:?}"));
            source = cause.source();
        }
        Throwable::Error {
            name,
            message: error.to_string(),
            detail,
        }
    }
}

impl From<JsonValue> for Throwable {
    fn from(value: JsonValue) -> Self {
        Throwable::Value(value)
    }
}

impl From<&str> for Throwable {
    fn from(value: &str) -> Self {
        Throwable::Value(JsonValue::String(value.to_string()))
    }
}

/// One structured field value; `Undefined` fields are dropped (`value === undefined`).
#[derive(Clone, Debug)]
pub enum LogValue {
    Json(JsonValue),
    Error(Throwable),
    Undefined,
}

impl From<JsonValue> for LogValue {
    fn from(value: JsonValue) -> Self {
        LogValue::Json(value)
    }
}

impl From<&str> for LogValue {
    fn from(value: &str) -> Self {
        LogValue::Json(JsonValue::String(value.to_string()))
    }
}

impl From<Throwable> for LogValue {
    fn from(value: Throwable) -> Self {
        LogValue::Error(value)
    }
}

/// `LogFields`, in insertion order.
pub type LogFields = Vec<(String, LogValue)>;

/// `LogRecord`: what a registered subscriber receives instead of a console line.
#[derive(Clone, Debug, PartialEq)]
pub struct LogRecord {
    pub level: LogLevel,
    pub namespace: String,
    pub message: String,
    pub fields: Option<Map<String, JsonValue>>,
}

type Subscriber = Arc<dyn Fn(&LogRecord) -> Result<(), String> + Send + Sync>;

/// Receives one console line: the level, `[eve:<namespace>] <message>`, and rendered fields.
pub type ConsoleSink = Arc<dyn Fn(LogLevel, &str, Option<&Map<String, JsonValue>>) + Send + Sync>;

static SUBSCRIBER: RwLock<Option<Subscriber>> = RwLock::new(None);
static CONSOLE: RwLock<Option<ConsoleSink>> = RwLock::new(None);

/// `setLogRecordSubscriber`: structured records go to `subscriber` instead of the console. A
/// subscriber that fails falls back to the console for that record.
pub fn set_log_record_subscriber(
    subscriber: Option<impl Fn(&LogRecord) -> Result<(), String> + Send + Sync + 'static>,
) {
    *SUBSCRIBER.write() = subscriber.map(|s| Arc::new(s) as Subscriber);
}

/// Replaces the console (`None` restores the default `tracing` sink).
pub fn set_console_sink(sink: Option<ConsoleSink>) {
    *CONSOLE.write() = sink;
}

fn default_console(level: LogLevel, line: &str, fields: Option<&Map<String, JsonValue>>) {
    let fields = fields.map(|f| JsonValue::Object(f.clone()).to_string());
    let fields = fields.as_deref().unwrap_or("");
    match level {
        LogLevel::Debug => tracing::debug!(target: "eve", "{line} {fields}"),
        LogLevel::Info => tracing::info!(target: "eve", "{line} {fields}"),
        LogLevel::Warn => tracing::warn!(target: "eve", "{line} {fields}"),
        LogLevel::Error => tracing::error!(target: "eve", "{line} {fields}"),
    }
}

/// `createLogger(namespace)`.
#[derive(Clone, Debug)]
pub struct Logger {
    namespace: String,
}

pub fn create_logger(namespace: impl Into<String>) -> Logger {
    Logger {
        namespace: namespace.into(),
    }
}

impl Logger {
    pub fn debug(&self, message: &str, fields: Option<LogFields>) {
        write(LogLevel::Debug, &self.namespace, message, fields.as_ref());
    }
    pub fn info(&self, message: &str, fields: Option<LogFields>) {
        write(LogLevel::Info, &self.namespace, message, fields.as_ref());
    }
    pub fn warn(&self, message: &str, fields: Option<LogFields>) {
        write(LogLevel::Warn, &self.namespace, message, fields.as_ref());
    }
    pub fn error(&self, message: &str, fields: Option<LogFields>) {
        write(LogLevel::Error, &self.namespace, message, fields.as_ref());
        record_on_active_span(message, fields.as_ref());
    }
}

/// `logError`: logs `error` (normalized through [`format_error`]) at `error` level and returns
/// its correlation id.
pub fn log_error(
    logger: &Logger,
    message: &str,
    error: impl Into<Throwable>,
    fields: Option<LogFields>,
) -> String {
    let formatted = format_error(&error.into(), None);
    let error_id = formatted
        .get("errorId")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .unwrap_or_else(create_error_id);
    let mut fields = fields.unwrap_or_default();
    fields.retain(|(key, _)| key != "error");
    fields.push(("error".into(), LogValue::Json(JsonValue::Object(formatted))));
    logger.error(message, Some(fields));
    error_id
}

/// `createErrorId`: a random UUID correlating one failure across log lines and events.
pub fn create_error_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// `formatError`: `{ errorId, message, name?, detail }`.
pub fn format_error(error: &Throwable, error_id: Option<&str>) -> Map<String, JsonValue> {
    let mut details = Map::new();
    details.insert(
        "errorId".into(),
        JsonValue::String(error_id.map_or_else(create_error_id, str::to_string)),
    );
    details.insert("message".into(), JsonValue::String(error_message(error)));
    if let Some(name) = error_name(error) {
        details.insert("name".into(), JsonValue::String(name));
    }
    details.insert("detail".into(), JsonValue::String(inspect_error(error)));
    details
}

fn error_name(error: &Throwable) -> Option<String> {
    let name = match error {
        Throwable::Error { name, .. } => name.clone(),
        Throwable::Value(JsonValue::Object(object)) => object
            .get("name")
            .and_then(JsonValue::as_str)
            .filter(|name| !name.is_empty())
            .map(str::to_string),
        Throwable::Value(_) => None,
    };
    name.filter(|name| name != "Error")
}

fn error_message(error: &Throwable) -> String {
    match error {
        Throwable::Error { message, .. } => message.clone(),
        Throwable::Value(JsonValue::String(message)) => message.clone(),
        Throwable::Value(JsonValue::Object(object)) => match object.get("message") {
            Some(JsonValue::String(message)) => message.clone(),
            _ => JsonValue::Object(object.clone()).to_string(),
        },
        Throwable::Value(JsonValue::Null) => "unknown error".into(),
        Throwable::Value(other) => other.to_string(),
    }
}

/// `inspectError`: a bounded diagnostic dump (the cause chain for errors).
pub fn inspect_error(error: &Throwable) -> String {
    let raw = match error {
        Throwable::Error { detail, .. } => detail.clone(),
        Throwable::Value(value) => serde_json::to_string_pretty(value).unwrap_or_default(),
    };
    truncate_bytes(&raw, MAX_DETAIL_BYTES)
}

fn truncate_bytes(value: &str, max_bytes: usize) -> String {
    if value.len() <= max_bytes {
        return value.to_string();
    }
    let mut end = max_bytes;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}<…truncated>", &value[..end])
}

/// `recordErrorOnSpan`.
pub fn record_error_on_span(context: &Context, error: &Throwable) {
    let span = context.span();
    if !captures_error_content() {
        span.set_status(Status::error(""));
        return;
    }
    let message = truncate_telemetry_text(&error_message(error), 4096);
    let name = match error {
        Throwable::Error { name, .. } => {
            truncate_telemetry_text(name.as_deref().unwrap_or("Error"), 128)
        }
        Throwable::Value(_) => "Error".to_string(),
    };
    span.set_status(Status::error(message.clone()));
    record_exception(&span, message, name, Some(inspect_error(error)));
}

fn record_exception(
    span: &opentelemetry::trace::SpanRef<'_>,
    message: String,
    name: String,
    stack: Option<String>,
) {
    let mut attributes = vec![
        KeyValue::new("exception.message", message),
        KeyValue::new("exception.type", name),
    ];
    if let Some(stack) = stack {
        attributes.push(KeyValue::new("exception.stacktrace", stack));
    }
    span.add_event("exception", attributes);
}

/// The configured `EVE_LOG_LEVEL` threshold, read per call; `info` when unset or invalid.
fn threshold() -> LogLevel {
    std::env::var("EVE_LOG_LEVEL")
        .ok()
        .and_then(|value| LogLevel::parse(&value))
        .unwrap_or(LogLevel::Info)
}

/// `isLogLevelEnabled`.
pub fn is_log_level_enabled(level: LogLevel) -> bool {
    level >= threshold()
}

fn write(level: LogLevel, namespace: &str, message: &str, fields: Option<&LogFields>) {
    if !is_log_level_enabled(level) {
        return;
    }
    let rendered = fields.map(render_fields);
    let subscriber = SUBSCRIBER.read().clone();
    if let Some(subscriber) = subscriber {
        let record = LogRecord {
            level,
            namespace: namespace.to_string(),
            message: message.to_string(),
            fields: rendered.clone(),
        };
        if subscriber(&record).is_ok() {
            return;
        }
    }
    let line = format!("[eve:{namespace}] {message}");
    let console = CONSOLE.read().clone();
    match console {
        Some(sink) => sink(level, &line, rendered.as_ref()),
        None => default_console(level, &line, rendered.as_ref()),
    }
}

fn render_fields(fields: &LogFields) -> Map<String, JsonValue> {
    let mut out = Map::new();
    for (key, value) in fields {
        match value {
            LogValue::Undefined => {}
            LogValue::Error(error) => {
                out.insert(key.clone(), JsonValue::Object(format_error(error, None)));
            }
            LogValue::Json(value) => {
                out.insert(key.clone(), value.clone());
            }
        }
    }
    out
}

fn is_formatted_error(value: &JsonValue) -> bool {
    value.get("errorId").is_some_and(JsonValue::is_string)
        && value.get("message").is_some_and(JsonValue::is_string)
}

fn record_on_active_span(message: &str, fields: Option<&LogFields>) {
    let context = Context::current();
    if !context.has_active_span() {
        return;
    }
    let error = fields.and_then(|fields| {
        fields
            .iter()
            .find(|(key, _)| key == "error")
            .map(|(_, value)| value)
    });
    let span = context.span();
    if !captures_error_content() {
        let is_error = match error {
            Some(LogValue::Error(_)) => true,
            Some(LogValue::Json(value)) => is_formatted_error(value),
            _ => false,
        };
        if is_error {
            span.set_status(Status::error(""));
        }
        return;
    }
    match error {
        Some(LogValue::Error(error)) => record_error_on_span(&context, error),
        Some(LogValue::Json(value)) if is_formatted_error(value) => {
            let message = truncate_telemetry_text(value["message"].as_str().unwrap_or(""), 4096);
            let name = value["name"]
                .as_str()
                .map_or_else(|| "Error".to_string(), |n| truncate_telemetry_text(n, 128));
            let stack = value["detail"]
                .as_str()
                .map(|detail| truncate_telemetry_text(detail, 8192));
            span.set_status(Status::error(message.clone()));
            record_exception(&span, message, name, stack);
        }
        _ => {
            let attributes = fields
                .map(render_fields)
                .unwrap_or_default()
                .into_iter()
                .map(|(key, value)| {
                    let value = match value {
                        JsonValue::String(text) => text,
                        other => other.to_string(),
                    };
                    KeyValue::new(key, value)
                })
                .collect::<Vec<_>>();
            span.add_event(message.to_string(), attributes);
        }
    }
}

#[cfg(test)]
#[path = "logging_eve_tests.rs"]
mod eve_tests;
