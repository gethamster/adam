//! Port of eve's `internal/instrumentation.test.ts` (`isInstrumentationChannelKind`,
//! `normalizeInstrumentationChannelKind`, `resolveInstrumentationProjection`).
//!
//! eve hands the resolver a fake `Logger` and counts `log.warn` calls; adam logs through
//! `tracing`, so each case installs a thread-local subscriber that counts `WARN` events.
//!
//! Adapted: "warns, observes the rejection, and returns undefined for a thenable" — a Rust
//! projector is synchronous and returns a `Result`, so it cannot hand back an unobserved promise;
//! "warns and returns undefined for a record outside the eve JSON contract" — the projector
//! returns a `serde_json::Value`, which cannot hold a `Map` (or any other non-JSON value).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_protocol::InstrumentationChannelKind;
use serde_json::json;

use super::*;

struct WarnCounter(Arc<AtomicUsize>);

impl tracing::Subscriber for WarnCounter {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() == tracing::Level::WARN {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

/// Runs `f` with a warning counter installed and returns its result with the warning count.
fn counting_warnings<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let warnings = Arc::new(AtomicUsize::new(0));
    let result = tracing::subscriber::with_default(WarnCounter(warnings.clone()), f);
    (result, warnings.load(Ordering::SeqCst))
}

/// eve: "accepts framework kinds and path-derived channel kinds".
#[test]
fn accepts_framework_kinds_and_path_derived_channel_kinds() {
    for kind in ["http", "schedule", "subagent", "channel:support"] {
        assert!(InstrumentationChannelKind::is_valid(kind), "{kind}");
    }
}

/// eve: "rejects the unknown fallback and unregistered kinds".
#[test]
fn rejects_the_unknown_fallback_and_unregistered_kinds() {
    for kind in ["unknown", "slack", ""] {
        assert!(!InstrumentationChannelKind::is_valid(kind), "{kind:?}");
    }
}

/// eve: "passes through valid kinds".
#[test]
fn passes_through_valid_kinds() {
    assert_eq!(
        InstrumentationChannelKind::normalize(Some("http")).as_str(),
        "http"
    );
    assert_eq!(
        InstrumentationChannelKind::normalize(Some("channel:support")).as_str(),
        "channel:support"
    );
}

/// eve: "falls back to unknown for missing or unrecognized kinds".
#[test]
fn falls_back_to_unknown_for_missing_or_unrecognized_kinds() {
    assert_eq!(
        InstrumentationChannelKind::normalize(None).as_str(),
        "unknown"
    );
    assert_eq!(
        InstrumentationChannelKind::normalize(Some("slack")).as_str(),
        "unknown"
    );
}

/// eve: "returns the record a projector produced".
#[test]
fn returns_the_record_a_projector_produced() {
    let (projection, warnings) = counting_warnings(|| {
        resolve_instrumentation_projection(|| Ok(json!({ "a": "1" })), "test")
    });
    assert_eq!(
        projection.map(serde_json::Value::Object),
        Some(json!({ "a": "1" }))
    );
    assert_eq!(warnings, 0);
}

/// eve: "warns and returns undefined when the projector throws".
#[test]
fn warns_and_returns_undefined_when_the_projector_throws() {
    let (projection, warnings) =
        counting_warnings(|| resolve_instrumentation_projection(|| Err("boom".into()), "test"));
    assert_eq!(projection, None);
    assert_eq!(warnings, 1);
}

/// eve: "returns undefined without warning for an undefined result".
#[test]
fn returns_undefined_without_warning_for_an_undefined_result() {
    let (projection, warnings) = counting_warnings(|| {
        resolve_instrumentation_projection(|| Ok(serde_json::Value::Null), "test")
    });
    assert_eq!(projection, None);
    assert_eq!(warnings, 0);
}

/// eve: "warns and returns undefined for a non-record result".
#[test]
fn warns_and_returns_undefined_for_a_non_record_result() {
    let (projections, warnings) = counting_warnings(|| {
        [
            resolve_instrumentation_projection(|| Ok(json!("nope")), "test"),
            resolve_instrumentation_projection(|| Ok(json!([1, 2, 3])), "test"),
        ]
    });
    assert_eq!(projections, [None, None]);
    assert_eq!(warnings, 2);
}
