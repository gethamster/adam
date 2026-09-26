//! 1:1 ports of eve's `tracing/content-span-processor.test.ts` ("contentFilteringProcessor").
//!
//! Not ported, per the module docs — the Rust SDK hands `on_end` an owned `SpanData` and
//! `on_start` a live span shared by every processor, so none of eve's JS `Proxy`-facade cases have
//! a counterpart:
//! - "redacts initial attributes before onStart without exposing the original"
//! - "reuses and refreshes one facade from onStart through onEnd"
//! - "keeps SDK methods bound to the original span"
//! - "continues refreshing after a processor freezes the facade"
//!
//! Also not ported:
//! - "drops the span when one decision combines emission and redaction": the combined
//!   emit-and-redact decision is unrepresentable in the typed `SpanExportDecision` enum.
//! - "preserves local trace session release through the wrapper": adam's `SpanProcessor` has no
//!   `releaseConversation` passthrough to forward.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use opentelemetry::trace::{
    Event, SpanContext, SpanId, SpanKind, Status, TraceFlags, TraceId, TraceState, Tracer,
    TracerProvider,
};
use opentelemetry::{KeyValue, Value};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SdkTracerProvider, Span, SpanData, SpanEvents, SpanProcessor};

use super::content_filtering_processor;
use crate::span_export_policy::{
    SpanAttributeDecision, SpanExportAttributeValue, SpanExportDecision, SpanExportPolicy,
};
use adam_protocol::ChannelAudience;

#[derive(Debug, Default)]
struct RecordingProcessor {
    ended: Mutex<Vec<SpanData>>,
}

impl RecordingProcessor {
    fn ended(&self) -> Vec<SpanData> {
        self.ended.lock().unwrap().clone()
    }
}

impl SpanProcessor for RecordingProcessor {
    fn on_start(&self, _span: &mut Span, _cx: &opentelemetry::Context) {}
    fn on_end(&self, span: SpanData) {
        self.ended.lock().unwrap().push(span);
    }
    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }
    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
}

fn span_named(name: &'static str, attributes: &[(&'static str, Value)]) -> SpanData {
    SpanData {
        span_context: SpanContext::new(
            TraceId::from_hex(&"a".repeat(32)).unwrap(),
            SpanId::from_hex(&"b".repeat(16)).unwrap(),
            TraceFlags::SAMPLED,
            false,
            TraceState::default(),
        ),
        parent_span_id: SpanId::INVALID,
        parent_span_is_remote: false,
        span_kind: SpanKind::Internal,
        name: name.into(),
        start_time: std::time::UNIX_EPOCH,
        end_time: std::time::UNIX_EPOCH,
        attributes: attributes
            .iter()
            .map(|(k, v)| KeyValue::new(*k, v.clone()))
            .collect(),
        dropped_attributes_count: 0,
        events: SpanEvents::default(),
        links: Default::default(),
        status: Status::Unset,
        instrumentation_scope: opentelemetry::InstrumentationScope::builder("adam").build(),
    }
}

fn span(attributes: &[(&'static str, Value)]) -> SpanData {
    span_named("span", attributes)
}

fn attrs(span: &SpanData) -> BTreeMap<String, Value> {
    span.attributes
        .iter()
        .map(|kv| (kv.key.as_str().to_string(), kv.value.clone()))
        .collect()
}

fn expected(pairs: &[(&str, Value)]) -> BTreeMap<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

fn span_policy(
    hook: impl Fn(&crate::span_export_policy::SpanExportContext) -> SpanExportDecision
    + Send
    + Sync
    + 'static,
) -> SpanExportPolicy {
    SpanExportPolicy {
        span: Some(Arc::new(hook)),
        attribute: None,
    }
}

fn redact(inputs: bool, outputs: bool) -> SpanExportPolicy {
    span_policy(move |_| SpanExportDecision::Redact { inputs, outputs })
}

fn run(policies: Vec<SpanExportPolicy>, span: SpanData) -> Vec<SpanData> {
    let downstream = Arc::new(RecordingProcessor::default());
    content_filtering_processor(downstream.clone(), policies).on_end(span);
    downstream.ended()
}

#[test]
fn forwards_the_span_untouched_when_the_destination_declined_nothing() {
    let original = span(&[("gen_ai.input.messages", "what the user said".into())]);
    let ended = run(Vec::new(), original.clone());
    assert_eq!(ended.len(), 1);
    assert_eq!(attrs(&ended[0]), attrs(&original));
    assert_eq!(ended[0].span_context, original.span_context);
}

#[test]
fn forwards_a_copy_without_what_the_destination_declined() {
    let ended = run(
        vec![redact(true, false)],
        span(&[
            ("gen_ai.input.messages", "what the user said".into()),
            ("ai.response.text", "what the model said".into()),
        ]),
    );
    assert_eq!(
        attrs(&ended[0]),
        expected(&[("ai.response.text", "what the model said".into())])
    );
}

#[test]
fn drops_the_span_when_its_policy_throws() {
    let ended = run(
        vec![span_policy(|_| panic!("policy failed"))],
        span(&[
            ("gen_ai.input.messages", "what the user said".into()),
            ("service.name", "weather".into()),
        ]),
    );
    assert!(ended.is_empty());
}

#[test]
fn drops_the_span_when_a_redaction_decision_names_no_direction() {
    let ended = run(
        vec![redact(false, false)],
        span(&[("gen_ai.input.messages", "what the user said".into())]),
    );
    assert!(ended.is_empty());
}

#[test]
fn reports_the_content_policy_visible_to_each_destination() {
    let original = span(&[
        ("agent.trace.content.input", true.into()),
        ("agent.trace.content.output", true.into()),
        ("gen_ai.input.messages", "what the user said".into()),
    ]);
    let ended = run(vec![redact(true, false)], original.clone());
    assert_eq!(
        attrs(&ended[0]),
        expected(&[
            ("agent.trace.content.input", false.into()),
            ("agent.trace.content.output", true.into()),
        ])
    );
    assert_eq!(attrs(&original).len(), 3);
}

#[test]
fn leaves_the_original_span_s_attributes_in_place_for_the_other_destinations() {
    let kept = Arc::new(RecordingProcessor::default());
    let declined = Arc::new(RecordingProcessor::default());
    let original = span(&[("gen_ai.input.messages", "what the user said".into())]);

    content_filtering_processor(declined.clone(), vec![redact(true, true)])
        .on_end(original.clone());
    kept.on_end(original);

    assert!(attrs(&declined.ended()[0]).is_empty());
    assert_eq!(
        attrs(&kept.ended()[0]),
        expected(&[("gen_ai.input.messages", "what the user said".into())])
    );
}

#[test]
fn keeps_the_rest_of_the_span_surface_reachable_on_the_copy() {
    let original = span(&[("gen_ai.input.messages", "what the user said".into())]);
    let ended = run(vec![redact(true, true)], original.clone());
    assert_eq!(ended[0].span_context, original.span_context);
    assert_eq!(ended[0].name, original.name);
}

#[test]
fn withholds_exception_details_when_outputs_are_declined() {
    let mut original = span(&[("service.name", "weather".into())]);
    original.events.events = vec![
        Event::new(
            "exception",
            std::time::UNIX_EPOCH,
            vec![KeyValue::new("exception.message", "private output")],
            0,
        ),
        Event::new(
            "turn.completed",
            std::time::UNIX_EPOCH,
            vec![KeyValue::new("detail", "private event data")],
            0,
        ),
    ];
    original.status = Status::error("private failure detail");

    let ended = run(
        vec![span_policy(|context| SpanExportDecision::Redact {
            inputs: false,
            outputs: context.name != "metadata",
        })],
        original.clone(),
    );

    let visible = &ended[0];
    let events: Vec<(String, usize)> = visible
        .events
        .events
        .iter()
        .map(|e| (e.name.to_string(), e.attributes.len()))
        .collect();
    assert_eq!(events, [("turn.completed".to_string(), 0)]);
    assert_eq!(
        visible.status,
        Status::Error {
            description: "".into()
        }
    );
    assert_eq!(original.events.events.len(), 2);
    assert_eq!(original.status, Status::error("private failure detail"));
}

#[test]
fn facades_a_real_open_telemetry_span_across_both_callbacks() {
    let downstream = Arc::new(RecordingProcessor::default());
    let filtering = content_filtering_processor(downstream.clone(), vec![redact(true, false)]);

    #[derive(Debug)]
    struct Shared(Arc<dyn SpanProcessor>);
    impl SpanProcessor for Shared {
        fn on_start(&self, span: &mut Span, cx: &opentelemetry::Context) {
            self.0.on_start(span, cx);
        }
        fn on_end(&self, span: SpanData) {
            self.0.on_end(span);
        }
        fn force_flush(&self) -> OTelSdkResult {
            self.0.force_flush()
        }
        fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
            self.0.shutdown_with_timeout(timeout)
        }
    }

    let provider = SdkTracerProvider::builder()
        .with_span_processor(Shared(filtering))
        .build();
    let tracer = provider.tracer("test");
    let mut live = tracer
        .span_builder("test")
        .with_attributes(vec![KeyValue::new(
            "gen_ai.input.messages",
            "what the user said",
        )])
        .start(&tracer);
    use opentelemetry::trace::Span as _;
    live.set_attribute(KeyValue::new("ai.response.text", "what the model said"));
    let context = live.span_context().clone();
    live.end();

    let ended = downstream.ended();
    assert_eq!(ended.len(), 1);
    assert_eq!(ended[0].span_context, context);
    assert_eq!(
        attrs(&ended[0]),
        expected(&[("ai.response.text", "what the model said".into())])
    );
}

fn audience_policy() -> SpanExportPolicy {
    span_policy(|context| {
        if context.audience == ChannelAudience::Public {
            SpanExportDecision::Emit { emit: true }
        } else {
            SpanExportDecision::Redact {
                inputs: true,
                outputs: true,
            }
        }
    })
}

#[test]
fn retains_content_for_the_s_audience_s() {
    for (audience, retained) in [("public", true), ("private", false), ("unknown", false)] {
        let ended = run(
            vec![audience_policy()],
            span(&[
                ("agent.channel.audience", audience.into()),
                ("gen_ai.input.messages", "input".into()),
                ("ai.response.text", "output".into()),
            ]),
        );
        let mut want = expected(&[("agent.channel.audience", audience.into())]);
        if retained {
            want.insert("gen_ai.input.messages".into(), "input".into());
            want.insert("ai.response.text".into(), "output".into());
        }
        assert_eq!(attrs(&ended[0]), want, "{audience}");
    }
}

#[test]
fn fails_closed_when_audience_attributes_disagree() {
    let ended = run(
        vec![audience_policy()],
        span(&[
            ("agent.channel.audience", "public".into()),
            ("gen_ai.input.messages", "private".into()),
            ("ai.settings.context.eve.channel.audience", "private".into()),
        ]),
    );
    assert!(!attrs(&ended[0]).contains_key("gen_ai.input.messages"));
}

#[test]
fn passes_only_attributes_visible_after_earlier_policy_stages() {
    let keys = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = keys.clone();
    let ended = run(
        vec![
            redact(true, false),
            SpanExportPolicy {
                span: None,
                attribute: Some(Arc::new(move |input| {
                    seen.lock().unwrap().push(input.key.to_string());
                    SpanAttributeDecision::Emit { emit: true }
                })),
            },
        ],
        span(&[
            ("gen_ai.input.messages", "private input".into()),
            ("service.name", "weather".into()),
        ]),
    );
    let keys = keys.lock().unwrap().clone();
    assert!(!keys.contains(&"gen_ai.input.messages".to_string()));
    assert!(keys.contains(&"service.name".to_string()));
    assert_eq!(
        attrs(&ended[0]),
        expected(&[("service.name", "weather".into())])
    );
}

#[test]
fn can_drop_an_individual_span() {
    let ended = run(
        vec![span_policy(|context| SpanExportDecision::Emit {
            emit: context.name != "private-work",
        })],
        span_named("private-work", &[]),
    );
    assert!(ended.is_empty());
}

#[test]
fn can_drop_and_replace_individual_attributes() {
    // eve's `ambiguous` (emit + replace) and `missing` (replace without a value) decisions are
    // not constructible here; a throwing attribute hook stands in for the invalid-decision path,
    // which eve also drops.
    let ended = run(
        vec![SpanExportPolicy {
            span: None,
            attribute: Some(Arc::new(|input| match input.key {
                "secret" => SpanAttributeDecision::Emit { emit: false },
                "email" => SpanAttributeDecision::Replace {
                    value: SpanExportAttributeValue::String("[redacted]".into()),
                },
                "ambiguous" => panic!("invalid attribute decision"),
                _ => SpanAttributeDecision::Emit { emit: true },
            })),
        }],
        span(&[
            ("ambiguous", "original".into()),
            ("email", "ada@example.com".into()),
            ("secret", "value".into()),
        ]),
    );
    assert_eq!(
        attrs(&ended[0]),
        expected(&[("email", "[redacted]".into())])
    );
}
