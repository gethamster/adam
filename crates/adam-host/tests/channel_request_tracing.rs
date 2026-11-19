//! Port of the request-tracing half of eve's `internal/nitro/routes/channel-dispatch.test.ts`
//! (`dispatchChannelRequest tracing`, `… without an OTel provider`, `… with request tracing not
//! enabled`) against `adam_host::dispatch::mount` and `adam_host::request_tracing`.
//!
//! eve registers a `BasicTracerProvider` with an `InMemorySpanExporter`, a W3C propagator, and an
//! instrumentation runtime whose `otelSettings.traceChannelRequests` gates the span. adam does
//! the same through `opentelemetry::global` and `register_instrumentation_runtime`. Those are
//! process-wide slots, so every case here holds [`GLOBALS`] for its whole run; this file is its
//! own test binary so the other dispatch cases never see a live provider.
//!
//! Adapted:
//! - "captures the created SERVER span context on channel delivery metadata" does not assert
//!   `requestId: "iad1::request-1"`: adam reads no Vercel `x-vercel-id` header (see
//!   `channel_dispatch.rs`).
//! - "records failure status and rethrows when runtime-bundle resolution fails": adam resolves
//!   the channel bundle once at boot, so no per-request resolution can fail. The case keeps the
//!   intent (a request that fails by unwinding rather than by returning a response still ends
//!   its span with an `ERROR` status and no exception content, and the failure propagates) with
//!   a panicking handler.

mod support;

use std::sync::Arc;

use adam_channel::compiled_channel::set_channel_instrumentation_kind;
use adam_channel::define_channel::{ChannelDefinition, define_channel};
use adam_channel::http::ChannelResponse;
use adam_channel::routes::post;
use adam_host::state::AppState;
use adam_instrumentation::dispatch::{
    CreateInstrumentationHooksOptions, create_instrumentation_hooks,
};
use adam_instrumentation::lifecycle::InstrumentationHooksInput;
use adam_instrumentation_runtime::{
    InstrumentationRuntime, NoInstrumentationContextRunner, register_instrumentation_runtime,
};
use adam_protocol::{SessionCommand, SessionCommandResult, SessionSendCommandResult};
use adam_tracing::{OtelHarnessSettings, is_agent_trace_context};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures::FutureExt as _;
use http_body_util::BodyExt;
use opentelemetry::trace::{
    FutureExt as _, Span as _, SpanKind, Status, TraceContextExt, Tracer, TracerProvider as _,
};
use opentelemetry::{Context, Value, global};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use parking_lot::Mutex;
use serde_json::Value as JsonValue;
use support::{RecordingRuntime, post_channel, resolve, test_state};
use tower::ServiceExt;

/// Serializes every case: the tracer provider, propagator and instrumentation runtime are
/// process-global.
static GLOBALS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// `registerChannelRequestTracing(enabled)`.
fn register_channel_request_tracing(enabled: bool) {
    let runtime = InstrumentationRuntime::new(
        None,
        Arc::new(|| Box::pin(async {})),
        create_instrumentation_hooks(
            InstrumentationHooksInput::Flat(Vec::new()),
            CreateInstrumentationHooksOptions::default(),
        ),
        None,
        false,
        false,
        None,
        None,
        Some(OtelHarnessSettings {
            function_id: None,
            trace_channel_requests: enabled,
            trace_policy: None,
            record_inputs: false,
            record_outputs: false,
        }),
        Vec::new(),
        Arc::new(NoInstrumentationContextRunner),
        None,
        Arc::new(|| Box::pin(async {})),
    );
    register_instrumentation_runtime(Arc::new(runtime));
}

/// A live provider with an in-memory exporter, installed as the global provider.
struct LiveProvider {
    exporter: InMemorySpanExporter,
    provider: SdkTracerProvider,
}

impl LiveProvider {
    fn install() -> Self {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        global::set_tracer_provider(provider.clone());
        global::set_text_map_propagator(TraceContextPropagator::new());
        Self { exporter, provider }
    }

    fn finished_spans(&self) -> Vec<SpanData> {
        self.provider.force_flush().unwrap();
        self.exporter.get_finished_spans().unwrap()
    }
}

/// eve's `afterEach`: tracing off, the global provider back to the no-op default.
fn reset_globals() {
    register_channel_request_tracing(false);
    global::set_tracer_provider(opentelemetry::trace::noop::NoopTracerProvider::new());
    global::set_text_map_propagator(opentelemetry::propagation::TextMapCompositePropagator::new(
        Vec::new(),
    ));
}

fn attr<'a>(span: &'a SpanData, key: &str) -> Option<&'a Value> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| &kv.value)
}

fn exception_events(span: &SpanData) -> usize {
    span.events
        .iter()
        .filter(|event| event.name == "exception")
        .count()
}

/// `createEvent(...)` as an axum request: `https://eve.test` via the host and forwarded-proto
/// headers adam's URL resolution honours.
fn request(method: &str, path: &str, headers: &[(&str, &str)], body: &str) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "eve.test")
        .header("x-forwarded-proto", "https");
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder.body(Body::from(body.to_string())).unwrap()
}

async fn dispatch(state: Arc<AppState>, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let response = adam_host::dispatch::mount(state)
        .oneshot(request)
        .await
        .unwrap();
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    (status, body)
}

fn ok_slack_state() -> Arc<AppState> {
    let channel = post_channel("/slack", |_, _| async {
        Ok(ChannelResponse::text(StatusCode::OK, "ok"))
    });
    test_state(Arc::default(), resolve("slack", channel))
}

/// `mockRouteSendRuntime()`: a `channel:slack` route that sends through `args.from`.
fn route_send_state() -> (Arc<RecordingRuntime>, Arc<AppState>) {
    let runtime = Arc::new(RecordingRuntime::default());
    *runtime.answer.lock() = Some(SessionCommandResult::Send(
        SessionSendCommandResult::Accepted {
            receipt: None,
            session_id: "session-1".into(),
            delivery_id: None,
        },
    ));
    let channel = define_channel(
        ChannelDefinition::<()>::new(vec![post("/slack", |_, args| async move {
            (args.from)("thread-1")?
                .send("hello", Default::default())
                .await?;
            Ok(ChannelResponse::text(StatusCode::OK, "ok"))
        })])
        .kind_hint("channel:slack"),
    );
    let state = test_state(runtime.clone(), resolve("slack", channel));
    (runtime, state)
}

fn recorded_delivery(runtime: &RecordingRuntime) -> adam_protocol::ChannelDeliveryMetadata {
    let calls = runtime.continuations.lock().clone();
    let SessionCommand::Send(send) = &calls[0].1 else {
        panic!("expected a send command");
    };
    send.delivery
        .clone()
        .expect("send carries delivery metadata")
}

// ---------------------------------------------------------------------------------------------
// dispatchChannelRequest tracing
// ---------------------------------------------------------------------------------------------

/// "uses the semantic request name"
#[tokio::test]
async fn uses_the_semantic_request_name() {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(true);

    dispatch(ok_slack_state(), request("POST", "/slack", &[], "")).await;

    let spans = live.finished_spans();
    reset_globals();
    let span = &spans[0];
    assert_eq!(span.name, "agent.channel.request");
    assert_eq!(attr(span, "http.route"), Some(&Value::from("/slack")));
    assert_eq!(
        attr(span, "operation.name"),
        Some(&Value::from("agent.channel.request"))
    );
    assert_eq!(
        attr(span, "resource.name"),
        Some(&Value::from("agent.channel.request"))
    );
}

/// "emits one semantic SERVER span with route, method, channel, and status attributes"
#[tokio::test]
async fn emits_one_semantic_server_span_with_route_method_channel_and_status_attributes() {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(true);
    let observed: Arc<Mutex<Option<(bool, usize)>>> = Arc::default();
    let exporter = live.exporter.clone();
    let channel = define_channel(
        ChannelDefinition::<()>::new(vec![post("/slack", {
            let observed = observed.clone();
            move |_, _| {
                let observed = observed.clone();
                let exporter = exporter.clone();
                async move {
                    *observed.lock() = Some((
                        is_agent_trace_context(&Context::current()),
                        exporter.get_finished_spans().unwrap().len(),
                    ));
                    Ok(ChannelResponse::text(StatusCode::OK, "ok"))
                }
            }
        })])
        .kind_hint("channel:slack"),
    );
    let state = test_state(Arc::default(), resolve("slack", channel));

    let (status, _) = dispatch(state, request("POST", "/slack", &[], "")).await;

    let spans = live.finished_spans();
    reset_globals();
    assert_eq!(status, StatusCode::OK);
    // The handler ran in the agent trace context, and the span had not ended yet.
    assert_eq!(*observed.lock(), Some((true, 0)));
    assert_eq!(spans.len(), 1);
    let span = &spans[0];
    assert_eq!(span.name, "agent.channel.request");
    assert_eq!(span.span_kind, SpanKind::Server);
    for (key, value) in [
        ("eve.channel.kind", Value::from("channel:slack")),
        ("eve.channel.name", Value::from("slack")),
        ("http.request.method", Value::from("POST")),
        ("http.response.status_code", Value::I64(200)),
        ("http.route", Value::from("/slack")),
        ("server.address", Value::from("eve.test")),
        ("url.scheme", Value::from("https")),
    ] {
        assert_eq!(attr(span, key), Some(&value), "{key}");
    }
    assert_eq!(span.status, Status::Unset);
}

/// "stamps the instrumentation kind for a behaviorless authored channel, not the http adapter kind"
#[tokio::test]
async fn stamps_the_instrumentation_kind_for_a_behaviorless_authored_channel_not_the_http_adapter_kind()
 {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(true);
    let channel = post_channel("/slack", |_, _| async {
        Ok(ChannelResponse::text(StatusCode::OK, "ok"))
    });
    assert_eq!(channel.adapter.kind, "http");
    set_channel_instrumentation_kind(&channel, "channel:support");
    let state = test_state(Arc::default(), resolve("slack", channel));

    dispatch(state, request("POST", "/slack", &[], "")).await;

    let spans = live.finished_spans();
    reset_globals();
    assert_eq!(
        attr(&spans[0], "eve.channel.kind"),
        Some(&Value::from("channel:support"))
    );
}

/// "makes a span created inside the handler a child of the request span"
#[tokio::test]
async fn makes_a_span_created_inside_the_handler_a_child_of_the_request_span() {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(true);
    let channel = post_channel("/slack", |_, _| async {
        // Model hook.resume: a nested span opened under the active context.
        tokio::task::yield_now().await;
        global::tracer_provider()
            .tracer("test.nested")
            .start("hook.resume")
            .end();
        Ok(ChannelResponse::text(StatusCode::OK, "ok"))
    });
    let state = test_state(Arc::default(), resolve("slack", channel));

    dispatch(state, request("POST", "/slack", &[], "")).await;

    let spans = live.finished_spans();
    reset_globals();
    let server = spans
        .iter()
        .find(|span| span.name == "agent.channel.request")
        .expect("request span");
    let nested = spans
        .iter()
        .find(|span| span.name == "hook.resume")
        .expect("nested span");
    assert_eq!(
        nested.span_context.trace_id(),
        server.span_context.trace_id()
    );
    assert_eq!(nested.parent_span_id, server.span_context.span_id());
}

/// "captures the created SERVER span context on channel delivery metadata"
#[tokio::test]
async fn captures_the_created_server_span_context_on_channel_delivery_metadata() {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(true);
    let (runtime, state) = route_send_state();

    dispatch(
        state,
        request(
            "POST",
            "/slack",
            &[(
                "traceparent",
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            )],
            "",
        ),
    )
    .await;

    let spans = live.finished_spans();
    reset_globals();
    let server = &spans[0];
    let delivery = recorded_delivery(&runtime);
    assert_eq!(delivery.channel_kind, "channel:slack");
    assert_eq!(delivery.channel_name, "slack");
    let trace_context = delivery
        .request_trace_context
        .expect("request trace context");
    assert_eq!(
        trace_context.span_id,
        server.span_context.span_id().to_string()
    );
    assert_eq!(
        trace_context.trace_flags,
        u32::from(server.span_context.trace_flags().to_u8())
    );
    assert_eq!(
        trace_context.trace_id,
        server.span_context.trace_id().to_string()
    );
    assert_ne!(trace_context.span_id, "b7ad6b7169203331");
}

/// "adopts an incoming traceparent as the request span's parent"
#[tokio::test]
async fn adopts_an_incoming_traceparent_as_the_request_span_s_parent() {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(true);
    let trace_id = "0af7651916cd43dd8448eb211c80319c";
    let parent_id = "b7ad6b7169203331";
    let traceparent = format!("00-{trace_id}-{parent_id}-01");

    dispatch(
        ok_slack_state(),
        request("POST", "/slack", &[("traceparent", &traceparent)], ""),
    )
    .await;

    let spans = live.finished_spans();
    reset_globals();
    assert_eq!(spans[0].span_context.trace_id().to_string(), trace_id);
    assert_eq!(spans[0].parent_span_id.to_string(), parent_id);
}

/// "marks failed request spans without exporting exception content"
#[tokio::test]
async fn marks_failed_request_spans_without_exporting_exception_content() {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(true);
    let channel = post_channel("/slack", |_, _| async { Err("handler exploded".into()) });
    let state = test_state(Arc::default(), resolve("slack", channel));

    let (status, body) = dispatch(state, request("POST", "/slack", &[], "")).await;

    let spans = live.finished_spans();
    reset_globals();
    // The existing JSON 500 conversion is unchanged.
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let body: JsonValue = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["ok"], false);
    assert!(body["errorId"].is_string());
    let span = &spans[0];
    assert_eq!(
        attr(span, "http.response.status_code"),
        Some(&Value::I64(500))
    );
    assert_eq!(span.status, Status::error(""));
    assert_eq!(exception_events(span), 0);
}

/// "records failure status and rethrows when runtime-bundle resolution fails" (adapted: see the
/// module docs)
#[tokio::test]
async fn records_failure_status_and_rethrows_when_runtime_bundle_resolution_fails() {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(true);
    let channel = post_channel("/slack", |_, _| async {
        if true {
            panic!("bundle boom");
        }
        Ok(ChannelResponse::text(StatusCode::OK, "unreachable"))
    });
    let state = test_state(Arc::default(), resolve("slack", channel));

    let outcome = std::panic::AssertUnwindSafe(dispatch(state, request("POST", "/slack", &[], "")))
        .catch_unwind()
        .await;

    let spans = live.finished_spans();
    reset_globals();
    let panic = outcome.expect_err("the failure propagates");
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"bundle boom"));
    let span = &spans[0];
    assert_eq!(span.name, "agent.channel.request");
    assert_eq!(span.status, Status::error(""));
    assert_eq!(exception_events(span), 0);
}

/// "still emits a 404 span with the route but no channel identity when nothing matches"
#[tokio::test]
async fn still_emits_a_404_span_with_the_route_but_no_channel_identity_when_nothing_matches() {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(true);
    // A route entry with no handler is adam's "no matching channel for this request".
    let mut entries = resolve(
        "missing",
        post_channel("/missing", |_, _| async {
            Ok(ChannelResponse::text(StatusCode::OK, "ok"))
        }),
    );
    entries[0].handler = None;
    let state = test_state(Arc::default(), entries);

    let (status, _) = dispatch(state, request("POST", "/missing", &[], "")).await;

    let spans = live.finished_spans();
    reset_globals();
    assert_eq!(status, StatusCode::NOT_FOUND);
    let span = &spans[0];
    assert_eq!(span.name, "agent.channel.request");
    assert_eq!(
        attr(span, "http.response.status_code"),
        Some(&Value::I64(404))
    );
    assert_eq!(attr(span, "http.route"), Some(&Value::from("/missing")));
    assert_eq!(attr(span, "eve.channel.name"), None);
    assert_eq!(span.status, Status::Unset);
}

/// "keeps session ids, tokens, auth headers, bodies, and query strings off the span"
#[tokio::test]
async fn keeps_session_ids_tokens_auth_headers_bodies_and_query_strings_off_the_span() {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(true);
    let session_id = "sess_secret123";
    let hook_token = "hooktoken_secret";
    let auth_secret = "bearer_authsecret";
    let body_secret = "body_payload_secret";
    let channel = post_channel("/eve/v1/session/:sessionId", |_, _| async {
        Ok(ChannelResponse::text(StatusCode::OK, "ok"))
    });
    let state = test_state(Arc::default(), resolve("custom", channel));

    dispatch(
        state,
        request(
            "POST",
            &format!("/eve/v1/session/{session_id}?token={hook_token}"),
            &[
                ("authorization", auth_secret),
                ("cookie", "eve_session=cookiesecret"),
            ],
            body_secret,
        ),
    )
    .await;

    let spans = live.finished_spans();
    reset_globals();
    let span = spans
        .iter()
        .find(|span| span.name == "agent.channel.request")
        .expect("request span");
    let serialized = format!(
        "{:?} {:?} {} {:?}",
        span.attributes, span.events.events, span.name, span.status
    );
    for secret in [
        session_id,
        hook_token,
        auth_secret,
        body_secret,
        "cookiesecret",
    ] {
        assert!(
            !serialized.contains(secret),
            "{secret} leaked: {serialized}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// dispatchChannelRequest without an OTel provider
// ---------------------------------------------------------------------------------------------

/// "handles the request identically and records no spans"
#[tokio::test]
async fn handles_the_request_identically_and_records_no_spans() {
    let _guard = GLOBALS.lock().await;
    // An exporter proves nothing reaches it, but the global provider stays the no-op default;
    // the opt-in flag is on so this exercises the no-provider path.
    let live = LiveProvider::install();
    global::set_tracer_provider(opentelemetry::trace::noop::NoopTracerProvider::new());
    register_channel_request_tracing(true);

    let (status, body) = dispatch(ok_slack_state(), request("POST", "/slack", &[], "")).await;

    let spans = live.finished_spans();
    reset_globals();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"ok");
    assert!(spans.is_empty());
}

// ---------------------------------------------------------------------------------------------
// dispatchChannelRequest with request tracing not enabled
// ---------------------------------------------------------------------------------------------

async fn expect_no_span(live: &LiveProvider) {
    let (status, body) = dispatch(ok_slack_state(), request("POST", "/slack", &[], "")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"ok");
    assert!(live.finished_spans().is_empty());
}

/// "carries the active platform context without emitting an eve request span"
#[tokio::test]
async fn carries_the_active_platform_context_without_emitting_an_eve_request_span() {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(false);
    let (runtime, state) = route_send_state();
    let platform_span = global::tracer_provider()
        .tracer("vercel")
        .start("vercel.function");
    let platform_context = platform_span.span_context().clone();
    let cx = Context::current_with_span(platform_span);

    dispatch(state, request("POST", "/slack", &[], ""))
        .with_context(cx.clone())
        .await;
    cx.span().end();

    let spans = live.finished_spans();
    reset_globals();
    let trace_context = recorded_delivery(&runtime)
        .request_trace_context
        .expect("request trace context");
    assert_eq!(
        trace_context.span_id,
        platform_context.span_id().to_string()
    );
    assert_eq!(
        trace_context.trace_flags,
        u32::from(platform_context.trace_flags().to_u8())
    );
    assert_eq!(
        trace_context.trace_id,
        platform_context.trace_id().to_string()
    );
    let names: Vec<_> = spans.iter().map(|span| span.name.to_string()).collect();
    assert_eq!(names, vec!["vercel.function".to_string()]);
}

/// "emits no request span by default when the flag is unset"
#[tokio::test]
async fn emits_no_request_span_by_default_when_the_flag_is_unset() {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(false);
    expect_no_span(&live).await;
    reset_globals();
}

/// "emits no request span when the flag is explicitly false"
#[tokio::test]
async fn emits_no_request_span_when_the_flag_is_explicitly_false() {
    let _guard = GLOBALS.lock().await;
    let live = LiveProvider::install();
    register_channel_request_tracing(false);
    expect_no_span(&live).await;
    reset_globals();
}
