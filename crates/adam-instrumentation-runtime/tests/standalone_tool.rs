//! Installed standalone tool instrumentation: actual SDK spans and provider projections.
#![allow(clippy::disallowed_methods)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use adam_context::keys::{CONVERSATION_CONTEXT_KEY, PARENT_TRACE_CONTEXT_KEY, SESSION_ID_KEY};
use adam_context::{ContextContainer, SharedContext, current_context, share};
use adam_definitions::authorization::{AuthorizationChallenge, AuthorizationSignal};
use adam_definitions::tool::{ToolError, ToolOutcome};
use adam_instrumentation::lifecycle::{
    InstrumentationEvent, InstrumentationEventKind, InstrumentationProviderDefinition,
};
use adam_instrumentation::trace_policy::{TraceCapturePolicy, TracePolicyDecision};
use adam_instrumentation_runtime::{
    InstallInstrumentationRuntimeInput, RuntimeSessionInstrumentationInstaller,
    install_instrumentation_runtime, reset_instrumentation_runtime,
};
use adam_protocol::conversation::{
    ConversationChannel, ConversationContext, ConversationEnvironment, InstrumentationChannelKind,
};
use adam_protocol::instrumentation::{ForwardedTraceAssertion, TraceContentCeiling};
use adam_protocol::session::SessionTraceContext;
use adam_protocol::{ChannelAudience, JsonValue, RunMode};
use adam_session::session::instrumentation::{
    BindStandaloneToolInput, SessionInstrumentationInstaller, StandaloneToolInstrumentation,
};
use adam_tracing::otel_declaration::{
    OtelIntegrationOptions, OtelOptions, collect_otel_pipeline, otel, otel_integration,
};
use opentelemetry::Context;
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SimpleSpanProcessor, SpanData};
use serde_json::json;

static GLOBAL_RUNTIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
type Events = Arc<Mutex<Vec<InstrumentationEvent>>>;

fn install(otel_enabled: bool) -> (InMemorySpanExporter, Events) {
    reset_instrumentation_runtime();
    let exporter = InMemorySpanExporter::default();
    let events = Events::default();
    let mut handlers = HashMap::new();
    for kind in [
        InstrumentationEventKind::ToolCallStarted,
        InstrumentationEventKind::ToolCallCompleted,
        InstrumentationEventKind::ToolCallFailed,
        InstrumentationEventKind::ModelCallStarted,
        InstrumentationEventKind::TurnStarted,
        InstrumentationEventKind::ActionStarted,
        InstrumentationEventKind::StepAttemptStarted,
    ] {
        let events = events.clone();
        let handler: adam_instrumentation::lifecycle::InstrumentationEventHandler =
            Arc::new(move |event, _| {
                let events = events.clone();
                Box::pin(async move {
                    events.lock().unwrap().push(event);
                })
            });
        handlers.insert(kind, handler);
    }
    let full: TraceCapturePolicy = Arc::new(|_| {
        Ok(TracePolicyDecision::Emit {
            record_inputs: true,
            record_outputs: true,
        })
    });
    let declarations = if otel_enabled {
        vec![
            otel(OtelOptions {
                trace_policy: Some(full.clone()),
                ..Default::default()
            }),
            otel_integration(
                "test",
                OtelIntegrationOptions {
                    span_processors: vec![Arc::new(SimpleSpanProcessor::new(exporter.clone()))],
                    ..Default::default()
                },
            ),
        ]
    } else {
        vec![]
    };
    install_instrumentation_runtime(InstallInstrumentationRuntimeInput {
        collected: collect_otel_pipeline(&declarations).unwrap(),
        framework_version: "test".into(),
        providers: vec![InstrumentationProviderDefinition {
            name: "observer".into(),
            events: handlers,
            trace_policy: Some(full),
            ..Default::default()
        }],
        runtime_context_resolvers: vec![],
        service_name: "standalone-test".into(),
        conversation_release: vec![],
    });
    (exporter, events)
}

fn context(id: &str, ceiling: TraceContentCeiling) -> SharedContext {
    let mut ctx = ContextContainer::new();
    ctx.set(&SESSION_ID_KEY, id.to_owned());
    ctx.set(
        &CONVERSATION_CONTEXT_KEY,
        ConversationContext {
            audience: ChannelAudience::Public,
            channel: ConversationChannel {
                kind: InstrumentationChannelKind::normalize(Some("mcp")),
                name: None,
            },
            environment: ConversationEnvironment::Development,
            mode: RunMode::Conversation,
            principal_type: "user".into(),
        },
    );
    ctx.set(
        &PARENT_TRACE_CONTEXT_KEY,
        SessionTraceContext {
            trace_id: "a".repeat(32),
            span_id: "b".repeat(16),
            trace_flags: 1,
            decision: None,
            forwarded_trace_policy: Some(ForwardedTraceAssertion {
                ceiling,
                origin_audience: ChannelAudience::Public,
            }),
        },
    );
    RuntimeSessionInstrumentationInstaller.initialize_session("agent", &mut ctx);
    share(ctx)
}

fn bind(
    ctx: &SharedContext,
    id: &str,
    call: &str,
    tool: &str,
) -> Arc<dyn StandaloneToolInstrumentation> {
    RuntimeSessionInstrumentationInstaller
        .bind_standalone_tool(BindStandaloneToolInput {
            ctx,
            agent_name: "agent",
            session_id: id,
            call_id: call,
            tool_name: tool,
        })
        .unwrap()
}

fn attr<'a>(span: &'a SpanData, key: &str) -> Option<&'a opentelemetry::Value> {
    span.attributes
        .iter()
        .find(|a| a.key.as_str() == key)
        .map(|a| &a.value)
}

#[tokio::test(flavor = "current_thread")]
async fn installed_standalone_capture_is_directional_and_does_not_change_real_values() {
    let _runtime = GLOBAL_RUNTIME.lock().await;
    for otel in [true, false] {
        let (exporter, events) = install(otel);
        for (i, (inputs, outputs)) in [(true, true), (false, true), (true, false), (false, false)]
            .into_iter()
            .enumerate()
        {
            let id = format!("session-{otel}-{i}");
            let ctx = context(
                &id,
                TraceContentCeiling {
                    record_inputs: inputs,
                    record_outputs: outputs,
                },
            );
            let observer = bind(&ctx, &id, "call", "echo");
            let expected = ctx.clone();
            let result = observer
                .execute(
                    json!({"input":"private-input"}),
                    Box::pin(async move {
                        assert!(Arc::ptr_eq(&current_context().unwrap(), &expected));
                        Ok(ToolOutcome::Value(json!({"output":"private-output"})))
                    }),
                )
                .await
                .unwrap();
            assert!(
                matches!(result,ToolOutcome::Value(value) if value==json!({"output":"private-output"}))
            );
            observer.finish().await;
            let locked = events.lock().unwrap();
            let pair = &locked[locked.len() - 2..];
            assert!(
                matches!(&pair[0], InstrumentationEvent::ToolCallStarted(e) if e.input.is_some()==inputs)
            );
            assert!(
                matches!(&pair[1], InstrumentationEvent::ToolCallCompleted(e) if matches!(&e.output, adam_instrumentation::lifecycle::InstrumentationToolOutput::Result { output } if output.is_some()==outputs))
            );
            drop(locked);
            if otel {
                let spans = exporter.get_finished_spans().unwrap();
                let span = spans
                    .iter()
                    .find(|span| {
                        attr(span, "agent.run.id").is_some_and(|v| v.as_str() == id.as_str())
                    })
                    .expect("actual execute span");
                assert_eq!(attr(span, "gen_ai.tool.call.arguments").is_some(), inputs);
                assert_eq!(attr(span, "gen_ai.tool.call.result").is_some(), outputs);
            }
        }
        let locked = events.lock().unwrap();
        assert_eq!(locked.len(), 8, "only the real tool execution lifecycle");
        if !otel {
            assert!(exporter.get_finished_spans().unwrap().is_empty());
        }
    }
    reset_instrumentation_runtime();
}

#[tokio::test(flavor = "current_thread")]
async fn native_parent_nested_concurrency_and_execute_timing_remain_call_owned() {
    let _runtime = GLOBAL_RUNTIME.lock().await;
    let (exporter, events) = install(true);
    let full = TraceContentCeiling {
        record_inputs: true,
        record_outputs: true,
    };
    let one = context("one", full);
    let two = context("two", full);
    let parent = Context::new().with_remote_span_context(SpanContext::new(
        TraceId::from_hex(&"c".repeat(32)).unwrap(),
        SpanId::from_hex(&"d".repeat(16)).unwrap(),
        TraceFlags::SAMPLED,
        true,
        TraceState::default(),
    ));
    let first = {
        let _guard = parent.clone().attach();
        bind(&one, "one", "first", "outer")
    };
    let second = bind(&two, "two", "second", "parallel");
    // Binding/approval wait creates no execution span or tool event.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert!(events.lock().unwrap().is_empty());
    assert!(exporter.get_finished_spans().unwrap().is_empty());
    let before_execute = SystemTime::now();
    let nested_ctx = context("nested", full);
    let outer_context = one.clone();
    let first_run = first.execute(
        json!("one-input"),
        Box::pin(async move {
            assert!(Arc::ptr_eq(&current_context().unwrap(), &outer_context));
            let own_span = Context::current().span().span_context().clone();
            assert!(own_span.is_valid());
            tokio::task::yield_now().await;
            let nested = bind(&nested_ctx, "nested", "third", "nested");
            let nested_result = nested
                .execute(
                    json!({}),
                    Box::pin(async move {
                        assert!(Arc::ptr_eq(&current_context().unwrap(), &nested_ctx));
                        Ok(ToolOutcome::Value(json!("nested-output")))
                    }),
                )
                .await?;
            assert!(matches!(nested_result, ToolOutcome::Value(_)));
            assert_eq!(Context::current().span().span_context(), &own_span);
            Ok(ToolOutcome::Value(json!("one-output")))
        }),
    );
    let expected_two = two.clone();
    let second_run = second.execute(
        json!("two-input"),
        Box::pin(async move {
            tokio::task::yield_now().await;
            assert!(Arc::ptr_eq(&current_context().unwrap(), &expected_two));
            Ok(ToolOutcome::Value(json!("two-output")))
        }),
    );
    let (one_result, two_result) = tokio::join!(first_run, second_run);
    assert!(one_result.is_ok() && two_result.is_ok());
    let after_execute = SystemTime::now();
    // Projection/cleanup outside execute cannot extend its span.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    first.finish().await;
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 3);
    let outer = spans
        .iter()
        .find(|s| s.name == "execute_tool outer")
        .unwrap();
    let nested = spans
        .iter()
        .find(|s| s.name == "execute_tool nested")
        .unwrap();
    let parallel = spans
        .iter()
        .find(|s| s.name == "execute_tool parallel")
        .unwrap();
    assert_eq!(
        outer.span_context.trace_id(),
        parent.span().span_context().trace_id()
    );
    assert_eq!(outer.parent_span_id, parent.span().span_context().span_id());
    assert_eq!(nested.parent_span_id, outer.span_context.span_id());
    assert_ne!(parallel.parent_span_id, outer.span_context.span_id());
    for span in &spans {
        assert!(span.start_time >= before_execute && span.end_time <= after_execute);
    }
    assert!(current_context().is_none());
    assert_ne!(
        Context::current().span().span_context().span_id(),
        outer.span_context.span_id()
    );
    reset_instrumentation_runtime();
}

#[tokio::test(flavor = "current_thread")]
async fn errors_and_authorization_export_no_exception_or_resume_content() {
    let _runtime = GLOBAL_RUNTIME.lock().await;
    let (exporter, events) = install(true);
    let full = TraceContentCeiling {
        record_inputs: true,
        record_outputs: true,
    };
    let ctx = context("errors", full);
    let observer = bind(&ctx, "errors", "error", "fails");
    let result = observer
        .execute(
            json!({}),
            Box::pin(async { Err(ToolError::message("secret-exception-text")) }),
        )
        .await;
    assert!(matches!(result, Err(ToolError::Other(_))));
    observer.finish().await;
    let signal = AuthorizationSignal::new(vec![serde_json::from_value::<AuthorizationChallenge>(json!({
        "name":"github", "challenge":{},"hookUrl":"secret-hook", "resume":{"secret":"private-resume"}
    })).unwrap()]);
    let safe = adam_harness::authorization::model_facing_authorization_output(&signal);
    let auth = bind(&ctx, "errors", "authorization", "needs_auth");
    let result = auth
        .execute(
            json!({}),
            Box::pin(async move { Ok(ToolOutcome::Authorization(signal)) }),
        )
        .await;
    assert!(matches!(result, Ok(ToolOutcome::Authorization(_))));
    auth.finish().await;
    {
        let locked = events.lock().unwrap();
        assert!(
            matches!(locked.last().unwrap(),InstrumentationEvent::ToolCallCompleted(e) if matches!(&e.output,adam_instrumentation::lifecycle::InstrumentationToolOutput::Result { output:Some(value) } if *value==safe))
        );
        let event_text = serde_json::to_string(&*locked).unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        let exported = format!("{spans:?}{event_text}");
        for secret in ["secret-exception-text", "secret-hook", "private-resume"] {
            assert!(!exported.contains(secret));
        }
        assert_eq!(spans.len(), 2);
        assert!(
            spans
                .iter()
                .any(|span| matches!(span.status, opentelemetry::trace::Status::Error { .. }))
        );
    }
    // Unexpected raw streams fail closed, without exporting a fabricated final result.
    let stream = bind(&ctx, "errors", "stream", "unexpected_stream");
    assert!(
        stream
            .execute(
                JsonValue::Null,
                Box::pin(async { Ok(ToolOutcome::Stream(Box::pin(futures::stream::empty()))) })
            )
            .await
            .is_err()
    );
    stream.finish().await;
    reset_instrumentation_runtime();
}
