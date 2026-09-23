//! `harness/tool-loop.test.ts` "tool execution error logging". eve spies on `console.error`;
//! adam logs through `tracing`, so the cases install a thread-local subscriber that records each
//! event's message and fields.

use super::*;
use std::collections::BTreeMap;
use std::fmt;

pub(super) type Captured = StdArc<PlMutex<Vec<BTreeMap<String, String>>>>;

struct CaptureSubscriber {
    events: Captured,
}

struct FieldVisitor<'a>(&'a mut BTreeMap<String, String>);

impl tracing::field::Visit for FieldVisitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

impl tracing::Subscriber for CaptureSubscriber {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = BTreeMap::new();
        event.record(&mut FieldVisitor(&mut fields));
        self.events.lock().push(fields);
    }
    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

pub(super) fn capture_logs() -> (tracing::subscriber::DefaultGuard, Captured) {
    let events: Captured = StdArc::new(PlMutex::new(Vec::new()));
    let guard = tracing::subscriber::set_default(CaptureSubscriber {
        events: StdArc::clone(&events),
    });
    (guard, events)
}

pub(super) fn logged(events: &Captured, message: &str) -> Vec<BTreeMap<String, String>> {
    events
        .lock()
        .iter()
        .filter(|fields| fields.get("message").is_some_and(|line| line == message))
        .cloned()
        .collect()
}

#[derive(Debug)]
struct Upstream;

impl fmt::Display for Upstream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("upstream 500")
    }
}

impl std::error::Error for Upstream {}

#[derive(Debug)]
struct Boom(Upstream);

impl fmt::Display for Boom {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("boom in tool")
    }
}

impl std::error::Error for Boom {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

fn add_tool(fail: bool) -> HarnessToolDefinition {
    let mut tool =
        HarnessToolDefinition::new("add", "Add numbers.", object(json!({ "type": "object" })));
    tool.execute = Some(HarnessToolDefinition::execute_fn(
        move |_input, _options| async move {
            if fail {
                Err(adam_definitions::tool::ToolError::Other(Box::new(Boom(
                    Upstream,
                ))))
            } else {
                Ok(ToolOutcome::Value(json!(3)))
            }
        },
    ));
    tool
}

async fn run_add(fail: bool) {
    let model = ScriptedModel::new(|_, index| {
        Ok(if index == 0 {
            vec![
                tool_call("call_1", "add", json!({})),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]
        } else {
            reply("ok", FinishReason::Stop)
        })
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![add_tool(fail)]),
        &model,
        &EventCollector::new(),
    ));
    let result = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();
    if matches!(result.next, StepNext::Continue) {
        harness.run_step(result.session, None).await.unwrap();
    }
}

#[tokio::test]
async fn logs_the_full_error_stack_cause_when_a_tool_execution_fails() {
    let (_guard, events) = capture_logs();

    run_add(true).await;

    let lines = logged(&events, "tool execution failed");
    assert_eq!(lines.len(), 1, "{:?}", events.lock());
    let fields = &lines[0];
    assert_eq!(fields["tool_name"], "add");
    assert_eq!(fields["tool_call_id"], "call_1");
    assert!(
        fields["error.message"].contains("boom in tool"),
        "{fields:?}"
    );
    assert!(
        fields["error.detail"].contains("upstream 500"),
        "{fields:?}"
    );
    assert!(!fields["error.error_id"].is_empty());
}

#[tokio::test]
async fn does_not_log_on_a_successful_tool_output() {
    let (_guard, events) = capture_logs();

    run_add(false).await;

    assert!(logged(&events, "tool execution failed").is_empty());
}

async fn run_stream_error(message: &str) {
    let message = message.to_string();
    let model = ScriptedModel::new(move |_, _| {
        Ok(vec![ModelStreamPart::Error {
            message: message.clone(),
            error_type: None,
        }])
    });
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    config.handle_event = None;
    let _ = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Hi")))
        .await;
}

#[tokio::test]
async fn logs_stream_tool_loop_errors_via_on_error() {
    let (_guard, events) = capture_logs();

    run_stream_error("stream blew up").await;

    let lines = logged(&events, "tool-loop stream error");
    assert!(!lines.is_empty(), "{:?}", events.lock());
    assert!(lines[0]["error.message"].contains("stream blew up"));
}

#[tokio::test]
async fn skips_the_raw_dump_for_recognized_configuration_failures() {
    let (_guard, events) = capture_logs();

    run_stream_error("AI Gateway authentication failed: No authentication provided.").await;

    assert!(logged(&events, "tool-loop stream error").is_empty());
}
