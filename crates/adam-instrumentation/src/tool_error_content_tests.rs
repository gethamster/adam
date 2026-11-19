//! Real dispatcher snapshots must honor each provider's input/output policy before callbacks.

use super::*;
use crate::lifecycle::*;
use crate::trace_policy::TracePolicyDecision;
use adam_context::{ContextContainer, scoped, share};
use serde_json::{Value, json};
use std::collections::HashMap;

const SECRET: &str = "private-invoice-4213";
fn scope() -> Value {
    json!({"attemptId":"error-redaction-attempt","attemptIndex":1,"sessionId":"error-redaction-session","stepIndex":2,"turnId":"error-redaction-turn"})
}
fn event(value: Value) -> InstrumentationEvent {
    serde_json::from_value(value).unwrap()
}
fn wire(value: &InstrumentationEvent) -> Value {
    serde_json::to_value(value).unwrap()
}
fn raw_failure() -> Value {
    json!({
        "name":"Error", "message":format!("no record for {SECRET}"),
        "cause":{"message":format!("request included {SECRET}"),"args":{"invoice":SECRET}},
        "parts":[{"type":"tool-call","input":{"invoice":SECRET}}, {"type":"tool-error","error":SECRET}],
    })
}
fn failure_events(error: Option<Value>) -> Vec<InstrumentationEvent> {
    [
        json!({"type":"action.failed","idempotencyKey":"failed-action","acceptedAtMs":1234,"outcome":"failed","errorCode":"TOOL_EXECUTION_FAILED","scope":scope(),"error":error}),
        json!({"type":"tool.call.failed","idempotencyKey":"failed-tool","scope":scope(),"error":error}),
        json!({"type":"action.completed","idempotencyKey":"error-action-output","acceptedAtMs":1234,"outcome":"completed","scope":scope(),"usage":{"inputTokens":10,"outputTokens":5},"output":{"type":"error","error":error}}),
        json!({"type":"tool.call.completed","idempotencyKey":"error-tool-output","scope":scope(),"output":{"type":"error","error":error}}),
    ].into_iter().map(event).collect()
}
fn start_and_success_events() -> Vec<InstrumentationEvent> {
    [
        json!({"type":"action.started","idempotencyKey":"action-start","scope":scope(),"callId":"call-action","kind":"tool-call","name":"lookup","input":{"invoice":SECRET}}),
        json!({"type":"tool.call.started","idempotencyKey":"tool-start","scope":scope(),"callId":"call-tool","toolName":"lookup","input":{"invoice":SECRET}}),
        json!({"type":"action.completed","idempotencyKey":"success-action","acceptedAtMs":1234,"outcome":"completed","scope":scope(),"usage":{"inputTokens":10,"outputTokens":5},"output":{"type":"result","output":{"invoice":SECRET,"answer":"allowed success"}}}),
        json!({"type":"tool.call.completed","idempotencyKey":"success-tool","scope":scope(),"output":{"type":"result","output":{"invoice":SECRET,"answer":"allowed success"}}}),
    ].into_iter().map(event).collect()
}

#[derive(Default)]
struct Observed {
    projected: Vec<Value>,
    handled: Vec<Value>,
}
fn provider(
    name: &str,
    inputs: bool,
    outputs: bool,
    seen: Arc<Mutex<Observed>>,
) -> InstrumentationProviderDefinition {
    let projected = seen.clone();
    let project_event: InstrumentationProjectEventFn = Arc::new(move |event| {
        projected.lock().projected.push(wire(&event));
        Box::pin(async move { event })
    });
    let handler: InstrumentationEventHandler = Arc::new(move |event, _| {
        seen.lock().handled.push(wire(&event));
        Box::pin(async {})
    });
    InstrumentationProviderDefinition {
        name: name.into(),
        project_event: Some(project_event),
        trace_policy: Some(Arc::new(move |_| {
            Ok(TracePolicyDecision::Emit {
                record_inputs: inputs,
                record_outputs: outputs,
            })
        })),
        events: [
            InstrumentationEventKind::ActionStarted,
            InstrumentationEventKind::ToolCallStarted,
            InstrumentationEventKind::ActionCompleted,
            InstrumentationEventKind::ToolCallCompleted,
            InstrumentationEventKind::ActionFailed,
            InstrumentationEventKind::ToolCallFailed,
        ]
        .into_iter()
        .map(|kind| (kind, handler.clone()))
        .collect::<HashMap<_, _>>(),
        ..Default::default()
    }
}

fn assert_projection(original: &Value, visible: &Value, inputs: bool, outputs: bool) {
    let mut structural = original.clone();
    let mut observed = visible.clone();
    for value in [&mut structural, &mut observed] {
        let object = value.as_object_mut().unwrap();
        object.remove("input");
        object.remove("output");
        object.remove("error");
    }
    assert_eq!(
        observed, structural,
        "IDs, scope, status, timing and usage must stay intact"
    );
    if original.get("input").is_some() {
        if inputs {
            assert_eq!(visible["input"], original["input"])
        } else {
            assert!(visible.get("input").is_none())
        }
    }
    let error = if original.get("error").is_some() {
        original.get("error")
    } else {
        original
            .get("output")
            .filter(|output| output["type"] == "error")
            .and_then(|output| output.get("error"))
    };
    if let Some(raw) = error {
        let projected = if original.get("error").is_some() {
            visible.get("error")
        } else {
            visible["output"].get("error")
        };
        if !outputs {
            assert!(
                projected.is_none(),
                "output-off must omit raw and generic errors"
            )
        } else if inputs {
            assert_eq!(projected, Some(raw), "fully allowed failure is unchanged")
        } else {
            let generic = projected.expect("output-on retains generic failure status");
            assert!(
                generic["message"]
                    .as_str()
                    .is_some_and(|message| !message.is_empty())
            );
            assert_eq!(
                generic.as_object().unwrap().len(),
                1,
                "no raw causes or structured parts survive"
            );
            assert!(
                !visible.to_string().contains(SECRET),
                "declined arguments must not leak through failures"
            );
        }
    }
    if let Some(output) = original.get("output") {
        assert_eq!(
            visible["output"]["type"], output["type"],
            "result/error discriminator is structural"
        );
        if output["type"] == "result" {
            if outputs {
                assert_eq!(
                    visible["output"], *output,
                    "allowed success output remains even when it echoes declined input"
                )
            } else {
                assert!(visible["output"].get("output").is_none())
            }
        }
    }
}

#[tokio::test]
async fn four_providers_receive_filtered_tool_and_action_failures_before_project_event_and_handler()
{
    scoped(share(ContextContainer::new()), async {
        let policies = [(true, true), (false, true), (true, false), (false, false)];
        let observations: Vec<_> = policies
            .iter()
            .map(|_| Arc::new(Mutex::new(Observed::default())))
            .collect();
        let providers: Vec<_> = policies
            .iter()
            .zip(&observations)
            .enumerate()
            .map(|(index, (&(inputs, outputs), seen))| {
                provider(&format!("privacy-{index}"), inputs, outputs, seen.clone())
            })
            .collect();
        let hooks = create_instrumentation_dispatcher(
            InstrumentationHooksInput::Groups(InstrumentationDispatchGroups {
                serial_before: vec![providers[0].clone()],
                parallel: vec![providers[1].clone(), providers[2].clone()],
                serial_after: vec![providers[3].clone()],
            }),
            Default::default(),
        )
        .for_trace(TraceCaptureContext::default(), Default::default())
        .unwrap();
        assert_eq!(hooks.captures_inputs, Some(true));
        assert_eq!(hooks.captures_outputs, Some(true));
        let mut fixtures = start_and_success_events();
        fixtures.extend(failure_events(Some(raw_failure())));
        fixtures.extend(failure_events(Some(json!(format!("input was {SECRET}")))));
        fixtures.extend(failure_events(Some(
            json!([{"input":SECRET,"message":"structured error"}]),
        )));
        let originals: Vec<_> = fixtures.iter().map(wire).collect();
        for event in fixtures {
            hooks.publish(event).await;
        }
        for ((inputs, outputs), seen) in policies.into_iter().zip(observations) {
            let seen = seen.lock();
            assert_eq!(
                seen.projected, seen.handled,
                "provider's own projection already receives the safe snapshot"
            );
            assert_eq!(seen.projected.len(), originals.len());
            for (original, visible) in originals.iter().zip(&seen.projected) {
                assert_projection(original, visible, inputs, outputs)
            }
        }
    })
    .await;
}

#[tokio::test]
async fn aggregate_output_only_capture_is_idempotent_and_missing_error_content_stays_missing() {
    scoped(share(ContextContainer::new()), async {
        let seen = Arc::new(Mutex::new(Observed::default()));
        let hooks = create_instrumentation_dispatcher(
            InstrumentationHooksInput::Flat(vec![provider(
                "output-only",
                false,
                true,
                seen.clone(),
            )]),
            Default::default(),
        )
        .for_trace(TraceCaptureContext::default(), Default::default())
        .unwrap();
        assert_eq!(hooks.captures_inputs, Some(false));
        assert_eq!(hooks.captures_outputs, Some(true));
        let mut fixtures = failure_events(Some(raw_failure()));
        fixtures.extend(failure_events(None));
        for event in fixtures {
            let once = with_instrumentation_decision(
                event.clone(),
                RecordDecision {
                    record_inputs: false,
                    record_outputs: true,
                },
            );
            let twice = with_instrumentation_decision(
                once.clone(),
                RecordDecision {
                    record_inputs: false,
                    record_outputs: true,
                },
            );
            assert_eq!(once, twice, "aggregate then provider projection is stable");
            hooks.publish(event).await;
        }
        let seen = seen.lock();
        assert_eq!(seen.handled.len(), 8);
        assert!(
            seen.handled
                .iter()
                .all(|event| !event.to_string().contains(SECRET))
        );
        for value in &seen.handled[4..] {
            assert!(value.get("error").is_none());
            if let Some(output) = value.get("output") {
                assert!(output.get("error").is_none())
            }
        }
    })
    .await;
}
