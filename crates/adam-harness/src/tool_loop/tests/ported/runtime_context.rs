//! `harness/tool-loop.test.ts` "runtime context" cases, at the harness seam. eve's
//! `declareTelemetry({ runtimeContext })` resolver and its `eve.*` key merge live in
//! `adam-instrumentation-runtime` (`InstrumentationStepScope::resolve_runtime_context`); here the
//! harness side is checked: when [`HarnessInstrumentation::resolve_runtime_context`] runs, with
//! which coordinates and model view, and that its result reaches the attempt scope.

use super::*;
use crate::types::{HarnessInstrumentation, PrepareAttemptInput, RuntimeContextInput};

#[derive(Default)]
struct OrderedInstrumentation {
    order: StdArc<PlMutex<Vec<String>>>,
    contexts: PlMutex<Vec<RuntimeContextInput>>,
    attempts: PlMutex<Vec<PrepareAttemptInput>>,
}

impl HarnessInstrumentation for OrderedInstrumentation {
    fn prepare_attempt(
        &self,
        input: PrepareAttemptInput,
    ) -> Option<Arc<dyn crate::types::AttemptScope>> {
        self.attempts.lock().push(input);
        None
    }
    fn resolve_runtime_context(&self, input: &RuntimeContextInput) -> JsonObject {
        self.order.lock().push("runtimeContext".into());
        self.contexts.lock().push(input.clone());
        object(json!({
            "test.step": format!(
                "{}:{}",
                input.emission_state.turn_id, input.emission_state.step_index
            ),
        }))
    }
}

#[tokio::test]
async fn merges_runtime_context_before_emitting_step_started() {
    let order = StdArc::new(PlMutex::new(Vec::<String>::new()));
    let instrumentation = StdArc::new(OrderedInstrumentation {
        order: StdArc::clone(&order),
        ..Default::default()
    });
    let model = ScriptedModel::new(|_, _| Ok(reply("Hello!", FinishReason::Stop)));
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    let events = StdArc::clone(&order);
    config.handle_event = Some(Arc::new(move |event: StreamEventBody, _| {
        events.lock().push(event.event_type().to_string());
        Box::pin(async { Ok(()) })
    }));
    config.instrumentation = Some(instrumentation.clone());
    config.history_projector = Some(Arc::new(|messages: &[ModelMessage], _| {
        messages
            .iter()
            .filter(|message| !format!("{message:?}").contains("HIDE_FROM_INSTRUMENTATION"))
            .cloned()
            .collect()
    }));
    let mut session = test_session();
    session.history = vec![
        ModelMessage::user_text("visible"),
        ModelMessage::user_text("HIDE_FROM_INSTRUMENTATION"),
    ];

    ToolLoopHarness::new(config)
        .run_step(session, Some(user_input("hi")))
        .await
        .unwrap();

    let contexts = instrumentation.contexts.lock().clone();
    assert_eq!(contexts.len(), 1);
    assert_eq!(contexts[0].emission_state.turn_id, "turn_0");
    assert_eq!(contexts[0].emission_state.sequence, 0);
    assert_eq!(contexts[0].emission_state.step_index, 0);
    // The model view: the projected `visible` message plus the new `hi`.
    assert_eq!(contexts[0].message_count, 2);
    assert_eq!(contexts[0].session_id, "sess-test");
    let attempts = instrumentation.attempts.lock().clone();
    assert_eq!(
        attempts[0].runtime_context,
        object(json!({ "test.step": "turn_0:0" }))
    );
    let order = order.lock().clone();
    let position = |name: &str| order.iter().position(|entry| entry == name).unwrap();
    assert!(
        position("turn.started") < position("runtimeContext"),
        "{order:?}"
    );
    assert!(
        position("step.started") < position("runtimeContext"),
        "{order:?}"
    );
}

#[tokio::test]
async fn resolves_runtime_context_for_each_step_and_turn_coordinate() {
    let instrumentation = StdArc::new(OrderedInstrumentation::default());
    let model = ScriptedModel::new(|_, index| {
        Ok(match index {
            0 => {
                let mut parts = text_parts("Let me calculate that first.");
                parts.push(tool_call("call-1", "add", json!({ "a": 1, "b": 2 })));
                parts.push(finish(FinishReason::ToolCalls, usage(1, 1)));
                parts
            }
            1 => reply("42", FinishReason::Stop),
            _ => reply("Still here.", FinishReason::Stop),
        })
    });
    let mut add =
        HarnessToolDefinition::new("add", "Add numbers.", object(json!({ "type": "object" })));
    add.execute = Some(HarnessToolDefinition::execute_fn(
        |_input, _options| async { Ok(ToolOutcome::Value(json!("42"))) },
    ));
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![add]),
        &model,
        &EventCollector::new(),
    );
    config.instrumentation = Some(instrumentation.clone());
    let harness = ToolLoopHarness::new(config);

    let first = harness
        .run_step(test_session(), Some(user_input("Add 1 and 2.")))
        .await
        .unwrap();
    assert!(matches!(first.next, StepNext::Continue), "{:?}", first.next);
    let second = harness.run_step(first.session, None).await.unwrap();
    assert!(second.next.is_park());
    let third = harness
        .run_step(second.session, Some(user_input("Next turn.")))
        .await
        .unwrap();
    assert!(third.next.is_park());

    let coordinates: Vec<(u64, String, u64)> = instrumentation
        .contexts
        .lock()
        .iter()
        .map(|input| {
            (
                input.emission_state.step_index,
                input.emission_state.turn_id.clone(),
                input.emission_state.sequence,
            )
        })
        .collect();
    assert_eq!(
        coordinates,
        vec![
            (0, "turn_0".to_string(), 0),
            (1, "turn_0".to_string(), 0),
            (0, "turn_1".to_string(), 1),
        ]
    );
}
