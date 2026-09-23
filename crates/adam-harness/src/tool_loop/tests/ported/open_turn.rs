//! `harness/tool-loop.test.ts` "steers an open turn with a new message without repeating the
//! turn preamble": a message delivered while a turn is still continuing after tool work joins
//! that turn instead of starting a new one.

use super::*;

#[tokio::test]
async fn steers_an_open_turn_with_a_new_message_without_repeating_the_turn_preamble() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        Ok(if index == 0 {
            vec![
                tool_call("call-1", "web_search", json!({ "query": "weather in ny" })),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]
        } else {
            reply("It is 41 F in NY.", FinishReason::Stop)
        })
    });
    let mut search = HarnessToolDefinition::new(
        "web_search",
        "Search the web",
        object(json!({ "type": "object" })),
    );
    search.execute = Some(HarnessToolDefinition::execute_fn(
        |_input, _options| async { Ok(ToolOutcome::Value(json!({ "temperature": "41 F" }))) },
    ));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![search]),
        &model,
        &collector,
    ));

    let first = harness
        .run_step(
            test_session(),
            Some(user_input("What's the weather in NY?")),
        )
        .await
        .unwrap();
    assert!(matches!(first.next, StepNext::Continue), "{:?}", first.next);
    let state = get_harness_emission_state(first.session.state.as_ref());
    assert_eq!(state.turn_id, "turn_0");
    assert_eq!(state.step_index, 1);

    let second = harness
        .run_step(first.session, Some(user_input("Use Fahrenheit.")))
        .await
        .unwrap();

    assert!(second.next.is_park(), "{:?}", second.next);
    assert_eq!(count(&collector, "turn.started"), 1);
    assert_eq!(count(&collector, "message.received"), 2);
    assert_eq!(count(&collector, "turn.completed"), 1);
    let history = history_json(&second.session);
    let history = history.as_array().unwrap();
    assert_eq!(
        history[history.len() - 2],
        json!({ "content": "Use Fahrenheit.", "kind": "user", "role": "user" })
    );
    let state = get_harness_emission_state(second.session.state.as_ref());
    assert_eq!(state.sequence, 1);
    assert_eq!(state.step_index, 0);
    assert_eq!(state.turn_id, "");
}

fn count(collector: &EventCollector, event_type: &str) -> usize {
    collector
        .events
        .lock()
        .iter()
        .filter(|event| event.event_type() == event_type)
        .count()
}
