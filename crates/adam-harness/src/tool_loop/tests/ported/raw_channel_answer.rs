//! Real model preparation and tool effects across typed partial answers and cold reopen.
use super::*;
use adam_context::keys::{AUTH_KEY, SESSION_KEY};
use std::sync::atomic::{AtomicUsize, Ordering};

fn actor(name: &str) -> adam_protocol::SessionAuthContext {
    serde_json::from_value(json!({"authenticator":"fixture","principalId":name,"principalType":"user","attributes":{}})).unwrap()
}
fn context() -> adam_context::SharedContext {
    let context = test_context();
    context.lock().set(&AUTH_KEY, Some(actor("alice")));
    let mut session = context.lock().get(&SESSION_KEY).unwrap().clone();
    session.auth.current = Some(actor("alice"));
    context.lock().set_virtual_context(&SESSION_KEY, session);
    context
}
fn raw(name: &str, source: &str) -> StepInput {
    StepInput {
        message: Some("DISPLAY wrapped reply".into()),
        input_text: Some("yes".into()),
        message_auth: Some(Some(actor(name))),
        message_source_delivery_id: Some(source.into()),
        ..Default::default()
    }
}
fn approve(name: &str, source: &str) -> StepInput {
    StepInput {
        input_text: Some("approve".into()),
        ..raw(name, source)
    }
}
fn reopen(session: &HarnessSession) -> HarnessSession {
    serde_json::from_value(serde_json::to_value(session).unwrap()).unwrap()
}
async fn settle(
    harness: &ToolLoopHarness,
    context: &adam_context::SharedContext,
    mut result: StepResult,
) -> StepResult {
    for _ in 0..5 {
        if !result.next.is_continue() {
            break;
        }
        result = adam_context::scoped(
            context.clone(),
            Box::pin(harness.run_step(result.session, None)),
        )
        .await
        .unwrap();
    }
    assert!(result.next.is_park());
    result
}

#[tokio::test]
async fn raw_questions_advance_one_head_after_reopen_without_reexecuting_a_completed_sibling() {
    let effects = StdArc::new(AtomicUsize::new(0));
    let effect = effects.clone();
    let mut mark = inline_tool("mark", json!("done"));
    mark.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        effect.fetch_add(1, Ordering::SeqCst);
        async { Ok(ToolOutcome::Value(json!("done"))) }
    }));
    let model = ScriptedModel::new(|request, index| {
        if index == 0 {
            let input = |prompt| json!({"prompt":prompt,"allowFreeform":false,"options":[{"id":"yes","label":"Yes"},{"id":"no","label":"No"}]});
            return Ok(vec![
                tool_call("completed-sibling", "mark", json!({})),
                tool_call("question-a", "ask_question", input("First?")),
                tool_call("question-b", "ask_question", input("Second?")),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]);
        }
        let prompt = serde_json::to_string(&request.messages).unwrap();
        assert!(!prompt.contains("DISPLAY wrapped reply"));
        for call in ["question-a", "question-b", "completed-sibling"] {
            assert!(prompt.contains(call));
        }
        for call in ["question-a", "question-b", "completed-sibling"] {
            assert_eq!(request.messages.iter().filter_map(|message| match message {
                ModelMessage::Tool { content, .. } => Some(content.as_slice()),
                _ => None,
            }).flatten().filter(|part| matches!(part, adam_protocol::ToolContentPart::ToolResult { tool_call_id, .. } if tool_call_id == call)).count(), 1,
                "the model sees every answered question and completed sibling exactly once");
        }
        Ok(reply("Both choices received", FinishReason::Stop))
    });
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![question_tool(), mark]),
        &model,
        &collector,
    );
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    let harness = ToolLoopHarness::new(config);
    let context = context();
    let first = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(test_session(), Some(user_input("Ask twice")))),
    )
    .await
    .unwrap();
    let first = settle(&harness, &context, first).await;
    assert_eq!(model.calls(), 1);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .unwrap()
            .request_id,
        "question-a"
    );
    let second = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(reopen(&first.session), Some(raw("alice", "source-a")))),
    )
    .await
    .unwrap();
    assert!(second.next.is_park());
    assert_eq!(model.calls(), 1);
    assert_eq!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .unwrap()
            .request_id,
        "question-b"
    );
    let stored = crate::pending_input_batches::get_deferred_step_input(&second.session).unwrap();
    let answer = &stored.attributed_input_responses.as_ref().unwrap()[0];
    assert_eq!(answer.auth.as_ref().unwrap().principal_id, "alice");
    assert_eq!(answer.source_delivery_id.as_deref(), Some("source-a"));
    let third = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(reopen(&second.session), Some(raw("alice", "source-b")))),
    )
    .await
    .unwrap();
    let third = settle(&harness, &context, third).await;
    assert_eq!(model.calls(), 2);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .is_none()
    );
    collector.clear();
    // This explicit new Harness invocation may open an ordinary model call. Settled answers
    // and completed effects must not run again, unlike the partial-answer path above.
    let reentered = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(reopen(&third.session), None)),
    )
    .await
    .unwrap();
    assert!(reentered.next.is_park());
    assert_eq!(model.calls(), 3);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert!(collector.find("input.resolved").is_none());
    assert!(collector.find("approval.settled").is_none());
    assert!(
        crate::pending_input_batches::get_pending_input_batches(reentered.session.state.as_ref())
            .is_empty()
    );
    assert!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn typed_approval_heads_retain_requester_authority_and_execute_each_call_once() {
    let effects = StdArc::new(AtomicUsize::new(0));
    let effect = effects.clone();
    let mut tool = inline_tool("gate", json!("done"));
    tool.approval = Some(Approval::always());
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        effect.fetch_add(1, Ordering::SeqCst);
        async { Ok(ToolOutcome::Value(json!("done"))) }
    }));
    let model = ScriptedModel::new(|request, index| {
        if index == 0 {
            return Ok(vec![
                tool_call("gate-a", "gate", json!({})),
                tool_call("gate-b", "gate", json!({})),
                finish(FinishReason::ToolCalls, usage(1, 1)),
            ]);
        }
        assert!(
            !serde_json::to_string(&request.messages)
                .unwrap()
                .contains("DISPLAY wrapped reply")
        );
        Ok(reply("Approved", FinishReason::Stop))
    });
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &collector,
    );
    config.capabilities = Some(adam_protocol::SessionCapabilities {
        request_input: Some(true),
    });
    let harness = ToolLoopHarness::new(config);
    let context = context();
    let first = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(test_session(), Some(user_input("Run both")))),
    )
    .await
    .unwrap();
    let first = settle(&harness, &context, first).await;
    let first_id = adam_channel::next_prompt(&*context.lock())
        .unwrap()
        .unwrap()
        .request_id;
    let second = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(reopen(&first.session), Some(approve("alice", "source-a")))),
    )
    .await
    .unwrap();
    let second = settle(&harness, &context, second).await;
    let second_id = adam_channel::next_prompt(&*context.lock())
        .unwrap()
        .unwrap()
        .request_id;
    assert_ne!(first_id, second_id);
    assert_eq!(model.calls(), 1);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    let refused = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(
            reopen(&second.session),
            Some(approve("outsider", "foreign-source")),
        )),
    )
    .await
    .unwrap();
    let refused = settle(&harness, &context, refused).await;
    assert_eq!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .unwrap()
            .request_id,
        second_id
    );
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    let done = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(reopen(&refused.session), Some(approve("alice", "source-b")))),
    )
    .await
    .unwrap();
    let done = settle(&harness, &context, done).await;
    assert_eq!(effects.load(Ordering::SeqCst), 2);
    assert_eq!(model.calls(), 2);
    collector.clear();
    let reentered = adam_context::scoped(
        context.clone(),
        Box::pin(harness.run_step(reopen(&done.session), None)),
    )
    .await
    .unwrap();
    assert!(reentered.next.is_park());
    assert_eq!(effects.load(Ordering::SeqCst), 2);
    assert_eq!(model.calls(), 3);
    assert!(collector.find("input.resolved").is_none());
    assert!(collector.find("approval.settled").is_none());
    assert!(
        crate::pending_input_batches::get_pending_input_batches(reentered.session.state.as_ref())
            .is_empty()
    );
    assert!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .is_none()
    );
}
