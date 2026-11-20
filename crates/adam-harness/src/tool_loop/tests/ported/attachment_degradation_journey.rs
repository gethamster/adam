//! An executed tool's raw result survives attachment-only sandbox acquisition failure.
use super::*;
use adam_context::ContextReaderExt;
use adam_context::keys::SANDBOX_KEY;
use adam_context::sandbox_access::SandboxAccess;
use adam_definitions::sandbox::{SandboxBackendSessionState, SandboxDeleteOptions, SandboxSession};
use adam_definitions::skill::SkillHandle;
use adam_definitions::tool::{ToolModelOutput, ToolModelOutputPart};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{ToolContentPart, ToolResultContentPart, ToolResultOutput};
use std::sync::atomic::{AtomicUsize, Ordering};

const CALL: &str = "actual-file-producer";
const NOTE: &str = "Returned file produced.png (image/png) could not be stored.";
const SANDBOX_FAILURE: &str = "fixture bound sandbox acquisition failed";

struct Unavailable {
    effects: StdArc<AtomicUsize>,
    gets: StdArc<AtomicUsize>,
}
impl SandboxAccess for Unavailable {
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        Box::pin(async { Err("fixture never opens compute".into()) })
    }
    fn get(&self) -> BoxFuture<'_, Result<Option<StdArc<dyn SandboxSession>>, BoxError>> {
        // This is deliberately a get error AFTER a real tool has executed, not a fake missing
        // read, a detached staging helper, or a failing tool disguised as attachment storage.
        assert_eq!(self.effects.load(Ordering::SeqCst), 1);
        self.gets.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(SANDBOX_FAILURE.into()) })
    }
    fn delete(&self, _: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("unused fixture delete".into()) })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("unused fixture stop".into()) })
    }
    fn skill_handle(&self, _: &str) -> Box<dyn SkillHandle> {
        panic!("attachment processing does not mount skills")
    }
}

fn unavailable_context(
    effects: &StdArc<AtomicUsize>,
    gets: &StdArc<AtomicUsize>,
) -> adam_context::SharedContext {
    let access: StdArc<dyn SandboxAccess> = StdArc::new(Unavailable {
        effects: effects.clone(),
        gets: gets.clone(),
    });
    context_with(move |ctx| {
        ctx.set(&SANDBOX_KEY, access);
    })
}

fn matching_outputs(messages: &[ModelMessage], call: &str) -> Vec<ToolResultOutput> {
    messages
        .iter()
        .filter_map(|message| match message {
            ModelMessage::Tool { content, .. } => Some(content),
            _ => None,
        })
        .flatten()
        .filter_map(|part| match part {
            ToolContentPart::ToolResult {
                tool_call_id,
                tool_name,
                output,
                ..
            } if tool_call_id == call => {
                assert_eq!(
                    tool_name,
                    if call == CALL {
                        "produce"
                    } else {
                        "sandbox_user"
                    }
                );
                Some(output.clone())
            }
            _ => None,
        })
        .collect()
}

fn assert_degraded_output(messages: &[ModelMessage]) {
    let outputs = matching_outputs(messages, CALL);
    assert_eq!(
        outputs.len(),
        1,
        "one retained result for the actual tool call"
    );
    let ToolResultOutput::Content { value } = &outputs[0] else {
        panic!("typed content output survives as structured model projection: {outputs:?}");
    };
    assert_eq!(value.len(), 2);
    assert!(
        matches!(&value[0], ToolResultContentPart::Text { text, .. } if text == "Produced caption")
    );
    assert!(matches!(&value[1], ToolResultContentPart::Text { text, .. } if text == NOTE));
}

#[tokio::test]
async fn actual_tool_file_degrades_after_its_effect_and_reaches_the_next_model_once() {
    let collector = EventCollector::new();
    let effects = StdArc::new(AtomicUsize::new(0));
    let gets = StdArc::new(AtomicUsize::new(0));
    let projections = StdArc::new(AtomicUsize::new(0));
    let raw = json!({"receipt":"actual-once-effect","body":"raw application output"});
    let mut tool = inline_tool("produce", raw.clone());
    let executed = effects.clone();
    let returned = raw.clone();
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        let executed = executed.clone();
        let returned = returned.clone();
        async move {
            assert_eq!(executed.fetch_add(1, Ordering::SeqCst), 0);
            Ok(ToolOutcome::Value(returned))
        }
    }));
    let mapped = projections.clone();
    let expected = raw.clone();
    tool.to_model_output = Some(StdArc::new(move |value| {
        assert_eq!(value, expected);
        mapped.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            // Construct through the authored typed projection, not a prewritten Tool message.
            Ok(serde_json::to_value(ToolModelOutput::content(vec![
                ToolModelOutputPart::text("Produced caption"),
                ToolModelOutputPart::file("AAECAw==", "image/png", Some("produced.png".into())),
            ]))
            .unwrap())
        })
    }));
    let model = ScriptedModel::new(|request, index| match index {
        0 => Ok(vec![
            tool_call(CALL, "produce", json!({})),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ]),
        1 => {
            assert_degraded_output(&request.messages);
            Ok(reply(
                "The produced file could not be stored; the tool completed.",
                FinishReason::Stop,
            ))
        }
        _ => panic!("attachment failure must not replay the tool or trigger a provider retry"),
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &collector,
    ));
    let first = adam_context::scoped(
        unavailable_context(&effects, &gets),
        harness.run_step(test_session(), Some(user_input("Produce one file"))),
    )
    .await
    .expect("post-effect attachment acquisition failure must degrade, not abort the step");
    assert!(first.next.is_continue());
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(projections.load(Ordering::SeqCst), 1);
    assert_eq!(gets.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls(), 1);
    assert_degraded_output(&first.session.history);

    let second = adam_context::scoped(
        unavailable_context(&effects, &gets),
        harness.run_step(first.session, None),
    )
    .await
    .unwrap();
    assert!(second.next.is_park());
    assert_eq!(model.calls(), 2);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(projections.load(Ordering::SeqCst), 1);
    assert_eq!(
        gets.load(Ordering::SeqCst),
        1,
        "a stored note has no attachment refs to reopen"
    );
    assert_degraded_output(&second.session.history);
    let events = collector.events.lock();
    let results = events
        .iter()
        .filter_map(|event| match event {
            StreamEventBody::ActionResult(result) if result.result.call_id() == CALL => {
                Some(result)
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(results.len(), 1);
    assert_eq!(
        *results[0].result.output(),
        raw,
        "attachment degradation changes only the model projection"
    );
    assert_eq!(results[0].status, ActionResultStatus::Completed);
    assert!(events.iter().any(
        |event| matches!(event, StreamEventBody::MessageCompleted(data)
        if data.message.as_deref() == Some("The produced file could not be stored; the tool completed."))
    ));
}

#[tokio::test]
async fn direct_sandbox_using_tool_keeps_its_normal_error_instead_of_attachment_degradation() {
    let collector = EventCollector::new();
    let effects = StdArc::new(AtomicUsize::new(0));
    let gets = StdArc::new(AtomicUsize::new(0));
    let mut tool = inline_tool("sandbox_user", json!("must not succeed"));
    let entered = effects.clone();
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        let entered = entered.clone();
        async move {
            assert_eq!(entered.fetch_add(1, Ordering::SeqCst), 0);
            let context = adam_context::current_context().expect("actual tool context");
            let access = context.lock().get(&SANDBOX_KEY).cloned().unwrap();
            access.get().await?;
            Ok(ToolOutcome::Value(json!("unreachable sandbox operation")))
        }
    }));
    let model = ScriptedModel::new(|request, index| match index {
        0 => Ok(vec![
            tool_call("direct-sandbox-call", "sandbox_user", json!({})),
            finish(FinishReason::ToolCalls, usage(1, 1)),
        ]),
        1 => {
            let outputs = matching_outputs(&request.messages, "direct-sandbox-call");
            assert_eq!(outputs.len(), 1);
            assert!(
                matches!(&outputs[0], ToolResultOutput::ErrorText { value } if value.contains(SANDBOX_FAILURE))
            );
            assert!(
                !serde_json::to_string(&outputs)
                    .unwrap()
                    .contains("could not be stored")
            );
            Ok(reply("The sandbox operation failed.", FinishReason::Stop))
        }
        _ => panic!("normal tool error does not repeat its effect"),
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![tool]),
        &model,
        &collector,
    ));
    let first = adam_context::scoped(
        unavailable_context(&effects, &gets),
        harness.run_step(test_session(), Some(user_input("Use the sandbox directly"))),
    )
    .await
    .unwrap();
    assert!(first.next.is_continue());
    let second = adam_context::scoped(
        unavailable_context(&effects, &gets),
        harness.run_step(first.session, None),
    )
    .await
    .unwrap();
    assert!(second.next.is_park());
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(gets.load(Ordering::SeqCst), 1);
    assert_eq!(model.calls(), 2);
}
