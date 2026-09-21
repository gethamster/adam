use adam_evals::EvalAssertions;
use adam_evals::r#match::{
    InputRequestMatchOptions, SubagentCallMatchOptions, ToolCallMatchOptions, ValueMatcher,
};
use adam_evals::InputResponse;
use adam_evals::types::SubagentStatus;
use adam_protocol::JsonValue;

/// A generated workflow program proxies a child question through the existing owner — eve's
/// `generated-program-child-hitl.eval.ts`.
///
/// The parent's `workflow` tool runs `ctx.agent("sleeper", { message: "GENERATED-PROGRAM-CHILD-HITL" })`;
/// the child asks the human a question, that request surfaces on the *parent's* session, and the
/// answer flows back down into the still-running program, whose return value becomes the
/// workflow tool's output.
#[adam::eval(
    description: "A generated workflow program proxies a child question through the existing owner.",
    timeout_ms: 120_000
)]
async fn generated_program_child_hitl(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    if std::env::var_os("ADAM_E2E_RUN_PENDING").is_none() {
        return Err(t.skip(
            "the workflow program runtime is now implemented (crates/adam-workflow-program) and this \
             body exercises it, but the child-HITL proxy/resume path (adam-session child runtime + \
             adam-subagents) leaves the parent parked on unanswered input requests after the answer \
             is delivered, so the run does not settle. Set ADAM_E2E_RUN_PENDING=1 to run it anyway.",
        ));
    }
    let started = t
        .send_text(
            "Use the workflow tool exactly once to call the sleeper subagent with the message \
             GENERATED-PROGRAM-CHILD-HITL. Return the child result.",
        )
        .await?;
    let session = started.session.clone();

    // The child's question reaches the parent as a pending input request; the parent may need a
    // further server-initiated turn before it parks on it.
    let mut pending = !session.pending_input_requests().is_empty();
    for _ in 0..5 {
        if pending {
            break;
        }
        let index = session.client_state().stream_index;
        let turn = session.watch_turn(Some(index))?.result().await?;
        turn.no_failed_actions();
        pending = !session.pending_input_requests().is_empty();
    }

    let request = session.require_input_request(InputRequestMatchOptions {
        prompt: Some(ValueMatcher::from("What marker should the child return?")),
        tool_name: Some("ask_question".to_string()),
        ..Default::default()
    })?;

    let resumed = session
        .respond(
            vec![InputResponse {
                option_id: None,
                request_id: request.request_id.clone(),
                text: Some("GENERATED-HITL-MARKER".to_string()),
            }],
            Default::default(),
        )
        .await?;
    resumed.expect_ok()?;

    t.succeeded();
    t.called_tool(
        "workflow",
        ToolCallMatchOptions {
            count: Some(adam_evals::r#match::CountMatcher::Exact(1)),
            output: Some(ValueMatcher::predicate(|value| {
                value.and_then(JsonValue::as_str).is_some_and(|output| {
                    output.contains("CHILD_HITL_RESULT=") && output.contains("GENERATED-HITL-MARKER")
                })
            })),
            ..Default::default()
        },
    );
    t.called_subagent(
        "sleeper",
        SubagentCallMatchOptions {
            count: Some(adam_evals::r#match::CountMatcher::Exact(1)),
            status: Some(SubagentStatus::Completed),
            ..Default::default()
        },
    );
    t.message_includes("CHILD_HITL_RESULT=");
    t.message_includes("GENERATED-HITL-MARKER");
    t.no_failed_actions();
    Ok(())
}
