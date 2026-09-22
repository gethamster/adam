use adam_evals::EvalAssertions;
use adam_evals::InputResponse;
use adam_evals::r#match::{
    CountMatcher, InputRequestMatchOptions, SubagentCallMatchOptions, ToolCallMatchOptions,
    ValueMatcher,
};
use adam_evals::types::SubagentStatus;
use adam_protocol::JsonValue;
use adam_protocol::input::InputRequestKind;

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
    let started = t
        .send_text(
            "Use the workflow tool exactly once to call the sleeper subagent with the message \
             GENERATED-PROGRAM-CHILD-HITL. Return the child result.",
        )
        .await?;
    let session = started.session.clone();
    let request = session.require_input_request(InputRequestMatchOptions {
        prompt: Some(ValueMatcher::from("What marker should the child return?")),
        tool_name: Some("ask_question".to_string()),
        ..Default::default()
    })?;
    if request.kind != InputRequestKind::Question {
        return Err(adam_evals::EvalAbort::failed(
            "Child input request is not a question.",
        ));
    }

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
            count: Some(CountMatcher::Exact(1)),
            output: Some(ValueMatcher::predicate(|value| {
                value.and_then(JsonValue::as_str).is_some_and(|output| {
                    output
                        .find("CHILD_HITL_RESULT=")
                        .is_some_and(|at| output[at..].contains("GENERATED-HITL-MARKER"))
                })
            })),
            ..Default::default()
        },
    );
    t.called_subagent(
        "sleeper",
        SubagentCallMatchOptions {
            count: Some(CountMatcher::Exact(1)),
            status: Some(SubagentStatus::Completed),
            ..Default::default()
        },
    );
    t.message_includes("CHILD_HITL_RESULT=");
    t.message_includes("GENERATED-HITL-MARKER");
    t.no_failed_actions();
    Ok(())
}
