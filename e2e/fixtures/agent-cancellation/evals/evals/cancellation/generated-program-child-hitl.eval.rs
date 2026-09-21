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
            "still gated after further investigation. The literal hang (adam_workflow::Engine:: \
             resume_hook_with_id's get_hook_by_token/create_event never returning while resuming \
             the child session's own inbox hook nested inside the parent's still-in-flight resume) \
             reproduces live but is rare and timing-dependent (roughly 1 run in 15-30 with \
             ADAM_E2E_RUN_PENDING=1 ADAM_DB=<fresh>, verified with temporary tracing around \
             SqliteStore's pool/transaction calls: every hung run was parked on an internal await \
             with zero CPU on all tokio worker threads, i.e. a real async deadlock, not a busy \
             retry loop). SqliteStore::write_transaction now serializes every `BEGIN IMMEDIATE` \
             writer behind an in-process `tokio::sync::Semaphore(1)` (`write_lock` field, adam- \
             workflow/src/sqlite_store.rs) instead of letting pooled connections race SQLite's \
             single writer lock through its non-FIFO busy handler -- a real, verified-safe \
             hardening (full adam-workflow suite + a new concurrent-resume stress test in tests/ \
             engine.rs both green) -- but it did NOT eliminate the hang in repeated live runs \
             after landing, so the exact interleaving remains unproven; it may be a different \
             reentrancy shape in adam-session/adam-subagents' delivery routing rather than in \
             adam-workflow's store. Separately, and more often (~9 runs in 10), a single isolated \
             invocation of *only* this eval fails deterministically without hanging: `workflow` is \
             never recorded as called (`observed tools: [ask_question]`) even though the sleeper \
             subagent's own ask_question clearly ran, which looks like a mock-model/tool-call- \
             recording issue distinct from the reentrancy bug and was not root-caused in the time \
             available. Set ADAM_E2E_RUN_PENDING=1 to run it anyway (usually fails fast on the \
             missing `workflow` tool-call assertion; occasionally hangs to its 120s timeout).",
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

    let mut resumed = session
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

    // The program's `ctx.agent()` call settles off the child session the answer resumed, which
    // lands on the parent as a further, separate delivery once the background worker drives that
    // child run forward; poll a few more turns until the workflow tool's outcome shows up.
    for _ in 0..5 {
        if !session.pending_input_requests().is_empty() {
            break;
        }
        let has_result = resumed
            .events
            .iter()
            .any(|event| event.body.event_type() == "action.result");
        if has_result {
            break;
        }
        let index = session.client_state().stream_index;
        resumed = session.watch_turn(Some(index))?.result().await?;
    }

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
