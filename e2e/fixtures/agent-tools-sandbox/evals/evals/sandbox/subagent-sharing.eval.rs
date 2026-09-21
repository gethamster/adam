use adam_evals::EvalAssertions;
use adam_evals::SubagentCallMatchOptions;
use adam_evals::expect::includes;
use adam_protocol::JsonValue;

const PARENT_TOKEN: &str = "sandbox-parent-write-ok-N4K";
const PARENT_PATH: &str = "/workspace/parent-write.txt";
const CHILD_TOKEN: &str = "sandbox-child-write-ok-V8C";
const CHILD_PATH: &str = "/workspace/child-write.txt";

/// Ports eve's `evals/sandbox/subagent-sharing.eval.ts`: the `shared-sandbox` subagent
/// (`agent/subagents/shared-sandbox/{agent,sandbox}.rs`, authored with
/// `SandboxDefinition::Parent`) is called from the same conversation that wrote a file into the
/// live workspace; the subagent call is a background delegation (as
/// `e2e/fixtures/subagent`'s `local_subagent_call_reaches_the_parent_stream` proves for local
/// dispatch in general), so the delegating turn only admits the call and a second turn — watched
/// with `t.target().watch_turn` from the stream index the admission turn left off at — carries
/// the completion. The parent then reads back the file the child wrote, proving both sides
/// shared one live sandbox.
#[adam::eval(description: "Sandbox: a declared child can share the parent's live workspace.")]
async fn subagent_sharing(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let parent_write = t
        .send_text(&format!(
            "Run the bash command `printf %s {PARENT_TOKEN} > {PARENT_PATH}`. Reply with the single word: done."
        ))
        .await?;
    let conversation = parent_write.session.clone();
    parent_write.expect_ok()?;

    let child_turn = conversation
        .send_text(&format!(
            "Ask the `shared-sandbox` subagent with message: Run the bash command `cat {PARENT_PATH} && printf %s {CHILD_TOKEN} > {CHILD_PATH}` and reply with the command output verbatim."
        ))
        .await?;
    child_turn.expect_ok()?;

    // The admission turn parks with the delegation's receipt; the real completion is a later
    // turn on the same session, so watch from the stream index the admission left off at —
    // every event this session has observed so far (it was created here, so its stream was read
    // from index 0), which is eve's `session.state.streamIndex`.
    let start_index = child_turn.session.events().len() as i64;
    let completed = t
        .target()
        .watch_turn(&child_turn.session_id, Some(start_index))?;
    let child_completion = completed.result().await?;
    child_completion.expect_ok()?;
    t.require(
        JsonValue::String(child_completion.message.clone().unwrap_or_default()),
        includes(PARENT_TOKEN),
    )
    .await?;

    let parent_read = completed
        .session()
        .send_text(&format!(
            "Run the bash command `cat {CHILD_PATH}` and reply with the file contents verbatim."
        ))
        .await?;

    t.succeeded();
    t.called_subagent(
        "shared-sandbox",
        SubagentCallMatchOptions {
            count: Some(1.into()),
            ..Default::default()
        },
    );
    t.check(
        JsonValue::String(parent_read.message.clone().unwrap_or_default()),
        includes(CHILD_TOKEN),
    );
    Ok(())
}
