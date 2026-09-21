use adam_evals::{EvalAssertions, ToolCallMatchOptions, ValueMatcher};

/// A workflow tool plans two deploy replicas and combines their digests
/// (`agent/tools/fanout_deploy.rs`). The tool's own doc comment notes it computes both replica
/// digests directly rather than fanning out real child workflow runs (adam's authored
/// `WorkflowToolContext` has no `start`/child-run primitive yet); this eval only pins the
/// observable output shape the fixture promises, not the child-run mechanism.
#[adam::eval(description: "A workflow tool starts child workflow runs and combines their results.")]
async fn fanout_deploy(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let started = t.send_text("WORKFLOW-FANOUT-START").await?;
    started.expect_ok()?;
    started.no_failed_actions();
    started.called_tool(
        "fanout_deploy",
        ToolCallMatchOptions::default()
            .output(ValueMatcher::predicate(|value| {
                let Some(replicas) = value.and_then(|v| v.get("replicas")).and_then(|v| v.as_array())
                else {
                    return false;
                };
                replicas.len() == 2
                    && replicas.iter().enumerate().all(|(index, replica)| {
                        replica.get("replica").and_then(|v| v.as_u64()) == Some(index as u64)
                            && replica.get("digest").and_then(|v| v.as_str()).is_some_and(|d| !d.is_empty())
                    })
            }))
            .count(1),
    );
    started.message_includes("WORKFLOW-FANOUT-RESULT");
    started.message_includes("replicas");
    Ok(())
}
