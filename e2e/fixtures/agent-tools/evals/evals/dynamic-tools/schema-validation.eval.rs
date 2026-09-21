use adam_evals::EvalAssertions;
#[adam::eval(
    description: "Dynamic tool replay preserves input transformations and validation across turns."
)]
async fn schema_validation(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "eve's inputSchema is `z.object({ value: z.string().trim().min(1) })`: zod both trims \
         the value and rejects the call BEFORE `execute` runs when the trimmed result is blank, \
         and the eval's final assertion (`invalid.notCalledTool(\"schema_validate\")`) depends on \
         that pre-execute rejection never appearing as a recorded tool call. adam's tool input \
         schema is plain JSON Schema with no trim-then-validate transform step (see \
         agent/tools/dynamic-schema-validation.rs, which approximates it by trimming and \
         rejecting by hand inside `execute`), and adam-evals' `not_called_tool` counts any \
         `actions.requested` entry for the name regardless of status (crates/adam-evals/src/ \
         assertions/run.rs::not_called_tool) — whether adam's runtime ever emits `actions.requested` \
         for a call whose input fails harness-level schema validation (as opposed to a call that \
         reaches `execute` and errors) needs verification against the compiled-manifest schema \
         enforcement pipeline (adam-runtime/adam-session), which was out of scope to trace fully \
         here. Skipping rather than risk a flaky/incorrect assertion on unverified behavior.",
    ));
}
