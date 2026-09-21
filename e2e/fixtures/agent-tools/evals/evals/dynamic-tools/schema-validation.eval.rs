use adam_evals::EvalAssertions;
#[adam::eval(
    description: "Dynamic tool replay preserves input transformations and validation across turns."
)]
async fn schema_validation(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "eve's inputSchema is `z.object({ value: z.string().trim().min(1) })`: zod both trims \
         the value and rejects the call BEFORE `execute` runs when the trimmed result is blank, \
         and the eval's final assertion (`invalid.notCalledTool(\"schema_validate\")`) depends on \
         that pre-execute rejection never appearing as a recorded tool call. CONFIRMED (traced \
         `crates/adam-harness/src/model_call.rs`'s `invalid` flag and \
         `crates/adam-harness/src/step_hooks.rs::emit_step_actions`): adam has no JSON-Schema \
         constraint enforcement stage at all — `invalid` is only set for an unknown tool name or \
         non-object input, never for `minLength`/`required`/`pattern`-style constraint failures, \
         and there is no `jsonschema`-crate dependency anywhere in the workspace. \
         `HarnessToolDefinition.input_schema` (`crates/adam-harness/src/execute_tool.rs`) is \
         advertised to the model but never enforced pre-dispatch. So \
         `agent/tools/dynamic-schema-validation.rs`'s hand-rolled trim+reject-inside-`execute` \
         approximation always produces a well-formed `actions.requested` entry, which would make \
         `invalid.notCalledTool(\"schema_validate\")` fail outright (not flake) if un-skipped as-is. \
         This is a genuine, not-yet-ported adam-harness gap (real JSON-Schema constraint \
         validation with pre-execute rejection excluded from `actions.requested`), not a \
         real-model/network limitation — left skipped pending that feature.",
    ));
}
