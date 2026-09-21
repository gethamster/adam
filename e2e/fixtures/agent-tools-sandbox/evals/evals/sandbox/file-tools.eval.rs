#[adam::eval(description: "Sandbox: write_file and opt-in grep operate on the sandbox filesystem.")]
async fn file_tools(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "eve's own agent/lib/mock-responder.ts only pattern-matches \"run the bash command\
         `...`\"/\"ask the `X` subagent...\"/\"load the `X` skill...\" directives; this eval's \
         prompt (\"Use the write_file tool to create... Then use the grep tool...\") matches none \
         of them, so it is real-model-only in eve too (tagged real-model) and is never actually \
         driven by eve's own mock world either. adam has no real-model e2e target wired for this \
         fixture (ADAM_MOCK_SCRIPT is the only model source configured), so it cannot be driven \
         deterministically here.",
    ));
}
