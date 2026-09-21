use adam_evals::EvalAssertions;
#[adam::eval(description: "Framework tools smoke: web_fetch retrieves an HTTPS page.")]
async fn web_fetch(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "requires the framework's web_fetch tool to perform a real outbound HTTPS request to \
         https://example.com/ regardless of the mocked model (tool execution is real, only the \
         model's text/tool-call choices are scripted) — this sandboxed e2e run has no verified, \
         stable network egress guarantee, so this is skipped rather than risk a flaky failure \
         unrelated to the fixture's authored surface. The framework's web_fetch tool itself \
         (crates/adam-tools/src/tools/web_fetch.rs) is already wired and exercised by other \
         fixtures' evals; nothing here is missing from adam.",
    ));
}
