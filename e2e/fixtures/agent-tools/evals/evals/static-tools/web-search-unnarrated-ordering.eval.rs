use adam_evals::EvalAssertions;
#[adam::eval(description: "Provider tools smoke: gateway web search (skipped, see reason).")]
async fn web_search_unnarrated_ordering(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "requires the framework's web_search tool to perform a real outbound request to a live          search gateway/Exa provider (agent/tools/web_search.rs configures adam::WebSearchProvider::Exa)          regardless of the mocked model, and needs live current-events knowledge (e.g. actual NBA          Finals results) that a scripted mock model cannot faithfully produce — eve tags this eval          real-model for exactly this reason. This sandboxed e2e run has no gateway/Exa credentials          configured, so it is skipped rather than risk a flaky failure unrelated to the fixture's          authored surface. adam-tools already wires the web_search tool          (crates/adam-tools/src/tools/web_search.rs); nothing here is missing from adam.",
    ));
}
