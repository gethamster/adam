// Port of `agent/agent.ts`. eve's `fixtureModel(respond)` closes over a single programmatic
// mock-model responder shared by every routed model AND every eval; adam has no equivalent
// authoring surface for a live, request-aware chat model (see `src/routing.rs`'s doc comment for
// why), so the tool-call branching that closure implements (`automatic-review`/`evaluate-request`
// dispatch, "parallel investigations" fanout, and the default `JSON.stringify(routing.get())`
// echo) is reproduced instead as an ordered `mock.json` script for the routed
// `openai-small`/`openai-large` mock models — see mock.json and the per-eval comments in
// evals/evals/*.eval.rs for exactly which branch maps to which queue entry, and the fixture's
// final report for which evals that forces to `t.skip`.
adam::agent! {
    description: "Help Alice and Bob review incident evidence and delegate independent investigations to the worker.",
    model: crate::routing::dynamic_model(),
    // A mock instance is not in the gateway catalog, so its context window is authored (eve's
    // `base.modelContextWindowTokens ?? 1_000_000`); the dynamic resolver also sets this per
    // selection (see src/routing.rs) so it applies however the runtime resolves a dynamic pick.
    model_context_window_tokens: 1_000_000,
}
