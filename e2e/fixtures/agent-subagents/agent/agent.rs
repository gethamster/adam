// Local subagent dispatch fixture (adam-subagents' furthest-along path): one root agent with
// declared subagents/<id>/ children exercising handle lifecycle, tool visibility, and dynamic
// subagent resolution. Most of eve's 19 upstream evals are tagged `real-model` in eve (eve's own
// mock-model world excludes them) or exercise remote/workspace subagent dispatch and
// multi-principal HTTP forwarding that this fixture's deterministic mock harness cannot faithfully
// stand in for — see evals/evals/*.eval.rs for the exact per-eval `t.skip` reasons. eve's own
// agent.ts additionally swaps in three more elaborate programmatic mock models by dynamic
// per-step model selection (`defineDynamic` keyed on `step.started`) to serve exactly those
// real-model/remote evals; since every eval that needed them is skipped here, this port uses one
// plain static mock instead of porting that dynamic routing.
adam::agent! {
    model: e2e_config::e2e_model("agent-subagents-root"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 1_000_000,
    reasoning: "high",
}
