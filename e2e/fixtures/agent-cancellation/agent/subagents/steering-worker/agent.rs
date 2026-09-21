// Carries out an assignment while preserving its memo across steering messages.
//
// See `../sleeper/agent.rs` for why this subagent's mock replies are not scripted here: it is
// only reachable through the `workflow`/background-delegation evals, all of which are
// `t.skip`-ped in this build (`workflow` is a stub; see
// `crates/adam-tools/src/tools/workflow.rs`).
adam::agent! {
    description: "Carries out an assignment while preserving its memo across steering messages.",
    model: adam::models::mock("steering-worker"),
    model_context_window_tokens: 200_000,
}
