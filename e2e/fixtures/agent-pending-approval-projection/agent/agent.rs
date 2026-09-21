// A change-plan agent that must disambiguate a stale, synthetic "[Pending approvals]"
// client-context notice from a newer, authoritative user correction. eve tags its one eval
// `real-model` for exactly this reason (see `evals/evals/pending-approval-projection.eval.rs`
// for the full explanation of why it is `t.skip`-ped here).
adam::agent! {
    description: "Helps users prepare changes; emits a revised plan when the target is corrected.",
    model: e2e_config::e2e_model("agent-pending-approval-projection"),
    model_context_window_tokens: 200_000,
    reasoning: "high",
}
