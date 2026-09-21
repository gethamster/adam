// Parent/child HITL proxying, plus a "both runtime actions from one step" parking regression
// (upstream https://github.com/vercel/eve/issues/1201): a background subagent dispatch and an
// approval-gated tool call issued from the same model step must both survive a single park.
adam::agent! {
    model: e2e_config::e2e_model("hitl-root"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 1_000_000,
}
