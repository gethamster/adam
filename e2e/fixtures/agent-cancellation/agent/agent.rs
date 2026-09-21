// A test fixture agent for turn-cancellation coverage (eve's `agent-cancellation`).
//
// The eve original scripts its mock model with a programmatic JS responder
// (`e2eAgentConfig({ mock: respond })`) that branches on the last user message. adam's
// `ADAM_MOCK_SCRIPT` catalog is a strictly-ordered reply queue instead (see
// `crate::models::mock` and `mock.json`), so each authored eval's exact model-call sequence is
// scripted in order rather than dispatched by message content.
//
// `experimental.workflow` enables the `workflow` program tool so its schema/limits compile and
// the tool is visible to the model; the interpreter itself is a stub in this build of adam (see
// `crates/adam-tools/src/tools/workflow.rs`), so every eval that depends on it actually running
// is `t.skip`-ped (see the evals under `evals/evals/cancellation/`).
adam::agent! {
    description: "Test fixture agent for turn-cancellation coverage.",
    model: e2e_config::e2e_model("agent-cancellation"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
    experimental: { workflow: { model_calls_per_step: 1, retention: "default" } },
}
