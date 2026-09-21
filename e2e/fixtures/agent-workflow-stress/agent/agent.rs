// Adapted from eve's `agent-workflow-stress/agent/agent.ts`: a deterministic echo model driving
// durable-session stress (50 concurrent sessions / 100 sequential turns). The mock model is
// registered from a custom `src/main.rs`; see that file for why. eve's
// `agent/instrumentation/{e2e,otel}.ts` re-export the shared e2e harness's own OTEL wiring for
// external performance observability during the JS CI run; they have no bearing on what this
// fixture's evals assert and no adam-side equivalent to port (it is harness-side, not
// agent-side), so they are intentionally not re-authored here — `--dev` with nothing under
// `agent/instrumentation/` installs adam's zero-config local trace store, which is sufficient.
adam::agent! {
    description: "Deterministic echo agent for durable-session/workflow stress testing.",
    model: adam::models::mock("stress"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 1_000_000,
}
