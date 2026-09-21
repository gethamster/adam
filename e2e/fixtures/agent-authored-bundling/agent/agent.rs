// The agent-authored-bundling e2e fixture: pins adam-build's authored-module bundling pipeline
// (discovery → generated `#[path]` module tree → static `LinkedManifest` → adam-compiler) against
// the same module shapes eve's `e2e/fixtures/agent-authored-bundling/agent/agent.ts` pins for its
// own bundler: a static (module-authored) instructions slot, a shared `lib/` helper module, a
// runtime tool that embeds both binary and text authored assets, and an `instrumentation/`
// provider module (`agent/instrumentation/bundling.rs`) that validates a bundled raw-text asset at
// definition time, mirroring eve's `instrumentation/bundling.ts` slot exactly.
adam::agent! {
    description: "Exercises adam-build's authored-module bundling pipeline: static/runtime asset embedding, a shared lib module, and local imports across module kinds.",
    model: adam::models::mock("agent-authored-bundling"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 1_000_000,
}
