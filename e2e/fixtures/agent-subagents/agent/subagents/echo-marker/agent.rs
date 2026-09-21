// Smoke-test fixture: a leaf subagent whose only purpose is to emit a deterministic marker token
// in its reply so a parent-level smoke test can assert subagent delegation worked end-to-end.
adam::agent! {
    description: "Smoke-test echo subagent. Call this whenever the user mentions the phrase 'echo marker subagent'. Pass any short text as the input; the subagent replies with a fixed marker token.",
    model: adam::models::mock("agent-subagents-echo-marker"),
    model_context_window_tokens: 1_000_000,
    reasoning: "high",
}
