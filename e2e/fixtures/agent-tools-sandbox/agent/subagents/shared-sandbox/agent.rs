//! `agent/subagents/shared-sandbox/agent.ts`: a subagent that runs sandbox commands in the root
//! agent's shared workspace, exercised end to end by `evals/sandbox/subagent-sharing.eval.rs`.
//! Its replies are the `agent-tools-sandbox-shared-sandbox` script in `mock.json`: run the
//! delegated bash command, then relay its real stdout.
adam::agent! {
    description: "Runs sandbox commands in the root agent's shared workspace.",
    model: adam::models::mock("agent-tools-sandbox-shared-sandbox"),
    model_context_window_tokens: 200_000,
}
