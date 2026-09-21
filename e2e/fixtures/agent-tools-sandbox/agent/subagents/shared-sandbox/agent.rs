//! `agent/subagents/shared-sandbox/agent.ts`: a subagent that runs sandbox commands in the root
//! agent's shared workspace. `evals/sandbox/subagent-sharing.eval.ts` (not ported — see this
//! fixture's final report) exercises it; the definition itself is still authored here for
//! authored-surface parity.
adam::agent! {
    description: "Runs sandbox commands in the root agent's shared workspace.",
    model: adam::models::mock("agent-tools-sandbox-shared-sandbox"),
    model_context_window_tokens: 200_000,
}
