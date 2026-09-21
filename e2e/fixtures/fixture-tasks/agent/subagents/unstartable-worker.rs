// Intentionally fail remote-agent fetch for deterministic task evals
// (`agent/subagents/unstartable-worker.ts`): a remote subagent whose deployment URL nothing
// listens on, so dispatch always fails to start.
adam::subagent_remote! {
    description: "Intentionally fail remote-agent fetch for deterministic task evals.",
    url: "http://127.0.0.1:1",
}
