// eve's version spreads `e2eSubagentConfig()` (the e2e harness's default subagent model/limits)
// and overrides only `description`; adam fixtures always author their model explicitly, so this
// names a scripted `mock.json` entry directly (`agent/subagents/auth-snapshot-worker/agent.ts`).
adam::agent! {
    description: "Report the task dispatch principal through snapshot_whoami.",
    model: adam::models::mock("fixture-tasks-auth-snapshot-worker"),
    model_context_window_tokens: 1_000_000,
}
