// The schedules e2e fixture: one agent, a markdown (task-mode) schedule and a programmatic
// (`run`) schedule that proactively delivers into a receive-only channel, plus the tools that
// prove each cron path actually ran the agent. The scripted mock model is generic enough to serve
// every scenario deterministically (see `mock.json`).
adam::agent! {
    description: "Schedules smoke fixture: markdown and programmatic cron schedules.",
    model: e2e_config::e2e_model("agent-schedules"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
    reasoning: "high",
}
