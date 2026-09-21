// The subagent e2e fixture: a root agent delegating to one local subagent
// (`agent/subagents/helper/`), both on the scripted mock model. Proves the subagent tier's boot
// wiring end to end: the parent calling the `helper` tool starts the child session, the child's
// stream is reachable at `/eve/v1/session/:pid/subagents/:callId/:cid/stream`, and the parent's
// own stream carries the `subagent.started`/`subagent.event`/`subagent.completed` lifecycle.
adam::agent! {
    description: "Delegates to a local helper subagent.",
    model: adam::models::mock("parent"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
}
