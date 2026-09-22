// A deterministic session-timeout test agent.
//
// eve's version uses a *programmatic* mock (`mockModel(async ({ lastUserMessage }) => ...)`)
// that echoes `timeout-ack:<message>` for any message, sleeping 1.5s first when the message
// contains `SLOW-TURN` (to prove an active turn survives the 750ms session timeout). adam's
// `ADAM_MOCK_SCRIPT` catalog echoes the same way with `{{lastUserMessage}}` (see `mock.json`) but
// has no per-reply latency, so the sleep is not reproduced. That sleep only mattered for proving
// an in-flight turn's immunity to the timeout; the rest of the eval (the session going idle,
// timing out, and the channel thread rolling over to a fresh session) does not depend on turn
// duration and is unaffected.
adam::agent! {
    description: "A deterministic session-timeout test agent.",
    model: e2e_config::e2e_model("agent-session-timeout"),
    model_context_window_tokens: 1_000_000,
    limits: { session_timeout_ms: 750 },
}
