// Waits until its delegated turn is cancelled, then supports a recovery probe.
//
// eve's version dispatches on the last user message with a programmatic JS mock
// (`e2eSubagentConfig({ mock: ... })`); adam's mock model is an ordered reply queue instead
// (`mock.json`), so this subagent's replies are scripted per invoking eval rather than branched
// on message content. It is unreachable from every authored eval in this fixture today: every
// eval that would delegate to it goes through the `workflow` tool, which is a stub in this build
// of adam (see `crates/adam-tools/src/tools/workflow.rs`) and is therefore `t.skip`-ped.
adam::agent! {
    description: "Waits until its delegated turn is cancelled, then supports a recovery probe.",
    model: adam::models::mock("sleeper"),
    model_context_window_tokens: 200_000,
}
