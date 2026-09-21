// The local-subagent e2e fixture: a root agent with one local subagent (`agent/subagents/helper`)
// and two scripted mock models. Proves the local-subagent dispatch path end to end: the root
// model calls the `helper` tool the runtime derives from the discovered subagent
// (`crates/adam-runtime/src/subagent_registry.rs::create_prepared_runtime_subagent_tool`), the
// child session runs the `helper` mock to completion, and the parent stream carries the
// `subagent.called` / `subagent.completed` events back before the root gives its final answer.
adam::agent! {
    description: "Delegates a greeting to its local `helper` subagent.",
    model: e2e_config::e2e_model("root"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 200_000,
    limits: { session_timeout_ms: 3_600_000 },
}
