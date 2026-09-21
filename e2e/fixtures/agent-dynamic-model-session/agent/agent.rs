// eve resolves this agent's model with `defineDynamic({ events: { "session.started": ... } })`,
// selecting either the real configured model or (under the mock sentinel) `"openai/gpt-5.6-sol"`
// while a separate `EVE_MOCK_AUTHORED_MODELS=1` env var tells eve's own test harness to globally
// intercept every model id and reroute it through the scripted mock responder, so the *reported*
// `modelId` on `step.started` stays whatever was authored.
//
// adam has no such global model-id interception: `adam::models::mock(name)` IS the model
// identity the mock registry resolves (see `crates/adam/src/models.rs`), so the dynamic resolver
// below selects the mock model directly. The reported `step.started` `modelId` is therefore
// `"eve-mock/agent-dynamic-model-session"` (`{provider}/{model_id}`, see
// `StaticModel::Instance::id()` in `crates/adam-definitions/src/agent.rs`), which the evals check
// for directly instead of eve's `selectedModel` constant.
adam::agent! {
    description: "Session-scoped dynamic model selection test fixture.",
    model: adam::dynamic!(model {
        "session.started": |_event: adam::JsonValue, ctx: adam::DynamicResolveContext| async move {
            if !ctx.messages.is_empty() {
                return Err(anyhow::anyhow!(
                    "session.started dynamic model resolver ran after session history existed"
                ));
            }
            Ok::<adam::ModelSelection, anyhow::Error>(adam::ModelSelection {
                model: adam::models::mock("agent-dynamic-model-session"),
                reasoning: None,
                model_context_window_tokens: Some(1_000_000),
                model_options: None,
            })
        }
    }),
}
