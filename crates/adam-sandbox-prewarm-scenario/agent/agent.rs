//! `agent/agent.ts` of eve's prewarm scenario apps. The model is never called: the tests only
//! compile the app and prewarm its sandbox templates.
adam::agent! {
    model: adam::models::mock("prewarm-scenario"),
    model_context_window_tokens: 200_000,
}
