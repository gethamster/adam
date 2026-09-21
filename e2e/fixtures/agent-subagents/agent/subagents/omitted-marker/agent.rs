// The resolver always declines, so this subagent never appears in the model's tool surface or in
// `ctx.agents()` for any session (contrast `conditional-marker/agent.rs`).
adam::dynamic!(subagent {
    "session.started": |_event: adam::JsonValue, _ctx: adam::DynamicResolveContext| async move {
        Ok::<adam::DynamicSubagentResult, ::std::convert::Infallible>(
            adam::DynamicSubagentResult::None,
        )
    }
});
