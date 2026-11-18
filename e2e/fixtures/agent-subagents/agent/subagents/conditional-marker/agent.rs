// Dynamic subagent: `adam::dynamic!(subagent |ctx| async move { .. })` resolves before each model call instead of being
// declared statically, so this child is advertised only when its resolver decides to return one
// (see `omitted-marker/agent.rs` for the "resolver returns nothing" half of that contrast).
adam::dynamic!(subagent |_ctx: adam::DynamicResolveContext| async move {
    let mut agent = adam::AgentDefinition::new(adam::AgentModel::from(
        adam::models::mock("agent-subagents-conditional-marker"),
    ));
    agent.description = Some(
        "Return the dynamic-subagent availability marker.".to_string(),
    );
    agent.model_context_window_tokens = Some(1_000_000);
    Ok::<adam::DynamicSubagentResult, ::std::convert::Infallible>(
        adam::DynamicSubagentResult::Local(agent),
    )
});
