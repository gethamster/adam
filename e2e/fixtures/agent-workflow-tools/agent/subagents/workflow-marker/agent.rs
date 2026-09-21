// `agent/subagents/workflow-marker/agent.ts`: returns deterministic markers for workflow-subagent
// e2e coverage. eve's mock echoes `${lastUserMessage}` live; ported the same way the root agent's
// `dynamic!(model { .. })` attempt was replaced (see the gap note in `agent/agent.rs`): a
// closure-based `MockModel` registered directly into the process-global mock registry as a side
// effect of building this agent's definition, instead of a static `mock.json` catalog entry
// (which cannot vary its reply by the caller's message) or a dynamic model resolver (which the
// runtime does not yet dispatch a selection for).
adam::agent! {
    description: "Return deterministic markers for workflow-subagent e2e coverage.",
    model: workflow_marker_model(),
    model_context_window_tokens: 1_000_000,
}

fn workflow_marker_model() -> adam::StaticModel {
    adam::model::resolve::register_mock_model("workflow-marker", respond_model());
    adam::models::mock("workflow-marker")
}

fn respond_model() -> adam::model::mock::MockModel {
    adam::model::mock::MockModel::respond(|request: adam::model::mock::MockModelRequest| {
        adam::model::mock::MockModelResponse::from(format!(
            "WORKFLOW-CHILD:{}",
            request.last_user_message.unwrap_or_default()
        ))
    })
    .with_model_id("workflow-marker")
}
