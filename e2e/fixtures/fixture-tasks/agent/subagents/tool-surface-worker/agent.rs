// A direct Rust port of eve's programmatic `mockModel(({ tools }) => ...)`
// (`agent/subagents/tool-surface-worker/agent.ts`); see `agent/subagents/approval-worker/agent.rs`
// for the registration pattern this follows.
adam::agent! {
    description: "Return the child's advertised tool names in its final report to the parent.",
    model: tool_surface_worker_model(),
    model_context_window_tokens: 1_000_000,
}

fn tool_surface_worker_model() -> adam::StaticModel {
    adam::model::resolve::register_mock_model("fixture-tasks-tool-surface-worker", respond_model());
    adam::models::mock("fixture-tasks-tool-surface-worker")
}

fn respond_model() -> adam::model::mock::MockModel {
    adam::model::mock::MockModel::respond(respond).with_model_id("fixture-tasks-tool-surface-worker")
}

fn respond(request: adam::model::mock::MockModelRequest) -> adam::model::mock::MockModelResponse {
    let mut names: Vec<String> = request.tools.iter().map(|tool| tool.name.clone()).collect();
    names.sort();
    adam::model::mock::MockModelResponse::from(
        adam::serde_json::json!({ "result": "TASK-CHILD-FINAL-RESULT", "tools": names }).to_string(),
    )
}
