// Register a deterministic responder that echoes the child’s live caller message.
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
