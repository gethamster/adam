// A direct Rust port of eve's programmatic `mockModel(respond)` (`agent/subagents/busy-worker/agent.ts`);
// see `agent/subagents/approval-worker/agent.rs` for the registration pattern this follows.
adam::agent! {
    description: "Return one deterministic marker for each message.",
    model: busy_worker_model(),
    model_context_window_tokens: 1_000_000,
}

fn busy_worker_model() -> adam::StaticModel {
    adam::model::resolve::register_mock_model("fixture-tasks-busy-worker", respond_model());
    adam::models::mock("fixture-tasks-busy-worker")
}

fn respond_model() -> adam::model::mock::MockModel {
    adam::model::mock::MockModel::respond_async(|request| {
        Box::pin(async move { respond(request) })
    })
    .with_model_id("fixture-tasks-busy-worker")
}

fn respond(
    request: adam::model::mock::MockModelRequest,
) -> Result<adam::model::mock::MockModelResponse, adam::BoxError> {
    use adam::model::mock::{MockModelResponse, MockModelToolCall};

    let message = request.last_user_message.clone().unwrap_or_default();
    if message.contains("TASK-A2-BUSY-WORKER-FAILURE") {
        return Err("TASK-A2-BUSY-WORKER-FAILURE".into());
    }
    if message.contains("BUSY-WORKER-A") || message.contains("BUSY-WORKER-B") {
        if !request
            .tool_results
            .iter()
            .any(|result| result.id == "exclusivity-hold")
        {
            let marker = if message.contains("EXCLUSIVITY-GATE") {
                "EXCLUSIVITY"
            } else {
                "HOLD"
            };
            return Ok(MockModelResponse {
                text: None,
                tool_calls: vec![MockModelToolCall {
                    name: "hold".to_string(),
                    input: Some(adam::serde_json::json!({ "marker": marker })),
                    id: Some("exclusivity-hold".to_string()),
                }],
                usage: None,
            });
        }
    }
    Ok(MockModelResponse::from(format!("BUSY-WORKER:{message}")))
}
