// A direct Rust port of eve's programmatic `mockModel(respond)`
// (`agent/subagents/lifecycle-worker/agent.ts`); see `agent/subagents/approval-worker/agent.rs`
// for the registration pattern this follows.
adam::agent! {
    description: "Bob performs metered work before an explicitly gated, terminal model rejection.",
    model: lifecycle_worker_model(),
    model_context_window_tokens: 1_000_000,
}

fn lifecycle_worker_model() -> adam::StaticModel {
    adam::model::resolve::register_mock_model("fixture-tasks-lifecycle-worker", respond_model());
    adam::models::mock("fixture-tasks-lifecycle-worker")
}

fn respond_model() -> adam::model::mock::MockModel {
    adam::model::mock::MockModel::respond_async(|request| {
        Box::pin(async move { respond(request) })
    })
    .with_model_id("fixture-tasks-lifecycle-worker")
}

fn respond(
    request: adam::model::mock::MockModelRequest,
) -> Result<adam::model::mock::MockModelResponse, adam::BoxError> {
    use adam::model::mock::{MockModelResponse, MockModelToolCall, MockModelUsage};

    if request.tool_results.iter().any(|result| result.name == "release") {
        // A permanent provider rejection takes the real delegated-session terminal path.
        return Err("LIFECYCLE-TERMINAL-REJECTION".into());
    }
    let message = request
        .user_messages
        .iter()
        .find(|entry| entry.contains("\"parentSessionId\""))
        .ok_or("Missing lifecycle worker coordinates.")?;
    let start = message
        .find('{')
        .ok_or("Missing lifecycle worker coordinates.")?;
    let input: adam::JsonValue = adam::serde_json::from_str(&message[start..])?;
    Ok(MockModelResponse {
        text: None,
        tool_calls: vec![MockModelToolCall {
            name: "release".to_string(),
            input: Some(input),
            id: Some("metered-release".to_string()),
        }],
        usage: Some(MockModelUsage {
            input_tokens: Some(211),
            output_tokens: Some(37),
        }),
    })
}
