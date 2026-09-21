// A direct Rust port of eve's programmatic `mockModel(respond)` (`agent/subagents/fanout-worker/agent.ts`);
// see `agent/subagents/approval-worker/agent.rs` for the registration pattern this follows.
adam::agent! {
    description: "Complete one fanout task with its deterministic marker.",
    model: fanout_worker_model(),
    model_context_window_tokens: 1_000_000,
}

fn fanout_worker_model() -> adam::StaticModel {
    adam::model::resolve::register_mock_model("fixture-tasks-fanout-worker", respond_model());
    adam::models::mock("fixture-tasks-fanout-worker")
}

fn respond_model() -> adam::model::mock::MockModel {
    adam::model::mock::MockModel::respond(respond).with_model_id("fixture-tasks-fanout-worker")
}

fn respond(request: adam::model::mock::MockModelRequest) -> adam::model::mock::MockModelResponse {
    use adam::model::mock::{MockModelResponse, MockModelToolCall};

    let message = request.last_user_message.clone().unwrap_or_default();
    let fan_in_marker = find_fan_in_marker(&message);
    let fanout_marker = find_fanout_marker(&message);
    let released = request.tool_results.iter().any(|result| result.name == "release");
    if !released {
        let marker = fan_in_marker
            .clone()
            .or_else(|| fanout_marker.clone())
            .unwrap_or_else(|| "RELEASE".to_string());
        return MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall {
                name: "release".to_string(),
                input: Some(adam::serde_json::json!({ "marker": marker })),
                id: None,
            }],
            usage: None,
        };
    }
    if let Some(marker) = fan_in_marker {
        return MockModelResponse::from(format!("FANOUT-COMPLETE:{marker}"));
    }
    let marker = fanout_marker.unwrap_or(message);
    MockModelResponse::from(format!("FANOUT-COMPLETE:{marker}"))
}

fn find_fan_in_marker(message: &str) -> Option<String> {
    for candidate in ["TASK-FAN-IN-1", "TASK-FAN-IN-2"] {
        if message.contains(candidate) {
            return Some(candidate.to_string());
        }
    }
    None
}

/// `/FANOUT-WORKER-\d+/u.exec(message)?.[0]`.
fn find_fanout_marker(message: &str) -> Option<String> {
    const PREFIX: &str = "FANOUT-WORKER-";
    let index = message.find(PREFIX)?;
    let rest = &message[index + PREFIX.len()..];
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    if digits.is_empty() {
        None
    } else {
        Some(format!("{PREFIX}{digits}"))
    }
}
