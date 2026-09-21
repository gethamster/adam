// A direct Rust port of eve's programmatic `mockModel(respond)`
// (`agent/subagents/approval-worker/agent.ts`), following the same pattern established by
// `e2e/fixtures/agent-workflow-tools/agent/agent.rs`: `MockModel::respond` registered once via
// `adam::model::resolve::register_mock_model` (the same process-global registry
// `adam::models::register_scripted_mock_models` fills from `mock.json`), so this subagent needs
// no `mock.json` entry of its own.
adam::agent! {
    description: "Run deterministic approval gates in order.",
    model: approval_worker_model(),
    model_context_window_tokens: 1_000_000,
}

fn approval_worker_model() -> adam::StaticModel {
    adam::model::resolve::register_mock_model("fixture-tasks-approval-worker", respond_model());
    adam::models::mock("fixture-tasks-approval-worker")
}

fn respond_model() -> adam::model::mock::MockModel {
    adam::model::mock::MockModel::respond(respond).with_model_id("fixture-tasks-approval-worker")
}

fn respond(request: adam::model::mock::MockModelRequest) -> adam::model::mock::MockModelResponse {
    use adam::model::mock::MockModelResponse;

    let authorization = request
        .user_messages
        .iter()
        .any(|message| message.contains("C7 authorization mode"));
    if authorization {
        return match find_result(&request, "c7-authorization") {
            None => tool_call("c7-authorization", "authorization_gate", adam::serde_json::json!({ "marker": "C7" })),
            Some(_) => MockModelResponse::from("C7-AUTHORIZATION-COMPLETE"),
        };
    }

    let continuation = request
        .user_messages
        .iter()
        .any(|message| message.contains("continuation approval gates"));
    let delayed = request.user_messages.iter().any(|message| {
        message
            .to_lowercase()
            .contains("wait twenty seconds before the approval gates")
    });
    let three_gates = continuation
        || request
            .user_messages
            .iter()
            .any(|message| message.contains("three approval gates"));
    let id = |gate: &str| {
        if continuation {
            format!("continuation-{gate}")
        } else {
            format!("approval-{gate}")
        }
    };

    if delayed && find_result(&request, "approval-wait").is_none() {
        return tool_call(
            "approval-wait",
            "wait_before_approval",
            adam::serde_json::json!({ "delay": "20s" }),
        );
    }

    if find_result(&request, &id("first")).is_none() {
        return tool_call(&id("first"), "first_gate", adam::serde_json::json!({ "marker": "FIRST" }));
    }
    if find_result(&request, &id("second")).is_none() {
        return tool_call(&id("second"), "second_gate", adam::serde_json::json!({ "marker": "SECOND" }));
    }
    if three_gates {
        if find_result(&request, &id("third")).is_none() {
            return tool_call(&id("third"), "third_gate", adam::serde_json::json!({ "marker": "THIRD" }));
        }
        if continuation && find_result(&request, &id("fourth")).is_none() {
            return tool_call(&id("fourth"), "fourth_gate", adam::serde_json::json!({ "marker": "FOURTH" }));
        }
    }

    MockModelResponse::from("CHILD-GATES-COMPLETE")
}

fn find_result<'a>(
    request: &'a adam::model::mock::MockModelRequest,
    id: &str,
) -> Option<&'a adam::model::mock::MockModelToolResult> {
    request.tool_results.iter().find(|result| result.id == id)
}

fn tool_call(id: &str, name: &str, input: adam::JsonValue) -> adam::model::mock::MockModelResponse {
    adam::model::mock::MockModelResponse {
        text: None,
        tool_calls: vec![adam::model::mock::MockModelToolCall {
            name: name.to_string(),
            input: Some(input),
            id: Some(id.to_string()),
        }],
        usage: None,
    }
}
