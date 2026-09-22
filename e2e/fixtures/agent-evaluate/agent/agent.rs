// Port of `agent/agent.ts`: the evaluation-routed fixture model (`src/routing.rs`'s
// `fixture_model`, eve's `fixtureModel(respond)`) with eve's programmatic responder, line for
// line: `automatic-review` / `evaluate-request` call their tool once and echo its result, the
// "parallel investigations" request fans out to two `worker` children and relays their
// `child-result:` replies, and anything else answers with the live routing state.
adam::agent! {
    description: "Help Alice and Bob review incident evidence and delegate independent investigations to the worker.",
    // A dynamic model carries its context window on each selection (`src/routing.rs` returns
    // eve's `modelContextWindowTokens: 1_000_000`), never as a sibling field.
    model: crate::routing::fixture_model("agent-evaluate", respond),
}

use crate::routing::Routing;
use adam::models::{MockModelRequest, MockModelResponse, MockModelToolCall};

fn respond(request: &MockModelRequest, routing: &Routing) -> MockModelResponse {
    let mentions = |needle: &str| {
        request
            .user_messages
            .iter()
            .any(|text| text.contains(needle))
    };
    let echo_result = |name: &str| {
        request
            .tool_results
            .iter()
            .find(|result| result.name == name)
            .map(|result| {
                MockModelResponse::from(
                    adam::serde_json::json!({ "isError": result.is_error, "output": result.output })
                        .to_string(),
                )
            })
    };

    if mentions("automatic-review") {
        if let Some(reply) = echo_result("automatic-review") {
            return reply;
        }
        let effect = if mentions("malicious") {
            "malicious"
        } else {
            "safe"
        };
        return tool_calls(vec![call(
            "automatic-review-1",
            "automatic-review",
            adam::serde_json::json!({ "effect": effect }),
        )]);
    }
    if mentions("evaluate-request") {
        if let Some(reply) = echo_result("evaluate-request") {
            return reply;
        }
        return tool_calls(vec![call(
            "evaluate-request-1",
            "evaluate-request",
            adam::serde_json::json!({ "missingAnswer": mentions("missing answer") }),
        )]);
    }
    if mentions("parallel investigations") {
        let completed: Vec<&str> = request
            .messages
            .iter()
            .filter(|message| message.text.contains("child-result:"))
            .map(|message| message.text.as_str())
            .collect();
        if !completed.is_empty() {
            return completed.join("\n").into();
        }
        if request
            .tool_results
            .iter()
            .any(|result| result.name == "worker")
        {
            return "Waiting for investigations.".into();
        }
        return tool_calls(vec![
            call(
                "worker-alice",
                "worker",
                adam::serde_json::json!({ "message": "Alice owns a difficult investigation." }),
            ),
            call(
                "worker-bob",
                "worker",
                adam::serde_json::json!({ "message": "Bob owns a routine investigation." }),
            ),
        ]);
    }
    routing.to_json().into()
}

fn call(id: &str, name: &str, input: adam::JsonValue) -> MockModelToolCall {
    MockModelToolCall {
        name: name.to_string(),
        input: Some(input),
        id: Some(id.to_string()),
    }
}

fn tool_calls(calls: Vec<MockModelToolCall>) -> MockModelResponse {
    MockModelResponse {
        tool_calls: calls,
        ..Default::default()
    }
}
