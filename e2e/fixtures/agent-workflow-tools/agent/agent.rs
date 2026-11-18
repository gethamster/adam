// Deterministic workflow fixture model: register a programmatic responder that branches on
// the latest directive and completed tool results. Registration happens while the static
// agent definition is built; it does not depend on dynamic resolver evaluation.
adam::agent! {
    description: "Exercises `defineWorkflowTool` end to end: blocking/background execution, task receipts, `ctx.agent()`, `ctx.ask()` and durable sleeps.",
    model: workflow_model(),
    model_context_window_tokens: 1_000_000,
}

fn workflow_model() -> adam::AgentModel {
    // Register the authored state key while loading the definition, before restoring context.
    let _ = crate::support::subagent_hook_audit::audit();
    adam::model::resolve::register_mock_model("workflow", respond_model());
    e2e_config::e2e_model("workflow")
}

fn respond_model() -> adam::model::mock::MockModel {
    adam::model::mock::MockModel::respond(respond).with_model_id("workflow")
}

/// A direct Rust port of eve's `respond(request)` (`agent/agent.ts`): deterministic branch on the
/// most recent directive-shaped user message and on which tool results are already in hand.
fn respond(request: adam::model::mock::MockModelRequest) -> adam::model::mock::MockModelResponse {
    use adam::model::mock::{MockModelResponse, MockModelToolCall};

    if let Some(scenario) = request
        .user_messages
        .iter()
        .find(|message| message.contains("SUBAGENT-HOOKS:"))
    {
        if request
            .last_user_message
            .as_ref()
            .is_some_and(|message| message.contains("SUBAGENT-HOOKS:AUDIT"))
        {
            return match find_tool_result(&request, "read_subagent_hooks") {
                None => tool_call("read_subagent_hooks", adam::serde_json::json!({})),
                Some(result) => MockModelResponse::from(result.output.to_string()),
            };
        }
        let tool = if scenario.contains("SUBAGENT-HOOKS:direct") {
            "workflow-marker"
        } else if scenario.contains("SUBAGENT-HOOKS:waiting") {
            "blocking_agent"
        } else {
            "background_agent"
        };
        let Some(result) = find_tool_result(&request, tool) else {
            let input = if tool == "workflow-marker" {
                adam::serde_json::json!({"message":"Alice's hook audit"})
            } else {
                adam::serde_json::json!({"service":"hook-audit"})
            };
            return tool_call(tool, input);
        };
        let delivery = request.user_messages.iter().rev().find(|message| {
            message.starts_with("[Task state]\n") || message.starts_with("Background task ")
        });
        return MockModelResponse::from(
            delivery
                .cloned()
                .unwrap_or_else(|| output_text(&result.output)),
        );
    }

    let message = request
        .user_messages
        .iter()
        .rev()
        .find(|entry| is_directive_shaped(entry))
        .cloned()
        .unwrap_or_default();

    if message.contains("private-catalog") {
        return match find_tool_result(&request, "connection_search") {
            None => tool_call(
                "connection_search",
                adam::serde_json::json!({ "connection": "private-catalog", "query": "items", "signIn": true }),
            ),
            Some(result) => MockModelResponse::from(output_text(&result.output)),
        };
    }

    if let Some(scenario) = step_auth_scenario(&message) {
        return match find_tool_result(&request, "authorize_service") {
            None => tool_call(
                "authorize_service",
                adam::serde_json::json!({ "service": scenario }),
            ),
            Some(result) => MockModelResponse::from(output_text(&result.output)),
        };
    }

    if let Some(kind) = probe_kind(&message) {
        return match find_tool_result(&request, "blocking_agent_probe") {
            None => tool_call(
                "blocking_agent_probe",
                adam::serde_json::json!({ "kind": kind }),
            ),
            Some(result) => MockModelResponse::from(format!(
                "WORKFLOW-PROBE-RESULT {}",
                output_text(&result.output)
            )),
        };
    }

    if message.contains("WORKFLOW-MIXED-AGENTS-START") {
        let mixed_results = request
            .tool_results
            .iter()
            .filter(|entry| {
                entry.id == "blocking-agent-call" || entry.id == "background-agent-call"
            })
            .count();
        if mixed_results < 2 {
            return MockModelResponse {
                text: None,
                tool_calls: vec![
                    MockModelToolCall {
                        name: "blocking_agent".to_string(),
                        input: Some(adam::serde_json::json!({ "service": "api" })),
                        id: Some("blocking-agent-call".to_string()),
                    },
                    MockModelToolCall {
                        name: "background_agent".to_string(),
                        input: Some(adam::serde_json::json!({ "service": "api" })),
                        id: Some("background-agent-call".to_string()),
                    },
                ],
                usage: None,
            };
        }
        return MockModelResponse::from("WORKFLOW-MIXED-AGENTS-INITIAL-RESULT");
    }

    const DIRECTIVE_TOOLS: &[(&str, &str)] = &[
        ("WORKFLOW-DEPLOY-START", "deploy_service"),
        ("WORKFLOW-CONFIRM-START", "confirm_deploy"),
        ("WORKFLOW-REPORT-START", "report_deploy"),
        ("WORKFLOW-ESCALATE-START", "escalate_deploy"),
        ("WORKFLOW-HOLD-START", "hold_deploy"),
        ("WORKFLOW-FANOUT-START", "fanout_deploy"),
        ("WORKFLOW-WEBHOOK-START", "webhook_deploy"),
        ("WORKFLOW-AGENT-FANOUT-START", "fanout_agents"),
    ];
    for (directive, tool) in DIRECTIVE_TOOLS {
        if !message.contains(directive) {
            continue;
        }
        return match request
            .tool_results
            .iter()
            .rev()
            .find(|entry| entry.name == *tool)
        {
            None => tool_call(tool, adam::serde_json::json!({ "service": "api" })),
            Some(result) => MockModelResponse::from(format!(
                "{} {}",
                directive.replace("-START", "-RESULT"),
                output_text(&result.output)
            )),
        };
    }

    if message.contains("is completed") && message.contains("WORKFLOW-REPORT-COMPLETE") {
        return MockModelResponse::from("WORKFLOW-REPORT-DONE");
    }
    if message.contains("is completed") && message.contains("WORKFLOW-CHILD:api:background") {
        return MockModelResponse::from("WORKFLOW-MIXED-AGENTS-BACKGROUND-DONE");
    }
    if message.starts_with("Background task ") {
        return MockModelResponse::from("WORKFLOW-REPORT-ACK");
    }

    MockModelResponse::from("WORKFLOW-IDLE")
}

/// `/^(WORKFLOW-|(?:Background task|Deploy) task_)/u.test(entry) || entry.includes("private-catalog")`.
fn is_directive_shaped(entry: &str) -> bool {
    entry.starts_with("WORKFLOW-")
        || entry.starts_with("Background task task_")
        || entry.starts_with("Deploy task_")
        || entry.contains("private-catalog")
}

fn step_auth_scenario(message: &str) -> Option<&'static str> {
    for scenario in ["IMPLICIT", "EXPLICIT", "REJECTED"] {
        if message.contains(&format!("WORKFLOW-STEP-AUTH-{scenario}")) {
            return Some(scenario);
        }
    }
    None
}

fn probe_kind(message: &str) -> Option<&'static str> {
    if message.contains("WORKFLOW-PROBE-blocking-local-hitl") {
        Some("hitl")
    } else if message.contains("WORKFLOW-PROBE-blocking-local-auth") {
        Some("auth")
    } else {
        None
    }
}

fn find_tool_result<'a>(
    request: &'a adam::model::mock::MockModelRequest,
    name: &str,
) -> Option<&'a adam::model::mock::MockModelToolResult> {
    request.tool_results.iter().find(|entry| entry.name == name)
}

/// `String(result.output)`: a string output passes through; anything else is JSON-stringified.
fn output_text(output: &adam::JsonValue) -> String {
    match output {
        adam::JsonValue::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn tool_call(name: &str, input: adam::JsonValue) -> adam::model::mock::MockModelResponse {
    adam::model::mock::MockModelResponse {
        text: None,
        tool_calls: vec![adam::model::mock::MockModelToolCall {
            name: name.to_string(),
            input: Some(input),
            id: None,
        }],
        usage: None,
    }
}
