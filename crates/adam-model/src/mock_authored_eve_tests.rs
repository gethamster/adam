//! 1:1 port of eve's `runtime/agent/mock-model-adapter.test.ts` ("createMockAuthoredRuntimeModel").
//!
//! eve drives `doGenerate` with a provider prompt; here each case builds the equivalent
//! [`ModelRequest`] (eve's `role: "system"` prompt entries become [`ModelMessage::System`]
//! history entries, in order) and collects the model's stream. eve compares `input` as a JSON
//! string; these compare the parsed value. "activates for the explicit spawned-server test seam"
//! stubs `NODE_ENV`/`EVE_MOCK_AUTHORED_MODELS`; adam checks the same decision through the pure
//! [`should_mock_authored_runtime_models`] that [`crate::EnvCredentials::from_env`] reads the
//! environment into. No case is adapted.

use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, JsonValue, ModelMessage, ToolContentPart,
    ToolResultOutput,
};
use serde_json::json;

use super::*;
use crate::model::collect_stream;
use crate::types::{FinishReason, GenerateResult, GeneratedPart, ModelRequest, ToolSpec};

fn system(text: &str) -> ModelMessage {
    ModelMessage::system(text)
}

fn user(text: &str) -> ModelMessage {
    ModelMessage::user_text(text)
}

fn assistant_text(text: &str) -> ModelMessage {
    ModelMessage::Assistant {
        content: AssistantMessageContent::Text(text.into()),
        provider_options: None,
    }
}

fn assistant_tool_call(id: &str, name: &str, input: JsonValue) -> ModelMessage {
    ModelMessage::Assistant {
        content: AssistantMessageContent::Parts(vec![AssistantContentPart::ToolCall {
            tool_call_id: id.into(),
            tool_name: name.into(),
            input,
            provider_executed: None,
            provider_options: None,
        }]),
        provider_options: None,
    }
}

fn tool_result(id: &str, name: &str, output: ToolResultOutput) -> ModelMessage {
    ModelMessage::Tool {
        content: vec![ToolContentPart::ToolResult {
            tool_call_id: id.into(),
            tool_name: name.into(),
            output,
            provider_options: None,
        }],
        provider_options: None,
    }
}

fn tool(name: &str, schema: JsonValue) -> ToolSpec {
    ToolSpec::Function {
        name: name.into(),
        description: None,
        input_schema: schema.as_object().cloned().unwrap_or_default(),
        strict: None,
        provider_options: None,
    }
}

async fn generate(messages: Vec<ModelMessage>, tools: Vec<ToolSpec>) -> GenerateResult {
    let mut request = ModelRequest::new(messages);
    request.tools = tools;
    let model = MockAuthoredModel::new("mock-model-adapter-test");
    collect_stream(model.stream(request).await.unwrap())
        .await
        .unwrap()
}

/// `{ input, toolCallId, toolName }` of every tool call in the result.
fn tool_calls(result: &GenerateResult) -> Vec<(JsonValue, String, String)> {
    result
        .content
        .iter()
        .filter_map(|part| match part {
            GeneratedPart::ToolCall {
                input,
                tool_call_id,
                tool_name,
                ..
            } => Some((input.clone(), tool_call_id.clone(), tool_name.clone())),
            _ => None,
        })
        .collect()
}

fn call(input: JsonValue, id: &str, name: &str) -> (JsonValue, String, String) {
    (input, id.to_string(), name.to_string())
}

fn texts(result: &GenerateResult) -> Vec<String> {
    result
        .content
        .iter()
        .filter_map(|part| match part {
            GeneratedPart::Text { text, .. } => Some(text.clone()),
            _ => None,
        })
        .collect()
}

fn assert_text(result: &GenerateResult, expected: &str) {
    assert_eq!(result.finish_reason, Some(FinishReason::Stop));
    assert_eq!(texts(result), vec![expected.to_string()]);
    assert!(tool_calls(result).is_empty());
}

fn assert_calls(result: &GenerateResult, expected: Vec<(JsonValue, String, String)>) {
    assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
    assert!(texts(result).is_empty());
    assert_eq!(tool_calls(result), expected);
}

fn message_schema() -> JsonValue {
    json!({ "properties": { "message": { "type": "string" } }, "required": ["message"], "type": "object" })
}

#[test]
fn activates_for_the_explicit_spawned_server_test_seam() {
    assert!(should_mock_authored_runtime_models(
        Some("production"),
        Some("1")
    ));
}

#[tokio::test]
async fn emits_a_message_only_input_for_delegated_agent_calls() {
    let result = generate(
        vec![user("Delegate to a subagent: use the wait_for_cancel tool.")],
        vec![tool(
            "agent",
            json!({ "additionalProperties": false, "properties": { "message": { "type": "string" } }, "required": ["message"], "type": "object" }),
        )],
    )
    .await;
    assert_calls(
        &result,
        vec![call(
            json!({ "message": "use the wait_for_cancel tool." }),
            "call_agent",
            "agent",
        )],
    );
}

#[tokio::test]
async fn reports_a_task_notification_instead_of_re_calling_the_named_tool() {
    let result = generate(
        vec![user(
            "Background task task_abc123 (conditional-marker) is completed.\n\nResult:\nDYNAMIC_SUBAGENT_ENABLED",
        )],
        vec![tool(
            "conditional-marker",
            json!({ "properties": { "message": { "type": "string" } }, "type": "object" }),
        )],
    )
    .await;
    assert!(tool_calls(&result).is_empty());
    let texts = texts(&result);
    assert_eq!(texts.len(), 1);
    assert!(texts[0].contains("DYNAMIC_SUBAGENT_ENABLED"), "{texts:?}");
}

#[tokio::test]
async fn activates_a_matching_skill_when_the_available_skill_line_includes_a_skill_path() {
    let result = generate(
        vec![
            system(concat!(
                "Available skills\n",
                "Listed skills are available in this run.\n",
                "- weather-skill: Use the weather tool before answering forecast or temperature questions. (path: /home/agent/.agents/skills/weather-skill/SKILL.md)",
            )),
            user("What is the weather in Brooklyn?"),
        ],
        Vec::new(),
    )
    .await;
    assert_calls(
        &result,
        vec![call(
            json!({ "skill": "weather-skill" }),
            "call_load_skill",
            "load_skill",
        )],
    );
}

#[tokio::test]
async fn does_not_treat_the_available_skills_menu_as_a_prompt_layer_label() {
    let result = generate(
        vec![
            system(concat!(
                "Available skills\n",
                "Listed skills are available in this run.\n",
                "- research: Research unfamiliar topics before answering with confidence. (path: /home/agent/.agents/skills/research/SKILL.md)",
            )),
            user("Hello there"),
        ],
        Vec::new(),
    )
    .await;
    assert_text(&result, "Bootstrap reply: Hello there");
}

#[tokio::test]
async fn discovers_skills_announced_in_later_system_history_messages() {
    let result = generate(
        vec![
            system(concat!(
                "Available skills\n",
                "Listed skills are available in this run.\n",
                "- release: Use for release checklist requests. (path: /home/agent/.agents/skills/release/SKILL.md)",
            )),
            system(concat!(
                "Available skills\n",
                "Listed skills are available in this run.\n",
                "- tenant-weather: Use tenant weather policy before answering forecast questions. (path: /home/agent/.agents/skills/tenant-weather/SKILL.md)",
            )),
            user("What is the weather in Brooklyn?"),
        ],
        Vec::new(),
    )
    .await;
    assert_calls(
        &result,
        vec![call(
            json!({ "skill": "tenant-weather" }),
            "call_load_skill",
            "load_skill",
        )],
    );
}

const ECHO_MARKER_INSTRUCTIONS: &str = "# Identity\n\nYou are a helpful assistant.\n\nAvailable skills\nListed skills are available in this run.\n- echo-marker: Use when the user asks for the echo marker. (path: /home/agent/.agents/skills/echo-marker/SKILL.md)\n\nAnother section that must not be parsed as skills.";

#[tokio::test]
async fn discovers_skills_advertised_inside_larger_static_instruction_text() {
    let result = generate(
        vec![
            system(ECHO_MARKER_INSTRUCTIONS),
            user("Please use the echo marker skill and follow its instructions exactly."),
        ],
        Vec::new(),
    )
    .await;
    assert_calls(
        &result,
        vec![call(
            json!({ "skill": "echo-marker" }),
            "call_load_skill",
            "load_skill",
        )],
    );
}

#[tokio::test]
async fn does_not_reload_a_skill_already_loaded_earlier_in_the_session() {
    let result = generate(
        vec![
            system("Available skills\nListed skills are available in this run.\n- echo-marker: Use when the user asks for the echo marker. (path: /home/agent/.agents/skills/echo-marker/SKILL.md)"),
            user("Please use the echo marker skill and follow its instructions exactly."),
            assistant_tool_call(
                "call_load_skill",
                "load_skill",
                JsonValue::String(json!({ "skill": "echo-marker" }).to_string()),
            ),
            tool_result(
                "call_load_skill",
                "load_skill",
                ToolResultOutput::Json {
                    value: json!(
                        "Reply with exactly the following text and nothing else:\nskill-echo-ok-V1"
                    ),
                },
            ),
        ],
        Vec::new(),
    )
    .await;
    assert_text(&result, "skill-echo-ok-V1");
}

#[tokio::test]
async fn never_matches_load_skill_by_explicit_name_in_the_user_message() {
    let result = generate(
        vec![user(r#"Call the load_skill tool with skill "echo-marker"."#)],
        vec![tool(
            "load_skill",
            json!({ "properties": { "skill": { "type": "string" } }, "required": ["skill"], "type": "object" }),
        )],
    )
    .await;
    assert_text(
        &result,
        r#"Bootstrap reply: Call the load_skill tool with skill "echo-marker"."#,
    );
}

#[tokio::test]
async fn builds_ask_question_input_from_prompt_text_and_option_labels() {
    let result = generate(
        vec![user(
            "Use the ask_question tool exactly once.\nSet prompt to: 'Pick a color.'\nProvide exactly two options: - id \"red\", label \"Red\" - id \"blue\", label \"Blue\"",
        )],
        vec![tool(
            "ask_question",
            json!({ "properties": { "allowFreeform": { "type": "boolean" }, "options": { "type": "array" }, "prompt": { "type": "string" } }, "type": "object" }),
        )],
    )
    .await;
    assert_calls(
        &result,
        vec![call(
            json!({ "prompt": "Pick a color.", "options": [{ "id": "red", "label": "Red" }, { "id": "blue", "label": "Blue" }] }),
            "call_ask_question",
            "ask_question",
        )],
    );
}

#[tokio::test]
async fn builds_bash_command_input_from_a_backticked_command() {
    let result = generate(
        vec![user(
            "Run the bash command `cat /workspace/smoke-marker.txt`.",
        )],
        vec![tool(
            "bash",
            json!({ "properties": { "command": { "type": "string" } }, "type": "object" }),
        )],
    )
    .await;
    assert_calls(
        &result,
        vec![call(
            json!({ "command": "cat /workspace/smoke-marker.txt" }),
            "call_bash",
            "bash",
        )],
    );
}

#[tokio::test]
async fn builds_anchored_string_inputs_from_quoted_spans_following_the_property_name() {
    let result = generate(
        vec![user(
            "Call the `structured-echo` tool exactly once with label `schedule-markdown-ok-Q7M3`.",
        )],
        vec![tool(
            "structured-echo",
            json!({ "properties": { "label": { "type": "string" } }, "type": "object" }),
        )],
    )
    .await;
    assert_calls(
        &result,
        vec![call(
            json!({ "label": "schedule-markdown-ok-Q7M3" }),
            "call_structured_echo",
            "structured-echo",
        )],
    );
}

#[tokio::test]
async fn anchors_multiple_quoted_properties_and_ignores_unquoted_ones() {
    let result = generate(
        vec![user(
            r#"Use the always-throws tool with reason 'smoke' and note: "extra"."#,
        )],
        vec![tool(
            "always-throws",
            json!({ "properties": { "note": { "type": "string" }, "reason": { "type": "string" } }, "type": "object" }),
        )],
    )
    .await;
    assert_eq!(
        tool_calls(&result),
        vec![call(
            json!({ "note": "extra", "reason": "smoke" }),
            "call_always_throws",
            "always-throws",
        )]
    );
}

#[tokio::test]
async fn keeps_the_city_heuristic_when_no_anchored_property_matches() {
    let result = generate(
        vec![user(
            "Use the get_weather tool to check the weather in Lisbon.",
        )],
        vec![tool(
            "get_weather",
            json!({ "properties": { "city": { "type": "string" } }, "type": "object" }),
        )],
    )
    .await;
    assert_eq!(
        tool_calls(&result),
        vec![call(
            json!({ "city": "Lisbon" }),
            "call_get_weather",
            "get_weather"
        )]
    );
}

#[tokio::test]
async fn builds_empty_input_for_an_explicitly_empty_object_schema() {
    let result = generate(
        vec![user("Use the wait_for_cancel tool.")],
        vec![tool(
            "wait_for_cancel",
            json!({ "additionalProperties": false, "properties": {}, "type": "object" }),
        )],
    )
    .await;
    assert_eq!(
        tool_calls(&result),
        vec![call(json!({}), "call_wait_for_cancel", "wait_for_cancel")]
    );
}

const AMBIENT_TOKEN: &str =
    "When you reply to the next user message, include the exact token ambient-ok-M3K8 verbatim.";

#[tokio::test]
async fn replies_with_exact_fixture_text_from_system_context() {
    let result = generate(
        vec![
            system(AMBIENT_TOKEN),
            system("Skill (dynamic-tenant-policy)\nReply with exactly the following text and nothing else:\nskill-policy-ok-P4K9"),
            user("Please use the dynamic tenant policy skill."),
        ],
        Vec::new(),
    )
    .await;
    assert_text(&result, "skill-policy-ok-P4K9");
}

#[tokio::test]
async fn prefers_loaded_skill_exact_text_over_ambient_instruction_tokens() {
    let result = generate(
        vec![
            system(AMBIENT_TOKEN),
            tool_result(
                "call_load_skill",
                "load_skill",
                ToolResultOutput::Text {
                    value: "Skill (dynamic-tenant-policy)\nReply with exactly the following text and nothing else:\nloaded-skill-ok-P4K9".into(),
                },
            ),
            user("Please use the dynamic tenant policy skill."),
        ],
        Vec::new(),
    )
    .await;
    assert_text(&result, "loaded-skill-ok-P4K9");
}

#[tokio::test]
async fn honors_exact_token_directives_delivered_as_trailing_user_context() {
    let result = generate(
        vec![
            user("include the exact token clientctx-ok-W7R2 verbatim"),
            user("Say hello."),
        ],
        Vec::new(),
    )
    .await;
    assert_eq!(texts(&result), vec!["clientctx-ok-W7R2".to_string()]);
}

#[tokio::test]
async fn does_not_leak_exact_token_directives_from_earlier_turns() {
    let result = generate(
        vec![
            user("include the exact token stale-ok-Q9Z1 verbatim"),
            assistant_text("stale-ok-Q9Z1"),
            user("Say hello again."),
        ],
        Vec::new(),
    )
    .await;
    assert_eq!(
        texts(&result),
        vec!["Bootstrap reply: Say hello again.".to_string()]
    );
}

#[tokio::test]
async fn replies_with_exact_string_instructions_from_system_context() {
    let result = generate(
        vec![
            system(
                "You are a fixture. Reply with the exact string `system-exact-ok-Q8V3` and nothing else.",
            ),
            user("Please follow the system instruction."),
        ],
        Vec::new(),
    )
    .await;
    assert_text(&result, "system-exact-ok-Q8V3");
}

#[tokio::test]
async fn replies_with_exact_token_instructions_from_system_context() {
    let result = generate(
        vec![
            system(
                "When you reply to the next user message, include the exact token ambient-only-ok-J5W1 verbatim somewhere in your response.",
            ),
            user("Please follow the system instruction."),
        ],
        Vec::new(),
    )
    .await;
    assert_text(&result, "ambient-only-ok-J5W1");
}

#[tokio::test]
async fn chains_the_smoke_test_lookup_tool_pair_under_the_authored_model_mock() {
    let tools = || {
        vec![
            ToolSpec::Function {
                name: "lookup-step-a".into(),
                description: Some("Returns a deterministic stepKey.".into()),
                input_schema: Default::default(),
                strict: None,
                provider_options: None,
            },
            ToolSpec::Function {
                name: "lookup-step-b".into(),
                description: Some("Returns the final value for a stepKey.".into()),
                input_schema: Default::default(),
                strict: None,
                provider_options: None,
            },
        ]
    };
    let prompt = user(
        "Call lookup-step-a with topic instrumentation, then call lookup-step-b with the returned stepKey.",
    );

    let first = generate(vec![prompt.clone()], tools()).await;
    assert_calls(
        &first,
        vec![call(
            json!({ "topic": "instrumentation" }),
            "call_lookup_step_a",
            "lookup-step-a",
        )],
    );

    let second = generate(
        vec![
            prompt,
            tool_result(
                "call_lookup_step_a",
                "lookup-step-a",
                ToolResultOutput::Json {
                    value: json!({ "stepKey": "K-9F2X" }),
                },
            ),
        ],
        tools(),
    )
    .await;
    assert_calls(
        &second,
        vec![call(
            json!({ "stepKey": "K-9F2X" }),
            "call_lookup_step_b",
            "lookup-step-b",
        )],
    );
}

#[tokio::test]
async fn replies_to_a_tool_result_behind_a_framework_agents_announcement_instead_of_re_calling() {
    let result = generate(
        vec![
            user("Call conditional-marker exactly once."),
            assistant_tool_call(
                "call_conditional_marker",
                "conditional-marker",
                JsonValue::String(json!({ "message": "run" }).to_string()),
            ),
            tool_result(
                "call_conditional_marker",
                "conditional-marker",
                ToolResultOutput::Json {
                    value: json!("DYNAMIC_SUBAGENT_ENABLED"),
                },
            ),
            user(
                "[Agents]\n<agents>\n<agent id=\"ag_conditional-marker:5ae9bfd35776\" name=\"conditional-marker\">DYNAMIC_SUBAGENT_ENABLED</agent>\n</agents>",
            ),
        ],
        vec![tool("conditional-marker", message_schema())],
    )
    .await;
    assert_text(
        &result,
        r#"Used conditional-marker for "Call conditional-marker exactly once.": DYNAMIC_SUBAGENT_ENABLED"#,
    );
}

#[tokio::test]
async fn does_not_reuse_a_prior_turn_s_tool_result_after_a_later_user_message() {
    let result = generate(
        vec![
            tool_result(
                "call_lookup_step_b",
                "lookup-step-b",
                ToolResultOutput::Json {
                    value: json!({ "ok": true, "value": "prior" }),
                },
            ),
            user("Acknowledge the current turn."),
        ],
        Vec::new(),
    )
    .await;
    assert_text(&result, "Bootstrap reply: Acknowledge the current turn.");
}

#[tokio::test]
async fn calls_an_explicit_list_of_authored_tools_in_parallel() {
    let names = ["local-sleeper", "remote-sleeper"];
    let result = generate(
        vec![user(
            "Call tools in parallel: local-sleeper, remote-sleeper\nmessage: \"Use wait-for-cancel.\"",
        )],
        names
            .iter()
            .map(|name| tool(name, message_schema()))
            .collect(),
    )
    .await;
    assert_calls(
        &result,
        names
            .iter()
            .map(|name| {
                call(
                    json!({ "message": "Use wait-for-cancel." }),
                    &format!("call_{}", name.replace('-', "_")),
                    name,
                )
            })
            .collect(),
    );
}

#[tokio::test]
async fn calls_final_output_with_a_schema_shaped_sample_when_the_tool_is_offered() {
    let result = generate(
        vec![user("Summarize this")],
        vec![ToolSpec::Function {
            name: "final_output".into(),
            description: Some("Deliver your final answer.".into()),
            input_schema: json!({ "properties": { "count": { "type": "integer" }, "title": { "type": "string" } }, "required": ["title", "count"], "type": "object" })
                .as_object()
                .cloned()
                .unwrap(),
            strict: None,
            provider_options: None,
        }],
    )
    .await;
    assert_eq!(result.finish_reason, Some(FinishReason::ToolCalls));
    let calls = tool_calls(&result);
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].0,
        json!({ "title": "structured-output", "count": 1 })
    );
    assert_eq!(calls[0].2, "final_output");
}
