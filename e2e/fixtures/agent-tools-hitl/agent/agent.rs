// HITL (human-in-the-loop) fixture: tool approval flows, `input.requested`/`approval.candidate`/
// `approval.settled` events, and interactive OAuth. eve's `agent.ts` scripts a *programmatic* JS
// mock responder (`e2eAgentConfig({ mock: respond })`) that branches on the literal directive
// text of each eval's `t.send(...)` message. adam's shipped `mock.json` catalog (`ADAM_MOCK_SCRIPT`
// / `adam::models::mock`) only replays a fixed reply *by position*, which cannot express that
// branching (every eval starts a fresh session at reply index 0, so different evals would collide
// on the same first reply). Instead this agent registers its own content-aware `MockModel`
// responder directly with the process-local mock registry (`adam::model::resolve`), the exact
// mechanism `adam::models::mock`/`adam_build`'s catalog loader itself is built on — see
// `crates/adam-model/src/mock.rs`. Registration happens once, as a side effect of the agent's
// dynamic model resolver (guaranteed to run before the first model call of every session), so no
// framework crate needed touching and no extra process-start hook was required.
use std::sync::Once;

use adam::model::mock::{MockModelRequest, MockModelResponse, MockModelToolCall};
use adam::model::resolve::register_mock_model;
use adam::DynamicResolveContext;
use regex::Regex;

const MODEL_NAME: &str = "agent-tools-hitl";

static REGISTER: Once = Once::new();

fn ensure_mock_registered() {
    REGISTER.call_once(|| {
        register_mock_model(
            MODEL_NAME,
            adam::model::mock::MockModel::respond(mock_respond).with_model_id(MODEL_NAME),
        );
    });
}

adam::agent! {
    description: "Approval/HITL smoke fixture: authored and dynamic tools behind every approval shape (always/once/response-policy/OAuth/scoped), plus ask_question.",
    model: adam::dynamic!(model {
        "session.started": |_event, _ctx: DynamicResolveContext| async move {
            ensure_mock_registered();
            Ok::<_, anyhow::Error>(e2e_config::e2e_model_selection(MODEL_NAME))
        },
    }),
    // A mock instance is not in the gateway catalog; `e2e_model_selection` returns its context
    // window from the resolver selection (a dynamic model rejects a sibling
    // `model_context_window_tokens`, as eve's normalizer does).
    reasoning: "high",
    limits: { session_timeout_ms: 3_600_000 },
}

// ---------------------------------------------------------------------------------------------
// Mock responder
// ---------------------------------------------------------------------------------------------

/// How many model calls this turn has already produced a tool call for, and it came back: the
/// number of `role == "tool"` messages after the last `role == "user"` message in the ordered
/// transcript. Mirrors eve's `roles.lastIndexOf("tool") < roles.lastIndexOf("user")` check,
/// generalized to count instead of a single boolean so a turn that calls the same tool twice
/// (`guarded-slow-echo`) can tell how far along it is.
fn results_after_last_user(request: &MockModelRequest) -> usize {
    let last_user = request.messages.iter().rposition(|m| m.role == "user");
    match last_user {
        Some(index) => request.messages[index + 1..]
            .iter()
            // A tool-approval response rides in its own `tool` message with no result text;
            // only messages carrying a tool result count as a completed call.
            .filter(|m| m.role == "tool" && !m.text.is_empty())
            .count(),
        None => 0,
    }
}

/// One `Call the \`X\` tool ... (marker|note|scope) "value"` directive, extracted in order.
struct ToolDirective {
    tool: String,
    field: String,
    value: String,
}

fn tool_name_regex() -> &'static Regex {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)\bthe\s+`?([a-z][a-z0-9_-]*)`?\s+tool\b").expect("valid regex")
    })
}

fn field_value_regex() -> &'static Regex {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?i)\b(marker|note|scope)\s+"([^"]+)""#).expect("valid regex")
    })
}

fn reply_directive_regex() -> &'static Regex {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)reply with exactly ([A-Za-z0-9-]+)").expect("valid regex")
    })
}

/// Extracts every `(field, "value")` directive in `message` and pairs it with the single tool
/// name the message names. A message can repeat the field more than once (`guarded-slow-echo`'s
/// "alpha" then "beta"), which drives a second call of the same tool once the first result comes
/// back.
fn extract_tool_directives(message: &str) -> Vec<ToolDirective> {
    let Some(tool) = tool_name_regex().captures(message).map(|c| c[1].to_string()) else {
        return Vec::new();
    };
    field_value_regex()
        .captures_iter(message)
        .map(|c| ToolDirective {
            tool: tool.clone(),
            field: c[1].to_ascii_lowercase(),
            value: c[2].to_string(),
        })
        .collect()
}

/// One selectable option parsed from an `ask_question` directive (`- id "X", label "Y"`).
struct AskOption {
    id: String,
    label: String,
}

fn ask_question_options(message: &str) -> Vec<AskOption> {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r#"(?i)id\s+"([^"]+)",\s*label\s+"([^"]+)""#).expect("valid regex")
    });
    re.captures_iter(message)
        .map(|c| AskOption {
            id: c[1].to_string(),
            label: c[2].to_string(),
        })
        .collect()
}

fn ask_question_prompt(message: &str) -> Option<String> {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"(?i)set prompt to:\s*'([^']+)'").expect("valid regex"));
    re.captures(message).map(|c| c[1].to_string())
}

fn ask_question_allow_freeform(message: &str) -> Option<bool> {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let re = RE
        .get_or_init(|| Regex::new(r"(?i)set allowFreeform to (true|false)").expect("valid regex"));
    re.captures(message)
        .map(|c| c[1].eq_ignore_ascii_case("true"))
}

fn is_ask_question_directive(message: &str) -> bool {
    message.to_ascii_lowercase().contains("`ask_question` tool")
}

/// Builds the ask_question tool call, or (once answered) a text reply that names the chosen
/// option by label, mirroring what a real model naturally does when told to "confirm the color
/// I chose by name" / "treat a late answer as stale".
fn ask_question_response(
    message: &str,
    request: &MockModelRequest,
) -> Option<MockModelResponse> {
    if !is_ask_question_directive(message) {
        return None;
    }
    let already_answered = results_after_last_user(request) >= 1;
    if !already_answered {
        let prompt = ask_question_prompt(message).unwrap_or_default();
        let options = ask_question_options(message);
        let mut input = adam::serde_json::json!({ "prompt": prompt });
        if !options.is_empty() {
            input["options"] = adam::serde_json::json!(
                options
                    .iter()
                    .map(|o| adam::serde_json::json!({ "id": o.id, "label": o.label }))
                    .collect::<Vec<_>>()
            );
        }
        if let Some(allow_freeform) = ask_question_allow_freeform(message) {
            input["allowFreeform"] = adam::serde_json::json!(allow_freeform);
        }
        return Some(MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall {
                name: "ask_question".to_string(),
                input: Some(input),
                id: None,
            }],
            usage: None,
        });
    }

    // Answered: report the chosen option by label, resolving it against the SAME directive
    // (last_user_message is unchanged across the park/resolve round trip).
    let answer = request
        .tool_results
        .iter()
        .rev()
        .find(|result| result.name == "ask_question")
        .map(|result| result.output.clone());
    let option_id = answer
        .as_ref()
        .and_then(|value| value.get("optionId"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let free_text = answer
        .as_ref()
        .and_then(|value| value.get("text"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let options = ask_question_options(message);
    let label = option_id
        .as_ref()
        .and_then(|id| options.iter().find(|o| &o.id == id))
        .map(|o| o.label.clone())
        .or(free_text)
        .or(option_id)
        .unwrap_or_else(|| "your answer".to_string());
    Some(MockModelResponse::from(format!("You chose {label}.")))
}

fn mock_respond(request: MockModelRequest) -> MockModelResponse {
    let message = request.last_user_message.clone().unwrap_or_default();

    if let Some(response) = ask_question_response(&message, &request) {
        return response;
    }

    let directives = extract_tool_directives(&message);
    if !directives.is_empty() {
        let done = results_after_last_user(&request);
        if done < directives.len() {
            let directive = &directives[done];
            let mut input = adam::serde_json::Map::new();
            input.insert(
                directive.field.clone(),
                adam::serde_json::Value::String(directive.value.clone()),
            );
            return MockModelResponse {
                text: None,
                tool_calls: vec![MockModelToolCall {
                    name: directive.tool.clone(),
                    input: Some(adam::JsonValue::Object(input)),
                    id: None,
                }],
                usage: None,
            };
        }
        // Every directed call in this message already has a result; fall through to a final
        // reply below (a "reply with exactly ..." directive, if any, or a generic echo), unless
        // the last one was denied, in which case acknowledge the denial deterministically (a
        // substitute for eve's `t.judge(...)`, which has no mock-backed equivalent here).
        if let Some(directive) = directives.last()
            && request
                .tool_results
                .iter()
                .rev()
                .find(|result| result.name == directive.tool)
                .is_some_and(|result| result.is_error)
        {
            return MockModelResponse::from(format!(
                "The {} call was denied and did not run.",
                directive.tool
            ));
        }
    }

    if let Some(captures) = reply_directive_regex().captures(&message) {
        return MockModelResponse::from(captures[1].to_string());
    }

    MockModelResponse::from(format!("Mock reply: {message}"))
}
