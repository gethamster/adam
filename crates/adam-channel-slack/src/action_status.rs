//! Typing-indicator labels for requested actions (`public/channels/slack/action-status.ts`).
//!
//! The Slack indicator is plain text (`assistant.threads.setStatus` renders no markdown), so the
//! label is the action's name plus its most telling argument — `grep useEve` or
//! `read_file agent/agent.ts` instead of `Running grep...`.

use adam_protocol::JsonObject;
use adam_protocol::action_types::RuntimeActionRequest;

/// Argument keys worth surfacing, most telling first, per tool (`SALIENT_KEYS`).
const SALIENT_KEYS: &[(&str, &[&str])] = &[
    ("bash", &["command"]),
    ("glob", &["pattern"]),
    ("grep", &["pattern", "path"]),
    ("load_skill", &["skill"]),
    ("read_file", &["filePath"]),
    ("web_fetch", &["url"]),
    ("web_search", &["query"]),
    ("write_file", &["filePath"]),
];

/// Fallback keys probed on tools without a [`SALIENT_KEYS`] entry.
const GENERIC_KEYS: &[&str] = &[
    "filePath",
    "path",
    "pattern",
    "command",
    "query",
    "name",
    "repo",
    "url",
    "issueNumber",
    "number",
];

const MAX_ARG_CHARS: usize = 40;

fn salient_keys_for(tool_name: &str) -> &'static [&'static str] {
    SALIENT_KEYS
        .iter()
        .find(|(name, _)| *name == tool_name)
        .map_or(GENERIC_KEYS, |(_, keys)| keys)
}

fn salient_arg(tool_name: &str, input: &JsonObject) -> Option<String> {
    for key in salient_keys_for(tool_name) {
        match input.get(*key) {
            Some(serde_json::Value::String(text)) if !text.trim().is_empty() => {
                return Some(text.clone());
            }
            Some(serde_json::Value::Number(number)) => return Some(number.to_string()),
            _ => {}
        }
    }
    None
}

/// `value.slice(0, length)` counted in UTF-16 code units. Mirrors the private helper in
/// `crate::limits`, duplicated here (rather than made crate-public) since this is its only other
/// call site.
fn js_slice(value: &str, length: usize) -> &str {
    let mut units = 0usize;
    for (index, ch) in value.char_indices() {
        let next = units + ch.len_utf16();
        if next > length {
            return &value[..index];
        }
        units = next;
    }
    value
}

/// Keep the tail of a path: `agent/lib/triage/cards.ts` -> `triage/cards.ts` (`shortenArg`).
fn shorten_arg(text: &str) -> String {
    let one_line = text.split('\n').next().unwrap_or("").trim();
    if crate::limits::js_length(one_line) <= MAX_ARG_CHARS {
        return one_line.to_string();
    }
    if one_line.contains('/') && !one_line.contains(' ') {
        let segments: Vec<&str> = one_line.split('/').filter(|s| !s.is_empty()).collect();
        let tail_start = segments.len().saturating_sub(2);
        let tail = segments[tail_start..].join("/");
        if crate::limits::js_length(&tail) <= MAX_ARG_CHARS {
            return tail;
        }
    }
    let truncated = js_slice(one_line, MAX_ARG_CHARS.saturating_sub(3));
    format!("{}...", truncated.trim_end())
}

fn tool_call_label(tool_name: &str, input: &JsonObject) -> String {
    match salient_arg(tool_name, input) {
        None => tool_name.to_string(),
        Some(arg) => format!("{tool_name} {}", shorten_arg(&arg)),
    }
}

/// One action's typing-indicator label: `grep useEveAgent` for tool calls, the subagent or
/// remote-agent name for dispatched calls, and `load_skill <name>` for skill loads
/// (`describeActionRequest`).
pub fn describe_action_request(action: &RuntimeActionRequest) -> String {
    match action {
        RuntimeActionRequest::LoadSkill { input, .. } => tool_call_label("load_skill", input),
        RuntimeActionRequest::RemoteAgentCall {
            remote_agent_name, ..
        } => remote_agent_name.clone(),
        RuntimeActionRequest::SubagentCall { subagent_name, .. } => subagent_name.clone(),
        RuntimeActionRequest::ToolCall {
            tool_name, input, ..
        }
        | RuntimeActionRequest::WorkflowToolCall {
            tool_name, input, ..
        } => tool_call_label(tool_name, input),
    }
}

/// Typing-indicator text for one requested batch: the first action's
/// [`describe_action_request`] label, plus `+N more` when the model requested several actions at
/// once (`describeActionRequests`).
pub fn describe_action_requests(actions: &[RuntimeActionRequest]) -> String {
    match actions.first() {
        None => "Working...".to_string(),
        Some(first) => {
            let label = describe_action_request(first);
            if actions.len() == 1 {
                label
            } else {
                format!("{label} +{} more", actions.len() - 1)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn tool_call(tool_name: &str, input: serde_json::Value) -> RuntimeActionRequest {
        RuntimeActionRequest::ToolCall {
            parent_call_id: None,
            call_id: "c1".to_string(),
            input: input.as_object().expect("object").clone(),
            tool_name: tool_name.to_string(),
        }
    }

    mod describe_action_request_tests {
        use super::*;
        use pretty_assertions::assert_eq;

        #[test]
        fn labels_tool_calls_with_the_tool_name_plus_the_salient_argument() {
            assert_eq!(
                describe_action_request(&tool_call(
                    "grep",
                    json!({"path": "packages", "pattern": "useEveAgent"})
                )),
                "grep useEveAgent"
            );
            assert_eq!(
                describe_action_request(&tool_call(
                    "read_file",
                    json!({"filePath": "agent/agent.ts"})
                )),
                "read_file agent/agent.ts"
            );
            assert_eq!(
                describe_action_request(&tool_call(
                    "bash",
                    json!({"command": "pnpm test\npnpm lint"})
                )),
                "bash pnpm test"
            );
        }

        #[test]
        fn keeps_the_tail_of_long_paths_and_clips_long_commands() {
            assert_eq!(
                describe_action_request(&tool_call(
                    "read_file",
                    json!({
                        "filePath": "/workspace/eve/packages/eve/src/runtime/actions/executor-registry.ts",
                    })
                )),
                "read_file actions/executor-registry.ts"
            );

            let clipped =
                describe_action_request(&tool_call("bash", json!({"command": "x".repeat(120)})));
            assert!(clipped.len() <= "bash ".len() + 40);
            assert!(clipped.ends_with("..."));
        }

        #[test]
        fn probes_generic_keys_for_tools_without_a_salient_key_entry() {
            assert_eq!(
                describe_action_request(&tool_call("close_issue", json!({"issueNumber": 42}))),
                "close_issue 42"
            );
        }

        #[test]
        fn falls_back_to_the_bare_tool_name_without_a_telling_argument() {
            assert_eq!(
                describe_action_request(&tool_call("list_new_issues", json!({}))),
                "list_new_issues"
            );
        }

        #[test]
        fn labels_dispatched_calls_with_the_target_name_and_skill_loads_with_the_skill() {
            assert_eq!(
                describe_action_request(&RuntimeActionRequest::SubagentCall {
                    call_id: "c1".to_string(),
                    description: "Reason about the issue".to_string(),
                    input: JsonObject::new(),
                    name: "reasoner".to_string(),
                    node_id: "n1".to_string(),
                    subagent_name: "reasoner".to_string(),
                }),
                "reasoner"
            );
            assert_eq!(
                describe_action_request(&RuntimeActionRequest::RemoteAgentCall {
                    call_id: "c1".to_string(),
                    description: "Triage remotely".to_string(),
                    input: JsonObject::new(),
                    name: "triage".to_string(),
                    node_id: "n1".to_string(),
                    remote_agent_name: "triage".to_string(),
                }),
                "triage"
            );
            assert_eq!(
                describe_action_request(&RuntimeActionRequest::LoadSkill {
                    call_id: "c1".to_string(),
                    input: json!({"skill": "arena"}).as_object().unwrap().clone(),
                }),
                "load_skill arena"
            );
            assert_eq!(
                describe_action_request(&RuntimeActionRequest::WorkflowToolCall {
                    call_id: "c1".to_string(),
                    input: json!({"path": "agent/agent.ts"})
                        .as_object()
                        .unwrap()
                        .clone(),
                    tool_name: "publish".to_string(),
                    workflow_id: "publish-workflow".to_string(),
                }),
                "publish agent/agent.ts"
            );
        }
    }

    mod describe_action_requests_tests {
        use super::*;
        use pretty_assertions::assert_eq;

        #[test]
        fn shows_the_first_label_and_a_count_for_the_rest_of_the_batch() {
            let actions = vec![
                tool_call("grep", json!({"pattern": "digest"})),
                tool_call("read_file", json!({"filePath": "a.ts"})),
                tool_call("read_file", json!({"filePath": "b.ts"})),
            ];
            assert_eq!(describe_action_requests(&actions), "grep digest +2 more");
        }

        #[test]
        fn returns_a_generic_label_for_an_empty_batch() {
            assert_eq!(describe_action_requests(&[]), "Working...");
        }
    }
}
