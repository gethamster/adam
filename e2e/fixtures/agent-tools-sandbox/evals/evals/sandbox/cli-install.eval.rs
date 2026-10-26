use adam_evals::EvalAssertions;
use adam_evals::ToolCallMatchOptions;
use adam_evals::assertions::{AssertionSubject, RunAssertion, run};
use adam_protocol::action_types::RuntimeActionRequest;
use adam_protocol::message::StreamEventBody;
use adam_protocol::{JsonObject, JsonValue};
use regex::Regex;

/// Mirrors `agent/sandbox/sandbox.rs`: the CLI `bootstrap` installs onto PATH and the token it
/// prints.
const SANDBOX_CLI_NAME: &str = "eve-greet";
const SANDBOX_CLI_TOKEN: &str = "eve-greet-cli-ok-R7M";

/// `bootstrap` installed a custom Python CLI onto the PATH. Invoking it by name (no path)
/// through the `bash` tool proves the bootstrap-provisioned tooling is both on the PATH and
/// executable in later sessions, and that the base image's Python runtime ran the
/// bootstrap-authored script.
#[adam::eval(description: "Sandbox: a custom CLI installed in bootstrap is on the PATH for later sessions.")]
async fn cli_install(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    // The PATH-installed CLI is a container-image premise (eve runs this fixture on its docker /
    // Vercel base image). This fixture's `evals/src/main.rs` spawns the server on the docker
    // backend by default; a run that names another backend through `ADAM_SANDBOX` cannot install
    // onto PATH, so skip rather than fail there.
    #[allow(clippy::disallowed_methods)] // eval-runner configuration, not a workflow body
    let backend = std::env::var("ADAM_SANDBOX").unwrap_or_else(|_| "docker".to_string());
    if backend != "docker" {
        return Err(t.skip(&format!(
            "requires the docker sandbox backend (ADAM_SANDBOX={backend}): the CLI installed by \
             bootstrap lives on the container image's PATH, which no other backend provides."
        )));
    }
    let turn = t
        .send_text(&format!(
            "Run the bash command `{SANDBOX_CLI_NAME} sandbox` and reply with its output verbatim."
        ))
        .await?;
    turn.expect_ok()?;
    t.succeeded();
    let matcher = run::called_tool(
        "bash",
        ToolCallMatchOptions {
            output: Some(
                Regex::new(&format!("{SANDBOX_CLI_TOKEN}:sandbox"))
                    .expect("valid regex")
                    .into(),
            ),
            ..Default::default()
        },
    );
    turn.assertion_recorder()
        .record(with_cli_diagnostics(matcher));
    turn.message_includes(format!("{SANDBOX_CLI_TOKEN}:sandbox"));
    Ok(())
}

const CLI_COMMAND: &str = "eve-greet sandbox";
const MAX_DIAGNOSTIC_CALLS: usize = 4;
const MAX_TEXT_BYTES: usize = 1024;
const MAX_CALL_ID_BYTES: usize = 128;

// Keep the original matcher and verdict. Its failed summary prints only tool inputs, so retain
// selected result evidence in the existing assertion metadata/JSON report, without extra calls.
fn with_cli_diagnostics(matcher: RunAssertion) -> RunAssertion {
    RunAssertion::new(matcher.name.clone(), move |subject| {
        let evaluation = (matcher.evaluate)(subject);
        if evaluation.score >= 1.0 {
            return evaluation;
        }
        let metadata = evaluation
            .metadata
            .clone()
            .unwrap_or_default()
            .into_iter()
            .chain([("cliInstallDiagnostic".to_string(), cli_diagnostic(subject))])
            .collect();
        adam_evals::AssertionEvaluation {
            metadata: Some(metadata),
            ..evaluation
        }
    })
}

fn is_cli_call(name: &str, input: &JsonObject) -> bool {
    name == "bash"
        && input.len() == 1
        && input.get("command").and_then(JsonValue::as_str) == Some(CLI_COMMAND)
}

fn bounded_text(text: &str, limit: usize) -> JsonValue {
    let end = (0..=text.len().min(limit))
        .rev()
        .find(|end| text.is_char_boundary(*end))
        .unwrap_or_default();
    serde_json::json!({
        "text": &text[..end],
        "originalBytes": text.len(),
        "diagnosticTruncated": end != text.len(),
    })
}

fn value_shape(value: Option<&JsonValue>) -> &'static str {
    match value {
        None => "absent",
        Some(JsonValue::Null) => "null",
        Some(JsonValue::Bool(_)) => "boolean",
        Some(JsonValue::Number(_)) => "number",
        Some(JsonValue::String(_)) => "string",
        Some(JsonValue::Array(_)) => "array",
        Some(JsonValue::Object(_)) => "object",
    }
}

fn result_diagnostic(output: Option<&JsonValue>) -> JsonValue {
    let field = |key: &str| output.and_then(|value| value.as_object()?.get(key));
    let text = |key: &str| match field(key).and_then(JsonValue::as_str) {
        Some(text) => bounded_text(text, MAX_TEXT_BYTES),
        None => serde_json::json!({ "shape": value_shape(field(key)) }),
    };
    serde_json::json!({
        "shape": value_shape(output),
        "exitCode": field("exitCode").and_then(JsonValue::as_i64),
        "exitCodeShape": value_shape(field("exitCode")),
        "stdout": text("stdout"),
        "stderr": text("stderr"),
        "truncated": field("truncated").and_then(JsonValue::as_bool),
        "truncatedShape": value_shape(field("truncated")),
    })
}

fn cli_diagnostic(subject: &AssertionSubject) -> JsonValue {
    let calls: Vec<_> = subject
        .derived
        .tool_calls
        .iter()
        .filter(|call| is_cli_call(&call.name, &call.input))
        .collect();
    // Request IDs are reported separately: derived calls do not carry IDs, so ordinal pairing
    // would invent a correlation when the stream contains duplicates or unresolved actions.
    let request_ids: Vec<_> = subject
        .events
        .iter()
        .filter_map(|event| match &event.body {
            StreamEventBody::ActionsRequested(data) => Some(&data.actions),
            _ => None,
        })
        .flatten()
        .filter_map(cli_request_id)
        .take(MAX_DIAGNOSTIC_CALLS)
        .collect();
    serde_json::json!({
        "matchingCallCount": calls.len(),
        "omittedCallCount": calls.len().saturating_sub(MAX_DIAGNOSTIC_CALLS),
        "requestCallIds": request_ids,
        "calls": calls.into_iter().take(MAX_DIAGNOSTIC_CALLS).map(|call| {
            serde_json::json!({
                "status": call.status.as_str(),
                "result": result_diagnostic(call.output.as_ref()),
            })
        }).collect::<Vec<_>>(),
    })
}

fn cli_request_id(action: &RuntimeActionRequest) -> Option<JsonValue> {
    let selected = match action {
        RuntimeActionRequest::ToolCall {
            tool_name,
            input,
            parent_call_id: None,
            ..
        }
        | RuntimeActionRequest::WorkflowToolCall {
            tool_name, input, ..
        } => is_cli_call(tool_name, input),
        _ => false,
    };
    selected.then(|| bounded_text(action.call_id(), MAX_CALL_ID_BYTES))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_evals::{ActionStatus, DerivedFacts, EvalOutcome, ToolCall};

    fn subject_for(calls: Vec<ToolCall>) -> AssertionSubject {
        AssertionSubject {
            derived: DerivedFacts {
                tool_calls: calls,
                ..Default::default()
            },
            events: Vec::new(),
            output: JsonValue::Null,
            status: EvalOutcome::Waiting,
        }
    }

    fn call(command: &str, status: ActionStatus, output: Option<JsonValue>) -> ToolCall {
        ToolCall {
            name: "bash".to_string(),
            input: serde_json::json!({ "command": command })
                .as_object()
                .unwrap()
                .clone(),
            output,
            status,
            turn_index: 0,
            session_id: None,
        }
    }

    fn matcher() -> RunAssertion {
        run::called_tool(
            "bash",
            ToolCallMatchOptions {
                output: Some(Regex::new("eve-greet-cli-ok-R7M:sandbox").unwrap().into()),
                ..Default::default()
            },
        )
    }

    #[test]
    fn cli_diagnostic_retains_failed_matcher_verdict_and_only_selected_result_fields() {
        let subject = subject_for(vec![
            call(
                "other command",
                ActionStatus::Completed,
                Some(serde_json::json!({ "secret": "omit-me" })),
            ),
            call(
                CLI_COMMAND,
                ActionStatus::Completed,
                Some(serde_json::json!({
                    "exitCode": 127, "stdout": "", "stderr": "eve-greet: command not found",
                    "truncated": false, "secret": "omit-me",
                })),
            ),
        ]);
        let original = (matcher().evaluate)(&subject);
        let actual = (with_cli_diagnostics(matcher()).evaluate)(&subject);
        assert_eq!(actual.score, original.score);
        assert_eq!(actual.message, original.message);
        assert_eq!(actual.score, 0.0);
        let diagnostic = &actual.metadata.unwrap()["cliInstallDiagnostic"];
        assert_eq!(diagnostic["matchingCallCount"], 1);
        assert_eq!(diagnostic["calls"][0]["status"], "completed");
        assert_eq!(diagnostic["calls"][0]["result"]["exitCode"], 127);
        assert_eq!(
            diagnostic["calls"][0]["result"]["stderr"]["text"],
            "eve-greet: command not found"
        );
        assert!(!diagnostic.to_string().contains("omit-me"));
    }

    #[test]
    fn cli_diagnostic_bounds_calls_utf8_and_unknown_or_absent_result_shapes() {
        let long = "é".repeat(MAX_TEXT_BYTES);
        let calls = (0..MAX_DIAGNOSTIC_CALLS + 2).map(|_| call(CLI_COMMAND, ActionStatus::Failed,
            Some(serde_json::json!({ "stdout": long, "stderr": "x".repeat(MAX_TEXT_BYTES + 1),
                "exitCode": "not-an-integer", "truncated": null })))).collect();
        let diagnostic = cli_diagnostic(&subject_for(calls));
        assert_eq!(
            diagnostic["calls"].as_array().unwrap().len(),
            MAX_DIAGNOSTIC_CALLS
        );
        assert_eq!(diagnostic["omittedCallCount"], 2);
        let result = &diagnostic["calls"][0]["result"];
        assert_eq!(
            result["stdout"]["text"].as_str().unwrap().len(),
            MAX_TEXT_BYTES
        );
        assert_eq!(result["stdout"]["diagnosticTruncated"], true);
        assert_eq!(result["stderr"]["diagnosticTruncated"], true);
        assert_eq!(result["exitCode"], JsonValue::Null);
        assert_eq!(result["exitCodeShape"], "string");
        assert_eq!(result_diagnostic(None)["shape"], "absent");
        assert_eq!(result_diagnostic(Some(&JsonValue::Null))["shape"], "null");
        assert_eq!(
            result_diagnostic(Some(&JsonValue::String("do not dump".into())))["shape"],
            "string"
        );
        assert!(
            !result_diagnostic(Some(&JsonValue::String("do not dump".into())))
                .to_string()
                .contains("do not dump")
        );
        assert!(diagnostic.to_string().len() < 16 * 1024);
    }

    #[test]
    fn cli_diagnostic_omits_nonmatching_calls_and_leaves_pass_metadata_unchanged() {
        let absent = cli_diagnostic(&subject_for(vec![call(
            "eve-greet other",
            ActionStatus::Pending,
            None,
        )]));
        assert_eq!(absent["matchingCallCount"], 0);
        assert_eq!(absent["calls"], serde_json::json!([]));
        let subject = subject_for(vec![call(
            CLI_COMMAND,
            ActionStatus::Completed,
            Some(serde_json::json!({
                "exitCode": 0, "stdout": "eve-greet-cli-ok-R7M:sandbox\n", "stderr": "", "truncated": false,
            })),
        )]);
        let original = (matcher().evaluate)(&subject);
        let actual = (with_cli_diagnostics(matcher()).evaluate)(&subject);
        assert_eq!(actual, original);
        assert_eq!(actual.score, 1.0);
        let pending = subject_for(vec![call(CLI_COMMAND, ActionStatus::Pending, None)]);
        let original = (matcher().evaluate)(&pending);
        let actual = (with_cli_diagnostics(matcher()).evaluate)(&pending);
        assert_eq!(actual.score, original.score);
        assert_eq!(actual.message, original.message);
        assert_eq!(actual.score, 0.0);
        let metadata = actual.metadata.unwrap();
        assert_eq!(
            metadata["cliInstallDiagnostic"]["calls"][0]["status"],
            "pending"
        );
        assert_eq!(
            metadata["cliInstallDiagnostic"]["calls"][0]["result"]["shape"],
            "absent"
        );
    }

    #[test]
    fn cli_diagnostic_selects_only_root_cli_request_ids_and_bounds_them() {
        let input = serde_json::json!({ "command": CLI_COMMAND })
            .as_object()
            .unwrap()
            .clone();
        let selected = RuntimeActionRequest::ToolCall {
            call_id: "é".repeat(MAX_CALL_ID_BYTES),
            parent_call_id: None,
            input: input.clone(),
            tool_name: "bash".into(),
        };
        let id = cli_request_id(&selected).unwrap();
        assert_eq!(id["text"].as_str().unwrap().len(), MAX_CALL_ID_BYTES);
        assert_eq!(id["diagnosticTruncated"], true);
        let nested = RuntimeActionRequest::ToolCall {
            call_id: "must-not-appear".into(),
            parent_call_id: Some("parent".into()),
            input: input.clone(),
            tool_name: "bash".into(),
        };
        assert_eq!(cli_request_id(&nested), None);
        let other = RuntimeActionRequest::ToolCall {
            call_id: "must-not-appear".into(),
            parent_call_id: None,
            input: input.clone(),
            tool_name: "different_tool".into(),
        };
        assert_eq!(cli_request_id(&other), None);
        let workflow = RuntimeActionRequest::WorkflowToolCall {
            call_id: "workflow-cli-call".into(),
            input,
            tool_name: "bash".into(),
            workflow_id: "not-exported".into(),
        };
        assert_eq!(
            cli_request_id(&workflow).unwrap()["text"],
            "workflow-cli-call"
        );
        assert_eq!(bounded_text("é", 1)["text"], "");
    }
}
