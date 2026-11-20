//! Delegated child invocation shapes and prompt formatting (`subagents/invocation.ts`).

use adam_protocol::{ChannelAudience, JsonObject, JsonValue, SessionParent, SessionTraceContext};

/// Lineage and trace material a dispatching parent hands to one child run.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SubagentParentContext {
    pub conversation_id: Option<String>,
    pub lineage: Option<SessionParent>,
    pub continuation_token: Option<String>,
    pub trace_context: Option<SessionTraceContext>,
    pub origin_audience: Option<ChannelAudience>,
}

/// Normalizes the `outputSchema` a model passed on a subagent tool call.
///
/// Models routinely send an empty `{}` despite the tool schema saying to omit it; an empty JSON
/// Schema constrains nothing, but honoring it flips the child into structured-output mode and
/// discards its text reply. Only a non-empty object counts as a requested schema — local and
/// remote dispatch share this rule.
pub fn normalize_requested_output_schema(output_schema: Option<&JsonValue>) -> Option<JsonObject> {
    match output_schema {
        Some(JsonValue::Object(object)) if !object.is_empty() => Some(object.clone()),
        _ => None,
    }
}

/// Which delegation family a formatted invocation came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubagentInputFormatKind {
    /// The root agent delegating to itself; no description line.
    Runtime,
    Local,
    Remote,
}

/// Formats the stable delegated input handed to one child agent invocation.
///
/// The returned value is the narrowed `FormattedSubagentInvocation`: a delegated child run always
/// receives a synthesized text-only prompt.
pub fn format_subagent_input(
    kind: SubagentInputFormatKind,
    name: &str,
    description: Option<&str>,
    message: &str,
) -> String {
    let description_lines: Vec<String> = match kind {
        SubagentInputFormatKind::Runtime => Vec::new(),
        SubagentInputFormatKind::Local | SubagentInputFormatKind::Remote => {
            format_description_lines(description.unwrap_or(""))
        }
    };
    format_subagent_prompt(&description_lines, message, name)
}

fn format_subagent_prompt(description_lines: &[String], message: &str, name: &str) -> String {
    let mut lines: Vec<String> = vec![format!("You are the subagent \"{name}\".")];
    lines.extend(description_lines.iter().cloned());
    lines.push(String::new());
    lines.push(
        "The caller delegated the following task to you. Complete it and return the result \
         directly. The caller may send follow-up messages after you answer."
            .to_string(),
    );
    lines.push(String::new());
    lines.push("Caller message:".to_string());
    lines.push(message.to_string());
    lines.join("\n")
}

fn format_description_lines(description: &str) -> Vec<String> {
    if description.trim().is_empty() {
        Vec::new()
    } else {
        vec![format!("Description: {description}")]
    }
}

#[cfg(test)]
mod tests {
    //! Port of `subagents/invocation.test.ts`.

    use super::*;
    use serde_json::json;

    #[test]
    fn passes_a_non_empty_object_schema_through() {
        let schema = json!({"properties": {"answer": {"type": "string"}}, "type": "object"});
        assert_eq!(
            normalize_requested_output_schema(Some(&schema)),
            Some(schema.as_object().cloned().expect("object"))
        );
    }

    /// eve: `it.each(...)("normalizes %s to undefined")` (an empty object, a string, a number,
    /// null, an array).
    #[test]
    fn normalizes_non_object_and_empty_schemas_to_none() {
        for value in [
            json!({}),
            json!("object"),
            json!(7),
            JsonValue::Null,
            json!([{"type": "object"}]),
        ] {
            assert_eq!(normalize_requested_output_schema(Some(&value)), None);
        }
    }

    /// eve: "normalizes an absent value to undefined".
    #[test]
    fn normalizes_an_absent_value_to_none() {
        assert_eq!(normalize_requested_output_schema(None), None);
    }

    #[test]
    fn a_runtime_invocation_has_no_description_line() {
        assert_eq!(
            format_subagent_input(
                SubagentInputFormatKind::Runtime,
                "agent",
                Some("ignored"),
                "do it"
            ),
            "You are the subagent \"agent\".\n\nThe caller delegated the following task to you. \
             Complete it and return the result directly. The caller may send follow-up messages \
             after you answer.\n\nCaller message:\ndo it"
        );
    }

    #[test]
    fn a_local_invocation_carries_its_description() {
        assert_eq!(
            format_subagent_input(
                SubagentInputFormatKind::Local,
                "writer",
                Some(" drafts "),
                "go"
            ),
            "You are the subagent \"writer\".\nDescription:  drafts \n\nThe caller delegated the \
             following task to you. Complete it and return the result directly. The caller may \
             send follow-up messages after you answer.\n\nCaller message:\ngo"
        );
        assert_eq!(
            format_subagent_input(SubagentInputFormatKind::Remote, "writer", Some("  "), "go"),
            format_subagent_input(SubagentInputFormatKind::Runtime, "writer", None, "go")
        );
    }
}

/// Uses the active native turn or the admitted workflow owner's original native step.
pub(crate) fn native_parent_position(
    session: &adam_harness::types::HarnessSession,
    owner_id: Option<&str>,
    turn_id: &str,
    sequence: u64,
) -> Option<adam_protocol::RequestCoordinates> {
    if turn_id.is_empty() {
        return None;
    }
    let emission = adam_context::emission_state::get_harness_emission_state(session.state.as_ref());
    if emission.turn_id == turn_id && emission.sequence == sequence {
        return Some(adam_protocol::RequestCoordinates {
            sequence,
            step_index: emission.step_index,
            turn_id: emission.turn_id,
        });
    }
    let owner_id = owner_id?;
    let runs =
        adam_tasks::workflow_tool_runs::get_workflow_tool_runs(session.state.as_ref()).ok()?;
    let mut positions = runs.into_iter().filter_map(|run| {
        let owns = match &run {
            adam_tasks::workflow_tool_runs::WorkflowToolRun::Blocking(run) => {
                run.address.run_id == owner_id
            }
            adam_tasks::workflow_tool_runs::WorkflowToolRun::Background(run) => {
                run.task.task_id == owner_id
            }
        };
        (owns && run.origin().turn_id == turn_id).then(|| adam_protocol::RequestCoordinates {
            sequence,
            step_index: run.origin().step_index,
            turn_id: run.origin().turn_id.clone(),
        })
    });
    let position = positions.next()?;
    positions.next().is_none().then_some(position)
}
