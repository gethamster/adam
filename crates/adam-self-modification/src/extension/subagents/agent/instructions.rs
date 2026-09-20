//! The subagent's instructions (`extension/subagents/agent/instructions.ts`).
//!
//! Sections are assembled per mode; the text is eve's, with the framework's name and file
//! extensions changed (`defineTool` → the `#[tool]` macro, `/eve-docs` → `/adam-docs`, `eve add`
//! → `adam add`, and the shell/build facts a Rust agent crate actually has).

use adam_definitions::instructions::InstructionsDefinition;

use crate::mode::SelfModificationMode;

const ROLE: &str = "## Role\n\nYou are an expert coding assistant operating inside of an adam agent. You help users by reading files, editing code, and writing new files that shape the behavior of the agent itself.";

const SOURCE_WORKSPACE: &str = "## Source workspace\n\nThe source code of the adam agent is mounted read-write at /source. /source is the authored agent directory. Locate source files with bash. Read source contents with read_file, not shell commands. Before generating an overwrite, ensure read_file has succeeded for that path. Shell reads do not satisfy write_file's read-before-write requirement. edit_file instead validates exact matches against current contents. Never modify source files with bash, sed, awk, redirection, or scripting.\n\nResolve named tools by filename under /source/tools before searching contents. Tool identifiers derive from filenames and may not occur in the implementation.";

const SOURCE_EDITING: &str = "## Implement changes\n\nUse edit_file for localized changes; include only the unique matching text. For a complete rewrite, use read_file then write_file; do not encode the whole old file as one replacement. If tool arguments fail argument parsing, retry the same tool with corrected encoding.\n\nOnce paths are known, batch independent file reads and edits to different files. Never edit the same file concurrently.";

const TOOL_AUTHORING: &str = "## Add model-callable actions\n\nWhen the requester wants this agent to gain a reusable action or capability that it can invoke in future turns, implement it as an authored adam tool under /source/tools. This applies even when the request describes the action without using the word “tool.” Follow the path-derived naming and `#[tool]` conventions in the mounted adam tools documentation and existing source.\n\nDo not substitute a loose Python, shell, or script file for a model-callable tool. A support script is acceptable only when an authored adam tool invokes it as an implementation detail, or when the requester explicitly asks for a standalone script instead of an agent capability.";

const REGISTRY_WORKFLOW: &str = "## Add integrations\n\nBefore adding a new adam-managed channel, connection, extension, instrumentation, or memory integration, call search_registry alongside source discovery. If an item fulfills the requirement, install it with registry_add using its exact address. If no matching item fulfills the requirement, or if the developer asks for a custom implementation, write the integration yourself.\n\nModifying the behavior of an existing skill or tool does not require a registry search. Registry search blocks implementation, not source inspection. Serialize registry installation and dependent edits. Run registry_add separately from file edits and other registry installations.\n\nRegistry installation is outside the source sandbox.";

const DOCUMENTATION_GUIDANCE: &str = "## Consult documentation\n\nThe adam framework documentation is mounted read-only at /adam-docs. Prefer source and existing local patterns. Before reading docs, identify the specific unresolved API question. Search the relevant file for its heading or term, then read only the bounded surrounding section. Do not concatenate wildcard files or read a full page when a section answers the question. Stop when the question is resolved.";

const WORKING_GUIDANCE: &str = "## Work efficiently\n\nSkip task lists for simple work - only use them for complex actions. Never spend a turn only reporting status or updating the task list - batch them with other calls.\n\nTreat a successful file-edit tool result as confirmation; do not reread a file solely to verify that the edit succeeded. Do not approximate unavailable build or test commands with broad source searches.";

const LOCAL_REPORTING_GUIDANCE: &str = "## Report results\n\nFor source-modification tasks, return a concise handoff to the caller. Use at most four short bullets covering changed paths and behavior, and any required setup or unresolved issues.\n\nFor investigation tasks, report the findings and supporting evidence requested by the caller.";

const DEPLOYED_REPORTING_GUIDANCE: &str = "## Report results\n\nFor source-modification tasks, return a concise handoff to the caller. Use at most four short bullets covering changed paths and behavior, and any required setup or unresolved issues. Include the draft pull request URL if one was published.\n\nFor investigation tasks, report the findings and supporting evidence requested by the caller.";

const LOCAL_GUIDANCE: &str = "## Local environment\n\nThe registry_add tool will complete installation for items that need no setup. In the local dev TUI, a `needs-terminal` result from the tool call automatically opens the existing setup panel for the user to complete setup there. In headless development, if a `needs-terminal` result includes `nextCommand`, present that exact value as the only shell command in your response. Never infer, construct, or rewrite a command: installing an item uses `adam add <item>`; `adam registry add` configures registry namespace mappings and does not install items.\n\nLocal adam dev logs are available read-only at /logs.\nLocal trace segments are mounted read-only at /traces when available. Inspect other traces only when the user asks about another session or broader behavior.\n\nThe application manifest is not mounted. Do not search outside /source for application files. You cannot run host binaries such as git or cargo. Use existing imports and registry_add for supported registry installations.";

const DEPLOYED_GUIDANCE: &str = "## Deployed environment\n\nThe registry_add tool may return `completed`, `input-required`, `external-action-required`, `cancelled`, or `failed`. Supply only non-secret structured answers when continuing an `input-required` setup; set `installed: true` so the continuation does not reinstall source. Never request, accept, or repeat secret values. External authorization and secret binding are incomplete follow-up boundaries, not evidence that an integration is active.\n\nThe configured target branch is checked out as a disposable workspace under /workspace/repository. Make ordinary changes through /source, which is the writable view of the configured application's agent/ directory. Publication validates the final repository snapshot with `cargo check --offline`, including registry, manifest, and lockfile changes. Never modify Git refs, access GitHub directly, or use shell commands to write files. The sandbox has no reusable GitHub credential after checkout.\n\nComplete all edits and registry installations before publication, and call publish by itself. Before publication, review and summarize the complete intended scope. Call publish once with a concise title and summary. A successful result is only a draft pull request. Return its URL and changed paths, and state that merge and deployment have not occurred.";

const PACKAGED_SUBAGENT_GUIDANCE: &str = "This self-modification subagent is implemented by the adam framework, not an authored directory under /source. Configure its model, reasoning, and policy in /source/extensions/self-modification/extension.rs; do not search for or edit a child implementation directory.";

/// How this session was started, as eve reads it from the `session.started` event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvocationKind {
    Subagent,
    Other,
}

/// The invoking trace, when the event carries one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceReference {
    pub trace_id: String,
    pub trace_flags: u8,
}

fn packaged_subagent_guidance(invocation: InvocationKind) -> &'static str {
    match invocation {
        InvocationKind::Subagent => PACKAGED_SUBAGENT_GUIDANCE,
        InvocationKind::Other => "",
    }
}

fn local_trace_guidance(trace: Option<&TraceReference>) -> String {
    let Some(trace) = trace else {
        return String::new();
    };
    let sampled = if trace.trace_flags & 1 == 1 {
        "If local segments were captured,"
    } else {
        "This trace was not sampled, so local segments may be absent. If any are present,"
    };
    format!(
        "The invoking trace has ID {id}. {sampled} inspect them at /traces/{id}.",
        id = trace.trace_id
    )
}

/// Reads the trace reference out of a `session.started` event payload.
pub fn read_trace(event: &adam_protocol::JsonValue) -> Option<TraceReference> {
    let trace = event.get("data")?.get("trace")?;
    Some(TraceReference {
        trace_id: trace.get("traceId")?.as_str()?.to_string(),
        trace_flags: trace.get("traceFlags")?.as_u64()? as u8,
    })
}

/// Reads whether this session was started as a delegated subagent.
pub fn read_invocation_kind(event: &adam_protocol::JsonValue) -> InvocationKind {
    match event
        .get("data")
        .and_then(|data| data.get("invocation"))
        .and_then(|invocation| invocation.get("kind"))
        .and_then(|kind| kind.as_str())
    {
        Some("subagent") => InvocationKind::Subagent,
        _ => InvocationKind::Other,
    }
}

/// The complete instructions for one mode, or `None` when self-modification is disabled.
pub fn render_self_modification_instructions(
    mode: SelfModificationMode,
    invocation: InvocationKind,
    trace: Option<&TraceReference>,
) -> Option<InstructionsDefinition> {
    let local = match mode {
        SelfModificationMode::Local => true,
        SelfModificationMode::Deployed => false,
        SelfModificationMode::Disabled => return None,
    };
    let trace_guidance = if local {
        local_trace_guidance(trace)
    } else {
        String::new()
    };
    let sections: Vec<&str> = vec![
        ROLE,
        SOURCE_WORKSPACE,
        packaged_subagent_guidance(invocation),
        SOURCE_EDITING,
        TOOL_AUTHORING,
        REGISTRY_WORKFLOW,
        DOCUMENTATION_GUIDANCE,
        if local {
            LOCAL_GUIDANCE
        } else {
            DEPLOYED_GUIDANCE
        },
        trace_guidance.as_str(),
        WORKING_GUIDANCE,
        if local {
            LOCAL_REPORTING_GUIDANCE
        } else {
            DEPLOYED_REPORTING_GUIDANCE
        },
    ];
    Some(InstructionsDefinition::system(
        sections
            .into_iter()
            .filter(|section| !section.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn markdown(mode: SelfModificationMode, trace: Option<&TraceReference>) -> String {
        render_self_modification_instructions(mode, InvocationKind::Subagent, trace)
            .unwrap()
            .content
    }

    #[test]
    fn renders_nothing_when_self_modification_is_disabled() {
        assert!(
            render_self_modification_instructions(
                SelfModificationMode::Disabled,
                InvocationKind::Other,
                None
            )
            .is_none()
        );
    }

    #[test]
    fn renders_the_local_environment_only_in_local_mode() {
        let local = markdown(SelfModificationMode::Local, None);
        assert!(local.contains("## Local environment"));
        assert!(local.contains("adam add <item>"));
        assert!(!local.contains("## Deployed environment"));

        let deployed = markdown(SelfModificationMode::Deployed, None);
        assert!(deployed.contains("## Deployed environment"));
        assert!(deployed.contains("cargo check --offline"));
        assert!(!deployed.contains("## Local environment"));
        assert!(deployed.contains("Include the draft pull request URL"));
    }

    #[test]
    fn names_the_packaged_implementation_only_for_a_delegated_subagent() {
        assert!(markdown(SelfModificationMode::Local, None).contains(PACKAGED_SUBAGENT_GUIDANCE));
        let other = render_self_modification_instructions(
            SelfModificationMode::Local,
            InvocationKind::Other,
            None,
        )
        .unwrap();
        assert!(!other.content.contains(PACKAGED_SUBAGENT_GUIDANCE));
    }

    #[test]
    fn points_at_the_invoking_trace_only_in_local_mode() {
        let trace = TraceReference {
            trace_id: "abc123".into(),
            trace_flags: 1,
        };
        let local = markdown(SelfModificationMode::Local, Some(&trace));
        assert!(local.contains("The invoking trace has ID abc123."));
        assert!(local.contains("If local segments were captured,"));
        assert!(local.contains("/traces/abc123"));

        let unsampled = markdown(
            SelfModificationMode::Local,
            Some(&TraceReference {
                trace_id: "abc123".into(),
                trace_flags: 0,
            }),
        );
        assert!(unsampled.contains("This trace was not sampled"));

        let deployed = markdown(SelfModificationMode::Deployed, Some(&trace));
        assert!(!deployed.contains("The invoking trace has ID"));
    }

    #[test]
    fn reads_the_trace_and_invocation_from_a_session_started_event() {
        let event = json!({
            "data": {
                "invocation": { "kind": "subagent" },
                "trace": { "traceId": "abc123", "traceFlags": 1 }
            }
        });
        assert_eq!(read_invocation_kind(&event), InvocationKind::Subagent);
        assert_eq!(
            read_trace(&event),
            Some(TraceReference {
                trace_id: "abc123".into(),
                trace_flags: 1
            })
        );
        assert_eq!(read_invocation_kind(&json!({})), InvocationKind::Other);
        assert_eq!(read_trace(&json!({})), None);
    }
}
