//! `harness/semantic-errors/rules/workflow.ts`.

use crate::semantic_errors::rule::{RuleText, SemanticErrorRule, SemanticErrorTag, name_is};

pub fn workflow_rules() -> Vec<SemanticErrorRule> {
    vec![
        SemanticErrorRule {
            id: "workflow-store-version-mismatch",
            name: "Local session store incompatible",
            tags: vec![SemanticErrorTag::Workflow],
            when: name_is(&["DataDirVersionError"]),
            message: RuleText::Fixed(
                "The local workflow store (`.eve/.workflow-data`) was created by an incompatible version.",
            ),
            hint: Some(RuleText::Fixed(
                "Remove that directory to reset local sessions, then retry.",
            )),
        },
        SemanticErrorRule {
            id: "workflow-store-inaccessible",
            name: "Local session store inaccessible",
            tags: vec![SemanticErrorTag::Workflow],
            when: name_is(&["DataDirAccessError"]),
            message: RuleText::Fixed(
                "The local workflow store (`.eve/.workflow-data`) could not be created or accessed.",
            ),
            hint: Some(RuleText::Fixed(
                "Check filesystem permissions and free disk space, then retry.",
            )),
        },
        SemanticErrorRule {
            id: "workflow-replay-divergence",
            name: "Durable replay diverged",
            tags: vec![SemanticErrorTag::Workflow],
            when: name_is(&["ReplayDivergenceError"]),
            message: RuleText::Fixed(
                "The durable workflow replay diverged from the recorded run — usually caused by code changing mid-session in a way the runtime cannot reconcile.",
            ),
            hint: Some(RuleText::Fixed(
                "Start a fresh session (`/new` in `eve dev`).",
            )),
        },
        SemanticErrorRule {
            id: "workflow-event-log-corrupted",
            name: "Durable event log corrupted",
            tags: vec![SemanticErrorTag::Workflow],
            when: name_is(&["CorruptedEventLogError"]),
            message: RuleText::Fixed("The durable event log for this run is corrupted."),
            hint: Some(RuleText::Fixed(
                "Remove `.eve/.workflow-data` to reset local sessions, then retry.",
            )),
        },
        SemanticErrorRule {
            id: "workflow-run-not-found",
            name: "Session run not found",
            tags: vec![SemanticErrorTag::Workflow],
            when: name_is(&["WorkflowRunNotFoundError"]),
            message: RuleText::Fixed(
                "This session's durable run no longer exists (the local store was reset or pruned).",
            ),
            hint: Some(RuleText::Fixed("Start a new session.")),
        },
    ]
}
