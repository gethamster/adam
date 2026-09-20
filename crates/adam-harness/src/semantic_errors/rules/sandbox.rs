//! `harness/semantic-errors/rules/sandbox.ts`.

use crate::semantic_errors::rule::{
    RuleText, SemanticErrorRule, SemanticErrorTag, name_is, pass_through_hint, pass_through_message,
};

pub fn sandbox_rules() -> Vec<SemanticErrorRule> {
    vec![
        SemanticErrorRule {
            id: "sandbox-docker-cli-missing",
            name: "Docker CLI not found",
            tags: vec![SemanticErrorTag::Sandbox, SemanticErrorTag::Config],
            when: name_is(&["DockerUnavailableError"]),
            message: pass_through_message(),
            hint: Some(pass_through_hint()),
        },
        SemanticErrorRule {
            id: "sandbox-docker-daemon-unreachable",
            name: "Docker daemon unreachable",
            tags: vec![SemanticErrorTag::Sandbox, SemanticErrorTag::Config],
            when: name_is(&["DockerDaemonUnavailableError"]),
            message: pass_through_message(),
            hint: Some(pass_through_hint()),
        },
        SemanticErrorRule {
            id: "sandbox-provisioning-failed",
            name: "Sandbox provisioning failed",
            tags: vec![SemanticErrorTag::Sandbox],
            when: name_is(&["MicrosandboxDiagnosticError"]),
            message: pass_through_message(),
            hint: Some(pass_through_hint()),
        },
    ]
    .into_iter()
    .map(|rule| SemanticErrorRule {
        message: match rule.message {
            RuleText::Fixed(text) => RuleText::Fixed(text),
            other => other,
        },
        ..rule
    })
    .collect()
}
