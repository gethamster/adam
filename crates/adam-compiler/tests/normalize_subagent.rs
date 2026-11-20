//! Transliteration of eve's `compiler/normalize-subagent.test.ts`.

use std::sync::Arc;

use adam_compiler::normalize_subagent::{NormalizedSubagentConfig, normalize_subagent_config};
use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_definitions::subagent::{
    RemoteAgentInput, RemoteAgentUrl, SubagentExport, define_remote_agent,
};

#[test]
fn normalizes_a_local_agent_definition_as_a_subagent() {
    let mut definition = AgentDefinition::new("openai/gpt-5.5");
    definition.description = Some("Research deeply.".into());
    definition.tool = Some(false);
    let normalized = normalize_subagent_config(
        Some(&Export::Agent(Arc::new(definition))),
        "Invalid subagent.",
    )
    .unwrap();
    match normalized {
        NormalizedSubagentConfig::Local { definition } => {
            assert_eq!(definition.description.as_deref(), Some("Research deeply."));
            assert_eq!(definition.tool, Some(false));
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn normalizes_a_remote_subagent_and_preserves_its_tool_setting() {
    let remote = define_remote_agent(RemoteAgentInput {
        description: "Review remotely.".into(),
        url: Some(RemoteAgentUrl::Static("https://review.example.com".into())),
        tool: Some(false),
        ..Default::default()
    });
    let normalized = normalize_subagent_config(
        Some(&Export::Subagent(SubagentExport::Remote(Arc::new(remote)))),
        "Invalid subagent.",
    )
    .unwrap();
    match normalized {
        NormalizedSubagentConfig::Remote(remote) => {
            assert_eq!(remote.description, "Review remotely.");
            assert_eq!(remote.path, "/eve/v1/session");
            assert_eq!(remote.tool, Some(false));
            assert_eq!(remote.url.as_deref(), Some("https://review.example.com"));
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn rejects_non_subagent_exports() {
    assert_eq!(
        normalize_subagent_config(Some(&Export::DisabledTool), "Invalid subagent.")
            .unwrap_err()
            .message(),
        "Invalid subagent."
    );
    assert_eq!(
        normalize_subagent_config(None, "Invalid subagent.")
            .unwrap_err()
            .message(),
        "Invalid subagent."
    );
}

#[test]
fn normalizes_only_the_explicit_current_remote_protocol() {
    let remote = define_remote_agent(RemoteAgentInput {
        description: "Current remote".into(),
        remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::Current,
        ..Default::default()
    });
    let normalized = normalize_subagent_config(
        Some(&Export::Subagent(SubagentExport::Remote(Arc::new(remote)))),
        "Invalid subagent.",
    )
    .unwrap();
    let NormalizedSubagentConfig::Remote(remote) = normalized else {
        panic!("remote definition");
    };
    assert_eq!(
        remote.remote_protocol,
        adam_definitions::subagent::RemoteAgentProtocol::Current
    );
}
