//! Callable agent metadata for one workflow tool run (`execution/tools/subagent/metadata.ts`).
//!
//! The implementation lives in `adam-session` (which owns the workflow-tool run that consumes it
//! and sits below this crate); this module keeps eve's import path for callers.

pub use adam_session::tools::workflow::agent_metadata::resolve_workflow_agent_metadata;

#[cfg(test)]
mod tests {
    //! Port of `execution/tools/subagent/metadata.test.ts` (the implementation lives in
    //! `adam-session`; the test sits beside eve's import path).

    use std::collections::BTreeMap;

    use super::resolve_workflow_agent_metadata;
    use crate::test_support::bundle_with;
    use adam_context::ContextContainer;
    use adam_context::keys::{
        DurableDynamicSubagentSelectionValue, PARENT_SESSION_KEY,
        SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY, TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY,
    };
    use adam_definitions::tool::WorkflowAgentMetadata;
    use adam_protocol::{SessionParent, SessionTurn};
    use adam_runtime::runtime_context_keys::BUNDLE_KEY;
    use adam_runtime::subagent_registry::{RuntimeRegisteredSubagent, RuntimeSubagentRegistry};
    use adam_runtime::types::{ResolvedRuntimeDelegationNode, ResolvedRuntimeSubagentNode};
    use serde_json::json;

    async fn context(
        description: Option<&str>,
        node_id: Option<&str>,
        parent_session: Option<SessionParent>,
        registry: RuntimeSubagentRegistry,
    ) -> ContextContainer {
        let mut ctx = ContextContainer::new();
        ctx.set(
            &BUNDLE_KEY,
            bundle_with(node_id, description, registry).await,
        );
        if let Some(parent) = parent_session {
            ctx.set(&PARENT_SESSION_KEY, parent);
        }
        ctx
    }

    fn metadata(entries: &[(&str, &str)]) -> BTreeMap<String, WorkflowAgentMetadata> {
        entries
            .iter()
            .map(|(name, description)| {
                (
                    (*name).to_string(),
                    WorkflowAgentMetadata {
                        description: (*description).to_string(),
                    },
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn includes_root_self_delegation_and_hidden_static_subagents() {
        let mut registry = RuntimeSubagentRegistry::default();
        registry.subagents_by_name.insert(
            "researcher".into(),
            RuntimeRegisteredSubagent {
                definition: ResolvedRuntimeDelegationNode::Subagent(ResolvedRuntimeSubagentNode {
                    name: "researcher".into(),
                    node_id: "subagents/researcher".into(),
                    description: Some("Investigate difficult questions.".into()),
                    dynamic: None,
                    tool: Some(false),
                    source: adam_definitions::source_ref::ModuleSourceRef::new(
                        "src",
                        "agent/subagents/researcher",
                    ),
                }),
                prepared: None,
            },
        );
        let ctx = context(Some("Coordinate specialist work."), None, None, registry).await;
        assert_eq!(
            resolve_workflow_agent_metadata(&ctx),
            metadata(&[
                ("agent", "Coordinate specialist work."),
                ("researcher", "Investigate difficult questions."),
            ])
        );
    }

    #[tokio::test]
    async fn includes_root_self_delegation_with_an_empty_description_when_the_root_has_none() {
        let ctx = context(None, None, None, RuntimeSubagentRegistry::default()).await;
        assert_eq!(
            resolve_workflow_agent_metadata(&ctx),
            metadata(&[("agent", "")])
        );
    }

    #[tokio::test]
    async fn omits_self_delegation_from_a_delegated_root_copy() {
        let parent = SessionParent {
            call_id: "call".into(),
            root_session_id: "root".into(),
            session_id: "parent".into(),
            turn: SessionTurn {
                id: "turn".into(),
                sequence: 0,
            },
        };
        let ctx = context(
            Some("Coordinate specialist work."),
            None,
            Some(parent),
            RuntimeSubagentRegistry::default(),
        )
        .await;
        assert_eq!(resolve_workflow_agent_metadata(&ctx), metadata(&[]));
    }

    #[tokio::test]
    async fn uses_effective_dynamic_descriptions_with_turn_precedence_without_adding_self_delegation()
     {
        let mut ctx = context(
            None,
            Some("subagents/coordinator"),
            None,
            RuntimeSubagentRegistry::default(),
        )
        .await;
        let prepared = json!({ "name": "reviewer" });
        let mut session = indexmap::IndexMap::new();
        session.insert(
            "reviewer".to_string(),
            Some(DurableDynamicSubagentSelectionValue::Subagent {
                agent_config: serde_json::from_value(json!({
                    "description": "Review generally.",
                    "model": {
                        "id": "openai/gpt-5.5",
                        "routing": { "kind": "gateway", "target": "openai" },
                    },
                }))
                .expect("agent config"),
                prepared: prepared.clone(),
            }),
        );
        ctx.set(&SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY, session);
        let mut turn = indexmap::IndexMap::new();
        turn.insert(
            "reviewer".to_string(),
            Some(DurableDynamicSubagentSelectionValue::Remote {
                prepared,
                remote_agent: serde_json::from_value(json!({
                    "description": "Review this tenant.",
                    "path": "/eve/v1/session",
                    "url": "https://reviewer.example",
                }))
                .expect("remote agent"),
            }),
        );
        ctx.set(&TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY, turn);

        assert_eq!(
            resolve_workflow_agent_metadata(&ctx),
            metadata(&[("reviewer", "Review this tenant.")])
        );
    }
}
