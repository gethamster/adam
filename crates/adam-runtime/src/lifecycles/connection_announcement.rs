//! Step-local connection listings; signatures are returned by the fixed search tool.
use adam_context::{ContextReaderExt, SharedContext};
use adam_harness::announcements::{Announcement, set_pending_announcement};
use adam_tools::connections::CONNECTION_REGISTRY_KEY;
use serde::{Deserialize, Serialize};

/// Older compiled artifacts retain their dynamic discovery callbacks and prompt instructions.
pub(crate) fn uses_legacy_connection_tools(
    resolvers: &[crate::types::ResolvedDynamicToolResolver],
) -> bool {
    resolvers
        .iter()
        .any(|resolver| resolver.slug == "connection_search")
        && !resolvers
            .iter()
            .any(|resolver| resolver.slug == "connection_tools")
}

#[derive(Clone, Deserialize, Serialize)]
struct ListedConnection {
    description: String,
    name: String,
}

pub fn announce_connections(ctx: &SharedContext) {
    let mut context = ctx.lock();
    let Some(registry) = context.get(&CONNECTION_REGISTRY_KEY).cloned() else {
        set_pending_announcement(&mut context, "connections", None);
        return;
    };
    let mut current: Vec<_> = registry
        .connections()
        .into_iter()
        .map(|connection| ListedConnection {
            description: connection.description,
            name: connection.connection_name,
        })
        .collect();
    current.sort_by(|a, b| a.name.cmp(&b.name));
    let value =
        serde_json::to_string(&current).expect("connection listing strings are serializable");
    set_pending_announcement(
        &mut context,
        "connections",
        Some(Announcement::new(value, move |previous| {
            let previous = previous
                .and_then(|value| serde_json::from_str::<Vec<ListedConnection>>(value).ok());
            render_listing_change(previous.as_deref(), &current)
        })),
    );
}
fn format_entry(entry: &ListedConnection) -> String {
    if entry.description.is_empty() {
        format!("- {}", entry.name)
    } else {
        format!("- {}: {}", entry.name, entry.description)
    }
}
fn render_listing(current: &[ListedConnection]) -> String {
    std::iter::once("Connections. Find their tools with connection_search and call them with connection_execute.".into()).chain(current.iter().map(format_entry)).collect::<Vec<_>>().join("\n")
}
fn render_listing_change(
    previous: Option<&[ListedConnection]>,
    current: &[ListedConnection],
) -> Option<String> {
    let Some(previous) = previous.filter(|previous| !previous.is_empty()) else {
        return (!current.is_empty()).then(|| render_listing(current));
    };
    if current.is_empty() {
        return Some("Connections changed. No connections are available now; do not call connection_execute.".into());
    }
    let previous_by_name: std::collections::BTreeMap<_, _> = previous
        .iter()
        .map(|entry| (entry.name.as_str(), entry.description.as_str()))
        .collect();
    let current_names: std::collections::BTreeSet<_> =
        current.iter().map(|entry| entry.name.as_str()).collect();
    let added: Vec<_> = current
        .iter()
        .filter(|entry| {
            previous_by_name.get(entry.name.as_str()).copied() != Some(entry.description.as_str())
        })
        .collect();
    let removed: Vec<_> = previous
        .iter()
        .filter(|entry| !current_names.contains(entry.name.as_str()))
        .map(|entry| entry.name.as_str())
        .collect();
    let mut parts = vec!["Connections changed.".to_owned()];
    if !added.is_empty() {
        parts.push(
            std::iter::once("Added or updated:".into())
                .chain(added.into_iter().map(format_entry))
                .collect::<Vec<_>>()
                .join("\n"),
        );
    }
    if !removed.is_empty() {
        parts.push(format!(
            "No longer available, do not call: {}",
            removed.join(", ")
        ));
    }
    let delta = parts.join("\n");
    let replacement = format!(
        "Connections changed. This list replaces the previous one.\n{}",
        render_listing(current)
    );
    Some(if delta.len() < replacement.len() {
        delta
    } else {
        replacement
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::ContextContainer;
    use adam_definitions::{
        BoxFuture,
        approval::Approval,
        connection::{ConnectionAuthError, ConnectionToolMetadata},
    };
    use adam_harness::{
        announcements::get_pending_announcements, current_messages::CurrentMessages,
    };
    use adam_protocol::{JsonValue, ModelMessage, StepStartedData, StreamEventBody};
    use adam_tools::connections::{
        CONNECTION_REGISTRY_KEY, ConnectionRegistryAccess, ConnectionSummary, ConnectionToolCall,
        ConnectionToolError, StartedAuthorization,
    };
    use std::sync::Arc;
    struct Registry(Vec<ConnectionSummary>);
    impl ConnectionRegistryAccess for Registry {
        fn connections(&self) -> Vec<ConnectionSummary> {
            self.0.clone()
        }
        fn connection_names(&self) -> Vec<String> {
            self.0.iter().map(|c| c.connection_name.clone()).collect()
        }
        fn tool_metadata(
            &self,
            _: &str,
        ) -> BoxFuture<'_, Result<Vec<ConnectionToolMetadata>, ConnectionToolError>> {
            unreachable!()
        }
        fn execute_tool(
            &self,
            _: &str,
            _: &str,
            _: JsonValue,
            _: ConnectionToolCall,
        ) -> BoxFuture<'_, Result<JsonValue, ConnectionToolError>> {
            unreachable!()
        }
        fn connection_approval(&self, _: &str) -> Option<Approval> {
            None
        }
        fn start_authorization(
            &self,
            _: &str,
        ) -> BoxFuture<'_, Option<Result<StartedAuthorization, ConnectionAuthError>>> {
            unreachable!()
        }
        fn complete_pending_authorization(
            &self,
            _: &str,
        ) -> BoxFuture<'_, Result<bool, ConnectionAuthError>> {
            unreachable!()
        }
    }
    fn context(list: &[(&str, &str)]) -> SharedContext {
        let mut ctx = ContextContainer::new();
        ctx.set_virtual_context(
            &CONNECTION_REGISTRY_KEY,
            Arc::new(Registry(
                list.iter()
                    .map(|(name, description)| ConnectionSummary {
                        connection_name: (*name).into(),
                        description: (*description).into(),
                        instance_id: None,
                        url: None,
                    })
                    .collect(),
            )) as Arc<dyn ConnectionRegistryAccess>,
        );
        Arc::new(parking_lot::Mutex::new(ctx))
    }
    fn step(
        list: &[(&str, &str)],
        history: &[ModelMessage],
        state: Option<&adam_context::keys::HistoryState>,
    ) -> CurrentMessages {
        let ctx = context(list);
        announce_connections(&ctx);
        let mut current = CurrentMessages::new(history, state, &[], None);
        current.add_keyed_announcements(&get_pending_announcements(&ctx.lock()));
        current
    }
    fn last_text(current: &CurrentMessages) -> String {
        serde_json::to_value(current.history().last().unwrap()).unwrap()["content"]
            .as_str()
            .unwrap()
            .into()
    }
    #[test]
    fn baseline_deltas_empty_catalog_and_compaction_preserve_system_prefix() {
        let empty = step(&[], &[], None);
        assert!(empty.history().is_empty());
        assert_eq!(empty.history_state().announcements["connections"], "[]");
        let baseline = step(
            &[("linear", "Linear issues")],
            &empty.history(),
            Some(&empty.history_state()),
        );
        assert_eq!(
            last_text(&baseline),
            "Connections. Find their tools with connection_search and call them with connection_execute.\n- linear: Linear issues"
        );
        let same = step(
            &[("linear", "Linear issues")],
            &baseline.history(),
            Some(&baseline.history_state()),
        );
        assert_eq!(same.history(), baseline.history());
        let delta = step(
            &[("github", "GitHub repositories")],
            &same.history(),
            Some(&same.history_state()),
        );
        assert_eq!(
            last_text(&delta),
            "Connections changed.\nAdded or updated:\n- github: GitHub repositories\nNo longer available, do not call: linear"
        );
        let removed = step(&[], &delta.history(), Some(&delta.history_state()));
        assert_eq!(
            last_text(&removed),
            "Connections changed. No connections are available now; do not call connection_execute."
        );
        let compacted = step(&[("github", "GitHub repositories")], &[], None);
        assert!(last_text(&compacted).starts_with("Connections. Find"));
        for view in [empty, baseline, same, delta, removed, compacted] {
            assert!(view.system_messages().is_empty());
        }
    }
    #[tokio::test]
    async fn static_registry_is_announced_at_step_started_without_dynamic_resolvers() {
        let ctx = context(&[("z", ""), ("a", "first")]);
        let bound =
            crate::lifecycles::dynamic_connection_lifecycle::bind_dynamic_connections(vec![], None);
        bound
            .dispatch(
                &ctx,
                &StreamEventBody::StepStarted(StepStartedData {
                    model_id: "test".into(),
                    sequence: 0,
                    step_index: 0,
                    turn_id: "turn".into(),
                }),
            )
            .await
            .unwrap();
        let pending = get_pending_announcements(&ctx.lock());
        assert!(pending.contains_key("connections"));
        let current = (pending["connections"].render)(None).unwrap();
        assert!(current.ends_with("- a: first\n- z"));
        ctx.lock().delete(&CONNECTION_REGISTRY_KEY);
        announce_connections(&ctx);
        assert!(get_pending_announcements(&ctx.lock()).is_empty());
    }
    #[tokio::test]
    async fn legacy_compiled_search_keeps_its_discovery_instructions() {
        let ctx = context(&[("linear", "issues")]);
        let bound = crate::lifecycles::bind_dynamic_connections(vec![], None)
            .with_connection_announcements(false);
        bound
            .dispatch(
                &ctx,
                &StreamEventBody::StepStarted(StepStartedData {
                    model_id: "test".into(),
                    sequence: 0,
                    step_index: 0,
                    turn_id: "turn".into(),
                }),
            )
            .await
            .unwrap();
        assert!(get_pending_announcements(&ctx.lock()).is_empty());
    }

    #[test]
    fn selects_legacy_mode_only_for_the_old_compiled_slot() {
        use super::uses_legacy_connection_tools;
        use crate::lifecycles::test_support::tool_resolver;
        use adam_definitions::dynamic::DynamicEvent;
        let legacy = tool_resolver("connection_search", &[DynamicEvent::StepStarted], |_, _| {
            Ok(adam_definitions::tool::DynamicToolResult::None)
        });
        let modern = tool_resolver("connection_tools", &[DynamicEvent::StepStarted], |_, _| {
            Ok(adam_definitions::tool::DynamicToolResult::None)
        });
        assert!(uses_legacy_connection_tools(std::slice::from_ref(&legacy)));
        assert!(!uses_legacy_connection_tools(std::slice::from_ref(&modern)));
        assert!(!uses_legacy_connection_tools(&[legacy, modern]));
        assert!(!uses_legacy_connection_tools(&[]));
    }
}
