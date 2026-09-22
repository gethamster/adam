//! Per-node runtime hook registry (`runtime/hooks/registry.ts`).

use std::collections::HashMap;

use adam_definitions::hook::{HookEventKey, HookHandler};

use crate::types::ResolvedHookDefinition;

/// One ordered stream-event subscriber paired with its source slug.
#[derive(Clone)]
pub struct RuntimeStreamEventHookEntry {
    pub slug: String,
    pub handler: HookHandler,
    /// `"*"` for wildcard subscribers, otherwise the typed event name.
    pub event_type: &'static str,
}

impl std::fmt::Debug for RuntimeStreamEventHookEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeStreamEventHookEntry")
            .field("slug", &self.slug)
            .field("event_type", &self.event_type)
            .finish()
    }
}

/// Stream-event subscribers split into typed buckets plus a flat wildcard bucket.
#[derive(Clone, Debug, Default)]
pub struct RuntimeHookRegistry {
    pub stream_events_by_type: HashMap<&'static str, Vec<RuntimeStreamEventHookEntry>>,
    pub stream_events_wildcard: Vec<RuntimeStreamEventHookEntry>,
}

/// An empty registry.
pub fn create_empty_hook_registry() -> RuntimeHookRegistry {
    RuntimeHookRegistry::default()
}

/// Builds the per-node registry from an ordered list of resolved hooks.
pub fn create_runtime_hook_registry(
    resolved_hooks: &[ResolvedHookDefinition],
) -> RuntimeHookRegistry {
    let mut registry = RuntimeHookRegistry::default();
    for hook in resolved_hooks {
        for (key, handler) in &hook.definition.events {
            let entry = RuntimeStreamEventHookEntry {
                slug: hook.slug.clone(),
                handler: handler.clone(),
                event_type: key.as_str(),
            };
            match key {
                HookEventKey::Wildcard => registry.stream_events_wildcard.push(entry),
                HookEventKey::Event(event_type) => registry
                    .stream_events_by_type
                    .entry(event_type)
                    .or_default()
                    .push(entry),
            }
        }
    }
    registry
}

impl RuntimeHookRegistry {
    /// Subscribers for one event type: the typed bucket followed by the wildcard bucket.
    pub fn subscribers(&self, event_type: &str) -> Vec<&RuntimeStreamEventHookEntry> {
        let mut entries: Vec<&RuntimeStreamEventHookEntry> = self
            .stream_events_by_type
            .get(event_type)
            .map(|bucket| bucket.iter().collect())
            .unwrap_or_default();
        entries.extend(self.stream_events_wildcard.iter());
        entries
    }
    pub fn is_empty(&self) -> bool {
        self.stream_events_by_type.is_empty() && self.stream_events_wildcard.is_empty()
    }
}

/// eve `runtime/hooks/registry.test.ts`.
#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use adam_definitions::hook::HookDefinition;

    use super::*;

    fn noop() -> HookHandler {
        Arc::new(|_event, _ctx| Box::pin(async { Ok(()) }))
    }

    fn make_hook(slug: &str, events: &[&str]) -> ResolvedHookDefinition {
        let events: BTreeMap<HookEventKey, HookHandler> = events
            .iter()
            .map(|key| (HookEventKey::parse(key).expect("known key"), noop()))
            .collect();
        ResolvedHookDefinition {
            slug: slug.to_string(),
            definition: Arc::new(HookDefinition { events }),
            source: adam_definitions::source_ref::ModuleSourceRef::new(
                format!("hooks/{slug}.ts"),
                format!("hooks/{slug}.ts"),
            ),
        }
    }

    #[test]
    fn splits_typed_and_wildcard_stream_event_subscribers() {
        let registry =
            create_runtime_hook_registry(&[make_hook("audit", &["message.completed", "*"])]);
        let typed: Vec<&str> = registry
            .stream_events_by_type
            .get("message.completed")
            .map(|bucket| bucket.iter().map(|entry| entry.event_type).collect())
            .unwrap_or_default();
        assert_eq!(typed, vec!["message.completed"]);
        let wildcard: Vec<&str> = registry
            .stream_events_wildcard
            .iter()
            .map(|entry| entry.event_type)
            .collect();
        assert_eq!(wildcard, vec!["*"]);
    }

    #[test]
    fn returns_flat_empty_buckets() {
        let registry = create_empty_hook_registry();
        assert_eq!(registry.stream_events_by_type.len(), 0);
        assert!(registry.stream_events_wildcard.is_empty());
    }
}
