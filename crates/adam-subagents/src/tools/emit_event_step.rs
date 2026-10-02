//! Emitting one agent-invocation event on the parent stream
//! (`execution/tools/subagent/emit-event-step.ts`).

use std::sync::Arc;

use adam_context::{ContextContainer, SharedContext, serialize_context};
use adam_protocol::{JsonObject, StreamEventBody};
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use adam_workflow::RunWritable;
use parking_lot::Mutex;

use adam_context::ContextReaderExt;
use adam_session::session::event_sink::{
    NoSessionEventSinkExtensions, SessionEventSinkInput, create_session_event_sink,
};

/// Emits `event` on `session_id`'s stream through the parent's own channel adapter, returning the
/// serialized context the adapter's state changes left behind.
pub async fn emit_subagent_event(
    container: ContextContainer,
    session_id: &str,
    session_writable: RunWritable,
    event: StreamEventBody,
) -> Result<JsonObject, String> {
    let bundle = container
        .get(&BUNDLE_KEY)
        .cloned()
        .ok_or_else(|| "The compiled bundle is missing from the run context.".to_string())?;
    let adapter = container
        .get(&CHANNEL_KEY)
        .cloned()
        .ok_or_else(|| "The channel adapter is missing from the run context.".to_string())?;
    let ctx: SharedContext = Arc::new(Mutex::new(container));
    let sink = create_session_event_sink(SessionEventSinkInput {
        adapter,
        ctx: ctx.clone(),
        agent_id: session_id.to_string(),
        agent_name: None,
        hook_registry: Arc::new(bundle.hook_registry().clone()),
        session_writable,
        session_id: session_id.to_string(),
        is_first_turn: false,
        extensions: Arc::new(NoSessionEventSinkExtensions),
    });
    (sink.handle_event)(event, None)
        .await
        .map_err(|error| error.to_string())?;
    let guard = ctx.lock();
    serialize_context(&guard).map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    //! Port of `execution/tools/subagent/emit-event-step.integration.test.ts`.
    //!
    //! adam's [`create_session_event_sink`] always dispatches authored hooks right after writing
    //! the durable chunk — there is no separate low-level "publish only" entry point the way eve's
    //! `createSessionEventSink(...).emit()` bypasses `emitSubagentEventStep`'s own hook wiring, so
    //! "the event sink publishes $type without preparing hook or model context" has no adam
    //! counterpart; it is cited as eve-only in `docs/TEST-PARITY.md`. "fails hook context setup
    //! before publishing so a retry cannot duplicate the event" is a checkpoint-version guard that
    //! in adam lives one layer up, in `apply_agent_settled`
    //! (`adam-subagents/src/runtime.rs`) — already ported as the corrupted-checkpoint case at the
    //! end of `workflow_agent_invocation.rs`'s big dispatch/settle test.

    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
    use adam_channel::adapter_context::AdapterContext;
    use adam_channel::{BoxError, BoxFuture};
    use adam_context::ContextContainer;
    use adam_context::keys::{SESSION_KEY, SESSION_TITLE_KEY, Session};
    use adam_definitions::hook::{HookDefinition, HookEventKey, HookHandler};
    use adam_definitions::source_ref::ModuleSourceRef;
    use adam_protocol::{JsonObject, SessionTurn, SubagentCompletedData};
    use adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle;
    use adam_runtime::graph::ResolvedRuntimeAgentNode;
    use adam_runtime::hook_registry::{RuntimeHookRegistry, create_runtime_hook_registry};
    use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY, CompiledBundle};
    use adam_runtime::types::ResolvedHookDefinition;
    use adam_workflow::{MemoryStore, RunWritable};

    use super::*;

    async fn bundle_with_hook_registry(registry: RuntimeHookRegistry) -> CompiledBundle {
        let base = crate::test_support::bundle_with(None, None, Default::default()).await;
        let root = &base.node;
        let node = ResolvedRuntimeAgentNode {
            agent: root.agent.clone(),
            channels: root.channels.clone(),
            hook_registry: registry,
            node_id: root.node_id.clone(),
            sandbox_registry: parking_lot::RwLock::new(root.sandbox_registry.read().clone()),
            source_id: root.source_id.clone(),
            subagent_registry: root.subagent_registry.clone(),
            tool_registry: root.tool_registry.clone(),
            turn_agent: parking_lot::RwLock::new(root.turn_agent.read().clone()),
        };
        Arc::new(CompiledRuntimeAgentBundle {
            adapter_registry: base.adapter_registry.clone(),
            compiled_artifacts_source: base.compiled_artifacts_source.clone(),
            graph: base.graph.clone(),
            module_map: base.module_map.clone(),
            node_id: base.node_id.clone(),
            node: Arc::new(node),
        })
    }

    /// eve's mocked `{ kind: "test", state: {}, [event.type](_data, adapterCtx) { ... } }`
    /// channel: records that it ran and patches its own state.
    struct RecordingAdapter {
        calls: Arc<Mutex<Vec<String>>>,
    }

    impl AdapterBehavior for RecordingAdapter {
        fn event_types(&self) -> Vec<&'static str> {
            vec!["subagent.completed"]
        }
        fn on_event<'a>(
            &'a self,
            _event: &'a StreamEventBody,
            ctx: &'a AdapterContext,
        ) -> BoxFuture<'a, Result<(), BoxError>> {
            self.calls
                .lock()
                .expect("not poisoned")
                .push("adapter".into());
            *ctx.state.lock() = serde_json::json!({ "delivered": true })
                .as_object()
                .cloned()
                .expect("object");
            Box::pin(async { Ok(()) })
        }
    }

    fn session() -> Session {
        Session {
            auth: serde_json::from_value(serde_json::json!({
                "current": {"principalId":"receiver", "principalType":"user", "authenticator":"test", "attributes":{}},
                "initiator": {"principalId":"initiator", "principalType":"user", "authenticator":"test", "attributes":{}}
            })).unwrap(),
            parent: Some(adam_protocol::SessionParent {
                call_id: "parent-call".into(), root_session_id: "root".into(),
                session_id: "ancestor".into(), turn: SessionTurn { id: "ancestor-turn".into(), sequence: 3 },
            }),
            session_id: "parent".into(),
            turn: SessionTurn {
                id: "receiver-turn".into(),
                sequence: 7,
            },
        }
    }

    /// eve's `handler(kind)`: asserts the hook context, records its label, and either fails or
    /// mutates context so the caller can observe it survived the round trip.
    fn recording_hook(
        calls: Arc<Mutex<Vec<String>>>,
        label: &'static str,
        fails: bool,
    ) -> HookHandler {
        Arc::new(move |event, hook_ctx| {
            let calls = calls.clone();
            Box::pin(async move {
                assert_eq!(hook_ctx.session.session().id, "parent");
                assert_eq!(event.event_type(), "subagent.completed");
                let ctx = adam_context::load_context().expect("scoped hook context");
                assert_eq!(ctx.lock().require(&SESSION_KEY).unwrap(), &session());
                calls.lock().expect("not poisoned").push(label.to_string());
                if fails {
                    return Err("subagent subscriber failed".into());
                }
                let ctx = adam_context::load_context().expect("a scoped context");
                ctx.lock()
                    .set(&SESSION_TITLE_KEY, "Research event received".to_string());
                Ok(())
            })
        })
    }

    fn writable() -> RunWritable {
        RunWritable::new(Arc::new(MemoryStore::new()), "run-1".into(), None)
    }

    fn completed_event() -> StreamEventBody {
        StreamEventBody::SubagentCompleted(SubagentCompletedData {
            background_task: None,
            call_id: "call".into(),
            subagent_name: "research".into(),
            output: "done".into(),
        })
    }

    /// eve: "restores parent context for $event.type ($subscription, hook fails: $fails)",
    /// collapsed onto one event type ("subagent.completed") the way eve's own counting rule
    /// treats the whole `it.each` table as one case; the typed/wildcard/both × fails axes are
    /// ported in full.
    #[tokio::test]
    async fn restores_parent_context_for_subagent_completed() {
        for subscription in ["typed", "wildcard", "both"] {
            for fails in [false, true] {
                let label = format!("subscription={subscription} fails={fails}");
                let calls = Arc::new(Mutex::new(Vec::new()));
                let mut events: BTreeMap<HookEventKey, HookHandler> = BTreeMap::new();
                if subscription != "wildcard" {
                    events.insert(
                        HookEventKey::Event("subagent.completed"),
                        recording_hook(calls.clone(), "typed", fails),
                    );
                }
                if subscription != "typed" {
                    events.insert(
                        HookEventKey::Wildcard,
                        recording_hook(calls.clone(), "wildcard", fails),
                    );
                }
                let registry = create_runtime_hook_registry(&[ResolvedHookDefinition {
                    slug: "subagent-events".into(),
                    definition: Arc::new(HookDefinition { events }),
                    source: ModuleSourceRef::new(
                        "hooks/subagent-events.ts",
                        "hooks/subagent-events.ts",
                    ),
                }]);
                let bundle = bundle_with_hook_registry(registry).await;

                let mut container = ContextContainer::new();
                // Rehydrate the transient projection after the durable context round trip.
                container.set(&adam_context::keys::AUTH_KEY, session().auth.current);
                container.set(&adam_context::keys::SESSION_ID_KEY, "parent".to_string());
                container.set(
                    &adam_context::keys::INITIATOR_AUTH_KEY,
                    session().auth.initiator,
                );
                container.set(
                    &adam_context::keys::PARENT_SESSION_KEY,
                    session().parent.unwrap(),
                );
                let serialized = serialize_context(&container).unwrap();
                assert!(!serialized.contains_key(SESSION_KEY.name()));
                let container = adam_context::deserialize_context(serialized).await.unwrap();
                let state = serde_json::json!({ "eve.harness.emission": {
                    "sessionStarted": true, "sequence": 7, "stepIndex": 2, "turnId": "receiver-turn"
                }})
                .as_object()
                .unwrap()
                .clone();
                let mut container = crate::runtime::hydrate_event_context(container, Some(&state))
                    .expect("durable session seeds hydrate");
                container.set(
                    &CHANNEL_KEY,
                    ChannelAdapter::new(
                        "test",
                        Some(JsonObject::new()),
                        Arc::new(RecordingAdapter {
                            calls: calls.clone(),
                        }),
                    ),
                );
                container.set(&BUNDLE_KEY, bundle);

                let writable = writable();
                let before = writable.tail_index().await.expect("tail index");
                let result =
                    emit_subagent_event(container, "parent", writable.clone(), completed_event())
                        .await;
                let after = writable.tail_index().await.expect("tail index");
                assert_eq!(after - before, 1, "{label}: exactly one chunk is written");

                let first_handler = if subscription == "wildcard" {
                    "wildcard"
                } else {
                    "typed"
                };
                if fails {
                    let error = result.expect_err(&label);
                    assert!(
                        error.contains("subagent subscriber failed"),
                        "{label}: {error}"
                    );
                    assert_eq!(
                        *calls.lock().expect("not poisoned"),
                        vec!["adapter".to_string(), first_handler.to_string()],
                        "{label}"
                    );
                } else {
                    let context = result.expect(&label);
                    assert!(
                        !context.contains_key(SESSION_KEY.name()),
                        "session projection stays transient"
                    );
                    assert_eq!(
                        context.get(SESSION_TITLE_KEY.name()),
                        Some(&serde_json::json!("Research event received")),
                        "{label}"
                    );
                    let mut expected = vec!["adapter".to_string(), first_handler.to_string()];
                    if subscription == "both" {
                        expected.push("wildcard".to_string());
                    }
                    assert_eq!(*calls.lock().expect("not poisoned"), expected, "{label}");
                }
            }
        }
    }

    /// eve: "does not prepare context when no hook subscribes to the published event". No
    /// `SESSION_KEY` is seeded at all: if hook context preparation ran regardless of subscriber
    /// presence, `build_callback_context_from`'s `ctx.require(&SESSION_KEY)` would fail and this
    /// call would return `Err`.
    #[tokio::test]
    async fn does_not_prepare_context_when_no_hook_subscribes() {
        let registry = create_runtime_hook_registry(&[]);
        let bundle = bundle_with_hook_registry(registry).await;
        let mut container = ContextContainer::new();
        container.set(&CHANNEL_KEY, ChannelAdapter::bare("test"));
        container.set(&BUNDLE_KEY, bundle);
        let result = emit_subagent_event(container, "parent", writable(), completed_event()).await;
        assert!(result.is_ok(), "{result:?}");
    }
}
