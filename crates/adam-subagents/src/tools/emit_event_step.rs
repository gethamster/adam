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
    HookTurnCancellation, NoSessionEventSinkExtensions, SessionEventSinkInput,
    create_session_event_sink_with_source,
};

/// Emits `event` on `session_id`'s stream through the parent's own channel adapter, returning the
/// serialized context the adapter's state changes left behind.
pub async fn emit_subagent_event(
    container: ContextContainer,
    session_id: &str,
    session_writable: RunWritable,
    event: StreamEventBody,
) -> Result<JsonObject, String> {
    emit_subagent_event_with_cancellation(
        container,
        session_id,
        session_writable,
        event,
        HookTurnCancellation::Ineligible,
    )
    .await
}

/// The caller supplies the actual live turn binding; lifecycle metadata cannot create it.
pub async fn emit_subagent_event_with_cancellation(
    container: ContextContainer,
    session_id: &str,
    session_writable: RunWritable,
    event: StreamEventBody,
    cancellation: HookTurnCancellation,
) -> Result<JsonObject, String> {
    emit_subagent_event_with_source(
        container,
        session_id,
        session_writable,
        event,
        cancellation,
        None,
    )
    .await
}

/// Preserves a native publication source without granting it turn-cancellation authority.
pub async fn emit_subagent_event_with_source(
    container: ContextContainer,
    session_id: &str,
    session_writable: RunWritable,
    event: StreamEventBody,
    cancellation: HookTurnCancellation,
    input_source: Option<String>,
) -> Result<JsonObject, String> {
    if input_source.as_deref().is_some_and(str::is_empty) {
        return Err("The native input publication source is unavailable.".into());
    }
    let bundle = container
        .get(&BUNDLE_KEY)
        .cloned()
        .ok_or_else(|| "The compiled bundle is missing from the run context.".to_string())?;
    let adapter = container
        .get(&CHANNEL_KEY)
        .cloned()
        .ok_or_else(|| "The channel adapter is missing from the run context.".to_string())?;
    let ctx: SharedContext = Arc::new(Mutex::new(container));
    let sink = create_session_event_sink_with_source(
        SessionEventSinkInput {
            adapter,
            ctx: ctx.clone(),
            agent_id: session_id.to_string(),
            agent_name: None,
            hook_registry: Arc::new(bundle.hook_registry().clone()),
            session_writable,
            session_id: session_id.to_string(),
            is_first_turn: false,
            extensions: Arc::new(NoSessionEventSinkExtensions),
        },
        cancellation,
        input_source,
    );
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
    //! adam's [`adam_session::session::event_sink::create_session_event_sink_with_cancellation`] always dispatches authored hooks right after writing
    //! the durable chunk — there is no separate low-level "publish only" entry point the way eve's
    //! `createSessionEventSink(...).emit()` bypasses `emitSubagentEventStep`'s own hook wiring, so
    //! "the event sink publishes $type without preparing hook or model context" has no adam
    //! counterpart; it is cited as eve-only in `docs/TEST-PARITY.md`. "fails hook context setup
    //! before publishing so a retry cannot duplicate the event" is a checkpoint-version guard that
    //! in adam lives one layer up, in `apply_agent_settled`
    //! (`adam-subagents/src/runtime.rs`) — already ported as the corrupted-checkpoint case at the
    //! end of `workflow_agent_invocation.rs`'s big dispatch/settle test.

    mod skill_event_isolation;

    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
    use adam_channel::adapter_context::AdapterContext;
    use adam_channel::{BoxError, BoxFuture};
    use adam_context::ContextContainer;
    use adam_context::keys::{SESSION_KEY, SESSION_TITLE_KEY, Session};
    use adam_definitions::hook::{HookDefinition, HookEventKey, HookHandler};
    use adam_definitions::source_ref::ModuleSourceRef;
    use adam_protocol::{JsonObject, SessionTurn, SubagentCalledData, SubagentCompletedData};
    use adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle;
    use adam_runtime::graph::ResolvedRuntimeAgentNode;
    use adam_runtime::hook_registry::{RuntimeHookRegistry, create_runtime_hook_registry};
    use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY, CompiledBundle};
    use adam_runtime::types::ResolvedHookDefinition;
    use adam_workflow::{MemoryStore, RunWritable, WorldStore};

    use super::*;

    async fn bundle_with_hook_registry(registry: RuntimeHookRegistry) -> CompiledBundle {
        let base = crate::test_support::bundle_with(None, None, Default::default()).await;
        let root = &base.node;
        let node = ResolvedRuntimeAgentNode {
            approval: None,
            session_usage_limit: root.session_usage_limit.clone(),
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
        expected_event: StreamEventBody,
    }

    impl AdapterBehavior for RecordingAdapter {
        fn event_types(&self) -> Vec<&'static str> {
            vec!["subagent.called", "subagent.completed"]
        }
        fn on_event<'a>(
            &'a self,
            event: &'a StreamEventBody,
            ctx: &'a AdapterContext,
        ) -> BoxFuture<'a, Result<(), BoxError>> {
            assert_eq!(event, &self.expected_event);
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
                "current": null, "initiator": null
            }))
            .unwrap(),
            parent: None,
            session_id: "parent".into(),
            turn: SessionTurn {
                id: "turn".into(),
                sequence: 0,
            },
        }
    }

    /// eve's `handler(kind)`: asserts the hook context, records its label, and either fails or
    /// mutates context so the caller can observe it survived the round trip.
    fn recording_hook(
        calls: Arc<Mutex<Vec<String>>>,
        label: &'static str,
        fails: bool,
        expected_event: StreamEventBody,
        writable: RunWritable,
    ) -> HookHandler {
        Arc::new(move |event, hook_ctx| {
            let calls = calls.clone();
            let expected_event = expected_event.clone();
            let writable = writable.clone();
            Box::pin(async move {
                assert_eq!(hook_ctx.session.session().id, "parent");
                assert_eq!(hook_ctx.session.session().auth, session().auth);
                assert_eq!(event.body, expected_event);
                assert_eq!(
                    writable.tail_index().await.unwrap(),
                    0,
                    "the event is durably appended before any subscriber runs"
                );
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

    fn called_event() -> StreamEventBody {
        StreamEventBody::SubagentCalled(SubagentCalledData {
            agent_id: None,
            call_id: "call".into(),
            name: "research".into(),
            tool_name: "research".into(),
            session_id: "parent".into(),
            child_session_id: "child".into(),
            child_stream_path: "/child".into(),
            workflow_id: "workflow".into(),
            turn_id: "turn".into(),
            sequence: 0,
            remote: None,
        })
    }

    /// The upstream called/completed × typed/wildcard/both × success/failure table.
    /// Native RunWritable has no JS writer lock; a subsequent append proves it remains usable.
    #[tokio::test]
    async fn restores_parent_context_for_subagent_events() {
        for (event, subscription) in
            [called_event(), completed_event()]
                .into_iter()
                .flat_map(|event| {
                    ["typed", "wildcard", "both"].map(|subscription| (event.clone(), subscription))
                })
        {
            for fails in [false, true] {
                let label = format!(
                    "event={} subscription={subscription} fails={fails}",
                    event.event_type()
                );
                let calls = Arc::new(Mutex::new(Vec::new()));
                let store = Arc::new(MemoryStore::new());
                let writable = RunWritable::new(store.clone(), "run-1".into(), None);
                let mut events: BTreeMap<HookEventKey, HookHandler> = BTreeMap::new();
                if subscription != "wildcard" {
                    events.insert(
                        HookEventKey::Event(event.event_type()),
                        recording_hook(
                            calls.clone(),
                            "typed",
                            fails,
                            event.clone(),
                            writable.clone(),
                        ),
                    );
                }
                if subscription != "typed" {
                    events.insert(
                        HookEventKey::Wildcard,
                        recording_hook(
                            calls.clone(),
                            "wildcard",
                            fails,
                            event.clone(),
                            writable.clone(),
                        ),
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
                container.set(&adam_context::keys::AUTH_KEY, None);
                container.set(&adam_context::keys::SESSION_ID_KEY, "parent".to_string());
                assert!(container.get(&SESSION_KEY).is_none());
                let serialized = serialize_context(&container).unwrap();
                assert_eq!(
                    serialized.get(adam_context::keys::AUTH_KEY.name()),
                    Some(&serde_json::Value::Null)
                );
                assert!(!serialized.contains_key(SESSION_KEY.name()));
                let container = adam_context::deserialize_context(serialized).await.unwrap();
                let state = serde_json::json!({ "eve.harness.emission": {
                    "sessionStarted": true, "sequence": 0, "stepIndex": 0, "turnId": "turn"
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
                            expected_event: event.clone(),
                        }),
                    ),
                );
                container.set(&BUNDLE_KEY, bundle);

                let before = writable.tail_index().await.expect("tail index");
                let result =
                    emit_subagent_event(container, "parent", writable.clone(), event.clone()).await;
                let after = writable.tail_index().await.expect("tail index");
                assert_eq!(after - before, 1, "{label}: exactly one chunk is written");
                let chunks = store
                    .stream_chunks("run-1", writable.name(), 0, 2)
                    .await
                    .unwrap();
                assert_eq!(chunks.chunks.len(), 1, "{label}");
                let published: adam_protocol::StreamEvent =
                    serde_json::from_slice(&chunks.chunks[0]).unwrap();
                assert_eq!(
                    published.body, event,
                    "{label}: exact event payload reaches the stream"
                );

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
                    let probe = b"after-hook-failure\n".to_vec();
                    assert_eq!(writable.write(probe.clone()).await.unwrap(), 1, "{label}");
                    let appended = store
                        .stream_chunks("run-1", writable.name(), 1, 1)
                        .await
                        .unwrap();
                    assert_eq!(
                        appended.chunks[0].as_ref(),
                        probe.as_slice(),
                        "{label}: native writer remains usable"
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
                    assert_eq!(
                        context.get(CHANNEL_KEY.name()),
                        Some(&serde_json::json!({
                            "kind":"test", "state":{"delivered":true}
                        })),
                        "{label}: adapter state survives the returned context"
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
    #[tokio::test]
    async fn native_task_receipt_preserves_live_hook_cancellation_but_outcomes_cannot_cancel_later_turns()
     {
        for (phase, eligible) in [("receipt", true), ("receipt", false), ("outcome", false)] {
            let abort = adam_definitions::context::CancelToken::new();
            let calls = Arc::new(Mutex::new(Vec::new()));
            let hook_calls = calls.clone();
            let mut events: BTreeMap<HookEventKey, HookHandler> = BTreeMap::new();
            events.insert(
                HookEventKey::Event("action.result"),
                Arc::new(move |_, ctx| {
                    let calls = hook_calls.clone();
                    Box::pin(async move {
                        assert_eq!(ctx.session.session().turn.id, "turn");
                        assert_eq!(ctx.cancel().is_ok(), eligible);
                        calls.lock().unwrap().push("result");
                        Ok(())
                    })
                }),
            );
            let registry = create_runtime_hook_registry(&[ResolvedHookDefinition {
                slug: "task-result".into(),
                definition: Arc::new(HookDefinition { events }),
                source: ModuleSourceRef::new("hooks/task-result.rs", "hooks/task-result.rs"),
            }]);
            let bundle = bundle_with_hook_registry(registry).await;
            let mut container = ContextContainer::new();
            container.set(&adam_context::keys::AUTH_KEY, None);
            container.set(&adam_context::keys::SESSION_ID_KEY, "parent".into());
            let state = serde_json::json!({"eve.harness.emission":{"sessionStarted":true,"sequence":0,"stepIndex":0,"turnId":"turn"}});
            let mut container =
                crate::runtime::hydrate_event_context(container, state.as_object()).unwrap();
            container.set(&CHANNEL_KEY, ChannelAdapter::bare("test"));
            container.set(&BUNDLE_KEY, bundle);
            let event:StreamEventBody=serde_json::from_value(serde_json::json!({"type":"action.result","data":{
                "task":{"kind":"tool","sessionId":"parent","turnId":"turn","callId":"call","taskId":"task","ownerTurnId":"turn","ownerCallId":"call","phase":phase},
                "result":{"kind":"tool-result","callId":"call","toolName":"research","output":null},
                "turnId":"turn","stepIndex":0,"sequence":0,"status":"completed"
            }})).unwrap();
            let binding = if eligible {
                HookTurnCancellation::Active {
                    turn_id: "turn".into(),
                    abort: abort.clone(),
                }
            } else {
                HookTurnCancellation::Ineligible
            };
            emit_subagent_event_with_cancellation(container, "parent", writable(), event, binding)
                .await
                .unwrap();
            assert_eq!(abort.is_cancelled(), eligible);
            assert_eq!(calls.lock().unwrap().len(), 1);
        }
    }

    struct SourceClosureAdapter {
        fail: bool,
        seen: Arc<Mutex<Vec<Option<String>>>>,
    }
    impl AdapterBehavior for SourceClosureAdapter {
        fn event_types(&self) -> Vec<&'static str> {
            vec!["input.resolved"]
        }
        fn on_event<'a>(
            &'a self,
            _: &'a StreamEventBody,
            ctx: &'a AdapterContext,
        ) -> BoxFuture<'a, Result<(), BoxError>> {
            self.seen.lock().unwrap().push(ctx.input_source.clone());
            let fail = self.fail;
            Box::pin(async move {
                if fail {
                    Err(
                        adam_channel::adapter::ChannelBoundaryError::new("source closure refused")
                            .into(),
                    )
                } else {
                    Ok(())
                }
            })
        }
    }

    #[tokio::test]
    async fn source_aware_task_event_preserves_nested_source_through_hydration_and_failure() {
        for fail in [false, true] {
            let seen = Arc::new(Mutex::new(Vec::new()));
            let mut context = ContextContainer::new();
            context.set(&adam_context::keys::AUTH_KEY, None);
            context.set(&adam_context::keys::SESSION_ID_KEY, "parent".to_string());
            let context = adam_context::deserialize_context(serialize_context(&context).unwrap())
                .await
                .unwrap();
            let state = serde_json::json!({"eve.harness.emission":{"sessionStarted":true,"sequence":7,"stepIndex":2,"turnId":"parent-turn"}}).as_object().unwrap().clone();
            let mut context = crate::runtime::hydrate_event_context(context, Some(&state)).unwrap();
            context.set(
                &BUNDLE_KEY,
                bundle_with_hook_registry(RuntimeHookRegistry::default()).await,
            );
            context.set(
                &CHANNEL_KEY,
                ChannelAdapter::new(
                    "source-closure",
                    Some(JsonObject::new()),
                    Arc::new(SourceClosureAdapter {
                        fail,
                        seen: seen.clone(),
                    }),
                ),
            );
            let event: StreamEventBody = serde_json::from_value(serde_json::json!({"type":"input.resolved","data":{
                "sequence":3,"stepIndex":1,"turnId":"original-child-turn","resolutions":[{"requestId":"old","kind":"question","outcome":"ignored"}]
            }})).unwrap();
            let source =
                serde_json::json!(["relay", "actual-child", Some("native-workflow-source")])
                    .to_string();
            let result = emit_subagent_event_with_source(
                context,
                "parent",
                writable(),
                event,
                HookTurnCancellation::Ineligible,
                Some(source.clone()),
            )
            .await;
            assert_eq!(result.is_err(), fail);
            assert_eq!(*seen.lock().unwrap(), vec![Some(source)]);
        }
    }
}
