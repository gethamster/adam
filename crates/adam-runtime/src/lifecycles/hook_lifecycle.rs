//! Authored stream-event hook fan-out (`context/hook-lifecycle.ts`,
//! `context/hook-lifecycle.integration.test.ts`).
//!
//! Errors propagate: the harness error paths convert them into the recoverable `turn.failed`
//! cascade. A failure raised while dispatching `turn.started` or `step.started` is wrapped as
//! [`HarnessError::BoundaryHook`] (eve's `BoundaryHookError`) so the tool loop can recover the
//! turn instead of failing the session.

use std::sync::Arc;

use adam_context::callback_context::build_callback_context_from;
use adam_context::keys::CONTINUATION_TOKEN_KEY;
use adam_context::{ContextReaderExt, SharedContext, scoped};
use adam_definitions::context::SessionContext;
use adam_definitions::hook::{HookAgentInfo, HookChannelInfo, HookContext};
use adam_harness::error::{HarnessError, HarnessResult};
use adam_protocol::StreamEvent;

use crate::hook_registry::RuntimeHookRegistry;
use crate::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};

/// Inputs to [`dispatch_stream_event_hooks`].
pub struct DispatchStreamEventHooksInput<'a> {
    pub ctx: &'a SharedContext,
    pub registry: &'a RuntimeHookRegistry,
    pub event: &'a StreamEvent,
}

/// Fans one runtime stream event out to every matching subscriber.
pub async fn dispatch_stream_event_hooks(
    input: DispatchStreamEventHooksInput<'_>,
) -> HarnessResult<()> {
    let subscribers = input.registry.subscribers(input.event.event_type());
    if subscribers.is_empty() {
        return Ok(());
    }
    let parts = build_hook_context_parts(input.ctx)?;
    for entry in subscribers {
        let handler = entry.handler.clone();
        let event = input.event.clone();
        let outcome = scoped(input.ctx.clone(), handler(event, parts.build())).await;
        if let Err(error) = outcome {
            let error = HarnessError::from_box(error);
            return Err(match input.event.event_type() {
                "turn.started" | "step.started" => HarnessError::boundary_hook(error),
                _ => error,
            });
        }
    }
    Ok(())
}

/// The reusable pieces of the [`HookContext`] surfaced to each handler. `HookContext` itself is
/// not `Clone` (its session handle is a trait object), so it is rebuilt per subscriber.
struct HookContextParts {
    session: Arc<dyn SessionContext>,
    agent_name: String,
    node_id: Option<String>,
    kind: Option<String>,
    continuation_token: Option<String>,
}

impl HookContextParts {
    fn build(&self) -> HookContext {
        HookContext {
            session: self.session.clone(),
            agent: HookAgentInfo {
                name: self.agent_name.clone(),
                node_id: self.node_id.clone(),
            },
            channel: HookChannelInfo {
                kind: self.kind.clone(),
                continuation_token: self.continuation_token.clone(),
            },
        }
    }
}

/// Builds the [`HookContext`] surfaced to one handler.
fn build_hook_context_parts(ctx: &SharedContext) -> HarnessResult<HookContextParts> {
    let guard = ctx.lock();
    let bundle = guard
        .require(&BUNDLE_KEY)
        .map_err(HarnessError::Context)?
        .clone();
    let kind = guard.get(&CHANNEL_KEY).map(|adapter| adapter.kind.clone());
    let continuation_token = guard.get(&CONTINUATION_TOKEN_KEY).cloned();
    let callback_ctx = build_callback_context_from(&*guard).map_err(HarnessError::Context)?;
    let turn_agent = bundle.turn_agent();
    Ok(HookContextParts {
        session: Arc::new(callback_ctx) as Arc<dyn SessionContext>,
        agent_name: turn_agent.id.clone(),
        node_id: bundle.node_id.clone(),
        kind,
        continuation_token,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::ContextContainer;
    use adam_context::keys::{CONTINUATION_TOKEN_KEY, SANDBOX_KEY, SESSION_ID_KEY, SESSION_KEY};
    use adam_context::sandbox_access::SandboxAccess;
    use adam_context::share;
    use adam_definitions::hook::{HookDefinition, HookEventKey, HookHandler};
    use adam_definitions::sandbox::{
        SandboxBackendSessionState, SandboxCommandResult, SandboxDeleteOptions,
        SandboxNetworkPolicy, SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions,
        SandboxRunOptions, SandboxSession,
    };
    use adam_definitions::skill::SkillHandle;
    use adam_definitions::{BoxError, BoxFuture};
    use adam_protocol::{SessionAuth, SessionTurn, StreamEventBody};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::hook_registry::create_runtime_hook_registry;
    use crate::lifecycles::test_support::minimal_compiled_bundle;
    use crate::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
    use crate::types::ResolvedHookDefinition;
    use adam_channel::adapter::ChannelAdapter;

    fn hook(slug: &str, events: &[(&str, HookHandler)]) -> ResolvedHookDefinition {
        let events: BTreeMap<HookEventKey, HookHandler> = events
            .iter()
            .map(|(key, handler)| {
                (
                    HookEventKey::parse(key).expect("known key"),
                    handler.clone(),
                )
            })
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

    fn build_ctx() -> SharedContext {
        let mut container = ContextContainer::new();
        container.set(&SESSION_ID_KEY, "session_test".to_string());
        container.set(
            &SESSION_KEY,
            adam_context::keys::Session {
                auth: SessionAuth::default(),
                parent: None,
                session_id: "session_test".into(),
                turn: SessionTurn {
                    id: "turn_0".into(),
                    sequence: 0,
                },
            },
        );
        container.set(&CONTINUATION_TOKEN_KEY, "test:continuation".to_string());
        container.set(&CHANNEL_KEY, ChannelAdapter::bare("mock"));
        container.set(&BUNDLE_KEY, Arc::new(minimal_compiled_bundle()));
        share(container)
    }

    #[tokio::test]
    async fn invokes_typed_then_wildcard_subscribers_and_propagates_errors() {
        let calls: Arc<parking_lot::Mutex<Vec<String>>> = Default::default();
        let typed_calls = Arc::clone(&calls);
        let wildcard_calls = Arc::clone(&calls);
        let registry = create_runtime_hook_registry(&[
            hook(
                "audit",
                &[(
                    "session.completed",
                    Arc::new(move |_event, hook_ctx| {
                        let calls = Arc::clone(&typed_calls);
                        Box::pin(async move {
                            assert_eq!(
                                hook_ctx.channel.continuation_token.as_deref(),
                                Some("test:continuation")
                            );
                            calls.lock().push("typed".to_string());
                            Ok(())
                        })
                    }),
                )],
            ),
            hook(
                "metrics",
                &[(
                    "*",
                    Arc::new(move |event, _hook_ctx| {
                        let calls = Arc::clone(&wildcard_calls);
                        Box::pin(async move {
                            calls
                                .lock()
                                .push(format!("wildcard:{}", event.event_type()));
                            Ok(())
                        })
                    }),
                )],
            ),
        ]);
        let ctx = build_ctx();

        dispatch_stream_event_hooks(DispatchStreamEventHooksInput {
            ctx: &ctx,
            registry: &registry,
            event: &StreamEventBody::SessionCompleted.stamp(None),
        })
        .await
        .unwrap();
        assert_eq!(*calls.lock(), vec!["typed", "wildcard:session.completed"]);

        let broken_registry = create_runtime_hook_registry(&[hook(
            "broken",
            &[(
                "session.completed",
                Arc::new(|_event, _hook_ctx| Box::pin(async { Err("event hook boom".into()) })),
            )],
        )]);
        let error = dispatch_stream_event_hooks(DispatchStreamEventHooksInput {
            ctx: &ctx,
            registry: &broken_registry,
            event: &StreamEventBody::SessionCompleted.stamp(None),
        })
        .await
        .unwrap_err();
        assert!(error.to_string().contains("event hook boom"));
    }

    #[tokio::test]
    async fn identifies_an_authored_turn_started_rejection_for_turn_recovery() {
        identifies_an_authored_rejection_for_turn_recovery(
            crate::lifecycles::test_support::turn_started(0),
        )
        .await;
    }

    #[tokio::test]
    async fn identifies_an_authored_step_started_rejection_for_turn_recovery() {
        identifies_an_authored_rejection_for_turn_recovery(
            crate::lifecycles::test_support::step_started("turn_0", 0),
        )
        .await;
    }

    async fn identifies_an_authored_rejection_for_turn_recovery(event: StreamEventBody) {
        let registry = create_runtime_hook_registry(&[hook(
            "admission",
            &[(
                "*",
                Arc::new(|_event, _hook_ctx| Box::pin(async { Err("admission denied".into()) })),
            )],
        )]);
        let ctx = build_ctx();

        let error = dispatch_stream_event_hooks(DispatchStreamEventHooksInput {
            ctx: &ctx,
            registry: &registry,
            event: &event.stamp(None),
        })
        .await
        .unwrap_err();

        match error {
            HarnessError::BoundaryHook { message, cause } => {
                assert_eq!(message, "admission denied");
                assert!(cause.is_some());
            }
            other => panic!("expected a boundary-hook error, got {other:?}"),
        }
    }

    struct NoopSession;
    impl SandboxSession for NoopSession {
        fn id(&self) -> &str {
            "sbx"
        }
        fn resolve_path(&self, path: &str) -> String {
            format!("/workspace/{path}")
        }
        fn run(
            &self,
            _options: SandboxRunOptions,
        ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
            unreachable!("not exercised by this test")
        }
        fn spawn(
            &self,
            _options: adam_definitions::sandbox::SandboxSpawnOptions,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
            unreachable!("not exercised by this test")
        }
        fn read_file(
            &self,
            _path: &str,
        ) -> BoxFuture<
            '_,
            Result<
                Option<adam_definitions::BoxStream<'static, Result<bytes::Bytes, BoxError>>>,
                BoxError,
            >,
        > {
            unreachable!("not exercised by this test")
        }
        fn read_binary_file(
            &self,
            _path: &str,
        ) -> BoxFuture<'_, Result<Option<bytes::Bytes>, BoxError>> {
            unreachable!("not exercised by this test")
        }
        fn read_text_file(
            &self,
            _options: SandboxReadTextFileOptions,
        ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
            unreachable!("not exercised by this test")
        }
        fn write_file(
            &self,
            _path: &str,
            _data: adam_definitions::BoxStream<'static, Result<bytes::Bytes, BoxError>>,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            unreachable!("not exercised by this test")
        }
        fn write_binary_file(
            &self,
            _path: &str,
            _data: bytes::Bytes,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            unreachable!("not exercised by this test")
        }
        fn write_text_file(
            &self,
            _path: &str,
            _text: String,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            unreachable!("not exercised by this test")
        }
        fn remove_path(
            &self,
            _options: SandboxRemovePathOptions,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            unreachable!("not exercised by this test")
        }
        fn set_network_policy(
            &self,
            _policy: SandboxNetworkPolicy,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            unreachable!("not exercised by this test")
        }
    }

    #[derive(Default)]
    struct DeletableSandbox {
        deletions: AtomicUsize,
    }

    impl SandboxAccess for DeletableSandbox {
        fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
            unreachable!("not exercised by this test")
        }
        fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
            Box::pin(async { Ok(Some(Arc::new(NoopSession) as Arc<dyn SandboxSession>)) })
        }
        fn supports_delete(&self) -> bool {
            true
        }
        fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
            self.deletions.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
        fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            unreachable!("not exercised by this test")
        }
        fn skill_handle(&self, _identifier: &str) -> Box<dyn SkillHandle> {
            unreachable!("not exercised by this test")
        }
    }

    #[tokio::test]
    async fn can_delete_the_runtime_sandbox_from_a_session_completed_hook() {
        let sandbox = Arc::new(DeletableSandbox::default());
        let registry = create_runtime_hook_registry(&[hook(
            "cleanup",
            &[(
                "session.completed",
                Arc::new(|_event, hook_ctx| {
                    Box::pin(async move {
                        let live = hook_ctx.session.get_sandbox().await?;
                        live.delete(SandboxDeleteOptions::default()).await?;
                        Ok(())
                    })
                }),
            )],
        )]);
        let ctx = build_ctx();
        ctx.lock()
            .set(&SANDBOX_KEY, Arc::clone(&sandbox) as Arc<dyn SandboxAccess>);

        dispatch_stream_event_hooks(DispatchStreamEventHooksInput {
            ctx: &ctx,
            registry: &registry,
            event: &StreamEventBody::SessionCompleted.stamp(None),
        })
        .await
        .unwrap();

        assert_eq!(sandbox.deletions.load(Ordering::SeqCst), 1);
    }
}
