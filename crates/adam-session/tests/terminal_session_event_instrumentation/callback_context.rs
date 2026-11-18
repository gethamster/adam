//! Authored terminal callbacks receive the restored session projection, never a public dump.

use super::*;
use adam_channel::define_channel::{ChannelDefinition, ChannelEvents, define_channel};
use adam_channel::runtime::Runtime;
use adam_context::emission_state::{HARNESS_EMISSION_STATE_KEY, HarnessEmissionState};
use adam_context::keys::{AUTH_KEY, INITIATOR_AUTH_KEY, SESSION_KEY};
use adam_definitions::context::{SessionContext, SessionInfo};
use adam_harness::types::HarnessSession;
use adam_protocol::{RunMode, SessionAuthContext};
use adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle;
use adam_runtime::runtime_context_keys::CHANNEL_KEY;
use adam_runtime::runtime_session::{RuntimeSession, get_active_runtime_session};
use adam_session::child_session_runtime::RootOnlyChildSessionRuntime;
use adam_session::durable_session_store::create_durable_session_state;
use adam_session::session::finalization::{
    SessionFinalizationContext, SessionTerminalOutcome, finalize_session,
};
use adam_session::workflow_runtime::{SessionRuntime as DurableRuntime, SessionRuntimeConfig};
use futures::TryStreamExt;

/// The binary's installer lock also protects its compiled constructor registry replacement.
struct RestoredChannel {
    runtime: Arc<RuntimeSession>,
    source_key: String,
    cache_key: String,
    previous: Arc<CompiledRuntimeAgentBundle>,
}

impl Drop for RestoredChannel {
    fn drop(&mut self) {
        self.runtime.evict_bundle(&self.source_key, &self.cache_key);
        self.runtime
            .bundle_slot(&self.source_key, &self.cache_key)
            .set(self.previous.clone())
            .unwrap();
    }
}

async fn install_authored_channel(
    observed: Arc<Mutex<Vec<(String, SessionInfo)>>>,
) -> RestoredChannel {
    let completed = observed.clone();
    let channel = define_channel(
        ChannelDefinition::<SessionInfo>::new(Vec::new())
            .kind_hint("terminal-context-fixture")
            .context(|_, session| {
                let guard = session.context().lock();
                // The projection is transient even though the auth seeds are privately durable.
                assert!(guard.get(&SESSION_KEY).is_some());
                assert!(!adam_context::serialize_context(&guard)?.contains_key(SESSION_KEY.name()));
                Ok(adam_context::build_callback_context_from(&*guard)?
                    .session()
                    .clone())
            })
            .events(
                ChannelEvents::default()
                    .session_completed(move |_, channel, ctx| {
                        let completed = completed.clone();
                        async move {
                            assert_eq!(ctx.session(), &*channel.channel);
                            completed
                                .lock()
                                .push(("session.completed".into(), ctx.session().clone()));
                            Ok(())
                        }
                    })
                    .session_failed(move |_, channel| {
                        let observed = observed.clone();
                        async move {
                            observed
                                .lock()
                                .push(("session.failed".into(), (*channel.channel).clone()));
                            Ok(())
                        }
                    }),
            ),
    );
    let source = RuntimeCompiledArtifactsSource::bundled();
    let previous =
        adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(&source, None)
            .await
            .unwrap();
    let mut adapters = (*previous.adapter_registry).clone();
    adapters
        .adapters_by_kind
        .insert(channel.adapter.kind.clone(), channel.adapter.clone());
    let replacement = Arc::new(CompiledRuntimeAgentBundle {
        adapter_registry: Arc::new(adapters),
        compiled_artifacts_source: previous.compiled_artifacts_source.clone(),
        graph: previous.graph.clone(),
        module_map: previous.module_map.clone(),
        node_id: previous.node_id.clone(),
        node: previous.node.clone(),
    });
    let runtime = get_active_runtime_session();
    let source_key = source.cache_key();
    let cache_key = adam_runtime::loaders::resolve_runtime_compiled_artifacts_versioned_cache_key(
        &runtime, &source,
    );
    runtime.evict_bundle(&source_key, &cache_key);
    runtime
        .bundle_slot(&source_key, &cache_key)
        .set(replacement)
        .unwrap();
    RestoredChannel {
        runtime,
        source_key,
        cache_key,
        previous,
    }
}

fn principal(name: &str) -> SessionAuthContext {
    serde_json::from_value(json!({
        "authenticator": "private-terminal-authenticator",
        "issuer": "private-terminal-issuer",
        "principalId": name,
        "principalType": "user",
        "subject": format!("private-subject-{name}"),
        "attributes": {"credential": "private-terminal-attribute", "groups": ["one", "two"]}
    }))
    .unwrap()
}

/// Missing, current-only, explicit-null initiator and distinct initiating principals.
fn auth_cases() -> Vec<(
    Option<SessionAuthContext>,
    Option<Option<SessionAuthContext>>,
)> {
    vec![
        (None, None),
        (Some(principal("current")), None),
        (Some(principal("current")), Some(None)),
        (
            Some(principal("current")),
            Some(Some(principal("initiator"))),
        ),
    ]
}

fn emission_cases() -> Vec<(HarnessEmissionState, SessionTurn)> {
    vec![
        (
            HarnessEmissionState::default(),
            SessionTurn {
                id: "turn_0".into(),
                sequence: 0,
            },
        ),
        (
            HarnessEmissionState {
                session_started: true,
                sequence: 4,
                ..Default::default()
            },
            SessionTurn {
                id: "turn_3".into(),
                sequence: 3,
            },
        ),
        (
            HarnessEmissionState {
                session_started: true,
                sequence: 7,
                turn_id: "native-open-turn".into(),
                ..Default::default()
            },
            SessionTurn {
                id: "native-open-turn".into(),
                sequence: 7,
            },
        ),
    ]
}

async fn terminal_case(
    run_id: &str,
    current: Option<SessionAuthContext>,
    initiator: Option<Option<SessionAuthContext>>,
    emission: HarnessEmissionState,
    failed: bool,
    expected_turn: SessionTurn,
) {
    let parent = current.as_ref().map(|_| SessionParent {
        call_id: "parent-call".into(),
        root_session_id: "root-session".into(),
        session_id: "parent-session".into(),
        turn: SessionTurn {
            id: "parent-turn".into(),
            sequence: 9,
        },
    });
    let (mut context, _) = serialized_context(parent.clone()).await;
    context.insert(SESSION_ID_KEY.name().into(), json!(run_id));
    // Actual ChannelCodec restoration reattaches the defined channel's constructor.
    context.insert(
        CHANNEL_KEY.name().into(),
        json!({"kind": "terminal-context-fixture", "state": {}}),
    );
    if let Some(current) = current.as_ref() {
        context.insert(AUTH_KEY.name().into(), json!(current));
    }
    if let Some(initiator) = initiator.as_ref() {
        context.insert(INITIATOR_AUTH_KEY.name().into(), json!(initiator));
    }
    let observed = Arc::new(Mutex::new(Vec::new()));
    let _channel = install_authored_channel(observed.clone()).await;
    let mut session = HarnessSession {
        session_id: run_id.into(),
        ..Default::default()
    };
    session.state = Some(
        [(HARNESS_EMISSION_STATE_KEY.into(), json!(emission))]
            .into_iter()
            .collect(),
    );
    let state = create_durable_session_state(&session);
    let (engine, result) = support::run_ctx(run_id, move |ctx| {
        let context = context.clone();
        let state = state.clone();
        async move {
            let outcome = if failed {
                SessionTerminalOutcome::Failed {
                    error: json!({"name": "Error", "message": "owned terminal failure"}),
                    // This is instrumentation correlation, not callback turn coordinates.
                    turn_id: Some("instrumentation-turn-only".into()),
                }
            } else {
                SessionTerminalOutcome::Expired
            };
            finalize_session(
                &outcome,
                SessionFinalizationContext {
                    ctx: &ctx,
                    caller: None,
                    serialized_context: &context,
                    session_state: Some(&state),
                    mode: RunMode::Conversation,
                    session_writable: &ctx.writable(None),
                    children: &RootOnlyChildSessionRuntime,
                    children_terminated: true,
                },
            )
            .await
            .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            Ok(json!(null))
        }
    })
    .await;
    result.unwrap();
    let expected = SessionInfo {
        id: run_id.into(),
        auth: adam_protocol::SessionAuth {
            initiator: initiator.flatten().or_else(|| current.clone()),
            current,
        },
        turn: expected_turn,
        parent,
    };
    assert_eq!(
        *observed.lock(),
        vec![(
            if failed {
                "session.failed"
            } else {
                "session.completed"
            }
            .into(),
            expected
        )],
        "the actual authored callback must execute with the complete native session projection"
    );
    let runtime = DurableRuntime::new(engine.clone(), SessionRuntimeConfig::default());
    let snapshot = runtime
        .get_event_snapshot(run_id, Default::default())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(snapshot.len(), 1);
    let public = serde_json::to_string(&snapshot).unwrap();
    for private in [
        "private-terminal-issuer",
        "private-terminal-attribute",
        "private-subject",
        "parent-call",
    ] {
        assert!(
            !public.contains(private),
            "callback context must not be dumped in public history"
        );
    }
    assert!(
        engine
            .store()
            .stream_info(run_id, "default")
            .await
            .unwrap()
            .done
    );
}

#[tokio::test]
async fn authored_completion_gets_native_last_turn_or_turn_zero_and_private_auth() {
    let _guard = INSTALLER_LOCK.lock().await;
    adam_session::reset_session_instrumentation();
    for (index, (current, initiator)) in auth_cases().into_iter().enumerate() {
        for (turn, (emission, expected)) in emission_cases().into_iter().enumerate() {
            terminal_case(
                &format!("completed-context-{index}-{turn}"),
                current.clone(),
                initiator.clone(),
                emission,
                false,
                expected,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn authored_failure_context_uses_turn_zero_without_native_callback_coordinates() {
    let _guard = INSTALLER_LOCK.lock().await;
    adam_session::reset_session_instrumentation();
    for (index, (current, initiator)) in auth_cases().into_iter().enumerate() {
        terminal_case(
            &format!("failed-context-{index}"),
            current,
            initiator,
            emission_cases().remove(1).0,
            true,
            SessionTurn {
                id: "turn_0".into(),
                sequence: 0,
            },
        )
        .await;
    }
}
