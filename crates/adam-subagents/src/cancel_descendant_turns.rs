//! Cancelling every running delegated child (`execution/cancel-descendant-turns-step.ts`).
//!
//! A local turn-owned handle is cancelled through its node's child runtime; a remote handle
//! through the resolved remote agent's cancel route, at the URL the child actually dispatched to
//! (not the registry's, which may point at a newer deployment). Both kinds retry through
//! transient contention (a queue wake, a hook-claim race, a not-yet-adopted child) before logging
//! loudly: a silently dropped cancel leaves the child running to completion with no trace of why.
//! Every handle cancels independently and in parallel, so one failure never blocks another.

use std::collections::HashSet;
use std::future::Future;
use std::time::Duration;

use adam_channel::runtime::RuntimeExt;
use adam_context::{ContextReaderExt, deserialize_context};
use adam_harness::coordination::get_pending_coordination_batch;
use adam_harness::handles::query::read_agent_handles;
use adam_harness::handles::store::{AgentAddress, AgentHandle};
use adam_protocol::{CancelCommand, CancelTurnResult, JsonObject};
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_runtime::subagent_registry::RuntimeSubagentRegistry;
use adam_session::durable_session_store::DurableSessionState;
use adam_session::error::SessionResult;
use adam_tasks::workflow_tool_runs::get_blocking_workflow_tool_runs;

use crate::child_runtime::ChildRuntimeFactory;
use crate::http::RemoteHttp;
use crate::remote_dispatch::{
    cancel_remote_agent_turn, is_retryable_remote_agent_cancel_error,
    resolve_remote_agent_for_action,
};

// Retry through transient world contention (queue wakes, hook-claim conflicts, a child not yet
// adopted), then log loudly: a silently dropped cancel leaves the child running to completion
// with no trace of why.
const CANCEL_ATTEMPTS: u32 = 8;
const CANCEL_RETRY_INITIAL_DELAY: Duration = Duration::from_millis(250);
const CANCEL_RETRY_MAX_DELAY: Duration = Duration::from_millis(1_500);

/// What a remote cancel resolves against: the compiled bundle's subagent registry plus the
/// context a dynamic remote selection is read from.
struct RemoteCancelContext<'a> {
    bundle: &'a adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle,
    bindings: Option<crate::ChildBindingLog>,
    parent_session_id: &'a str,
    registry: &'a RuntimeSubagentRegistry,
}

/// Cancels every descendant turn this session's handle store still shows running, plus every
/// task-owned handle claimed by a workflow tool run still blocking the turn.
pub async fn cancel_descendant_turns(
    engine: Option<&adam_workflow::Engine>,
    runtimes: &dyn ChildRuntimeFactory,
    http: &dyn RemoteHttp,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
) -> SessionResult<()> {
    cancel_descendants(
        engine,
        runtimes,
        http,
        serialized_context,
        session_state,
        false,
    )
    .await
}

/// Clear uses the same targets and retry budget, but a failed request is not cleanup success.
pub async fn cancel_descendant_turns_for_clear(
    engine: Option<&adam_workflow::Engine>,
    runtimes: &dyn ChildRuntimeFactory,
    http: &dyn RemoteHttp,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
) -> SessionResult<()> {
    let handles =
        adam_harness::handles::store::get_agent_handle_store(session_state.session_state())
            .map_err(|e| adam_session::error::SessionError::message(e.to_string()))?;
    if handles.is_some_and(|store| {
        store
            .handles
            .iter()
            .any(|handle| matches!(handle, AgentHandle::Reserved { .. }))
    }) {
        return Err(adam_session::error::SessionError::message(
            "A reserved child invocation has no verifiable cleanup address.",
        ));
    }
    get_blocking_workflow_tool_runs(session_state.session_state(), None)
        .map_err(|e| adam_session::error::SessionError::message(e.to_string()))?;
    cancel_descendants(
        engine,
        runtimes,
        http,
        serialized_context,
        session_state,
        true,
    )
    .await
}

async fn cancel_descendants(
    engine: Option<&adam_workflow::Engine>,
    runtimes: &dyn ChildRuntimeFactory,
    http: &dyn RemoteHttp,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    strict: bool,
) -> SessionResult<()> {
    let handles = running_handles(session_state, strict);
    let has_remote = handles
        .iter()
        .any(|handle| handle.address().is_some_and(AgentAddress::is_remote));

    let deserialized = if has_remote {
        Some(deserialize_context(serialized_context.clone()).await)
    } else {
        None
    };
    let remote = match &deserialized {
        None => None,
        Some(Err(error)) => Some(Err(error.to_string())),
        Some(Ok(ctx)) => Some(match ctx.get(&BUNDLE_KEY) {
            Some(bundle) => Ok(RemoteCancelContext {
                bundle: bundle.as_ref(),
                bindings: engine.and_then(|engine| {
                    crate::child_binding::ChildBindingLog::for_parent(
                        engine,
                        &session_state.session_id,
                    )
                    .ok()
                }),
                parent_session_id: &session_state.session_id,
                registry: bundle.subagent_registry(),
            }),
            None => Err("The session context is missing its bundle.".to_string()),
        }),
    };

    let results = cancel_running_handles(&handles, runtimes, http, remote.as_ref(), strict).await;
    if strict {
        for result in results {
            result?;
        }
    }
    Ok(())
}

/// Cancels every handle in `handles` in parallel: local through `runtimes`, remote through
/// `remote` (only ever consulted when a remote handle exists).
async fn cancel_running_handles(
    handles: &[AgentHandle],
    runtimes: &dyn ChildRuntimeFactory,
    http: &dyn RemoteHttp,
    remote: Option<&Result<RemoteCancelContext<'_>, String>>,
    strict: bool,
) -> Vec<SessionResult<()>> {
    futures::future::join_all(handles.iter().map(|handle| async {
        match handle.address() {
            Some(address) if address.is_remote() => {
                cancel_remote_descendant(handle, address, http, remote, strict).await
            }
            Some(address) => cancel_local_descendant(handle, address, runtimes, strict).await,
            None => Ok(()),
        }
    }))
    .await
}

/// The handles [`cancel_descendant_turns`] cancels: turn-owned running handles, plus task-owned
/// claimed handles whose owner is a workflow tool run still blocking the turn (eve's
/// `RunningAgentHandle` filter).
fn running_handles(session_state: &DurableSessionState, strict: bool) -> Vec<AgentHandle> {
    let state = session_state.session_state();
    let turn_id = get_pending_coordination_batch(state)
        .map(|batch| batch.event.turn_id)
        .or_else(|| {
            session_state
                .emission_state
                .turn_id
                .is_empty()
                .then(|| {
                    adam_tasks::workflow_tool_runs::get_unique_blocking_workflow_turn(state)
                        .ok()
                        .flatten()
                })
                .flatten()
        })
        .unwrap_or_else(|| session_state.emission_state.turn_id.clone());
    let workflow_owner_ids: HashSet<String> =
        get_blocking_workflow_tool_runs(state, if strict { None } else { Some(&turn_id) })
            .unwrap_or_default()
            .into_iter()
            .map(|run| run.address.run_id)
            .collect();
    read_agent_handles(state)
        .into_iter()
        .filter(|handle| match handle {
            AgentHandle::Running { .. } => true,
            AgentHandle::Claimed { owner_id, .. } => {
                strict || workflow_owner_ids.contains(owner_id)
            }
            _ => false,
        })
        .collect()
}

/// The call id a handle's owning operation recorded, for diagnostics.
fn handle_call_id(handle: &AgentHandle) -> Option<&str> {
    match handle {
        AgentHandle::Running { operation, .. } => Some(operation.call_id()),
        AgentHandle::Claimed { call_id, .. } => call_id.as_deref(),
        _ => None,
    }
}

async fn cancel_local_descendant(
    handle: &AgentHandle,
    address: &AgentAddress,
    runtimes: &dyn ChildRuntimeFactory,
    strict: bool,
) -> SessionResult<()> {
    let identity = handle.identity();
    let session_id = address.session_id().to_string();
    let runtime = runtimes.child_runtime(Some(&identity.node_id), None);
    let outcome = cancel_with_retry_policy(
        || {
            let runtime = runtime.clone();
            let session_id = session_id.clone();
            async move {
                runtime
                    .cancel_session(&session_id, CancelCommand::default())
                    .await
            }
        },
        |_error| false,
        strict,
    )
    .await;
    match outcome {
        Ok(CancelTurnResult::Accepted { .. }) if strict => {
            return Err(adam_session::error::SessionError::message(
                "The owned child cancellation was accepted but quiescence could not be verified.",
            ));
        }
        Ok(CancelTurnResult::Accepted { .. }) => {}
        Ok(final_status) => {
            tracing::warn!(
                agent_id = %identity.id,
                call_id = handle_call_id(handle),
                child_session_id = %session_id,
                final_status = ?final_status,
                "descendant cancel was never accepted; the child may run to completion"
            );
        }
        Err(error) => {
            tracing::error!(
                agent_id = %identity.id,
                call_id = handle_call_id(handle),
                child_session_id = %session_id,
                %error,
                "failed to cancel local descendant turn"
            );
            return Err(adam_session::error::SessionError::from_box(error));
        }
    }
    Ok(())
}

async fn cancel_remote_descendant(
    handle: &AgentHandle,
    address: &AgentAddress,
    http: &dyn RemoteHttp,
    remote: Option<&Result<RemoteCancelContext<'_>, String>>,
    strict: bool,
) -> SessionResult<()> {
    let identity = handle.identity();
    let AgentAddress::Remote {
        session_id,
        url,
        credential_resolver,
        ..
    } = address
    else {
        return Err(adam_session::error::SessionError::message(
            "The owned remote child address is unavailable.",
        ));
    };
    let remote_context = match remote {
        Some(Ok(context)) => context,
        Some(Err(message)) => {
            tracing::error!(
                agent_id = %identity.id,
                call_id = handle_call_id(handle),
                child_session_id = %session_id,
                error = %message,
                "failed to cancel remote descendant turn"
            );
            return Err(adam_session::error::SessionError::message(message.clone()));
        }
        None => {
            return Err(adam_session::error::SessionError::message(
                "The owned remote child context is unavailable.",
            ));
        }
    };
    let resolver_id = credential_resolver
        .as_ref()
        .and_then(|resolver| resolver.resolver_id.as_deref());
    let resolved = async {
        if crate::child_binding::is_dynamic_resolver(resolver_id) {
            let bindings = remote_context
                .bindings
                .as_ref()
                .ok_or_else(crate::child_binding::invalid)?;
            return crate::child_credentials::resolve_child_remote(
                remote_context.bundle,
                bindings,
                crate::child_credentials::ChildRemote {
                    parent_session_id: remote_context.parent_session_id,
                    child_session_id: session_id,
                    call_id: handle_call_id(handle),
                    name: &identity.name,
                    url,
                    resolver_id,
                    owner_node_id: Some(&remote_context.bundle.node.node_id),
                },
            )
            .await;
        }
        let remote = resolve_remote_agent_for_action(
            remote_context.registry,
            &identity.node_id,
            &identity.name,
        )
        .map_err(|_| crate::child_binding::invalid())?;
        if remote.url != *url {
            return Err(crate::child_binding::invalid());
        }
        Ok(remote)
    }
    .await;
    let remote_agent = match resolved {
        Ok(remote) => remote,
        Err(_) => {
            tracing::error!(agent_id = %identity.id, child_session_id = %session_id,
                "remote descendant opening could not be verified; cancellation was not dispatched");
            return Err(adam_session::error::SessionError::message(
                "The remote child opening could not be verified.",
            ));
        }
    };

    let outcome = cancel_with_retry_policy(
        || cancel_remote_agent_turn(http, &remote_agent, session_id, None, None, None, None),
        is_retryable_remote_agent_cancel_error,
        strict,
    )
    .await;
    match outcome {
        Ok(CancelTurnResult::Accepted { .. }) if strict => {
            return Err(adam_session::error::SessionError::message(
                "The owned child cancellation was accepted but quiescence could not be verified.",
            ));
        }
        Ok(CancelTurnResult::Accepted { .. }) => {}
        Ok(final_status) => {
            tracing::warn!(
                agent_id = %identity.id,
                call_id = handle_call_id(handle),
                child_session_id = %session_id,
                final_status = ?final_status,
                "remote descendant cancel was never accepted; the child may run to completion"
            );
        }
        Err(error) => {
            let diagnostic = if crate::child_binding::is_dynamic_resolver(resolver_id) {
                "The dynamic remote child cancellation failed.".to_string()
            } else {
                error.to_string()
            };
            tracing::error!(
                agent_id = %identity.id,
                call_id = handle_call_id(handle),
                child_session_id = %session_id,
                error = %diagnostic,
                "failed to cancel remote descendant turn"
            );
            return Err(adam_session::error::SessionError::from_box(Box::new(error)));
        }
    }
    Ok(())
}

/// Retries `request` up to [`CANCEL_ATTEMPTS`] times with exponential backoff: a successful but
/// not-yet-accepted result keeps retrying; a thrown error retries only while `should_retry_error`
/// allows it. The last attempt always returns, whatever it produced.
#[cfg(test)]
async fn cancel_with_retry<F, Fut, E>(
    request: F,
    should_retry_error: impl Fn(&E) -> bool,
) -> Result<CancelTurnResult, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<CancelTurnResult, E>>,
{
    cancel_with_retry_policy(request, should_retry_error, false).await
}

async fn cancel_with_retry_policy<F, Fut, E>(
    mut request: F,
    should_retry_error: impl Fn(&E) -> bool,
    strict: bool,
) -> Result<CancelTurnResult, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<CancelTurnResult, E>>,
{
    let mut delay = CANCEL_RETRY_INITIAL_DELAY;
    let mut last = CancelTurnResult::NoActiveTurn;
    for attempt in 1..=CANCEL_ATTEMPTS {
        match request().await {
            Ok(result) => {
                let accepted = matches!(result, CancelTurnResult::Accepted { .. });
                last = result;
                let complete = if strict { !accepted } else { accepted };
                if complete || attempt == CANCEL_ATTEMPTS {
                    return Ok(last);
                }
            }
            Err(error) => {
                if !should_retry_error(&error) || attempt == CANCEL_ATTEMPTS {
                    return Err(error);
                }
            }
        }
        // Not a durable workflow body: this retry loop runs inside the child-runtime tier's own
        // async task, outside any journaled workflow, so the determinism ban doesn't apply.
        #[allow(clippy::disallowed_methods)]
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(CANCEL_RETRY_MAX_DELAY);
    }
    Ok(last)
}

#[cfg(test)]
mod tests {
    //! Port of eve's `execution/cancel-descendant-turns-step.test.ts`.
    //!
    //! eve's `cancelWorkflowToolRun` half of `Promise.all` (settling the owning workflow tool run
    //! itself, concurrently with signalling its owned handle) is already adam's
    //! `adam_session::child_session_steps::StepChildSessionRuntime::cancel_descendant_turns`,
    //! which `futures::join!`s that cancellation with this module's
    //! [`cancel_descendant_turns`]. So "signals owned children while their workflow is still
    //! unwinding" is ported here as the half this crate owns: a task-owned `claimed` handle whose
    //! owner is a workflow tool run still blocking the turn is treated as running (and signalled)
    //! even though its phase isn't `running`.
    //!
    //! None of eve's 9 cases are JS/npm/Vercel-only, so none are marked "adapted".

    use std::time::Duration;

    use adam_context::keys::DurableDynamicSubagentSelectionValue;
    use adam_context::{ContextContainer, DynamicRemoteAgentConfig};
    use adam_harness::handles::store::{AgentHandleStore, set_agent_handle_store};
    use adam_harness::types::HarnessSession;
    use adam_protocol::JsonObject;
    use adam_runtime::runtime_context_keys::BUNDLE_KEY;
    use adam_runtime::subagent_registry::{RuntimeRegisteredSubagent, RuntimeSubagentRegistry};
    use adam_runtime::types::{ResolvedRuntimeDelegationNode, ResolvedRuntimeRemoteAgentNode};
    use adam_session::durable_session_store::create_durable_session_state;
    use adam_tasks::workflow_tool_runs::{
        BlockingWorkflowToolRun, WorkflowToolRun, WorkflowToolRunAddress, WorkflowToolRunOrigin,
        register_workflow_tool_run,
    };
    use serde_json::json;

    use super::*;
    use crate::http::testing::FakeRemoteHttp;
    use crate::test_support::{RecordingRuntimes, bundle_with};

    fn local_running_handle() -> AgentHandle {
        serde_json::from_value(json!({
            "phase": "running",
            "identity": { "id": "ag_local:aaaaaaaaaaaa", "name": "local", "nodeId": "subagents/local" },
            "operation": { "kind": "start", "id": "op-local", "callId": "call-local", "parentTurnId": "turn_0" },
            "address": { "kind": "agent/local", "sessionId": "local-child", "continuationToken": "subagent:parent:call-local" },
        }))
        .expect("local running handle")
    }

    fn remote_running_handle() -> AgentHandle {
        serde_json::from_value(json!({
            "phase": "running",
            "identity": { "id": "ag_remote:bbbbbbbbbbbb", "name": "remote", "nodeId": "subagents/remote.ts" },
            "operation": { "kind": "start", "id": "op-remote", "callId": "call-remote", "parentTurnId": "turn_0" },
            "address": {
                "kind": "agent/remote",
                "sessionId": "remote-child",
                "url": "https://remote.example.com",
                "callbackBaseUrl": "https://parent.example.com",
            },
        }))
        .expect("remote running handle")
    }

    fn remote_registry() -> RuntimeSubagentRegistry {
        let mut registry = RuntimeSubagentRegistry::default();
        registry.subagents_by_node_id.insert(
            "subagents/remote.ts".into(),
            RuntimeRegisteredSubagent {
                definition: ResolvedRuntimeDelegationNode::Remote(ResolvedRuntimeRemoteAgentNode {
                    remote_protocol:
                        adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
                    name: "remote".into(),
                    node_id: "subagents/remote.ts".into(),
                    description: "Remote".into(),
                    auth: None,
                    forward_principal: false,
                    headers: None,
                    output_schema: None,
                    path: "/custom-create-path".into(),
                    tool: None,
                    url: "https://remote.example.com".into(),
                    source: adam_definitions::source_ref::ModuleSourceRef::new(
                        "src",
                        "agent/subagents/remote",
                    ),
                }),
                prepared: None,
            },
        );
        registry
    }

    /// A context whose bundle carries `registry`, and (when `dynamic` is set) a turn
    /// dynamic-remote selection for `subagents/remote.ts` (eve's `installRemoteRegistry`).
    ///
    /// Built as a live [`ContextContainer`] (like `tools/task_cancel.rs`'s own tests), not a
    /// round-tripped `serialized_context`: [`BUNDLE_KEY`]'s codec re-resolves a bundle from its
    /// artifact *source* on deserialize, so a registry spliced onto one in-memory bundle (as
    /// `bundle_with` does) cannot survive that round trip. [`cancel_running_handles`] is the seam
    /// [`cancel_descendant_turns`] hands an already-deserialized context to, so calling it
    /// directly here exercises the same dispatch logic without needing a real compiled artifact
    /// source for this registry.
    async fn context_with_registry(
        registry: RuntimeSubagentRegistry,
        dynamic: Option<DynamicRemoteAgentConfig>,
    ) -> ContextContainer {
        let mut ctx = ContextContainer::new();
        ctx.set(&adam_context::keys::SESSION_ID_KEY, "parent-session".into());
        ctx.set(&BUNDLE_KEY, bundle_with(None, None, registry).await);
        if let Some(remote_agent) = dynamic {
            let mut selections = indexmap::IndexMap::new();
            selections.insert(
                "subagents/remote.ts".to_string(),
                Some(DurableDynamicSubagentSelectionValue::Remote {
                    prepared: serde_json::Value::Null,
                    remote_agent,
                }),
            );
            ctx.set(
                &adam_context::keys::TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY,
                selections,
            );
        }
        ctx
    }

    /// [`RemoteCancelContext`] borrowing `ctx`'s bundle registry, for [`cancel_running_handles`].
    fn remote_cancel_context(ctx: &ContextContainer) -> Result<RemoteCancelContext<'_>, String> {
        let bundle = ctx.get(&BUNDLE_KEY).expect("a bundle was set");
        Ok(RemoteCancelContext {
            bundle: bundle.as_ref(),
            bindings: None,
            parent_session_id: "parent-session",
            registry: bundle.subagent_registry(),
        })
    }

    fn durable_state(handles: Vec<AgentHandle>) -> DurableSessionState {
        let state = set_agent_handle_store(
            None,
            &AgentHandleStore {
                handles,
                extra: Default::default(),
            },
        )
        .expect("handle store");
        create_durable_session_state(&HarnessSession {
            state: Some(state),
            ..HarnessSession::default()
        })
    }

    #[tokio::test]
    async fn cancels_every_running_local_and_remote_child_in_parallel() {
        let runtimes = RecordingRuntimes::new("unused", None);
        let http = FakeRemoteHttp::constant(
            200,
            json!({ "ok": true, "sessionId": "remote-child", "status": "accepted" }).to_string(),
        );
        let context = context_with_registry(remote_registry(), None).await;
        let remote = remote_cancel_context(&context);
        let handles = vec![local_running_handle(), remote_running_handle()];

        cancel_running_handles(&handles, &runtimes, &http, Some(&remote), false).await;

        assert_eq!(
            runtimes.runtime.dispatched.lock().unwrap().clone(),
            vec!["local-child".to_string()]
        );
        // The retained static opener agrees with the recorded child destination.
        // Its create path is not reused as the session cancellation route.
        let request = http.last_request().expect("a cancel request");
        assert!(
            request.url.starts_with("https://remote.example.com/"),
            "{}",
            request.url
        );
    }

    #[tokio::test]
    async fn a_changed_static_destination_cannot_replace_the_retained_remote_opener() {
        let runtimes = RecordingRuntimes::new("unused", None);
        let http = FakeRemoteHttp::constant(200, "{}");
        let mut registry = remote_registry();
        let ResolvedRuntimeDelegationNode::Remote(remote) = &mut registry
            .subagents_by_node_id
            .get_mut("subagents/remote.ts")
            .unwrap()
            .definition
        else {
            panic!("static remote fixture");
        };
        remote.url = "https://new-deployment.example.com".into();
        let context = context_with_registry(registry, None).await;
        let remote = remote_cancel_context(&context);

        cancel_running_handles(
            &[remote_running_handle()],
            &runtimes,
            &http,
            Some(&remote),
            false,
        )
        .await;

        assert!(
            http.requests().is_empty(),
            "drift must not dispatch with another destination's credentials"
        );
        assert!(runtimes.runtime.dispatched.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn signals_owned_children_while_their_workflow_is_still_unwinding() {
        let handle: AgentHandle = serde_json::from_value(json!({
            "phase": "claimed",
            "ownerId": "workflow",
            "operationId": "op",
            "identity": { "id": "ag_local:aaaaaaaaaaaa", "name": "local", "nodeId": "subagents/local" },
            "address": { "kind": "agent/local", "sessionId": "local-child", "continuationToken": "subagent:parent:call-local" },
        }))
        .expect("claimed handle");
        let mut state_map = set_agent_handle_store(
            None,
            &AgentHandleStore {
                handles: vec![handle],
                extra: Default::default(),
            },
        )
        .expect("handle store");
        state_map.insert(
            adam_context::emission_state::HARNESS_EMISSION_STATE_KEY.to_string(),
            serde_json::to_value(adam_context::emission_state::HarnessEmissionState {
                turn_id: "turn_0".into(),
                session_started: true,
                sequence: 0,
                step_index: 0,
                assistant_output_started: None,
            })
            .expect("serializes"),
        );
        state_map = register_workflow_tool_run(
            Some(&state_map),
            WorkflowToolRun::Blocking(BlockingWorkflowToolRun {
                call_id: "call".into(),
                tool_name: "research".into(),
                origin: WorkflowToolRunOrigin {
                    turn_id: "turn_0".into(),
                    step_index: 0,
                    extra: Default::default(),
                },
                address: WorkflowToolRunAddress {
                    run_id: "workflow".into(),
                    hook_token: "hook".into(),
                    extra: Default::default(),
                },
                extra: Default::default(),
            }),
        )
        .expect("registers the run")
        .expect("state changed");
        let state = create_durable_session_state(&HarnessSession {
            state: Some(state_map),
            ..HarnessSession::default()
        });

        let runtimes = RecordingRuntimes::new("unused", None);
        let http = FakeRemoteHttp::constant(500, "");
        cancel_descendant_turns(None, &runtimes, &http, &JsonObject::new(), &state)
            .await
            .expect("cancellation completes");

        assert_eq!(
            runtimes.runtime.dispatched.lock().unwrap().clone(),
            vec!["local-child".to_string()]
        );
    }

    #[tokio::test]
    async fn does_not_deserialize_remote_context_for_local_only_descendants() {
        let runtimes = RecordingRuntimes::new("unused", None);
        let http = FakeRemoteHttp::constant(500, "");
        // A malformed bundle entry would fail if the context were ever deserialized.
        let mut context = JsonObject::new();
        context.insert("eve.bundle".into(), json!("not-a-bundle"));
        let state = durable_state(vec![local_running_handle()]);

        let result = cancel_descendant_turns(None, &runtimes, &http, &context, &state).await;

        assert!(result.is_ok(), "{result:?}");
        assert_eq!(
            runtimes.runtime.dispatched.lock().unwrap().clone(),
            vec!["local-child".to_string()]
        );
    }

    #[tokio::test]
    async fn an_unbound_dynamic_child_never_borrows_the_current_selection() {
        let runtimes = RecordingRuntimes::new("unused", None);
        // A registry-only resolution would succeed against this endpoint; the dynamic selection
        // below points at credentials that can never resolve, so success here proves the
        // registry (not the dynamic selection) was used.
        let http = FakeRemoteHttp::constant(
            200,
            json!({ "ok": true, "sessionId": "remote-child", "status": "accepted" }).to_string(),
        );
        let context = context_with_registry(
            remote_registry(),
            Some(DynamicRemoteAgentConfig {
                remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
                description: "Selected remote.".into(),
                forward_principal: None,
                output_schema: None,
                path: "/eve/v1/session".into(),
                tool: None,
                url: "https://selected.example.com".into(),
            }),
        )
        .await;
        let remote = remote_cancel_context(&context);
        let mut handle = remote_running_handle();
        let resolver = crate::child_binding::dynamic_resolver_id(&handle.identity().node_id);
        if let AgentHandle::Running {
            address:
                AgentAddress::Remote {
                    credential_resolver,
                    ..
                },
            ..
        } = &mut handle
        {
            *credential_resolver = Some(adam_harness::handles::store::CredentialResolverRef {
                resolver_id: Some(resolver),
            });
        }
        cancel_running_handles(&[handle], &runtimes, &http, Some(&remote), false).await;

        // A live selection cannot replace the absent private opening record.
        assert!(http.requests().is_empty());
    }

    #[tokio::test]
    async fn skips_parked_handles_an_idle_child_has_no_turn_to_cancel() {
        let handle: AgentHandle = serde_json::from_value(json!({
            "phase": "parked",
            "lastStatus": "waiting",
            "identity": { "id": "ag_local:aaaaaaaaaaaa", "name": "local", "nodeId": "subagents/local" },
            "address": { "kind": "agent/local", "sessionId": "local-child", "continuationToken": "subagent:parent:call-local" },
        }))
        .expect("parked handle");
        let runtimes = RecordingRuntimes::new("unused", None);
        let http = FakeRemoteHttp::constant(500, "");
        let state = durable_state(vec![handle]);

        cancel_descendant_turns(None, &runtimes, &http, &JsonObject::new(), &state)
            .await
            .expect("cancellation completes");

        assert!(runtimes.runtime.dispatched.lock().unwrap().is_empty());
        assert!(http.requests().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn modern_receipts_stop_ordinary_cancel_but_preserve_strict_quiescence_probes() {
        let context = context_with_registry(remote_registry(), None).await;
        let remote = remote_cancel_context(&context);
        let handle = remote_running_handle();
        for (body, succeeds) in [
            (
                json!({"ok":true,"sessionId":"remote-child","deliveryId":"cancel-1"}),
                true,
            ),
            (
                json!({"ok":true,"sessionId":"other","deliveryId":"cancel-1"}),
                false,
            ),
            (
                json!({"ok":true,"sessionId":"remote-child","deliveryId":""}),
                false,
            ),
        ] {
            let http = FakeRemoteHttp::constant(200, body.to_string());
            let result = cancel_remote_descendant(
                &handle,
                handle.address().unwrap(),
                &http,
                Some(&remote),
                false,
            )
            .await;
            assert_eq!(result.is_ok(), succeeds);
            assert_eq!(
                http.requests().len(),
                1,
                "receipt parsing never triggers a repeat"
            );
        }
        let http = FakeRemoteHttp::responding({
            let calls = std::sync::atomic::AtomicUsize::new(0);
            move |_| {
                let body = if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    json!({"ok":true,"sessionId":"remote-child","deliveryId":"cancel-1"})
                } else {
                    json!({"ok":true,"status":"no_active_turn"})
                };
                Ok(crate::http::HttpResponse {
                    status: 200,
                    body: body.to_string(),
                })
            }
        });
        cancel_remote_descendant(
            &handle,
            handle.address().unwrap(),
            &http,
            Some(&remote),
            true,
        )
        .await
        .expect("strict cancellation still requires no-active proof");
        assert_eq!(http.requests().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn retries_no_active_turn_responses_during_the_child_adoption_window() {
        let runtimes = RecordingRuntimes::new("unused", None);
        runtimes
            .runtime
            .no_active_turn_then_accepted
            .lock()
            .unwrap()
            .insert("local-child".to_string(), 1);
        let http = FakeRemoteHttp::responding({
            let calls = std::sync::atomic::AtomicUsize::new(0);
            move |_request| {
                let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let body = if call == 0 {
                    json!({ "ok": true, "status": "no_active_turn" })
                } else {
                    json!({ "ok": true, "sessionId": "remote-child", "status": "accepted" })
                };
                Ok(crate::http::HttpResponse {
                    status: 200,
                    body: body.to_string(),
                })
            }
        });
        let context = context_with_registry(remote_registry(), None).await;
        let remote = remote_cancel_context(&context);
        let handles = vec![local_running_handle(), remote_running_handle()];

        cancel_running_handles(&handles, &runtimes, &http, Some(&remote), false).await;

        assert_eq!(runtimes.runtime.dispatched.lock().unwrap().len(), 2);
        assert_eq!(http.requests().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn contains_unexpected_local_failures_and_exhausted_remote_failures() {
        let runtimes = RecordingRuntimes::new("unused", None);
        runtimes
            .runtime
            .failing
            .lock()
            .unwrap()
            .push("local-child".into());
        let http = FakeRemoteHttp::responding(|_request| {
            Err(crate::http::HttpError::new("remote unavailable"))
        });
        let context = context_with_registry(remote_registry(), None).await;
        let remote = remote_cancel_context(&context);
        let handles = vec![local_running_handle(), remote_running_handle()];

        cancel_running_handles(&handles, &runtimes, &http, Some(&remote), false).await;

        // Local never retries a thrown error: one attempt only.
        assert_eq!(runtimes.runtime.dispatched.lock().unwrap().len(), 1);
        // Remote retries a transport error until CANCEL_ATTEMPTS is exhausted.
        assert_eq!(http.requests().len(), CANCEL_ATTEMPTS as usize);
    }

    #[tokio::test(start_paused = true)]
    async fn warns_loudly_when_a_descendant_cancel_is_never_accepted() {
        let runtimes = RecordingRuntimes::new("unused", None);
        runtimes
            .runtime
            .always_no_active_turn
            .lock()
            .unwrap()
            .insert("local-child".to_string());
        let http = FakeRemoteHttp::constant(500, "");
        let state = durable_state(vec![local_running_handle()]);

        cancel_descendant_turns(None, &runtimes, &http, &JsonObject::new(), &state)
            .await
            .expect("cancellation completes without accepting");

        assert_eq!(
            runtimes.runtime.dispatched.lock().unwrap().len(),
            CANCEL_ATTEMPTS as usize
        );
    }

    #[tokio::test]
    async fn treats_sessions_without_a_handle_store_as_having_no_descendants() {
        let runtimes = RecordingRuntimes::new("unused", None);
        let http = FakeRemoteHttp::constant(500, "");
        let state = create_durable_session_state(&HarnessSession::default());

        cancel_descendant_turns(None, &runtimes, &http, &JsonObject::new(), &state)
            .await
            .expect("cancellation completes");

        assert!(runtimes.runtime.dispatched.lock().unwrap().is_empty());
        assert!(http.requests().is_empty());
    }

    #[tokio::test]
    async fn retries_with_exponential_backoff_capped_at_the_max_delay() {
        let mut delay = CANCEL_RETRY_INITIAL_DELAY;
        let mut delays = vec![delay];
        for _ in 1..CANCEL_ATTEMPTS {
            delay = (delay * 2).min(CANCEL_RETRY_MAX_DELAY);
            delays.push(delay);
        }
        assert_eq!(
            delays,
            vec![
                Duration::from_millis(250),
                Duration::from_millis(500),
                Duration::from_millis(1_000),
                Duration::from_millis(1_500),
                Duration::from_millis(1_500),
                Duration::from_millis(1_500),
                Duration::from_millis(1_500),
                Duration::from_millis(1_500),
            ]
        );
    }
    #[tokio::test(start_paused = true)]
    async fn clear_requires_no_active_confirmation_after_accepted_cancellation() {
        let runtimes = RecordingRuntimes::new("unused", None);
        let http = FakeRemoteHttp::constant(500, "");
        let state = durable_state(vec![local_running_handle()]);
        // The fixture always returns Accepted: admission alone cannot erase parent history.
        assert!(
            cancel_descendant_turns_for_clear(None, &runtimes, &http, &JsonObject::new(), &state)
                .await
                .is_err()
        );
        assert_eq!(
            runtimes.runtime.dispatched.lock().unwrap().len(),
            CANCEL_ATTEMPTS as usize
        );
        runtimes
            .runtime
            .always_no_active_turn
            .lock()
            .unwrap()
            .insert("local-child".into());
        cancel_descendant_turns_for_clear(None, &runtimes, &http, &JsonObject::new(), &state)
            .await
            .expect("native no-active proof");
        assert_eq!(
            runtimes.runtime.dispatched.lock().unwrap().len(),
            CANCEL_ATTEMPTS as usize + 1
        );
    }

    #[tokio::test(start_paused = true)]
    async fn clear_propagates_failed_child_cleanup_instead_of_best_effort_success() {
        let runtimes = RecordingRuntimes::new("unused", None);
        runtimes
            .runtime
            .failing
            .lock()
            .unwrap()
            .push("local-child".into());
        let http = FakeRemoteHttp::constant(500, "");
        let state = durable_state(vec![local_running_handle()]);
        assert!(
            cancel_descendant_turns_for_clear(None, &runtimes, &http, &JsonObject::new(), &state)
                .await
                .is_err()
        );
        cancel_descendant_turns(None, &runtimes, &http, &JsonObject::new(), &state)
            .await
            .expect("ordinary best effort remains unchanged");
    }
    #[tokio::test(start_paused = true)]
    async fn clear_waits_for_no_active_after_acceptance_within_the_existing_retry_budget() {
        let mut calls = 0;
        let result = cancel_with_retry_policy(
            || {
                calls += 1;
                let n = calls;
                async move {
                    Ok::<_, std::convert::Infallible>(if n == 1 {
                        CancelTurnResult::Accepted {
                            session_id: "owned".into(),
                        }
                    } else {
                        CancelTurnResult::NoActiveTurn
                    })
                }
            },
            |_| false,
            true,
        )
        .await
        .unwrap();
        assert_eq!(calls, 2);
        assert!(matches!(result, CancelTurnResult::NoActiveTurn));
    }
}
