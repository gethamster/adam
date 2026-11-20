//! Terminating the children a parent holds handles to when the parent session ends
//! (`execution/terminate-child-sessions-step.ts`).
//!
//! Every addressed `agent/local`/`agent/self` handle (`running`, `parked`, ...) is reset through
//! its node's child runtime; a `starting` handle has no session id yet (the child may not exist),
//! so it is skipped rather than guessed at. Remote handles are retired through the authenticated
//! session-reset route, with credentials bound to the URL the child was created at:
//!
//! - a handle that persisted its creation-time credential resolver resolves headers through that
//!   resolver (or sends none when the child was created without one);
//! - a legacy handle (no persisted resolver) uses the currently authored remote only while its URL
//!   still matches the child's; otherwise the reset goes to the child's own URL with no headers,
//!   so current credentials are never sent to a previous upstream.
//!
//! One failed termination is logged and the rest continue. Cancelling the parent's indexed
//! background tasks (which eve does first, in the same step) is the session tier's half:
//! `adam_session::cancel_indexed_session_tasks_step`, run by session finalization before this.

use std::collections::BTreeMap;

use adam_channel::runtime::RuntimeExt;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_harness::handles::store::{AgentAddress, AgentHandle, AgentIdentity};
use adam_runtime::subagent_registry::RuntimeSubagentRegistry;
use adam_runtime::types::ResolvedRuntimeRemoteAgentNode;

use crate::child_runtime::ChildRuntimeFactory;
use crate::http::RemoteHttp;
use crate::remote_dispatch::{
    reset_remote_agent_session, resolve_remote_agent_for_action,
    resolve_remote_agent_stream_headers,
};

/// The reason recorded on every local child reset.
pub const PARENT_SESSION_ENDED: &str = "Parent session ended";

/// What remote terminations resolve against: the parent node's registry (legacy handles), every
/// registry a persisted credential resolver may name, and the run's dynamic subagent selection.
pub struct RemoteTerminationContext<'a> {
    pub registry: &'a RuntimeSubagentRegistry,
    pub resolver_registries: Vec<&'a RuntimeSubagentRegistry>,
    pub bundle: Option<&'a adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle>,
    pub child_bindings: Option<&'a crate::ChildBindingLog>,
}

/// Terminates every addressed child in `handles`.
pub async fn terminate_child_handles(
    handles: &[AgentHandle],
    parent_session_id: &str,
    runtimes: &dyn ChildRuntimeFactory,
    http: &dyn RemoteHttp,
    remote: Option<&RemoteTerminationContext<'_>>,
) {
    for handle in handles {
        let identity = handle.identity();
        let Some(address) = handle.address() else {
            tracing::debug!(
                agent_id = %identity.id,
                parent_session_id,
                "skipping unaddressed child"
            );
            continue;
        };
        let result = match address {
            AgentAddress::Remote {
                session_id,
                url,
                credential_resolver,
                ..
            } => match remote {
                None => Err("Child finalization requires serialized runtime context.".to_string()),
                Some(remote) => {
                    reset_remote_child(
                        http,
                        remote,
                        parent_session_id,
                        identity,
                        session_id,
                        url,
                        credential_resolver
                            .as_ref()
                            .map(|resolver| resolver.resolver_id.as_deref()),
                    )
                    .await
                }
            },
            local => runtimes
                .child_runtime(Some(&identity.node_id), None)
                .reset_session(local.session_id(), Some(PARENT_SESSION_ENDED.to_string()))
                .await
                .map(|_| ())
                .map_err(|error| error.to_string()),
        };
        if let Err(error) = result {
            tracing::error!(
                agent_id = %identity.id,
                child_session_id = address.session_id(),
                parent_session_id,
                %error,
                "failed to terminate child session"
            );
        }
    }
}

/// A remote child addressed only by its name and creation-time URL.
fn bare_remote(name: &str, node_id: &str, url: &str) -> ResolvedRuntimeRemoteAgentNode {
    ResolvedRuntimeRemoteAgentNode {
        remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
        name: name.to_string(),
        node_id: node_id.to_string(),
        description: String::new(),
        auth: None,
        forward_principal: false,
        headers: None,
        output_schema: None,
        path: adam_protocol::routes::EVE_SESSION_ROUTE_PATH.to_string(),
        tool: None,
        url: url.to_string(),
        source: ModuleSourceRef::new(node_id, node_id),
    }
}

/// `credential_resolver` is `None` for a legacy handle, `Some(None)` for a child created without
/// a resolver, and `Some(Some(id))` for one created through resolver `id`.
async fn reset_remote_child(
    http: &dyn RemoteHttp,
    remote: &RemoteTerminationContext<'_>,
    parent_session_id: &str,
    identity: &AgentIdentity,
    session_id: &str,
    url: &str,
    credential_resolver: Option<Option<&str>>,
) -> Result<(), String> {
    let name = identity.name.as_str();
    let node_id = identity.node_id.as_str();
    let bare = bare_remote(name, node_id, url);
    let resolver_id = credential_resolver.flatten();
    if crate::child_binding::is_dynamic_resolver(resolver_id) {
        let bundle = remote
            .bundle
            .ok_or("Dynamic child reset has no retained runtime owner.")?;
        let bindings = remote
            .child_bindings
            .ok_or("Dynamic child reset has no private opening store.")?;
        let resolved = crate::child_credentials::resolve_child_remote(
            bundle,
            bindings,
            crate::child_credentials::ChildRemote {
                parent_session_id,
                child_session_id: session_id,
                call_id: None,
                name,
                url,
                resolver_id,
                owner_node_id: Some(&bundle.node.node_id),
            },
        )
        .await
        .map_err(|_| "Dynamic child reset opening could not be verified.".to_string())?;
        return reset_remote_agent_session(http, &resolved, session_id, None)
            .await
            .map(|_| ())
            .map_err(|_| "Dynamic child reset failed.".to_string());
    }
    match credential_resolver {
        Some(resolver_id) => {
            let headers = match resolver_id {
                None => BTreeMap::new(),
                Some(resolver_id) => resolve_remote_agent_stream_headers(
                    &remote.resolver_registries,
                    name,
                    url,
                    Some(resolver_id),
                )
                .await
                .map_err(|error| error.to_string())?,
            };
            reset_remote_agent_session(http, &bare, session_id, Some(headers)).await
        }
        None => {
            // Compatibility for handles written before resolver identity was persisted.
            let current = resolve_remote_agent_for_action(remote.registry, node_id, name)
                .map_err(|error| error.to_string())?;
            if current.url == url {
                reset_remote_agent_session(http, &current, session_id, None).await
            } else {
                reset_remote_agent_session(http, &bare, session_id, Some(BTreeMap::new())).await
            }
        }
    }
    .map(|_| ())
    .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    //! Port of eve's `execution/terminate-child-sessions-step.test.ts`.
    //!
    //! eve mocks `cancelRun`, `resetRemoteAgentSession` and the resolvers and asserts on their
    //! calls; here local children are reset through [`RecordingRuntimes`] (the child-runtime seam)
    //! and remote resets are observed as requests on a [`FakeRemoteHttp`]. The two indexed-task
    //! cases port against `adam_session`'s finalization (see `adam-session`'s
    //! `cancel_indexed_session_tasks_step` tests).

    use std::collections::BTreeMap;

    use adam_definitions::subagent::{HeadersValue, OutboundAuthFn};
    use adam_harness::handles::query::read_agent_handles;
    use adam_runtime::subagent_registry::RuntimeRegisteredSubagent;
    use adam_runtime::types::ResolvedRuntimeDelegationNode;
    use serde_json::{Value, json};

    use super::*;
    use crate::http::HttpRequest;
    use crate::http::testing::FakeRemoteHttp;
    use crate::test_support::RecordingRuntimes;

    const REMOTE_URL: &str = "https://remote.example.com";

    fn identity(id: &str) -> Value {
        json!({ "id": id, "name": "research", "nodeId": "subagents/research" })
    }

    fn address(kind: &str, session_id: &str, credential_resolver: Option<Value>) -> Value {
        if kind == "agent/remote" {
            let mut address = json!({
                "callbackBaseUrl": "https://parent.example.com",
                "kind": kind,
                "sessionId": session_id,
                "url": REMOTE_URL,
            });
            if let Some(resolver) = credential_resolver {
                address["credentialResolver"] = resolver;
            }
            address
        } else {
            json!({ "continuationToken": format!("{session_id}:token"), "kind": kind, "sessionId": session_id })
        }
    }

    fn running(id: &str, kind: &str, session_id: &str) -> Value {
        json!({
            "address": address(kind, session_id, None),
            "identity": identity(id),
            "operation": { "callId": "call-1", "id": format!("op-{id}"), "kind": "start", "parentTurnId": "turn-1" },
            "phase": "running",
        })
    }

    fn parked(id: &str, kind: &str, session_id: &str, credential_resolver: Option<Value>) -> Value {
        json!({
            "address": address(kind, session_id, credential_resolver),
            "identity": identity(id),
            "lastStatus": "ready",
            "phase": "parked",
        })
    }

    fn starting(id: &str, kind: &str) -> Value {
        json!({
            "identity": identity(id),
            "operation": { "callId": "call-1", "id": format!("op-{id}"), "kind": "start", "parentTurnId": "turn-1" },
            "phase": "starting",
            "target": { "continuationToken": "pending:token", "kind": kind },
        })
    }

    fn handles(values: Vec<Value>) -> Vec<AgentHandle> {
        let state = json!({ "eve.agent.handles": { "handles": values } });
        let handles = read_agent_handles(state.as_object());
        assert_eq!(handles.len(), values_len(&state));
        handles
    }

    fn values_len(state: &Value) -> usize {
        state["eve.agent.handles"]["handles"]
            .as_array()
            .map_or(0, Vec::len)
    }

    /// The authored remote `research` at `url`, with fresh current credentials.
    fn authored_remote(url: &str) -> ResolvedRuntimeRemoteAgentNode {
        let auth: OutboundAuthFn = adam_definitions::subagent::bearer(
            adam_definitions::subagent::TokenValue::Static("fresh".into()),
        );
        ResolvedRuntimeRemoteAgentNode {
            remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
            name: "research".into(),
            node_id: "subagents/research".into(),
            description: "Research remotely".into(),
            auth: Some(auth),
            forward_principal: false,
            headers: Some(HeadersValue::Static(BTreeMap::from([(
                "x-tenant".to_string(),
                "acme".to_string(),
            )]))),
            output_schema: None,
            path: "/eve/v1/session".into(),
            tool: None,
            url: url.into(),
            source: ModuleSourceRef::new("subagents/research", "subagents/research/agent.rs"),
        }
    }

    fn registry(url: &str) -> RuntimeSubagentRegistry {
        let mut registry = RuntimeSubagentRegistry::default();
        registry.subagents_by_node_id.insert(
            "subagents/research".to_string(),
            RuntimeRegisteredSubagent {
                definition: ResolvedRuntimeDelegationNode::Remote(authored_remote(url)),
                prepared: None,
            },
        );
        registry
    }

    fn reset_ok() -> FakeRemoteHttp {
        FakeRemoteHttp::constant(200, r#"{"result":{"status":"no_active_session"}}"#)
    }

    struct Terminated {
        runtimes: RecordingRuntimes,
        http: FakeRemoteHttp,
    }

    impl Terminated {
        fn local_resets(&self) -> Vec<String> {
            self.runtimes
                .runtime
                .dispatched
                .lock()
                .expect("not poisoned")
                .clone()
        }
        fn remote_resets(&self) -> Vec<HttpRequest> {
            self.http.requests()
        }
    }

    async fn terminate_with(
        values: Vec<Value>,
        authored_url: &str,
        runtimes: RecordingRuntimes,
    ) -> Terminated {
        let http = reset_ok();
        let registry = registry(authored_url);
        let remote = RemoteTerminationContext {
            registry: &registry,
            resolver_registries: vec![&registry],
            bundle: None,
            child_bindings: None,
        };
        terminate_child_handles(
            &handles(values),
            "parent-session",
            &runtimes,
            &http,
            Some(&remote),
        )
        .await;
        Terminated { runtimes, http }
    }

    async fn terminate(values: Vec<Value>) -> Terminated {
        terminate_with(values, REMOTE_URL, RecordingRuntimes::new("unused", None)).await
    }

    fn reset_url(session_id: &str) -> String {
        format!("{REMOTE_URL}/eve/v1/session/{session_id}/reset")
    }

    #[tokio::test]
    async fn terminates_running_and_parked_local_self_children() {
        let terminated = terminate(vec![
            running("ag_local:1", "agent/local", "session-local"),
            parked("ag_self:1", "agent/self", "session-self", None),
        ])
        .await;
        assert_eq!(terminated.local_resets(), ["session-local", "session-self"]);
        assert!(terminated.remote_resets().is_empty());
        // Each child is reset through its own node's runtime.
        assert_eq!(
            *terminated.runtimes.node_ids.lock().unwrap(),
            vec![
                Some("subagents/research".to_string()),
                Some("subagents/research".to_string())
            ]
        );
    }

    #[tokio::test]
    async fn resets_remote_children_and_terminates_local_children() {
        let terminated = terminate(vec![
            parked("ag_remote:1", "agent/remote", "session-remote", None),
            running("ag_local:1", "agent/local", "session-local"),
        ])
        .await;
        assert_eq!(terminated.local_resets(), ["session-local"]);
        let resets = terminated.remote_resets();
        assert_eq!(resets.len(), 1);
        assert_eq!(resets[0].url, reset_url("session-remote"));
        assert_eq!(
            resets[0].body.as_deref(),
            Some(r#"{"reason":"Parent session ended"}"#)
        );
    }

    #[tokio::test]
    async fn does_not_send_current_credentials_to_a_legacy_childs_previous_url() {
        let terminated = terminate_with(
            vec![parked(
                "ag_remote:1",
                "agent/remote",
                "session-remote",
                None,
            )],
            "https://new-remote.example.com",
            RecordingRuntimes::new("unused", None),
        )
        .await;
        let resets = terminated.remote_resets();
        assert_eq!(resets.len(), 1);
        assert_eq!(resets[0].url, reset_url("session-remote"));
        assert!(!resets[0].headers.contains_key("authorization"));
        assert!(!resets[0].headers.contains_key("x-tenant"));
    }

    #[tokio::test]
    async fn uses_fresh_current_credentials_when_a_legacy_childs_url_still_matches() {
        let terminated = terminate(vec![parked(
            "ag_remote:1",
            "agent/remote",
            "session-remote",
            None,
        )])
        .await;
        let resets = terminated.remote_resets();
        assert_eq!(resets.len(), 1);
        assert_eq!(resets[0].url, reset_url("session-remote"));
        assert_eq!(
            resets[0].headers.get("authorization").map(String::as_str),
            Some("Bearer fresh")
        );
        assert_eq!(
            resets[0].headers.get("x-tenant").map(String::as_str),
            Some("acme")
        );
    }

    #[tokio::test]
    async fn resets_a_remote_child_with_its_creation_time_credential_resolver() {
        // The dynamic selection is never consulted for a handle with a persisted resolver.
        let http = reset_ok();
        let registry = registry(REMOTE_URL);
        let remote = RemoteTerminationContext {
            registry: &RuntimeSubagentRegistry::default(),
            resolver_registries: vec![&registry],
            bundle: None,
            child_bindings: None,
        };
        terminate_child_handles(
            &handles(vec![parked(
                "ag_remote:1",
                "agent/remote",
                "session-remote",
                Some(json!({ "resolverId": "subagents/research" })),
            )]),
            "parent-session",
            &RecordingRuntimes::new("unused", None),
            &http,
            Some(&remote),
        )
        .await;
        let resets = http.requests();
        assert_eq!(resets.len(), 1);
        assert_eq!(resets[0].url, reset_url("session-remote"));
        assert_eq!(
            resets[0].headers.get("authorization").map(String::as_str),
            Some("Bearer fresh")
        );
    }

    #[tokio::test]
    async fn does_not_invent_credentials_for_a_child_created_without_a_resolver() {
        let terminated = terminate(vec![parked(
            "ag_remote:1",
            "agent/remote",
            "session-remote",
            Some(json!({})),
        )])
        .await;
        let resets = terminated.remote_resets();
        assert_eq!(resets.len(), 1);
        assert_eq!(resets[0].url, reset_url("session-remote"));
        assert!(!resets[0].headers.contains_key("authorization"));
        assert!(!resets[0].headers.contains_key("x-tenant"));
    }

    #[tokio::test]
    async fn reset_consumer_accepts_receipts_for_only_the_original_child_without_resending() {
        let registry = registry(REMOTE_URL);
        let remote = RemoteTerminationContext {
            registry: &registry,
            resolver_registries: vec![&registry],
            bundle: None,
            child_bindings: None,
        };
        let child: AgentIdentity = serde_json::from_value(identity("ag_remote:1")).unwrap();
        for (body, succeeds) in [
            (
                json!({"ok":true,"sessionId":"session-remote","deliveryId":"reset-1"}),
                true,
            ),
            (
                json!({"ok":true,"previousSessionId":"session-remote","status":"reset"}),
                true,
            ),
            (
                json!({"ok":true,"sessionId":"other","deliveryId":"reset-1"}),
                false,
            ),
            (
                json!({"ok":true,"sessionId":"session-remote","deliveryId":""}),
                false,
            ),
        ] {
            let http = FakeRemoteHttp::constant(200, body.to_string());
            let result = reset_remote_child(
                &http,
                &remote,
                "parent-session",
                &child,
                "session-remote",
                REMOTE_URL,
                Some(Some("subagents/research")),
            )
            .await;
            assert_eq!(result.is_ok(), succeeds);
            assert_eq!(http.requests().len(), 1);
            assert_eq!(
                http.last_request().unwrap().url,
                reset_url("session-remote")
            );
        }
    }

    #[tokio::test]
    async fn skips_a_starting_handle_that_has_no_session_id_yet() {
        let terminated = terminate(vec![
            starting("ag_local:starting", "agent/local"),
            parked("ag_self:1", "agent/self", "session-self", None),
        ])
        .await;
        assert_eq!(terminated.local_resets(), ["session-self"]);
    }

    #[tokio::test]
    async fn continues_terminating_children_after_one_termination_fails() {
        let runtimes = RecordingRuntimes::new("unused", None);
        runtimes
            .runtime
            .failing
            .lock()
            .unwrap()
            .push("session-1".into());
        let terminated = terminate_with(
            vec![
                running("ag_child:1", "agent/local", "session-1"),
                parked("ag_child:2", "agent/self", "session-2", None),
            ],
            REMOTE_URL,
            runtimes,
        )
        .await;
        assert_eq!(terminated.local_resets(), ["session-1", "session-2"]);
    }
}
