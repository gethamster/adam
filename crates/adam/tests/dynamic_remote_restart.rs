//! A restarted process dispatches a stored dynamic remote selection with its credentials.
//!
//! eve registers the hoisted `__eve_dynamic_remote_credentials_*` factories when their module
//! loads, so a durable selection resolves in a fresh process before any resolver runs. adam's
//! `dynamic!(subagent { .. })` hoists the same factories and registers them at link time; this
//! test simulates a restart by clearing the runtime credential map after the selection is stored.

use std::collections::BTreeMap;
use std::sync::Mutex;

use adam::__private::DynamicRemoteAgentCredentials;
use adam_context::keys::DynamicRemoteAgentConfig;
use adam_definitions::BoxFuture;
use adam_definitions::dynamic::{
    DynamicEvent, DynamicResolveContext, ResolveChannelInfo, ResolveSessionInfo,
};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::subagent::{DynamicSubagentResult, SubagentExport};
use adam_harness::types::HarnessSession;
use adam_protocol::{JsonObject, JsonValue, RuntimeAgentDispatchRequest, SessionAuth};
use adam_runtime::dynamic_remote_credentials::{
    clear_dynamic_remote_agent_credentials, resolve_dynamic_remote_agent_credentials,
};
use adam_runtime::lifecycles::dynamic_subagent_config::normalize_dynamic_remote_agent_config;
use adam_runtime::subagent_registry::{RuntimeRegisteredSubagent, RuntimeSubagentRegistry};
use adam_runtime::types::{ResolvedRuntimeDelegationNode, ResolvedRuntimeRemoteAgentNode};
use adam_subagents::http::{HttpRequest, HttpResponse, HttpResult, RemoteHttp};
use adam_subagents::remote_dispatch::{
    StartRemoteAgentSession, resolve_remote_agent_for_action, start_remote_agent_session,
};

const SELECTED_AUTHORIZATION: &str = "Bearer restarted-selection";

mod remote_selection {
    use super::SELECTED_AUTHORIZATION;

    adam::dynamic!(subagent {
        "session.started": |_event: adam::JsonValue, _ctx: adam::DynamicResolveContext| async move {
            let definition = adam::define_remote_agent(adam::RemoteAgentInput {
                auth: None,
                description: "Selected after a restart.".to_string(),
                forward_principal: None,
                headers: Some(adam::HeadersValue::Resolver(std::sync::Arc::new(|| {
                    Box::pin(async move {
                        Ok(std::collections::BTreeMap::from([(
                            "authorization".to_string(),
                            SELECTED_AUTHORIZATION.to_string(),
                        )]))
                    })
                }))),
                output_schema: None,
                path: None,
                tool: None,
                url: Some(adam::RemoteAgentUrl::Static("https://remote.example".to_string())),
            });
            Ok::<adam::DynamicSubagentResult, ::std::convert::Infallible>(
                adam::DynamicSubagentResult::Remote(definition),
            )
        }
    });
}

#[derive(Default)]
struct CapturingHttp {
    requests: Mutex<Vec<HttpRequest>>,
}

impl RemoteHttp for CapturingHttp {
    fn send<'a>(&'a self, request: HttpRequest) -> BoxFuture<'a, HttpResult<HttpResponse>> {
        self.requests.lock().unwrap().push(request);
        Box::pin(async {
            Ok(HttpResponse {
                status: 200,
                body: r#"{"ok":true,"sessionId":"child-1","status":"accepted"}"#.to_string(),
            })
        })
    }
}

fn resolve_context() -> DynamicResolveContext {
    DynamicResolveContext {
        abort: None,
        model: None,
        session: ResolveSessionInfo {
            id: "parent-session".into(),
            auth: SessionAuth::default(),
        },
        channel: ResolveChannelInfo::default(),
        conversation: None,
        messages: Vec::new(),
    }
}

/// The static node the dynamic selection overlays (the registry the runtime rebuilds on boot).
fn rebuilt_registry() -> RuntimeSubagentRegistry {
    let mut registry = RuntimeSubagentRegistry::default();
    registry.subagents_by_node_id.insert(
        "node-1".to_string(),
        RuntimeRegisteredSubagent {
            definition: ResolvedRuntimeDelegationNode::Remote(ResolvedRuntimeRemoteAgentNode {
                name: "selected".into(),
                node_id: "node-1".into(),
                description: String::new(),
                auth: None,
                forward_principal: false,
                headers: None,
                output_schema: None,
                path: "/eve/v1/session".into(),
                tool: None,
                url: String::new(),
                source: ModuleSourceRef::new("src", "agent/subagents/selected"),
            }),
            prepared: None,
        },
    );
    registry
}

#[tokio::test]
async fn a_stored_selection_dispatches_with_its_headers_after_a_restart() {
    // Before the restart: the resolver runs and the selection is persisted (id only).
    let adam::Export::Subagent(SubagentExport::Dynamic { definition, .. }) =
        remote_selection::__adam_default()
    else {
        panic!("dynamic subagent export");
    };
    let resolver = definition
        .handler(DynamicEvent::SessionStarted)
        .expect("session.started");
    let DynamicSubagentResult::Remote(selected) = resolver(JsonValue::Null, resolve_context())
        .await
        .expect("resolved")
    else {
        panic!("remote selection");
    };
    let selection = normalize_dynamic_remote_agent_config("selected", &selected)
        .await
        .expect("normalized");
    let step_id = selection
        .credentials_step_id
        .clone()
        .expect("credentials step id");
    assert!(step_id.starts_with("eve:dynamic-remote-agent//__eve_dynamic_remote_credentials_"));
    let stored = serde_json::to_string(&selection).expect("serialized");
    assert!(!stored.contains(SELECTED_AUTHORIZATION));

    // The restart: the runtime map is gone and nothing re-runs the resolver.
    clear_dynamic_remote_agent_credentials();
    let restored: DynamicRemoteAgentConfig = serde_json::from_str(&stored).expect("restored");
    let registry = rebuilt_registry();
    let remote =
        resolve_remote_agent_for_action(&registry, "node-1", "selected", Some(&restored), None)
            .expect("stored selection resolves from the linked registration");

    let http = CapturingHttp::default();
    let mut input = JsonObject::new();
    input.insert("message".into(), JsonValue::String("go".into()));
    let action = RuntimeAgentDispatchRequest::RemoteAgentCall {
        call_id: "call-1".into(),
        description: "selected".into(),
        input,
        name: "selected".into(),
        node_id: "node-1".into(),
        remote_agent_name: "selected".into(),
    };
    let session = HarnessSession {
        continuation_token: "parent-token".into(),
        session_id: "parent-session".into(),
        ..Default::default()
    };
    let child = start_remote_agent_session(
        &http,
        StartRemoteAgentSession {
            action: &action,
            auth: None,
            callback_base_url: Some("https://parent.example"),
            origin_audience: None,
            activity_observer: None,
            initiator_auth: None,
            operation_id: Some("op-1"),
            parent: None,
            remote: &remote,
            session: &session,
            task_id: None,
        },
    )
    .await
    .expect("dispatched");
    assert_eq!(child.session_id, "child-1");
    let requests = http.requests.lock().unwrap();
    let request = requests.last().expect("request");
    assert_eq!(request.url, "https://remote.example/eve/v1/session");
    assert_eq!(
        request.headers.get("authorization").map(String::as_str),
        Some(SELECTED_AUTHORIZATION)
    );
}

#[test]
fn a_runtime_only_registration_is_lost_on_restart() {
    // Only linked (macro-hoisted) factories survive; a runtime-only registration does not.
    adam_runtime::dynamic_remote_credentials::register_dynamic_remote_agent_credentials(
        "eve:dynamic-remote-agent//runtime-only",
        DynamicRemoteAgentCredentials {
            auth: None,
            headers: Some(adam::HeadersValue::Static(BTreeMap::new())),
        },
    );
    clear_dynamic_remote_agent_credentials();
    assert!(
        resolve_dynamic_remote_agent_credentials(Some("eve:dynamic-remote-agent//runtime-only"))
            .is_err()
    );
}
