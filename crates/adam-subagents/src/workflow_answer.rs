//! Static remote credentials for answer transport, bound to the retained authored destination.

use std::collections::BTreeMap;

use adam_protocol::{InputResponse, RemoteWorkflowAnswerTarget, ResponderIdentity};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::subagent_registry::RuntimeSubagentRegistry;
use adam_runtime::types::ResolvedRuntimeDelegationNode;

use crate::http::{HttpRequest, RemoteHttp};
use adam_session::tasks::child::DeliverTaskInputOutcome;

pub(crate) fn validate_destination(
    url: &str,
    target: &RemoteWorkflowAnswerTarget,
    child_token: &str,
) -> Result<(), String> {
    let base =
        url::Url::parse(&target.url).map_err(|_| "Invalid retained remote answer destination.")?;
    if !matches!(base.scheme(), "http" | "https")
        || !base.username().is_empty()
        || base.password().is_some()
        || base.query().is_some()
        || base.fragment().is_some()
    {
        return Err(
            "Remote answer destination must not contain embedded credentials, query, or fragment."
                .into(),
        );
    }
    let token =
        adam_session::task_input_capability::create_task_input_capability_token(child_token)?;
    let expected = crate::remote_route_url::create_remote_agent_route_url(
        &target.url,
        &adam_protocol::routes::create_eve_task_input_route_path(&token),
    )
    .map_err(|_| "Invalid retained remote answer destination.")?;
    let actual = url::Url::parse(url).map_err(|_| "Invalid remote answer URL.")?;
    if actual.as_str() != expected {
        return Err("Remote answer URL does not match its retained authored destination.".into());
    }
    Ok(())
}

pub(crate) async fn static_headers(
    registries: &[(&str, &RuntimeSubagentRegistry)],
    target: &RemoteWorkflowAnswerTarget,
    url: &str,
    child_token: &str,
) -> Result<BTreeMap<String, String>, String> {
    validate_destination(url, target, child_token)?;
    let owner_node_id = target.owner_node_id.as_deref().ok_or_else(|| {
        "Remote answer credentials require their retained parent runtime owner.".to_string()
    })?;
    let mut matches = registries.iter().filter_map(|(owner, registry)| {
        if owner_node_id != *owner {
            return None;
        }
        registry.subagents_by_node_id.get(&target.resolver_id)
    });
    let Some(registered) = matches.next() else {
        // Dynamic opening-bound credentials are a separate contract; never borrow current selection.
        return Err(
            "Remote answer attribution requires its retained static owner and credential resolver."
                .into(),
        );
    };
    if matches.next().is_some() {
        // Validate the complete ownership choice before evaluating either credential callback.
        return Err("Remote answer credential resolver is ambiguous across runtime owners.".into());
    }
    let ResolvedRuntimeDelegationNode::Remote(remote) = &registered.definition else {
        return Err("Remote answer resolver is not an authored static remote agent.".into());
    };
    if remote.name != target.name || remote.url != target.url {
        return Err("Remote answer resolver does not match its retained name and URL.".into());
    }
    crate::remote_dispatch::resolve_remote_agent_request_headers(
        remote.headers.as_ref(),
        remote.auth.as_ref(),
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) struct PostRemoteAnswers<'a> {
    pub http: &'a dyn RemoteHttp,
    pub source: &'a RuntimeCompiledArtifactsSource,
    pub engine: &'a adam_workflow::Engine,
    pub parent_session_id: &'a str,
    pub url: &'a str,
    pub responses: &'a [InputResponse],
    pub responder: Option<&'a ResponderIdentity>,
    pub child_token: &'a str,
    pub target: Option<&'a RemoteWorkflowAnswerTarget>,
}

pub(crate) async fn post_answers(
    input: PostRemoteAnswers<'_>,
) -> Result<DeliverTaskInputOutcome, String> {
    let PostRemoteAnswers {
        http,
        source,
        engine,
        parent_session_id,
        url,
        responses,
        responder,
        child_token,
        target,
    } = input;
    let mut body = serde_json::json!({"inputResponses":responses});
    let headers = if let Some(target) =
        target.filter(|target| crate::child_binding::is_dynamic_resolver(Some(&target.resolver_id)))
    {
        // Independent native task/session provenance must agree before private storage or code.
        if parent_session_id.is_empty()
            || target.parent_session_id.as_deref() != Some(parent_session_id)
        {
            return Err("Remote answer does not belong to this native parent session.".into());
        }
        validate_destination(url, target, child_token)?;
        let child = target
            .child_session_id
            .as_deref()
            .ok_or("Remote answer has no retained child identity.")?;
        let call = target
            .call_id
            .as_deref()
            .ok_or("Remote answer has no retained call identity.")?;
        let owner = target
            .owner_node_id
            .as_deref()
            .ok_or("Remote answer has no retained runtime owner.")?;
        let bindings = crate::child_binding::ChildBindingLog::for_parent(engine, parent_session_id)
            .map_err(|_| "Remote answer binding storage is unavailable.".to_string())?;
        let bundle = get_compiled_runtime_agent_bundle(source, None)
            .await
            .map_err(|_| "Remote answer source is unavailable.".to_string())?;
        let remote = crate::child_credentials::resolve_child_remote(
            &bundle,
            &bindings,
            crate::child_credentials::ChildRemote {
                parent_session_id,
                child_session_id: child,
                call_id: Some(call),
                name: &target.name,
                url: &target.url,
                resolver_id: Some(&target.resolver_id),
                owner_node_id: Some(owner),
            },
        )
        .await
        .map_err(|_| "Remote answer opening could not be verified.".to_string())?;
        crate::remote_dispatch::resolve_remote_agent_request_headers(
            remote.headers.as_ref(),
            remote.auth.as_ref(),
        )
        .await
        .map_err(|_| "Remote answer credentials could not be resolved.".to_string())?
    } else {
        match (responder, target) {
            (Some(responder), Some(target)) => {
                // Check before loading/evaluating any credential callback, and again at resolution.
                validate_destination(url, target, child_token)?;
                let owner = target.owner_node_id.as_deref().ok_or_else(|| {
                    "Remote answer credentials require their retained parent runtime owner."
                        .to_string()
                })?;
                let bundle = get_compiled_runtime_agent_bundle(source, None)
                    .await
                    .map_err(|error| error.to_string())?;
                // Runtime node IDs are unique in the graph; remote resolver IDs are owner-scoped.
                // Resolve only the retained parent, without searching any other node's credentials.
                let node = bundle.graph.nodes_by_node_id.get(owner).ok_or_else(|| {
                    "Remote answer parent runtime owner is not in the retained graph.".to_string()
                })?;
                let headers = static_headers(
                    &[(node.node_id.as_str(), &node.subagent_registry)],
                    target,
                    url,
                    child_token,
                )
                .await?;
                body["responder"] =
                    serde_json::to_value(responder).map_err(|error| error.to_string())?;
                headers
            }
            // Older retained routes have no resolver metadata and keep answer-only capability behavior.
            _ => BTreeMap::new(),
        }
    };
    if let Some(responder) = responder {
        body["responder"] = serde_json::to_value(responder)
            .map_err(|_| "Remote responder could not be encoded.".to_string())?;
    }
    let request = HttpRequest::post(url)
        .refusing_redirects()
        .with_headers(headers)
        .with_json_body(&body)
        .map_err(|error| error.to_string())?;
    let response = http
        .send(request)
        .await
        .map_err(|error| error.to_string())?;
    if response.status == 404 {
        return Ok(DeliverTaskInputOutcome::Unreachable);
    }
    if !response.ok() {
        return Err(format!(
            "Child task-input delivery failed with HTTP {}.",
            response.status
        ));
    }
    Ok(DeliverTaskInputOutcome::Delivered {
        receipt: target
            .and_then(|target| target.child_session_id.as_deref())
            .and_then(|child| {
                adam_protocol::read_accepted_delivery_response(&response.body, child)
            }),
    })
}

#[cfg(test)]
mod owner_tests {
    use super::*;
    use adam_definitions::source_ref::ModuleSourceRef;
    use adam_definitions::subagent::HeadersValue;
    use adam_runtime::subagent_registry::{
        CreateSubagentRegistryInput, create_runtime_subagent_registry,
    };
    use adam_runtime::types::ResolvedRuntimeRemoteAgentNode;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn reused_remote(headers: &'static str, calls: Arc<AtomicUsize>) -> RuntimeSubagentRegistry {
        create_runtime_subagent_registry(CreateSubagentRegistryInput {
            disabled_tool_names: &[],
            reserved_tool_names: &[],
            subagents: vec![ResolvedRuntimeDelegationNode::Remote(
                ResolvedRuntimeRemoteAgentNode {
                    remote_protocol:
                        adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
                    name: "shared".into(),
                    node_id: "shared-remote".into(),
                    description: "Reused authored remote".into(),
                    auth: None,
                    forward_principal: false,
                    headers: Some(HeadersValue::Resolver(Arc::new(move || {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Box::pin(async move {
                            Ok(BTreeMap::from([("authorization".into(), headers.into())]))
                        })
                    }))),
                    output_schema: None,
                    path: "/eve/v1/session".into(),
                    tool: Some(false),
                    url: "https://remote.test".into(),
                    // The same authored source and resolver are reused by two distinct parent nodes.
                    source: ModuleSourceRef::new("shared-source", "subagents/shared.rs"),
                },
            )],
        })
        .unwrap()
    }

    #[tokio::test]
    async fn reused_static_remote_uses_retained_owner_and_ambiguity_runs_no_credentials() {
        let root_calls = Arc::new(AtomicUsize::new(0));
        let child_calls = Arc::new(AtomicUsize::new(0));
        let root = reused_remote("root-private-fixture", root_calls.clone());
        let child = reused_remote("child-private-fixture", child_calls.clone());
        let registries = [("__root__", &root), ("local-child", &child)];
        let token = "eve:eve:op:0123456789abcdef0123456789abcdef";
        let capability =
            adam_session::task_input_capability::create_task_input_capability_token(token).unwrap();
        let url = crate::remote_route_url::create_remote_agent_route_url(
            "https://remote.test",
            &adam_protocol::routes::create_eve_task_input_route_path(&capability),
        )
        .unwrap();
        let mut target = RemoteWorkflowAnswerTarget {
            parent_session_id: None,
            child_session_id: None,
            call_id: None,
            owner_node_id: None,
            name: "shared".into(),
            url: "https://remote.test".into(),
            resolver_id: "shared-remote".into(),
        };
        let error = static_headers(&registries, &target, &url, token)
            .await
            .unwrap_err();
        assert!(error.contains("retained parent runtime owner"));
        assert_eq!(root_calls.load(Ordering::SeqCst), 0);
        assert_eq!(child_calls.load(Ordering::SeqCst), 0);
        // An invalid retained owner never falls back to another node with the same source.
        target.owner_node_id = Some("missing-owner".into());
        assert!(
            static_headers(&registries, &target, &url, token)
                .await
                .is_err()
        );
        assert_eq!(root_calls.load(Ordering::SeqCst), 0);
        assert_eq!(child_calls.load(Ordering::SeqCst), 0);
        target.owner_node_id = Some("__root__".into());
        let ambiguous = [("__root__", &root), ("__root__", &child)];
        assert!(
            static_headers(&ambiguous, &target, &url, token)
                .await
                .unwrap_err()
                .contains("ambiguous")
        );
        assert_eq!(root_calls.load(Ordering::SeqCst), 0);
        assert_eq!(child_calls.load(Ordering::SeqCst), 0);
        target.owner_node_id = Some("local-child".into());
        assert_eq!(
            static_headers(&registries, &target, &url, token)
                .await
                .unwrap()["authorization"],
            "child-private-fixture"
        );
        assert_eq!(root_calls.load(Ordering::SeqCst), 0);
        assert_eq!(child_calls.load(Ordering::SeqCst), 1);
        target.owner_node_id = Some("__root__".into());
        assert_eq!(
            static_headers(&registries, &target, &url, token)
                .await
                .unwrap()["authorization"],
            "root-private-fixture"
        );
        assert_eq!(root_calls.load(Ordering::SeqCst), 1);
        assert_eq!(child_calls.load(Ordering::SeqCst), 1);
        // Registry traversal order cannot change the authorized credential owner.
        let reversed = [("local-child", &child), ("__root__", &root)];
        assert_eq!(
            static_headers(&reversed, &target, &url, token)
                .await
                .unwrap()["authorization"],
            "root-private-fixture"
        );
        assert_eq!(root_calls.load(Ordering::SeqCst), 2);
        assert_eq!(child_calls.load(Ordering::SeqCst), 1);
    }
}

mod current;
pub(crate) use current::post_current_answers;
