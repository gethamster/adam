//! Static remote credentials for answer transport, bound to the retained authored destination.

use std::collections::BTreeMap;

use adam_protocol::{InputResponse, RemoteWorkflowAnswerTarget, ResponderIdentity};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::subagent_registry::RuntimeSubagentRegistry;
use adam_runtime::types::ResolvedRuntimeDelegationNode;

use crate::http::{HttpRequest, RemoteHttp};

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
    registries: &[&RuntimeSubagentRegistry],
    target: &RemoteWorkflowAnswerTarget,
    url: &str,
    child_token: &str,
) -> Result<BTreeMap<String, String>, String> {
    validate_destination(url, target, child_token)?;
    for registry in registries {
        let Some(registered) = registry.subagents_by_node_id.get(&target.resolver_id) else {
            continue;
        };
        let ResolvedRuntimeDelegationNode::Remote(remote) = &registered.definition else {
            return Err("Remote answer resolver is not an authored static remote agent.".into());
        };
        if remote.name != target.name || remote.url != target.url {
            return Err("Remote answer resolver does not match its retained name and URL.".into());
        }
        return crate::remote_dispatch::resolve_remote_agent_request_headers(
            remote.headers.as_ref(),
            remote.auth.as_ref(),
        )
        .await
        .map_err(|error| error.to_string());
    }
    // Dynamic opening-bound credentials are a separate contract; never borrow current selection.
    Err("Remote answer attribution requires a retained static credential resolver.".into())
}

pub(crate) async fn post_answers(
    http: &dyn RemoteHttp,
    source: &RuntimeCompiledArtifactsSource,
    url: &str,
    responses: &[InputResponse],
    responder: Option<&ResponderIdentity>,
    child_token: &str,
    target: Option<&RemoteWorkflowAnswerTarget>,
) -> Result<bool, String> {
    let mut body = serde_json::json!({"inputResponses":responses});
    let headers = match (responder, target) {
        (Some(responder), Some(target)) => {
            // Check before loading/evaluating any credential callback, and again at resolution.
            validate_destination(url, target, child_token)?;
            let bundle = get_compiled_runtime_agent_bundle(source, None)
                .await
                .map_err(|error| error.to_string())?;
            let mut registries = vec![&bundle.graph.root.subagent_registry];
            registries.extend(
                bundle
                    .graph
                    .nodes_by_node_id
                    .values()
                    .map(|node| &node.subagent_registry),
            );
            let headers = static_headers(&registries, target, url, child_token).await?;
            body["responder"] =
                serde_json::to_value(responder).map_err(|error| error.to_string())?;
            headers
        }
        // Older retained routes have no resolver metadata and keep answer-only capability behavior.
        _ => BTreeMap::new(),
    };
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
        return Ok(false);
    }
    if !response.ok() {
        return Err(format!(
            "Child task-input delivery failed with HTTP {}.",
            response.status
        ));
    }
    Ok(true)
}
