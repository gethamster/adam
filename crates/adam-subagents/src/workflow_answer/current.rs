//! Current answers use an authenticated child session route and its admitted source.
use super::*;
use crate::proxied_deliver::RemoteInteractionAnswer;

pub(crate) async fn post_current_answers(
    http: &dyn RemoteHttp,
    source: &RuntimeCompiledArtifactsSource,
    engine: &adam_workflow::Engine,
    input: RemoteInteractionAnswer,
) -> Result<Option<String>, String> {
    let target = &input.target;
    let parent = target
        .parent_session_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .ok_or("Current answer has no parent.")?;
    let child = target
        .child_session_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .ok_or("Current answer has no child.")?;
    let call = target
        .call_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .ok_or("Current answer has no call.")?;
    let owner = target
        .owner_node_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .ok_or("Current answer has no runtime owner.")?;
    adam_protocol::validate_delivery_idempotency_key(Some(&input.idempotency_key))
        .map_err(|_| "Invalid current answer identity.")?;
    let bindings = crate::child_binding::ChildBindingLog::for_parent(engine, parent)
        .map_err(|_| "Current answer binding is unavailable.")?;
    let binding = bindings
        .remote_start(child, call)
        .await
        .map_err(|_| "Current answer binding could not be verified.")?
        .ok_or("Current answer has no retained opening.")?;
    if binding.protocol_version != Some(3)
        || binding.name != target.name
        || binding.url != target.url
        || binding.resolver_id != target.resolver_id
    {
        return Err("Current answer does not match its retained child opening.".into());
    }
    let bundle = get_compiled_runtime_agent_bundle(source, None)
        .await
        .map_err(|_| "Current answer source is unavailable.")?;
    let remote = crate::child_credentials::resolve_child_remote(
        &bundle,
        &bindings,
        crate::child_credentials::ChildRemote {
            parent_session_id: parent,
            child_session_id: child,
            call_id: Some(call),
            name: &binding.name,
            url: &binding.url,
            resolver_id: Some(&binding.resolver_id),
            owner_node_id: Some(owner),
        },
    )
    .await
    .map_err(|_| "Current answer opening source could not be verified.")?;
    if remote.node_id != binding.node_id
        || remote.remote_protocol != adam_definitions::subagent::RemoteAgentProtocol::Current
        || remote.forward_principal != binding.forward_principal
    {
        return Err("Current answer contract changed after its owning opening.".into());
    }
    let base =
        url::Url::parse(&binding.url).map_err(|_| "Invalid retained current destination.")?;
    if !matches!(base.scheme(), "http" | "https")
        || !base.username().is_empty()
        || base.password().is_some()
        || base.query().is_some()
        || base.fragment().is_some()
    {
        return Err("Current answer destination has unsafe embedded coordinates.".into());
    }
    let url = crate::remote_route_url::create_remote_agent_route_url(
        &binding.url,
        &adam_protocol::routes::create_eve_session_route_path(child),
    )
    .map_err(|_| "Invalid current child route.")?;
    let headers = crate::remote_dispatch::resolve_remote_agent_request_headers(
        remote.headers.as_ref(),
        remote.auth.as_ref(),
    )
    .await
    .map_err(|_| "Current answer credentials could not be resolved.")?;
    let answers = input
        .responses
        .into_iter()
        .map(|response| {
            serde_json::json!({
                "interactionId": response.request_id,
                "optionId": response.option_id,
                "text": response.text,
            })
        })
        .map(|mut answer| {
            answer
                .as_object_mut()
                .expect("answer object")
                .retain(|_, value| !value.is_null());
            answer
        })
        .collect::<Vec<_>>();
    let mut body = serde_json::json!({"answers":answers,"idempotencyKey":input.idempotency_key});
    if binding.forward_principal
        && let Some(auth) = input.auth
    {
        body["forwardedPrincipal"] = serde_json::json!({"current":auth});
    }
    let request = HttpRequest::post(url)
        .refusing_redirects()
        .with_headers(headers)
        .with_json_body(&body)
        .map_err(|_| "Current answer could not be encoded.")?;
    let response = http
        .send(request)
        .await
        .map_err(|_| "Current answer response could not be confirmed.")?;
    if !response.ok() {
        return Err(format!(
            "Current child answer failed with HTTP {}.",
            response.status
        ));
    }
    // A successful response is never permission to resend. Invalid/mismatched receipt
    // supplies no decision association; only a later owning child settlement may close it.
    let Some(body) = response.json() else {
        return Ok(None);
    };
    let receipt = body
        .get("deliveryId")
        .and_then(serde_json::Value::as_str)
        .filter(|id| {
            !id.is_empty() && id.encode_utf16().count() <= 256 && !id.chars().any(char::is_control)
        });
    Ok((body.get("ok") == Some(&serde_json::Value::Bool(true))
        && body.get("sessionId").and_then(serde_json::Value::as_str) == Some(child))
    .then(|| receipt.map(str::to_string))
    .flatten())
}
