//! Document capabilities bound to authenticated conversation context.
use adam_protocol::{AuthAttributeValue, SessionAuthContext};
use serde_json::Value;
#[allow(clippy::disallowed_methods)] // Called by ordinary tool steps, never a workflow body.
pub async fn request(
    auth: &SessionAuthContext,
    session_id: &str,
    action: &str,
    body: Value,
) -> anyhow::Result<Value> {
    anyhow::ensure!(
        auth.authenticator == "foundry-service" && auth.principal_type == "service",
        "Foundry conversation authorization is required"
    );
    let value = |name: &str| -> anyhow::Result<String> {
        match auth.attributes.get(name) {
            Some(AuthAttributeValue::One(value)) => Ok(value.clone()),
            _ => anyhow::bail!("Verified conversation scope is unavailable"),
        }
    };
    let org = value("foundry_organization_id")?;
    let conversation = value("foundry_conversation_id")?;
    let actor = value("foundry_actor_id")?;
    let external_grant_id = match auth.attributes.get("foundry_external_grant_id") {
        Some(AuthAttributeValue::One(value)) => Some(value.as_str()),
        None => None,
        _ => anyhow::bail!("Verified external grant scope is unavailable"),
    };
    let token = adam_runs::service_auth::sign_tool_assertion_with_grant(
        &std::env::var("ADAM_FOUNDRY_SERVICE_SECRET")?,
        &org,
        &conversation,
        &actor,
        session_id,
        external_grant_id,
    )?;
    let base = url::Url::parse(&std::env::var("ADAM_FOUNDRY_TOOLS_URL")?)?;
    let local = std::env::var("ADAM_LOCAL_MODE").ok().as_deref() == Some("loopback-compose");
    let private = base.scheme() == "http"
        && base.host_str().is_some_and(|h| {
            matches!(h, "localhost" | "127.0.0.1" | "[::1]")
                || (local && h == "host.docker.internal")
                || h.ends_with(".svc.cluster.local")
        });
    anyhow::ensure!(
        (base.scheme() == "https" || private)
            && base.username().is_empty()
            && base.password().is_none()
            && base.path() == "/"
            && base.query().is_none()
            && base.fragment().is_none(),
        "Invalid Foundry tool service transport"
    );
    let mut endpoint = base;
    endpoint
        .path_segments_mut()
        .map_err(|_| anyhow::anyhow!("Invalid Foundry URL"))?
        .pop_if_empty()
        .extend([
            "internal",
            "agent",
            "conversations",
            &conversation,
            "document",
        ]);
    if action == "edit" {
        endpoint.path_segments_mut().unwrap().push("edits");
    } else {
        anyhow::ensure!(action == "read", "Unknown document capability")
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(15))
        .build()?;
    let response = client
        .post(endpoint)
        .header("x-adam-tool-assertion", token)
        .json(&body)
        .send()
        .await?;
    anyhow::ensure!(
        response.status().is_success(),
        "Document capability was denied, stale, or unavailable; read the current document before retrying an edit"
    );
    Ok(response.json().await?)
}
