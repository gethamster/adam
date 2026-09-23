// Port of eve's `agent/subagents/remote-loopback.ts`: a remote agent pointing back at this same
// deployment, so one fixture plays both sides of a `forwardPrincipal` hop. The create-session
// request leaves over real HTTP carrying the parent turn's principal and lands on this
// deployment's eve channel, whose `trusted_forwarders` trusts exactly the bearer this definition
// sends (see `agent/channels/eve.rs`).
//
// The URL resolves at runtime to the deployment's own address: `VERCEL_URL` on Vercel, or the
// self-published loopback origin locally. `adam::dynamic!` hoists the `headers` factory into a
// link-time-registered credentials step (eve's `transformDynamicRemoteAgentCredentials`), so the
// bearer never enters durable state.
#![allow(clippy::disallowed_methods)] // deployment configuration is read from the environment by design

const ROUTER_AUTHORIZATION: &str = "Bearer e2e-workspace-label-router";

adam::dynamic!(subagent {
    "session.started": |_event: adam::JsonValue, _ctx: adam::DynamicResolveContext| async move {
        let definition = adam::define_remote_agent(adam::RemoteAgentInput {
            auth: None,
            description: "Remote loopback agent. Call this only when the user explicitly asks to use the remote-loopback agent, passing the user's requested message through unchanged. Never pass `outputSchema`.".to_string(),
            forward_principal: Some(true),
            headers: Some(adam::HeadersValue::Resolver(std::sync::Arc::new(|| {
                Box::pin(async move {
                    let mut headers = std::collections::BTreeMap::new();
                    headers.insert("authorization".to_string(), ROUTER_AUTHORIZATION.to_string());
                    // Preview deployments behind Vercel deployment protection need the bypass
                    // header on the self-call; harmless when protection is off.
                    if let Ok(bypass) = std::env::var("VERCEL_AUTOMATION_BYPASS_SECRET")
                        && !bypass.is_empty()
                    {
                        headers.insert("x-vercel-protection-bypass".to_string(), bypass);
                    }
                    Ok(headers)
                })
            }))),
            output_schema: None,
            path: None,
            tool: None,
            url: Some(adam::RemoteAgentUrl::Resolver(std::sync::Arc::new(|| {
                Box::pin(async move {
                    let base = std::env::var(adam::PUBLIC_URL_ENV)
                        .ok()
                        .filter(|value| !value.is_empty())
                        .map(|value| format!("https://{value}"))
                        // `ADAM_LOCAL_BASE_URL` is adam's `WORKFLOW_LOCAL_BASE_URL`.
                        .or_else(|| std::env::var("ADAM_LOCAL_BASE_URL").ok().filter(|value| !value.is_empty()))
                        .or_else(|| std::env::var("WORKFLOW_LOCAL_BASE_URL").ok())
                        .unwrap_or_else(|| "http://127.0.0.1:3000".to_string());
                    Ok(base)
                })
            }))),
        });
        Ok::<adam::DynamicSubagentResult, ::std::convert::Infallible>(
            adam::DynamicSubagentResult::Remote(definition),
        )
    }
});
