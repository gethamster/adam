// Loopback remote child for deterministic task HITL coverage (`agent/subagents/remote-loopback.ts`):
// a dynamic subagent (resolved on `session.started`, eve's `defineDynamic`) that always resolves
// to the same remote agent, pointed back at this very deployment.
//
// The `headers` resolver never enters durable state: `adam::dynamic!` hoists it into a
// link-time-registered factory (eve's `transformDynamicRemoteAgentCredentials`) and stamps its
// content-addressed step id on the definition; dispatch re-reads it from
// `adam_runtime::dynamic_remote_credentials`, also in a restarted process.
#![allow(clippy::disallowed_methods)] // deployment configuration is read from the environment by design

const REMOTE_CHILD_AUTHORIZATION: &str = "Bearer e2e-task-remote-loopback";

adam::dynamic!(subagent {
    "session.started": |_event: adam::JsonValue, _ctx: adam::DynamicResolveContext| async move {
        let definition = adam::define_remote_agent(adam::RemoteAgentInput {
            auth: None,
            description: "Loopback remote child for deterministic task HITL coverage.".to_string(),
            forward_principal: None,
            headers: Some(adam::HeadersValue::Resolver(std::sync::Arc::new(|| {
                Box::pin(async move {
                    let mut headers = std::collections::BTreeMap::new();
                    headers.insert("authorization".to_string(), REMOTE_CHILD_AUTHORIZATION.to_string());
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
                        // `ADAM_LOCAL_BASE_URL` is adam's `WORKFLOW_LOCAL_BASE_URL`: the host
                        // (or eval spawner) publishes the bound loopback origin there.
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
