// Loopback remote child for eve's `turn-cancellation.scenario.test.ts`, "cancels racing local and
// authenticated remote children then continues the parent": a dynamic subagent pointed back at
// this very deployment over real HTTP, authenticated with the fixed bearer this fixture's
// `agent/channels/eve.rs` recognizes (eve's remote agent uses `bearer(REMOTE_TOKEN)` against a
// second, genuinely separate deployment). Ported as a loopback instead of standing up two real
// adam server processes, following this repo's existing precedent for "remote" scenario coverage
// (`agent-subagents/agent/subagents/remote-loopback.rs`,
// `fixture-tasks/agent/subagents/remote-loopback.rs`): a two-process harness would be new test
// infrastructure disproportionate to this one eval, while the loopback still crosses a genuine
// HTTP boundary with real bearer auth and a distinct `subagent.called` `remote` field, which is
// what the eve case actually asserts.
//
// Once dispatched, the child session runs this same fixture's root agent/model
// (`e2e_config::e2e_model("agent-cancellation")`), scripted in `../../mock.json` to call
// `wait-for-cancellation` for the message this eval sends it — the same tool the local `sleeper`
// subagent calls, so both children race identically.
#![allow(clippy::disallowed_methods)] // deployment configuration is read from the environment by design

const REMOTE_SLEEPER_AUTHORIZATION: &str = "Bearer e2e-cancellation-remote-sleeper";

adam::dynamic!(subagent {
    "session.started": |_event: adam::JsonValue, _ctx: adam::DynamicResolveContext| async move {
        let definition = adam::define_remote_agent(adam::RemoteAgentInput {
            auth: None,
            description: "Remote loopback sleeper. Call only when explicitly asked to use remote-sleeper, passing the message through unchanged.".to_string(),
            forward_principal: None,
            headers: Some(adam::HeadersValue::Resolver(std::sync::Arc::new(|| {
                Box::pin(async move {
                    let mut headers = std::collections::BTreeMap::new();
                    headers.insert("authorization".to_string(), REMOTE_SLEEPER_AUTHORIZATION.to_string());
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
