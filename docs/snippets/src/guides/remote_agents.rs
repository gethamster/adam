//! Snippets for `docs/guides/remote-agents.md`.

use std::sync::Arc;

use adam::{
    AgentDefinition, DynamicResolveContext, DynamicSubagentResult, RemoteAgentUrl, TokenValue,
    bearer,
};

/// `agent/subagents/weather.rs`: a static remote subagent, outbound-authenticated with a bearer
/// token read from the environment at call time. There is no `name` field — the tool name is
/// derived from the file path, same as a local subagent.
pub mod weather_remote_subagent {
    use super::*;

    adam::subagent_remote! {
        url: "https://weather-agent.example.com",
        description: "Answers weather, temperature, forecast, wind, rain, and snow questions.",
        auth: bearer(TokenValue::Resolver(Arc::new(|| {
            Box::pin(async {
                Ok(std::env::var("WEATHER_AGENT_TOKEN").unwrap_or_default())
            })
        }))),
    }
}

/// An explicitly selected current Eve outbound contract.
pub mod current_eve_remote_subagent {
    use adam::RemoteAgentProtocol;

    adam::subagent_remote! {
        url: "https://research.example.com",
        description: "Researches the requested topic.",
        remote_protocol: RemoteAgentProtocol::Current,
    }
}

/// A runtime URL: eve reads `process.env` inside the `url` function; adam does the same, but the
/// value must be a [`RemoteAgentUrl`] expression (there is no `From<closure>` for it, so wrap the
/// resolver explicitly — the blanket `From<T> for T` lets the macro accept it unchanged).
pub mod runtime_url_subagent {
    use super::*;

    adam::subagent_remote! {
        url: RemoteAgentUrl::Resolver(Arc::new(|| {
            Box::pin(async {
                Ok(std::env::var("WEATHER_AGENT_URL")
                    .unwrap_or_else(|_| "https://weather-agent.example.com".to_string()))
            })
        })),
        description: "Answers weather, temperature, forecast, wind, rain, and snow questions.",
    }
}

/// Forwarding the caller identity: the dispatching turn's session principal crosses the hop as
/// `forwardedPrincipal`, so the remote deployment's per-user connections resolve as the real
/// caller instead of as this deployment. The receiver must opt in with `trusted_forwarders` (see
/// [Auth & route protection](./auth-and-route-protection#accepting-forwarded-identity-from-another-deployment)).
pub mod forward_principal_subagent {
    use super::*;

    adam::subagent_remote! {
        url: "https://site-ops.example.com",
        description: "Executes site operations as the requesting user.",
        auth: bearer(TokenValue::Static("static-deployment-token".to_string())),
        forward_principal: true,
    }
}

/// Static headers alongside auth, and restricting the remote agent to workflow-tool calls only
/// (`tool: false` hides it from the parent model; an authored workflow tool still reaches it by
/// its path-derived name through `ctx.agent()`).
pub mod headers_and_hidden_subagent {
    adam::subagent_remote! {
        url: "https://internal-ops.example.com",
        description: "Runs internal maintenance operations.",
        headers: { "x-caller": "adam" },
        tool: false,
    }
}

/// A dynamic remote agent: available only to callers in the `"us"` region, resolved once per
/// session. Returning `DynamicSubagentResult::None` omits it entirely for everyone else.
pub mod dynamic_remote_subagent {
    use super::*;
    use adam_definitions::subagent::{RemoteAgentInput, define_remote_agent};

    adam::dynamic!(subagent |ctx: DynamicResolveContext| async move {
        let is_us = ctx
            .session
            .auth
            .current
            .as_ref()
            .and_then(|auth| auth.attributes.get("region"))
            == Some(&adam_protocol::AuthAttributeValue::One("us".to_string()));
        if !is_us {
            return Ok::<_, anyhow::Error>(DynamicSubagentResult::None);
        }
        let remote = define_remote_agent(RemoteAgentInput {
            description: "Answers weather questions for US customers.".to_string(),
            url: Some("https://us-weather-agent.example.com".into()),
            ..Default::default()
        });
        Ok(DynamicSubagentResult::Remote(remote))
    });
}

/// A dynamic *local* subagent, for contrast with the remote form above (both return
/// `DynamicSubagentResult`; `Local` carries a full `AgentDefinition` instead of a URL).
pub fn local_alternative_example(model_id: &str) -> DynamicSubagentResult {
    let mut agent = AgentDefinition::new(model_id);
    agent.description = Some("Analyze financial and accounting data.".to_string());
    DynamicSubagentResult::Local(agent)
}

#[cfg(test)]
mod tests {
    use adam::{Export, SubagentExport};

    fn remote_url(export: Export) -> Option<String> {
        let Export::Subagent(SubagentExport::Remote(remote)) = export else {
            return None;
        };
        Some(remote.url.static_url().unwrap_or_default().to_string())
    }

    #[test]
    fn static_and_headers_subagents_build() {
        assert_eq!(
            remote_url(super::weather_remote_subagent::__adam_default()).as_deref(),
            Some("https://weather-agent.example.com")
        );
        assert_eq!(
            remote_url(super::forward_principal_subagent::__adam_default()).as_deref(),
            Some("https://site-ops.example.com")
        );
        assert_eq!(
            remote_url(super::headers_and_hidden_subagent::__adam_default()).as_deref(),
            Some("https://internal-ops.example.com")
        );
    }

    #[test]
    fn runtime_url_subagent_has_no_static_url() {
        let Export::Subagent(SubagentExport::Remote(remote)) =
            super::runtime_url_subagent::__adam_default()
        else {
            panic!("expected a remote subagent export");
        };
        assert!(remote.url.static_url().is_none());
    }

    #[test]
    fn dynamic_remote_subagent_builds_a_dynamic_export() {
        assert!(matches!(
            super::dynamic_remote_subagent::__adam_default(),
            Export::Subagent(SubagentExport::Dynamic { .. })
        ));
    }
}
