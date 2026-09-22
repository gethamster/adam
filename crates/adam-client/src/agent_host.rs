//! Resolves the eve target host from an agent name shortcut (`client/agent-host.ts`).

const EVE_NAMED_AGENT_ROUTE_PREFIX: &str = "/eve";

#[derive(Debug, thiserror::Error)]
pub enum AgentHostError {
    #[error("useEveAgent cannot combine agent and host. Use one target option.")]
    CombinedAgentAndHost,
    #[error(
        "eve agent name {0:?} is invalid. Use lowercase letters, numbers, underscores, or hyphens, starting with a letter or number."
    )]
    InvalidAgentName(String),
}

pub fn resolve_eve_agent_host(
    agent: Option<&str>,
    host: Option<&str>,
) -> Result<String, AgentHostError> {
    let Some(agent) = agent else {
        return Ok(host.unwrap_or("").to_string());
    };
    if host.is_some() {
        return Err(AgentHostError::CombinedAgentAndHost);
    }
    assert_valid_agent_name(agent)?;
    Ok(format!("{EVE_NAMED_AGENT_ROUTE_PREFIX}/{agent}"))
}

fn assert_valid_agent_name(name: &str) -> Result<(), AgentHostError> {
    let mut chars = name.chars();
    let valid = match chars.next() {
        Some(first) if first.is_ascii_lowercase() || first.is_ascii_digit() => {
            chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(AgentHostError::InvalidAgentName(name.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_a_named_agent_mount() {
        assert_eq!(
            resolve_eve_agent_host(Some("billing"), None).unwrap(),
            "/eve/billing"
        );
    }

    #[test]
    fn passes_through_a_plain_host() {
        assert_eq!(
            resolve_eve_agent_host(None, Some("https://x.example.com")).unwrap(),
            "https://x.example.com"
        );
    }

    #[test]
    fn rejects_combining_agent_and_host() {
        assert!(matches!(
            resolve_eve_agent_host(Some("billing"), Some("/api")),
            Err(AgentHostError::CombinedAgentAndHost)
        ));
    }

    #[test]
    fn rejects_an_invalid_agent_name() {
        assert!(matches!(
            resolve_eve_agent_host(Some("Billing!"), None),
            Err(AgentHostError::InvalidAgentName(_))
        ));
    }
}

/// Ports of eve `client/agent-host.test.ts`.
#[cfg(test)]
mod eve_ports {
    use super::*;

    #[test]
    fn defaults_to_same_origin_root_eve_routes() {
        assert_eq!(resolve_eve_agent_host(None, None).unwrap(), "");
    }

    #[test]
    fn preserves_explicit_hosts() {
        assert_eq!(resolve_eve_agent_host(None, Some("/api")).unwrap(), "/api");
    }

    #[test]
    fn maps_a_named_agent_to_the_same_origin_named_route_prefix() {
        assert_eq!(
            resolve_eve_agent_host(Some("support"), None).unwrap(),
            "/eve/support"
        );
    }

    #[test]
    fn rejects_host_and_agent_together() {
        let error = resolve_eve_agent_host(Some("support"), Some("/api")).unwrap_err();
        assert!(error.to_string().contains("cannot combine agent and host"));
    }

    #[test]
    fn rejects_names_that_are_not_safe_route_segments() {
        let error = resolve_eve_agent_host(Some("Support"), None).unwrap_err();
        assert!(error.to_string().contains("eve agent name"));
    }
}
