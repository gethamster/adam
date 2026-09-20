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
