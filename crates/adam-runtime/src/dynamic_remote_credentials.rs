//! Registry of dynamic remote-agent credential factories (eve's `@workflow/core//registeredSteps`
//! entries for `eve:dynamic-remote-agent//...` step ids).
//!
//! eve hoists a dynamic `defineRemoteAgent({ auth, headers })` call's credential properties into a
//! registered factory at bundle time, so the durable subagent selection stores only the
//! factory's step id. adam has no bundle transform: [`define_remote_agent`] records its call site
//! as the definition's `credentials_step_id`, and the dynamic-subagent normalizer registers the
//! definition's live `auth`/`headers` here under that id when the resolver runs. Dispatch, cancel,
//! continue and stream-proxy paths then re-read the live functions by id; neither the closures nor
//! their resolved values ever enter workflow state.
//!
//! The registry is process-wide (like eve's global step registry) and keyed per authored call
//! site, so it stays bounded no matter how many sessions resolve the same agent. A durable
//! selection read by a process in which the resolver has not run yet fails closed with eve's
//! "is not registered" error.
//!
//! [`define_remote_agent`]: adam_definitions::subagent::define_remote_agent

use std::collections::HashMap;
use std::sync::{LazyLock, RwLock};

use adam_definitions::subagent::{HeadersValue, OutboundAuthFn, RemoteAgentDefinition};

/// Live credentials a dynamic remote subagent's `credentials_step_id` resolves to.
#[derive(Clone, Default)]
pub struct DynamicRemoteAgentCredentials {
    pub auth: Option<OutboundAuthFn>,
    pub headers: Option<HeadersValue>,
}

impl std::fmt::Debug for DynamicRemoteAgentCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicRemoteAgentCredentials")
            .field("auth", &self.auth.is_some())
            .field("headers", &self.headers.is_some())
            .finish()
    }
}

static REGISTRY: LazyLock<RwLock<HashMap<String, DynamicRemoteAgentCredentials>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Registers (or replaces) the credential factory behind `step_id`.
pub fn register_dynamic_remote_agent_credentials(
    step_id: &str,
    credentials: DynamicRemoteAgentCredentials,
) {
    REGISTRY
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(step_id.to_string(), credentials);
}

/// Registers a returned dynamic remote definition's `auth`/`headers` under its
/// `credentials_step_id`, returning that id. `None` when the definition carries no credentials
/// or no call-site id.
pub fn register_remote_agent_definition_credentials(
    definition: &RemoteAgentDefinition,
) -> Option<String> {
    if definition.auth.is_none() && definition.headers.is_none() {
        return None;
    }
    let step_id = definition.credentials_step_id.clone()?;
    register_dynamic_remote_agent_credentials(
        &step_id,
        DynamicRemoteAgentCredentials {
            auth: definition.auth.clone(),
            headers: definition.headers.clone(),
        },
    );
    Some(step_id)
}

/// Looks up the live credentials registered for `step_id` (`resolveDynamicRemoteAgentCredentials`).
pub fn resolve_dynamic_remote_agent_credentials(
    step_id: Option<&str>,
) -> Result<DynamicRemoteAgentCredentials, String> {
    let Some(step_id) = step_id else {
        return Ok(DynamicRemoteAgentCredentials::default());
    };
    REGISTRY
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(step_id)
        .cloned()
        .ok_or_else(|| {
            format!("Dynamic remote subagent credentials function \"{step_id}\" is not registered.")
        })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[tokio::test]
    async fn resolves_registered_credentials_by_step_id() {
        register_dynamic_remote_agent_credentials(
            "eve:dynamic-remote-agent//registry-test",
            DynamicRemoteAgentCredentials {
                auth: None,
                headers: Some(HeadersValue::Static(BTreeMap::from([(
                    "x-selected".to_string(),
                    "yes".to_string(),
                )]))),
            },
        );
        let credentials = resolve_dynamic_remote_agent_credentials(Some(
            "eve:dynamic-remote-agent//registry-test",
        ))
        .unwrap();
        assert_eq!(
            credentials.headers.unwrap().resolve().await.unwrap(),
            BTreeMap::from([("x-selected".to_string(), "yes".to_string())])
        );
    }

    #[test]
    fn a_missing_step_id_resolves_to_no_credentials() {
        let credentials = resolve_dynamic_remote_agent_credentials(None).unwrap();
        assert!(credentials.auth.is_none() && credentials.headers.is_none());
    }

    #[test]
    fn an_unregistered_step_id_fails_closed() {
        let error =
            resolve_dynamic_remote_agent_credentials(Some("eve:dynamic-remote-agent//missing"))
                .unwrap_err();
        assert_eq!(
            error,
            "Dynamic remote subagent credentials function \"eve:dynamic-remote-agent//missing\" is not registered."
        );
    }

    #[test]
    fn a_definition_without_credentials_registers_nothing() {
        let definition = adam_definitions::subagent::define_remote_agent(
            adam_definitions::subagent::RemoteAgentInput {
                description: "No credentials.".into(),
                url: Some("https://remote.example".into()),
                ..Default::default()
            },
        );
        assert!(definition.credentials_step_id.is_none());
        assert!(register_remote_agent_definition_credentials(&definition).is_none());
    }
}
