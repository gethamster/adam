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
//! site, so it stays bounded no matter how many sessions resolve the same agent.
//!
//! ## Restarts: link-time registration
//!
//! eve's transform also registers each hoisted factory when its module loads, so a restarted
//! process can dispatch, cancel or continue a durable selection before the resolver runs again.
//! adam does the same at link time: `adam::dynamic!(subagent { .. })` hoists the `auth`/`headers`
//! fields of every inline `define_remote_agent(Input { .. })` call into a module-level factory
//! and submits a [`DynamicRemoteCredentialsRegistration`] through `inventory`, keyed by a
//! content-addressed id (`sha256(<module path>//<call source>)`, eve's
//! `<moduleId>//<call source>`) that the rewritten call also stamps on the returned definition.
//! A lookup that misses the runtime map falls back to those linked registrations (the "module
//! load"), so the id resolves in a fresh process. Only a `define_remote_agent` call the macro
//! cannot see (built outside the resolver body, or from a non-literal input) still depends on
//! the resolver having run in this process, and fails closed with eve's "is not registered"
//! error otherwise.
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

/// One linked (compile-time hoisted) credentials factory, submitted by the `adam::dynamic!`
/// expansion (eve: the transform's `__eveStepRegistry.set(stepId, factory)` at module load).
pub struct DynamicRemoteCredentialsRegistration {
    /// The content-addressed credentials step id.
    pub step_id: fn() -> String,
    /// Builds the live `auth`/`headers` (eve: the hoisted `__eve_dynamic_remote_credentials_*`).
    pub factory: fn() -> DynamicRemoteAgentCredentials,
}

inventory::collect!(DynamicRemoteCredentialsRegistration);

/// Finds the linked factory registered under `step_id` and caches its credentials.
fn linked_credentials(step_id: &str) -> Option<DynamicRemoteAgentCredentials> {
    let registration = inventory::iter::<DynamicRemoteCredentialsRegistration>
        .into_iter()
        .find(|registration| (registration.step_id)() == step_id)?;
    let credentials = (registration.factory)();
    register_dynamic_remote_agent_credentials(step_id, credentials.clone());
    Some(credentials)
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
    let registered = REGISTRY
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(step_id)
        .cloned();
    registered
        .or_else(|| linked_credentials(step_id))
        .ok_or_else(|| {
            format!("Dynamic remote subagent credentials function \"{step_id}\" is not registered.")
        })
}

/// Empties the runtime map, as a process restart does. Linked registrations stay resolvable.
#[doc(hidden)]
pub fn clear_dynamic_remote_agent_credentials() {
    REGISTRY
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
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
