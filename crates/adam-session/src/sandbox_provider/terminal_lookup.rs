//! Read-only discovery for a parent whose child opened its sandbox before a checkpoint existed.

use super::*;
use adam_definitions::sandbox::SandboxBackendSessionState;

fn retained_lookup_provider(
    context: &SharedContext,
    session: &crate::durable_session_store::DurableSessionState,
) -> Result<Option<Arc<dyn SandboxBackend>>, BoxError> {
    if session.session().session_id != session.session_id {
        return Err("Terminal sandbox lookup has conflicting session ownership.".into());
    }
    {
        let guard = context.lock();
        if guard
            .get(&SESSION_ID_KEY)
            .is_some_and(|id| id != &session.session_id)
        {
            return Err("Terminal sandbox lookup belongs to another session.".into());
        }
        let Some(bundle) = guard.get(&BUNDLE_KEY) else {
            return Ok(None);
        };
        let registry = bundle.node.sandbox_registry();
        if !resolve_owns_sandbox(&registry) {
            return Ok(None);
        }
        // A default backend or an inheriting child's definition is never lookup authority.
        let backend = match registry.sandbox.definition.backend.as_ref() {
            Some(SandboxBackendSource::Value(backend)) => backend.clone(),
            // Without a checkpoint, a factory's fresh selection is not a retained provider.
            Some(SandboxBackendSource::Factory(_)) => return Ok(None),
            None => return Ok(None),
        };
        if !backend.supports_terminal_lookup() {
            return Ok(None);
        }
        if guard.get(&SESSION_ID_KEY) != Some(&session.session_id) {
            return Err("Terminal sandbox lookup requires its retained owning context.".into());
        }
        Ok(Some(backend))
    }
}

pub(crate) fn supported(
    context: &SharedContext,
    session: &crate::durable_session_store::DurableSessionState,
) -> Result<bool, BoxError> {
    Ok(retained_lookup_provider(context, session)?.is_some())
}

pub(crate) async fn lookup_terminal_session_state(
    context: &SharedContext,
    session: &crate::durable_session_store::DurableSessionState,
) -> Result<Option<SandboxBackendSessionState>, BoxError> {
    let Some(backend) = retained_lookup_provider(context, session)? else {
        return Ok(None);
    };
    let key = {
        let guard = context.lock();
        let bundle = guard
            .get(&BUNDLE_KEY)
            .ok_or("Terminal sandbox lookup lost its compiled bundle.")?;
        let registry = bundle.node.sandbox_registry();
        // Cleanup discovers an existing owner resource. It must not prepare or validate
        // a deployment's replacement template to derive the template-independent live key.
        let plan = adam_runtime::sandbox_keys::RuntimeSandboxTemplatePlan::None;
        let keys = create_runtime_sandbox_keys(
            &get_active_runtime_session(),
            CreateRuntimeSandboxKeysInput {
                backend_name: backend.name(),
                compiled_artifacts_source: &bundle.compiled_artifacts_source,
                node_id: &bundle.node.node_id,
                session_id: &session.session_id,
                source_id: &registry.sandbox.definition.source.source_id,
                template_plan: &plan,
            },
        );
        keys.session_key
    };
    let state = backend
        .lookup_terminal_state(&session.session_id, &key)
        .await?;
    if state
        .as_ref()
        .is_some_and(|state| state.backend_name != backend.name() || state.session_key != key)
    {
        return Err("Terminal sandbox lookup returned a different provider or key.".into());
    }
    Ok(state)
}
