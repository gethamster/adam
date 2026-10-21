//! Durable model selection for authored local child sessions (Eve #5087).
use adam_context::keys::AgentSessionRuntimeOverrides;
use adam_definitions::tool::AgentSessionModelSelection;
use adam_protocol::{InternalAgentInput, JsonValue};
use adam_runtime::model::{SelectionDurability, resolve_runtime_model_selection};

pub(crate) fn validate_model_override_input(input: &InternalAgentInput) -> Result<(), String> {
    if let Some(model) = &input.model {
        if input
            .agent_id
            .as_ref()
            .is_some_and(|id| !id.trim().is_empty())
        {
            return Err("A model override is bound when a local agent session starts. Omit model when continuing an existing agentId.".into());
        }
        serde_json::from_value::<AgentSessionModelSelection>(model.clone())
            .map_err(|error| format!("Invalid local agent model selection: {error}"))?;
    }
    Ok(())
}

pub(crate) async fn normalize_model_override(
    model: Option<&JsonValue>,
) -> Result<Option<AgentSessionRuntimeOverrides>, adam_channel::BoxError> {
    let Some(model) = model else {
        return Ok(None);
    };
    let selection: AgentSessionModelSelection = serde_json::from_value(model.clone())
        .map_err(|error| format!("Invalid local agent model selection: {error}"))?;
    let catalog = adam_session::node_step::default_model_catalog().unwrap_or_else(|| {
        std::sync::Arc::new(adam_model::catalog::GatewayModelCatalog::new(None))
    });
    let state = adam_context::share(adam_context::ContextContainer::new());
    let normalized = resolve_runtime_model_selection(
        &*catalog,
        SelectionDurability::Durable,
        selection.into_model_selection(),
        &state,
    )
    .await?;
    Ok(Some(AgentSessionRuntimeOverrides {
        model: normalized.reference,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::agent::Reasoning;
    use serde_json::json;

    #[tokio::test]
    async fn prepares_a_durable_model_with_explicit_metadata_and_call_settings() {
        let selected=normalize_model_override(Some(&json!({"model":"custom/model","modelContextWindowTokens":32768,"reasoning":"high","modelOptions":{"providerOptions":{"custom":{"effort":"slow"}}}}))).await.unwrap().unwrap();
        assert_eq!(selected.model.id(), "custom/model");
        assert_eq!(selected.model.model.context_window_tokens, Some(32768));
        assert_eq!(selected.model.reasoning, Some(Reasoning::High));
        assert_eq!(
            selected.model.model.provider_options.unwrap()["custom"]["effort"],
            json!("slow")
        );
        assert!(normalize_model_override(None).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn invalid_model_choices_fail_before_starting_a_child() {
        for input in [
            json!({"model":"", "modelContextWindowTokens":32768}),
            json!({"model":"custom/model","modelContextWindowTokens":0}),
            json!({"model":{"provider":"openai"}}),
            json!({"model":"custom/model","unknown":true}),
        ] {
            assert!(normalize_model_override(Some(&input)).await.is_err());
        }
    }
}
