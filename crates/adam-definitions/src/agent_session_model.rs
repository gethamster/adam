//! Serializable model choices bound to a local authored workflow agent session (Eve #5087).
use crate::agent::{ModelOptions, ModelSelection, Reasoning, StaticModel};
use serde::{Deserialize, Serialize};

/// Options bound to a new local workflow-agent session.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AgentSessionOptions {
    pub model: Option<AgentSessionModelSelection>,
}

/// An agent model ID, or an ID with explicit context and call settings.
/// Live provider objects cannot cross a durable child-session boundary.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum AgentSessionModelSelection {
    Id(String),
    Config(AgentSessionModelConfig),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentSessionModelConfig {
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_context_window_tokens: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_model_options"
    )]
    pub model_options: Option<ModelOptions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<Reasoning>,
}

fn deserialize_model_options<'de, D>(deserializer: D) -> Result<Option<ModelOptions>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct Options {
        #[serde(default)]
        provider_options: Option<std::collections::BTreeMap<String, adam_protocol::JsonObject>>,
    }
    Ok(
        Option::<Options>::deserialize(deserializer)?.map(|options| ModelOptions {
            provider_options: options.provider_options,
            prompt_cache_ttl: None,
        }),
    )
}

impl AgentSessionModelSelection {
    pub fn into_model_selection(self) -> ModelSelection {
        match self {
            Self::Id(id) => StaticModel::Id(id).into(),
            Self::Config(config) => ModelSelection {
                model: StaticModel::Id(config.model),
                model_context_window_tokens: config.model_context_window_tokens,
                model_options: config.model_options,
                reasoning: config.reasoning,
            },
        }
    }
}
impl From<&str> for AgentSessionModelSelection {
    fn from(id: &str) -> Self {
        Self::Id(id.to_owned())
    }
}
impl From<String> for AgentSessionModelSelection {
    fn from(id: String) -> Self {
        Self::Id(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn accepts_only_serializable_model_choices() {
        for input in [
            serde_json::json!("openai/gpt-5.5"),
            serde_json::json!({"model":"custom/model", "modelContextWindowTokens":32768,"reasoning":"high", "modelOptions":{"providerOptions":{"test":{"key":true}}}}),
        ] {
            let choice: AgentSessionModelSelection = serde_json::from_value(input.clone()).unwrap();
            assert_eq!(serde_json::to_value(choice).unwrap(), input);
        }
        for bad in [
            serde_json::json!(null),
            serde_json::json!({"model":{ "provider":"test" }}),
            serde_json::json!({"model":"test","unknown":true}),
            serde_json::json!({"model":"test","modelContextWindowTokens":-1}),
            serde_json::json!({"model":"test","reasoning":"unlimited"}),
            serde_json::json!({"model":"test","modelOptions":{"unknown":true}}),
        ] {
            assert!(serde_json::from_value::<AgentSessionModelSelection>(bad).is_err());
        }
    }
}
