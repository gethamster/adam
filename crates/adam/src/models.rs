//! Model helpers (`eve/models/openai`, `eve/models/anthropic`): direct provider instances that
//! bypass the gateway.

use adam_definitions::agent::{ModelApi, ModelInstance, StaticModel};

/// Bare model ids reject provider prefixes other than the helper's own.
fn bare_id(model: &str, prefix: &str, provider: &str) -> StaticModel {
    let id = model.trim();
    let id = id.strip_prefix(prefix).unwrap_or(id);
    assert!(
        !id.is_empty() && !id.contains('/'),
        "Expected {provider} model ID, received {model:?}."
    );
    StaticModel::Instance(ModelInstance {
        provider: provider.to_string(),
        model_id: id.to_string(),
        base_url: None,
        api_key_env: None,
        api: None,
        provider_options: None,
    })
}

/// Direct Anthropic and OpenAI-compatible helpers.
pub mod anthropic {
    use super::*;

    pub const DEFAULT_MODEL: &str = "claude-sonnet-5";

    /// Creates a direct Anthropic model. Uses `ANTHROPIC_API_KEY`.
    pub fn anthropic(model: &str) -> StaticModel {
        bare_id(model, "anthropic/", "anthropic")
    }

    /// The default Anthropic model.
    pub fn default() -> StaticModel {
        anthropic(DEFAULT_MODEL)
    }
}

pub mod openai {
    use super::*;

    pub const DEFAULT_MODEL: &str = "gpt-5.6-luna-fast";
    /// Default model billed to a ChatGPT subscription (`DEFAULT_CHATGPT_MODEL_ID`).
    pub const DEFAULT_CHATGPT_MODEL: &str = "gpt-5.6-luna-fast";

    /// Creates a direct OpenAI model on the Responses API. Uses `OPENAI_API_KEY`.
    pub fn openai(model: &str) -> StaticModel {
        let mut instance = bare_id(model, "openai/", "openai");
        if let StaticModel::Instance(instance) = &mut instance {
            instance.api = Some(ModelApi::Responses);
        }
        instance
    }

    /// Creates a model billed to the local ChatGPT subscription instead of an API key. Serves
    /// OpenAI models only; requires the `adam dev` login.
    pub fn chatgpt(model: &str) -> StaticModel {
        let id = model.trim();
        let id = id.strip_prefix("openai/").unwrap_or(id);
        assert!(
            !id.is_empty(),
            "Expected chatgpt \"model\" to name an OpenAI model, for example \"gpt-5.6-sol\"."
        );
        assert!(
            !id.contains('/'),
            "chatgpt serves OpenAI models through the local ChatGPT login; received {model:?}."
        );
        StaticModel::Instance(ModelInstance {
            provider: "codex".to_string(),
            model_id: id.to_string(),
            base_url: None,
            api_key_env: None,
            api: None,
            provider_options: None,
        })
    }
}

pub use anthropic::anthropic;
pub use openai::{chatgpt, openai};

/// A model served by an OpenAI-compatible gateway at `base_url`; the key comes from
/// `api_key_env`.
pub fn gateway(base_url: &str, model: &str, api_key_env: &str) -> StaticModel {
    StaticModel::Instance(ModelInstance {
        provider: "gateway".to_string(),
        model_id: model.to_string(),
        base_url: Some(base_url.to_string()),
        api_key_env: Some(api_key_env.to_string()),
        api: Some(ModelApi::ChatCompletions),
        provider_options: None,
    })
}

/// A model served by a local Ollama daemon.
pub fn ollama(model: &str) -> StaticModel {
    StaticModel::Instance(ModelInstance {
        provider: "ollama".to_string(),
        model_id: model.to_string(),
        base_url: None,
        api_key_env: None,
        api: Some(ModelApi::ChatCompletions),
        provider_options: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn helpers_build_instances() {
        assert_eq!(
            anthropic("anthropic/claude-sonnet-5").id(),
            "anthropic/claude-sonnet-5"
        );
        assert_eq!(openai("gpt-5.6").id(), "openai/gpt-5.6");
        assert_eq!(chatgpt("openai/gpt-5.6").id(), "codex/gpt-5.6");
    }
}
