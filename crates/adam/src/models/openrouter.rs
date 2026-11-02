//! OpenRouter models using the built-in Chat Completions endpoint.

use adam_definitions::agent::{ModelApi, ModelInstance, StaticModel};

/// The default model available through OpenRouter.
pub const DEFAULT_MODEL: &str = "openai/gpt-oss-120b";

/// Creates an OpenRouter model using `OPENROUTER_API_KEY` or its saved login key.
///
/// Model IDs retain their upstream namespace, for example `openai/gpt-oss-120b`.
///
/// # Panics
/// Panics if the model ID is empty or contains whitespace or empty path segments.
pub fn openrouter(model: &str) -> StaticModel {
    let id = model.trim();
    assert!(
        !id.is_empty()
            && !id.chars().any(char::is_whitespace)
            && id.split('/').all(|part| !part.is_empty()),
        "Expected OpenRouter model ID, received {model:?}."
    );
    StaticModel::Instance(ModelInstance {
        provider: "openrouter".to_string(),
        model_id: id.to_string(),
        base_url: None,
        api_key_env: None,
        api: Some(ModelApi::ChatCompletions),
        provider_options: None,
    })
}

/// Creates the default OpenRouter model.
pub fn default() -> StaticModel {
    openrouter(DEFAULT_MODEL)
}
