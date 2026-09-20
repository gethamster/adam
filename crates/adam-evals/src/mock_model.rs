//! The deterministic mock model, re-exported under eve's eval-facing names, plus a scripted
//! catalog for evals that script replies per test (`evals/mock-model.ts`).
//!
//! eve's `evals/mock-model.ts` wraps the AI SDK's `MockLanguageModelV3`. adam's equivalent is
//! `adam_model::mock::MockModel`, a first-class implementation of adam's own `LanguageModel`
//! trait, so this module is the eval-facing surface over it rather than a second implementation.

use std::sync::{Arc, Mutex};

use adam_model::mock::MockModel;
pub use adam_model::mock::{
    MOCK_DEFAULT_MODEL_ID, MOCK_DEFAULT_PROVIDER, MOCK_DEFAULT_RESPONSE, MOCK_RESPONSE_TIMESTAMP,
    MockModelMessage, MockModelRequest, MockModelResponder, MockModelResponse, MockModelTool,
    MockModelToolCall, MockModelToolResult, MockModelUsage, is_agents_announcement_text,
    is_framework_scaffolding,
};

/// Creates a deterministic local language model for an adam eval fixture with a static reply
/// (`mockModel("Hello from the test agent")`).
///
/// Call it with no argument — `mock_model(None)` — for eve's `"Mock response"` default.
pub fn mock_model(reply: Option<&str>) -> MockModel {
    MockModel::text(reply.unwrap_or(MOCK_DEFAULT_RESPONSE))
}

/// A prompt-aware mock model (`mockModel(({ lastUserMessage }) => ..)`).
pub fn mock_model_with<R>(
    respond: impl Fn(MockModelRequest) -> R + Send + Sync + 'static,
) -> MockModel
where
    R: Into<MockModelResponse>,
{
    MockModel::respond(respond)
}

/// A scripted catalog of mock replies, keyed by an eval-chosen script name.
///
/// eve's fixtures build one `mockModel(..)` per agent file and vary its behaviour from inside
/// the fixture. An adam fixture is a compiled binary serving many evals at once, so a single
/// model has to answer differently per eval. The catalog is that mechanism: the fixture builds
/// one [`MockModelCatalog`] and installs `catalog.model()` as its agent's model, and each eval
/// registers the script it needs, addressed by a token the eval puts in its first message.
///
/// A request whose latest authored user message starts with `@<script>` is answered by that
/// script (with the token stripped from `last_user_message` before the script sees it); any
/// other request falls through to the default responder.
#[derive(Clone, Default)]
pub struct MockModelCatalog {
    scripts: Arc<Mutex<Vec<(String, MockModelResponder)>>>,
    default: Arc<Mutex<Option<MockModelResponder>>>,
}

/// The prefix that addresses a scripted reply in the first user message.
pub const MOCK_SCRIPT_PREFIX: char = '@';

impl std::fmt::Debug for MockModelCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockModelCatalog")
            .field("scripts", &self.script_names())
            .finish_non_exhaustive()
    }
}

impl MockModelCatalog {
    pub fn new() -> Self {
        Self::default()
    }

    /// The registered script names, in registration order.
    pub fn script_names(&self) -> Vec<String> {
        self.scripts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// Registers (or replaces) the reply script `name`.
    pub fn script<R>(
        &self,
        name: impl Into<String>,
        respond: impl Fn(MockModelRequest) -> R + Send + Sync + 'static,
    ) -> &Self
    where
        R: Into<MockModelResponse>,
    {
        let name = name.into();
        let responder: MockModelResponder = Arc::new(move |request| {
            let response = respond(request).into();
            Box::pin(async move { Ok(response) })
        });
        let mut scripts = self.scripts.lock().unwrap_or_else(|e| e.into_inner());
        match scripts.iter_mut().find(|(existing, _)| existing == &name) {
            Some(entry) => entry.1 = responder,
            None => scripts.push((name, responder)),
        }
        self
    }

    /// Registers a static reply script.
    pub fn script_text(&self, name: impl Into<String>, reply: impl Into<String>) -> &Self {
        let reply = reply.into();
        self.script(name, move |_| MockModelResponse::from(reply.clone()))
    }

    /// Sets the responder used when no script matches. Defaults to eve's `"Mock response"`.
    pub fn default_script<R>(
        &self,
        respond: impl Fn(MockModelRequest) -> R + Send + Sync + 'static,
    ) -> &Self
    where
        R: Into<MockModelResponse>,
    {
        *self.default.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(move |request| {
            let response = respond(request).into();
            Box::pin(async move { Ok(response) })
        }));
        self
    }

    /// The token an eval prefixes to its first message to select `script`.
    pub fn token(script: &str) -> String {
        format!("{MOCK_SCRIPT_PREFIX}{script} ")
    }

    /// Splits a `@script rest` message into its script name and remainder.
    pub fn split_token(message: &str) -> Option<(String, String)> {
        let rest = message.strip_prefix(MOCK_SCRIPT_PREFIX)?;
        let (name, remainder) = match rest.split_once(char::is_whitespace) {
            Some((name, remainder)) => (name, remainder.trim_start()),
            None => (rest, ""),
        };
        if name.is_empty() {
            return None;
        }
        Some((name.to_string(), remainder.to_string()))
    }

    /// The model to install as the agent's model.
    pub fn model(&self) -> MockModel {
        let scripts = Arc::clone(&self.scripts);
        let default = Arc::clone(&self.default);
        MockModel::respond_async(move |request| {
            let scripts = Arc::clone(&scripts);
            let default = Arc::clone(&default);
            Box::pin(async move {
                let selected = request
                    .user_messages
                    .iter()
                    .find_map(|message| Self::split_token(message));
                if let Some((name, _)) = &selected {
                    let responder = scripts
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .iter()
                        .find(|(script, _)| script == name)
                        .map(|(_, responder)| Arc::clone(responder));
                    if let Some(responder) = responder {
                        return responder(strip_tokens(request)).await;
                    }
                }
                let fallback = default.lock().unwrap_or_else(|e| e.into_inner()).clone();
                match fallback {
                    Some(responder) => responder(strip_tokens(request)).await,
                    None => Ok(MockModelResponse::from(MOCK_DEFAULT_RESPONSE)),
                }
            })
        })
    }
}

/// Removes the `@script` addressing token from every authored user message so a script sees the
/// prompt the eval actually wrote.
fn strip_tokens(mut request: MockModelRequest) -> MockModelRequest {
    request.user_messages = request
        .user_messages
        .iter()
        .map(|message| match MockModelCatalog::split_token(message) {
            Some((_, rest)) => rest,
            None => message.clone(),
        })
        .collect();
    request.last_user_message = request.user_messages.last().cloned();
    request
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_model::LanguageModel;
    use adam_model::types::ModelRequest;
    use adam_protocol::ModelMessage;

    async fn reply(model: &MockModel, message: &str) -> String {
        let request = ModelRequest::new(vec![ModelMessage::user_text(message)]);
        model
            .generate(request)
            .await
            .expect("mock models never fail")
            .text()
    }

    #[tokio::test]
    async fn a_bare_mock_model_returns_eves_default_reply() {
        assert_eq!(reply(&mock_model(None), "hi").await, MOCK_DEFAULT_RESPONSE);
    }

    #[tokio::test]
    async fn a_static_reply_is_returned_verbatim() {
        assert_eq!(reply(&mock_model(Some("Hello")), "hi").await, "Hello");
    }

    #[tokio::test]
    async fn a_responder_sees_the_last_user_message() {
        let model = mock_model_with(|request| {
            format!("Echo: {}", request.last_user_message.unwrap_or_default())
        });
        assert_eq!(reply(&model, "weather?").await, "Echo: weather?");
    }

    #[test]
    fn tokens_round_trip() {
        assert_eq!(MockModelCatalog::token("weather"), "@weather ");
        assert_eq!(
            MockModelCatalog::split_token("@weather what is it?"),
            Some(("weather".to_string(), "what is it?".to_string()))
        );
        assert_eq!(
            MockModelCatalog::split_token("@weather"),
            Some(("weather".to_string(), String::new()))
        );
        assert_eq!(MockModelCatalog::split_token("weather"), None);
        assert_eq!(MockModelCatalog::split_token("@"), None);
    }

    #[tokio::test]
    async fn the_catalog_routes_by_token_and_strips_it() {
        let catalog = MockModelCatalog::new();
        catalog.script("weather", |request| {
            format!("weather: {}", request.last_user_message.unwrap_or_default())
        });
        catalog.script_text("billing", "billing reply");
        let model = catalog.model();

        assert_eq!(
            reply(&model, "@weather in Paris").await,
            "weather: in Paris"
        );
        assert_eq!(reply(&model, "@billing anything").await, "billing reply");
        assert_eq!(reply(&model, "unaddressed").await, MOCK_DEFAULT_RESPONSE);
        assert_eq!(catalog.script_names(), vec!["weather", "billing"]);
    }

    #[tokio::test]
    async fn an_unknown_script_falls_through_to_the_default() {
        let catalog = MockModelCatalog::new();
        catalog.default_script(|_| "fallback");
        assert_eq!(reply(&catalog.model(), "@missing x").await, "fallback");
    }

    #[tokio::test]
    async fn registering_a_script_twice_replaces_it() {
        let catalog = MockModelCatalog::new();
        catalog.script_text("a", "first");
        catalog.script_text("a", "second");
        assert_eq!(catalog.script_names(), vec!["a"]);
        assert_eq!(reply(&catalog.model(), "@a x").await, "second");
    }

    #[tokio::test]
    async fn a_script_may_emit_tool_calls() {
        let catalog = MockModelCatalog::new();
        catalog.script("tools", |_| MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall::new(
                "get_weather",
                serde_json::json!({ "city": "Paris" }),
            )],
            usage: None,
        });
        let request = ModelRequest::new(vec![ModelMessage::user_text("@tools go")]);
        let result = catalog
            .model()
            .generate(request)
            .await
            .expect("mock models never fail");
        assert!(result.content.iter().any(|part| matches!(
            part,
            adam_model::types::GeneratedPart::ToolCall { tool_name, .. } if tool_name == "get_weather"
        )));
    }
}
