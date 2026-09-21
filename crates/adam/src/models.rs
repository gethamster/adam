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

/// Scripted mock models (`evals/mock-model.ts`, the authored half).
///
/// `adam::models::mock("hello")` authors a model served by the process-local mock registry
/// (`ModelInstance { provider: "eve-mock", model_id }`), which the binary fills at boot from a
/// **mock catalog file** named by `ADAM_MOCK_SCRIPT`:
///
/// ```json
/// { "hello": [ { "text": "Hi!" },
///               { "toolCalls": [ { "name": "echo", "input": { "text": "hi" } } ] },
///               { "text": "Done." } ] }
/// ```
///
/// Each entry is one model call, consumed in order; the last entry repeats once the script runs
/// out, so a session can keep taking turns. `{ "text": ... }` and `{ "toolCalls": [...] }` may be
/// combined in one entry, and `{ "usage": { "inputTokens": n, "outputTokens": n } }` pins usage.
/// This is the deterministic seam Phase 3's HTTP gate and the e2e fixtures run on; it never
/// reaches a provider.
pub mod mock {
    use std::sync::Arc;

    use adam_definitions::agent::{ModelInstance, StaticModel};
    use adam_model::mock::{
        MOCK_DEFAULT_PROVIDER, MockModel, MockModelResponse, MockModelToolCall, MockModelUsage,
    };

    /// Authors a model served by the scripted mock registry under `name`.
    pub fn mock(name: &str) -> StaticModel {
        StaticModel::Instance(ModelInstance {
            provider: MOCK_DEFAULT_PROVIDER.to_string(),
            model_id: name.to_string(),
            base_url: None,
            api_key_env: None,
            api: None,
            provider_options: None,
        })
    }

    /// One scripted reply.
    #[derive(Clone, Debug, Default, serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    pub struct ScriptedReply {
        /// Restricts this reply to sessions whose first authored user message contains this
        /// text. A fixture binary serves several evals at once, so one model instance must be
        /// able to answer differently per eval: a session whose opening message matches at
        /// least one reply runs exactly the replies it matched, and a session that matches none
        /// runs the replies that carry no matcher at all.
        #[serde(default)]
        pub when_user_message_includes: Option<String>,
        #[serde(default)]
        pub text: Option<String>,
        /// Replies with the JSON of the named tool's latest result instead of `text`
        /// (eve's fixtures do this from a programmatic `mockModel({ respond })`). Falls back to
        /// `text` when the prompt carries no such result yet; `"*"` matches the latest result
        /// of any tool.
        #[serde(default)]
        pub echo_tool_result: Option<String>,
        #[serde(default)]
        pub tool_calls: Vec<ScriptedToolCall>,
        #[serde(default)]
        pub usage: Option<ScriptedUsage>,
    }

    #[derive(Clone, Debug, serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    pub struct ScriptedToolCall {
        pub name: String,
        #[serde(default)]
        pub input: Option<adam_protocol::JsonValue>,
        #[serde(default)]
        pub id: Option<String>,
    }

    /// Resolves the `{{...}}` interpolations a scripted reply may carry.
    ///
    /// eve's fixtures script their mock with a programmatic responder that reads the request
    /// (`e2eAgentConfig({ mock: respond })`): it echoes the last user message, pulls a value out
    /// of it with a regular expression, quotes a framework-injected announcement such as
    /// `[Agents]`, or relays a tool result it already has. These tokens are that responder's
    /// reach, expressed declaratively:
    ///
    /// - `{{lastUserMessage}}` — the last authored user message.
    /// - `{{capture:REGEX}}` — the regex's first capture group, taken from that message.
    /// - `{{message:PREFIX}}` — the last message in the prompt whose text starts with `PREFIX`.
    /// - `{{toolResult:ID}}`, or `{{toolResult:ID:FIELD}}` for one field of an object output —
    ///   that tool result's output, as text when it is a string and as JSON otherwise.
    ///
    /// An unknown token, or one that matches nothing, resolves to the empty string.
    fn interpolate(template: &str, request: &adam_model::mock::MockModelRequest) -> String {
        let mut out = String::with_capacity(template.len());
        let mut rest = template;
        while let Some(start) = rest.find("{{") {
            let Some(end) = rest[start..].find("}}") else {
                break;
            };
            out.push_str(&rest[..start]);
            out.push_str(&resolve_token(&rest[start + 2..start + end], request));
            rest = &rest[start + end + 2..];
        }
        out.push_str(rest);
        out
    }

    fn resolve_token(token: &str, request: &adam_model::mock::MockModelRequest) -> String {
        let message = request.last_user_message.clone().unwrap_or_default();
        if token == "lastUserMessage" {
            return message;
        }
        if let Some(pattern) = token.strip_prefix("capture:") {
            return regex::Regex::new(pattern)
                .ok()
                .and_then(|regex| {
                    regex
                        .captures(&message)
                        .and_then(|captures| captures.get(1).map(|m| m.as_str().to_string()))
                })
                .unwrap_or_default();
        }
        if let Some(prefix) = token.strip_prefix("message:") {
            return request
                .messages
                .iter()
                .rev()
                .find(|entry| entry.text.starts_with(prefix))
                .map(|entry| entry.text.clone())
                .unwrap_or_default();
        }
        if let Some(selector) = token.strip_prefix("toolResult:") {
            let (id, field) = match selector.split_once(':') {
                Some((id, field)) => (id, Some(field)),
                None => (selector, None),
            };
            return request
                .tool_results
                .iter()
                .find(|result| result.id == id)
                .map(|result| match field {
                    Some(field) => result.output.get(field).cloned().unwrap_or_default(),
                    None => result.output.clone(),
                })
                .map(|value| match value {
                    adam_protocol::JsonValue::String(text) => text,
                    other => other.to_string(),
                })
                .unwrap_or_default();
        }
        String::new()
    }

    fn interpolate_value(
        value: &adam_protocol::JsonValue,
        request: &adam_model::mock::MockModelRequest,
    ) -> adam_protocol::JsonValue {
        use adam_protocol::JsonValue;
        match value {
            JsonValue::String(text) => JsonValue::String(interpolate(text, request)),
            JsonValue::Array(items) => JsonValue::Array(
                items
                    .iter()
                    .map(|item| interpolate_value(item, request))
                    .collect(),
            ),
            JsonValue::Object(entries) => JsonValue::Object(
                entries
                    .iter()
                    .map(|(key, item)| (key.clone(), interpolate_value(item, request)))
                    .collect(),
            ),
            other => other.clone(),
        }
    }

    #[derive(Clone, Copy, Debug, serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    pub struct ScriptedUsage {
        #[serde(default)]
        pub input_tokens: Option<u64>,
        #[serde(default)]
        pub output_tokens: Option<u64>,
    }

    /// Appends one JSON line describing `request` to [`crate::serve::MOCK_CAPTURE_ENV`], when
    /// set. Best-effort: a test seam never fails a real server over a missing/unwritable path.
    fn append_mock_capture(model_name: &str, request: &adam_model::mock::MockModelRequest) {
        let Some(path) = std::env::var(crate::serve::MOCK_CAPTURE_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty())
        else {
            return;
        };
        let line = serde_json::json!({
            "model": model_name,
            "messages": request
                .messages
                .iter()
                .map(|message| serde_json::json!({
                    "role": message.role,
                    "text": message.text,
                }))
                .collect::<Vec<_>>(),
        });
        use std::io::Write;
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            && let Ok(serialized) = serde_json::to_string(&line)
        {
            let _ = writeln!(file, "{serialized}");
        }
    }

    /// A mock model that answers the Nth model call of a session with the Nth scripted reply,
    /// repeating the last one once the script runs out.
    ///
    /// The index is derived from the prompt rather than kept in a counter, so it is a pure
    /// function of the request: every session starts at reply 0 no matter how many other
    /// sessions the process has served, and a replayed durable step re-derives the same answer.
    /// `user_messages - 1 + tool_results` counts exactly the model calls this session has made
    /// before this one — one per user turn, plus one per tool result fed back in.
    pub fn scripted_model(name: &str, replies: Vec<ScriptedReply>) -> MockModel {
        let replies = Arc::new(replies);
        let model_name = name.to_string();
        MockModel::respond(move |request| {
            append_mock_capture(&model_name, &request);
            // A session's script is the replies whose matcher the session's opening message
            // satisfies, in catalog order. A session that matches at least one matcher runs
            // *only* those replies, so an eval with its own scripted branch is not offset by
            // the catalog's unmatched entries; a session that matches none runs the unmatched
            // replies, exactly as a catalog with no matchers always has.
            let opening = request.user_messages.first().cloned().unwrap_or_default();
            let matched: Vec<&ScriptedReply> = replies
                .iter()
                .filter(|reply| {
                    reply
                        .when_user_message_includes
                        .as_ref()
                        .is_some_and(|marker| opening.contains(marker.as_str()))
                })
                .collect();
            let selected: Vec<&ScriptedReply> = if matched.is_empty() {
                replies
                    .iter()
                    .filter(|reply| reply.when_user_message_includes.is_none())
                    .collect()
            } else {
                matched
            };
            let index = request
                .user_message_count
                .saturating_sub(1)
                .saturating_add(request.tool_results.len());
            let index = index.min(selected.len().saturating_sub(1));
            let Some(reply) = selected.get(index).copied() else {
                return MockModelResponse::from("Mock response");
            };
            MockModelResponse {
                text: reply.text.as_ref().map(|text| interpolate(text, &request)),
                tool_calls: reply
                    .tool_calls
                    .iter()
                    .map(|call| MockModelToolCall {
                        name: call.name.clone(),
                        input: call
                            .input
                            .as_ref()
                            .map(|input| interpolate_value(input, &request)),
                        id: call.id.clone(),
                    })
                    .collect(),
                usage: reply.usage.map(|usage| MockModelUsage {
                    input_tokens: usage.input_tokens,
                    output_tokens: usage.output_tokens,
                }),
            }
        })
        .with_model_id(name)
    }

    /// Registers every model in the `ADAM_MOCK_SCRIPT` catalog. A missing variable registers
    /// nothing; an unreadable or malformed catalog is reported and otherwise ignored so a server
    /// never fails to boot over a test seam.
    pub fn register_scripted_mock_models() {
        let Some(path) = std::env::var(crate::serve::MOCK_SCRIPT_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty())
        else {
            return;
        };
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(error) => {
                eprintln!("cannot read the mock catalog {path:?}: {error}");
                return;
            }
        };
        let catalog: indexmap::IndexMap<String, Vec<ScriptedReply>> =
            match serde_json::from_str(&text) {
                Ok(catalog) => catalog,
                Err(error) => {
                    eprintln!("the mock catalog {path:?} does not parse: {error}");
                    return;
                }
            };
        for (name, replies) in catalog {
            let model = scripted_model(&name, replies);
            adam_model::resolve::register_mock_model(name, model);
        }
    }
}

pub use mock::{mock, register_scripted_mock_models};
