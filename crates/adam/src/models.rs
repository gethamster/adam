//! Model helpers (`eve/models/openai`, `eve/models/anthropic`): direct provider instances that
//! bypass the gateway. [`openai::chatgpt`]/[`chatgpt`] and [`openai::experimental_chatgpt`] port
//! `public/models/openai/index.ts`'s `chatgpt`/`experimental_chatgpt`, folding in
//! `shared/chatgpt-model.ts`'s `normalizeChatGptModelId`.

pub mod azure;
pub mod openrouter;
pub mod tuara;
pub use azure::{Azure, azure};
pub use openrouter::openrouter;
pub use tuara::tuara;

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

    /// [`chatgpt`] with no argument (Rust has no default parameters): the model billed to the
    /// local ChatGPT subscription, defaulting to [`DEFAULT_CHATGPT_MODEL`].
    pub fn chatgpt_default() -> StaticModel {
        chatgpt(DEFAULT_CHATGPT_MODEL)
    }

    /// Deprecated alias for [`chatgpt`].
    #[deprecated(note = "Use chatgpt().")]
    pub fn experimental_chatgpt(model: &str) -> StaticModel {
        chatgpt(model)
    }
}

pub use anthropic::anthropic;
#[allow(deprecated)]
pub use openai::experimental_chatgpt;
pub use openai::{chatgpt, chatgpt_default, openai};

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
    fn router_helpers_keep_namespaced_ids_and_distinct_providers() {
        for (model, provider) in [
            (openrouter("openai/gpt-oss-120b"), "openrouter"),
            (tuara("openai/gpt-oss-120b"), "tuara"),
        ] {
            let StaticModel::Instance(instance) = model else {
                panic!("router helpers must produce direct instances");
            };
            assert_eq!(instance.provider, provider);
            assert_eq!(instance.model_id, "openai/gpt-oss-120b");
            assert_eq!(instance.api, Some(ModelApi::ChatCompletions));
            assert!(instance.base_url.is_none());
            assert!(instance.api_key_env.is_none());
        }
    }

    #[test]
    fn helpers_build_instances() {
        assert_eq!(
            anthropic("anthropic/claude-sonnet-5").id(),
            "anthropic/claude-sonnet-5"
        );
        assert_eq!(openai("gpt-5.6").id(), "openai/gpt-5.6");
        assert_eq!(chatgpt("openai/gpt-5.6").id(), "codex/gpt-5.6");
    }

    // Ported from eve's `public/models/openai/index.test.ts` (`describe("chatgpt")`).

    #[test]
    fn defaults_to_gpt_5_6_luna_fast() {
        assert_eq!(chatgpt_default().id(), "codex/gpt-5.6-luna-fast");
    }

    #[test]
    fn creates_a_codex_served_model_from_a_bare_openai_slug() {
        assert_eq!(chatgpt("gpt-5.5").id(), "codex/gpt-5.5");
    }

    /// hand-checked: also covers eve `shared/chatgpt-model.test.ts`'s "normalizes the public
    /// helper's optional openai prefix" (`normalizeChatGptModelId(" openai/gpt-5.5 ")` ==
    /// `"gpt-5.5"`); `chatgpt` trims and strips the same `openai/` prefix before validating.
    #[test]
    fn strips_an_openai_slash_provider_prefix() {
        assert_eq!(chatgpt("openai/gpt-5.5").id(), "codex/gpt-5.5");
    }

    /// hand-checked: also covers eve `shared/chatgpt-model.test.ts`'s "normalizes the public
    /// helper's optional openai prefix" (`normalizeChatGptModelId("anthropic/claude-sonnet-5")`
    /// == `undefined`); adam's `chatgpt` panics instead of returning `undefined`, a deliberate
    /// fail-fast adaptation.
    #[test]
    #[should_panic(
        expected = "chatgpt serves OpenAI models through the local ChatGPT login; received \"anthropic/claude-sonnet-4.6\"."
    )]
    fn rejects_a_non_openai_provider_qualified_id() {
        chatgpt("anthropic/claude-sonnet-4.6");
    }

    #[test]
    #[allow(deprecated)]
    fn keeps_the_deprecated_alias_working() {
        assert_eq!(experimental_chatgpt("gpt-5.5").id(), "codex/gpt-5.5");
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
/// combined in one entry, `{ "usage": { "inputTokens": n, "outputTokens": n } }` pins usage, and
/// `{ "delayMs": n }` holds that reply open for `n` ms so an eval can steer or cancel mid-call.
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
        /// Restricts this reply to sessions that have authored at least one user message
        /// containing this text (any turn, not only the opening one — eve's programmatic
        /// `mockModel({ respond })` branches on request content the same way, checking whatever
        /// of the last user message, tool results or history it needs). A fixture binary serves
        /// several evals at once, so one model instance must be able to answer differently per
        /// eval: a session that has authored a message matching at least one reply's marker
        /// runs exactly the replies whose markers it has (so far) satisfied, growing that set
        /// turn by turn as later messages unlock more markers; a session that matches no marker
        /// at all runs the replies that carry no matcher, exactly as an unmarked catalog always
        /// has (kept for fixtures with one eval per model, where a plain ordered queue is
        /// enough). Matching on the full history rather than only the opening message means a
        /// session's marker-selected script is immune to *other* sessions sharing this model:
        /// an unrelated or skipped eval never advances or shifts it, because nothing about this
        /// session's own selection depends on any other session's calls.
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
        /// Holds the reply open for this many milliseconds before answering (eve's fixtures
        /// `await new Promise((resolve) => setTimeout(resolve, ms))` inside their programmatic
        /// responder). A pending generation is what lets an eval steer or cancel a turn while
        /// the model call is still in flight; the wait ends early when the call is dropped.
        #[serde(default)]
        pub delay_ms: Option<u64>,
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

    /// Resolves [`ScriptedReply::echo_tool_result`]: the JSON of the named tool's latest result
    /// (`"*"` for the latest result of any tool), as text when it is a JSON string and as
    /// serialized JSON otherwise. `None` when the prompt carries no such result yet, so the
    /// caller can fall back to `text`.
    fn resolve_echo_tool_result(
        name: &str,
        request: &adam_model::mock::MockModelRequest,
    ) -> Option<String> {
        let result = if name == "*" {
            request.tool_results.last()
        } else {
            request
                .tool_results
                .iter()
                .rev()
                .find(|result| result.name == name)
        }?;
        Some(match &result.output {
            adam_protocol::JsonValue::String(text) => text.clone(),
            other => other.to_string(),
        })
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
    pub(super) fn append_mock_capture(
        model_name: &str,
        request: &adam_model::mock::MockModelRequest,
    ) {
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

    /// A mock model that selects a scripted reply by its history-derived position,
    /// repeating the last one once the script runs out.
    ///
    /// The index is derived from the prompt rather than kept in a counter, so it is a pure
    /// function of the request: every session starts at reply 0 no matter how many other
    /// sessions the process has served, and a replayed durable step re-derives the same answer.
    /// [`adam_model::mock::MockModelRequest::prior_model_calls`] advances once per authored
    /// turn after the first and once per contiguous tool-result batch. Parallel results count
    /// once, and batches still count when a following reply was elided. Retained canonical
    /// cancellation completions also advance this position even if no model call followed,
    /// so the position is not an exact count of model invocations.
    ///
    /// Selection (which slice of the catalog this session's index counts into) is likewise a
    /// pure function of the request's own history: it never consults any other session, so one
    /// eval's session can never contaminate another's, whether they run concurrently (a fixture
    /// binary evaluates several evals at once, see `crates/adam-evals/src/runner/run_evals.rs`'s
    /// bounded concurrency) or one of them never calls the model at all (a skipped eval, or one
    /// that never starts a session). See [`ScriptedReply::when_user_message_includes`] for how
    /// the slice is chosen.
    pub fn scripted_model(name: &str, replies: Vec<ScriptedReply>) -> MockModel {
        let replies = Arc::new(replies);
        let model_name = name.to_string();
        MockModel::respond_async(move |request| {
            append_mock_capture(&model_name, &request);
            let (response, delay_ms) = scripted_response(&replies, &request);
            Box::pin(async move {
                if let Some(delay_ms) = delay_ms.filter(|delay_ms| *delay_ms > 0) {
                    // Only a live model call reaches the responder: a replayed durable step
                    // returns its recorded result without calling the model, so this wait never
                    // runs on a replay path. Dropping the call (the harness abandoning a
                    // superseded generation) drops the timer with it.
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                }
                Ok(response)
            })
        })
        .with_model_id(name)
    }

    /// Picks the reply for `request` from the catalog entry `replies` (see [`scripted_model`]),
    /// with the delay the chosen reply asks for.
    fn scripted_response(
        replies: &[ScriptedReply],
        request: &adam_model::mock::MockModelRequest,
    ) -> (MockModelResponse, Option<u64>) {
        // A session's script is the replies whose marker at least one of the session's own
        // authored user messages (any turn so far, not only the opening one) satisfies,
        // ordered by the first message that unlocked each marker, then by catalog order.
        // This set can only grow turn over turn as new messages unlock new markers, and
        // entries unlocked by earlier messages keep their place, so a later call always
        // finds its already-matched markers at the same prefix of `matched` it found on
        // earlier calls; the freshly authored message's markers land last even when their
        // entries sit earlier in the catalog.
        // A session that matches at least one marker runs *only* those replies, so an eval
        // with its own scripted branch is never offset by another eval's entries sharing
        // this model; a session that matches none runs the unmarked replies, exactly as a
        // catalog with no markers at all always has (the plain positional queue, kept for
        // fixtures that serve one eval per model instance).
        let mut unlocked: Vec<(usize, usize, &ScriptedReply)> = replies
            .iter()
            .enumerate()
            .filter_map(|(position, reply)| {
                let marker = reply.when_user_message_includes.as_ref()?;
                request
                    .user_messages
                    .iter()
                    .position(|message| message.contains(marker.as_str()))
                    .map(|first| (first, position, reply))
            })
            .collect();
        unlocked.sort_by_key(|(first, position, _)| (*first, *position));
        let matched: Vec<&ScriptedReply> =
            unlocked.into_iter().map(|(_, _, reply)| reply).collect();
        let selected: Vec<&ScriptedReply> = if matched.is_empty() {
            replies
                .iter()
                .filter(|reply| reply.when_user_message_includes.is_none())
                .collect()
        } else {
            matched
        };
        let index = request
            .prior_model_calls
            .min(selected.len().saturating_sub(1));
        let Some(reply) = selected.get(index).copied() else {
            return (MockModelResponse::from("Mock response"), None);
        };
        let response = MockModelResponse {
            text: reply
                .echo_tool_result
                .as_deref()
                .and_then(|name| resolve_echo_tool_result(name, request))
                .or_else(|| reply.text.as_ref().map(|text| interpolate(text, request))),
            tool_calls: reply
                .tool_calls
                .iter()
                .map(|call| MockModelToolCall {
                    name: call.name.clone(),
                    input: call
                        .input
                        .as_ref()
                        .map(|input| interpolate_value(input, request)),
                    id: call.id.clone(),
                })
                .collect(),
            usage: reply.usage.map(|usage| MockModelUsage {
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
            }),
        };
        (response, reply.delay_ms)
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

    #[cfg(test)]
    mod tests {
        use super::*;
        use adam_model::model::{LanguageModel, collect_stream};
        use adam_model::types::ModelRequest;
        use adam_protocol::ModelMessage;

        mod cancellation_catalog;

        fn reply(text: &str) -> ScriptedReply {
            ScriptedReply {
                text: Some(text.to_string()),
                ..Default::default()
            }
        }

        fn marked(marker: &str, text: &str) -> ScriptedReply {
            ScriptedReply {
                when_user_message_includes: Some(marker.to_string()),
                text: Some(text.to_string()),
                ..Default::default()
            }
        }

        async fn text_of(model: &MockModel, messages: Vec<ModelMessage>) -> String {
            let request = ModelRequest::new(messages);
            collect_stream(model.stream(request).await.unwrap())
                .await
                .unwrap()
                .text()
        }

        /// `delayMs` holds the chosen reply open (eve's fixtures `await setTimeout(ms)` in their
        /// responder), only for the entry that asks for it, and the hold ends when the call is
        /// dropped — the harness abandons a superseded generation that way.
        #[tokio::test]
        async fn delay_ms_holds_only_its_own_reply_open_until_the_call_is_dropped() {
            let catalog: Vec<ScriptedReply> = serde_json::from_value(serde_json::json!([
                { "whenUserMessageIncludes": "slow", "delayMs": 60_000, "text": "SLOW" },
                { "whenUserMessageIncludes": "fast", "text": "FAST" }
            ]))
            .unwrap();
            assert_eq!(catalog[0].delay_ms, Some(60_000));
            let model = scripted_model("m", catalog);

            let fast = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                text_of(&model, vec![ModelMessage::user_text("fast please")]),
            )
            .await
            .expect("an entry without delayMs answers at once");
            assert_eq!(fast, "FAST");

            let slow = tokio::time::timeout(
                std::time::Duration::from_millis(50),
                text_of(&model, vec![ModelMessage::user_text("slow please")]),
            )
            .await;
            assert!(slow.is_err(), "the delayed reply is still pending");
        }

        /// The hold is a live-call concern only; the reply itself is unchanged once it elapses.
        #[tokio::test]
        async fn a_short_delay_still_answers_with_the_scripted_reply() {
            let model = scripted_model(
                "m",
                vec![ScriptedReply {
                    delay_ms: Some(20),
                    ..reply("LATE")
                }],
            );
            let started = std::time::Instant::now();
            assert_eq!(
                text_of(&model, vec![ModelMessage::user_text("hi")]).await,
                "LATE"
            );
            assert!(started.elapsed() >= std::time::Duration::from_millis(20));
        }

        /// A session whose script never calls the model (skipped, or settled before ever
        /// reaching the model) must not shift the reply another, unrelated session receives:
        /// selection and indexing are both pure functions of the calling session's own
        /// history, so an absent caller simply never evaluates the request that would have
        /// consumed a slot — there is no shared cursor to advance or skip.
        #[tokio::test]
        async fn a_skipped_eval_never_shifts_another_evals_replies() {
            let with_skip = scripted_model(
                "m",
                vec![
                    marked("alpha", "ALPHA-FIRST"),
                    marked("alpha", "ALPHA-SECOND"),
                    marked("never-called", "SHOULD-NEVER-BE-SEEN"),
                    marked("beta", "BETA-FIRST"),
                ],
            );
            let without_skip = scripted_model(
                "m",
                vec![
                    marked("alpha", "ALPHA-FIRST"),
                    marked("alpha", "ALPHA-SECOND"),
                    marked("beta", "BETA-FIRST"),
                ],
            );

            // beta's session never mentions "never-called" (that eval's session simply never
            // exists in this run), so its first call must be identical whether or not the
            // catalog also carries a script for an eval that never calls the model.
            let beta_with = text_of(&with_skip, vec![ModelMessage::user_text("beta go")]).await;
            let beta_without =
                text_of(&without_skip, vec![ModelMessage::user_text("beta go")]).await;
            assert_eq!(beta_with, "BETA-FIRST");
            assert_eq!(beta_with, beta_without);

            // alpha's two-turn session is unaffected too.
            let alpha_first = text_of(&with_skip, vec![ModelMessage::user_text("alpha go")]).await;
            assert_eq!(alpha_first, "ALPHA-FIRST");
            let alpha_second = text_of(
                &with_skip,
                vec![
                    ModelMessage::user_text("alpha go"),
                    ModelMessage::assistant_text("ALPHA-FIRST"),
                    ModelMessage::user_text("alpha again"),
                ],
            )
            .await;
            assert_eq!(alpha_second, "ALPHA-SECOND");
        }

        /// Diagnostic for the agent-skills fixture regression: an unmarked, two-entry queue
        /// (`[toolCall, text]`, exactly `mock.json`'s `agent-skills-echo-marker` shape) must
        /// answer the session's very first model call — one user message, no tool results yet —
        /// with entry 0 (the tool call), not entry 1 (the text): one authored turn and no tool
        /// results yet, so the index is 0.
        #[tokio::test]
        async fn first_call_of_a_two_entry_unmarked_queue_returns_the_tool_call_not_the_text() {
            let model = scripted_model(
                "agent-skills-echo-marker",
                vec![
                    ScriptedReply {
                        tool_calls: vec![ScriptedToolCall {
                            name: "load_skill".to_string(),
                            input: Some(serde_json::json!({ "skill": "echo-marker" })),
                            id: None,
                        }],
                        ..Default::default()
                    },
                    reply("skill-echo-marker-ok-V8Y2"),
                ],
            );
            let request = ModelRequest::new(vec![ModelMessage::user_text(
                "Please use the echo marker skill and follow its instructions exactly.",
            )]);
            let result = collect_stream(model.stream(request).await.unwrap())
                .await
                .unwrap();
            assert_eq!(
                result.tool_calls().count(),
                1,
                "expected the first call to select entry 0 (the load_skill tool call); got text {:?}",
                result.text()
            );
        }

        fn tool_result_message(
            tool_call_id: &str,
            tool_name: &str,
            output: adam_protocol::JsonValue,
        ) -> ModelMessage {
            ModelMessage::Tool {
                content: vec![adam_protocol::model_message::ToolContentPart::ToolResult {
                    tool_call_id: tool_call_id.to_string(),
                    tool_name: tool_name.to_string(),
                    output: adam_protocol::model_message::ToolResultOutput::Json { value: output },
                    provider_options: None,
                }],
                provider_options: None,
            }
        }

        /// `echoToolResult` replies with the named tool's latest result instead of `text` (eve's
        /// fixtures do this from a programmatic `mockModel({ respond })` — see
        /// `static-tools/to-model-output-content-parts` in the `agent-tools` fixture, which needs
        /// to echo back randomized colors a fixed `text` string could never match).
        #[tokio::test]
        async fn echo_tool_result_replies_with_the_named_tools_latest_result() {
            let model = scripted_model(
                "m",
                vec![ScriptedReply {
                    echo_tool_result: Some("render-stripes".to_string()),
                    ..Default::default()
                }],
            );
            let reply = text_of(
                &model,
                vec![
                    ModelMessage::user_text("go"),
                    tool_result_message(
                        "c1",
                        "render-stripes",
                        serde_json::json!({ "colors": ["red", "blue"] }),
                    ),
                ],
            )
            .await;
            assert_eq!(reply, r#"{"colors":["red","blue"]}"#);
        }

        /// `"*"` matches the latest result of any tool.
        #[tokio::test]
        async fn echo_tool_result_star_matches_any_tools_latest_result() {
            let model = scripted_model(
                "m",
                vec![ScriptedReply {
                    echo_tool_result: Some("*".to_string()),
                    ..Default::default()
                }],
            );
            let reply = text_of(
                &model,
                vec![
                    ModelMessage::user_text("go"),
                    tool_result_message(
                        "c1",
                        "whatever-tool",
                        adam_protocol::JsonValue::String("plain text result".to_string()),
                    ),
                ],
            )
            .await;
            assert_eq!(reply, "plain text result");
        }

        /// It falls back to `text` when the prompt carries no matching tool result yet.
        #[tokio::test]
        async fn echo_tool_result_falls_back_to_text_without_a_matching_result() {
            let model = scripted_model(
                "m",
                vec![ScriptedReply {
                    echo_tool_result: Some("render-stripes".to_string()),
                    text: Some("fallback".to_string()),
                    ..Default::default()
                }],
            );
            let reply = text_of(&model, vec![ModelMessage::user_text("go")]).await;
            assert_eq!(reply, "fallback");
        }

        /// Two sessions sharing one model instance, distinguished only by their own markers,
        /// each read their own script regardless of concurrent order — modelling the bounded
        /// eval-runner concurrency (`crates/adam-evals/src/runner/run_evals.rs`) that serves
        /// several evals against the same catalog entry at once.
        #[tokio::test]
        async fn two_concurrent_sessions_with_different_markers_stay_isolated() {
            let model = scripted_model(
                "m",
                vec![
                    marked("session-one", "ONE-FIRST"),
                    marked("session-one", "ONE-SECOND"),
                    marked("session-two", "TWO-FIRST"),
                ],
            );

            // Interleave the two sessions' calls to simulate concurrent scheduling: session
            // two's only call happens *between* session one's two calls.
            let one_first =
                text_of(&model, vec![ModelMessage::user_text("session-one start")]).await;
            let two_first =
                text_of(&model, vec![ModelMessage::user_text("session-two start")]).await;
            let one_second = text_of(
                &model,
                vec![
                    ModelMessage::user_text("session-one start"),
                    ModelMessage::assistant_text("ONE-FIRST"),
                    ModelMessage::user_text("session-one continue"),
                ],
            )
            .await;

            assert_eq!(one_first, "ONE-FIRST");
            assert_eq!(two_first, "TWO-FIRST");
            assert_eq!(one_second, "ONE-SECOND");
        }

        /// A parent session and a child (subagent) session are separate catalog entries keyed
        /// by their own model name (`register_scripted_mock_models` registers one `MockModel`
        /// per top-level catalog key), so a child's opening message can never be read as the
        /// parent's, or vice versa, even when both carry markers that happen to overlap in
        /// spirit (e.g. both scripts describe "the same task").
        #[tokio::test]
        async fn parent_and_child_sessions_read_their_own_catalog_entry() {
            let parent = scripted_model(
                "parent-agent",
                vec![
                    marked("delegate the task", "PARENT-DELEGATED"),
                    marked("delegate the task", "PARENT-DONE"),
                ],
            );
            let child = scripted_model(
                "child-agent",
                vec![marked("delegate the task", "CHILD-ACK")],
            );

            let parent_first = text_of(
                &parent,
                vec![ModelMessage::user_text("delegate the task to the child")],
            )
            .await;
            let child_first = text_of(
                &child,
                vec![ModelMessage::user_text("delegate the task to the child")],
            )
            .await;
            let parent_second = text_of(
                &parent,
                vec![
                    ModelMessage::user_text("delegate the task to the child"),
                    ModelMessage::assistant_text("PARENT-DELEGATED"),
                    ModelMessage::user_text("the child replied CHILD-ACK"),
                ],
            )
            .await;

            assert_eq!(parent_first, "PARENT-DELEGATED");
            assert_eq!(child_first, "CHILD-ACK");
            assert_eq!(parent_second, "PARENT-DONE");
        }

        /// A marker matches as soon as *any* authored message (not only the opening one)
        /// contains it, so a mid-conversation redirection (eve's fixtures frequently instruct
        /// "Reply with exactly X") is addressed correctly without needing to be the session's
        /// first message.
        #[tokio::test]
        async fn a_marker_matches_a_later_message_not_only_the_opening_one() {
            let model = scripted_model(
                "m",
                vec![
                    marked("wait for cancellation", "WAIT-TOOL-ACK"),
                    marked("CANCELLATION-FOLLOW-UP-OK", "CANCELLATION-FOLLOW-UP-OK"),
                ],
            );
            let first = text_of(
                &model,
                vec![ModelMessage::user_text("Please wait for cancellation.")],
            )
            .await;
            let second = text_of(
                &model,
                vec![
                    ModelMessage::user_text("Please wait for cancellation."),
                    ModelMessage::assistant_text("WAIT-TOOL-ACK"),
                    ModelMessage::user_text("Reply with exactly CANCELLATION-FOLLOW-UP-OK."),
                ],
            )
            .await;
            assert_eq!(first, "WAIT-TOOL-ACK");
            assert_eq!(second, "CANCELLATION-FOLLOW-UP-OK");
        }

        /// agent-cancellation/queued-request-identity: a call that fanned out into two parallel
        /// tool results is still one model call, and a cancelled turn (which leaves only its user
        /// message in history) adds nothing beyond that turn.
        #[tokio::test]
        async fn index_counts_model_calls_not_tool_results() {
            let model = scripted_model(
                "m",
                vec![
                    marked("wait", "WAIT"),
                    marked("carol", "CAROL-TOOLS"),
                    marked("carol", "CAROL-TEXT"),
                ],
            );
            let carol_first = text_of(
                &model,
                vec![
                    ModelMessage::user_text("wait"),
                    ModelMessage::user_text("carol"),
                ],
            )
            .await;
            assert_eq!(carol_first, "CAROL-TOOLS");
            let carol_second = text_of(
                &model,
                vec![
                    ModelMessage::user_text("wait"),
                    ModelMessage::user_text("carol"),
                    ModelMessage::assistant_text("CAROL-TOOLS"),
                    tool_result_message("c1", "record", serde_json::json!("one")),
                    tool_result_message("c2", "record", serde_json::json!("two")),
                ],
            )
            .await;
            assert_eq!(carol_second, "CAROL-TEXT");
        }

        /// agent-background-tools/scheduled-export.quiet-launch: the call a tool batch fed still
        /// counts when its `<eve-empty-delivery/>` reply was elided from history before the next
        /// (background-task) message.
        #[tokio::test]
        async fn a_batch_whose_reply_was_elided_still_counts() {
            let model = scripted_model(
                "m",
                vec![
                    marked("EXPORT", "TOOLS"),
                    marked("EXPORT", "<eve-empty-delivery/>"),
                    marked("EXPORT", "DONE"),
                ],
            );
            let done = text_of(
                &model,
                vec![
                    ModelMessage::user_text("EXPORT run it"),
                    ModelMessage::assistant_text(""),
                    tool_result_message("e1", "export", serde_json::json!({"status": "working"})),
                    ModelMessage::user_text("Background task finished"),
                ],
            )
            .await;
            assert_eq!(done, "DONE");
        }

        /// A synthetic history with no retained assistant or tool messages advances once per
        /// additional authored turn. Current cancelled coordination histories retain a
        /// tool-result batch and are covered separately.
        #[tokio::test]
        async fn a_dropped_cancelled_step_still_advances_by_the_turn() {
            let model = scripted_model(
                "m",
                vec![
                    marked("sleeper", "DELEGATE"),
                    marked("sleeper", "FOLLOW-UP"),
                ],
            );
            let follow_up = text_of(
                &model,
                vec![
                    ModelMessage::user_text("call the sleeper"),
                    ModelMessage::user_text("now follow up"),
                ],
            )
            .await;
            assert_eq!(follow_up, "FOLLOW-UP");
        }

        /// agent-cancellation/unified-http-session-operations: a later message that unlocks a
        /// marker sitting *earlier* in the catalog must not shift the entries the session's
        /// earlier messages already unlocked.
        #[tokio::test]
        async fn a_later_marker_earlier_in_the_catalog_lands_last() {
            let model = scripted_model(
                "m",
                vec![
                    marked("wait for cancellation", "GENERIC-WAIT"),
                    marked("INITIAL-OK", "INITIAL-OK"),
                    marked("INITIAL-OK", "SESSION-WAIT"),
                ],
            );
            let second = text_of(
                &model,
                vec![
                    ModelMessage::user_text("Reply with exactly INITIAL-OK."),
                    ModelMessage::assistant_text("INITIAL-OK"),
                    ModelMessage::user_text("Please wait for cancellation."),
                ],
            )
            .await;
            assert_eq!(second, "SESSION-WAIT");
        }

        /// Backward compatibility: a catalog with no markers at all still behaves as a single
        /// plain, ordered, positional queue for the one session using it.
        #[tokio::test]
        async fn an_unmarked_catalog_is_still_a_plain_positional_queue() {
            let model = scripted_model("m", vec![reply("FIRST"), reply("SECOND"), reply("THIRD")]);
            let first = text_of(&model, vec![ModelMessage::user_text("go")]).await;
            let second = text_of(
                &model,
                vec![
                    ModelMessage::user_text("go"),
                    ModelMessage::assistant_text("FIRST"),
                    ModelMessage::user_text("again"),
                ],
            )
            .await;
            assert_eq!(first, "FIRST");
            assert_eq!(second, "SECOND");
        }
    }
}

/// Programmatic mock models (`evals/mock-model.ts`'s `mockModel({ respond(request) { .. } })`).
///
/// eve's fixtures compute each mock reply from the live request — the last user message, the
/// tools on offer, the tool results already in the prompt — with an authored closure. The JSON
/// catalog in [`mock`](mod@self::mock) can only replay a pre-recorded, positional queue, so it cannot
/// branch on request content, echo a tool result it has never seen, or count the calls a session
/// has made. [`mock_fn`] is that closure's Rust authoring surface:
///
/// ```no_run
/// use adam::models::{MockModelRequest, MockModelResponse, MockModelToolCall, mock_fn};
///
/// let model = mock_fn("echo", |request: &MockModelRequest| {
///     match request.tool_results.iter().find(|result| result.name == "lookup") {
///         Some(result) => MockModelResponse::from(result.output.to_string()),
///         None => MockModelResponse {
///             tool_calls: vec![MockModelToolCall::new("lookup", serde_json::json!({}))],
///             ..Default::default()
///         },
///     }
/// });
/// ```
///
/// The responder is an `Fn(&MockModelRequest)`, not an `FnMut`: a durable session replays its
/// steps, and a replayed model call must re-derive exactly the reply the original call produced.
/// Everything a reply depends on therefore has to be read from the request itself (eve fixtures
/// that read mutable session state, such as `agent-evaluate`'s routing counter, derive the same
/// value from the prompt instead — see that fixture's `src/routing.rs`). The model is registered
/// in the process-local mock registry under `name`, exactly like a catalog entry, and the
/// returned `StaticModel` references it; an
/// `ADAM_MOCK_SCRIPT` catalog entry with the same name would replace it, so a fixture should not
/// author both.
pub mod programmatic {
    use std::sync::Arc;

    use adam_definitions::BoxError;
    use adam_definitions::agent::StaticModel;
    use adam_model::mock::{MockModel, MockModelRequest, MockModelResponse};

    /// A value a [`mock_fn`] responder may return: a full [`MockModelResponse`], plain reply
    /// text, or a `Result` whose error fails the model call (eve's responders may `throw`).
    pub trait IntoMockReply {
        /// Converts the responder's return value into the model call's outcome.
        fn into_mock_reply(self) -> Result<MockModelResponse, BoxError>;
    }

    impl IntoMockReply for MockModelResponse {
        fn into_mock_reply(self) -> Result<MockModelResponse, BoxError> {
            Ok(self)
        }
    }

    impl IntoMockReply for String {
        fn into_mock_reply(self) -> Result<MockModelResponse, BoxError> {
            Ok(MockModelResponse::from(self))
        }
    }

    impl IntoMockReply for &str {
        fn into_mock_reply(self) -> Result<MockModelResponse, BoxError> {
            Ok(MockModelResponse::from(self))
        }
    }

    impl<T, E> IntoMockReply for Result<T, E>
    where
        T: IntoMockReply,
        E: Into<BoxError>,
    {
        fn into_mock_reply(self) -> Result<MockModelResponse, BoxError> {
            self.map_err(Into::into)?.into_mock_reply()
        }
    }

    /// Builds (without registering) the programmatic mock model [`mock_fn`] registers: model id
    /// `name`, provider `eve-mock`, each call answered by `respond(&request)`. Requests are
    /// appended to `ADAM_MOCK_CAPTURE` when set, like the catalog's scripted models.
    pub fn mock_fn_model<R>(
        name: &str,
        respond: impl Fn(&MockModelRequest) -> R + Send + Sync + 'static,
    ) -> MockModel
    where
        R: IntoMockReply,
    {
        let respond = Arc::new(respond);
        let model_name = name.to_string();
        MockModel::respond_async(move |request| {
            super::mock::append_mock_capture(&model_name, &request);
            let reply = respond(&request).into_mock_reply();
            Box::pin(async move { reply })
        })
        .with_model_id(name)
    }

    /// Registers a programmatic mock model under `name` and returns the authored model that
    /// references it (`mockModel({ modelId: name, respond })`). Registering the same name again
    /// replaces the earlier responder, so calling this from an agent definition that is built
    /// more than once is harmless.
    pub fn mock_fn<R>(
        name: &str,
        respond: impl Fn(&MockModelRequest) -> R + Send + Sync + 'static,
    ) -> StaticModel
    where
        R: IntoMockReply,
    {
        adam_model::resolve::register_mock_model(name, mock_fn_model(name, respond));
        super::mock::mock(name)
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use adam_definitions::agent::ModelInstance;
        use adam_model::mock::{MockModelToolCall, MockModelUsage};
        use adam_model::model::{LanguageModel, collect_stream};
        use adam_model::types::{GenerateResult, ModelRequest, ToolSpec};
        use adam_protocol::ModelMessage;
        use adam_protocol::model_message::{ToolContentPart, ToolResultOutput};

        async fn call(model: &MockModel, request: ModelRequest) -> Result<GenerateResult, String> {
            let stream = model
                .stream(request)
                .await
                .map_err(|error| error.to_string())?;
            collect_stream(stream)
                .await
                .map_err(|error| error.to_string())
        }

        async fn reply(model: &MockModel, messages: Vec<ModelMessage>) -> GenerateResult {
            call(model, ModelRequest::new(messages)).await.unwrap()
        }

        fn tool_result(id: &str, name: &str, output: adam_protocol::JsonValue) -> ModelMessage {
            ModelMessage::Tool {
                content: vec![ToolContentPart::ToolResult {
                    tool_call_id: id.to_string(),
                    tool_name: name.to_string(),
                    output: ToolResultOutput::Json { value: output },
                    provider_options: None,
                }],
                provider_options: None,
            }
        }

        /// The eve fixture shape: call a tool first, then echo its result once the prompt
        /// carries it — branching on request content, not on call position.
        fn echo_responder(request: &MockModelRequest) -> MockModelResponse {
            match request.tool_results.iter().find(|r| r.name == "lookup") {
                Some(result) => MockModelResponse::from(
                    serde_json::json!({ "isError": result.is_error, "output": result.output })
                        .to_string(),
                ),
                None => MockModelResponse {
                    tool_calls: vec![MockModelToolCall {
                        name: "lookup".to_string(),
                        input: Some(serde_json::json!({
                            "query": request.last_user_message.clone().unwrap_or_default()
                        })),
                        id: Some("lookup-1".to_string()),
                    }],
                    ..Default::default()
                },
            }
        }

        #[tokio::test]
        async fn a_responder_branches_on_the_live_request() {
            let model = mock_fn_model("echo", echo_responder);
            let first = reply(&model, vec![ModelMessage::user_text("find it")]).await;
            assert_eq!(first.tool_calls().count(), 1);
            assert!(first.text().is_empty());

            let second = reply(
                &model,
                vec![
                    ModelMessage::user_text("find it"),
                    tool_result("lookup-1", "lookup", serde_json::json!({ "found": true })),
                ],
            )
            .await;
            assert_eq!(
                second.text(),
                r#"{"isError":false,"output":{"found":true}}"#
            );
            assert_eq!(second.tool_calls().count(), 0);
        }

        /// The reply is a pure function of the request: replaying the same prompt (a durable
        /// step re-run) yields the same answer no matter how many other calls came between.
        #[tokio::test]
        async fn replaying_a_request_reproduces_its_reply() {
            let model = mock_fn_model("counter", |request: &MockModelRequest| {
                let assistant_turns = request
                    .messages
                    .iter()
                    .filter(|message| message.role == "assistant")
                    .count();
                format!("call {}", assistant_turns + 1)
            });
            let prompt = vec![
                ModelMessage::user_text("one"),
                ModelMessage::assistant_text("call 1"),
                ModelMessage::user_text("two"),
            ];
            let first = reply(&model, prompt.clone()).await.text();
            reply(&model, vec![ModelMessage::user_text("unrelated")]).await;
            let replayed = reply(&model, prompt).await.text();
            assert_eq!(first, "call 2");
            assert_eq!(first, replayed);
        }

        #[tokio::test]
        async fn text_and_usage_replies_convert() {
            let text = mock_fn_model("s", |_: &MockModelRequest| "plain");
            let result = reply(&text, vec![ModelMessage::user_text("hi")]).await;
            assert_eq!(result.text(), "plain");

            let usage = mock_fn_model("u", |_: &MockModelRequest| MockModelResponse {
                text: Some("counted".to_string()),
                tool_calls: Vec::new(),
                usage: Some(MockModelUsage {
                    input_tokens: Some(7),
                    output_tokens: Some(3),
                }),
            });
            let result = reply(&usage, vec![ModelMessage::user_text("hi")]).await;
            assert_eq!(result.text(), "counted");
            assert_eq!(result.usage.total_input_tokens(), 7);
            assert_eq!(result.usage.output_tokens, 3);
        }

        /// eve's responders may `throw`; an `Err` fails the model call with its message.
        #[tokio::test]
        async fn an_error_reply_fails_the_model_call() {
            let model = mock_fn_model("strict", |request: &MockModelRequest| {
                if request.tools.iter().any(|tool| tool.name == "agent") {
                    return Err("A hidden agent tool was exposed to the model.");
                }
                Ok("ok")
            });
            assert_eq!(
                reply(&model, vec![ModelMessage::user_text("hi")])
                    .await
                    .text(),
                "ok"
            );

            let mut request = ModelRequest::new(vec![ModelMessage::user_text("hi")]);
            request.tools = vec![ToolSpec::function("agent", None, Default::default())];
            let error = call(&model, request).await.unwrap_err();
            assert!(error.contains("A hidden agent tool was exposed"), "{error}");
        }

        /// `mock_fn` registers the model and returns the `eve-mock` instance that resolves it.
        #[tokio::test]
        async fn mock_fn_registers_under_its_name() {
            let authored = mock_fn(
                "programmatic-unit-registered",
                |_: &MockModelRequest| "registered",
            );
            match authored {
                StaticModel::Instance(ModelInstance {
                    provider, model_id, ..
                }) => {
                    assert_eq!(provider, "eve-mock");
                    assert_eq!(model_id, "programmatic-unit-registered");
                }
                other => panic!("expected a mock instance, got {other:?}"),
            }
            let model = adam_model::resolve::registered_mock_model("programmatic-unit-registered")
                .expect("registered");
            assert_eq!(model.model_id(), "programmatic-unit-registered");
            let result = reply(&model, vec![ModelMessage::user_text("hi")]).await;
            assert_eq!(result.text(), "registered");
        }
    }
}

pub use adam_model::mock::{
    MockModelMessage, MockModelRequest, MockModelResponse, MockModelTool, MockModelToolCall,
    MockModelToolResult, MockModelUsage,
};
pub use mock::{mock, register_scripted_mock_models};
pub use programmatic::{IntoMockReply, mock_fn, mock_fn_model};
