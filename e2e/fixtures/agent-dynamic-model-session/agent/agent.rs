// eve resolves this agent's model with `defineDynamic({ events: { "session.started": ... } })`,
// selecting either the real configured model or (under the mock sentinel) `"openai/gpt-5.6-sol"`
// while a separate `EVE_MOCK_AUTHORED_MODELS=1` env var tells eve's own test harness to globally
// intercept every model id and reroute it through the scripted mock responder, so the *reported*
// `modelId` on `step.started` stays whatever was authored.
//
// adam has no such global model-id interception: `adam::models::mock(name)` IS the model
// identity the mock registry resolves (see `crates/adam/src/models.rs`), so the dynamic resolver
// below selects the mock model directly. The reported `step.started` `modelId` is therefore
// `"eve-mock/agent-dynamic-model-session"` (`{provider}/{model_id}`, see
// `StaticModel::Instance::id()` in `crates/adam-definitions/src/agent.rs`), which the evals check
// for directly instead of eve's `selectedModel` constant.
//
// The mock's replies are keyed on the message content (a port of eve's `mockModel(respond)`
// shape) rather than on a per-session reply index: both evals in this fixture drive fresh
// sessions with different first messages, which one ordered `mock.json` queue cannot serve.
// Registration runs once, as a side effect of evaluating the `model:` expression when
// `__adam_default()` builds this definition at process boot, before any turn.
adam::agent! {
    description: "Session-scoped dynamic model selection test fixture.",
    model: dynamic_model(),
}

/// Registers the content-keyed mock responder, then builds the `session.started` resolver
/// that selects it.
fn dynamic_model() -> adam::AgentModel {
    adam::model::resolve::register_mock_model(MOCK_MODEL, respond_model());
    adam::dynamic!(model {
        "session.started": |_event: adam::JsonValue, ctx: adam::DynamicResolveContext| async move {
            if !ctx.messages.is_empty() {
                return Err(anyhow::anyhow!(
                    "session.started dynamic model resolver ran after session history existed"
                ));
            }
            Ok::<adam::ModelSelection, anyhow::Error>(adam::ModelSelection {
                model: adam::models::mock(MOCK_MODEL),
                reasoning: None,
                model_context_window_tokens: Some(1_000_000),
                model_options: None,
            })
        }
    })
}

/// The mock model name this fixture's evals see as `eve-mock/agent-dynamic-model-session`.
const MOCK_MODEL: &str = "agent-dynamic-model-session";

fn respond_model() -> adam::model::mock::MockModel {
    adam::model::mock::MockModel::respond(respond).with_model_id(MOCK_MODEL)
}

/// Branches on the latest user message: a request to wait for cancellation calls the
/// `wait-for-cancellation` tool once, and `Reply with exactly the text "..."` echoes the quoted
/// text (the second call of the cancellation turn carries the tool result and simply replies).
fn respond(request: adam::model::mock::MockModelRequest) -> adam::model::mock::MockModelResponse {
    use adam::model::mock::{MockModelResponse, MockModelToolCall};

    let message = request.last_user_message.clone().unwrap_or_default();
    if message.contains("wait-for-cancellation")
        && !request
            .tool_results
            .iter()
            .any(|result| result.name == "wait-for-cancellation")
    {
        return MockModelResponse {
            text: None,
            tool_calls: vec![MockModelToolCall {
                name: "wait-for-cancellation".to_string(),
                input: Some(adam::serde_json::json!({})),
                id: None,
            }],
            usage: None,
        };
    }
    MockModelResponse::from(quoted_reply(&message).unwrap_or_else(|| "Mock response".to_string()))
}

/// The `X` in `Reply with exactly the text "X"`.
fn quoted_reply(message: &str) -> Option<String> {
    let start = message.find("the text \"")? + "the text \"".len();
    let end = message[start..].find('"')? + start;
    Some(message[start..end].to_string())
}
