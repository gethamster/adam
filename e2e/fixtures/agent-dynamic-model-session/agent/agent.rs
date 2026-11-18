// The ordinary dynamic function runs for each model preparation. Its session-keyed memo
// retains the selected mock model and the actual first history observation across turns.
adam::agent! {
    description: "Session-scoped dynamic model selection test fixture.",
    model: dynamic_model(),
}

/// Registers the content-keyed responder and memoizes the session’s first model observation.
fn dynamic_model() -> adam::AgentModel {
    adam::model::resolve::register_mock_model(MOCK_MODEL, respond_model());
    adam::dynamic!(model |ctx: adam::DynamicResolveContext| async move {
        let context = ctx.clone();
        let observed = ctx.memo.get_or_init(
            adam::serde_json::json!({"lookup":"session-model","sessionId":ctx.session.id}),
            move |_occurrence| async move {
                let messages = context.messages().await?;
                Ok(adam::serde_json::json!({"model":MOCK_MODEL,"openingMessageCount":messages.len()}))
            },
        ).await.map_err(anyhow::Error::from_boxed)?;
        let selected = observed.get("model").and_then(adam::JsonValue::as_str).ok_or_else(||anyhow::anyhow!("memoized model observation has no selection"))?;
        Ok::<adam::ModelSelection, anyhow::Error>(adam::ModelSelection {
            model: adam::models::mock(selected),
            reasoning: None,
            model_context_window_tokens: Some(1_000_000),
            model_options: None,
        })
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
