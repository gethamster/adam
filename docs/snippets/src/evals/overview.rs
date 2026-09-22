//! Snippets for `docs/evals/overview.md`.

use adam_evals::mock_model::mock_model_with;
use adam_evals::{
    EvalAbort, EvalAssertions, EvalContext, MockModelRequest, MockModelResponse, mock_model,
};
use adam_model::evaluate::EvaluationModel;
use adam_model::mock::MockModel;

/// `evals/weather/brooklyn-forecast.eval.rs` — the file path is the eval's identity, so no
/// `id`/`name` field exists on `#[adam::eval]`.
#[adam::eval(description: "Basic message and tool-usage coverage for the weather agent.")]
async fn brooklyn_forecast(t: EvalContext) -> Result<(), EvalAbort> {
    let turn = t.send_text("What is the weather in Brooklyn?").await?;
    t.succeeded();
    t.called_tool("get_weather", Default::default());
    t.check(
        turn.message.clone().unwrap_or_default().into(),
        adam_evals::expect::includes("Sunny"),
    );
    Ok(())
}

// `evals/evals.config.rs` — every `evals/` directory needs exactly one of these. The macro
// itself expands to `pub fn __adam_eval_config() -> adam_evals::EvalConfig { .. }`, so it is
// invoked at module scope, not inside a wrapping function.
adam::eval_config! {
    judge: { model: EvaluationModel::Id("typesafe-ai/jev".to_string()) },
}

/// `agent/agent.rs` of a dedicated fixture agent: a one-line static reply. `mock_fn` registers
/// the responder under `"fixture"` and returns the authored model that resolves to it.
pub mod static_fixture {
    use adam::models::MockModelRequest;

    adam::agent! {
        model: adam::models::mock_fn("fixture", |_: &MockModelRequest| "A deterministic reply"),
        model_context_window_tokens: 200_000,
    }
}

/// A fixture model whose reply depends on the conversation so far.
pub mod turn_aware_fixture {
    use adam::models::MockModelRequest;

    adam::agent! {
        model: adam::models::mock_fn("turn-aware", respond),
        model_context_window_tokens: 200_000,
    }

    fn respond(request: &MockModelRequest) -> String {
        format!(
            "Turn {}: {}",
            request.user_message_count,
            request.last_user_message.as_deref().unwrap_or_default()
        )
    }
}

/// A scripted tool loop via the full response shape: call `get_weather` first, then answer
/// once the prompt carries its result.
pub mod tool_loop_fixture {
    use adam::models::{MockModelRequest, MockModelResponse, MockModelToolCall};

    adam::agent! {
        model: adam::models::mock_fn("weather-fixture", respond),
        model_context_window_tokens: 200_000,
    }

    fn respond(request: &MockModelRequest) -> MockModelResponse {
        match request
            .tool_results
            .iter()
            .find(|result| result.name == "get_weather")
        {
            None => MockModelResponse {
                tool_calls: vec![MockModelToolCall::new(
                    "get_weather",
                    serde_json::json!({ "city": "Brooklyn" }),
                )],
                ..Default::default()
            },
            Some(result) => format!("Weather: {}", result.output).into(),
        }
    }
}

/// A responder fails the model call by returning `Err`, the way an eve responder throws.
pub mod strict_fixture {
    use adam::models::MockModelRequest;

    adam::agent! {
        model: adam::models::mock_fn("strict", respond),
        model_context_window_tokens: 200_000,
    }

    fn respond(request: &MockModelRequest) -> Result<&'static str, &'static str> {
        if request.tools.iter().any(|tool| tool.name == "agent") {
            return Err("A hidden agent tool was exposed to the model.");
        }
        Ok("ok")
    }
}

/// `adam_evals::mock_model`: the unregistered `MockModel` builder, for code that drives a
/// language model directly (unit tests, `EvaluationModel::Model`) rather than an agent's
/// `model:` field.
pub fn deterministic_reply() -> MockModel {
    mock_model(Some("A deterministic reply"))
}

/// `mock_model_with`: the same responder shape, taking the request by value.
pub fn turn_aware_reply() -> MockModel {
    mock_model_with(|request: MockModelRequest| -> MockModelResponse {
        format!(
            "Turn {}: {}",
            request.user_message_count,
            request.last_user_message.unwrap_or_default()
        )
        .into()
    })
}
