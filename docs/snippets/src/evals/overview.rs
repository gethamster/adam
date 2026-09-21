//! Snippets for `docs/evals/overview.md`.

use adam_evals::mock_model::mock_model_with;
use adam_evals::{
    EvalAbort, EvalAssertions, EvalContext, MockModelRequest, MockModelResponse, MockModelToolCall,
    mock_model,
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

/// A static deterministic fixture model (`agent/agent.rs`'s `model:` field).
pub fn deterministic_reply() -> MockModel {
    mock_model(Some("A deterministic reply"))
}

/// A fixture model whose reply depends on the conversation so far.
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

/// A scripted tool loop plus a custom model identity, via the full response shape.
pub fn scripted_tool_loop() -> MockModel {
    mock_model_with(|request: MockModelRequest| -> MockModelResponse {
        if request.tool_results.is_empty() {
            MockModelResponse {
                text: None,
                tool_calls: vec![MockModelToolCall::new(
                    "get_weather",
                    serde_json::json!({ "city": "Brooklyn" }),
                )],
                usage: None,
            }
        } else {
            format!("Weather: {:?}", request.tool_results[0].output).into()
        }
    })
}
