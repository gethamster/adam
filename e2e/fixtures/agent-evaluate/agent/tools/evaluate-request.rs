use adam::prelude::*;
use adam_model::evaluate::{EvaluateInput, EvaluationModel, EvaluationQuestion, evaluate_with};
use adam_model::mock::{MockModel, MockModelResponse, MockModelUsage};
use indexmap::IndexMap;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Input {
    pub missing_answer: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub choice: String,
    pub usage: Usage,
}

/// Port of `agent/testing.ts`'s `evaluationModel`: routes to `openai/large` for a "difficult"
/// state and `openai/small` otherwise, and fails the same way eve's fixture does when the state
/// mentions "service unavailable". See `automatic-review.rs` for why this is a scripted
/// `MockModel` closure driven through `evaluate_with` rather than a bespoke evaluation-model
/// object.
fn evaluation_model_mock() -> MockModel {
    MockModel::respond(|request| {
        let state = request.last_user_message.unwrap_or_default();
        if state.contains("service unavailable") {
            // `evaluate_with` maps a non-JSON / unparsable reply into a `ModelError::Parse`, the
            // same "evaluation service unavailable" failure shape eve's fixture throws directly.
            return MockModelResponse::from("Evaluation service unavailable.");
        }
        let choice = if state.contains("difficult") {
            "openai/large"
        } else {
            "openai/small"
        };
        MockModelResponse {
            text: Some(format!(r#"{{"route": {{"choice": "{choice}"}}}}"#)),
            tool_calls: Vec::new(),
            usage: Some(MockModelUsage {
                input_tokens: Some(42),
                output_tokens: Some(3),
            }),
        }
    })
}

/// Evaluate Alice's request with the fixture evaluation provider.
#[adam::tool]
pub async fn evaluate_request(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let mut questions = IndexMap::new();
    questions.insert(
        "route".to_string(),
        EvaluationQuestion::Choice {
            instructions: "Choose a model for the request.".to_string(),
            criteria: IndexMap::from([
                ("openai/large".to_string(), "Difficult investigations".to_string()),
                ("openai/small".to_string(), "Routine requests".to_string()),
            ]),
        },
    );
    let model = evaluation_model_mock();
    let input_state = adam::serde_json::json!({ "request": "Alice needs a routine summary." });
    let evaluate_input = EvaluateInput {
        model: EvaluationModel::Default,
        state: input_state,
        questions,
        abort: None,
        headers: Default::default(),
        provider_options: None,
    };
    if input.missing_answer {
        // eve overrides `doEvaluate` to answer with no questions at all; the adam equivalent is a
        // model reply with no matching answer, which `evaluate_with` rejects with the same
        // "missing" shape (`parse_answers`'s `invalid()`/"is missing" error in
        // crates/adam-model/src/evaluate.rs), reported back to the model as a failed tool call.
        let broken_model = MockModel::text("{}");
        evaluate_with(&broken_model, &evaluate_input).await?;
        unreachable!("evaluate_with always errors on an empty answers object");
    }
    let result = evaluate_with(&model, &evaluate_input).await?;
    let choice = result
        .answers
        .get("route")
        .and_then(|answer| answer.choice())
        .unwrap_or_default()
        .to_string();
    Ok(Output {
        choice,
        usage: Usage {
            input_tokens: result.usage.input_tokens,
            output_tokens: result.usage.output_tokens,
            total_tokens: result.usage.input_tokens + result.usage.output_tokens,
        },
    })
}
