//! Port of `judge.eval.ts`: single, typed, batched and transcript judges score the routed reply
//! through a deterministic fixture evaluation model (eve's inline `doEvaluate` judge, here
//! `adam_evals::mock_evaluation_model`).
//!
//! eve's judge answers a boolean question with a probability (`0.9` / `0.1`); adam's evaluation
//! answers are decided booleans (`crates/adam-evals/src/judge.rs` `judge_score`), so this judge
//! answers `true` / `false` for the same routine / non-routine split, which clears the same
//! `0.8` gates the same way.

use adam::model::evaluate::{EvaluationAnswer, EvaluationModel};
use adam_evals::EvalAssertions;
use adam_evals::{
    EvalJudgeConfig, JudgeBatch, JudgeOpts, JudgeQuestion, MockEvaluationQuestionType,
    MockEvaluationRequest, MockEvaluationResponse, MockModelUsage,
};

fn fixture_judge() -> EvaluationModel {
    adam_evals::mock_evaluation_model("fixture-judge", |request: &MockEvaluationRequest| {
        let routine = request.state_json().contains("openai/small");
        MockEvaluationResponse {
            answers: request
                .questions
                .iter()
                .map(|(id, kind)| {
                    let answer = match kind {
                        MockEvaluationQuestionType::Boolean => EvaluationAnswer::Boolean {
                            value: routine,
                            reasoning: None,
                        },
                        MockEvaluationQuestionType::Score => EvaluationAnswer::Score {
                            score: if routine { 1.5 } else { 0.0 },
                            reasoning: None,
                        },
                        MockEvaluationQuestionType::Choice => EvaluationAnswer::Choice {
                            choice: if routine { "small" } else { "large" }.to_string(),
                            reasoning: None,
                        },
                        MockEvaluationQuestionType::Text => EvaluationAnswer::Text {
                            text: String::new(),
                        },
                    };
                    (id.clone(), answer)
                })
                .collect(),
            usage: Some(MockModelUsage {
                input_tokens: Some(20),
                output_tokens: Some(3),
            }),
        }
    })
}

#[adam::eval(
    description: "Single and batched judges score a fixture response through an evaluation model.",
    judge: { model: fixture_judge() },
)]
async fn judge(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let turn = t
        .send_text("Alice needs a routine summary of the selected model.")
        .await?;
    turn.expect_ok()?;
    turn.message_includes("openai/small");
    t.judge
        .criteria("The response selects the small model for Alice's routine request.")
        .gate(Some(0.8));
    t.judge
        .question(
            JudgeQuestion::Score {
                instructions: "Rate whether the response identifies the selected model.".into(),
                criteria: vec![
                    Some("Missing".into()),
                    Some("Partly identified".into()),
                    Some("Fully identified".into()),
                ],
            },
            JudgeOpts::default(),
        )
        .gate(Some(0.75));
    let judgments = t.judge.batch(
        JudgeBatch {
            state: Some(
                serde_json::json!({ "response": turn.message.clone().unwrap_or_default() }),
            ),
            questions: [
                (
                    "identifiesModel".to_string(),
                    JudgeQuestion::boolean("Does the response identify the small model?"),
                ),
                (
                    "route".to_string(),
                    JudgeQuestion::Choice {
                        instructions: "Which model does the response identify?".into(),
                        criteria: [
                            ("small".to_string(), Some("The small model".into())),
                            ("large".to_string(), Some("The large model".into())),
                        ]
                        .into_iter()
                        .collect(),
                        expected: "small".to_string(),
                    },
                ),
            ]
            .into_iter()
            .collect(),
        },
        EvalJudgeConfig::default(),
    );
    judgments["identifiesModel"].gate(Some(0.8));
    judgments["route"].gate(None);
    t.judge
        .criteria_with(
            "The conversation identifies the small model.",
            JudgeOpts {
                on: Some(adam_protocol::JsonValue::String(turn.session.transcript())),
                ..Default::default()
            },
        )
        .gate(Some(0.8));
    Ok(())
}
