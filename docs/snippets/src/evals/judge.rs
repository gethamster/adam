//! Snippets for `docs/evals/judge.md`.

use adam_evals::{EvalAbort, EvalAssertions, EvalContext, JudgeBatch, JudgeOpts, JudgeQuestion};
use adam_model::evaluate::EvaluationModel;
use indexmap::IndexMap;

// `evals/evals.config.rs`. `judge` is optional; omit it to use the shared evaluation default.
adam::eval_config! {
    judge: { model: EvaluationModel::Id("typesafe-ai/jev".to_string()) },
}

/// A criteria string becomes a boolean judge question, soft by default.
#[adam::eval]
async fn quantum_explanation(t: EvalContext) -> Result<(), EvalAbort> {
    t.send_text("Explain quantum tunneling to a 10-year-old.")
        .await?;
    t.succeeded();
    t.judge
        .criteria("The response uses no math beyond arithmetic.")
        .at_least(0.8);
    Ok(())
}

/// A typed `score` question: an ordered rubric, normalized to 0-1.
#[adam::eval]
async fn clarity_rubric(t: EvalContext) -> Result<(), EvalAbort> {
    t.judge
        .question(
            JudgeQuestion::Score {
                instructions: serde_json::json!("Grade the response's clarity."),
                criteria: vec![
                    Some(serde_json::json!("Unclear")),
                    Some(serde_json::json!("Mostly clear")),
                    Some(serde_json::json!("Clear and concise")),
                ],
            },
            JudgeOpts::default(),
        )
        .label("clarity")
        .at_least(0.75);
    Ok(())
}

/// Grade an explicit value instead of the latest settled turn's message.
#[adam::eval]
async fn grade_a_draft(t: EvalContext) -> Result<(), EvalAbort> {
    let draft = t.send_text("Draft the welcome email.").await?;
    t.judge
        .criteria_with(
            "The response has a professional tone.",
            JudgeOpts {
                on: Some(draft.message.clone().unwrap_or_default().into()),
                ..Default::default()
            },
        )
        .at_least(0.6);
    Ok(())
}

/// Grade a whole multi-turn conversation via the session transcript.
#[adam::eval]
async fn remembers_across_turns(t: EvalContext) -> Result<(), EvalAbort> {
    let first = t
        .send_text("My favorite word is marigold. Remember it.")
        .await?;
    first.session.send_text("What is my favorite word?").await?;
    t.judge
        .criteria_with(
            "The assistant remembers the user's favorite word across turns.",
            JudgeOpts {
                on: Some(first.session.transcript().into()),
                ..Default::default()
            },
        )
        .at_least(0.8);
    Ok(())
}

/// A batch evaluates several named questions against one shared state in a single request.
#[adam::eval]
async fn batched_questions(t: EvalContext) -> Result<(), EvalAbort> {
    let turn = t.send_text("Summarize the incident.").await?;
    let reference = "the outage lasted 12 minutes";

    let mut questions = IndexMap::new();
    questions.insert(
        "accurate".to_string(),
        JudgeQuestion::Boolean {
            instructions: serde_json::json!("Is the response consistent with the reference?"),
            criteria: None,
        },
    );
    let mut outcome_criteria = IndexMap::new();
    outcome_criteria.insert(
        "answered".to_string(),
        Some(serde_json::json!("Answers the request")),
    );
    outcome_criteria.insert(
        "declined".to_string(),
        Some(serde_json::json!("Declines the request")),
    );
    questions.insert(
        "outcome".to_string(),
        JudgeQuestion::Choice {
            instructions: serde_json::json!("Classify the response."),
            criteria: outcome_criteria,
            expected: "answered".to_string(),
        },
    );

    let judgments = t.judge.batch(
        JudgeBatch {
            state: Some(serde_json::json!({
                "response": turn.message.clone().unwrap_or_default(),
                "reference": reference,
            })),
            questions,
        },
        Default::default(),
    );
    judgments["accurate"].at_least(0.9);
    judgments["outcome"].gate(None);
    Ok(())
}

/// Soft by default; `.gate(threshold)` fails the eval outright on a low score.
#[adam::eval]
async fn severity_examples(t: EvalContext) -> Result<(), EvalAbort> {
    t.judge.criteria("The response cites a source.");
    t.judge
        .criteria("The response cites a source.")
        .label("citation")
        .at_least(0.8);
    t.judge
        .criteria("The response cites a source.")
        .gate(Some(0.9));
    Ok(())
}

/// Per-call model override: the third of four resolution levels (call, eval, project default).
#[adam::eval]
async fn per_call_model_override(t: EvalContext) -> Result<(), EvalAbort> {
    t.judge.criteria_with(
        "The response addresses the request.",
        JudgeOpts {
            model: Some(EvaluationModel::Id("typesafe-ai/jev".to_string())),
            ..Default::default()
        },
    );
    Ok(())
}

/// A deterministic judge for fixture evals: `mock_evaluation_model` answers each question from
/// the evaluated state instead of calling a provider (eve's inline `doEvaluate` judge).
pub fn fixture_judge() -> EvaluationModel {
    use adam_evals::{MockEvaluationQuestionType, MockEvaluationRequest, MockEvaluationResponse};
    use adam_model::evaluate::EvaluationAnswer;

    adam_evals::mock_evaluation_model("fixture-judge", |request: &MockEvaluationRequest| {
        let cites_source = request.state_json().contains("Source:");
        let answers = request
            .questions
            .iter()
            .map(|(id, kind)| {
                let answer = match kind {
                    MockEvaluationQuestionType::Boolean => EvaluationAnswer::Boolean {
                        value: cites_source,
                        reasoning: None,
                    },
                    MockEvaluationQuestionType::Score => EvaluationAnswer::Score {
                        score: if cites_source { 1.0 } else { 0.0 },
                        reasoning: None,
                    },
                    MockEvaluationQuestionType::Choice => EvaluationAnswer::Choice {
                        choice: "yes".to_string(),
                        reasoning: None,
                    },
                    MockEvaluationQuestionType::Text => EvaluationAnswer::Text {
                        text: String::new(),
                    },
                };
                (id.clone(), answer)
            })
            .collect::<IndexMap<_, _>>();
        MockEvaluationResponse::from(answers)
    })
}

/// Using the fixture judge for one eval.
#[adam::eval(judge: { model: fixture_judge() })]
async fn cites_a_source(t: EvalContext) -> Result<(), EvalAbort> {
    t.send_text("Summarize the report and cite it.").await?;
    t.judge
        .criteria("The response cites a source.")
        .gate(Some(0.8));
    Ok(())
}
