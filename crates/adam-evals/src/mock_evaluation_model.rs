//! A deterministic, programmatic evaluation model for judges and evaluation-routed fixtures.
//!
//! eve's fixtures hand `t.judge` (and `evaluate`) an inline `Experimental_EvaluationModel`
//! object whose `doEvaluate({ state, questions })` computes typed answers from the evaluated
//! state (`e2e/fixtures/agent-evaluate/evals/judge.eval.ts`). adam's evaluation seam is a
//! language model answering a rendered prompt with JSON (`adam_model::evaluate::evaluate_with`),
//! so [`mock_evaluation_model`] is that `doEvaluate` closure as a mock language model: it reads
//! the state and the question ids/types back out of the evaluation prompt, calls the responder
//! with them, and replies with the answers as JSON. The responder is an `Fn`, so its answers are
//! a pure function of the evaluation request.

use std::sync::Arc;

use adam_model::evaluate::{EvaluationAnswer, EvaluationModel};
use adam_model::mock::{MockModel, MockModelResponse, MockModelUsage};
use adam_protocol::JsonValue;
use indexmap::IndexMap;

/// The kind of one evaluation question, as rendered in the evaluation prompt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MockEvaluationQuestionType {
    Boolean,
    Score,
    Choice,
    Text,
}

impl MockEvaluationQuestionType {
    fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "boolean" => Self::Boolean,
            "score" => Self::Score,
            "choice" => Self::Choice,
            "text" => Self::Text,
            _ => return None,
        })
    }
}

/// The input a [`mock_evaluation_model`] responder receives (`doEvaluate({ state, questions })`).
#[derive(Clone, Debug, PartialEq)]
pub struct MockEvaluationRequest {
    /// The evaluated state (for a judge: `{ input, output }`, a batch's `state`, or `on`).
    pub state: JsonValue,
    /// Question ids in order, with their kinds.
    pub questions: IndexMap<String, MockEvaluationQuestionType>,
}

impl MockEvaluationRequest {
    /// The state serialized as JSON (`JSON.stringify(state)`), for substring checks.
    pub fn state_json(&self) -> String {
        self.state.to_string()
    }

    /// Recovers the request from an evaluation prompt (`STATE:\n<json>\n\nQUESTIONS:\n- id (type): ..`).
    pub fn from_prompt(prompt: &str) -> Option<Self> {
        let body = prompt.strip_prefix("STATE:\n")?;
        let (state, questions) = body.split_once("\n\nQUESTIONS:\n")?;
        let state = serde_json::from_str(state).ok()?;
        let questions = questions
            .lines()
            .filter_map(|line| {
                let rest = line.strip_prefix("- ")?;
                let (head, _) = rest.split_once("): ")?;
                let (id, kind) = head.rsplit_once(" (")?;
                Some((id.to_string(), MockEvaluationQuestionType::parse(kind)?))
            })
            .collect();
        Some(Self { state, questions })
    }
}

/// A [`mock_evaluation_model`] responder's answers, with optional usage.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MockEvaluationResponse {
    pub answers: IndexMap<String, EvaluationAnswer>,
    pub usage: Option<MockModelUsage>,
}

impl From<IndexMap<String, EvaluationAnswer>> for MockEvaluationResponse {
    fn from(answers: IndexMap<String, EvaluationAnswer>) -> Self {
        Self {
            answers,
            usage: None,
        }
    }
}

/// Builds the mock language model behind [`mock_evaluation_model`].
pub fn mock_evaluation_language_model<R>(
    model_id: &str,
    respond: impl Fn(&MockEvaluationRequest) -> R + Send + Sync + 'static,
) -> MockModel
where
    R: Into<MockEvaluationResponse>,
{
    let respond = Arc::new(respond);
    MockModel::respond_async(move |request| {
        let prompt = request.last_user_message.unwrap_or_default();
        let outcome = match MockEvaluationRequest::from_prompt(&prompt) {
            Some(evaluation) => {
                let response = respond(&evaluation).into();
                let answers: serde_json::Map<String, JsonValue> = response
                    .answers
                    .iter()
                    .map(|(id, answer)| {
                        (
                            id.clone(),
                            serde_json::to_value(answer).unwrap_or(JsonValue::Null),
                        )
                    })
                    .collect();
                Ok(MockModelResponse {
                    text: Some(JsonValue::Object(answers).to_string()),
                    tool_calls: Vec::new(),
                    usage: response.usage,
                })
            }
            None => Err(
                "mock evaluation model received a prompt that is not an evaluation request.".into(),
            ),
        };
        Box::pin(async move { outcome })
    })
    .with_model_id(model_id)
}

/// A deterministic evaluation model (`Experimental_EvaluationModel` with an inline `doEvaluate`)
/// for `judge: { model }`, `JudgeOpts::model`, or `evaluate`.
pub fn mock_evaluation_model<R>(
    model_id: &str,
    respond: impl Fn(&MockEvaluationRequest) -> R + Send + Sync + 'static,
) -> EvaluationModel
where
    R: Into<MockEvaluationResponse>,
{
    EvaluationModel::Model(Arc::new(mock_evaluation_language_model(model_id, respond)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_model::evaluate::{EvaluateInput, EvaluationQuestion, evaluate};

    fn questions() -> IndexMap<String, EvaluationQuestion> {
        IndexMap::from([
            (
                "ok".to_string(),
                EvaluationQuestion::Boolean {
                    instructions: "Is it (really) ok?".to_string(),
                },
            ),
            (
                "rating".to_string(),
                EvaluationQuestion::Score {
                    instructions: "Rate it.".to_string(),
                    min: 0.0,
                    max: 2.0,
                },
            ),
            (
                "route".to_string(),
                EvaluationQuestion::Choice {
                    instructions: "Pick one.".to_string(),
                    criteria: IndexMap::from([
                        ("small".to_string(), "Small".to_string()),
                        ("large".to_string(), "Large".to_string()),
                    ]),
                },
            ),
        ])
    }

    fn answer(request: &MockEvaluationRequest) -> MockEvaluationResponse {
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
    }

    #[tokio::test]
    async fn answers_every_question_from_the_evaluated_state() {
        let mut input = EvaluateInput::new(
            serde_json::json!({ "output": "selected openai/small" }),
            questions(),
        );
        input.model = mock_evaluation_model("fixture-judge", answer);
        let result = evaluate(input).await.unwrap();
        assert_eq!(result.answers["ok"].boolean(), Some(true));
        assert_eq!(result.answers["rating"].score(), Some(1.5));
        assert_eq!(result.answers["route"].choice(), Some("small"));
        assert_eq!(result.usage.total_input_tokens(), 20);
        assert_eq!(result.usage.output_tokens, 3);

        let mut input = EvaluateInput::new(
            serde_json::json!({ "output": "selected openai/large" }),
            questions(),
        );
        input.model = mock_evaluation_model("fixture-judge", answer);
        let result = evaluate(input).await.unwrap();
        assert_eq!(result.answers["ok"].boolean(), Some(false));
        assert_eq!(result.answers["route"].choice(), Some("large"));
    }

    #[test]
    fn the_request_is_recovered_from_the_rendered_prompt() {
        let prompt = "STATE:\n{\n  \"a\": 1\n}\n\nQUESTIONS:\n- ok (boolean): Is it (really) ok?\n  Answer with {\"value\": true|false}.\n- route (choice): Pick.\n  Options:\n  - small: Small\n";
        let request = MockEvaluationRequest::from_prompt(prompt).unwrap();
        assert_eq!(request.state, serde_json::json!({ "a": 1 }));
        assert_eq!(
            request.questions.into_iter().collect::<Vec<_>>(),
            vec![
                ("ok".to_string(), MockEvaluationQuestionType::Boolean),
                ("route".to_string(), MockEvaluationQuestionType::Choice),
            ]
        );
        assert_eq!(MockEvaluationRequest::from_prompt("hello"), None);
    }

    #[tokio::test]
    async fn a_non_evaluation_prompt_fails_the_call() {
        use adam_model::LanguageModel;
        use adam_model::types::ModelRequest;
        let model = mock_evaluation_language_model("fixture-judge", answer);
        let request = ModelRequest::new(vec![adam_protocol::ModelMessage::user_text("hi")]);
        assert!(model.generate(request).await.is_err());
    }
}
