//! LLM-as-judge assertions, bound to the assertion lifecycle (`evals/judge.ts`).

use std::sync::Arc;

use adam_model::evaluate::{
    EvaluateInput, EvaluationAnswer, EvaluationModel, EvaluationQuestion, evaluate,
};
use adam_protocol::{JsonObject, JsonValue};
use indexmap::IndexMap;

use crate::abort::EvalSignal;
use crate::assertions::collector::{AssertionCollector, pending_value};
use crate::diagnostics::{format_diagnostic_value, to_diagnostic_metadata_value};
use crate::types::{
    AssertionEvaluation, AssertionHandle, AssertionSeverity, EvalJudgeConfig, JudgeBatch,
    JudgeInput, JudgeOpts, JudgeQuestion, json_map,
};

type ReplyReader = Arc<dyn Fn() -> Option<String> + Send + Sync>;
type InputReader = Arc<dyn Fn() -> String + Send + Sync>;

/// Model-backed assertions (`JudgeContext`). Each call records a soft assertion whose score is
/// resolved when the collector finalizes.
#[derive(Clone)]
pub struct JudgeContext {
    collector: Arc<AssertionCollector>,
    get_reply: ReplyReader,
    get_input: InputReader,
    judge: Option<EvalJudgeConfig>,
    signal: EvalSignal,
}

impl std::fmt::Debug for JudgeContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JudgeContext")
            .field("judge", &self.judge)
            .finish_non_exhaustive()
    }
}

/// Construction input for [`build_judge_context`].
pub struct JudgeDeps {
    pub collector: Arc<AssertionCollector>,
    pub get_reply: ReplyReader,
    pub get_input: InputReader,
    pub judge: Option<EvalJudgeConfig>,
    pub signal: EvalSignal,
}

/// Bind evaluation-backed judgments to the existing assertion lifecycle.
pub fn build_judge_context(deps: JudgeDeps) -> JudgeContext {
    JudgeContext {
        collector: deps.collector,
        get_reply: deps.get_reply,
        get_input: deps.get_input,
        judge: deps.judge,
        signal: deps.signal,
    }
}

impl JudgeContext {
    /// `t.judge("the reply is polite")`: a boolean judgment over the latest settled turn.
    pub fn criteria(&self, criteria: &str) -> AssertionHandle {
        self.question(JudgeQuestion::boolean(criteria), JudgeOpts::default())
    }

    /// `t.judge("…", opts)`.
    pub fn criteria_with(&self, criteria: &str, opts: JudgeOpts) -> AssertionHandle {
        self.question(JudgeQuestion::boolean(criteria), opts)
    }

    /// One typed judgment.
    pub fn question(&self, question: JudgeQuestion, opts: JudgeOpts) -> AssertionHandle {
        let mut questions = IndexMap::new();
        questions.insert("judgment".to_string(), question);
        let mut handles = self.run(
            JudgeBatch {
                state: None,
                questions,
            },
            opts,
            false,
        );
        handles
            .shift_remove("judgment")
            .expect("the single judgment handle")
    }

    /// Named judgments evaluated together against one shared state.
    pub fn batch(
        &self,
        batch: JudgeBatch,
        config: EvalJudgeConfig,
    ) -> IndexMap<String, AssertionHandle> {
        self.run(
            batch,
            JudgeOpts {
                on: None,
                model: config.model,
                model_options: config.model_options,
            },
            true,
        )
    }

    fn run(
        &self,
        batch: JudgeBatch,
        opts: JudgeOpts,
        is_batch: bool,
    ) -> IndexMap<String, AssertionHandle> {
        let mut handles = IndexMap::new();
        if batch.questions.is_empty() {
            // eve throws; the eval reports it as a failed gate instead.
            handles.insert(
                "judgment".to_string(),
                self.collector.record_value(
                    "judge",
                    AssertionSeverity::Gate,
                    None,
                    pending_value(async {
                        Err("Judge questions must be a non-empty map.".to_string())
                    }),
                ),
            );
            return handles;
        }

        let state = match (&batch.state, is_batch) {
            (Some(state), true) => state.clone(),
            _ => {
                let output = match (&opts.on, is_batch) {
                    (Some(on), false) => on.clone(),
                    _ => JsonValue::String((self.get_reply)().unwrap_or_default()),
                };
                JsonValue::Object(json_map([
                    ("input".into(), JsonValue::String((self.get_input)())),
                    ("output".into(), output),
                ]))
            }
        };

        let model = opts
            .model
            .or_else(|| self.judge.as_ref().and_then(|judge| judge.model.clone()));
        let questions = Arc::new(batch.questions);

        // eve issues one evaluation request for the whole batch; adam does the same by sharing
        // one lazily-driven request across every question's pending assertion.
        let request = Arc::new(JudgeRequest {
            state: state.clone(),
            questions: Arc::clone(&questions),
            model,
            abort: self.signal.cancel_token(),
            cell: tokio::sync::OnceCell::new(),
        });

        for (id, question) in questions.iter() {
            let name = if is_batch {
                format!("judge.{}.{id}", question.type_name())
            } else {
                format!("judge.{}", question.type_name())
            };
            let request = Arc::clone(&request);
            let id = id.clone();
            let scored_id = id.clone();
            let is_batch_scope = is_batch;
            let handle = self.collector.record_value(
                name,
                AssertionSeverity::Soft,
                None,
                pending_value(async move { request.score(&scored_id, is_batch_scope).await }),
            );
            handles.insert(id, handle);
        }
        handles
    }
}

struct JudgeRequest {
    state: JudgeInput,
    questions: Arc<IndexMap<String, JudgeQuestion>>,
    model: Option<EvaluationModel>,
    abort: Option<adam_definitions::context::CancelToken>,
    cell: tokio::sync::OnceCell<Result<Arc<JudgeOutcome>, String>>,
}

struct JudgeOutcome {
    answers: IndexMap<String, EvaluationAnswer>,
    usage: adam_model::types::ModelUsage,
    model_id: String,
}

impl JudgeRequest {
    async fn outcome(&self) -> Result<Arc<JudgeOutcome>, String> {
        self.cell
            .get_or_init(|| async {
                let questions = to_evaluation_questions(&self.questions)?;
                let model = self.model.clone().unwrap_or(EvaluationModel::Default);
                let model_id = model_identity(&model);
                let mut input = EvaluateInput::new(self.state.clone(), questions);
                input.model = model;
                input.abort = self.abort.clone();
                let result = evaluate(input).await.map_err(|error| error.to_string())?;
                Ok(Arc::new(JudgeOutcome {
                    answers: result.answers,
                    usage: result.usage,
                    model_id,
                }))
            })
            .await
            .clone()
    }

    async fn score(&self, id: &str, is_batch: bool) -> Result<AssertionEvaluation, String> {
        let outcome = self.outcome().await?;
        let question = self
            .questions
            .get(id)
            .ok_or_else(|| format!("Judge question \"{id}\" is missing."))?;
        let answer = outcome
            .answers
            .get(id)
            .ok_or_else(|| format!("Evaluation produced no answer for judge question \"{id}\"."))?;
        let score = judge_score(question, answer)?;
        Ok(AssertionEvaluation {
            score,
            message: Some(format_judge_detail(&self.state, question, answer)),
            metadata: Some(judge_metadata(
                &outcome,
                id,
                question,
                answer,
                &self.state,
                score,
                is_batch,
            )),
        })
    }
}

fn model_identity(model: &EvaluationModel) -> String {
    match model.identity() {
        JsonValue::String(id) => id,
        other => other.to_string(),
    }
}

fn judge_metadata(
    outcome: &JudgeOutcome,
    id: &str,
    question: &JudgeQuestion,
    answer: &EvaluationAnswer,
    state: &JudgeInput,
    score: f64,
    is_batch: bool,
) -> JsonObject {
    json_map([
        ("judge".into(), JsonValue::String(outcome.model_id.clone())),
        ("questionId".into(), JsonValue::String(id.to_string())),
        ("question".into(), describe_question(question)),
        ("state".into(), to_diagnostic_metadata_value(state.clone())),
        (
            "answer".into(),
            serde_json::to_value(answer).unwrap_or(JsonValue::Null),
        ),
        (
            "score".into(),
            serde_json::Number::from_f64(score)
                .map(JsonValue::Number)
                .unwrap_or(JsonValue::Null),
        ),
        (
            "usage".into(),
            serde_json::to_value(outcome.usage).unwrap_or(JsonValue::Null),
        ),
        (
            "usageScope".into(),
            JsonValue::String(if is_batch { "batch" } else { "assertion" }.to_string()),
        ),
    ])
}

fn describe_question(question: &JudgeQuestion) -> JsonValue {
    match question {
        JudgeQuestion::Boolean { instructions, .. } => JsonValue::Object(json_map([
            ("type".into(), JsonValue::String("boolean".into())),
            ("instructions".into(), instructions.clone()),
        ])),
        JudgeQuestion::Score {
            instructions,
            criteria,
        } => JsonValue::Object(json_map([
            ("type".into(), JsonValue::String("score".into())),
            ("instructions".into(), instructions.clone()),
            (
                "criteria".into(),
                JsonValue::Array(
                    criteria
                        .iter()
                        .map(|rung| rung.clone().unwrap_or(JsonValue::Null))
                        .collect(),
                ),
            ),
        ])),
        JudgeQuestion::Choice {
            instructions,
            criteria,
            expected,
        } => JsonValue::Object(json_map([
            ("type".into(), JsonValue::String("choice".into())),
            ("instructions".into(), instructions.clone()),
            (
                "criteria".into(),
                JsonValue::Object(json_map(criteria.iter().map(|(key, value)| {
                    (key.clone(), value.clone().unwrap_or(JsonValue::Null))
                }))),
            ),
            ("expected".into(), JsonValue::String(expected.clone())),
        ])),
    }
}

/// Converts the authored judge questions into the evaluation questions the model answers,
/// dropping `expected` from a choice question (eve strips it so the judge is not told the
/// answer) and rejecting an `expected` that names no option.
fn to_evaluation_questions(
    questions: &IndexMap<String, JudgeQuestion>,
) -> Result<IndexMap<String, EvaluationQuestion>, String> {
    let mut out = IndexMap::new();
    for (id, question) in questions {
        let converted = match question {
            JudgeQuestion::Boolean { instructions, .. } => EvaluationQuestion::Boolean {
                instructions: as_instruction_text(instructions),
            },
            JudgeQuestion::Score {
                instructions,
                criteria,
            } => {
                if criteria.len() < 2 {
                    return Err(format!(
                        "Judge question \"{id}\": score criteria must contain at least two ordered levels."
                    ));
                }
                EvaluationQuestion::Score {
                    instructions: render_score_instructions(instructions, criteria),
                    min: 0.0,
                    max: (criteria.len() - 1) as f64,
                }
            }
            JudgeQuestion::Choice {
                instructions,
                criteria,
                expected,
            } => {
                if !criteria.contains_key(expected) {
                    return Err(format!(
                        "Judge question \"{id}\" expected must name an option in criteria."
                    ));
                }
                EvaluationQuestion::Choice {
                    instructions: as_instruction_text(instructions),
                    criteria: criteria
                        .iter()
                        .map(|(key, description)| {
                            (
                                key.clone(),
                                description
                                    .as_ref()
                                    .map(as_instruction_text)
                                    .unwrap_or_default(),
                            )
                        })
                        .collect(),
                }
            }
        };
        out.insert(id.clone(), converted);
    }
    Ok(out)
}

fn as_instruction_text(value: &JudgeInput) -> String {
    match value {
        JsonValue::String(text) => text.clone(),
        other => serde_json::to_string(other).unwrap_or_else(|_| other.to_string()),
    }
}

fn render_score_instructions(instructions: &JudgeInput, criteria: &[Option<JudgeInput>]) -> String {
    let mut text = as_instruction_text(instructions);
    for (index, rung) in criteria.iter().enumerate() {
        if let Some(rung) = rung {
            text.push_str(&format!("\n{index}: {}", as_instruction_text(rung)));
        }
    }
    text
}

fn format_judge_detail(
    state: &JudgeInput,
    question: &JudgeQuestion,
    answer: &EvaluationAnswer,
) -> String {
    [
        ("state", to_diagnostic_metadata_value(state.clone())),
        ("question", describe_question(question)),
        (
            "answer",
            serde_json::to_value(answer).unwrap_or(JsonValue::Null),
        ),
    ]
    .iter()
    .map(|(label, value)| format!("{label}: {}", format_diagnostic_value(value)))
    .collect::<Vec<_>>()
    .join("\n")
}

/// Maps one evaluation answer onto the 0–1 assertion score.
fn judge_score(question: &JudgeQuestion, answer: &EvaluationAnswer) -> Result<f64, String> {
    match (question, answer) {
        // eve scores a boolean judgment with the model's probability; adam's evaluation returns
        // a decided boolean, which is that probability collapsed to 0 or 1.
        (JudgeQuestion::Boolean { .. }, EvaluationAnswer::Boolean { value, .. }) => {
            Ok(if *value { 1.0 } else { 0.0 })
        }
        (JudgeQuestion::Score { criteria, .. }, EvaluationAnswer::Score { score, .. }) => {
            Ok(score / ((criteria.len() - 1) as f64))
        }
        (JudgeQuestion::Choice { expected, .. }, EvaluationAnswer::Choice { choice, .. }) => {
            Ok(if choice == expected { 1.0 } else { 0.0 })
        }
        _ => Err("Evaluation answer does not match the judge question.".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn score_question() -> JudgeQuestion {
        JudgeQuestion::Score {
            instructions: JsonValue::String("rate it".into()),
            criteria: vec![
                Some(JsonValue::String("bad".into())),
                Some(JsonValue::String("ok".into())),
                Some(JsonValue::String("great".into())),
            ],
        }
    }

    #[test]
    fn a_boolean_judgment_scores_one_or_zero() {
        let question = JudgeQuestion::boolean("is it polite?");
        assert_eq!(
            judge_score(
                &question,
                &EvaluationAnswer::Boolean {
                    value: true,
                    reasoning: None
                }
            )
            .unwrap(),
            1.0
        );
        assert_eq!(
            judge_score(
                &question,
                &EvaluationAnswer::Boolean {
                    value: false,
                    reasoning: None
                }
            )
            .unwrap(),
            0.0
        );
    }

    #[test]
    fn a_rubric_judgment_normalizes_by_its_rungs() {
        assert_eq!(
            judge_score(
                &score_question(),
                &EvaluationAnswer::Score {
                    score: 1.0,
                    reasoning: None
                }
            )
            .unwrap(),
            0.5
        );
        assert_eq!(
            judge_score(
                &score_question(),
                &EvaluationAnswer::Score {
                    score: 2.0,
                    reasoning: None
                }
            )
            .unwrap(),
            1.0
        );
    }

    #[test]
    fn a_choice_judgment_scores_the_expected_option() {
        let mut criteria = IndexMap::new();
        criteria.insert("yes".to_string(), None);
        criteria.insert("no".to_string(), None);
        let question = JudgeQuestion::Choice {
            instructions: JsonValue::String("pick".into()),
            criteria,
            expected: "yes".to_string(),
        };
        assert_eq!(
            judge_score(
                &question,
                &EvaluationAnswer::Choice {
                    choice: "yes".into(),
                    reasoning: None
                }
            )
            .unwrap(),
            1.0
        );
        assert_eq!(
            judge_score(
                &question,
                &EvaluationAnswer::Choice {
                    choice: "no".into(),
                    reasoning: None
                }
            )
            .unwrap(),
            0.0
        );
    }

    #[test]
    fn a_mismatched_answer_is_an_error() {
        assert!(
            judge_score(
                &JudgeQuestion::boolean("x"),
                &EvaluationAnswer::Text { text: "x".into() }
            )
            .is_err()
        );
    }

    #[test]
    fn a_choice_expectation_must_name_an_option() {
        let mut criteria = IndexMap::new();
        criteria.insert("yes".to_string(), None);
        let mut questions = IndexMap::new();
        questions.insert(
            "q".to_string(),
            JudgeQuestion::Choice {
                instructions: JsonValue::String("pick".into()),
                criteria,
                expected: "maybe".to_string(),
            },
        );
        assert_eq!(
            to_evaluation_questions(&questions).unwrap_err(),
            "Judge question \"q\" expected must name an option in criteria."
        );
    }

    #[test]
    fn choice_options_are_sent_without_the_expected_answer() {
        let mut criteria = IndexMap::new();
        criteria.insert("yes".to_string(), Some(JsonValue::String("it is".into())));
        criteria.insert("no".to_string(), None);
        let mut questions = IndexMap::new();
        questions.insert(
            "q".to_string(),
            JudgeQuestion::Choice {
                instructions: JsonValue::String("pick".into()),
                criteria,
                expected: "yes".to_string(),
            },
        );
        let converted = to_evaluation_questions(&questions).unwrap();
        match &converted["q"] {
            EvaluationQuestion::Choice {
                instructions,
                criteria,
            } => {
                assert_eq!(instructions, "pick");
                assert_eq!(criteria["yes"], "it is");
                assert_eq!(criteria["no"], "");
            }
            other => panic!("unexpected question {other:?}"),
        }
    }

    #[test]
    fn a_rubric_renders_its_rungs_into_the_instructions() {
        let mut questions = IndexMap::new();
        questions.insert("q".to_string(), score_question());
        match &to_evaluation_questions(&questions).unwrap()["q"] {
            EvaluationQuestion::Score {
                instructions,
                min,
                max,
            } => {
                assert_eq!(instructions, "rate it\n0: bad\n1: ok\n2: great");
                assert_eq!(*min, 0.0);
                assert_eq!(*max, 2.0);
            }
            other => panic!("unexpected question {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_empty_batch_records_a_failed_gate() {
        let collector = AssertionCollector::new();
        let judge = build_judge_context(JudgeDeps {
            collector: Arc::clone(&collector),
            get_reply: Arc::new(|| None),
            get_input: Arc::new(String::new),
            judge: None,
            signal: EvalSignal::never(),
        });
        judge.batch(JudgeBatch::default(), EvalJudgeConfig::default());
        let results = collector
            .finalize(&crate::types::EvalTaskResult::default())
            .await;
        assert_eq!(results.len(), 1);
        assert!(!results[0].passed);
        assert_eq!(
            results[0].message.as_deref(),
            Some("Judge questions must be a non-empty map.")
        );
    }
}
