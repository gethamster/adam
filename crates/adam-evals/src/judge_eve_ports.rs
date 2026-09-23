//! 1:1 ports of eve's `evals/judge.test.ts`.
//!
//! eve mocks `evaluate` and inspects the request it receives; adam drives the real judge
//! against a deterministic evaluation model that records each request's state and question
//! kinds. Adaptations, each noted at its case:
//! - adam's boolean evaluation answer is a decided `value`, not eve's `probability`, so a
//!   boolean judgment scores 0 or 1 (`judge_score`). The cases keep eve's pass/fail outcome.
//! - adam drives a judge request lazily when the collector finalizes, not eagerly at the call,
//!   so "the request was made" is checked after `finalize`.
//! - adam's eval signal carries no abort reason, so a judge cut off by the deadline reports the
//!   runner's timeout message rather than the reason eve's `AbortSignal` carries.

use std::sync::{Arc, Mutex};

use adam_model::evaluate::{EvaluationAnswer, EvaluationModel};
use adam_model::mock::{MockModel, MockModelUsage};
use adam_protocol::JsonValue;
use indexmap::IndexMap;
use serde_json::json;

use crate::abort::EvalSignal;
use crate::assertions::collector::AssertionCollector;
use crate::judge::{JudgeContext, JudgeDeps, build_judge_context};
use crate::mock_evaluation_model::{
    MockEvaluationRequest, MockEvaluationResponse, mock_evaluation_model,
};
use crate::types::{
    AssertionResult, AssertionSeverity, EvalJudgeConfig, EvalTaskResult, JudgeBatch, JudgeOpts,
    JudgeQuestion,
};

type Requests = Arc<Mutex<Vec<MockEvaluationRequest>>>;

struct Setup {
    judge: JudgeContext,
    collector: Arc<AssertionCollector>,
    signal: EvalSignal,
    requests: Requests,
}

fn setup_with(model: EvaluationModel, requests: Requests) -> Setup {
    let collector = AssertionCollector::new();
    let signal = EvalSignal::new();
    let judge = build_judge_context(JudgeDeps {
        collector: Arc::clone(&collector),
        get_reply: Arc::new(|| Some("A sourced answer.".to_string())),
        get_input: Arc::new(|| "Name the source.".to_string()),
        judge: Some(EvalJudgeConfig {
            model: Some(model),
            model_options: None,
        }),
        signal: signal.clone(),
    });
    Setup {
        judge,
        collector,
        signal,
        requests,
    }
}

/// eve's `setup()` with `evaluate` resolving to `answers`.
fn setup(answers: Vec<(&str, EvaluationAnswer)>) -> Setup {
    let requests: Requests = Arc::default();
    let recorded = Arc::clone(&requests);
    let answers: IndexMap<String, EvaluationAnswer> = answers
        .into_iter()
        .map(|(id, answer)| (id.to_string(), answer))
        .collect();
    let model = mock_evaluation_model("test-evaluator", move |request| {
        recorded.lock().unwrap().push(request.clone());
        MockEvaluationResponse {
            answers: answers.clone(),
            usage: Some(MockModelUsage {
                input_tokens: Some(10),
                output_tokens: Some(2),
            }),
        }
    });
    setup_with(model, requests)
}

fn boolean(value: bool) -> EvaluationAnswer {
    EvaluationAnswer::Boolean {
        value,
        reasoning: None,
    }
}

impl Setup {
    async fn finalize(&self) -> Vec<AssertionResult> {
        self.collector.finalize(&EvalTaskResult::default()).await
    }

    fn requests(&self) -> Vec<MockEvaluationRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn expands_criteria_and_retains_assertion_handles_and_diagnostics() {
    // eve answers probability 0.7 against `atLeast(0.8)`; adam's decided boolean is `false`.
    let setup = setup(vec![("judgment", boolean(false))]);
    setup
        .judge
        .criteria("cites a source")
        .label("citation")
        .at_least(0.8);
    let assertions = setup.finalize().await;

    let requests = setup.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].state,
        json!({ "input": "Name the source.", "output": "A sourced answer." })
    );
    assert_eq!(
        requests[0].questions.keys().collect::<Vec<_>>(),
        ["judgment"]
    );

    let assertion = &assertions[0];
    assert_eq!(assertion.name, "judge.boolean [citation]");
    assert_eq!(assertion.score, 0.0);
    assert_eq!(assertion.severity, AssertionSeverity::Soft);
    assert_eq!(assertion.threshold, Some(0.8));
    assert!(!assertion.passed);
    let metadata = assertion.metadata.as_ref().unwrap();
    assert!(
        metadata["judge"]
            .as_str()
            .unwrap()
            .contains("test-evaluator"),
        "{metadata:?}"
    );
    assert_eq!(metadata["answer"]["value"], json!(false));
    assert_eq!(metadata["usageScope"], json!("assertion"));
    assert!(
        assertion
            .message
            .as_deref()
            .unwrap()
            .contains("\"cites a source\"")
    );
}

#[tokio::test]
async fn shares_a_batch_request_normalizes_rubrics_and_keeps_expectations_local() {
    let setup = setup(vec![
        ("accurate", boolean(false)),
        (
            "clarity",
            EvaluationAnswer::Score {
                score: 1.5,
                reasoning: None,
            },
        ),
        (
            "outcome",
            EvaluationAnswer::Choice {
                choice: "answered".into(),
                reasoning: None,
            },
        ),
    ]);
    let mut questions = IndexMap::new();
    questions.insert(
        "accurate".to_string(),
        JudgeQuestion::boolean("Is it accurate?"),
    );
    questions.insert(
        "clarity".to_string(),
        JudgeQuestion::Score {
            instructions: json!("Grade clarity"),
            criteria: vec![
                Some(json!("Poor")),
                Some(json!("Fair")),
                Some(json!("Clear")),
            ],
        },
    );
    questions.insert(
        "outcome".to_string(),
        JudgeQuestion::Choice {
            instructions: json!("Classify"),
            criteria: IndexMap::from([
                ("answered".to_string(), Some(json!("Answer"))),
                ("declined".to_string(), Some(json!("Decline"))),
            ]),
            expected: "answered".to_string(),
        },
    );
    let handles = setup.judge.batch(
        JudgeBatch {
            state: Some(json!({ "response": "hello" })),
            questions,
        },
        EvalJudgeConfig::default(),
    );
    handles["clarity"].at_least(0.8);
    handles["outcome"].gate(None);
    let assertions = setup.finalize().await;

    let requests = setup.requests();
    assert_eq!(requests.len(), 1, "one shared evaluation request");
    // The expected choice never reaches the evaluator.
    assert!(!requests[0].state.to_string().contains("expected"));

    assert_eq!(
        assertions
            .iter()
            .map(|a| (a.name.as_str(), a.score, a.passed))
            .collect::<Vec<_>>(),
        [
            ("judge.boolean.accurate", 0.0, true),
            ("judge.score.clarity", 0.75, false),
            ("judge.choice.outcome", 1.0, true),
        ]
    );
    assert!(
        assertions.iter().all(|assertion| {
            assertion.metadata.as_ref().unwrap()["usageScope"] == json!("batch")
        })
    );
}

#[tokio::test]
async fn scores_a_different_selected_choice_as_zero() {
    let setup = setup(vec![(
        "judgment",
        EvaluationAnswer::Choice {
            choice: "declined".into(),
            reasoning: None,
        },
    )]);
    setup
        .judge
        .question(
            JudgeQuestion::Choice {
                instructions: json!("Classify"),
                criteria: IndexMap::from([
                    ("answered".to_string(), None),
                    ("declined".to_string(), None),
                ]),
                expected: "answered".to_string(),
            },
            JudgeOpts::default(),
        )
        .gate(None);
    let assertion = &setup.finalize().await[0];
    assert_eq!(assertion.score, 0.0);
    assert!(!assertion.passed);
}

#[tokio::test]
async fn captures_json_state_and_questions_before_later_mutations() {
    let setup = setup(vec![("judgment", boolean(true))]);
    let mut on = json!({ "values": [1] });
    setup.judge.question(
        JudgeQuestion::boolean("Original"),
        JudgeOpts {
            on: Some(on.clone()),
            ..JudgeOpts::default()
        },
    );
    on["values"].as_array_mut().unwrap().push(json!(2));
    setup.finalize().await;
    assert_eq!(
        setup.requests()[0].state["output"],
        json!({ "values": [1] })
    );
}

#[tokio::test]
async fn preserves_explicit_null_and_transcript_values() {
    let setup = setup(vec![("judgment", boolean(true))]);
    for on in [JsonValue::Null, json!("user: Hello\nassistant: Hi")] {
        setup.judge.criteria_with(
            "check",
            JudgeOpts {
                on: Some(on),
                ..JudgeOpts::default()
            },
        );
    }
    setup.finalize().await;
    let mut outputs: Vec<JsonValue> = setup
        .requests()
        .iter()
        .map(|request| request.state["output"].clone())
        .collect();
    // Judge requests settle concurrently; eve's call order is the recording order.
    outputs.sort_by_key(|value| value.is_string());
    assert_eq!(
        outputs,
        [JsonValue::Null, json!("user: Hello\nassistant: Hi")]
    );
}

#[tokio::test]
async fn validates_choice_expectations_before_provider_io() {
    let setup = setup(vec![]);
    setup.judge.question(
        JudgeQuestion::Choice {
            instructions: json!("Classify"),
            criteria: IndexMap::from([("yes".to_string(), None)]),
            expected: "no".to_string(),
        },
        JudgeOpts::default(),
    );
    let assertion = &setup.finalize().await[0];
    assert_eq!(assertion.severity, AssertionSeverity::Gate);
    assert!(!assertion.passed);
    assert!(setup.requests().is_empty());
}

#[tokio::test]
async fn turns_shared_request_errors_into_failed_gates_for_every_question() {
    let model = MockModel::respond_async(|_| {
        Box::pin(async { Err("Evaluation unavailable".to_string().into()) })
    })
    .with_model_id("test-evaluator");
    let setup = setup_with(EvaluationModel::Model(Arc::new(model)), Arc::default());
    let handles = setup.judge.batch(
        JudgeBatch {
            state: None,
            questions: IndexMap::from([
                ("a".to_string(), JudgeQuestion::boolean("A")),
                ("b".to_string(), JudgeQuestion::boolean("B")),
            ]),
        },
        EvalJudgeConfig::default(),
    );
    handles["a"].soft(None);
    handles["b"].at_least(0.0);
    let assertions = setup.finalize().await;
    assert_eq!(assertions.len(), 2);
    for assertion in &assertions {
        assert_eq!(assertion.severity, AssertionSeverity::Gate);
        assert!(!assertion.passed);
        assert!(
            assertion
                .message
                .as_deref()
                .unwrap()
                .contains("Evaluation unavailable"),
            "{:?}",
            assertion.message
        );
    }
}

#[tokio::test]
async fn does_not_hang_when_a_provider_ignores_cancellation() {
    let model = MockModel::respond_async(|_| Box::pin(futures::future::pending()));
    let setup = setup_with(EvaluationModel::Model(Arc::new(model)), Arc::default());
    setup.judge.criteria("check");
    setup.signal.abort();
    let assertions = setup
        .collector
        .finalize_within(&EvalTaskResult::default(), &setup.signal)
        .await;
    assert_eq!(assertions[0].severity, AssertionSeverity::Gate);
    assert!(!assertions[0].passed);
    assert!(assertions[0].message.is_some());
}

#[tokio::test]
async fn rejects_empty_batches() {
    let setup = setup(vec![]);
    setup
        .judge
        .batch(JudgeBatch::default(), EvalJudgeConfig::default());
    let assertion = &setup.finalize().await[0];
    assert!(!assertion.passed);
    assert!(assertion.message.as_deref().unwrap().contains("non-empty"));
    assert!(setup.requests().is_empty());
}
