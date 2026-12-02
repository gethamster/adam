---
title: "Judge"
description: "Grade evals with evaluation models using criteria, typed questions, or batches, and set thresholds on each assertion."
---

Use `t.judge` when a deterministic [assertion](./assertions.md) cannot capture what a good response looks like. It calls the same evaluation machinery as `adam_model::evaluate::evaluate` and defaults to `typesafe-ai/jev`. The judge is separate from the agent under test and is used only for scoring.

```rust
#[adam::eval]
async fn quantum_explanation(t: EvalContext) -> Result<(), EvalAbort> {
    t.send_text("Explain quantum tunneling to a 10-year-old.").await?;
    t.succeeded();
    t.judge.criteria("The response uses no math beyond arithmetic.").at_least(0.8);
    Ok(())
}
```

No judge configuration is required. Configure credentials for the evaluator as described under [Configuring the judge model](#configuring-the-judge-model).

`t` exposes the judge as a field, `t.judge: JudgeContext`, not a call like eve's `t.judge(...)` — Rust has no callable-struct sugar, so the equivalent surface is a small method set: `.criteria(text)`, `.criteria_with(text, opts)`, `.question(question, opts)`, and `.batch(batch, config)`.

## The graders

`t.judge` accepts a criteria string (`.criteria`/`.criteria_with`), one typed `JudgeQuestion` (`.question`), or a batch of named questions (`.batch`). A criteria string becomes a `JudgeQuestion::Boolean` asking whether the response meets those criteria. A single question returns an `AssertionHandle`; a batch returns an `IndexMap<String, AssertionHandle>`, one per question.

| Question                       | Assertion score                                                 |
| -------------------------------- | ------------------------------------------------------------------ |
| Criteria string, or `JudgeQuestion::Boolean` | The returned probability of true, from 0 to 1                   |
| `JudgeQuestion::Score`            | The returned rubric position divided by the highest level index |
| `JudgeQuestion::Choice`           | 1 when the selected option equals `expected`; otherwise 0       |

Boolean scores are model estimates, not guaranteed calibrated confidence. A rubric needs at least two levels (`criteria: Vec<Option<JudgeInput>>`), ordered from worst to best. The evaluator can return a fractional position on that rubric; adam normalizes it to the 0-1 scale used by assertion thresholds.

```rust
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
```

`JudgeQuestion::Choice` requires an `expected` option key. adam uses that expectation locally for scoring; it does not send it to the evaluator (`to_evaluation_questions` strips it before the request goes out). Instructions and rubric descriptions accept `JudgeInput` (a `JsonValue`) — strings, JSON objects, or JSON arrays. Descriptions can also be `None`.

## Choose the value to grade

By default, the evaluator receives `{ input, output }`: the latest prompt and assistant message from the session whose turn most recently settled. Approval responses and stream reads preserve that prompt. For multipart messages, including `session.send_file()`, the prompt contains the text parts.

Pass `on` (in `JudgeOpts`) to replace the output. JSON values stay structured rather than being converted to strings:

```rust
let draft = t.send_text("Draft the welcome email.").await?;
t.judge
    .criteria_with(
        "The response has a professional tone.",
        JudgeOpts { on: Some(draft.message.clone().unwrap_or_default().into()), ..Default::default() },
    )
    .at_least(0.6);
```

For a multi-turn eval, pass `session.transcript()`:

```rust
let first = t.send_text("My favorite word is marigold. Remember it.").await?;
first.session.send_text("What is my favorite word?").await?;
t.judge
    .criteria_with(
        "The assistant remembers the user's favorite word across turns.",
        JudgeOpts { on: Some(first.session.transcript().into()), ..Default::default() },
    )
    .at_least(0.8);
```

The transcript contains user and assistant messages in turn order, excluding reasoning, tool calls, and tool results. See [Multi-turn evals](./cases.md#multi-turn-evals).

## Evaluate several questions together

A `JudgeBatch` makes one evaluation request against one shared state. Pass `state` to replace the default `{ input, output }` completely.

```rust
let mut questions = IndexMap::new();
questions.insert(
    "accurate".to_string(),
    JudgeQuestion::Boolean {
        instructions: serde_json::json!("Is the response consistent with the reference?"),
        criteria: None,
    },
);
let mut outcome_criteria = IndexMap::new();
outcome_criteria.insert("answered".to_string(), Some(serde_json::json!("Answers the request")));
outcome_criteria.insert("declined".to_string(), Some(serde_json::json!("Declines the request")));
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
        state: Some(serde_json::json!({ "response": turn.message, "reference": reference })),
        questions,
    },
    Default::default(),
);
judgments["accurate"].at_least(0.9);
judgments["outcome"].gate(None);
```

Map keys identify questions and index their assertion handles; instructions must explain what to judge. Every question sees the same state. Use separate calls for unrelated inputs. A batch must contain at least one question — an empty `questions` map records a single failed gate named `judge` instead of panicking — and a provider or validation failure fails every assertion in the batch.

## Soft scoring and thresholds

Judges are soft by default:

- Without a threshold, the score is tracked in reports and artifacts without failing the eval.
- `.at_least(threshold)` sets a soft bar. A lower score marks the eval `scored`, fatal only under `--strict`.
- `.gate(threshold)` makes a lower score fail the eval outright.

```rust
t.judge.criteria("The response cites a source.");
t.judge.criteria("The response cites a source.").label("citation").at_least(0.8);
t.judge.criteria("The response cites a source.").gate(Some(0.9));
```

A boolean probability need not reach exactly 1 even for a good response, so choose an explicit gate threshold for boolean judgments. Choice scores are binary.

Calls capture their state and questions and start immediately (each judge call is backed by a `tokio::sync::OnceCell`-memoized request, so a batch's several questions share exactly one evaluation call). The runner waits for them during finalization; handles are not awaited directly. Each standalone call makes its own request, while a batch shares one request. Eval timeouts cancel pending judgments and stop waiting even if a provider ignores cancellation.

## Configuring the judge model

Model settings resolve in this order:

1. Per-call: `t.judge.criteria_with("...", JudgeOpts { model, model_options, .. })`.
2. Per-eval: `#[adam::eval(judge: { model, model_options })]`.
3. Project default: `adam::eval_config! { judge: { model, model_options } }` in `evals/evals.config.rs`.
4. The default model used by the evaluator, currently `typesafe-ai/jev`.

A per-eval `judge` replaces the project's judge configuration. Per-call fields override the resolved configuration. `judge` and its `model` are optional; deterministic evals make no evaluation requests.

```rust title="evals/evals.config.rs"
adam::eval_config! {
    judge: { model: EvaluationModel::Id("typesafe-ai/jev".to_string()) },
}
```

`model` is an `adam_model::evaluate::EvaluationModel`, not a bare string the way eve's `judge: { model: "typesafe-ai/jev" }` was — `EvaluationModel::Id(id)` resolves a gateway-style id through the ambient resolver, `EvaluationModel::Default` uses the session's effective model, and `EvaluationModel::Model(shared_model)` pins an exact model instance:

```rust
t.judge.criteria_with(
    "The response addresses the request.",
    JudgeOpts { model: Some(EvaluationModel::Id("typesafe-ai/jev".to_string())), ..Default::default() },
);
```

Missing credentials, invalid answers, unsupported question types, and provider errors become failed gates even for tracked-only judgments. They do not silently skip the eval or select another model.

## Deterministic judges for fixtures

eve fixtures can hand a judge an inline evaluation model whose `doEvaluate({ state, questions })` computes answers without a provider. adam's equivalent is `adam_evals::mock_evaluation_model(id, respond)`, which returns an `EvaluationModel` usable anywhere a judge model is accepted (`judge: { model }`, `JudgeOpts::model`, or `evaluate`). The responder receives a `MockEvaluationRequest` with the evaluated `state` (and `state_json()` for substring checks) and the ordered `questions` with their kinds, and returns one `EvaluationAnswer` per question id:

```rust title="evals/support/judge.rs"
use adam_evals::{MockEvaluationQuestionType, MockEvaluationRequest, MockEvaluationResponse};
use adam_model::evaluate::{EvaluationAnswer, EvaluationModel};
use indexmap::IndexMap;

pub fn fixture_judge() -> EvaluationModel {
    adam_evals::mock_evaluation_model("fixture-judge", |request: &MockEvaluationRequest| {
        let cites_source = request.state_json().contains("Source:");
        let answers = request
            .questions
            .iter()
            .map(|(id, kind)| {
                let answer = match kind {
                    MockEvaluationQuestionType::Boolean => EvaluationAnswer::Boolean { value: cites_source, reasoning: None },
                    MockEvaluationQuestionType::Score => EvaluationAnswer::Score { score: if cites_source { 1.0 } else { 0.0 }, reasoning: None },
                    MockEvaluationQuestionType::Choice => EvaluationAnswer::Choice { choice: "yes".to_string(), reasoning: None },
                    MockEvaluationQuestionType::Text => EvaluationAnswer::Text { text: String::new() },
                };
                (id.clone(), answer)
            })
            .collect::<IndexMap<_, _>>();
        MockEvaluationResponse::from(answers)
    })
}

#[adam::eval(judge: { model: fixture_judge() })]
async fn cites_a_source(t: EvalContext) -> Result<(), EvalAbort> {
    t.send_text("Summarize the report and cite it.").await?;
    t.judge.criteria("The response cites a source.").gate(Some(0.8));
    Ok(())
}
```

Set `MockEvaluationResponse { answers, usage: Some(..) }` to report token usage. The responder is an `Fn`, so its answers depend only on the request. A prompt that is not an evaluation request fails the call. One difference from eve: adam scores a boolean answer as a decided `true`/`false` rather than a probability, so a fixture judge answers `true` where eve's might answer `0.9`; both clear the same gates. `e2e/fixtures/agent-evaluate/evals/evals/judge.eval.rs` exercises single, typed, batched, and transcript judges this way.

## Diagnostics and migration

Assertion names are `judge.boolean`, `judge.score`, and `judge.choice`; batch assertion names also include their question key (`judge.boolean.accurate`). Diagnostics include the captured state, question, and raw answer. Assertion metadata retains the normalized score, judge model identity, token usage, and whether the usage is scoped to one assertion or shared across a batch. Evaluation models do not promise a prose rationale.

eve's autoevals graders have no adam equivalent to migrate from directly — write an explicit `t.judge.criteria(...)` question and include any reference value in the state, the same replacement eve's own migration guidance describes: scores represent a probability rather than a binary yes/no answer, so review thresholds against your examples. For factuality, summaries, or SQL equivalence, write an explicit question and include the reference in shared state. [Braintrust reporting](./reporters.md) continues to accept judge scores independently of the grader implementation.

## What to read next

- [Assertions](./assertions.md): deterministic run-level and value assertions
- [Reporters](./reporters.md): publish scores and inspect results
- [Targets](./targets.md): local and remote eval targets
