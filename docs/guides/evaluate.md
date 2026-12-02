---
title: "Automatic Model Selection"
description: "Choose agent models automatically or evaluate typed questions in your tools and application code."
---

Use `adam_model::auto::auto` to choose an agent model from an allowlist before inference begins.
Use `adam_model::evaluate::evaluate` to ask typed questions in your own tools or application code.
Both are adam's own implementation (`adam-model`, no external AI SDK dependency) of the same
capability eve's Vercel AI SDK evaluation API provides. `t.judge` (see [Judge](../evals/judge.md)) is
built on this same `evaluate` function, and the `auto()` tool-approval helper (see
[Human-in-the-loop](../tools/human-in-the-loop.md#approvals)) is also built on it.

Testing an agent end-to-end (assertions, targets, judges) is a separate concern documented
starting at [Evals overview](../evals/overview.md); this page is about the runtime primitives an
agent calls on itself while it answers a real request.

## Choose a model automatically

```rust title="agent/agent.rs"
use adam_model::auto::{AutoConfig, AutoOption, auto};
use indexmap::IndexMap;

adam::agent! {
    description: "Routes each turn to the model suited to its difficulty.",
    model: auto(AutoConfig::new(IndexMap::from([
        ("openai/gpt-5.6-sol".to_string(), AutoOption::from("Difficult reasoning and engineering tasks")),
        ("openai/gpt-5.6-luna".to_string(), AutoOption::from("Routine tasks where fast completion matters")),
    ])))
    .expect("valid auto options"),
}
```

(Compiled version: `docs/snippets/src/guides/evaluate.rs`, module `auto_model_selection`.)

By default, `auto` evaluates with the default evaluator (`typesafe-ai/jev`, the same default
identifier eve uses — served through whatever gateway/provider resolution your deployment
configures, since adam has no built-in AI Gateway). `AutoOption::from(&str)` is shorthand for a
plain description string, mirroring eve's string-valued option form; a fuller `AutoOption` (not
shown here) lets you route an option key to a specific provider model instance and reasoning
override instead of a bare description, analogous to eve's object-valued option form.

Supported reasoning values are `provider-default`, `none`, `minimal`, `low`, `medium`, `high`, and
`xhigh`. An omitted value inherits the agent's reasoning setting.

## Evaluate inside a tool

Use `evaluate` to ask choice, score, or boolean questions about the state you pass to it. It works
outside a session too — it performs its own evaluation and does not require `ctx`:

```rust title="agent/tools/classify_request.rs"
use adam_model::evaluate::{EvaluateInput, EvaluateResult, EvaluationModel, EvaluationQuestion};
use indexmap::IndexMap;

pub async fn classify_request(request: &str) -> Result<String, adam_model::error::ModelError> {
    let mut questions = IndexMap::new();
    questions.insert("team".to_string(), EvaluationQuestion::Choice {
        instructions: "Select the team best suited to handle the request.".to_string(),
        criteria: IndexMap::from([
            ("billing".to_string(), "Invoices, payments, and refunds".to_string()),
            ("support".to_string(), "Product questions and troubleshooting".to_string()),
        ]),
    });
    let EvaluateResult { answers, .. } = adam_model::evaluate::evaluate(EvaluateInput {
        model: EvaluationModel::Default,
        state: adam::serde_json::json!({ "request": request }),
        questions,
        abort: None,
    }).await?;
    Ok(answers["team"].choice().unwrap_or_default().to_string())
}
```

(Compiled version: `docs/snippets/src/guides/evaluate.rs`, function `classify_request`.)

Each question appears under its authored key in `answers`. Results also include token usage. To
use a choice like this to delegate while keeping specialist subagents out of the parent model's
tools, see [Route to a hidden subagent](../tools/workflows.md#route-to-a-hidden-subagent).

`EvaluateInput` accepts an `abort: Option<CancelToken>` to cancel the request — pass the tool
context's cancellation signal when calling from inside a tool. Input and answer validation,
retries, and provider errors follow `adam-model`'s own semantics.

## Judge eval results

Eval authors use `t.judge` (a field, not a callable — see [Judge](../evals/judge.md)) to turn
evaluation answers into scored assertions, including batches of questions sharing one state. It
uses this same `evaluate` implementation and default model.

## Evaluate tool approvals

Use `adam::approval::auto(options)` when an evaluation model should decide whether a tool call can
run automatically or needs human approval — the `#[adam::tool(approval = "auto")]` string form
uses the session's effective model as the evaluator; pass an explicit `Approval` expression
instead when you want a specific evaluator or custom classification instructions:

```rust title="agent/tools/deploy.rs"
use adam::prelude::*;
use adam_model::approval::AutoApprovalOptions;
use adam_model::evaluate::EvaluationModel;

fn deploy_approval() -> Approval {
    adam::approval::auto(AutoApprovalOptions {
        model: Some(EvaluationModel::Id("typesafe-ai/jev".to_string())),
        ..Default::default()
    })
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub environment: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub deployed_to: String,
}

/// Deploy an application.
#[adam::tool(approval = deploy_approval())]
pub async fn deploy(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output { deployed_to: input.environment })
}
```

(Compiled version: `docs/snippets/src/guides/evaluate.rs`, module `deploy_tool`.)

The evaluation model reviews the tool name and input for dangerous effects. A caution, failed
review, or incomplete input requires human approval. See
[Human-in-the-loop approvals](../tools/human-in-the-loop.md#approvals) for classifier options and
data handling.

## Runtime behavior

`auto` evaluates at the first `step.started` event, after the incoming prompt is available and
before the selected language model runs. It reuses that choice for later tool-loop steps in the
same turn. A new turn makes a new choice, and child sessions route from their own prompts.

The evaluator receives a bounded window of recent user and assistant text messages. Requests
without user text, or whose latest messages exceed the limit, fail before provider I/O.

Evaluation validation, retries, provider errors, and model resolution follow `adam-model`'s own
semantics. Cancelling the active turn aborts evaluation and prevents the choice from being
retained.

## What to read next

- [Judge](../evals/judge.md): scored assertions built on `evaluate`.
- [Human-in-the-loop](../tools/human-in-the-loop.md#approvals): the `auto()` approval helper in full.
- [Workflows as tools](../tools/workflows.md#route-to-a-hidden-subagent): routing to a hidden subagent with an evaluated choice.
