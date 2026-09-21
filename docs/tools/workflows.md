---
title: "Workflows as Tools"
description: "Define durable workflow tools that wait for people, webhooks, or timers without holding compute."
---

A workflow tool is a tool defined with `#[adam::workflow_tool]` instead of `#[adam::tool]`. Each
call starts a durable run on adam's own workflow engine (`adam-workflow`, replacing eve's
Workflow SDK — see [Execution model and durability](../concepts/execution-model-and-durability)).
Use one when a tool must wait for a person, webhook, or timer, delegate work to subagents, or
coordinate retryable steps over a long period.

Durable suspension and background execution are independent. `#[adam::workflow_tool]` lets the
body suspend at durable waits without holding compute. The bare `background` flag determines
whether the parent agent receives a task receipt and continues before the body finishes. A
workflow can suspend in either execution mode; running in the background does not require a
suspension.

adam provides `ctx.ask()` for questions answered through the session's channel, `ctx.agents()` for
effective callable-agent descriptions, and `ctx.agent()` for durable agent delegation
(`WorkflowToolContext`, `crates/adam-definitions/src/tool.rs`). Values needed after a durable wait
stay in local variables in the workflow body — adam replays the function on resume, exactly as
eve's Workflow SDK does.

A workflow tool runs code you wrote and appears to the model under its path-derived tool name,
such as `deploy`.

## Define a workflow tool

```rust title="agent/tools/deploy.rs"
use adam::prelude::*;
use std::sync::Arc;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub deployed: bool,
    pub reason: Option<String>,
    pub url: Option<String>,
}

/// Deploy a service to production. Pauses for a human to approve the plan.
#[adam::workflow_tool]
pub async fn deploy(input: Input, ctx: Arc<dyn WorkflowToolContext>) -> Result<Output, anyhow::Error> {
    let plan = compute_plan(&input.service).await?;
    let answer = ctx
        .ask(adam::ToolInputRequest {
            prompt: format!("Deploy {}?\n\n{}", input.service, plan.summary),
            display: Some(adam::InputDisplay::Confirmation),
            options: vec![
                adam::InputOption { id: "approve".into(), label: "Deploy".into(), ..Default::default() },
                adam::InputOption { id: "cancel".into(), label: "Cancel".into(), ..Default::default() },
            ],
            allow_freeform: false,
        })
        .await?;

    if answer.option_id.as_deref() != Some("approve") {
        return Ok(Output { deployed: false, reason: Some("rejected".into()), url: None });
    }
    let url = apply_deploy(&plan).await?;
    Ok(Output { deployed: true, reason: None, url: Some(url) })
}
```

(Illustrative — `ToolInputRequest`/`InputDisplay`/`InputOption`'s exact fields and `ctx.ask`'s
return type are drawn from `adam_protocol::input` and `crates/adam-definitions/src/tool.rs`;
confirm field names and `Default` availability before relying on this verbatim. The macro syntax
and `WorkflowToolContext`'s method set — `agent`, `agents`, `ask`, `sleep` — are verified.)

The model calls `deploy`. The turn parks while the human reads the plan. When they answer, minutes
or days later, the run resumes, deploys, and returns. The model sees one tool result.

### Rules

- Write `#[adam::workflow_tool]` on an `async fn(input: Input, ctx: Arc<dyn WorkflowToolContext>) ->
  Result<Output, E>`. Unlike eve's `"use workflow"` pragma-string convention (a runtime-checked
  directive string as the function's first statement), adam expresses the same contract as a Rust
  type signature: the attribute macro itself marks the function as a durable workflow body, and
  ordinary `async fn`/`await` calls inside it replay deterministically the way eve's pragma-marked
  function does.
- Side effects, clocks, randomness, environment reads, and OS APIs belong behind adam-workflow's
  own step primitive (`adam_workflow::WorkflowCtx::step(name, ..)`, per the plan's design — see
  [Execution model and durability](../concepts/execution-model-and-durability)) so replay does not
  repeat them. Exactly how a workflow-tool body reaches `WorkflowCtx` (an implicit ambient context,
  or an explicit parameter) is an area still settling; check `adam-workflow`'s current public API
  and `crates/adam-tools/src/tools/workflow.rs` before authoring a step-heavy workflow tool.
- The tool's input must be a JSON object (an ordinary `#[derive(Deserialize, JsonSchema)] struct
  Input`). Workflow bodies are for static tools under `agent/tools/`, not tools returned from
  `dynamic!(tools { .. })` resolvers.

`ctx.agent()`, `ctx.agents()`, and `ctx.ask()` are available only on `WorkflowToolContext` in the
workflow body. Ordinary tools, channel handlers, and schedule handlers do not receive these
methods.

Workflow executors require `#[adam::workflow_tool]`. `#[adam::tool(background)]` is a compile
error — background tools must use `#[adam::workflow_tool(background)]`. To start a session from a
channel or schedule, use the [channel operations](../channels/custom#channel-operations-and-session-handles)
or [schedule handler](../schedules) APIs instead.

### Add a runtime-generated workflow tool

Export the provided `workflow` factory from `crates/adam-tools/src/tools/workflow.rs` when the
model should supply the program at runtime. Note the eve-to-adam gap here: eve's runtime-generated
`workflow` tool lets the model submit a **JavaScript** program body executed in an isolated
runtime; adam's equivalent (`WORKFLOW_TOOL_WORKFLOW_ID` in that module) is real and present, but
what language/format the generated program takes in adam — since adam has no embedded JS engine by
design (zero TypeScript in the repo) — is worth confirming directly against that module before
documenting a worked example; this page does not claim a verified answer.

```rust title="agent/tools/workflow.rs"
use adam_tools::tools::workflow::{WorkflowToolOptions, workflow};

adam::export!(workflow(WorkflowToolOptions { max_subagents: Some(20) }).into_export());
```

`max_subagents` defaults to `100` and must be an integer from `1` through `128`
(`DEFAULT_WORKFLOW_PROGRAM_MAX_SUBAGENTS`, `MAX_WORKFLOW_PROGRAM_MAX_SUBAGENTS`). The generated
program's only host capability is `ctx.agent(name, { message, agentId?, outputSchema? })`; it
cannot access the workflow context, session state, credentials, imports, or ordinary tools. Agent
authorization, questions, approvals, cancellation, and `agentId` continuation use the same
owner-managed behavior as direct `ctx.agent` calls.

## Wait or run in the background

Both modes support the same durable waits. Choose the execution mode based on when the parent
agent should receive a tool result:

| | Default execution | `background` |
| --- | --- | --- |
| Tool result | The workflow's output after it finishes. | `{ status: "working", taskId }` before the body finishes. |
| Parent turn | Waits for this tool call to finish. | Continues after receiving the receipt. |
| Durable wait inside the body | Suspends the workflow; the tool call stays pending. | Suspends the workflow; the parent can continue independently. |
| When the run ends | Settles the pending tool call. | Sends a task completion or failure notification to the parent agent. |
| Cancel | Cancelling the turn cancels the run. | `task_cancel`, or the session ending. |

Use default execution when the model needs the answer to continue. Use background execution when
the conversation should continue while the task is pending. Background tools need no root-agent
flag. `#[adam::tool]` does not accept background execution. See the
[tool execution comparison](./overview#background-execution).

### How suspension works

Suspension happens when a workflow must wait for an unresolved durable operation, such as
`ctx.ask()`, an awaited hook or webhook, or a durable sleep. The runtime persists the wait and
releases the workflow's compute. When the answer, event, or timer arrives, the runtime replays the
workflow, reuses recorded step results, and continues past the wait. Put side effects behind
adam-workflow's step primitive so replay does not repeat completed effects.

`yield`-based progress reporting (an async generator body) is part of eve's model; whether
`#[adam::workflow_tool]` supports an equivalent streaming form (vs. only a single `Result` return)
is worth confirming against `crates/adam-macros/src/tool.rs`'s `ToolKind::Workflow` expansion
before relying on a multi-yield example — this page does not present one as verified.

## Ask a human: `ctx.ask`

```rust
let answer = ctx.ask(request).await?; // ToolInputRequest -> ToolInputResponse
```

`ctx.ask` publishes an `input.requested` event on the session — rendered the way channels render
`ask_question` and tool approvals — and returns an awaitable answer. Awaiting it suspends the run
until a response arrives.

- The request belongs to the run, not the turn. It stays answerable until it is answered or the
  run ends. In a background tool that means long after the turn that started it.
- A request is answered once. Ask again for the next answer.
- Ending the run, by returning, erroring, or cancellation, withdraws its pending requests.
- Several requests may be outstanding at once.
- A response never steers. A new human message while a request is pending follows the session's
  normal turn policy.

Compare the [`approval`](../tools/human-in-the-loop) policy, which gates the call before `execute`
runs and can only show the model's input. Both compose: `approval` before the run, `ctx.ask`
inside it.

## Delegate work: `ctx.agent`

Workflow tools can call a subagent and wait for its result:

```rust
let result: adam::JsonValue = ctx
    .agent("reviewer", adam::AgentInput {
        message: "Review the deployment plan for security risks.".to_string(),
        agent_id: None,
        output_schema: Some(review_output_schema()),
    })
    .await?;
```

The first argument is an available agent target. On the root agent, `"agent"` starts or continues
a copy of the root agent. A declared subagent uses its path-derived name and remains callable when
hidden with `tool: false` or `adam::disable_tool!()`. Delegated root copies and declared subagent
contexts do not expose the built-in root-copy target. The invocation name `agent` is reserved, so
a declared subagent cannot shadow it. adam assigns each call a replay-stable invocation identity,
including repeated and parallel calls to the same target. Pass `agent_id` to continue an existing
child. An `output_schema` requires structured output and determines the returned JSON shape.

### Route to a hidden subagent

Set `tool: false` on each specialist subagent so the parent model sees only a routing tool, and
route with `adam::agent_router()` (the adam port of eve's `agentRouter()`,
`crates/adam-tools/src/tools/agent_router.rs`) or your own workflow tool that evaluates and calls
`ctx.agent()`. The specialists remain available through `ctx.agents()` and callable through
`ctx.agent()`. See [Reference: Rust API](../reference/rust-api) and
`crates/adam-tools/src/tools/agent_router.rs`'s doc comments for the exact selection mechanism
(adam's evaluation model story is `adam::guides::evaluate` — see [Evaluate](../guides/evaluate)).

## Report progress: `yield`

eve's `defineWorkflowTool` executor can be an async generator, yielding progress snapshots before
a final return. Whether adam's `#[adam::workflow_tool]` supports a streaming/yielding form is one
of the points flagged above as unverified — if your use case needs incremental progress reporting,
check `crates/adam-macros/src/tool.rs` (the `streaming` flag applies to `#[adam::tool]`; whether it
composes with `#[adam::workflow_tool]` and `background` needs confirming) before assuming eve's
exact yield/return table carries over unchanged.

## Cancel and clean up

`ctx` (as the `ToolContext` supertrait `WorkflowToolContext` extends) exposes a cancellation
signal that fires when the run is cancelled: explicit turn cancellation for a waiting tool,
`task_cancel` or the session ending for a background one. It is durable — it survives replay, and
a step that receives it observes the abort. Pass it into the steps that should stop, and clean up
in a `finally`-equivalent (Rust's `Drop`, or an explicit cleanup call after the awaited operation
errors/cancels):

```rust
async fn render_workflow(ctx: Arc<dyn WorkflowToolContext>, project_id: String) -> Result<String, anyhow::Error> {
    let job_id = submit_render(&project_id).await?;
    let result = wait_for_render(&job_id).await;
    if result.is_err() {
        abort_render(&job_id).await?;
    }
    result
}
```

(Illustrative outline — adam's exact cancellation-signal accessor on `WorkflowToolContext`/
`ToolContext` should be confirmed against `crates/adam-definitions/src/context.rs`/`tool.rs`
before relying on a specific field or method name.)

After the signal fires, the run waits some grace period for the body to finish unwinding, then
ends as cancelled whether or not it did. A body parked on a hook or a durable sleep does not
observe the signal directly; it is abandoned when the grace period ends. Steps that received the
signal are how you clean up first.

## Workflow tool examples

The shapes below are ported conceptually from eve; each needs the same "confirm the exact
adam-workflow primitive" caveat as the sections above (durable hooks/webhooks, `sleep`) since this
page does not claim to have verified every one of adam-workflow's low-level operations.

### Wait for an external system to call back

adam-workflow's `WorkflowCtx::create_hook(HookSpec) -> Hook<P>` (per the project plan) is the
durable-hook primitive a workflow tool would use to mint a webhook-style callback URL and await
its delivery, replacing eve's `createWebhook`. Confirm the exact API (URL minting, `.next()`/
`.dispose()` on `Hook<P>`) against `adam-workflow`'s current source before authoring this pattern.

### Ask now, act when answered

```rust title="agent/tools/refund_order.rs"
use adam::prelude::*;
use std::sync::Arc;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub order_id: String,
    pub amount: f64,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub refunded: bool,
    pub receipt: Option<String>,
}

/// Request approval to refund an order, then issue the refund once approved.
#[adam::workflow_tool(background)]
pub async fn refund_order(input: Input, ctx: Arc<dyn WorkflowToolContext>) -> Result<Output, anyhow::Error> {
    let decision = ctx
        .ask(adam::ToolInputRequest {
            prompt: format!("Refund ${} on order {}?", input.amount, input.order_id),
            display: Some(adam::InputDisplay::Confirmation),
            options: vec![
                adam::InputOption { id: "approve".into(), label: "Refund".into(), ..Default::default() },
                adam::InputOption { id: "deny".into(), label: "Deny".into(), ..Default::default() },
            ],
            allow_freeform: false,
        })
        .await?;

    if decision.option_id.as_deref() != Some("approve") {
        return Ok(Output { refunded: false, receipt: None });
    }
    let receipt = issue_refund(&input.order_id, input.amount).await?;
    Ok(Output { refunded: true, receipt: Some(receipt) })
}
```

The model reports that approval is pending and the conversation continues. The approval card stays
on the channel. When it is answered, the refund runs and the agent is woken with the outcome.

## Semantics

One call, one result. A waiting tool's call resolves once, with the return value, the error, or a
cancellation. A background tool's call resolves once, with the receipt. Its terminal outcome
arrives in one automatic report after every task in its cohort is terminal. A cohort includes
overlapping background work in the same session, including tasks launched in later user turns
while earlier work remains open.

While a waiting tool runs, the turn is parked. A queued message waits for it. A steering message
cancels the turn, which cancels the run, which withdraws its requests. Input responses never
steer.

Background runs belong to the session. They survive turn completion and cancellation, appear in
the session's task index, can be cancelled with `task_cancel`, and are cancelled when the session
ends.

The parent session records each background task's outcome when it processes the child's
notification. The first terminal outcome it records is final: a late child result cannot replace a
recorded cancellation. Task completion does not require the wrapper workflow to have exited.

Starting a waiting workflow tool can also be retried. If dispatch is interrupted after starting a
run, its retry starts another run, and both may execute. The parent tracks the run returned by the
successful dispatch attempt. Use an application idempotency key for side effects that must happen
only once.

The workflow id derives from the tool's identity (per the plan: stable ids of the form
`workflow//adam//<name>`, not versioned). Runs in flight finish on the deployment that started
them; a run that resumes on a deployment without its tool fails with an error naming the missing
workflow.

## What to read next

- [Tools](./overview): the `#[adam::tool]`/`#[adam::workflow_tool]` split and background execution.
- [Human-in-the-loop](./human-in-the-loop): approvals vs. `ctx.ask`.
- [Execution model and durability](../concepts/execution-model-and-durability): the `adam-workflow` engine this page builds on.
- [Subagents](../subagents/index): the delegation model `ctx.agent`/`ctx.agents` exposes.
