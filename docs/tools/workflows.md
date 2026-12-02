---
title: "Workflows as Tools"
description: "Define durable workflow tools that wait for people, webhooks, or timers without holding compute."
---

A workflow tool is a tool defined with `#[adam::workflow_tool]` instead of `#[adam::tool]`. Each
call starts a durable run on adam's own workflow engine (`adam-workflow`, replacing eve's
Workflow SDK — see [Execution model and durability](../concepts/execution-model-and-durability.md)).
Use one when a tool must wait for a person, webhook, or timer, delegate work to subagents, or
coordinate retryable steps over a long period.

Durable suspension and background execution are independent. `#[adam::workflow_tool]` lets the
body suspend at durable waits without holding compute. The bare `background` flag determines
whether the parent agent receives a task receipt and continues before the body finishes. A
workflow can suspend in either execution mode; running in the background does not require a
suspension.

The body receives a `WorkflowToolContext` (`crates/adam-definitions/src/tool.rs`). On top of the
ordinary [`ToolContext`](./overview.md#the-ctx-parameter) it provides:

| Method | eve equivalent | What it does |
| --- | --- | --- |
| `ctx.ask(request)` | `ctx.ask` | Returns an answered, cancelled, or unavailable outcome; an active question suspends the run. |
| `ctx.ask_with_options(request, options)` | `ctx.ask(request, { signal })` | Adds a signal for this question while preserving the execution's own cancellation signal. |
| `ctx.agents()` | `ctx.agents` | Replay-stable metadata for every agent this workflow can call, including hidden ones. |
| `ctx.agent(name, input)` | `ctx.agent` | Starts or continues an agent and waits for its result. |
| `ctx.sleep(ms)` | `sleep` from `workflow` | Waits durably without holding a runtime open. |
| `ctx.step(name, input, body)` | a `"use step"` function | Runs `body` at least once and journals its result, so replay reuses it. |
| `ctx.create_webhook(options)` | `createWebhook` from `workflow` | Mints a public callback URL and lets the body await inbound requests. |

Values needed after a durable wait stay in local variables in the workflow body — adam replays
the function on resume, exactly as eve's Workflow SDK does.

A workflow tool runs code you wrote and appears to the model under its path-derived tool name,
such as `deploy`.

## Define a workflow tool

```rust title="agent/tools/deploy.rs"
use adam::prelude::*;
use adam_protocol::input::{InputDisplay, InputOption, InputOptionStyle};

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
pub async fn deploy(input: Input, ctx: &dyn WorkflowToolContext) -> Result<Output, anyhow::Error> {
    let plan = format!("Roll {} forward to the latest build.", input.service);
    let answer = ctx
        .ask(adam::ToolInputRequest {
            prompt: format!("Deploy {}?\n\n{plan}", input.service),
            display: Some(InputDisplay::Confirmation),
            options: Some(vec![
                InputOption {
                    id: "approve".into(),
                    label: "Deploy".into(),
                    description: None,
                    style: Some(InputOptionStyle::Primary),
                },
                InputOption { id: "cancel".into(), label: "Cancel".into(), description: None, style: None },
            ]),
            allow_freeform: None,
        })
        .await?;

    if answer.option_id.as_deref() != Some("approve") {
        return Ok(Output { deployed: false, reason: Some("rejected".into()), url: None });
    }
    let url = format!("https://{}.example.com", input.service);
    Ok(Output { deployed: true, reason: None, url: Some(url) })
}
```

(Compile-checked in `docs/snippets/src/tools/workflows.rs`, module `deploy`.)

The model calls `deploy`. The turn parks while the human reads the plan. When they answer, minutes
or days later, the run resumes, deploys, and returns. The model sees one tool result.

When a workflow or task succeeds, fails, or is cancelled, unanswered questions it still owns
are withdrawn, including questions relayed from its owned child sessions. Each shown question
receives one `input.resolved` event with outcome `ignored`, no answer, and its original display
coordinates. Late answers cannot restart ended work. Already accepted answers keep their
outcome, and questions belonging to other live workflows remain answerable.

The answer's `status` is `ToolInputResponseStatus::Answered`, `Cancelled`, or `Unavailable`.
Cancelled and unavailable outcomes contain no answer content or responder. Runtime failures
remain errors. New workflow dispatches capture the session's input capability; when input is
unavailable, or its runtime proxy is missing, asking returns unavailable without publishing a
question. Retained answers without a status decode as answered and keep their earlier encoding.

Pass `WorkflowAskOptions { signal: Some(token) }` to cancel one question without cancelling its
workflow or sibling questions. Its owner orders withdrawal with accepted answers, so cancellation
waits for that decision. Derive the signal from durable workflow control, timers, or hooks so
replay recreates the same decisions.

### Rules

- Write `#[adam::workflow_tool]` on an `async fn(input: Input, ctx: &dyn WorkflowToolContext) ->
  Result<Output, E>` (an `Arc<dyn WorkflowToolContext>` parameter is accepted too). Where eve marks
  the executor with a `"use workflow"` directive, adam uses the attribute: it registers the
  function as a durable workflow body, and its `await`s replay deterministically the way eve's
  directive-marked function does.
- The body is replayed, so it must stay deterministic. Side effects, clocks, randomness,
  environment reads, and network or OS calls belong in a step: `ctx.step(name, input, body)`
  runs `body` (an `Arc<dyn Fn(JsonValue) -> BoxFuture<Result<JsonValue, ToolError>>>`) at least
  once and journals its JSON result, so a replayed body never repeats the effect. Pass the step
  only the serializable values it needs as `input`; the closure must not capture anything else.
  See [Durable steps](#durable-steps-ctxstep).
- The tool's input must be a JSON object (an ordinary `#[derive(Deserialize, JsonSchema)] struct
  Input`). Workflow bodies are for static tools under `agent/tools/`, not tools returned from
  `dynamic!(tools |ctx| async move { .. })` resolvers.

`ctx.agent()`, `ctx.agents()`, `ctx.ask()`, `ctx.step()`, and `ctx.create_webhook()` are
available only on `WorkflowToolContext` in the workflow body. Ordinary tools, channel handlers,
and schedule handlers do not receive them; `step` and `create_webhook` called outside a workflow
function fail with eve's messages (`A step can only be called inside a workflow function`,
`` `createWebhook()` can only be called inside a workflow function ``).

Workflow executors require `#[adam::workflow_tool]`. `#[adam::tool(background)]` is a compile
error — background tools must use `#[adam::workflow_tool(background)]`. To start a session from a
channel or schedule, use the [channel operations](../channels/custom.md#channel-operations-and-session-handles)
or [schedule handler](../schedules.md) APIs instead.

### Send from a durable step

A workflow body can read `ctx.channel()` as a snapshot of the original calling channel.
Sending directly from the body is unavailable because body replay must not repeat the effect.
Use `ctx.step_with_context(name, input, body)` for a channel send. Its callback receives the
step input and a narrow context with the original session, call ID, tool name, cancellation,
channel projection, and `to` capability. It does not expose workflow control, sandbox access,
or credential lookup. The existing JSON-only `ctx.step` API is unchanged.

The step's `to(channel, target)?.send(message, options)` runs the real channel receiver in a
fresh scope. Supply an explicit session-scoped idempotency key to protect retries after an
uncertain result. A completed step returns its journaled output without invoking the receiver
again. The recipient's own session survives completion or cancellation of the sending tool;
that cancellation is not a rollback of an accepted destination effect.

Root-only send eligibility comes from the original native call context, not channel metadata or
an absent parent field. Both blocking and background calls preserve that context. Historical
workflow inputs without this captured context keep their existing operations, but cannot gain
a root sender by default. Delegated calls must return work to their root caller instead.

### Add a runtime-generated workflow tool

Export the provided `workflow` factory from `crates/adam-tools/src/tools/workflow.rs` when the
model should supply the program at runtime. As in eve, the model submits a JavaScript program
body; adam runs it in an embedded QuickJS runtime (`crates/adam-workflow-program`, via
`rquickjs`), so no JavaScript lives in the adam source tree.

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
[tool execution comparison](./overview.md#background-execution).

### How suspension works

Suspension happens when a workflow must wait for an unresolved durable operation, such as
`ctx.ask()`, an awaited webhook request, or `ctx.sleep()`. The runtime persists the wait and
releases the workflow's compute. When the answer, request, or timer arrives, the runtime replays
the workflow, reuses recorded step results, and continues past the wait. Put side effects in
`ctx.step` so replay does not repeat completed effects.

## Ask a human: `ctx.ask`

```rust
let answer = ctx.ask(request).await?; // ToolInputResponse { responder, option_id, text }
```

`ctx.ask` publishes an `input.requested` event on the session — rendered the way channels render
`ask_question` and tool approvals — and returns an awaitable answer. Awaiting it suspends the run
until a response arrives.

`answer.responder` identifies the accepted answerer with public `authenticator`, `principalId`,
`principalType`, and optional `issuer` fields. It excludes channel attributes and credentials.
It is separate from the workflow's requester: answering does not change
`ctx.session().auth.current` or the initiator. Older answer-only routes may return no responder.
Remote attribution requires an authenticated forwarder explicitly authorized by the receiving
channel; a task-input capability alone grants answer delivery, not identity assertion. See
[workflow answer forwarding](../guides/auth-and-route-protection.md#workflow-answer-forwarding).

- The request belongs to the run, not the turn. It stays answerable until it is answered or the
  run ends. In a background tool that means long after the turn that started it.
- A request is answered once. Ask again for the next answer.
- Ending the run, by returning, erroring, or cancellation, withdraws its pending requests.
- Several requests may be outstanding at once.
- A response never steers. A new human message while a request is pending follows the session's
  normal turn policy.

Compare the [`approval`](../tools/human-in-the-loop.md) policy, which gates the call before `execute`
runs and can only show the model's input. Both compose: `approval` before the run, `ctx.ask`
inside it.

## Durable steps: `ctx.step`

A step is adam's form of eve's `"use step"` function. Wrap each side effect in one, usually in a
helper the tool body calls:

```rust title="src/support/deploy_api.rs"
use std::sync::Arc;

use adam::{JsonValue, ToolError, WorkflowToolContext};

/// Starts a deploy in the external system. The body runs at least once; its result is
/// journaled, so a replayed workflow reuses it instead of starting a second deploy.
pub async fn start_deploy(
    ctx: &dyn WorkflowToolContext,
    service: &str,
    callback_url: &str,
) -> Result<String, ToolError> {
    let result = ctx
        .step(
            "startDeploy",
            serde_json::json!({ "service": service, "callbackUrl": callback_url }),
            Arc::new(|input: JsonValue| {
                Box::pin(async move {
                    // Call your deploy API here, passing `input["callbackUrl"]` so it can
                    // report back. Return JSON; it is what a replay sees.
                    let service = input["service"].as_str().unwrap_or_default();
                    Ok(serde_json::json!({ "deployId": format!("dep_{service}") }))
                })
            }),
        )
        .await?;
    Ok(result["deployId"].as_str().unwrap_or_default().to_string())
}
```

The `name` identifies the step in the journal. A step can run more than once if the process
stops before its result is recorded, so pass an idempotency key to the upstream service when a
duplicate would matter.

### Credentials in a durable step

Pass the original `Arc<dyn WorkflowToolContext>` into `ctx.step` when the step needs
`ctx.get_token` or `ctx.require_auth`. Calling either method directly from the replayed
workflow body returns an error. The step keeps the original verified requester; an ambient
caller or a context captured from another workflow cannot replace it. The JSON input and
output of `ctx.step` remain unchanged.

A sign-in suspends the step while the body reports the challenge and waits for its callback.
The provider exchange is reserved durably before dispatch. After completion, the body waits
for the owner's acknowledgement before another step can expose the credential. The provider
must retain its refresh grant so that the new step can look up the token; the runtime never
journals a bearer or carries its token cache between steps. A provider that still requires
sign-in after an acknowledged completion fails instead of repeating that exchange.

Use one credential operation per step, then perform the protected work after `get_token`
succeeds. Authored work before a credential lookup can run again when authorization resumes;
use an idempotency key for effects that must tolerate retries. An exchange or acknowledgement
whose result cannot be verified refuses further credential work in that invocation. Retained
step outputs without native completion proof also fail safely.

Keep `ctx.ask`, `ctx.agent`, `ctx.sleep` and `ctx.create_webhook` in the workflow body. They
cannot create workflow control operations inside a step. Nested `ctx.step` calls compose
within their actual enclosing native step and share its authorization boundary.

## Delegate work: `ctx.agent`

Workflow tools can call a subagent and wait for its result:

```rust
let review = ctx
    .agent(
        "reviewer",
        adam::AgentInput {
            message: format!("Review this deployment plan for security risks:\n\n{}", input.plan).into(),
            agent_id: None,
            output_schema: Some(review_output_schema()),
        },
    )
    .await?;
```

(Module `review_plan` in `docs/snippets/src/tools/workflows.rs`.)

The first argument is an available agent target. On the root agent, `"agent"` starts or continues
a copy of the root agent. A declared subagent uses its path-derived name and remains callable when
hidden with `tool: false` or `adam::disable_tool!()`. Delegated root copies and declared subagent
contexts do not expose the built-in root-copy target. The invocation name `agent` is reserved, so
a declared subagent cannot shadow it. adam assigns each call a replay-stable invocation identity,
including repeated and parallel calls to the same target. Pass `agent_id` to continue an existing
child. An `output_schema` requires structured output and determines the returned JSON shape.

To choose a model for a new local child, use `ctx.agent_with_options`:

```rust
let result = ctx.agent_with_options(
    "agent",
    adam::AgentInput {
        agent_id: None,
        message: "Review this plan.".into(),
        output_schema: None,
    },
    adam::AgentSessionOptions { model: Some("openai/gpt-5.5".into()) },
).await?;
```

The child keeps its target's instructions, tools, sandbox, limits, output schema,
and compaction configuration. Its model stays selected across later turns and
durable replay. Continue it with `agent_id` through `ctx.agent`; selecting a new
model on an existing ID is rejected. Remote agents reject model overrides because
the receiving deployment owns their model configuration. For an unlisted model,
use `AgentSessionModelSelection::Config(AgentSessionModelConfig { model,
model_context_window_tokens, model_options, reasoning })` and supply a positive
context window. The options currently support provider options and reasoning; unsupported model-option keys fail validation. No model parameter is added to model-facing agent tools.

### Route to a hidden subagent

Set `tool: false` on each specialist subagent so the parent model sees only a routing tool, and
route with `adam::agent_router()` (the adam port of eve's `agentRouter()`,
`crates/adam-tools/src/tools/agent_router.rs`) or your own workflow tool that evaluates and calls
`ctx.agent()`. The specialists remain available through `ctx.agents()` and callable through
`ctx.agent()`. See [Reference: Rust API](../reference/rust-api.md) and [Evaluate](../guides/evaluate.md)
for the evaluation model a router uses.

## Report progress: streaming bodies

eve's `defineWorkflowTool` executor can be an async generator that yields progress snapshots
before its final value. adam's form is `#[adam::workflow_tool(streaming)]`: the body returns an
`impl Stream<Item = Result<JsonValue, E>>` (built with `async-stream`'s `stream!` or any other
stream), with the same snapshot semantics as a
[streaming `#[adam::tool]`](./overview.md#stream-preliminary-tool-results): earlier items are
`action.partial` events and the final item is the tool's output. Durable waits
such as `ctx.ask` work inside the stream the same way. See
`e2e/fixtures/agent-workflow-tools/agent/tools/confirm_deploy.rs` for a worked example that
yields `"awaiting approval"`, asks, then yields the outcome.

## Cancel and clean up

`ctx.abort()` (from the `ToolContext` supertrait) returns the run's `CancelToken`, the
equivalent of eve's `abortSignal`. It fires when the run is cancelled: explicit turn cancellation
for a waiting tool, `task_cancel` or the session ending for a background one. Check
`is_cancelled()` or await `cancelled()` in long-running work, and clean up when the awaited
operation errors or is cancelled:

```rust
let job_id = submit_render(&project_id).await?;
let result = wait_for_render(&job_id).await;
if result.is_err() || ctx.abort().is_cancelled() {
    abort_render(&job_id).await?;
}
result
```

After the token fires, the run waits some grace period for the body to finish unwinding, then
ends as cancelled whether or not it did. A body parked on a webhook or a durable sleep does not
observe the token directly; it is abandoned when the grace period ends. Steps that observed the
token are how you clean up first.

## Workflow tool examples

### Wait for an external system to call back

```rust title="agent/tools/deploy_and_wait.rs"
use adam::prelude::*;
use adam::{WebhookOptions, WebhookResponse};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub deploy_id: String,
    pub status: adam::JsonValue,
}

/// Deploy a service and wait for the deploy system to report the result.
#[adam::workflow_tool]
pub async fn deploy_and_wait(input: Input, ctx: &dyn WorkflowToolContext) -> Result<Output, anyhow::Error> {
    let done = ctx.create_webhook(WebhookOptions {
        respond_with: Some(WebhookResponse::new(202, "accepted")),
    })?;
    // `None` once the minted token is registered for this run.
    done.get_conflict().await?;

    let deploy_id = crate::support::deploy_api::start_deploy(ctx, &input.service, done.url()).await?;

    let request = done.next().await?;
    done.dispose();
    Ok(Output { deploy_id, status: request.json()? })
}
```

(Module `deploy_and_wait` in `docs/snippets/src/tools/workflows.rs`; the fixture
`e2e/fixtures/agent-workflow-tools/agent/tools/webhook_deploy.rs` runs this shape end to end.)

`create_webhook` mints a token and a URL under `/.well-known/workflow/v1/webhook/<token>` on
the agent's own origin. The external system posts to it when it is done; nothing runs in
between. Each inbound request resumes the body through `done.next()` with a `WebhookRequest`
(`method`, `url`, `headers`, and the body as UTF-8 text, read with `text()` or `json()`), in
delivery order. Call `dispose()` to release the token once you have what you need.

The public route answers each request with `respond_with` when you set one, or `202 Accepted`
with no body otherwise. A request with no token gets `400`; an unknown or already-released
token gets `404` with `{"error":"Webhook not pending.","ok":false}`. Only webhooks are reachable
this way — hooks the runtime creates for `ctx.ask` and other internal waits cannot be resumed
through the public route.

Differences from eve: webhook tokens are always minted (there is no deterministic-token
`createHook` + `resumeHook` pair on `WorkflowToolContext`), `respondWith: "manual"` (a response
written from inside the workflow) is not supported, and request bodies are decoded as UTF-8
text.

### Ask now, act when answered

```rust title="agent/tools/refund_order.rs"
/// Request approval to refund an order, then issue the refund once approved.
#[adam::workflow_tool(background)]
pub async fn refund_order(input: Input, ctx: &dyn WorkflowToolContext) -> Result<Output, anyhow::Error> {
    let decision = ctx.ask(refund_request(&input)).await?;
    if decision.option_id.as_deref() != Some("approve") {
        return Ok(Output { refunded: false, receipt: None });
    }
    let receipt = issue_refund(ctx, &input.order_id, input.amount).await?; // a `ctx.step` helper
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

The workflow id derives from the tool's identity (a stable `workflow//adam//...` id, not
versioned). Runs in flight finish on the deployment that started
them; a run that resumes on a deployment without its tool fails with an error naming the missing
workflow.

## What to read next

- [Tools](./overview.md): the `#[adam::tool]`/`#[adam::workflow_tool]` split and background execution.
- [Human-in-the-loop](./human-in-the-loop.md): approvals vs. `ctx.ask`.
- [Execution model and durability](../concepts/execution-model-and-durability.md): the `adam-workflow` engine this page builds on.
- [Subagents](../subagents/index.md): the delegation model `ctx.agent`/`ctx.agents` exposes.
