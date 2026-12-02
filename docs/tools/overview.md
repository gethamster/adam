---
title: "Tools"
description: "Define typed actions the agent can call, and gate sensitive ones on human approval."
---

A tool is a typed action the agent can call, such as hitting an API, running a query, or writing
a file. Define a tool when you implement the action in code you control. To give the model tools
published by an external MCP or OpenAPI service, use a [connection](../connections/overview.md)
instead. Authored tools run in your app process with full access to the environment, not in the
[sandbox](../sandbox.md).

## Define a tool

The filename is the tool name the model sees. A file at `agent/tools/get_weather.rs` is exposed as
`get_weather`.

```rust title="agent/tools/get_weather.rs"
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub city: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub city: String,
    pub condition: String,
    pub temperature_f: f64,
}

/// Get the current weather for a city.
#[adam::tool]
pub async fn get_weather(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output { city: input.city, condition: "Sunny".to_string(), temperature_f: 72.0 })
}
```

(Compiled version: `docs/snippets/src/tools/overview.rs`, module `get_weather`.)

A tool definition needs:

- a filename slug under `agent/tools/`, the model-facing name.
- a `///` doc comment on the function: what the tool does, written for the model — this *is* the
  description (adam derives it from the doc comment; there is no separate `description` field).
- an `Input` struct deriving `Deserialize` + `JsonSchema` (`schemars`, not Zod). For no input, use
  an empty struct. `schemars` generates the JSON Schema at compile time.
- an `async fn(input: Input, ctx: &dyn ToolContext) -> Result<Output, E>`: the implementation.

When a tool returns structured data, its `Output` struct (deriving `Serialize` + `JsonSchema`) is
the output schema automatically — there is no separate opt-in the way eve's optional
`outputSchema` is; adam always derives one from the return type.

### Hide a tool from delegated agents

Set `available_in_subagents = false` when a tool should be callable only in a top-level root
session:

```rust title="agent/tools/coordinator.rs"
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub task: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub ok: bool,
}

/// Coordinate work that only the top-level root agent should start.
#[adam::tool(available_in_subagents = false)]
pub async fn coordinator(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output { ok: !input.task.is_empty() })
}
```

(Compiled version: `docs/snippets/src/tools/overview.rs`, module `coordinator`.)

The option defaults to `true` and works with both `#[adam::tool]` and `#[adam::workflow_tool]`. A
root copy does not receive a tool with this option, and a tool authored inside a declared subagent
is unavailable because that agent runs in a delegated session. This controls tool availability
only; it does not add or remove entries from a workflow's callable-agent registry.

### Label tool activity

Use `label = "<path to a fn(&Input) -> String>"` to describe a call in user-facing activity. The
function receives the validated tool input, so it can select the useful fields without exposing
the full argument object:

```rust title="agent/tools/deploy.rs"
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub project: String,
    pub environment: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub ok: bool,
}

fn label(input: &Input) -> String {
    format!("Deploy {} to {}", input.project, input.environment)
}

/// Deploy a project to an environment.
#[adam::tool(label = "label")]
pub async fn deploy(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output { ok: true })
}
```

(Compiled version: `docs/snippets/src/tools/overview.rs`, module `deploy`.)

The label is presentation only. It does not replace the path-derived tool name, enter model input,
or change execution. adam records the bounded label on the corresponding public action event so
activity renderers and other authorized stream consumers can use it without interpreting raw tool
data. If the function panics or returns an empty label, activity falls back to the tool name.

Also accepts a literal template string form, `label = "Verb {field}"` (see the shared macro
reference in [Reference: Rust API](../reference/rust-api.md)) — check
`crates/adam-macros/src/tool.rs` for which forms are currently accepted, since this is one of the
newer macro options.

Provided framework tools define labels for `bash`, `glob`, `grep`, `load_skill`, `read_file`,
`web_fetch`, `web_search`, and `write_file`.

### Stream preliminary tool results

`#[adam::tool(streaming)]` lets `execute` return a `Stream` instead of a single future: each item
replaces the previous snapshot, and the final item is the normal tool result the model receives.
adam publishes every earlier item as an `action.partial` stream event, visible to channels, hooks,
and clients but never entering model history or `toModelOutput` — only the final item does. Treat
snapshots as last-write-wins by tool call id, not append-only progress. The durable runtime can
retry a step and replay overlapping snapshots.

`label` supports the same start/delta/complete projection eve does — check
`crates/adam-macros/src/tool.rs`'s label handling for the exact current shape of a multi-phase
label (this is one of the areas still settling; confirm before relying on a `delta`/`complete`
split beyond the single `label = "<fn>"` form documented above).

### Background execution

Background execution controls how a workflow tool delivers its result to the parent agent. Pass a
bare `background` flag to `#[adam::workflow_tool(background)]`; an ordinary `#[adam::tool]` always
finishes inside the initiating step, and `#[adam::tool(background)]` is a compile error — background
tools must use `#[adam::workflow_tool]`.

| Definition | Durable waits inside `execute` | Result delivered to the model |
| --- | --- | --- |
| `#[adam::tool]` | No; the executor runs inside the initiating step. | Executor output after it finishes. |
| `#[adam::workflow_tool]` | Yes; the tool call waits while the workflow can suspend. | Workflow output after it finishes. |
| `#[adam::workflow_tool(background)]` | Yes; the workflow body can outlive the initiating step. | Task receipt before the body finishes; one combined report after all tasks in its cohort are terminal. |

A background workflow tool's result is the receipt `{ status: "working", taskId }`; its eventual
output belongs to the task. Use this mode when the conversation should continue while the body
waits for a person, webhook, or timer. Background tools are a normal execution mode and need no
root-agent flag. Built-in, declared local, and remote subagents use this task lifecycle
automatically. See [Workflows as tools](./workflows.md) for `ctx.agent`/`ctx.ask` and the full
authoring rules.

### The `ctx` parameter

`execute` gets a `ctx: &dyn ToolContext` (or `Arc<dyn WorkflowToolContext>` for workflow tools)
carrying the runtime accessors (`crates/adam-context/src/lib.rs`, `crates/adam-definitions/src/
context.rs`):

- session metadata, turn, auth, parent lineage.
- the id of the current tool call, carried by the call's [stream events](../concepts/sessions-runs-and-streaming.md) and approval context.
- the final runtime name the model called, including any namespace qualification.
- a cancellation signal that fires when the active turn is cancelled — sandbox sessions from the
  sandbox accessor are already bound to it.
- a live [sandbox](../sandbox.md) handle.
- a packaged [skill](../skills.md)'s metadata and files, by id.

Running in the app process is what lets a tool import shared code, read the environment, and take
part in adam's durable pause/resume model.

adam never runs authored tools during discovery. The model sees descriptors first, and only what
it actually calls gets executed. Completed steps never re-run; adam replays the recorded result. A
step interrupted mid-execution re-runs, so make non-idempotent side effects like charges or emails
idempotent, or gate them with approval.

## When a tool throws

If an authored tool's `execute` returns `Err`, adam records a failed `action.result` and gives the
error to the model as a tool error. The model can respond, choose another action, or call the tool
again. adam does not automatically call the tool again based on the error type, an upstream HTTP
status, or any "retryable" marker.

Authored tools have no public terminal-error class or retry policy for returned errors. Handle
retry policy inside the tool when the operation is safe to retry, and return an actionable error
when it is not. Do not rely on that distinction to protect a write: an interruption before the
durable step completes can re-run the step and execute the tool again even if the first request
reached the upstream service.

Protect non-idempotent operations with the strongest mechanism the service supports:

1. Pass a stable idempotency key to the upstream API.
2. Otherwise, record a unique application operation before writing and check it on every attempt.
3. Use human approval when a person must authorize each execution, not as a substitute for
   deduplication after an ambiguous network result.

See [Execution model and durability](../concepts/execution-model-and-durability.md#resuming-after-a-crash)
for step replay semantics. For one-way provider notifications, see
[Durable cross-channel notifications](../patterns/durable-cross-channel-notifications.md).

## Hand work to another channel

Native inline tools can read `ctx.channel()` for the calling channel's kind, continuation token,
and projected metadata. The projection is descriptive data; editing a copy does not change
channel state or grant caller, approval, or credential authority.

`ctx.to(channel, target)?.send(message, options).await` invokes a declared channel's `receive`
hook and returns the recipient's session ID. Pass the channel module's actual export. The
receiver chooses its own state and native session admission. Send auth is explicit; the recipient
does not inherit the sender's approval capability, credentials, schedule context, or lineage.

The destination session continues independently after the tool returns. Send with a stable,
explicit key such as `format!("{}:{}:handoff", ctx.session().id, ctx.call_id())` when a retried
operation should converge. A call ID alone is unique only inside its session. An uncertain
acknowledgement does not prove the destination did not accept the message.

This capability is unavailable in delegated sessions, including local subagents, root copies,
and remote agent calls. Return the result to the root caller and let a root tool send it.
Workflow tools send from `step_with_context`, described in [Workflow tools](./workflows.md).

## When the model sends invalid input

Before a call reaches `execute`, adam checks it the way the AI SDK's tool-call parsing does for
eve, in this order:

1. **Unknown tool.** The name is not in the step's tool set.
2. **Unparsable input.** The argument text is not JSON.
3. **Schema violation.** The parsed input fails the tool's input JSON Schema (the one `schemars`
   derives from `Input`): a missing required field, a wrong type, a failed `pattern` or
   `minLength`, and so on. adam validates with the `jsonschema` crate, since adam tools carry JSON
   Schema rather than zod.
4. **Not an object.** The input is valid JSON but not an object. `null` and an empty string are
   treated as `{}`.

A call that fails any check is marked invalid. It never runs, and it produces no
`action.requested` or `action.result` event. Instead the model receives a tool error on its next
step and can correct the call. The error text matches what eve's model sees:

```text
AI_NoSuchToolError: Model tried to call unavailable tool 'search_docs'. Available tools: get_weather, deploy.

AI_InvalidToolInputError: Invalid input for tool get_weather: AI_JSONParseError: JSON parsing failed: Text: {"city": oops}.
Error message: SyntaxError: Unexpected token 'o', "{"city": oops}" is not valid JSON

AI_InvalidToolInputError: Invalid input for tool get_weather: AI_TypeValidationError: Type validation failed: Value: {}.
Error message: [
  {
    "path": [],
    "message": "\"city\" is a required property"
  }
]

Failed to parse tool-call arguments for "get_weather" (call_1): Expected a JSON-serializable object.
```

JSON parse errors reproduce V8's `JSON.parse` wording, including positions. Schema-violation
issues use the same `[{ path, message }]` layout as zod's issue list, but each `message` is
`jsonschema`'s wording, so it will not match zod's text exactly. The assistant message replayed
to the model keeps the parsed input (or `{}` for a non-object value), and keeps the raw text when
the input could not be parsed. An empty schema, or one that does not compile, never rejects a
call.

To tighten what the model may send, constrain `Input` through `schemars` attributes. The model
sees those constraints in the advertised schema, and adam enforces them before `execute` runs:

```rust title="agent/tools/search_docs.rs"
#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// The search query; must contain a non-space character.
    #[schemars(length(min = 1), regex(pattern = r"\S"))]
    pub query: String,
}
```

`pattern: "\\S"` is the JSON Schema counterpart of a zod `.trim().min(1)` check: it rejects an
empty or whitespace-only query.

## Gate a tool on human approval

A tool can require a person to sign off before it runs. Set `approval` with the string literals
(`"always"`, `"never"`, `"once"`, `"auto"`) or the helpers from `adam::approval`:

```rust title="agent/tools/refund_charge.rs"
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub charge_id: String,
    pub amount: f64,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub refunded: bool,
}

/// Refund a charge.
#[adam::tool(approval = "always")] // or "once" / "never" / "auto" / a path to an `Approval`
pub async fn refund_charge(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output { refunded: true })
}
```

(Compiled version: `docs/snippets/src/tools/overview.rs`, module `refund_charge`.)

Approval is one half of adam's [human-in-the-loop](./human-in-the-loop.md) model — that page covers
the `auto`/`always`/`once`/`never` helpers, input-dependent policies, and how a gated call pauses
and resumes durably.

## Shape what the model sees with `to_model_output`

By default the model sees the full `execute` return, serialized to JSON. When a tool returns rich
data a channel needs for rendering but the model only needs the gist, project it down with
`to_model_output = "<path to a fn(&Output) -> ToolModelOutput>"`:

```rust
fn to_model_output(output: &Output) -> adam::ToolModelOutput {
    adam::ToolModelOutput::text(format!("Report for {}: score {}.", output.domain, output.score))
}
```

`to_model_output` receives the final, typed `execute` return and only affects the model. Channel
event handlers and hooks still get the full output on `action.result`, so a channel can render
rich platform output (Slack Block Kit, say) the model never sees.

Tool outputs must be JSON-serializable through `serde`. `schemars`/`serde` reject or normalize the
Rust equivalents of eve's non-JSON-serializable JS pitfalls (`Date`, `Map`, `Set`, `NaN`, cyclic
references) at the type level rather than at runtime — pick `Output` field types that already
serialize the way you want.

### Send images to the model with content parts

A tool that produces an image — a screenshot, a rendered chart — can hand the pixels to a
vision-capable model by returning a content output from `to_model_output`. Check
`adam_definitions`/`adam::ToolModelOutput` (or the equivalent type in `crates/adam-tools/` if it
lives there instead) for the exact builder API before relying on the shape below — this is
illustrative, mirroring eve's `toolOutput`/`toolOutputPart` builders conceptually:

```rust
fn to_model_output(output: &ScreenshotOutput) -> adam::ToolModelOutput {
    adam::ToolModelOutput::content(vec![
        adam::ToolModelOutputPart::text(format!("Screenshot of {}:", output.path)),
        adam::ToolModelOutputPart::file(output.screenshot_base64.clone(), "image/png"),
    ])
}
```

File payloads must be base64 strings. Keep payloads small: a content-part image is persisted in
session history and re-sent on every subsequent model call. Sending image parts to a model without
vision support fails with that provider's error, the same as image parts in user messages.

When older turns are compacted, file payloads are dropped from the summary and replaced with a
text stub naming the file and media type — the model cannot re-see a compacted image. Content
parts are for "look at this now"; if the agent may need an artifact again later, write it to the
[sandbox](../sandbox.md) and return its path.

Do not return secrets, credentials, unnecessary personal data, or unbounded sensitive content from
tools. Filter, minimize, and redact tool outputs before returning them.

## What to read next

- [Human-in-the-loop](./human-in-the-loop.md): gate a tool on approval, or have the agent ask a question
- [Skills](../skills.md): on-demand procedures the model loads when relevant
- [Built-in tools](../concepts/built-in-tools.md): the default and opt-in framework tools and how to override or disable them
- [Dynamic capabilities](../guides/dynamic-capabilities.md): tools whose set is resolved per session with `dynamic!`
- [Authentication](../guides/auth-and-route-protection.md): authenticate a tool to an external service
