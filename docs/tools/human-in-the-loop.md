---
title: "Human-in-the-Loop"
description: "Pause a run for a person — gate a tool on approval or have the agent ask a question — and resume durably when they answer."
---

Human-in-the-loop (HITL) is any point where the agent durably pauses and waits for a person. Two
things trigger it, and both ride the same pause-and-resume protocol:

- **Approvals** — a tool policy allows, denies, or pauses a call for a person to review. The agent
  decides to call the tool; the policy decides whether it runs automatically or needs a human
  decision.
- **Questions** — the agent itself asks the user a clarifying question or a choice mid-turn, and
  parks until they answer.

Either way the run parks at `session.waiting`, durably, for as long as it takes — seconds or days
— and picks back up exactly where it left off once the answer arrives. Channels render the
request for you.

## Approvals

Approval is a property of a [tool](./overview.md) that gates it before it runs. The policy can decide
automatically or pause for a person. Set `approval` with a string literal or the helpers from
`adam::approval` (`crates/adam-definitions/src/approval.rs`, `crates/adam/src/approval.rs`):

```rust title="agent/tools/refund_charge.rs"
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub tenant_id: String,
    pub charge_id: String,
    pub amount: f64,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub refunded: bool,
}

/// Refund a charge.
#[adam::tool(approval = "auto")] // or "always" / "once" / "never" / a path to an `Approval`
pub async fn refund_charge(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output { refunded: true })
}
```

| Helper | Behavior |
| --- | --- |
| `adam::approval::never()` | Never require approval (the default when omitted). |
| `adam::approval::once()` | Require approval only the first time the tool runs in a session; auto-allow after. |
| `adam::approval::always()` | Require approval before every call. |
| `adam::approval::auto(options)` | Ask an evaluation model whether to run the exact call or require user approval. |

By default, an omitted `approval` behaves like `never()`, so tool calls may execute without human
approval. Require human approval or other safeguards for sensitive, irreversible, regulated,
financial, healthcare, employment, housing, legal, safety-impacting, user-impacting, or external
side-effecting actions.

`auto()` uses an evaluation model to classify each call as clear or caution
(`AutoApprovalOptions { model, instructions, clear, caution }`). Unlike eve, whose `auto()`
defaults to a fixed classifier model (`typesafe-ai/jev`) served through the AI Gateway, adam's
`auto()` defaults to the session's own effective model when `model` is `None` — there is no
gateway-hosted classifier default, since adam has no AI Gateway dependency:

```rust
adam::approval::auto(adam::model::AutoApprovalOptions {
    model: None,
    instructions: Some("Review whether this refund needs finance approval.".to_string()),
    clear: Some("The refund can proceed automatically.".to_string()),
    caution: Some("A person must review the refund.".to_string()),
})
```

(Compiled version: `docs/snippets/src/tools/overview.rs`, function `auto_policy`.)

The evaluation model reviews the tool name and input for dangerous effects. A caution, failed
review, or incomplete input requires user approval. The tool input is sent to the evaluation
model's provider.

A reusable approval grant applies only after every matching request that is already pending has
been resolved. If several calls to a `once()`-gated tool have each produced an approval prompt,
approving one does not authorize the others; each visible prompt remains an independent decision.
After those pending requests are resolved, later calls in the session are allowed automatically.

### Input-dependent policies

When the decision depends on the input, pass your own `ApprovalPolicy` instead of a helper. It
receives an `ApprovalContext { session, abort, approved_tools, call_id, tool_input, tool_name }`
and returns an `ApprovalStatus` (`NotApplicable`, `Approved { reason }`, `Denied { reason }`, or
`UserApproval`) asynchronously. Use `abort` for asynchronous policy work so cancellation stops it
with the turn. Read the session's current caller to guard by the caller of the current turn, and
its initiator to guard by the caller that created the session. This policy denies cross-tenant
calls, then requires approval only when an amount crosses a threshold:

```rust
use std::sync::Arc;
use adam::approval::{Approval, ApprovalContext, ApprovalStatus};

fn tenant_gated_refund_policy() -> Approval {
    Approval::Policy(Arc::new(|ctx: ApprovalContext| {
        Box::pin(async move {
            let input: Option<RefundInputShape> = ctx
                .tool_input
                .as_ref()
                .and_then(|v| serde_json::from_value(v.clone()).ok());
            let caller_tenant = ctx.session.current_auth().and_then(|a| {
                a.attributes.as_ref().and_then(|attrs| attrs.get("tenantId").cloned())
            });
            let Some(input) = input else {
                return Ok(ApprovalStatus::UserApproval);
            };
            if caller_tenant.as_deref() != Some(input.tenant_id.as_str()) {
                return Ok(ApprovalStatus::Denied {
                    reason: Some("Caller cannot access this tenant.".to_string()),
                });
            }
            Ok(if input.amount > 1000.0 {
                ApprovalStatus::UserApproval
            } else {
                ApprovalStatus::NotApplicable
            })
        })
    }))
}
```

(Illustrative — `ctx.session`'s exact accessor names for the current/initiator auth and
attributes are in `adam-context`/`adam-definitions::context`; confirm against
`SessionContext`'s real methods before relying on this shape verbatim.)

`Approval::Policy` and `ApprovalStatus` are exported from `adam::approval` /
`adam_definitions::approval`. Gating a side effect on approval is also how you make non-idempotent
work safe across replays: a charge or email that sits behind `always()` can't fire from a re-run
step without a fresh human decision.

### Authorizing approval responses

You may also define an approval response policy that decides whether the authenticated person who
selects Approve may approve that specific call — `Approval::Configured { request, response }`:

```rust
use std::sync::Arc;
use adam::approval::{Approval, ApprovalResponseContext, ApprovalResponseDecision, always};

fn refund_approval() -> Approval {
    Approval::Configured {
        request: match always() {
            Approval::Policy(policy) => policy,
            _ => unreachable!(),
        },
        response: Some(Arc::new(|ctx: ApprovalResponseContext| {
            Box::pin(async move {
                // The Slack channel authenticates the responder and includes the workspace and
                // user IDs. Larger apps can look up approver membership here instead.
                let approvers = ["slack:T012AB3CD:U045EF6GH", "slack:T012AB3CD:U078JK9LM"];
                let can_approve = approvers.contains(&ctx.responder.principal_id.as_str());
                Ok(if can_approve {
                    ApprovalResponseDecision::Allowed
                } else {
                    ApprovalResponseDecision::Rejected {
                        reason: "This user cannot approve refunds.".to_string(),
                    }
                })
            })
        })),
    }
}
```

The response policy receives an `ApprovalResponseContext`:

- `responder`: the authenticated principal that submitted the response (`SessionAuthContext`,
  including `principal_id`, `principal_type`, `authenticator`, and `attributes`). Your route or
  channel supplies this identity.
- `request`: the stable `ApprovalRequest { call_id, request_id, principal, tool_input, tool_name }`
  for the call being approved. `principal` is the verified caller whose turn requested the call,
  captured when approval parked. It remains unchanged when other people continue the session.
  Anonymous callers and older pending requests without this identity have `None`.
- `response`: the submitted decision (`ApprovalResponse { decision: ApprovalResponseKind::Approve }`).
- `session`: read-only session identity and lineage (`ApprovalResponseSession { id, initiator,
  parent, turn }`).
- `auth`: narrow `get_token`/`require_auth` capabilities bound to the responder
  (`ApprovalResponseAuth`). Use these when authorization depends on a provider identity or
  permission; an interactive provider flow parks durably and then retries the policy.

Accepting another person's answer does not transfer execution identity. Each approved call
retains the original verified requester privately, including its issuer and attributes. Resumed
inline tools and their token lookup use that requester; durable workflow and agent admission
carry the same identity. Request policies are checked again before execution or deferred dispatch,
and a new denial settles the call without running it. Other approved siblings continue normally.
An anonymous or uncaptured requester cannot inherit the approver's credentials. Later session
input still runs as its authenticated caller.

Connection provided-argument and header callbacks can read `ctx.approval()` during an approved
connection tool call. Its `responder.identity` is the full verified winning responder snapshot;
`responder.get_token(provider, options)` looks up that person's credentials separately. The
callback's `session().auth.current` and the connection's primary bearer remain the requester.
Metadata, connection setup, listings, and control requests receive `None`.

Approver token lookup never starts sign-in. A provider that requires authorization returns a
nonretryable `approver_authorization_required` failure; authorize that approver separately before
starting a new call. Token caches remain principal-specific, and ambiguous unnamed providers
still need explicit auth keys. The capability expires with its owning call, including cancellation.
Its private MCP request binding is excluded from wire metadata and cannot be restored by JSON.

Return `ApprovalResponseDecision::Allowed` to accept the approval. Return
`ApprovalResponseDecision::Rejected { reason }` to leave the shared request pending so another
eligible responder can approve it.

`session.initiator` identifies who started the session; `request.principal` identifies who
requested this call. They may differ in a shared conversation. To let only the requester
approve, compare the authenticated identity fields rather than only a user ID:

```rust
use std::sync::Arc;
use adam::approval::{Approval, ApprovalResponseContext, ApprovalResponseDecision, always};

pub fn requester_only_approval() -> Approval {
    Approval::Configured {
        request: always().request_policy().clone(),
        response: Some(Arc::new(|ctx: ApprovalResponseContext| {
            Box::pin(async move {
                let allowed = ctx.request.principal.as_ref().is_some_and(|principal| {
                    principal.authenticator == ctx.responder.authenticator
                        && principal.issuer == ctx.responder.issuer
                        && principal.principal_type == ctx.responder.principal_type
                        && principal.principal_id == ctx.responder.principal_id
                });
                Ok(if allowed {
                    ApprovalResponseDecision::Allowed
                } else {
                    ApprovalResponseDecision::Rejected {
                        reason: "Only the original requester can approve this call.".into(),
                    }
                })
            })
        })),
    }
}
```

Compiled version: `docs/snippets/src/tools/overview.rs`, `requester_only_approval`.

### Skipping approval for schedule-dispatched turns

Match the caller's `authenticator`/`principal_id`/`principal_type` to skip approval for automated
turns while still prompting when a person calls the same tool — markdown schedules use the app
principal automatically. Skipping approval on scheduled turns means any non-idempotent side effect
will re-fire if a step replays, so pair this pattern with idempotency keys or `once()` where
needed. See [Schedules](../schedules.md) for the app principal's exact shape.

## Questions

The built-in `ask_question` tool (`crates/adam-tools/src/tools/ask_question.rs`) lets the model
pause and ask the user, rather than guessing. It has no authored `execute` — the model calls it
with a strict object: `allow_freeform?`, `options?` (each `{ id, label, description?, style? }`,
style one of `primary`/`danger`/`default`), and the question prompt.

`ask_question` is part of the [default tool set](../concepts/built-in-tools.md), so it is available
without you defining anything. It produces the same `input.requested` pause as an approval, and
resumes the same way.

## How pause and resume works

Approvals and questions share one protocol:

1. The model requests input (an approval, or `ask_question`).
2. adam emits an `input.requested` stream event carrying the pending requests.
3. The turn parks at `session.waiting`, durably, for as long as it takes.
4. The client answers with `inputResponses` (structured, keyed by `requestId`) or a normal
   follow-up message. A follow-up whose text matches an option ID, option label, or numeric option
   index resolves automatically, including approval options such as `approve` and `cancel`.

Each request includes a `kind` discriminator: `tool-approval`, `question`, or `session-limit`.
Clients should use `kind` to choose behavior and presentation; `toolName` and `requestId` identify
the action and request but do not encode its semantics.

The run picks back up exactly where it parked. Because the pause is durable, nothing is held in
memory while it waits — the process can restart and the parked turn survives.

When a background subagent requests input, adam emits the same `input.requested` event on its
parent session. Answering through that parent session routes the response directly to the blocked
child without invoking the parent model.

For approval requests, unrelated follow-up text withdraws unanswered approvals by default.
An explicitly configured `ApprovalWaitMessagePolicy::Join` keeps them pending while the follow-up
runs. In either case, answered siblings retain their decisions, and an original call settles once.

See [Sessions, runs & streaming](../concepts/sessions-runs-and-streaming.md) for the full event and
resume contract that this builds on.

## Answering from a client or channel

Channels turn requests into native UI: the Slack channel renders approvals as buttons and
questions as select menus, and writes the user's choice back as the answer. You get this for free
on every [channel](../channels/overview.md).

From your own program, scan the event stream for pending requests and answer through the same
session with the [Client SDK](../guides/client/overview.md) — there is no adam browser frontend yet
(see [Frontend](../guides/frontend/overview.md)), so today this is a Rust-side integration rather
than a client-side reducer in a UI framework.

## What to read next

- [Tools](./overview.md): define the typed actions an approval gates
- [Built-in tools](../concepts/built-in-tools.md): the default tools, including `ask_question`
- [Sessions, runs & streaming](../concepts/sessions-runs-and-streaming.md): the event and resume contract behind the pause
- [Client SDK](../guides/client/overview.md): render and answer requests from your own program
- [Multi-tenant approvals](../patterns/multi-tenant-approvals.md): resolve per-tenant approval policy for authored and connection tools

## Response settlement in clients

Submitting an answer does not accept an approval, question, or session-limit response.
`ClientInputResponded` remains a submission notification for custom reducers; the default
message reducer waits for `input.resolved` or `approval.settled`. Disable response controls
while the store is `Submitted`, `Streaming`, or `Resuming` instead of removing the pending
prompt. A refused policy attempt returns an idle conversation to `session.waiting` and leaves
the same request answerable; `approval.candidate` carries its refusal reason. An outstanding
sign-in challenge continues to own its park until completion or expiry.

If the originating caller's restored tool catalog definitely lacks the approved tool, adam
withdraws that request and competing answers, closes their sign-in attempts, and records one
unavailable tool failure. The request resolves as `ignored`; this is not a human denial and does
not create approval memory. Other pending calls remain answerable. A missing executor also
produces a terminal tool result instead of silently skipping the approved call.

Temporary resolver or response-policy failures leave the request retryable. A foreign responder's
empty catalog cannot establish that the requester's tool disappeared. Retained turn tools keep
the exact definition offered for their original call; native completion failures retain their
execution boundary and are not converted into ordinary unavailability.

Approved inline calls validate their stored arguments against the selected tool's schema before
running the request-policy recheck or executor. Invalid arguments settle that call with an error
and require a new tool call and approval; valid siblings continue. Validation does not coerce
values or insert defaults. A retained turn tool uses its original per-call schema and closure,
while calls without a retained binding use their current definition.

## Approval-gated workflow tools

Approval also gates authored workflow tools. A pending or denied call does not start its
workflow. Once the original request is approved, its workflow can start while ungated
sibling calls remain runnable. Completed workflow results stay with the approval exchange
so a resumed turn can finish the remaining local calls without replaying the workflow.
