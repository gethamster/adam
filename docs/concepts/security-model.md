---
title: "Security Model"
description: "adam's trust boundaries, where secrets live, how credentials reach hosts, and what fails closed by default."
---

Your adam agent runs across two contexts, with a trust boundary between them and every secret kept
on the trusted side. Use this mental model when deciding what an agent (and the model driving it)
is allowed to reach.

## Trust boundaries

| | App process | Sandbox |
| --- | --- | --- |
| Environment / secrets | Yes | No |
| Your Rust code | Yes | No |
| Network | Unrestricted | Controlled by policy |
| Filesystem | App's own | Isolated `/workspace` |

The app process is the trusted side. Your tool implementations, model calls, connections, state,
and durable execution all run here, with the process environment fully available.

The sandbox is the isolated side. The model runs shell commands and accesses files there through
the default `bash`, `read_file`, and `write_file` tools and any opt-in sandbox tools such as
`glob` and `grep`. It gets its own `/workspace` filesystem, but no process environment, no
secrets, and no path back into the app process (see the sandbox backend chain — docker →
microvm → shell — in [Sandbox](../sandbox.md)). Only shell commands execute in the sandbox. Even the
built-in `bash`/`read_file`/`write_file` tools live in the app process and *proxy* into the
sandbox. The model sees tool definitions and results, never your secrets.

A concrete trace makes the boundary clear. When the model calls a custom `charge_card` tool, its
`execute` runs in the app process, reads an environment variable, calls Stripe, and returns
`{ ok: true }`. The model sees only `{ ok: true }`: the key never leaves the app process, and
nothing about the call touches the sandbox. The built-in `write_file` is the mirror image,
running in the app process and proxying the write into the sandbox `/workspace`. Either way the
model drives the work through tool calls and their results, never by holding a credential or
reaching the process directly.

See [Agent loop and sandbox](./execution-model-and-durability.md#agent-loop-and-sandbox) for how
adam connects these contexts while keeping their state and lifetimes separate.

## Data flow at a glance

```mermaid
flowchart LR
  User["User or channel provider"] --> Channel["Channel route and route auth"]
  Channel --> Runtime["adam app process and durable session"]
  Runtime --> Model["Configured model provider or gateway"]
  Runtime --> Tools["Authored tools and connections"]
  Tools --> Services["Customer-selected external services"]
  Runtime --> Sandbox["Per-session sandbox"]
  Sandbox --> Egress["Allowed sandbox network egress"]
  Runtime --> Telemetry["Configured telemetry or eval provider"]
```

adam sends data where your agent configuration and runtime choices send it:

- Inbound channel data flows through the channel provider you configure, then into the adam app
  process.
- Model inputs and outputs flow to the model or routing path selected in `agent.rs`, such as a
  direct provider model id, `adam::models::gateway(..)`, or a provider-authored model instance.
- Tool and connection calls flow to the external services, MCP servers, OpenAPI endpoints, and
  channels you configure.
- Sandbox commands can reach network destinations allowed by the sandbox network policy
  (`adam-sandbox-egress`).
- Telemetry flows to destinations configured under `agent/instrumentation/`. adam also records
  local traces under `.adam/traces/` (`adam-tracing`'s local store) — there is no hosted trace
  viewer to export to by default, since adam has no Vercel dependency; wire an OTLP/Datadog/
  Braintrust exporter explicitly if you want one. Eval data flows to the reporters configured in
  eval settings.

adam stores durable session and workflow state needed to resume conversations, stream events,
replay completed steps, and show run observability. You are responsible for deciding whether the
selected channels, model providers, connected services, sandbox egress destinations, telemetry
exporters, retention settings, and deletion controls are appropriate for your data and use case.

## Credential brokering

Credential brokering gives the model *authenticated* network access from inside the sandbox, like
a `git clone` of a private repo or an authenticated `curl`, when there's no [tool](../tools/overview.md)
or [connection](../connections/overview.md) to route it through. `adam-sandbox-egress` is the
TLS-terminating proxy that injects auth headers at the sandbox's network firewall for matching
domains, on every sandbox backend (not just one platform-specific one). The secret stays in the
app process; the sandbox process only ever sees the response. See [Sandbox](../sandbox.md) for the
adam policy API.

## Connection credentials

[Connection](../connections/overview.md) tokens (MCP and OpenAPI) come from either a `get_token`
implementation or an interactive OAuth flow through `adam-oauth`, and adam injects the resolved
token into every outbound request. The token is cached per step and never serialized to durable
state.

## Channel verification

A [channel](../channels/overview.md) is your agent's front door, so authenticating inbound traffic is
its job. The built-in platform channels follow two rules, and so must any channel you write
yourself:

- **Verify signatures in constant time.** Platform channels (Slack, GitHub, Telegram, Twilio)
  verify the platform's HMAC signature over the raw request body with a constant-time comparison,
  so timing the response can't reveal a forged signature. Use a constant-time compare for any
  secret you check, never `==` on a signature.
- **Don't trust body-supplied identity.** Derive the caller from a *verified* signature or token,
  never from a `principalId` (or similar) the request body claims. A body field is
  attacker-controlled; treating it as identity is cross-user impersonation.

A custom channel that accepts dashboard-style webhooks should follow the same shape: authenticate
the raw body with an HMAC, compare signatures in constant time, and trust any body-supplied
principal only after the signature verifies.

## Authored markdown is data

[Skill](../skills.md) and [schedule](../schedules.md) files are markdown with YAML frontmatter, and adam
treats that frontmatter strictly as data. There is no code-capable frontmatter engine to disable
in the first place — adam parses frontmatter as plain YAML with `serde_yaml`, and has no analogue
of eve's `---js`/`---javascript` fenced-code frontmatter mode, since adam carries zero embedded
scripting engine by design. Frontmatter has to parse to a plain YAML object.

## Auth fails closed

Routes reject unauthenticated traffic by default. If no `AuthFn` in the walk accepts the request,
it gets a `401`, and admitting anonymous callers takes an explicit `none()`. The scaffold's
`placeholder_auth()` keeps a half-configured app closed in production until you replace it. See
[Auth & route protection](../guides/auth-and-route-protection.md) for the full walk and verifiers.

## Pre-production checklist

Before exposing an agent to real traffic:

- [ ] Replace `placeholder_auth()` in `agent/channels/eve.rs` with a real `AuthFn` (`oidc()`,
      basic auth, JWT verification, or your own). Verify an unauthenticated production request
      gets `401`.
- [ ] Verify channel signatures. Each platform channel needs its signing secret set; custom
      channels must verify signatures in constant time and never trust body-supplied identity.
- [ ] Keep secrets in the process environment, never in compiled artifacts, never passed into the
      sandbox. Route privileged calls through tools or connections.
- [ ] Scope connection tokens to the least privilege the agent needs; they reach hosts but never
      the model.
- [ ] Set a sandbox network policy tighter than allow-all if the model shouldn't have open
      egress; use credential brokering for authenticated egress.
- [ ] Don't surface untrusted text as markup. Model- or user-controlled strings rendered into a
      channel UI should be escaped for that surface.

## What to read next

- [Auth & route protection](../guides/auth-and-route-protection.md): the full auth walk and verifier helpers
- [Sandbox](../sandbox.md): backends, network policy, and brokering config
- [Execution model and durability](./execution-model-and-durability.md): how durable sessions run
- [Connections](../connections/overview.md): static-token and OAuth connections
- [Responsible use](../responsible-use.md): deployer responsibilities and safeguards to review before production
