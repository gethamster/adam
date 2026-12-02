# adam Public Docs

This folder is for app authors using adam as a framework.

If you want to understand how to build agents with adam, start here.

Important naming note:

- The framework is called adam.
- adam is a Rust reimplementation of [eve](https://github.com/vercel/eve), aiming for behavioral parity wherever the two runtimes can reasonably agree.
- The CLI binary is `adam`.
- The compiled agent binary your project produces (via `adam build`/`adam start`/`adam dev`) is a separate program with its own subcommands (`serve`, `adam-worker`, `adam-compile`, `adam-info`, `adam-invoke`); see [CLI](./reference/cli.md) for both layers.

## Find the page for your task

| To do this                                               | Read this                                                                                                                    |
| ---------------------------------------------------------| ------------------------------------------------------------------------------------------------------------------------------ |
| Organize agents, subagents, and browser application code | [Project Structure](./concepts/project-structure.md)                                                                        |
| Create a project and run your first agent                | [Getting Started](./getting-started.md)                                                                                      |
| Look up agent files and discovery rules                  | [Agent Files](./reference/agent-files.md)                                                                                    |
| Set the model, reasoning, or other agent-wide config      | [Agents](./agent-config.md)                                                                                                  |
| Choose an agent model automatically for each request      | [Automatic Model Selection](./guides/evaluate.md)                                                                            |
| Change what the agent does and how it behaves            | [Instructions](./instructions.md)                                                                                            |
| Give the agent a typed capability it can call             | [Tools](./tools/overview.md)                                                                                                 |
| Require approval, or ask the user something mid-turn      | [Human in the Loop](./tools/human-in-the-loop.md)                                                                            |
| Call an external HTTP API or MCP server                   | [Connections](./connections/overview.md)                                                                                     |
| Add a messaging surface (Slack, Discord, iMessage, …)     | [Channels](./channels/overview.md)                                                                                           |
| Connect shared conversations and leased work to Adam | [Engage](./channels/engage.md) |
| Expose your own HTTP route as a conversation surface       | [Custom Channels](./channels/custom.md)                                                                                      |
| Package a procedure the agent loads only when it applies  | [Skills](./skills.md)                                                                                                        |
| Carry state across turns, or shape what the model sees     | [State](./concepts/state.md), [Context Control](./concepts/context-control.md)                                              |
| Run commands or untrusted code in isolation                | [Sandboxes](./sandbox.md)                                                                                                    |
| Delegate work to a specialist child agent                  | [Subagents](./subagents/index.md)                                                                                            |
| Run work on a recurring schedule                            | [Schedules](./schedules.md)                                                                                                  |
| Install an existing integration instead of writing one     | [Add Integrations](./install-integrations.md)                                                                                |
| Self-host, or compare hosting strategies                    | [Deployment](./guides/deployment/overview.md)                                                                                |
| Authorize routes, sessions, and per-user access             | [Authentication](./guides/auth-and-route-protection.md)                                                                      |
| Embed adam's HTTP surface in an existing app                | [Frontend](./guides/frontend/overview.md)                                                                                    |
| Build a custom web UI, or stream a session to a client       | [Client SDK](./guides/client/overview.md), [Frontend](./guides/frontend/overview.md)                                        |
| Test the agent's behavior                                    | [Evals](./evals/overview.md)                                                                                                 |
| Look up a CLI command or an exported type                    | [CLI](./reference/cli.md), [Rust API](./reference/rust-api.md)                                                               |

## Legal and safeguards

adam is in active development; the framework, APIs, documentation, and behavior may change before general availability.

As the deployer, it is your responsibility to ensure your agent complies with applicable laws.

You are responsible for configuring approval policies, tool restrictions, connection scopes, route/session authorization, sandbox controls, telemetry exports, and other safeguards appropriate for your use case.

Before using adam with non-public, sensitive, regulated, or production data, review which default tools, custom tools, MCP tools, shell/file/web tools, connected services, subagents, schedules, and external actions are available to the agent.

Require human approval or other safeguards for sensitive, irreversible, regulated, financial, healthcare, employment, housing, legal, safety-impacting, user-impacting, or external side-effecting actions.

Unless you configure stricter controls, adam agents may operate with permissive settings, including tool execution without human approval where approval is omitted and sandbox network egress that is not deny-all. Do not rely on model behavior alone to prevent sensitive or irreversible actions.

## Read this first

For a full picture rather than a single task, read in this order:

1. [Getting Started](./getting-started.md)
2. [Project Structure](./concepts/project-structure.md)
3. [Tutorial](./tutorial/first-agent.md)
4. [Agents](./agent-config.md)
5. [Rust API Reference](./reference/rust-api.md)
6. [Context Control](./concepts/context-control.md)
7. [Skills](./skills.md)
8. [Tools](./tools/overview.md)
9. [Connections](./connections/overview.md)
10. [Sandboxes](./sandbox.md)
11. [Channels](./channels/overview.md)
12. [Session Context](./guides/session-context.md)
13. [Sessions and Streaming](./concepts/sessions-runs-and-streaming.md)
14. [Client SDK](./guides/client/overview.md)
15. [Subagents](./subagents/index.md)
16. [Schedules](./schedules.md)
17. [Evals](./evals/overview.md)
18. [Authentication](./guides/auth-and-route-protection.md)
19. [Deployment](./guides/deployment/overview.md)
20. [CLI](./reference/cli.md)

## The public mental model

adam is a filesystem-first framework for durable backend agents, carried over from eve's design.

You author an agent as files on disk:

- instructions in `instructions.md` (or `instructions.rs` for typed/dynamic instructions)
- optional procedures in `skills/`
- typed integrations in `tools/`
- external MCP servers in `connections/`
- the per-agent sandbox override in `sandbox.rs` (or `sandbox/`)
- messaging integrations in `channels/`
- shared authored code as ordinary Rust modules
- specialist child agents in `subagents/`
- recurring jobs in `schedules/`
- additive runtime config in `agent.rs`

adam then gives you:

- a stable HTTP message route (`/eve/v1/*` — kept verbatim; see [Wire protocol](./concepts/sessions-runs-and-streaming.md))
- optional channel webhook routes
- a reconnectable session stream
- durable session state across turns
- a per-agent sandbox with a shared runtime workspace
- typed runtime helpers accessed through `ctx` (`ctx.session()`, `ctx.get_sandbox()`, `ctx.get_skill()`)

## The runtime shape

The public surface stays filesystem-first, but the implementation model underneath is still useful to
know:

- channels normalize inbound transport input and map platform addresses to sessions
- the harness does one unit of AI work and decides whether to continue, wait, or finish
- the runtime persists session state, streams events, and owns workflow orchestration

The default HTTP API exposes one durable `sessionId` for messages, controls, and
streaming. Platform channels additionally own channel-local continuation
addresses so a Slack thread or custom conversation ID can point at its current
session without leaking that routing identity into the HTTP client contract.

## How to use these docs

- Start with the authored filesystem shape and `agent.rs`.
- Then add runtime surfaces in this order: skills, tools, workspace, sandbox, channels.
- Then learn the durable runtime model: HITL, session context, sessions, streaming, and
  ID-addressed follow-ups and channel address routing.
- Then add advanced features: subagents, schedules, route protection, deployment.

## adam vs. eve, in one paragraph

adam targets full behavioral parity with eve's public framework contract — the same session/turn model, the same durability guarantees, the same `/eve/v1/*` wire protocol — expressed as compiled Rust instead of a TypeScript/Node runtime. Where the two differ, it is because the language or hosting model forces a different mechanism (compiled macros instead of `defineX` functions, `cargo`/a single static binary instead of `npm`/a Node deployment, self-hosting instead of a Vercel-first workflow world), not because the design goals changed. Each doc page in this tree says so once, near the relevant section, where that applies — it is not a running theme you need to track yourself.
