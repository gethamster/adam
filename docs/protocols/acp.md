---
title: "Agent Client Protocol (ACP)"
description: "Use local or deployed adam agents from Agent Client Protocol clients."
---

Agent Client Protocol (ACP) clients can talk to an authored adam agent over stdio. `adam-acp`
implements stable ACP v1 as a library — `adam_acp::run_acp` bridges JSON-RPC 2.0 requests onto the
same public `adam-client` session API a Rust program or the eve wire protocol would use.

> **Not yet wired into `adam-cli`.** eve exposes this as `eve acp [url]`. As of this workspace
> snapshot, `adam-cli` has no `acp` subcommand — check `crates/adam-cli/src/main.rs` yourself, this
> may have changed. Today, an ACP client launches `adam_acp::run_acp`/`run_acp_on_streams`
> directly (see [`crates/adam-acp/src/server.rs`](../reference/rust-api.md) for the entry points), or
> a small wrapper binary that calls them. The rest of this page describes the protocol surface
> `adam-acp` implements; the invocation command itself is provisional until the CLI subcommand
> lands.

## What ACP mode does

Without a URL, an ACP-launched process is expected to supervise a local adam server and bridge to
it. With a URL, it bridges ACP to an existing, already-running adam server's `/eve/v1/*` HTTP API —
remote access uses that server's existing HTTP authentication, exactly as adam's wire protocol
does everywhere else (there is no separate ACP-specific auth layer; see
[`adam-acp`'s crate docs](../reference/rust-api.md) — `ACP mode does not give the agent access to the
editor's host filesystem or terminal`, mirrored from eve's same design).

## Supported behavior

`adam-acp`'s adapter (`EveAcpAdapter`, `crates/adam-acp/src/adapter.rs`) implements these ACP v1
methods, negotiating protocol version `1` regardless of what the client proposes:

| Method | Direction | Purpose |
| --- | --- | --- |
| `initialize` | client → agent | Capability negotiation |
| `session/new` | client → agent | Start a session |
| `session/prompt` | client → agent | Send a turn |
| `session/close` | client → agent | Close a session |
| `session/cancel` | client → agent (notification) | Cooperative turn cancellation |
| `session/update` | agent → client (notification) | Streamed assistant text, reasoning, tool-call requests/results |
| `session/request_permission` | agent → client | One-time tool approval/denial requests |
| `elicitation/create` | agent → client | Fixed-choice and freeform questions, when the client supports ACP form elicitation |

ACP clients get:

- streamed assistant text and reasoning (folded from adam's `message.appended`/`reasoning.appended`
  wire events);
- tool-call requests and results;
- one-time tool approval and denial requests;
- fixed-choice and freeform questions;
- cooperative turn cancellation;
- independent concurrent ACP sessions (the adapter keeps a process-local map keyed by ACP session
  id; conversation durability, event cursors, cancellation, and reset behavior stay owned by
  `adam_client::ClientSession`, not reimplemented in the adapter);
- session closure and process cleanup.

## What the initial adapter does not support

Ported directly from eve's same limitations list — `adam-acp` is a v1 port, not a superset:

- a deployed ACP HTTP or WebSocket endpoint;
- ACP-specific authentication (a remote bridge uses the target adam server's existing HTTP
  authentication instead);
- ACP v2;
- client filesystem or terminal methods;
- client-provided MCP servers;
- images, audio, files, or embedded resources in prompts;
- session loading, listing, resumption, or durable ACP IDs across process restarts;
- ACP model or mode configuration.

The agent continues to use the connections, tools, credentials, and sandbox policy authored in the
adam application. Prompt text and ACP metadata never establish an authenticated end-user
principal.

## Private error codes

The adapter defines three ACP-specific JSON-RPC error codes (`crates/adam-acp/src/adapter.rs`):

| Code | Name | Meaning |
| --- | --- | --- |
| `-32001` | `ERROR_CODE_BUSY` | `session/prompt` is already running for this session |
| `-32002` | `ERROR_CODE_EVE` | The underlying adam turn or session failed |
| `-32003` | `ERROR_CODE_UNSUPPORTED` | The request cannot be represented over ACP |

## Diagnose a connection

ACP reserves stdout for newline-delimited JSON-RPC (`crates/adam-acp/src/line_limit.rs` bounds
line length at `ACP_MAX_LINE_BYTES`). Route any logs, compilation output, or diagnostics to
stderr so they never corrupt the protocol stream.

## Read next

- [Reference: Rust API](../reference/rust-api.md): where `adam_acp::run_acp` and the ACP types live.
- [Client guide](../guides/client/overview.md): the `adam-client` session API the adapter bridges to.
