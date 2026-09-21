---
title: "Terminal UI"
description: "Use adam locally or connect to a deployed agent from an interactive terminal UI."
---

`adam-tui` (`crates/adam-tui`) is a real, substantial port of eve's terminal UI — 68 modules
covering the transcript renderer, line editor, model/provider pickers, a question/approval panel,
a setup flow and setup bridge, remote-connection probing and auth, prompt command parsing, and a
status line. Its slash-command vocabulary (`PromptCommand`, `crates/adam-tui/src/prompt_commands.rs`)
matches eve's one-for-one.

> **Not yet wired into `adam-cli`.** `adam dev`/`adam start` (`crates/adam-cli/src/start.rs`) build
> your agent and exec its `serve` subcommand in the foreground; neither launches `adam-tui` today.
> There is currently no `adam dev` command that opens the interactive terminal experience this
> page describes — the crate exists and is this mature, but the CLI integration that eve's page
> assumes (`eve dev` opening the TUI directly) hasn't landed. Check `crates/adam-cli/src/start.rs`
> yourself; this is one of the more likely near-term gaps to close.

The rest of this page describes the TUI's real, verified command surface and interaction model —
useful for understanding what `adam-tui` implements today, even before it's reachable from
`adam dev`.

## Commands

`PromptCommand` (`crates/adam-tui/src/prompt_commands.rs`) parses this slash-command vocabulary:

| Command | Description |
| --- | --- |
| `/model` | Choose the model, speed, and reasoning. Pass a model ID to set it directly: `/model provider/model-id`. |
| `/reset` | Start a fresh session. |
| `/clear` | Clear the session's model-message history. `/new` is an alias. |
| `/compact` | Compact the current session's context. |
| `/cancel` | Cancel the current turn without discarding settled context. |
| `/login` | Connect a ChatGPT subscription or provider API key. |
| `/add` | Select and install channels, MCP connections, extensions, and observability integrations. Pass an item address to install it directly: `/add channel/slack`. |
| `/deploy` | Deploy the agent. adam has no deploy tooling yet (see [Deployment](./deployment/overview)) — this command's target behavior is unverified against a real implementation. |
| `/traces` | Open the local trace viewer. Pass a trace ID prefix to open a specific trace. |
| `/loglevel` | Choose which server and agent logs appear in the transcript (`all`/`stderr`/`sandbox`/`none`). |
| `/info` | Show the resolved application, compiled artifacts, discovery diagnostics, and messaging routes. |
| `/help` | List available commands. |
| `/exit` (`/quit`) | Quit the UI. |

`/login`, `/model`, `/add`, `/deploy`, `/info`, and `/traces` are `PromptCommandExtensionName`
variants — commands dispatched outside the core runner, matching eve's distinction between
commands local development supports and ones unavailable when the UI connects to a remote server
with `--url`.

## Credentials

eve saves API keys and OAuth refresh credentials in the OS secret store and records the project's
connection as nonsecret metadata in `.eve/provider.json`. adam's setup/credential story
(`adam-setup`, `crates/adam-setup/src/`) has the `SetupBox`/`Asker`/`Prompter` architecture built
— `step.rs`'s three-phase gather/perform/apply shape — but the concrete login flows (provider
API-key entry, ChatGPT subscription OAuth, OS keychain storage) are not yet implemented; check the
crate's module list yourself, since this is actively developing. adam has no Vercel account login
flow at all, by design (no Vercel dependency).

## Models and settings

`/model` walks through model, speed, and reasoning in order — `crates/adam-tui/src/model_picker.rs`
and `provider_picker.rs` implement the picker UI: choose a model (type to filter), choose Standard
or Fast speed when supported, then a reasoning level when the model supports it (`Provider
default` leaves the reasoning level to the provider). The picker highlights your current settings
when they're compatible with the selected model. Dynamic or custom model expressions
(`adam::dynamic!(model { .. })`) must be edited in `agent.rs`.

## Add an integration

`/add` is designed to open one searchable catalog of channels, connections, extensions, and
integrations — backed by `adam-catalog`'s 93-entry registry (see
[the catalog crate](../reference/rust-api)) and `adam-registry`'s install machinery
(`crates/adam-registry/src/add.rs`). `adam-registry` has no CLI wiring yet either (see
[CLI reference](../reference/cli)), so treat this command's exact runtime behavior as
aspirational until both pieces are connected.

## Work with the agent

Type a message and press `Enter` to send it. When the agent asks a question or requests tool
approval, respond in the prompt shown by the UI (`crates/adam-tui/src/question_panel.rs`).

The activity line shows **Thinking** while the model reasons or waits to respond, **Generating**
while it writes a response or tool input, and **Running** while tools execute. A blinking dot and
elapsed time indicate progress, with token counts shown when available. The activity line
disappears when the turn finishes or needs your input.

While a turn is running, `Enter` sends your message immediately as steering (`TurnPolicy::Steer` —
see [Sessions, runs & streaming](../concepts/sessions-runs-and-streaming)). Before assistant output
begins, the runtime interrupts pending model generation and continues the same turn with your
correction. Executing tools finish safely. After output begins, steering applies at the next
workflow boundary and preserves streamed text.

Slash commands wait until the turn ends, except `/cancel`, which cancels directly. If the session
does not support steering, messages queue for the next turn. Press `Esc` or `Ctrl+C` to cancel a
turn with no queued messages. With queued messages, these keys select the oldest message for
steering, or for the next turn if steering is unavailable. At an idle prompt, press `Ctrl+C` twice
to exit.

| Key | Action |
| --- | --- |
| `Enter` | Send the current message or answer. |
| `Shift+Enter` | Insert a newline. Requires a terminal that reports modified keys. |
| `Esc` | Cancel a running turn, or steer with the oldest queued message. |
| `Ctrl+C` | Cancel or steer during a turn; stop a pending cancellation, then exit on the next press; press twice to exit when idle. |
| `↑` / `↓` | Move through input lines or sent-message history. |
| `Ctrl+L` | Cycle log display modes. |
| `Ctrl+R` | Redraw the screen. |

## Logs and traces

Use `/loglevel <all|stderr|sandbox|none>` to change which server and agent logs appear in the
transcript; bare `/loglevel` reports the current setting. `Ctrl+L` cycles the same modes.

Use `/traces` to inspect traces recorded during local development. See
[OpenTelemetry](./instrumentation/otel) and [Instrumentation](./instrumentation/instrumentation)
for trace capture and retention settings, and note the local trace store lives under
`.adam/traces/` rather than eve's `.eve/traces/`.

## Connect to a deployment

`crates/adam-tui/src/remote_connection.rs`/`remote_auth.rs`/`remote_startup.rs` implement
connecting the TUI to an existing running server instead of starting one locally — the
`PromptCommandTarget::Remote` case throughout `prompt_commands.rs`. Once `adam dev` gains a URL
form (mirroring eve's `eve dev <url>`), passing HTTP Basic credentials in the URL or a repeated
`-H, --header` flag should work the same way eve's does; this hasn't been exercised end-to-end
against a wired-up CLI yet, so treat it as designed-but-unverified.

## What to read next

- [Instrumentation](./instrumentation/instrumentation): traces, OpenTelemetry, and diagnostics.
- [CLI reference](../reference/cli): the commands and flags that exist today.
- [Agent Client Protocol (ACP)](../protocols/acp): drive the same agent from ACP clients such as Zed instead of the TUI.
