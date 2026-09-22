---
title: "Terminal UI"
description: "Use adam locally or connect to a deployed agent from an interactive terminal UI."
---

`adam dev` starts a local development server and opens an interactive terminal UI (`adam-tui`).
Use it to talk to your agent, approve tool calls, answer its questions, and configure local
development.

```bash
adam dev
```

The UI takes over the terminal in raw mode with bracketed paste, reads keys directly from it, and
restores the terminal when it exits. The transcript remains in your terminal scrollback after you
exit. Run `/help` in the UI to see the commands available in the current session. In a
non-interactive terminal, use `adam dev --no-ui` to serve without the UI.

## Commands

| Command | Description |
| --- | --- |
| `/model` | Choose the model, speed, and reasoning. Pass a model ID to set it directly: `/model provider/model-id`. |
| `/reset` | Start a fresh session. |
| `/clear` | Clear the session's model-message history. `/new` is an alias. |
| `/compact` | Compact the current session's context. |
| `/cancel` | Cancel the current turn without discarding settled context. |
| `/login` | Connect a ChatGPT subscription, Claude subscription, or model API key. |
| `/add` | Select and install channels, MCP connections, extensions, and observability integrations. Pass an item address to install it directly: `/add channel/slack`. |
| `/deploy` | Deploy the agent to its linked Docker or systemd target, linking first if needed. |
| `/traces` | Open the local trace viewer. Pass a trace ID prefix to open a specific trace. |
| `/loglevel` | Choose which server and agent logs appear in the transcript. |
| `/info` | Show the resolved application, compiled artifacts, discovery diagnostics, and messaging routes. |
| `/help` | List available commands. |
| `/exit` | Quit the UI. `/quit` is an alias. |

`/login`, `/model`, `/add`, `/deploy`, `/info`, and `/traces` are available when `adam dev` runs
locally. They are unavailable when the UI connects to a server with `--url`.

## Set up a new agent

After interactive `adam init`, the TUI opens directly in onboarding mode. adam keeps the
project's selected connection; for a new project it tries an available connection silently and
opens `/login` only when none works.

If no connection is ready, `/login` offers:

1. ChatGPT Subscription
2. Claude Subscription
3. Model API Key

Setup questions appear as panels that take over input while a choice or API key is needed. Type
to filter a menu, use `↑`/`↓` to move, press `Enter` to select, or `Esc` to return to chat. Keys
you type while one question closes and the next opens are buffered for the next question.
Multi-step setup supports going back to the previous question and skipping optional ones. If a
connection fails, retry `/login`; adam does not silently switch providers.

When you enter an API key, the field stays masked. Pressing `Enter` validates the key before it is
saved: the panel shows a **validating** badge while the check runs and keeps repainting, and `Esc`
or `Ctrl+C` cancels the check and returns you to editing. An invalid key shows the provider's
message and leaves the key in the field so you can correct it. On a key field, the first `Esc`
clears the key and a second `Esc` cancels the picker.

### Credentials and deployment

adam saves a pasted API key in the OS credential store (Keychain, Credential Manager, or Secret
Service) by default, or in `.env.local` when you choose to keep it in the project or the machine
has no keychain. It records the project's selected connection as nonsecret metadata in
`.adam/provider.json`. Subscription logins keep their OAuth tokens in adam's encrypted token
vault. Newly entered keys are never written into tracked project files.

Local discovery runs only in development. A deployment needs explicitly provisioned credentials,
such as `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, or a gateway key; subscription connections are
local-only. `/login` does not configure a deployment; `/deploy` handles linking a target.

### Models and settings

`/model` walks through model, speed, and reasoning in order:

1. Choose a model. Type to filter the list.
2. Choose **Standard** or **Fast** speed, when supported.
3. Choose a reasoning level, when the model supports reasoning settings. **Provider default**,
   listed first, leaves the reasoning level to the provider; choosing it removes the authored
   `reasoning` field, while choosing **None** writes an explicit `none`.

When adam knows a model's capabilities, it offers only the reasoning levels and speed that model
supports, and switching to such a model drops a Fast tier or reasoning level it does not support.
When capabilities are unknown, it offers only the settings already authored for the current
model. The picker highlights your current settings when they are compatible with the selected
model and skips settings that cannot be changed. `Esc` or `←` returns to the previous step; at the
model list, either key cancels. `Ctrl+C` cancels from any step.

Changes apply together after the final choice, then the picker returns to chat. Cancelling leaves
your model and settings unchanged. A successful login or model change takes effect on the next
prompt. Dynamic or custom model expressions (`adam::dynamic!(model { .. })`) must be edited in
`agent.rs`.

Bare `/model` currently lists only the model authored in `agent.rs`, because adam cannot yet list
a provider's model catalog; pass a model ID (`/model provider/model-id`) to switch to another one.

## Add an integration

`/add` opens one searchable catalog of channels, connections, extensions, and integrations. Type to
filter and press `Enter` to install one item and run its required setup. The flow returns to chat
afterward.

Pass an item address to install it directly:

```text
/add channel/slack
/add extension/agent-browser
/add channel/linear
/add @acme/analytics
```

Required authorization or deployment setup still runs for the selected item. Press `Esc` to cancel
setup; files already installed remain in the project.

## Work with the agent

Type a message and press `Enter` to send it. When the agent asks a question or requests tool
approval, respond in the prompt shown by the UI.

The activity line shows **Thinking** while the model reasons or waits to respond, **Generating**
while it writes a response or tool input, and **Running** while tools execute. A blinking dot and
elapsed time indicate progress, with token counts shown when available. The activity line
disappears when the turn finishes or needs your input.

While a turn is running, `Enter` sends your message immediately as steering. Before assistant
output begins, the runtime interrupts pending model generation and continues the same turn with
your correction. Executing tools finish safely. After output begins, steering applies at the next
workflow boundary and preserves streamed text.

Slash commands wait until the turn ends, except `/cancel`, which cancels directly. If the session
does not support steering, messages queue for the next turn. At an idle prompt, press `Ctrl+C`
twice to exit.

| Key | Action |
| --- | --- |
| `Enter` | Send the current message or answer. |
| `Shift+Enter` | Insert a newline. Requires a terminal that reports modified keys. |
| `Esc` | Cancel a running turn, or steer with the oldest queued message. |
| `Ctrl+C` | Cancel or steer during a turn; stop a pending cancellation, then exit on the next press; press twice to exit when idle. |
| `Ctrl+D` | Exit at an empty prompt. |
| `↑` / `↓` | Move through input lines or sent-message history. |
| `Ctrl+L` | Cycle log display modes. |
| `Ctrl+R` | Redraw the screen. |

> **Known gap.** Keys are read from the live terminal at the prompt and in setup panels
> (`/login`, `/add`, `/deploy`, `/model`, and onboarding), but not yet while a turn streams. Until
> that lands, `Esc`/`Ctrl+C` mid-turn and the in-turn `ask`/tool-approval panels are not
> key-driven from a real terminal; use `/cancel` after the turn, or answer through
> [`adam invoke --resume`](../reference/cli#adam-invoke). Resizing the terminal repaints the live
> region but does not reflow earlier transcript output.

## Logs and traces

By default, the UI shows `stderr` logs. Use `/loglevel <all|stderr|sandbox|none>` to change the
display; bare `/loglevel` reports the current setting. `Ctrl+L` cycles the same modes.

Every `adam dev` process writes diagnostic logs to `.adam/logs/`, regardless of the display mode.
Read them with [`adam logs`](../reference/cli#adam-logs).

Use `/traces` to inspect traces recorded during local development under `.adam/traces/`. See
[OpenTelemetry](./instrumentation/otel) for trace capture and retention settings.

## Display options

Use `adam dev` flags to control tool calls, reasoning, subagents, connection authorization,
response statistics, context usage, and logs:

```bash
adam dev --tools full --reasoning collapsed --logs all
```

Use `--host` and `--port` to bind the local server, or `--no-ui` to run without the terminal UI.
Set `ADAM_TUI_RENDER_MARKDOWN=0` (or eve's `EVE_TUI_RENDER_MARKDOWN=0`) to show assistant and
subagent responses without Markdown parsing or styling; `1` (the default) enables Markdown
rendering. See the [`adam dev` CLI reference](../reference/cli#adam-dev) for the complete option
list, accepted values, and defaults.

## Connect to a deployment

Pass a URL to use the terminal UI with an existing adam (or eve) server instead of starting one
locally:

```bash
adam dev https://your-agent.example.com
```

The URL form is shorthand for `--url`. To send credentials or custom request headers, use a URL
with HTTP Basic credentials or repeat `-H, --header`:

```bash
adam dev https://user:pass@your-agent.example.com
adam dev https://your-agent.example.com -H 'Authorization: Bearer your_token_here'
```

eve's Vercel-specific remote flows (reusing a Vercel CLI session, adding a Deployment Protection
Trusted Sources rule) have no adam counterpart, since adam deploys to self-hosted targets.

## What to read next

- [Instrumentation](./instrumentation/instrumentation): traces, OpenTelemetry, and diagnostics.
- [CLI](../reference/cli): commands and flags.
- [Agent Client Protocol (ACP)](../protocols/acp): drive the same agent from ACP clients such as Zed instead of the TUI.
