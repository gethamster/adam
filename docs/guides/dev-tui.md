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

The UI talks to the agent through the dev server's public URL: your first message creates a
session, later messages continue it, and replies, reasoning, tool calls, tool approvals and
questions stream into the transcript as they happen. Typing while a turn runs steers or queues
the message; Esc or `/cancel` cancels the turn cooperatively. When a source change rebuilds the
agent, the URL stays the same, so the session carries on against the new build.

> **Known gaps.** Subagent child-session sections, connection-authorization panels, and
> server-initiated turns while the prompt is idle (for example background-task completions) are
> not yet streamed into the UI; use [`adam traces`](../reference/cli.md#adam-traces) or the
> [eve channel](../channels/eve.md) stream routes to inspect those. `/traces` inside the UI lists the
> local `.adam/traces` store and summarizes a trace, but does not open the full-screen viewer.

## Commands

| Command | Description |
| --- | --- |
| `/model` | Choose the model, speed, and reasoning. Pass a model ID to set it directly: `/model provider/model-id`. |
| `/new` | Retire the current session and start a fresh one. `/reset` is an alias. |
| `/clear` | Clear the current session's model-message history. |
| `/compact` | Compact the current session's context. |
| `/cancel` | Cancel the current turn without discarding settled context. |
| `/login` | Connect a ChatGPT subscription, Claude subscription, or model API key. |
| `/add` | Select and install channels, MCP connections, extensions, and observability integrations. Pass an item address to install it directly: `/add channel/slack`. |
| `/deploy` | Deploy the agent to its linked Docker or systemd target, linking first if needed. |
| `/traces` | Open the local trace viewer. Pass a trace ID prefix to open a specific trace. |
| `/loglevel` | Choose which server and agent logs appear in the transcript. |
| `/info` | Show the resolved application, compiled artifacts, discovery diagnostics, and messaging routes. |
| `/help` | List available commands. |

If the server reports that a session is stranded, the TUI keeps its session ID and pending
approvals or questions, stops live retries, and shows a `/new` hint. It returns to the command
prompt without asking for answers the session cannot accept. `/new` retires that exact session
before the next prompt creates another; a failed retirement keeps the original session. Old
answers are never submitted to the new session. Recorded history remains available when the
server serves it.
| `/exit` | Quit the UI. `/quit` is an alias. |

`/login`, `/model`, `/add`, `/deploy`, `/info`, and `/traces` are available when `adam dev` runs
locally. They are unavailable when the UI connects to a remote server with `--url` (a URL whose
host is not `localhost` or a loopback address).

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

Under `adam dev`, the supervisor process owns these credentials and the agent never holds them
at rest. Each worker generation reads the current credential from the supervisor over a
loopback-only control route (`/eve/v1/dev/internal/model-credential`), authenticated with a
per-session secret, once per model request. That is why a `/login`, a new key in `.env.local`, or
a team switch takes effect on the next message without restarting the server. A token the
provider rejects is sent back only as its SHA-256 hash, and the supervisor refreshes it before the
request is retried once. Credentials are never written to logs, URLs, or request bodies.

- **AI Gateway models** (bare `provider/model` IDs) use the selected connection: a Vercel account
  or the Vercel CLI login if one is selected. Otherwise they use `AI_GATEWAY_API_KEY` from the
  shell or the app's `.env*` files, then the gateway key `/login` saved, then a Vercel OIDC token.
  A key always ranks above OIDC.
- **Direct OpenAI and Anthropic models** use `OPENAI_API_KEY` or `ANTHROPIC_API_KEY`. If the key
  is not set, they fall back to the key `/login` saved for the project.
- **OpenRouter and Tuara** are separate choices in `/login`, using `OPENROUTER_API_KEY`
  and `TUARA_API_KEY`, respectively, or their separately saved keys. Selecting one routes
  gateway-style model IDs through that service; `/model` loads its model catalog. Explicit
  `adam::models::openrouter(id)` and `adam::models::tuara(id)` helpers select that provider
  directly. Model IDs retain their namespace, such as `openai/gpt-oss-120b`.
- **ChatGPT subscription models** (`codex` routing) use the `codex` CLI's own login when `codex`
  is installed. Otherwise they use adam's ChatGPT sign-in from the token vault, refreshing it when
  it expires. `adam info` and `/eve/v1/info` report the sign-in state as the model's `chatgpt`
  endpoint: `ready` (with the account email), `signed-out`, `reauth-required`, or `unavailable`.
  `/login` follows the same owner: with `codex` installed it runs `codex login`; otherwise it
  signs in with adam's own flow and stores the session in the token vault. A plain `adam serve`
  reads that stored sign-in too. Refreshes take a lock in `~/.adam/auth/`, so two adam processes
  sharing one sign-in never spend the same refresh token twice.
- **Evaluation models** (`evaluate()`, `auto()` routing and `auto` approval with a model ID) go
  through the same AI Gateway connection as gateway language models.

A connection chosen with `/login` becomes the app's selected connection (`EVE_MODEL_CONNECTION`
for the agent, saved in `.adam/provider.json`) and this machine's default
(`~/.adam/connection.json`). A later automatic `/login` in another app falls back to that default
when nothing else is saved or detectable.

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
prompt. Dynamic or custom model expressions (`adam::dynamic!(model |ctx| async move { .. })`) must be edited in
`agent.rs`.

Bare `/model` lists the gateway model catalog (featured models first, then newest first) and falls
back to a short static list when the catalog cannot be fetched.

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
approval, respond in the prompt shown by the UI:

- **Tool approval.** The prompt row reads `· Approve <tool>?  (y/n)`. Type `y` to approve or `n`
  to deny ("Denied by user."). Pasted text never approves or denies.
- **Question.** Move through the options with the arrow keys, `j`/`k`, or `Ctrl+P`/`Ctrl+N`, or
  press an option's number; `Enter` answers. The freeform row opens an inline editor. `Esc` clears
  freeform text first, then dismisses the question without answering. A question with no options
  is answered in the prompt editor. Answers are recorded under the question as `⎿ <label>`.

The activity line shows **Thinking** while the model reasons or waits to respond, **Generating**
while it writes a response or tool input, and **Running** while tools execute. A blinking dot and
elapsed time indicate progress, with token counts shown when available. The activity line
disappears when the turn finishes or needs your input.

While a turn is running, `Enter` sends your message immediately as steering. Before assistant
output begins, the runtime interrupts pending model generation and continues the same turn with
your correction. Executing tools finish safely. After output begins, steering applies at the next
workflow boundary and preserves streamed text.

Text you type during a turn appears as a dim draft under the activity line. Slash commands wait
until the turn ends, except `/cancel`, which cancels directly. If the session does not support
steering, messages queue for the next turn (up to five, shown in a `Queue n/5` panel). Press `Esc`
or `Ctrl+C` to cancel a turn with no queued messages; with queued messages, these keys select the
oldest message for steering. If a cancellation does not settle, press `Ctrl+C` again to stop
waiting; the UI returns to the prompt and asks you to press `Ctrl+C` once more to exit, and any
undelivered queued messages come back as the draft. At an idle prompt, the first `Ctrl+C` clears
the input and the second exits.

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

Resizing the terminal re-wraps the committed transcript at the new width; a height-only resize
just repaints.

## Logs and traces

By default, the UI shows `stderr` logs. Use `/loglevel <all|stderr|sandbox|none>` to change the
display; bare `/loglevel` reports the current setting. `Ctrl+L` cycles the same modes.

Every `adam dev` process writes diagnostic logs to `.adam/logs/`, regardless of the display mode.
Read them with [`adam logs`](../reference/cli.md#adam-logs).

Use `/traces` to inspect traces recorded during local development under `.adam/traces/`. See
[OpenTelemetry](./instrumentation/otel.md) for trace capture and retention settings.

## Display options

Use `adam dev` flags to control tool calls, reasoning, subagents, connection authorization,
response statistics, context usage, and logs:

```bash
adam dev --tools full --reasoning collapsed --logs all
```

Use `--host` and `--port` to bind the local server, or `--no-ui` to run without the terminal UI.
Set `ADAM_TUI_RENDER_MARKDOWN=0` (or eve's `EVE_TUI_RENDER_MARKDOWN=0`) to show assistant and
subagent responses without Markdown parsing or styling; `1` (the default) enables Markdown
rendering. See the [`adam dev` CLI reference](../reference/cli.md#adam-dev) for the complete option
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

- [Instrumentation](./instrumentation/instrumentation.md): traces, OpenTelemetry, and diagnostics.
- [CLI](../reference/cli.md): commands and flags.
- [Agent Client Protocol (ACP)](../protocols/acp.md): drive the same agent from ACP clients such as Zed instead of the TUI.
