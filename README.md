# Adam

[![Licence: Apache-2.0 with Commons Clause](https://img.shields.io/badge/licence-Apache--2.0%20%2B%20Commons%20Clause-blue)](LICENSE)
[![Release](https://img.shields.io/github/v/release/gethamster/adam)][releases]
[![Docs](https://img.shields.io/badge/docs-docs%2F-informational)](docs/README.md)

**Adam is a Rust framework for durable AI agents that compile to a single
self-hosted binary.**

You write an agent as a folder of plain files: instructions in Markdown, tools as
typed Rust functions, plus skills, subagents, schedules and channels. Adam
compiles it into one binary that serves the agent over HTTP, keeps every session
durable across restarts, and runs on your own machine or server.

## Why Adam

- **Durable by default.** Sessions, tool runs and subagents run on Adam's own
  replay-based workflow engine, stored in SQLite or Postgres. A restart picks up
  where it left off.
- **Batteries included.** Tools, approvals and questions mid-turn, subagents,
  skills, memory, schedules and evals are built in.
- **Meet people where they are.** Channels for Slack, GitHub, Discord, Microsoft
  Teams, Telegram, Linear, MCP and more. Connect MCP servers and OpenAPI services
  as tools.
- **Sandboxed tool execution.** Run commands and untrusted code in Docker, a
  microVM, [OpenShell][openshell] or a local process.
- **One binary, your models.** Deploy with Docker or systemd. Use Claude, ChatGPT
  or other model subscriptions and API keys.
- **Speaks the eve protocol.** Adam keeps the `/eve/v1` wire protocol, so eve
  clients and SDKs work against an Adam agent.

## Quickstart

You need a stable [Rust toolchain](https://rustup.rs) and a model subscription or
API key. Download the `adam` command-line tool for your platform from the
[latest release][releases] (`aarch64-apple-darwin`, `x86_64-apple-darwin`,
`x86_64-unknown-linux-gnu` or `aarch64-unknown-linux-gnu`):

```sh
VERSION=v0.1.30 TARGET=aarch64-apple-darwin
NAME=adam-$VERSION-$TARGET
curl -fLO "https://github.com/gethamster/adam/releases/download/$VERSION/$NAME.tar.gz"
tar -xzf "$NAME.tar.gz"
install -m 0755 "$NAME/adam" ~/.local/bin/adam   # or any directory on your PATH
```

Or build it from a checkout of this repository:
`cargo install --locked --path crates/adam-cli`.

Then create and run an agent:

```sh
adam init my-agent   # creates the project, then opens the terminal UI; /login connects a model
cd my-agent
adam dev             # dev server with hot rebuild and the terminal UI
adam invoke "hello"  # one turn from a script, no UI
adam eval            # run the agent's evals
```

## What an agent looks like

An agent is a folder. This is the tool from
[`examples/weather-agent`](examples/weather-agent):

```rust
// agent/tools/get_weather.rs
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// City to look up.
    pub city: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub city: String,
    pub temperature: f64,
}

/// Look up the current weather for a city.
#[adam::tool(approval = "once", label = "Weather {city}")]
pub async fn get_weather(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output { city: input.city, temperature: 21.0 })
}
```

```rust
// agent/agent.rs
adam::agent! {
    description: "Answers weather questions and forecasts.",
    model: "anthropic/claude-sonnet-5",
}
```

The doc comment becomes the tool's description and the `Input` type its schema.
Instructions live in `agent/instructions.md`; skills, subagents, schedules and
hooks are files next to them.

## How it works

```mermaid
flowchart TD
    src["agent/ folder<br/>instructions, tools, skills, subagents, channels"] -- "adam build" --> bin["One binary"]
    bin --> host["HTTP host<br/>/eve/v1 API and channel routes"]
    host --> session["Durable sessions<br/>workflow engine on SQLite or Postgres"]
    session --> model["Model calls"]
    session --> tools["Tools and subagents"]
    tools --> sandbox["Sandboxes<br/>Docker, microVM, OpenShell, process"]
```

- At build time, `adam-build` scans the `agent/` folder and compiles it, with your
  Rust tools, into a manifest embedded in the binary.
- At run time, the host serves the `/eve/v1` HTTP API and each channel's routes.
  Every session is a durable workflow: model calls, tool calls, approvals and
  subagents are journaled steps that survive a restart.
- Tools that run commands do so in a sandbox backend you choose.

The workspace has one crate per component; [`docs/`](docs/README.md) explains
each concept, and `crates/*/Cargo.toml` describes each crate.

## Used by Hamster OSS

Adam powers [Hamster OSS][hamster-oss], a self-hosted workspace where teams and
coding agents plan, build and ship together: Chief, the team's agent, and each
thread's delivery sandbox are Adam applications.

| Repository | What it is |
| --- | --- |
| [Hamster OSS][hamster-oss] | Studio, Chief, threads and the installer |
| [Adam][repo] (this one) | The Rust agent framework |
| [OpenShell (Hamster fork)][openshell] | Policy-enforced sandboxes for agents |
| [OpenShell microVM driver][microvm] | Runs a sandbox as its own microVM |

## Explore further

- [Getting started](docs/getting-started.md): create a project and run your first agent
- [Tools](docs/tools/overview.md) and [human in the loop](docs/tools/human-in-the-loop.md)
- [Channels](docs/channels/overview.md) and [connections](docs/connections/overview.md)
- [Skills](docs/skills.md), [subagents](docs/subagents/index.md), [memory](docs/memory/overview.md) and [schedules](docs/schedules.md)
- [Sandboxes](docs/sandbox.md)
- [Evals](docs/evals/overview.md)
- [Deployment](docs/guides/deployment/overview.md)
- [CLI reference](docs/reference/cli.md)

## Credits

Adam began as a Rust port of Vercel's [eve](https://github.com/vercel/eve) and
keeps its wire protocol. Parts of its model provider support come from the
[AI SDK](https://github.com/vercel/ai), and parts of its chat channels from the
[Chat SDK](https://github.com/vercel/chat). [NOTICE](NOTICE) lists every upstream
project and its licence.

## Contributing

Contributions are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) covers the
development setup, the checks to run and how releases are cut. Everyone taking
part follows our [Code of Conduct](CODE_OF_CONDUCT.md).

## Community and support

- **Questions and ideas:** [GitHub Discussions][discussions].
- **Bugs and feature requests:** [GitHub Issues][issues]. Please use the templates.
- **Security problems:** report them privately, as [SECURITY.md](SECURITY.md)
  explains. Do not open a public issue.

## Licence

Hamster-authored work in this repository is **source-available** under the
[Apache License 2.0 with the Commons Clause License Condition v1.0](LICENSE).
The Commons Clause restricts selling the software, as the licence defines it.
This combination is not an OSI-approved open-source licence.

Material ported from eve, the AI SDK and the Chat SDK keeps its own licence
(Apache 2.0 or MIT); the Commons Clause does not apply to it. See [NOTICE](NOTICE)
and [LICENSE-UPSTREAM](LICENSE-UPSTREAM). Licences already granted for earlier
versions remain in effect.

### What this means for you

- **Can I build agents with it at work?** Yes. You can use Adam to build, run and
  self-host agents for yourself or your company, including in production.
- **Can I change it and share my changes?** Yes, under the same licence. You can
  also contribute changes back to this repository.
- **What can't I do?** Sell Adam itself. That includes selling hosting, support or
  consulting whose value comes entirely or mainly from Adam, without a commercial
  licence from Hamster.
- **Can I sell a product I built with Adam?** Ask us first. The Commons Clause
  covers products whose value comes entirely or mainly from Adam's own
  functionality.
- **I want to offer it commercially.** Contact us at support@tryhamster.com about
  a commercial licence.
  <!-- TODO(Max): confirm the commercial licence contact, and whether Adam stays under the Commons Clause. -->

<!-- Repository addresses. When a repository is renamed, change it here, and in
     crates/adam-setup/src/scaffold/distribution.rs, which `adam init` writes into new projects. -->
[repo]: https://github.com/gethamster/adam
[releases]: https://github.com/gethamster/adam/releases/latest
[discussions]: https://github.com/gethamster/adam/discussions
[issues]: https://github.com/gethamster/adam/issues
[hamster-oss]: https://github.com/gethamster/oss-system
[openshell]: https://github.com/gethamster/oss-openshell
[microvm]: https://github.com/gethamster/oss-openshell-kata
