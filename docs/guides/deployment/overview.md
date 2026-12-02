---
title: "Overview"
description: "Prepare an adam agent for production: a single self-hosted binary, by design."
---

> eve's `vercel.mdx` deployment page has no adam equivalent — adam has no Vercel deploy target, by
> design (the project plan drops the Vercel dependency entirely). It is replaced by
> [Docker](./docker.md), covering adam's actual self-hosted single-binary story.

adam is a single static binary plus its SQLite execution journal;
there is no separate build-output format per platform the way eve chooses between Vercel Build
Output and a Nitro Node server. Your deployment strategy is really just "where does this binary
run and what does it use for durable storage" — the agent's filesystem-based configuration is
portable across every choice.

## Prepare for production

Every production deployment must satisfy the same runtime requirements:

1. Run `adam build --release` to compile the agent and freeze its compiled manifest.
2. Provide a model credential and any secrets required by tools, connections, and route
   authentication.
3. Replace `placeholder_auth()` with a production route policy before accepting traffic — see
   [the eve channel](../../channels/eve.md#authentication).
4. Put the SQLite journal (`ADAM_DB`) on storage that lives as long as the host needs in-progress
   runs to survive, and select a sandbox backend that matches the host.
5. Verify the health route and complete a real agent turn.

`adam link` records a Docker or systemd target for the directory, and `adam deploy` (or `/deploy`
in the terminal UI) builds the release binary locally and hands off to `docker build` or
`systemctl` rather than starting a system service on your behalf; see
[`adam deploy`](../../reference/cli.md#adam-deploy). You can also run the steps above by hand.

`adam build` always writes compiler artifacts under `.adam/` (`.adam/discovery/`, `.adam/compile/`
— see [Project Structure](../../concepts/project-structure.md)). There is no separate per-platform
build-output directory to choose between; `--release` controls the Cargo profile, not the output
shape.

## Configure credentials

Keep credentials in your deployment environment or secret manager. Don't include them in source
or compiled artifacts.

Your model configuration determines the required credential. A bare model ID string resolves
through the configured gateway/catalog; a direct provider helper
(`adam::models::anthropic`/`openai`/`gateway`/`ollama`) reads its own environment variable (e.g.
`ANTHROPIC_API_KEY`). See [Agents](../../agent-config.md#set-the-model) for both forms — adam has no
built-in AI Gateway default the way eve does, since there's no Vercel dependency; every model path
is either a catalog id or one of these explicit helpers.

Configure production route authentication separately from model access. The default policy
rejects non-dev-server traffic in production. See
[Auth & route protection](../auth-and-route-protection.md) for the available policies and secret
requirements.

## Verify the deployment

Check the public health route first:

```bash
curl https://your-agent.example.com/eve/v1/health
```

adam has no `adam dev <url>` remote-connect mode wired up yet (see [Terminal UI](../dev-tui.md)); use
[the Client SDK](../client/overview.md) or `curl` to send a real turn against the deployed URL until
that lands.

## Continue with a deployment guide

- [Docker](./docker.md): the self-hosted single-binary + SQLite deploy story.
- [Self-hosting](./self-hosting.md): running the binary directly with your own process manager,
  proxy, and durable storage.
- [Frontend](../frontend/overview.md): mounting adam inside an existing web app with `adam-axum`.
