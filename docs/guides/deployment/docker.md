---
title: "Docker"
description: "Package an adam agent as a container image. Replaces eve's Vercel deployment page — adam has no Vercel target."
---

adam has no managed deploy target (no Vercel, no hosted build service) — you build a container
image yourself from the compiled binary and run it wherever you run containers. This page covers
the pattern; there is no `adam` CLI command that does this for you yet (`adam-setup`'s deploy-target
flows, including a docker target, are designed per the project plan but not implemented — see
[CLI reference](../../reference/cli.md)).

Don't confuse this with `sandbox/Dockerfile` in the adam repo, which builds the
**sandbox backend's** base image (what the `docker` sandbox backend runs shell commands inside —
see [Sandbox](../../sandbox.md)), not the agent application itself. This page is about the container
that runs the agent binary's `serve` process.

## Build the image

A standard multi-stage Rust build Dockerfile works — adam has no special build-output format to
target (see [Deployment overview](./overview.md)):

A generated project depends on adam's crates through git dependencies on the private
`gethamster/adam` repository, so the build stage needs a GitHub token with read access. Pass it as
a BuildKit secret so it is only visible to the `RUN` that fetches crates and never lands in a
layer (this is what the `Dockerfile` `adam deploy` generates does; build it with
`GITHUB_TOKEN=... docker build --secret id=github_token,env=GITHUB_TOKEN .`):

```dockerfile
# syntax=docker/dockerfile:1
FROM rust:1 AS build
WORKDIR /app
ENV CARGO_NET_GIT_FETCH_WITH_CLI=true
COPY . .
RUN --mount=type=secret,id=github_token,required=false \
    if [ -s /run/secrets/github_token ]; then \
      export GIT_CONFIG_COUNT=1 \
        GIT_CONFIG_KEY_0="url.https://x-access-token:$(cat /run/secrets/github_token)@github.com/.insteadOf" \
        GIT_CONFIG_VALUE_0="https://github.com/"; \
    fi \
 && cargo build --release --bin my-agent

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/target/release/my-agent /usr/local/bin/my-agent
EXPOSE 3000
ENTRYPOINT ["my-agent", "serve", "--bind", "0.0.0.0:3000"]
```

Run `adam build --release` locally (or inside the build stage, equivalently) to freeze the
compiled manifest under `.adam/` before packaging, if your deployment expects that artifact to
exist ahead of the first `serve` invocation rather than being computed at container startup —
check `crates/adam/src/serve.rs` for whether `serve` freezes the manifest itself on boot when
`.adam/compile/` is missing (see [Project structure](../../concepts/project-structure.md) for the
two-tier compilation model this depends on).

## Persist durable state

Mount a volume for `adam-workflow`'s SQLite store (see
[Self-hosting: persist workflow state](./self-hosting.md#persist-workflow-state)) so runs survive
container replacement:

```bash
docker run -v adam-data:/data -e ADAM_DATA_DIR=/data -p 3000:3000 my-agent
```

(The exact environment variable/flag for the store path is unverified here — confirm against
`crates/adam-workflow/src/` and `crates/adam/src/serve.rs` before relying on `ADAM_DATA_DIR`
specifically.)

## Credentials and networking

Pass model provider API keys and any tool/connection secrets as container environment variables or
mounted secrets — never bake them into the image. Configure production route auth (see
[Auth & route protection](../auth-and-route-protection.md)) before exposing the container publicly.
Terminate TLS at your load balancer or reverse proxy in front of the container, the same as any
other containerized HTTP service.

## What to read next

- [Deployment overview](./overview.md): the shared pre-production checklist.
- [Self-hosting](./self-hosting.md): running the binary directly, without a container.
- [Sandbox](../../sandbox.md): the *separate* `sandbox/Dockerfile` base image for the `docker` sandbox backend.
