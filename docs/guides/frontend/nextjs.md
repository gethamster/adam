---
title: "Next.js"
description: "No adam equivalent — see Frontend overview for the actual embedding story."
---

eve's `eve/next` package spawns or discovers a sibling eve process and configures Next.js
`rewrites()` to proxy `/eve/v1/**` to it. adam has no framework-specific adapter package: there is
no Rust/WASM Next.js integration, and mounting adam alongside a Next.js app means running them as
two separate services (adam has no Node.js runtime to embed into) fronted by your own reverse
proxy or gateway, the same way you'd front any two independent backend services.

See [Frontend overview](./overview.md) for what does exist today — mounting adam inside a Rust host
app with `adam-axum`, or driving it as a standalone service from `adam-client` — and
[Self-hosting: add a peer frontend](../deployment/self-hosting.md#add-a-peer-frontend) for the
multi-service deployment shape this implies.

## What to read next

- [Frontend overview](./overview.md): the real mounting and driving story.
- [Self-hosting](../deployment/self-hosting.md#add-a-peer-frontend): running adam alongside a separate frontend service.
