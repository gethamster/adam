---
title: "Nuxt"
description: "No adam equivalent — see Frontend overview for the actual embedding story."
---

eve's `eve/nuxt` package spawns or discovers a sibling eve process and configures a Vite dev-server
proxy rule to reach it. adam has no framework-specific adapter package for Nuxt: there is no
Rust/WASM Nuxt integration. Run adam as a separate service fronted by your own reverse proxy, or —
if your host application is itself written in Rust rather than Nuxt — mount adam directly with
`adam-axum` (see [Frontend overview](./overview.md)).

## What to read next

- [Frontend overview](./overview.md): the real mounting and driving story.
- [Self-hosting](../deployment/self-hosting.md#add-a-peer-frontend): running adam alongside a separate frontend service.
