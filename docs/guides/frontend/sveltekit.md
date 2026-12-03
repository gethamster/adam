---
title: "SvelteKit"
description: "No adam equivalent — see Frontend overview for the actual embedding story."
---

eve's `eve/sveltekit` package spawns or discovers a sibling eve process and configures a Vite
dev-server proxy rule to reach it, the same pattern as `eve/nuxt`. adam has no framework-specific
adapter package for SvelteKit: there is no Rust/WASM SvelteKit integration. Run adam as a separate
service fronted by your own reverse proxy, or mount it directly with `adam-axum` if your host
application is itself written in Rust (see [Frontend overview](./overview.md)).

## What to read next

- [Frontend overview](./overview.md): the real mounting and driving story.
- [Self-hosting](../deployment/self-hosting.md#add-a-peer-frontend): running adam alongside a separate frontend service.
