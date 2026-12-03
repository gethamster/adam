---
title: "Overview"
description: "Embed an adam agent inside an existing web application, or drive it from your own Rust code."
---

eve is frontend-agnostic: separate npm packages (`eve/next`, `eve/nuxt`, `eve/sveltekit`) spawn or
discover a sibling eve process and configure the host framework's dev-server proxy, while
`eve/react`/`eve/vue`/`eve/svelte` give the browser side a `useEveAgent()` hook.

adam collapses this into one story, because an adam agent embedded in a host app is the *same
process* as the host, not a subprocess to proxy to (decision 12 in the project plan): **mount**
with `adam-axum`, **drive** with `adam-client`. There is no client-side JS/WASM binding yet (no
`adam-web`, no React/Vue/Svelte hooks) — say so plainly if you're evaluating adam for a project
that needs one today.

## Mount adam inside an existing app

`adam-axum` (`crates/adam-axum/src/{router,nest,service}.rs`) resolves an already-configured
`adam_host::HostConfig` into a plain `axum::Router` your app nests or wraps:

```rust
use adam_axum::router::router;
use adam_axum::nest::nest_at;

// `config` is an `adam_host::HostConfig` — typically built alongside the rest of your agent
// binary's startup, the way `crates/adam/src/serve.rs` does for a standalone deployment.
let adam_router = router(config).await?;

// Mount at a path prefix inside a larger app router:
let app = nest_at("/agent", adam_router);

// Or merge at the application's own root:
let app = nest_at("/", adam_router);
```

`nest_at("", inner)`/`nest_at("/", inner)` merge at the application's own root (axum's own
`Router::nest` rejects an empty/root prefix, so this case is handled specially); any other prefix
nests normally. `nest_onto(outer, mount_path, inner)` does the same onto a router you already
have, for an embedder that wants to add adam's routes alongside its own in one call.

For a framework that programs against a generic `tower::Service` instead of `axum::Router`
directly (a raw `tower`/`hyper` server, or a host framework whose own router type only knows how
to delegate to a boxed service), `adam_axum::service::into_tower_service(router)` boxes the router
into a type-erased, cloneable service — the in-process substitute for what eve's dev-server proxy
rule accomplished for each framework:

```rust
use adam_axum::service::into_tower_service;

let service = into_tower_service(adam_router);
```

Either way, adam's route shapes (`/eve/v1/*`) and leased NDJSON streaming semantics
(`adam_host::build_router`) come along unchanged — mounting adds no request handling of its own,
only composition.

## Drive the agent from your own code

For the browser-facing half of what eve's `useEveAgent()` gives a React/Vue/Svelte component —
sending messages, reading the streamed message tree, answering HITL prompts — use
[the Client SDK](../client/overview.md) (`adam-client`) from your own Rust server code today. There is
no adam-side JS/WASM client, so a genuinely browser-native chat UI currently means either:

- driving `/eve/v1/*` directly from your frontend's own HTTP/fetch code (the wire protocol is
  documented in full at [Sessions, runs & streaming](../../concepts/sessions-runs-and-streaming.md)),
  or
- keeping the UI logic server-side (a Rust web app using `adam-client` to talk to the mounted
  agent, rendering HTML/state to the browser conventionally).

## Pending input controls

Keep approval, question, and session-limit controls associated with their original request ID.
`ClientInputResponded` reports submission; the default reducer keeps the request pending until
`input.resolved` or `approval.settled` confirms the server decision. Disable existing response
controls while `EveAgentStoreStatus` is `Submitted`, `Streaming`, or `Resuming`, then re-enable
an unresolved request when the store returns to `Ready`. A refused approval remains answerable.

## What to read next

- [Client SDK](../client/overview.md): the full `adam-client` API this page's "drive" half builds on.
- [Sessions, runs & streaming](../../concepts/sessions-runs-and-streaming.md): the wire protocol if you drive `/eve/v1/*` directly.
- [The eve channel](../../channels/eve.md#cors): CORS configuration for a browser-originated client.
