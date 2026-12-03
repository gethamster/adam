---
title: "Overview"
description: "adam-client: a typed Rust client for scripts, server-to-server calls, evals, and custom UIs."
---

`adam-client` (ported from eve's `client/client.ts`/`sessions.ts`, the `eve/client` entrypoint)
wraps the `/eve/v1/*` HTTP surface described in
[Sessions, runs & streaming](../../concepts/sessions-runs-and-streaming.md) in a typed Rust client, so
you don't hand-roll the POST-and-NDJSON-stream loop. Use it for scripts, server-to-server calls,
evals, tests, and custom UIs — adam has no browser-side hook yet (see
[Frontend](../frontend/overview.md)), so this is the primary way to drive an agent from your own
code today.

## Create a client

A `Client` binds one host, auth policy, and header policy:

```rust
use adam_client::client::Client;
use adam_client::types::ClientOptions;

let client = Client::new(ClientOptions::new("http://127.0.0.1:3000"));
```

(Compiled version: `docs/snippets/src/guides/client/overview.rs`, function `build_client`.)

### Auth and headers

Bearer auth resolves before every HTTP call, including stream reconnects:

```rust
use std::sync::Arc;
use adam_client::types::{ClientAuth, ClientOptions, TokenValue};

let mut options = ClientOptions::new("https://agent.example.com");
options.auth = Some(ClientAuth::Bearer(TokenValue::Resolver(Arc::new(|| {
    Box::pin(async { std::env::var("AGENT_ACCESS_TOKEN").unwrap_or_default() })
}))));
let client = Client::new(options);
```

(Compiled version: `docs/snippets/src/guides/client/overview.rs`, function
`client_with_bearer_auth`.)

`ClientAuth::Basic { username, password }` supports a rotating password the same way, and
`options.headers` (`HeadersValue::Resolver`) adds route-specific headers such as bypass tokens or
tenant hints — set `options.redirect = Some(RedirectPolicy::Manual)` on credential-bearing clients
so the transport cannot forward custom authorization headers to another origin. See
`docs/snippets/src/guides/client/overview.rs`, functions `client_with_basic_auth` and
`client_with_custom_headers`.

### Testing without a live server

`Client::with_transport` swaps in a scripted transport instead of the real `reqwest`-backed one
`Client::new` uses — the same seam `adam-client`'s own unit tests use, and every sample on this
page and the rest of the client guide is exercised against it for real rather than merely
asserted in prose:

```rust
use adam_client::clock::TokioSleeper;
use adam_client::transport::ScriptedTransport;

let client = Client::with_transport(
    ClientOptions::new("https://agent.example.com"),
    Arc::new(ScriptedTransport::new(vec![/* ScriptedResponse::json(..) / ::ndjson(..) */])),
    Arc::new(TokioSleeper),
);
```

## Check health before creating a session

`client.health()` fails early before creating a session (`GET /eve/v1/health`):

```rust
let health = client.health().await?;
assert!(health.ok());
```

(Compiled version: `docs/snippets/src/guides/client/overview.rs`, test `health_reports_ready`.)

## Sessions

`client.sessions` is the entry point for durable sessions:

- `client.sessions.create(message, options)` creates a session and starts its first turn in one
  call — always with a message, unlike eve's `client.sessions.create()` with no argument.
- `client.sessions.prewarm(options)` parks a session before its first turn (adam's name for eve's
  message-free `create()` — since `create` always takes a message in adam, the park-before-first-
  message case gets its own method):

```rust
let session = client.sessions.prewarm(Default::default()).await?;
assert_eq!(session.state().stream_index, 0);
```

(Compiled version: `docs/snippets/src/guides/client/overview.rs`, test
`prewarm_parks_a_session_before_its_first_turn`.)

- `client.sessions.attach(session_id, stream_index)` performs no I/O; it targets a known durable
  session ID:

```rust
let session = client.sessions.attach("wrun_A", Some(12))?;
assert_eq!(session.session_id(), "wrun_A");
```

(Compiled version: `docs/snippets/src/guides/client/overview.rs`, test
`attach_targets_a_known_session_without_a_request`.)

A client can own many independent fixed sessions at once; each `create()` call gets its own
session ID and stream cursor from the same shared `Client`:

```rust
let (alice, bob) = tokio::join!(
    client.sessions.create(UserContent::text("Summarize account A."), Default::default()),
    client.sessions.create(UserContent::text("Summarize account B."), Default::default()),
);
```

(Compiled version: `docs/snippets/src/guides/client/overview.rs`, function
`summarize_two_accounts`.)

## What to read next

- [Messages](./messages.md): sending turns, attachments, and answering pending input.
- [Streaming](./streaming.md): cancel/compact/clear, live events vs. aggregation, reconnects.
- [Continuations](./continuations.md): the `ClientSession` cursor and resuming a saved session.
- [Output schema](./output-schema.md): typed structured results with `result::<T>()`.
