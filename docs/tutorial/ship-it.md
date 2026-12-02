---
title: "Ship It"
description: "Part 8 of the Build an Agent tutorial. Replace placeholder_auth and deploy a private, single-user version."
---

The analytics assistant has been running against `curl`/the Client SDK. Now lock it down and
deploy a private, single-user version. This example protects the sample app with a username and
password. It does not require another authentication service.

## About a web dashboard

eve's version of this step adds a generated Next.js chat dashboard (`eve add channel/web`) driven
by `useEveAgent`. adam has neither piece yet: no registry-installable web app scaffold, and no
`useEveAgent`-equivalent browser hook (see [Frontend](../guides/frontend/overview.md)). If you need a
UI today, drive the deployed agent from your own frontend against `/eve/v1/*` directly (the wire
protocol is unchanged from eve — see
[Sessions, runs & streaming](../concepts/sessions-runs-and-streaming.md)), or build a server-rendered
UI with [the Client SDK](../guides/client/overview.md). The rest of this step — locking down auth and
deploying — applies regardless of what renders the chat.

## Replace `placeholder_auth`

The scaffold's channel ships with `placeholder_auth()`, which rejects unauthenticated production
requests. Replace it with a verifier that checks credentials on every request. Never return a
fixed user without checking the request.

Use `http_basic()` (`adam-channel-auth`, already covered in
[Auth & route protection](../guides/auth-and-route-protection.md#custom-verifiers)), extended to
stamp the `growth` team attribute this tutorial's playbook resolver reads:

```rust title="agent/lib/auth.rs"
use adam_channel::http::ChannelRequest;
use adam::channels::auth::{AuthFn, HttpBasicAuthOptions, HttpBasicCredentials, http_basic, with_auth_challenges};
use adam_protocol::SessionAuthContext;
use std::collections::BTreeMap;

pub fn app_auth() -> AuthFn {
    let username = std::env::var("ANALYTICS_USERNAME").unwrap_or_default();
    let password = std::env::var("ANALYTICS_PASSWORD").unwrap_or_default();
    let inner = http_basic(
        HttpBasicCredentials { username, password },
        HttpBasicAuthOptions { realm: Some("analytics".to_string()) },
    );
    // Wrap the verified auth with the team attribute the playbook resolver reads.
    AuthFn::new(move |request: ChannelRequest| {
        let inner = inner.clone();
        async move {
            let Some(auth) = inner.call(request).await? else {
                return Ok(None);
            };
            Ok(Some(SessionAuthContext {
                attributes: BTreeMap::from([(
                    "team".to_string(),
                    adam_protocol::AuthAttributeValue::One("growth".to_string()),
                )]),
                issuer: Some("analytics-tutorial".to_string()),
                ..auth
            }))
        }
    })
}
```

(Illustrative — `http_basic()`'s real signature is verified (see
[Auth & route protection](../guides/auth-and-route-protection.md#custom-verifiers)); the wrapping
closure here, and whether `AuthFn` is `Clone` and `SessionAuthContext` supports struct-update
syntax, should be confirmed against `crates/adam-channel-auth/src/auth.rs` before relying on this
verbatim.)

Replace `agent/channels/eve.rs`, removing the earlier dev-only `dev_team()` entry from
[Team playbooks](./team-playbooks.md). The eve channel checks `app_auth()` for session creation,
messages, controls, and streams; `local_dev()` preserves local development access:

```rust title="agent/channels/eve.rs"
use adam::channels::auth::local_dev;
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::EveChannelInput;
use crate::lib::auth::app_auth;

adam::export!(eve_channel(EveChannelInput::new(vec![app_auth(), local_dev()])).into_export());
```

The verified username becomes the user principal. The `growth` team selects the sample playbook
from [Team playbooks](./team-playbooks.md). Keep these credentials private to one person. A shared
password does not give each person a separate identity or isolated sessions. For a multi-user app,
use a real session provider and enforce
[session ownership](../guides/auth-and-route-protection.md#what-reaches-ctxsessionauth).

Keep the auth module server-side: never put the password in client-side code or an environment
variable your frontend bundles. Use HTTPS for deployed HTTP Basic authentication.

## Deploy

adam has no managed deploy target — see [Deployment](../guides/deployment/overview.md). Set
`ANALYTICS_USERNAME` and `ANALYTICS_PASSWORD` as environment variables (or mounted secrets) in
whatever platform you deploy to, alongside your model credential:

```bash
adam build --release
ANALYTICS_USERNAME=... ANALYTICS_PASSWORD=... ./target/release/analytics-assistant serve --bind 0.0.0.0:3000
```

Or package it as a container — see [Docker](../guides/deployment/docker.md).

Open the deployment's health route and confirm auth is enforced:

```bash
curl https://your-analytics-app.example.com/eve/v1/health
curl -i -X POST https://your-analytics-app.example.com/eve/v1/session   # expect 401 without credentials
curl -i -X POST https://your-analytics-app.example.com/eve/v1/session \
  -u "$ANALYTICS_USERNAME:$ANALYTICS_PASSWORD"                          # expect 202
```

A `POST /eve/v1/session` request without credentials must return `401`.

The private assistant queries the sample data, runs analysis in a sandbox, charts the results,
remembers definitions, loads the Growth playbook, and asks before an expensive query.

## What you learned

Across the eight steps you built and shipped one agent, and along the way you used:

- **Tools** to give the model typed actions (`run_sql`, `chart_series`, `define_metric`).
- **The sandbox** to compute and chart beyond SQL in an isolated `/workspace`.
- **State** (a context key) to remember the team's glossary across turns.
- **Dynamic skills** (`dynamic!`) to load the right team playbook per caller.
- **Human-in-the-loop** approval (`approval`) to gate expensive queries.
- **Channel auth** to turn a request into an authenticated principal.
- **Deployment** as a self-hosted binary, with the runtime behind your own infrastructure.

## Next steps

- [Connect a warehouse](./connect-a-warehouse.md) when you have a data service to use in place of the sample dataset.
- [MCP connections](../connections/mcp.md) for tool allowlists and per-connection approval.
- [Sandbox](../sandbox.md) for backends, lifecycle, and network policy.
- [Dynamic capabilities](../guides/dynamic-capabilities.md) for schema-derived dynamic tools and other resolvers on this same example.
- [Authentication](../guides/auth-and-route-protection.md) for production auth patterns.

Learn more: [Frontend](../guides/frontend/overview.md) · [Authentication](../guides/auth-and-route-protection.md) · [Deployment](../guides/deployment/overview.md)
