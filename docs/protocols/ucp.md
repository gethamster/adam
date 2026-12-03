---
title: "Universal Commerce Protocol (UCP)"
description: "Serve a UCP profile at /.well-known/ucp from a custom adam channel."
---

The [Universal Commerce Protocol](https://ucp.dev/) (UCP) is an open standard for agentic
commerce. A business declares its UCP support by serving a JSON **profile** from the
`/.well-known/ucp` path — a document listing the spec versions it supports, its services and
capabilities, its payment handlers, and the public keys agents use to verify signed responses.

UCP is a plain HTTP/JSON standard with no adam-specific runtime support beyond "serve some JSON at
a well-known path with the right headers" — the whole feature is an ordinary custom channel, the
same mechanism [Custom channels](../channels/custom.md) documents generally. With adam, you support
UCP in three steps:

1. [Author the profile](#author-the-profile)
2. [Serve it from a channel](#serve-it-from-a-channel)
3. [Add your commerce endpoints](#add-your-commerce-endpoints)

## Author the profile

Your profile is a plain JSON value that follows the [UCP spec](https://ucp.dev/): `version`,
`services`, `payment_handlers`, and `capabilities` of your business, plus `signing_keys`, the
public keys agents use to verify your business's signed messages:

```rust
use adam::serde_json::json;

fn ucp_profile() -> adam::JsonValue {
    json!({
        "ucp": {
            "version": "2026-04-08",
            "services": {
                "dev.ucp.shopping": [{
                    "version": "2026-04-08",
                    "spec": "https://ucp.dev/2026-04-08/specification/overview",
                    "transport": "rest",
                    "schema": "https://ucp.dev/2026-04-08/services/shopping/rest.openapi.json",
                    "endpoint": "https://your_deployment_url_here/ucp/shopping",
                }],
            },
            "capabilities": {
                "dev.ucp.shopping.checkout": [{
                    "version": "2026-04-08",
                    "spec": "https://ucp.dev/2026-04-08/specification/checkout",
                    "schema": "https://ucp.dev/2026-04-08/schemas/shopping/checkout.json",
                }],
            },
        },
        "signing_keys": [{
            "kid": "business_2025",
            "kty": "EC",
            "crv": "P-256",
            "x": "...",
            "y": "...",
            "use": "sig",
            "alg": "ES256",
        }],
    })
}
```

(Full compiled source: `docs/snippets/src/protocols/ucp.rs`, function `ucp_profile`. Real profiles
are produced by the author — this is illustrative, matching eve's example profile field for
field.)

## Serve it from a channel

Serve the profile from `/.well-known/ucp`. adam has no `channel!` macro yet (see
[Reference: Rust API](../reference/rust-api.md)), so — like every custom channel today — this is the
generic `adam::export!` escape hatch wrapping `adam::channel::define_channel::define_channel`,
exactly as `e2e/fixtures/hello/agent/channels/webhook.rs` does:

```rust
use adam::channel::ChannelCors;
use adam::channel::define_channel::{ChannelDefinition, define_channel};
use adam::channel::http::ChannelResponse;
use adam::channel::routes::get;

/// `agent/channels/ucp.rs`
pub fn ucp_channel_export() -> adam::Export {
    define_channel(
        ChannelDefinition::<()>::new(vec![get("/.well-known/ucp", |_request, _args| async {
            Ok(ChannelResponse::ok_json(&ucp_profile())
                .with_header("cache-control", "public, max-age=300"))
        })])
        // eve's `cors: true` is `ChannelCors::Enabled(true)` here — suits public discovery
        // metadata; pass `ChannelCors::Options(..)` to narrow origins instead.
        .cors(ChannelCors::Enabled(true)),
    )
    .into_export()
}
```

- **Caching**: the spec requires `public` and a `max-age` of at least 60 seconds, and forbids
  `private`, `no-store`, and `no-cache`. See
  [Profile Requirements](https://ucp.dev/2026-04-08/specification/overview#hosting).
- **CORS**: `ChannelCors::Enabled(true)` suits public discovery metadata. Pass
  `ChannelCors::Options(..)` to narrow origins — see [Custom channels](../channels/custom.md#cors).
- **HTTPS, no redirects**: the spec requires HTTPS and forbids 3xx responses on the profile
  endpoint.

## Add your commerce endpoints

The URLs in `services[].endpoint` must point at endpoints you serve. Use another custom channel
for these:

```rust
use adam::channel::define_channel::{ChannelDefinition, define_channel};
use adam::channel::http::ChannelResponse;
use adam::channel::routes::post;
use adam::serde_json::json;

/// `agent/channels/ucp-shopping.rs`
pub fn ucp_shopping_channel_export() -> adam::Export {
    define_channel(ChannelDefinition::<()>::new(vec![post(
        "/ucp/shopping/checkout-sessions",
        |request, _args| async move {
            let _body: adam::JsonValue = request.json().unwrap_or(json!({}));
            Ok(ChannelResponse::ok_json(&json!({
                "ucp": {
                    "version": "2026-04-08",
                    "capabilities": {
                        "dev.ucp.shopping.checkout": [{ "version": "2026-04-08" }],
                    },
                },
                "id": "checkout_123",
                "status": "incomplete",
            })))
        },
    )]))
    .into_export()
}
```

(Full compiled source: `docs/snippets/src/protocols/ucp.rs`, function
`ucp_shopping_channel_export`.)

Routes are relative to the `endpoint` base in your profile, per the service's OpenAPI schema. Keep
them in sync with the paths you mount here. Every UCP response carries the `ucp` envelope with the
negotiated version and the capabilities active for that response.

## Verify

Start the dev server with `adam dev` and fetch the well-known document locally:

```bash
curl -i http://localhost:3000/.well-known/ucp
```

Then fetch it from your deployment:

```bash
curl -i https://your_deployment_url_here/.well-known/ucp
```

Expect a `200` with the profile JSON:

```http
HTTP/1.1 200 OK
content-type: application/json
cache-control: public, max-age=300
```

## What's not covered

Commerce operation semantics are author-owned: the checkout, cart, and order state machines;
payment-handler execution; and request signing and verification.

## Read next

- [Channels overview](../channels/overview.md): the channel contract this builds on.
- [Custom channels](../channels/custom.md): the route helpers, CORS, and metadata this page uses.
