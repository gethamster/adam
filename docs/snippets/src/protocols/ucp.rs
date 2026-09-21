//! Backing code for `docs/protocols/ucp.md`.
//!
//! Serves a UCP profile from `/.well-known/ucp` using the same generic `adam::export!` +
//! `define_channel` pattern `e2e/fixtures/hello/agent/channels/webhook.rs` uses (adam has no
//! `channel!` macro yet — see `docs/reference/rust-api.md`).

use adam::channel::ChannelCors;
use adam::channel::define_channel::{ChannelDefinition, define_channel};
use adam::channel::http::ChannelResponse;
use adam::channel::routes::get;
use adam::serde_json::json;

/// A minimal UCP profile, in the shape the UCP spec (<https://ucp.dev/>) requires: a `ucp` block
/// naming supported services and capabilities, plus `signing_keys` for response verification.
/// Real profiles are produced by the author, not hardcoded like this — this is illustrative.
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

/// `agent/channels/ucp.rs`: serves the profile at the well-known UCP discovery path. The spec
/// requires `public` caching with a `max-age` of at least 60 seconds, forbids `private`/
/// `no-store`/`no-cache`, and requires HTTPS with no redirects on this endpoint.
pub fn ucp_channel_export() -> adam::Export {
    define_channel(
        ChannelDefinition::<()>::new(vec![get("/.well-known/ucp", |_request, _args| async {
            Ok(ChannelResponse::ok_json(&ucp_profile())
                .with_header("cache-control", "public, max-age=300"))
        })])
        // eve's `cors: true` is `ChannelCors::Enabled(true)` here — suits public discovery
        // metadata; pass `ChannelCors::Options(..)` (see the `webhook.rs` fixture) to narrow
        // origins instead.
        .cors(ChannelCors::Enabled(true)),
    )
    .into_export()
}

/// `agent/channels/ucp-shopping.rs`: a commerce endpoint the profile's `services[].endpoint`
/// points at. Every UCP response carries the `ucp` envelope with the negotiated version and the
/// capabilities active for that response; checkout/cart/order semantics are author-owned.
pub fn ucp_shopping_channel_export() -> adam::Export {
    define_channel(ChannelDefinition::<()>::new(vec![
        adam::channel::routes::post(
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
        ),
    ]))
    .into_export()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_export() {
        assert!(matches!(ucp_channel_export(), adam::Export::Channel(_)));
        assert!(matches!(
            ucp_shopping_channel_export(),
            adam::Export::Channel(_)
        ));
    }
}
