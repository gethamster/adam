//! Serves the fixture-owned Swagger 2.0 Petstore document and its one operation's data
//! (`agent/channels/petstore.ts`).
//!
//! This is *not* eve's `channels/eve.ts` local-dev-auth-workaround shape (see
//! `e2e/fixtures/agent-channels/agent/channels/target.rs` for a discussion of that pattern) — it
//! adds real behavior: two plain `GET` routes the fixture's own OpenAPI connections
//! (`agent/connections/petstore.rs`, `agent/connections/petstore-approval.rs`) call over real
//! HTTP via `crate::support::petstore::petstore_base_url()`, so the fixture serves its own API
//! instead of needing a separate in-test HTTP server.

use adam::channel::{ChannelDefinition, ChannelResponse, define_channel, get};
use adam::serde_json::json;

use crate::support::petstore::PETSTORE_SPEC;

adam::export!(
    define_channel(ChannelDefinition::<()>::new(vec![
        get("/fixture-petstore/swagger", |_request, _args| async {
            Ok(ChannelResponse::ok_json(&*PETSTORE_SPEC))
        }),
        get("/fixture-petstore/store/inventory", |_request, _args| async {
            Ok(ChannelResponse::ok_json(&json!({
                "available": 7,
                "pending": 2,
                "sold": 3,
            })))
        }),
    ]))
    .into_export()
);
