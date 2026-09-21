//! The fixture-owned Swagger 2.0 Petstore document and its base URL (`petstore.ts`).
//!
//! eve serves this document from the same Next.js deployment the agent itself runs in
//! (`petstoreBaseUrl()` reads `VERCEL_URL`/`WORKFLOW_LOCAL_BASE_URL`) and points
//! `agent/connections/petstore.ts`/`petstore-approval.ts` at it. adam's analog is
//! `ADAM_LOCAL_BASE_URL`: `crates/adam-host/src/serve.rs` stamps it once the listener is bound,
//! and `crates/adam-evals/src/spawn.rs` sets it on a spawned eval target before starting it (see
//! `e2e/fixtures/agent-basic-runtime/agent/tools/call_child.rs` for the same seam). The routes
//! that actually serve this document live in `agent/channels/petstore.rs`, on the very same
//! running server.

use std::sync::LazyLock;

use adam::serde_json::{Value, json};

/// The Swagger 2.0 document, with one operation: `getInventory`.
pub static PETSTORE_SPEC: LazyLock<Value> = LazyLock::new(|| {
    json!({
        "swagger": "2.0",
        "info": { "title": "Sample Petstore", "version": "1.0.0" },
        "produces": ["application/json"],
        "paths": {
            "/store/inventory": {
                "get": {
                    "operationId": "getInventory",
                    "summary": "Return inventory counts by pet status.",
                    "responses": {
                        "200": {
                            "description": "Inventory counts.",
                            "schema": {
                                "type": "object",
                                "additionalProperties": { "type": "integer" },
                            },
                        },
                    },
                },
            },
        },
    })
});

/// The fixture's own base URL for the `/fixture-petstore/*` routes (`petstoreBaseUrl()`).
///
/// The workspace's `clippy::disallowed_methods` lint bans a raw `std::env::var` read inside a
/// durable workflow body (non-deterministic on replay). This read is allowed for the same reason
/// `e2e/fixtures/agent-workflow-tools/src/support/fake_service.rs` gives for its own: the value
/// is fixed for the life of the process (the spawner sets it before the server starts), not live
/// external state, so it replays identically every time.
#[allow(clippy::disallowed_methods)]
pub fn petstore_base_url() -> String {
    let origin = std::env::var("ADAM_LOCAL_BASE_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:3000".to_string());
    format!("{}/fixture-petstore", origin.trim_end_matches('/'))
}
