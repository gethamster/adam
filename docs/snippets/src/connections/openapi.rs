//! Backing code for `docs/connections/openapi.md`.

use std::sync::Arc;

use adam_connections::definitions::openapi::define_openapi_connection;
use adam_definitions::connection::{
    ConnectionDefinition, OpenApiConnectionDefinition, OpenApiSpecSource, ToolFilter,
};

/// `agent/connections/petstore.rs`: a spec fetched by URL, filtered to two operations.
pub fn petstore_connection() -> Arc<ConnectionDefinition> {
    define_openapi_connection(OpenApiConnectionDefinition {
        spec: OpenApiSpecSource::Url(
            "https://petstore3.swagger.io/api/v3/openapi.json".to_string(),
        ),
        base_url: None,
        description: "Pet store inventory and orders.".to_string(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        operations: Some(ToolFilter::Allow(vec![
            "getInventory".to_string(),
            "placeOrder".to_string(),
        ])),
    })
}

/// `agent/connections/crm.rs`: `base_url` pinned separately from the spec document.
pub fn crm_connection() -> Arc<ConnectionDefinition> {
    define_openapi_connection(OpenApiConnectionDefinition {
        spec: OpenApiSpecSource::Url("https://api.example.com/openapi.json".to_string()),
        base_url: Some("https://api.example.com".to_string()),
        description: "CRM accounts, contacts, and opportunities.".to_string(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        operations: None,
    })
}

/// `agent/connections/cart.rs`: an inline OpenAPI document with a path parameter, instead of a
/// fetched URL — useful for small hand-authored contracts pinned in source control.
pub fn cart_connection() -> Arc<ConnectionDefinition> {
    let spec = adam::serde_json::json!({
        "openapi": "3.0.3",
        "info": { "title": "Cart API", "version": "1.0.0" },
        "paths": {
            "/api/{cartId}/items/{itemId}": {
                "get": {
                    "operationId": "getCartItem",
                    "parameters": [
                        { "name": "cartId", "in": "path", "required": true, "schema": { "type": "string" } },
                        { "name": "itemId", "in": "path", "required": true, "schema": { "type": "string" } },
                    ],
                    "responses": { "200": { "description": "OK" } },
                },
            },
        },
    });

    define_openapi_connection(OpenApiConnectionDefinition {
        spec: OpenApiSpecSource::Inline(spec),
        base_url: Some("https://api.example.com".to_string()),
        description: "Cart and checkout API.".to_string(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        operations: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connections_build() {
        assert!(matches!(
            *petstore_connection(),
            ConnectionDefinition::OpenApi(_)
        ));
        assert!(matches!(
            *crm_connection(),
            ConnectionDefinition::OpenApi(_)
        ));
        assert!(matches!(
            *cart_connection(),
            ConnectionDefinition::OpenApi(_)
        ));
    }
}
