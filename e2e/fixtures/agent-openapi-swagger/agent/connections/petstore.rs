//! A session-scoped OpenAPI connection over a fixture-owned Swagger 2.0 document
//! (`agent/connections/petstore.ts`). Served by `agent/channels/petstore.rs`, on this same
//! running server.

adam::dynamic!(connections resolve_petstore);

async fn resolve_petstore(
    _ctx: adam::DynamicResolveContext,
) -> Result<adam::DynamicConnectionResult, anyhow::Error> {
    let base_url = crate::support::petstore::petstore_base_url();
    let connection =
        adam_connections::define_openapi_connection(adam::OpenApiConnectionDefinition {
            spec: adam::OpenApiSpecSource::Url(format!("{base_url}/swagger")),
            base_url: Some(base_url),
            description: "Sample Petstore API from a fixture-owned Swagger 2.0 document."
                .to_string(),
            auth: None,
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            operations: Some(adam::ToolFilter::Allow(vec!["getInventory".to_string()])),
        });
    Ok(adam::DynamicConnectionResult::Single((*connection).clone()))
}
