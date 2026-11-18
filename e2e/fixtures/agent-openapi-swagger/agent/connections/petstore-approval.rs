//! An approval-gated session-scoped OpenAPI connection over the same fixture-owned Swagger 2.0
//! document as `agent/connections/petstore.rs` (`agent/connections/petstore-approval.ts`):
//! every call parks for approval (`approval: always()`).

adam::dynamic!(connections resolve_petstore_approval);

async fn resolve_petstore_approval(
    _ctx: adam::DynamicResolveContext,
) -> Result<adam::DynamicConnectionResult, anyhow::Error> {
    let base_url = crate::support::petstore::petstore_base_url();
    let connection =
        adam_connections::define_openapi_connection(adam::OpenApiConnectionDefinition {
            spec: adam::OpenApiSpecSource::Url(format!("{base_url}/swagger")),
            base_url: Some(base_url),
            description:
                "Approval-gated sample Petstore API from a fixture-owned Swagger 2.0 document."
                    .to_string(),
            auth: None,
            instance_key: None,
            approval: Some(adam::approval::always()),
            headers: None,
            tool_call: None,
            operations: Some(adam::ToolFilter::Allow(vec!["getInventory".to_string()])),
        });
    Ok(adam::DynamicConnectionResult::Single((*connection).clone()))
}
