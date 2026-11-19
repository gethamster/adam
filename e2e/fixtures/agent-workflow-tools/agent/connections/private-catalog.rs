//! Private catalog that requires sign-in before discovering its tools
//! (`agent/connections/private-catalog.ts`).

adam::dynamic!(connections resolve_private_catalog);

async fn resolve_private_catalog(
    _ctx: adam_definitions::dynamic::DynamicResolveContext,
) -> Result<adam::DynamicConnectionResult, anyhow::Error> {
    let url = crate::support::fake_service::fixture_url("/fixture-catalog/mcp")?;
    let connection =
        adam_connections::define_mcp_client_connection(adam::McpClientConnectionDefinition {
            url,
            protocol_version_discovery: None,
            forward_principal: None,
            description: "Private catalog that requires sign-in before discovering its tools."
                .to_string(),
            auth: Some(adam::ConnectionAuthDefinition::Provider(
                crate::support::fake_auth::create_fake_auth_provider(false),
            )),
            instance_key: Some("fixture-private-catalog".to_string()),
            approval: None,
            headers: None,
            tool_call: None,
            tools: None,
        });
    Ok(adam::DynamicConnectionResult::Single((*connection).clone()))
}
