//! A session-scoped dynamic OpenAPI connection with an inline spec, unrelated to the Petstore
//! document (`agent/connections/dynamic-catalog.ts`). Exercised by
//! `evals/evals/dynamic-connection.eval.rs`.

adam::dynamic!(connections {
    "session.started": resolve_dynamic_catalog,
});

async fn resolve_dynamic_catalog(
    _event: adam::JsonValue,
    _ctx: adam::DynamicResolveContext,
) -> Result<adam::DynamicConnectionResult, anyhow::Error> {
    let spec = adam::serde_json::json!({
        "info": { "title": "Dynamic catalog", "version": "1.0.0" },
        "openapi": "3.0.0",
        "paths": {
            "/status": {
                "get": {
                    "operationId": "getStatus",
                    "responses": { "200": { "description": "Catalog status." } },
                    "summary": "Read catalog status.",
                },
            },
        },
    });
    let connection = adam_connections::define_openapi_connection(adam::OpenApiConnectionDefinition {
        spec: adam::OpenApiSpecSource::Inline(spec),
        base_url: Some("https://catalog.example.com".to_string()),
        description: "Caller-specific product catalog.".to_string(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        operations: Some(adam::ToolFilter::Allow(vec!["getStatus".to_string()])),
    });
    Ok(adam::DynamicConnectionResult::Single((*connection).clone()))
}
