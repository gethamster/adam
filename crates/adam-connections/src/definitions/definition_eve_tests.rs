//! Ports of the remaining cases of eve's `public/definitions/connections/dynamic.test.ts`,
//! `public/definitions/connections/mcp.test.ts` and `public/definitions/connections/openapi.test.ts`.
//!
//! eve asserts `typeof definition.auth === "function"`; here the authored value must be the
//! resolver variant (as opposed to a fixed provider), which is what defers resolution to the
//! runtime session context.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::connection::{
    ConnectionAuthDefinition, ConnectionDefinition, ConnectionToolCallDefinition,
    DynamicConnectionResult, HeaderValue, HeadersDefinition, McpClientConnectionDefinition,
    OpenApiConnectionDefinition, OpenApiSpecSource, ProvidedArgumentValue,
};
use serde_json::json;

use super::dynamic::{define_dynamic_connections, dynamic_connection_resolver};
use super::mcp::define_mcp_client_connection;
use super::openapi::define_openapi_connection;

fn mcp(description: &str, url: &str) -> McpClientConnectionDefinition {
    McpClientConnectionDefinition {
        url: url.into(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: description.into(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    }
}

fn openapi(spec: OpenApiSpecSource) -> OpenApiConnectionDefinition {
    OpenApiConnectionDefinition {
        spec,
        base_url: Some("https://api.example.com".into()),
        description: "test connection".into(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        operations: None,
    }
}

/// `auth: (ctx) => ({ getToken: async () => ({ token: ctx.session.id }) })`.
fn context_aware_auth() -> ConnectionAuthDefinition {
    ConnectionAuthDefinition::Resolver(Arc::new(|ctx| {
        Box::pin(async move { Err(format!("resolved for {}", ctx.session().id).into()) })
    }))
}

fn provided_tenant(format: fn(&str, &str) -> String) -> ConnectionToolCallDefinition {
    ConnectionToolCallDefinition {
        provided_arguments: Some(BTreeMap::from([(
            "tenantId".to_string(),
            ProvidedArgumentValue::Resolver(Arc::new(move |ctx| {
                let value = format(&ctx.session.session().id, &ctx.tool_name);
                Box::pin(async move { Ok(json!(value)) })
            })),
        )])),
    }
}

fn is_resolver(tool_call: Option<&ConnectionToolCallDefinition>) -> bool {
    matches!(
        tool_call
            .and_then(|call| call.provided_arguments.as_ref())
            .and_then(|arguments| arguments.get("tenantId")),
        Some(ProvidedArgumentValue::Resolver(_))
    )
}

// public/definitions/connections/dynamic.test.ts

#[tokio::test]
async fn creates_an_ordinary_dynamic_connection_function() {
    let definition = define_dynamic_connections(dynamic_connection_resolver(|ctx| async move {
        Ok(DynamicConnectionResult::Single(ConnectionDefinition::Mcp(
            mcp(
                "Current account.",
                &format!("https://mcp.example.com/{}", ctx.session.id),
            ),
        )))
    }));
    assert_eq!(definition.definition_key.0, "dynamic-connections");
    let mut context = adam_context::ContextContainer::new();
    context.set(&adam_context::keys::SESSION_ID_KEY, "current".into());
    context.set(&adam_context::keys::STATIC_MODEL_REFERENCE_KEY, None);
    let context =
        adam_context::dynamic_resolve_context::build_resolve_context(&context, Vec::new(), None)
            .unwrap();
    let DynamicConnectionResult::Single(ConnectionDefinition::Mcp(connection)) =
        (definition.evaluate)(context).await.unwrap()
    else {
        panic!("expected current account connection");
    };
    assert_eq!(connection.url, "https://mcp.example.com/current");
}

// public/definitions/connections/mcp.test.ts

/// eve: "preserves context-aware auth resolvers for runtime resolution" (mcp.test.ts).
#[test]
fn mcp_preserves_context_aware_auth_resolvers_for_runtime_resolution() {
    let mut definition = mcp("test connection", "https://mcp.example.com");
    definition.auth = Some(context_aware_auth());
    definition.headers = Some(HeadersDefinition::Map(BTreeMap::from([(
        "X-Session".to_string(),
        HeaderValue::Resolver(Arc::new(|ctx| {
            let id = ctx.session().id.clone();
            Box::pin(async move { Ok(id) })
        })),
    )])));
    match &*define_mcp_client_connection(definition) {
        ConnectionDefinition::Mcp(definition) => assert!(matches!(
            definition.auth,
            Some(ConnectionAuthDefinition::Resolver(_))
        )),
        _ => panic!("expected an MCP connection"),
    }
}

#[test]
fn accepts_application_provided_tool_arguments() {
    let mut definition = mcp("Tenant-aware catalog", "https://shop.example.com/mcp");
    definition.tool_call = Some(provided_tenant(|session, _| {
        format!("tenant-for-{session}")
    }));
    match &*define_mcp_client_connection(definition) {
        ConnectionDefinition::Mcp(definition) => {
            assert!(is_resolver(definition.tool_call.as_ref()))
        }
        _ => panic!("expected an MCP connection"),
    }
}

// public/definitions/connections/openapi.test.ts

/// eve: "preserves context-aware auth resolvers for runtime resolution" (openapi.test.ts).
#[test]
fn openapi_preserves_context_aware_auth_resolvers_for_runtime_resolution() {
    let mut definition = openapi(OpenApiSpecSource::Url(
        "https://api.example.com/openapi.json".into(),
    ));
    definition.auth = Some(context_aware_auth());
    match &*define_openapi_connection(definition) {
        ConnectionDefinition::OpenApi(definition) => assert!(matches!(
            definition.auth,
            Some(ConnectionAuthDefinition::Resolver(_))
        )),
        _ => panic!("expected an OpenAPI connection"),
    }
}

#[test]
fn accepts_an_inline_spec_object() {
    let spec = json!({ "openapi": "3.0.0", "paths": {} });
    match &*define_openapi_connection(openapi(OpenApiSpecSource::Inline(spec.clone()))) {
        ConnectionDefinition::OpenApi(definition) => {
            assert_eq!(definition.spec, OpenApiSpecSource::Inline(spec))
        }
        _ => panic!("expected an OpenAPI connection"),
    }
}

#[test]
fn accepts_application_provided_operation_arguments() {
    let mut definition = openapi(OpenApiSpecSource::Url(
        "https://api.example.com/openapi.json".into(),
    ));
    definition.tool_call = Some(provided_tenant(|_, tool| format!("{tool}-tenant")));
    match &*define_openapi_connection(definition) {
        ConnectionDefinition::OpenApi(definition) => {
            assert!(is_resolver(definition.tool_call.as_ref()))
        }
        _ => panic!("expected an OpenAPI connection"),
    }
}
